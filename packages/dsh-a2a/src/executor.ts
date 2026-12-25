/**
 * The @a2a-js/sdk {@link AgentExecutor} that drives dsh agents through the
 * bridge. One `execute()` starts one user message and may include host-owned follow-up turns:
 *
 *   1. map the message's parts onto dsh content blocks (file parts become
 *      execution-world paths with a materializer, local paths otherwise)
 *   2. ensure the task's session/agent exists (creating it on first contact)
 *   3. publish a `task` event first — A2A 1.0 stream ordering REQUIRES the
 *      first event of every execute to be a task or message, including
 *      follow-up turns on a known task (the ResultManager merges it with the
 *      stored task; fresh tasks get the submitted anchor carrying the user
 *      message, continuing tasks get a working snapshot)
 *   4. run the turn; session events stream onto the bus via the bridge
 *   5. on failure publish a failed statusUpdate (plus a failed task anchor if
 *      none went out yet) instead of rethrowing — clients get the terminal
 *      state in band on both blocking and streaming paths
 *
 * `cancelTask` is an arrow property because the SDK destructures it.
 */

import { type Message, type Task, TaskState } from '@a2a-js/sdk';
import type { AgentExecutor, ExecutionEventBus, RequestContext } from '@a2a-js/sdk/server';
import { AgentEvent, STATE_HEADERS_KEY } from '@a2a-js/sdk/server';
import { AdmissionGate } from './admission.js';
import { ApprovalReplyError } from './approval.js';
import type { A2aBridge } from './bridge.js';
import { coalesceStreamUpdates, flushStreamUpdates } from './stream-update-coalescer.js';
import { agentTextMessage, terminalStatusUpdate } from './translator.js';

export class DshAgentExecutor implements AgentExecutor {
  private readonly admissions = new AdmissionGate();
  private readonly admissionFailures = new Map<string, number>();

  constructor(
    private readonly bridge: A2aBridge,
    private readonly suppressTask?: (taskId: string) => void,
    streamUpdateIntervalMs = 0,
  ) {
    this.streamUpdateIntervalMs = streamUpdateIntervalMs;
  }

  private readonly streamUpdateIntervalMs: number;

  async execute(requestContext: RequestContext, eventBus: ExecutionEventBus): Promise<void> {
    eventBus = coalesceStreamUpdates(eventBus, this.streamUpdateIntervalMs);
    if (this.bridge.inbox && !this.bridge.validateApprovalMessage(requestContext.userMessage)) {
      return this.bridge.trackExecution(requestContext.contextId, () =>
        this.bridge.inbox!.execute(requestContext, eventBus),
      );
    }
    if (this.bridge.isClearing(requestContext.contextId)) {
      this.suppressTask?.(requestContext.taskId);
    }
    const contextId = requestContext.contextId;
    const failureVersion = this.admissionFailures.get(contextId) ?? 0;
    const admission = this.admissions.acquire(contextId);
    let accepted = false;
    const accept = () => {
      if (accepted) return;
      accepted = true;
      admission.release(() => this.admissionFailures.delete(contextId));
    };
    try {
      return await this.bridge.trackExecution(contextId, async () => {
        await admission.ready;
        if ((this.admissionFailures.get(contextId) ?? 0) !== failureVersion) {
          eventBus.publish(
            taskEvent(requestContext.taskId, contextId, TaskState.TASK_STATE_FAILED),
          );
          eventBus.publish(
            terminalStatusUpdate(
              requestContext.taskId,
              contextId,
              'failed',
              'Preceding queued turn failed.',
            ),
          );
          eventBus.finished();
          return;
        }
        await this.executeInner(requestContext, eventBus, accept, () => {
          this.admissionFailures.set(contextId, (this.admissionFailures.get(contextId) ?? 0) + 1);
        });
      });
    } finally {
      accept();
    }
  }

  private async executeInner(
    requestContext: RequestContext,
    eventBus: ExecutionEventBus,
    accept: () => void,
    fail: () => void,
  ): Promise<void> {
    const { userMessage, taskId, contextId } = requestContext;
    let anchored = false;
    try {
      if (this.bridge.validateApprovalMessage(userMessage)) {
        const approval = this.bridge.claimApproval(userMessage);
        try {
          eventBus.publish(taskEvent(taskId, contextId, TaskState.TASK_STATE_WORKING));
          anchored = true;
        } finally {
          approval.resume();
          accept();
        }
        await this.bridge.waitForTurn(approval.entry);
        return;
      }
      const content = await this.bridge.buildContent(userMessage, contextId, undefined, taskId);
      const { entry, freshTask } = await this.bridge.ensureTask(taskId, contextId);
      if (!freshTask && entry.bus) flushStreamUpdates(entry.bus);
      eventBus.publish(
        freshTask
          ? // First contact: the submitted anchor carries the user message
            // into the task history the ResultManager persists.
            taskEvent(taskId, contextId, TaskState.TASK_STATE_SUBMITTED, { history: [userMessage] })
          : // Follow-up turn: a working snapshot satisfies the 1.0
            // stream-ordering rule; the ResultManager merges it with the
            // stored task (history/artifacts preserved).
            taskEvent(taskId, contextId, TaskState.TASK_STATE_WORKING),
      );
      anchored = true;
      const requestHeaders = requestContext.context.state.get(STATE_HEADERS_KEY);
      const turn = this.bridge.runTurn(
        entry,
        content,
        eventBus,
        taskId,
        userMessage,
        requestHeaders,
      );
      // runTurn registers synchronously before its first await. The next
      // request may prepare now; the bridge FIFO still executes turns in order.
      accept();
      await turn;
    } catch (error) {
      if (error instanceof ApprovalReplyError) return;
      fail();
      if (this.bridge.isClearing(contextId)) this.suppressTask?.(taskId);
      const message = error instanceof Error ? error.message : String(error);
      const canceled = error instanceof Error && error.name === 'AbortError';
      if (!anchored) {
        eventBus.publish(
          taskEvent(
            taskId,
            contextId,
            canceled ? TaskState.TASK_STATE_CANCELED : TaskState.TASK_STATE_FAILED,
            {
              message: agentTextMessage(taskId, contextId, message),
            },
          ),
        );
      }
      eventBus.publish(
        terminalStatusUpdate(taskId, contextId, canceled ? 'canceled' : 'failed', message),
      );
    } finally {
      eventBus.finished();
    }
  }

  cancelTask = async (taskId: string, eventBus: ExecutionEventBus): Promise<void> => {
    // The SDK only calls cancelTask while a bus for the task is live. The live
    // path aborts the dsh turn (its turn/end also lands on the bus as a
    // canceled statusUpdate via the translator — a harmless duplicate); the
    // published event moves the persisted shell to canceled through the
    // handler's ResultManager either way.
    const contextId =
      (this.bridge.inbox ? await this.bridge.inbox.cancel(taskId) : this.bridge.cancel(taskId)) ??
      '';
    eventBus.publish(
      terminalStatusUpdate(taskId, contextId, 'canceled', 'Task canceled by request.'),
    );
  };
}

/** One task event in the 1.0 model: the proto-required fields live here exactly once. */
function taskEvent(
  taskId: string,
  contextId: string,
  state: TaskState,
  extra: { history?: Message[]; message?: Message } = {},
): ReturnType<typeof AgentEvent.task> {
  const task: Task = {
    id: taskId,
    contextId,
    status: {
      state,
      message: extra.message,
      timestamp: new Date().toISOString(),
    },
    history: extra.history ?? [],
    artifacts: [],
    metadata: undefined,
  };
  return AgentEvent.task(task);
}
