import { createHash } from 'node:crypto';
import type { Context } from '@deepseek-ai/cordis';
import type { CollectorConfig, ObservationHandle, SessionTrace } from './collector.js';
import type { A2aInboxEvent } from './inbox-event.js';
import type { MediaTracker } from './media-tracker.js';
import type { InstrumentationReporter, ObservationLevel, TraceContext } from './types.js';

interface InboxTaskTrace {
  key: string;
  contextId: string;
  taskId: string;
  trace: ObservationHandle;
  hasInput: boolean;
  messageIds: Set<string>;
  nativeMessageIds: Set<string>;
  selectedAt?: number;
  waitMs?: number;
  lastOutput?: string;
  openTurns: number;
  end?: { phase: string; at: number; output: unknown; level: ObservationLevel };
}

export function trackInbox(
  ctx: Context,
  config: CollectorConfig,
  reporter: InstrumentationReporter,
  diagnostic: string,
  afterMedia: MediaTracker['afterMedia'],
  traceContexts: Map<string, TraceContext>,
  sessions: Map<string, SessionTrace>,
  parentFor: (id: string) => ObservationHandle,
) {
  const nativeInboxes = new Set<string>();
  const inboxInputs = new Map<string, A2aInboxEvent[]>();
  const inboxTasks = new Map<string, InboxTaskTrace>();
  const inboxKey = (contextId: string, taskId: string) => JSON.stringify([contextId, taskId]);

  function taskTrace(event: A2aInboxEvent): InboxTaskTrace | undefined {
    if (!event.taskId) return;
    const key = inboxKey(event.contextId, event.taskId);
    let task = inboxTasks.get(key);
    if (!task) {
      const context = traceContexts.get(event.contextId);
      traceContexts.delete(event.contextId);
      task = {
        key,
        contextId: event.contextId,
        taskId: event.taskId,
        trace: reporter.openTrace({
          name: config.traceName === 'dsh-turn' ? 'a2a-task' : config.traceName,
          sessionId: event.contextId,
          metadata: { taskId: event.taskId, taskState: 'queued' },
          traceId: createHash('sha256').update(key).digest('hex').slice(0, 32),
          startTime: new Date(event.queuedAt ?? event.at),
        }),
        hasInput: false,
        messageIds: new Set(),
        nativeMessageIds: new Set(),
        openTurns: 0,
      };
      if (context) reporter.updateContext(task.trace, context);
      inboxTasks.set(key, task);
    }
    if (event.messageId) task.messageIds.add(event.messageId);
    if (event.nativeMessageId) task.nativeMessageIds.add(event.nativeMessageId);
    if (!task.hasInput && config.captureContent && event.input) {
      reporter.updateSpan(task.trace, { input: event.input });
      task.hasInput = true;
    }
    reporter.updateSpan(task.trace, {
      metadata: {
        referenceTaskIds: event.referenceTaskIds?.length ? event.referenceTaskIds : undefined,
        a2aMessageIds: [...task.messageIds],
        nativeMessageIds: [...task.nativeMessageIds],
      },
    });
    return task;
  }

  function closeTask(task: InboxTaskTrace, endedAt = new Date()): void {
    if (!task.end || task.openTurns) return;
    const end = task.end;
    if (inboxInputs.get(task.contextId)?.[0]?.taskId === task.taskId)
      inboxInputs.delete(task.contextId);
    if (inboxTasks.get(task.key) === task) inboxTasks.delete(task.key);
    afterMedia(
      task.trace,
      (at) =>
        reporter.endSpan(
          task.trace,
          {
            output:
              end.phase === 'completed' && config.captureContent && task.lastOutput !== undefined
                ? task.lastOutput
                : end.output,
            level: end.level,
            metadata: { taskState: end.phase },
          },
          at,
        ),
      new Date(Math.max(end.at, endedAt.getTime())),
    );
  }

  function endTurn(
    state: SessionTrace,
    update: Parameters<InstrumentationReporter['endSpan']>[1] = {},
    endedAt?: Date,
  ): void {
    const task = state.taskKey ? inboxTasks.get(state.taskKey) : undefined;
    if (task && state.lastAssistantText !== undefined) task.lastOutput = state.lastAssistantText;
    afterMedia(
      state.trace,
      (at) => {
        reporter.endSpan(state.trace, update, at);
        if (task) {
          task.openTurns--;
          closeTask(task, at);
        }
      },
      endedAt,
    );
  }

  function suspendTasks(contextId?: string): void {
    for (const task of [...inboxTasks.values()]) {
      if (contextId !== undefined && task.contextId !== contextId) continue;
      task.end ??= {
        phase: 'suspended',
        at: Date.now(),
        output: { state: 'suspended' },
        level: 'DEFAULT',
      };
      closeTask(task);
    }
  }

  ctx.on('a2a/inbox', (event) => {
    try {
      const id = event.contextId;
      nativeInboxes.add(id);
      if (event.phase === 'resolved') return;
      const metadata = {
        taskId: event.taskId,
        taskIds: event.taskIds,
        messageId: event.messageId,
        nativeMessageId: event.nativeMessageId,
        pending: event.pending,
        target: event.target,
        position: event.position,
        agentStatus: event.agentStatus,
        turn: event.turn,
        step: event.step,
      };
      const input = config.captureContent ? event.input : undefined;
      const waitMs =
        event.queuedAt === undefined
          ? undefined
          : Math.max(0, (event.selectedAt ?? event.at) - event.queuedAt);
      const output = {
        state: event.phase,
        target: event.target,
        position: event.position,
        pending: event.pending,
        agentStatus: event.agentStatus,
      };
      if (event.phase === 'selected') {
        const task = taskTrace(event);
        if (task && task.selectedAt === undefined) {
          task.selectedAt = event.selectedAt ?? event.at;
          task.waitMs = waitMs;
        }
        if (task)
          reporter.updateSpan(task.trace, {
            metadata: { taskState: 'running', waitMs: task.waitMs },
          });
        const inputs = inboxInputs.get(id) ?? [];
        if (!inputs.some((input) => input.nativeMessageId === event.nativeMessageId))
          inputs.push(event);
        inboxInputs.set(id, inputs);
        return;
      }
      if (['prepared', 'prepare-failed', 'prepare-aborted'].includes(event.phase)) {
        const parent = parentFor(id);
        const inputs = inboxInputs.get(id) ?? [event];
        const first = inputs[0];
        const turnWaitMs =
          first.queuedAt === undefined
            ? undefined
            : Math.max(0, (first.selectedAt ?? first.at) - first.queuedAt);
        reporter.updateSpan(parent, {
          input: sessions.get(id)?.hasInput ? undefined : input,
          metadata: {
            taskId: event.taskId,
            waitMs: turnWaitMs,
            a2aMessageIds: inputs.map((input) => input.messageId),
            nativeMessageIds: inputs.map((input) => input.nativeMessageId),
          },
        });
        const prepare = reporter.startSpan(parent, {
          name: event.target === 'next-step' ? 'inbox:steering' : 'inbox:prepare',
          input,
          startTime: new Date(event.selectedAt ?? event.at),
          metadata: {
            ...metadata,
            waitMs,
            prepareMs:
              event.selectedAt === undefined ? undefined : Math.max(0, event.at - event.selectedAt),
          },
        });
        reporter.endSpan(
          prepare,
          {
            output,
            level:
              event.phase === 'prepare-failed'
                ? 'ERROR'
                : event.phase === 'prepare-aborted'
                  ? 'WARNING'
                  : 'DEFAULT',
          },
          new Date(event.at),
        );
        return;
      }
      const tasks = event.taskId
        ? [
            ['completed', 'failed', 'canceled'].includes(event.phase)
              ? inboxTasks.get(inboxKey(id, event.taskId))
              : taskTrace(event),
          ].filter((task): task is InboxTaskTrace => !!task)
        : [...inboxTasks.values()].filter(
            (task) =>
              task.contextId === id &&
              !task.end &&
              (event.taskIds === undefined || event.taskIds.includes(task.taskId)),
          );
      for (const task of tasks) {
        if (task.end) continue;
        const details = { ...metadata, taskId: task.taskId };
        const operation = reporter.startSpan(task.trace, {
          name: `inbox:${event.phase}`,
          input,
          startTime: new Date(event.at),
          metadata: details,
        });
        reporter.endSpan(operation, { output }, new Date(event.at));
        const phase = event.phase === 'cleared' ? 'canceled' : event.phase;
        if (['completed', 'failed', 'canceled'].includes(phase)) {
          task.end = {
            phase,
            at: event.at,
            output: { ...output, state: phase },
            level: phase === 'failed' ? 'ERROR' : phase === 'canceled' ? 'WARNING' : 'DEFAULT',
          };
          closeTask(task, new Date(event.at));
        }
      }
      if (event.phase === 'disposed') suspendTasks(id);
      if (event.phase === 'disposed' || event.phase === 'cleared') {
        nativeInboxes.delete(id);
        inboxInputs.delete(id);
      }
    } catch (error) {
      console.error(`[${diagnostic}] inbox reporting failed:`, error);
    }
  });

  return {
    endTurn,
    suspendTasks,
    has: (id: string) => nativeInboxes.has(id),
    clearInputs: (id: string) => inboxInputs.delete(id),
    dispose(id: string) {
      nativeInboxes.delete(id);
      inboxInputs.delete(id);
    },
    clear() {
      nativeInboxes.clear();
      inboxInputs.clear();
      inboxTasks.clear();
    },
    startTurn(id: string, turn?: number, startTime?: Date) {
      const selected = inboxInputs.get(id)?.[0];
      const task = selected ? taskTrace(selected) : undefined;
      if (!task || task.end) return null;
      const context = traceContexts.get(id);
      if (context) {
        reporter.updateContext(task.trace, context);
        traceContexts.delete(id);
      }
      const trace = reporter.startSpan(task.trace, {
        name: 'agent:turn',
        asType: 'agent',
        metadata: { turn, taskId: task.taskId },
        startTime: startTime,
      });

      if (trace) {
        task.openTurns++;
        sessions.set(id, { trace, hasInput: turn === undefined, turn, taskKey: task.key });
      }
      return trace;
    },
  };
}
