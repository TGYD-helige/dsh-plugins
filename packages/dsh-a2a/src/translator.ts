/**
 * Pure translation layer: dsh session events → A2A protocol events.
 *
 * One {@link SessionTranslator} serves one A2A task (one dsh session). It is
 * deliberately free of cordis/HTTP concerns so the mapping is unit-testable
 * without a harness. The mapping ports the source project's
 * `packages/a2a-server/src/agent/task.ts` event switch onto dsh's
 * `SessionEventMap` (verified against @deepseek-ai/dsh-session@0.4.0-rc.1),
 * emitting the A2A 1.0 data model (@a2a-js/sdk 1.1.0). As of the V3 session
 * format the durable log carries no incremental chunks — live text/reasoning
 * deltas arrive as `agent/assistant-stream` chunk frames
 * (@deepseek-ai/dsh-agent@0.4.0-rc.1) through {@link handleStreamFrame}:
 *
 *   turn/start                         → statusUpdate(WORKING), ids rotate
 *   stream chunk (text-delta)          → statusUpdate(WORKING, text part),
 *                                        reusing the reply segment's messageId so
 *                                        clients aggregate deltas into one message
 *   stream chunk (reasoning-delta)     → statusUpdate(WORKING, thought metadata)
 *   assistant/attempt                  → retract uncommitted text/reasoning deltas
 *   assistant/message                  → no event; text + usage captured for the
 *                                        turn-final message (blocking `SendMessage`
 *                                        clients read the answer from the final
 *                                        task status, not from streamed deltas)
 *   tool/call                          → statusUpdate(WORKING, data part)
 *   tool/result                        → statusUpdate(WORKING, data part)
 *   turn/end completed | max-tokens    → statusUpdate(INPUT_REQUIRED) — the task
 *                                        is a conversation and stays continuable
 *                                        (COMPLETED is terminal in A2A and the SDK
 *                                        refuses follow-ups to terminal tasks)
 *   turn/end aborted                   → statusUpdate(CANCELED)
 *   turn/end blocked | error           → statusUpdate(FAILED)
 *   everything else                    → no event
 *
 * A2A 1.0 removed the `final` flag: the SDK's event queue stops on terminal
 * and interrupted (input-required) states, which is exactly the set above.
 *
 * Mid-turn approvals are mapped separately by A2aBridge: they interrupt the
 * A2A task while this translator keeps the original dsh turn open.
 */

import { randomUUID } from 'node:crypto';
import { type Message, type Part, Role, TaskState } from '@a2a-js/sdk';
import { AgentEvent, type AgentExecutionEvent } from '@a2a-js/sdk/server';
import type { AssistantStreamFrame } from '@deepseek-ai/dsh-agent';
import type { ContentBlock, TokenUsage } from '@deepseek-ai/dsh-llm';
import { lastAssistantStreamChunk } from '@deepseek-ai/dsh-llm/assistant-stream';
import type { SessionEvent, TurnEndReason } from '@deepseek-ai/dsh-session';

/**
 * The event-subtype channel carried in `metadata.dshAgent` of every event this
 * plugin emits (the same role the source project's `metadata.coderAgent`
 * plays). `reason` carries the {@link TurnEndReason} kind on final events.
 */
interface DshAgentEventMetadata {
  dshAgent: {
    kind: 'text-content' | 'thought' | 'tool-call' | 'tool-result' | 'state-change';
    reason?: string;
    /** Cancellation cause kind for an `aborted` turn, e.g. `user`, `parent`, `hook`. */
    cause?: string;
    source?: SubagentToolSource;
  };
  model?: string;
  usage?: TokenUsage;
  error?: string;
  errorCode?: string;
}

/** Immediate delegation edge; tool call IDs are scoped by their source session. */
export interface SubagentToolSource {
  sessionId: string;
  agentId: string;
  parentSessionId: string;
  parentCallId: string;
}

/** One text part in the 1.0 wire model. */
function textPart(text: string): Part {
  return {
    content: { $case: 'text', value: text },
    metadata: undefined,
    filename: '',
    mediaType: 'text/plain',
  };
}

/** One structured-data part in the 1.0 wire model. */
function dataPart(data: Record<string, unknown>): Part {
  return {
    content: { $case: 'data', value: data },
    metadata: undefined,
    filename: '',
    mediaType: 'application/json',
  };
}

/** One agent-role text message — the single construction site for the plugin's message payloads. */
export function agentTextMessage(
  taskId: string,
  contextId: string,
  text: string,
  messageId: string = randomUUID(),
): Message {
  return {
    messageId,
    contextId,
    taskId,
    role: Role.ROLE_AGENT,
    parts: [textPart(text)],
    metadata: undefined,
    extensions: [],
    referenceTaskIds: [],
  };
}

/** A terminal (stream-closing) statusUpdate — shared by the bridge's settle path and the executor's failure/cancel paths. */
export function terminalStatusUpdate(
  taskId: string,
  contextId: string,
  state: 'canceled' | 'failed',
  text: string,
): AgentExecutionEvent {
  return AgentEvent.statusUpdate({
    taskId,
    contextId,
    status: {
      state: state === 'canceled' ? TaskState.TASK_STATE_CANCELED : TaskState.TASK_STATE_FAILED,
      message: agentTextMessage(taskId, contextId, text),
      timestamp: new Date().toISOString(),
    },
    metadata: { dshAgent: { kind: 'state-change', reason: state } },
  });
}

export class SessionTranslator {
  /** Shared by streamed text deltas until the next committed input or turn. */
  private textMessageId = randomUUID();
  private thoughtMessageId = randomUUID();
  /** Current reply segment, assembled from `assistant/message` events. */
  private turnText = '';
  /** Fallback reply segment, accumulated from `text-delta` chunks. */
  private deltaText = '';
  private thoughtLength = 0;
  private committed = { text: 0, thought: 0 };
  private sawAssistantMessage = false;
  private usage: TokenUsage | undefined;
  /** callId → tool name, for naming `tool/result` payloads. */
  private readonly toolNames = new Map<string, string>();

  constructor(
    private readonly taskId: string,
    private readonly contextId: string,
    private readonly model?: string,
    private readonly source?: SubagentToolSource,
  ) {}

  private resetReply() {
    this.textMessageId = randomUUID();
    this.thoughtMessageId = randomUUID();
    this.turnText = '';
    this.deltaText = '';
    this.thoughtLength = 0;
    this.committed = { text: 0, thought: 0 };
    this.sawAssistantMessage = false;
  }

  /** A checkpoint and a retry keep the same prefix of each provisional message. */
  committedPrefixes(): ReadonlyMap<string, number> | undefined {
    const text = this.deltaText.length > this.committed.text;
    const thought = this.thoughtLength > this.committed.thought;
    if (!text && !thought) return;
    const prefixes = new Map<string, number>();
    if (text) prefixes.set(this.textMessageId, this.committed.text);
    if (thought) prefixes.set(this.thoughtMessageId, this.committed.thought);
    return prefixes;
  }

  /** Translate one session event into zero or more A2A events. Never throws on unknown types. */
  handle(event: SessionEvent): AgentExecutionEvent[] {
    switch (event.type) {
      case 'turn/start': {
        this.resetReply();
        this.usage = undefined;
        return [this.status(TaskState.TASK_STATE_WORKING, { kind: 'state-change' })];
      }
      case 'user/message': {
        if (event.data.source.kind === 'a2a') this.resetReply();
        return [];
      }
      case 'assistant/attempt': {
        // A retried request can have streamed a complete reply, even after a successful stop.
        this.recordUsage(lastAssistantStreamChunk(event.data.stream, 'usage')?.usage);
        const prefixes = this.committedPrefixes();
        if (!prefixes) return [];
        this.deltaText = this.deltaText.slice(0, this.committed.text);
        this.thoughtLength = this.committed.thought;
        return Array.from(prefixes, ([id, length]) => this.truncate(id, length));
      }
      case 'assistant/message': {
        this.committed = { text: this.deltaText.length, thought: this.thoughtLength };
        this.sawAssistantMessage = true;
        for (const block of event.data.message.content) {
          if (block.type === 'text') this.turnText += block.text;
        }
        this.recordUsage(event.data.usage);
        return [];
      }
      case 'tool/call': {
        const { callId, name, arguments: args } = event.data;
        this.toolNames.set(callId, name);
        return [
          this.status(
            TaskState.TASK_STATE_WORKING,
            { kind: 'tool-call' },
            this.dataMessage({ callId, name, arguments: args }),
          ),
        ];
      }
      case 'tool/result': {
        const { message, error, meta } = event.data;
        const callId = message.toolCallId;
        return [
          this.status(
            TaskState.TASK_STATE_WORKING,
            { kind: 'tool-result' },
            this.dataMessage({
              callId,
              name: this.toolNames.get(callId),
              result: flattenContent(message.content),
              isError: message.isError === true || error !== undefined,
              ...(error ? { error: `${error.name}: ${error.code}` } : {}),
              ...(error?.reason ? { errorReason: error.reason } : {}),
              ...(meta !== undefined ? { meta } : {}),
            }),
          ),
        ];
      }
      case 'turn/end': {
        const final = this.turnEnd(event.data.reason);
        return final ? [final] : [];
      }
      default:
        return [];
    }
  }

  /**
   * Translate one live `agent/assistant-stream` frame into zero or more A2A
   * events. Chunk frames carry the transient deltas; start/end frames bracket
   * an attempt and produce nothing (the settled `assistant/message` session
   * event captures text + usage).
   */
  handleStreamFrame(frame: AssistantStreamFrame): AgentExecutionEvent[] {
    if (frame.type !== 'chunk') return [];
    const { chunk } = frame;
    if (chunk.type !== 'text-delta' && chunk.type !== 'reasoning-delta') return [];
    const text = chunk.type === 'text-delta';
    if (text) this.deltaText += chunk.text;
    else this.thoughtLength += chunk.text.length;
    return [
      this.status(
        TaskState.TASK_STATE_WORKING,
        { kind: text ? 'text-content' : 'thought' },
        agentTextMessage(
          this.taskId,
          this.contextId,
          chunk.text,
          text ? this.textMessageId : this.thoughtMessageId,
        ),
      ),
    ];
  }

  private turnEnd(reason: TurnEndReason): AgentExecutionEvent | undefined {
    const text = this.sawAssistantMessage ? this.turnText : this.deltaText;
    const finalMessage = text
      ? agentTextMessage(this.taskId, this.contextId, text, this.textMessageId)
      : undefined;
    switch (reason.kind) {
      case 'completed':
      case 'max-tokens':
        // A settled reply can contain more than the streamed deltas.
        this.committed.text = text.length;
        return this.status(
          TaskState.TASK_STATE_INPUT_REQUIRED,
          { kind: 'state-change', reason: reason.kind },
          finalMessage,
        );
      case 'aborted':
        return this.status(
          TaskState.TASK_STATE_CANCELED,
          {
            kind: 'state-change',
            reason: 'aborted',
            ...(reason.reason?.kind ? { cause: reason.reason.kind } : {}),
          },
          undefined,
        );
      case 'blocked':
        return this.status(
          TaskState.TASK_STATE_FAILED,
          { kind: 'state-change', reason: 'blocked' },
          undefined,
        );
      case 'error': {
        const message = reason.error.message || 'Agent turn failed.';
        return this.status(
          TaskState.TASK_STATE_FAILED,
          { kind: 'state-change', reason: 'error' },
          agentTextMessage(this.taskId, this.contextId, message),
          message,
          reason.error.code,
        );
      }
      default:
        // 'interrupted' closes crash-orphaned turns on reload; the live loop
        // never emits it, and unknown merge extensions are ignored too.
        return undefined;
    }
  }

  private status(
    state: TaskState,
    dshAgent: DshAgentEventMetadata['dshAgent'],
    message?: Message,
    error?: string,
    errorCode?: string,
  ): AgentExecutionEvent {
    const metadata: Record<string, unknown> = {
      dshAgent: this.source ? { ...dshAgent, source: this.source } : dshAgent,
    };
    if (this.model) metadata.model = this.model;
    const terminal = state !== TaskState.TASK_STATE_WORKING;
    if (terminal && this.usage) metadata.usage = this.usage;
    if (error) metadata.error = error;
    if (errorCode) metadata.errorCode = errorCode;
    return AgentEvent.statusUpdate({
      taskId: this.taskId,
      contextId: this.contextId,
      status: { state, message, timestamp: new Date().toISOString() },
      metadata,
    });
  }

  private recordUsage(usage?: TokenUsage) {
    if (usage) this.usage = this.usage ? addUsage(this.usage, usage) : { ...usage };
  }

  private truncate(messageId: string, truncateTo: number) {
    return this.status(
      TaskState.TASK_STATE_WORKING,
      { kind: 'state-change', reason: 'attempt-discarded' },
      this.dataMessage({ kind: 'attempt-discarded', truncateTo }, messageId),
    );
  }

  private dataMessage(data: Record<string, unknown>, messageId: string = randomUUID()): Message {
    return {
      messageId,
      contextId: this.contextId,
      taskId: this.taskId,
      role: Role.ROLE_AGENT,
      parts: [dataPart(data)],
      metadata: undefined,
      extensions: [],
      referenceTaskIds: [],
    };
  }
}

function addUsage(a: TokenUsage, b: TokenUsage): TokenUsage {
  const sum = (x?: number, y?: number): number | undefined =>
    x === undefined && y === undefined ? undefined : (x ?? 0) + (y ?? 0);
  return {
    inputTokens: a.inputTokens + b.inputTokens,
    outputTokens: a.outputTokens + b.outputTokens,
    totalTokens:
      a.totalTokens === undefined || b.totalTokens === undefined
        ? undefined
        : a.totalTokens + b.totalTokens,
    cacheReadTokens: sum(a.cacheReadTokens, b.cacheReadTokens),
    cacheWriteTokens: sum(a.cacheWriteTokens, b.cacheWriteTokens),
    reasoningTokens: sum(a.reasoningTokens, b.reasoningTokens),
  };
}

/** Flatten tool-result content blocks to display text; non-text blocks serialize as JSON. */
function flattenContent(content: readonly ContentBlock[]): string {
  return content
    .map((block) => (block.type === 'text' ? block.text : JSON.stringify(block)))
    .join('');
}
