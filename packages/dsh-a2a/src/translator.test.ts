import { type Message, Role, TaskState } from '@a2a-js/sdk';
import type { AgentExecutionEvent } from '@a2a-js/sdk/server';
import type { AssistantStreamFrame } from '@deepseek-ai/dsh-agent';
import type { StreamChunk, TokenUsage, ToolCallId } from '@deepseek-ai/dsh-llm';
import type { SessionEvent, TurnEndReason } from '@deepseek-ai/dsh-session';
import { beforeEach, describe, expect, it } from 'vitest';
import { SessionTranslator, terminalStatusUpdate } from './translator.js';

let seq = 0;
beforeEach(() => {
  seq = 0;
});

function event<T extends SessionEvent['type']>(
  type: T,
  data: Extract<SessionEvent, { type: T }>['data'],
): SessionEvent {
  return { type, seq: seq++, time: Date.now(), data } as SessionEvent;
}

/** One live `agent/assistant-stream` chunk frame (the V3 delta channel) — minimal shape; the translator reads only `type` and `chunk`. */
const frame = (chunk: StreamChunk): AssistantStreamFrame => ({ type: 'chunk', chunk }) as never;

const turnStart = (turn = 1) => event('turn/start', { turn });
const turnEnd = (reason: TurnEndReason, turn = 1) => event('turn/end', { turn, reason });
const textDelta = (text: string) => frame({ type: 'text-delta', index: 0, text });
const reasoningDelta = (text: string) => frame({ type: 'reasoning-delta', index: 1, text });
const assistantMessage = (text: string, usage?: TokenUsage) =>
  event('assistant/message', {
    turn: 1,
    step: 1,
    message: {
      id: 'm1',
      role: 'assistant',
      content: [{ type: 'text', text }],
      source: { kind: 'model', provider: 'p', model: 'm' },
    },
    ...(usage ? { usage } : {}),
  } as never);

type StatusUpdate = Extract<AgentExecutionEvent, { kind: 'statusUpdate' }>['data'];
const updates = (events: AgentExecutionEvent[]): StatusUpdate[] =>
  events.filter((e) => e.kind === 'statusUpdate').map((e) => e.data as StatusUpdate);

const textPartOf = (message?: Message) =>
  message?.parts[0]?.content?.$case === 'text' ? message.parts[0].content.value : undefined;

describe('SessionTranslator (A2A 1.0 model)', () => {
  it('emits a working statusUpdate on turn/start', () => {
    const t = new SessionTranslator('task1', 'ctx1', 'deepseek-chat');
    const out = updates(t.handle(turnStart()));
    expect(out).toHaveLength(1);
    expect(out[0].status?.state).toBe(TaskState.TASK_STATE_WORKING);
    expect(out[0].taskId).toBe('task1');
    expect(out[0].contextId).toBe('ctx1');
    expect(out[0].metadata?.dshAgent).toEqual({ kind: 'state-change' });
    expect(out[0].metadata?.model).toBe('deepseek-chat');
  });

  it('streams text deltas on one aggregating messageId per turn', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    const a = updates(t.handleStreamFrame(textDelta('hello ')));
    const b = updates(t.handleStreamFrame(textDelta('world')));
    const ma = a[0].status?.message;
    const mb = b[0].status?.message;
    expect(ma?.role).toBe(Role.ROLE_AGENT);
    expect(textPartOf(ma)).toBe('hello ');
    expect(textPartOf(mb)).toBe('world');
    expect(ma?.messageId).toBe(mb?.messageId);
    expect(a[0].metadata?.dshAgent).toEqual({ kind: 'text-content' });

    // next turn rotates the messageId
    t.handle(turnEnd({ kind: 'completed' }));
    t.handle(turnStart(2));
    const c = updates(t.handleStreamFrame(textDelta('again')));
    expect(c[0].status?.message?.messageId).not.toBe(ma?.messageId);
  });

  it('starts a fresh reply segment on committed A2A input while retaining turn usage', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    const before = updates(t.handleStreamFrame(textDelta('before')))[0].status!.message!;
    const thought = updates(t.handleStreamFrame(reasoningDelta('old thought')))[0].status!.message!;
    t.handle(assistantMessage('before', { inputTokens: 10, outputTokens: 2 }));
    t.handle(
      event('tool/call', {
        turn: 1,
        step: 1,
        callId: 'c1',
        name: 'read',
        arguments: '{}',
      } as never),
    );
    t.handle(
      event('user/message', {
        id: 'native-input',
        role: 'user',
        content: [{ type: 'text', text: 'steer' }],
        source: { kind: 'a2a', taskId: 'task1', message: '{}', target: 'next-step' },
      } as never),
    );
    const after = updates(t.handleStreamFrame(textDelta('after')))[0].status!.message!;
    const nextThought = updates(t.handleStreamFrame(reasoningDelta('new thought')))[0].status!
      .message!;
    expect(after.messageId).not.toBe(before.messageId);
    expect(nextThought.messageId).not.toBe(thought.messageId);
    const result = updates(
      t.handle(
        event('tool/result', {
          turn: 1,
          step: 1,
          message: {
            id: 'result',
            role: 'tool',
            toolCallId: 'c1',
            content: [{ type: 'text', text: 'file contents' }],
            source: { kind: 'tool', callId: 'c1' },
          },
        } as never),
      ),
    )[0].status!.message!.parts[0];
    expect(result.content?.$case === 'data' && result.content.value).toMatchObject({
      callId: 'c1',
      name: 'read',
    });

    t.handle(assistantMessage('after', { inputTokens: 20, outputTokens: 3 }));
    const final = updates(t.handle(turnEnd({ kind: 'completed' })))[0];
    expect(textPartOf(final.status?.message)).toBe('after');
    expect(final.status?.message?.messageId).toBe(after.messageId);
    expect(final.metadata?.usage).toEqual({ inputTokens: 30, outputTokens: 5 });
  });

  it('routes reasoning deltas to a separate thought messageId', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    const text = updates(t.handleStreamFrame(textDelta('answer')));
    const thought = updates(t.handleStreamFrame(reasoningDelta('thinking')));
    expect(thought[0].metadata?.dshAgent).toEqual({ kind: 'thought' });
    expect(thought[0].status?.message?.messageId).not.toBe(text[0].status?.message?.messageId);
  });

  it('withdraws only the discarded attempt after a committed step', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    const text = updates(t.handleStreamFrame(textDelta('ok🐳')))[0].status!.message!;
    const thought = updates(t.handleStreamFrame(reasoningDelta('first')))[0].status!.message!;
    t.handle(assistantMessage('ok🐳'));
    const attempt = event('assistant/attempt', { turn: 1, step: 2, stream: [] });
    expect(t.handle(attempt)).toEqual([]);
    t.handleStreamFrame(reasoningDelta('retry'));
    t.handleStreamFrame(textDelta('discard'));
    const corrections = updates(t.handle(attempt));
    expect(
      corrections.map(({ metadata, status }) => [
        metadata?.dshAgent,
        status?.message?.messageId,
        status?.message?.parts[0].content,
      ]),
    ).toEqual([
      [
        { kind: 'state-change', reason: 'attempt-discarded' },
        text.messageId,
        { $case: 'data', value: { kind: 'attempt-discarded', truncateTo: 4 } },
      ],
      [
        { kind: 'state-change', reason: 'attempt-discarded' },
        thought.messageId,
        { $case: 'data', value: { kind: 'attempt-discarded', truncateTo: 5 } },
      ],
    ]);
    expect(t.handle(attempt)).toEqual([]);
    t.handleStreamFrame(textDelta('accepted'));
    t.handle(assistantMessage('accepted'));
    const final = updates(t.handle(turnEnd({ kind: 'completed' })))[0];
    expect(textPartOf(final.status?.message)).toBe('ok🐳accepted');
  });

  it('ignores non-visible chunk types, frame brackets, and log-only events', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    expect(
      t.handleStreamFrame(frame({ type: 'block-start', index: 0, blockType: 'text' })),
    ).toEqual([]);
    // start/end brackets share the same `type !== 'chunk'` guard — one covers both.
    expect(t.handleStreamFrame({ type: 'start' } as never)).toEqual([]);
    expect(t.handle(event('step/start', { turn: 1, step: 1 }))).toEqual([]);
    expect(t.handle(event('session/end-seed', {}))).toEqual([]);
  });

  it('serializes tool calls and results as data parts, pairing by callId', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    const call = updates(
      t.handle(
        event('tool/call', {
          turn: 1,
          step: 1,
          callId: 'c1' as ToolCallId,
          name: 'bash',
          arguments: '{"cmd":"ls"}',
        }),
      ),
    );
    expect(call[0].metadata?.dshAgent).toEqual({ kind: 'tool-call' });
    const callPart = call[0].status?.message?.parts[0];
    expect(callPart?.content?.$case === 'data' && callPart.content.value).toEqual({
      callId: 'c1',
      name: 'bash',
      arguments: '{"cmd":"ls"}',
    });

    const result = updates(
      t.handle(
        event('tool/result', {
          turn: 1,
          step: 1,
          message: {
            id: 'm2',
            role: 'tool',
            toolCallId: 'c1',
            content: [{ type: 'text', text: 'file.txt' }],
            source: { kind: 'tool', callId: 'c1' },
          },
        } as never),
      ),
    );
    expect(result[0].metadata?.dshAgent).toEqual({ kind: 'tool-result' });
    const resultPart = result[0].status?.message?.parts[0];
    expect(resultPart?.content?.$case === 'data' && resultPart.content.value).toEqual({
      callId: 'c1',
      name: 'bash',
      result: 'file.txt',
      isError: false,
    });
  });

  it('marks errored tool results', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    const out = updates(
      t.handle(
        event('tool/result', {
          turn: 1,
          step: 1,
          message: {
            id: 'm3',
            role: 'tool',
            toolCallId: 'c9',
            content: [{ type: 'text', text: 'boom' }],
            isError: true,
            source: { kind: 'tool', callId: 'c9' },
          },
          error: { name: 'PolicyError', code: 'POLICY_DENIED', reason: 'npm is not allowed' },
        } as never),
      ),
    );
    const part = out[0].status?.message?.parts[0];
    const data = part?.content?.$case === 'data' ? part.content.value : undefined;
    expect(data.isError).toBe(true);
    expect(data.error).toBe('PolicyError: POLICY_DENIED');
    expect(data.errorReason).toBe('npm is not allowed');
  });

  it('ends a completed turn input-required (continuable) with the assembled text and usage', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    t.handleStreamFrame(textDelta('partial '));
    t.handle(assistantMessage('partial answer', { inputTokens: 10, outputTokens: 5 }));
    t.handle(
      assistantMessage(' and more', { inputTokens: 4, outputTokens: 2, reasoningTokens: 7 }),
    );
    const final = updates(t.handle(turnEnd({ kind: 'completed' })));
    expect(final).toHaveLength(1);
    expect(final[0].status?.state).toBe(TaskState.TASK_STATE_INPUT_REQUIRED);
    expect(final[0].metadata?.dshAgent).toEqual({ kind: 'state-change', reason: 'completed' });
    expect(final[0].metadata?.usage).toEqual({
      inputTokens: 14,
      outputTokens: 7,
      reasoningTokens: 7,
    });
    // the final message carries the authoritative assembled text so blocking
    // SendMessage clients read the answer from the final task status
    expect(textPartOf(final[0].status?.message)).toBe('partial answer and more');
  });

  it('includes each discarded request once using its final usage sample', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    const sample = (outputTokens: number) => ({
      type: 'chunk' as const,
      time: 1,
      chunk: {
        type: 'usage' as const,
        usage: { inputTokens: 10, outputTokens, totalTokens: 10 + outputTokens },
      },
    });
    t.handle(event('assistant/attempt', { turn: 1, step: 1, stream: [sample(1), sample(5)] }));
    t.handle(assistantMessage('accepted', sample(3).chunk.usage));
    const final = updates(t.handle(turnEnd({ kind: 'completed' })))[0];
    expect(final.metadata?.usage).toEqual({ inputTokens: 20, outputTokens: 8, totalTokens: 28 });
  });

  it('falls back to accumulated deltas when no assistant/message was recorded', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    t.handleStreamFrame(textDelta('streamed '));
    t.handleStreamFrame(textDelta('only'));
    const final = updates(t.handle(turnEnd({ kind: 'completed' })));
    expect(textPartOf(final[0].status?.message)).toBe('streamed only');
  });

  it('maps max-tokens to input-required with the reason recorded', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    const final = updates(t.handle(turnEnd({ kind: 'max-tokens' })));
    expect(final[0].status?.state).toBe(TaskState.TASK_STATE_INPUT_REQUIRED);
    expect(final[0].metadata?.dshAgent).toEqual({ kind: 'state-change', reason: 'max-tokens' });
  });

  it('maps aborted to canceled and error/blocked to failed', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    t.handle(turnStart());
    const canceled = updates(t.handle(turnEnd({ kind: 'aborted', reason: { kind: 'user' } })))[0];
    expect(canceled.status?.state).toBe(TaskState.TASK_STATE_CANCELED);
    expect(canceled.metadata?.dshAgent).toEqual({
      kind: 'state-change',
      reason: 'aborted',
      cause: 'user',
    });

    t.handle(turnStart(2));
    const failed = updates(
      t.handle(
        turnEnd(
          {
            kind: 'error',
            error: { message: 'provider down', name: 'LlmError', code: 'HTTP_500' } as never,
          },
          2,
        ),
      ),
    );
    expect(failed[0].status?.state).toBe(TaskState.TASK_STATE_FAILED);
    expect(failed[0].metadata?.error).toBe('provider down');
    expect(failed[0].metadata?.errorCode).toBe('HTTP_500');
    expect(textPartOf(failed[0].status?.message)).toBe('provider down');

    t.handle(turnStart(3));
    expect(updates(t.handle(turnEnd({ kind: 'blocked' }, 3)))[0].status?.state).toBe(
      TaskState.TASK_STATE_FAILED,
    );
  });

  it('ignores the crash-recovery interrupted marker', () => {
    const t = new SessionTranslator('task1', 'ctx1');
    expect(t.handle(turnEnd({ kind: 'interrupted' }))).toEqual([]);
  });

  it('builds terminal statusUpdates for the bridge/executor paths', () => {
    const event = terminalStatusUpdate('t', 'c', 'canceled', 'bye');
    expect(event.kind).toBe('statusUpdate');
    if (event.kind !== 'statusUpdate') throw new Error('unreachable');
    expect(event.data.status?.state).toBe(TaskState.TASK_STATE_CANCELED);
    expect(textPartOf(event.data.status?.message)).toBe('bye');
  });
});
