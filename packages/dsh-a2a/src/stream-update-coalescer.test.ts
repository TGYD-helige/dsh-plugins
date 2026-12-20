import { TaskState } from '@a2a-js/sdk';
import { AgentEvent, type AgentExecutionEvent, DefaultExecutionEventBus } from '@a2a-js/sdk/server';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { coalesceStreamUpdates } from './stream-update-coalescer.js';
import { agentTextMessage, terminalStatusUpdate } from './translator.js';

const delta = (
  text: string,
  kind: 'text-content' | 'thought' = 'text-content',
  messageId = 'reply',
): AgentExecutionEvent =>
  AgentEvent.statusUpdate({
    taskId: 't1',
    contextId: 'ctx1',
    status: {
      state: TaskState.TASK_STATE_WORKING,
      message: agentTextMessage('t1', 'ctx1', text, messageId),
      timestamp: new Date().toISOString(),
    },
    metadata: { dshAgent: { kind } },
  });

const textOf = (event: AgentExecutionEvent): string | undefined => {
  if (event.kind !== 'statusUpdate') return;
  const part = event.data.status?.message?.parts[0];
  return part?.content?.$case === 'text' ? part.content.value : undefined;
};

const messageIdOf = (event: AgentExecutionEvent): string | undefined => {
  if (event.kind !== 'statusUpdate') return;
  return event.data.status?.message?.messageId;
};

function collect(bus: ReturnType<typeof coalesceStreamUpdates>) {
  const seen: AgentExecutionEvent[] = [];
  let finished = 0;
  bus.on('event', (event) => seen.push(event));
  bus.on('finished', () => {
    finished += 1;
  });
  return { seen, finished: () => finished };
}

describe('coalesceStreamUpdates', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it('merges consecutive deltas for one message and flushes after the interval', () => {
    const bus = coalesceStreamUpdates(new DefaultExecutionEventBus(), 3000);
    const { seen } = collect(bus);

    bus.publish(delta('hel'));
    bus.publish(delta('lo '));
    bus.publish(delta('world'));
    expect(seen).toHaveLength(0);
    vi.advanceTimersByTime(2999);
    expect(seen).toHaveLength(0);
    vi.advanceTimersByTime(1);
    expect(seen).toHaveLength(1);
    expect(textOf(seen[0]!)).toBe('hello world');
    expect(messageIdOf(seen[0]!)).toBe('reply');
  });

  it('flushes by maximum wait rather than waiting for quiet, then starts a new window', () => {
    const inner = new DefaultExecutionEventBus();
    const bus = coalesceStreamUpdates(inner, 3000);
    const { seen } = collect(bus);

    bus.publish(delta('a'));
    vi.advanceTimersByTime(1500);
    bus.publish(delta('b'));
    vi.advanceTimersByTime(1499);
    expect(seen).toHaveLength(0);
    vi.advanceTimersByTime(1);
    expect(seen.map(textOf)).toEqual(['ab']);

    bus.publish(delta('c'));
    vi.advanceTimersByTime(3000);
    expect(seen.map(textOf)).toEqual(['ab', 'c']);
  });

  it('flushes pending text before a non-delta event and keeps publication order', () => {
    const inner = new DefaultExecutionEventBus();
    const bus = coalesceStreamUpdates(inner, 3000);
    const { seen } = collect(bus);

    bus.publish(delta('first'));
    bus.publish(delta(' second'));
    const terminal = terminalStatusUpdate('t1', 'ctx1', 'failed', 'stop');
    bus.publish(terminal);

    expect(seen).toHaveLength(2);
    expect(textOf(seen[0]!)).toBe('first second');
    expect(seen[1]).toBe(terminal);
    vi.advanceTimersByTime(3000);
    expect(seen).toHaveLength(2);
  });

  it('keeps text and reasoning updates separate and flushes when the kind changes', () => {
    const inner = new DefaultExecutionEventBus();
    const bus = coalesceStreamUpdates(inner, 3000);
    const { seen } = collect(bus);

    bus.publish(delta('thinking', 'thought', 'thought-1'));
    bus.publish(delta('ans', 'text-content', 'reply-1'));
    bus.publish(delta('wer', 'text-content', 'reply-1'));

    expect(seen.map(textOf)).toEqual(['thinking']);
    expect(messageIdOf(seen[0]!)).toBe('thought-1');
    vi.advanceTimersByTime(3000);
    expect(seen.map(textOf)).toEqual(['thinking', 'answer']);
    expect(messageIdOf(seen[1]!)).toBe('reply-1');
  });

  it('flushes on finished and cancels the pending timer', () => {
    const inner = new DefaultExecutionEventBus();
    const bus = coalesceStreamUpdates(inner, 3000);
    const { seen, finished } = collect(bus);

    bus.publish(delta('tail'));
    bus.finished();
    expect(seen.map(textOf)).toEqual(['tail']);
    expect(finished()).toBe(1);
    vi.advanceTimersByTime(10_000);
    expect(seen).toHaveLength(1);
  });

  it('returns the original bus and keeps per-delta delivery when disabled', () => {
    const inner = new DefaultExecutionEventBus();
    const bus = coalesceStreamUpdates(inner, 0);
    expect(bus).toBe(inner);
    const { seen } = collect(bus);

    bus.publish(delta('a'));
    bus.publish(delta('b'));
    expect(seen.map(textOf)).toEqual(['a', 'b']);
  });
});
