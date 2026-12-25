/**
 * Coalesce high-frequency live text and reasoning deltas before they reach the
 * SDK ResultManager. The SDK loads and deep-clones the whole task for every
 * status update; on a long task, emitting one update per token turns that into
 * O(history) work per token and starves the host event loop.
 *
 * Coalescing keeps the protocol shape: updates for one message keep its
 * `messageId` and a single text part, whose value is the concatenated delta.
 * A pending update is always flushed before any other event, before `finished`,
 * and on a timer so a quiet stream still makes progress visible.
 */

import { TaskState } from '@a2a-js/sdk';
import { AgentEvent, type AgentExecutionEvent, type ExecutionEventBus } from '@a2a-js/sdk/server';

type StatusUpdateEvent = Extract<AgentExecutionEvent, { kind: 'statusUpdate' }>;
type StatusUpdateListener = (event: AgentExecutionEvent) => void;
type FinishedListener = () => void;

interface StreamDelta {
  taskId: string;
  kind: 'text-content' | 'thought';
  messageId: string;
  text: string;
}

interface PendingUpdate {
  key: string;
  event: StatusUpdateEvent;
  text: string;
}

function streamDelta(event: AgentExecutionEvent): StreamDelta | undefined {
  if (event.kind !== 'statusUpdate') return;
  if (event.data.status?.state !== TaskState.TASK_STATE_WORKING) return;
  const metadata = event.data.metadata as { dshAgent?: { kind?: unknown } } | undefined;
  const kind = metadata?.dshAgent?.kind;
  if (kind !== 'text-content' && kind !== 'thought') return;
  const message = event.data.status.message;
  if (message?.parts.length !== 1) return;
  const content = message.parts[0]?.content;
  if (content?.$case !== 'text') return;
  return { taskId: event.data.taskId, kind, messageId: message.messageId, text: content.value };
}

/** Return a status update carrying the accumulated text under the latest delta's metadata. */
function withAccumulatedText(event: StatusUpdateEvent, text: string): StatusUpdateEvent {
  const { status } = event.data;
  const message = status!.message!;
  return AgentEvent.statusUpdate({
    ...event.data,
    status: {
      ...status!,
      message: {
        ...message,
        parts: [
          {
            ...message.parts[0]!,
            content: { $case: 'text', value: text },
          },
        ],
      },
    },
  }) as StatusUpdateEvent;
}

class StreamUpdateCoalescer implements ExecutionEventBus {
  private pending?: PendingUpdate;
  private timer?: ReturnType<typeof setTimeout>;

  constructor(
    private readonly inner: ExecutionEventBus,
    private readonly intervalMs: number,
  ) {}

  publish(event: AgentExecutionEvent): void {
    const delta = streamDelta(event);
    if (!delta) {
      this.flush();
      this.inner.publish(event);
      return;
    }
    const key = `${delta.taskId}\u0000${delta.kind}\u0000${delta.messageId}`;
    if (this.pending?.key === key) {
      const text = this.pending.text + delta.text;
      this.pending = {
        key,
        event: withAccumulatedText(event as StatusUpdateEvent, text),
        text,
      };
    } else {
      this.flush();
      this.pending = {
        key,
        event: withAccumulatedText(event as StatusUpdateEvent, delta.text),
        text: delta.text,
      };
    }
    // Timer starts at the first pending delta: flush by maximum wait, not by
    // debounce, so a continuous stream still receives regular progress.
    if (this.timer === undefined) {
      this.timer = setTimeout(() => {
        this.timer = undefined;
        this.flush();
      }, this.intervalMs);
      this.timer.unref?.();
    }
  }

  flush(): void {
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
    const pending = this.pending;
    this.pending = undefined;
    if (pending) this.inner.publish(pending.event);
  }

  finished(): void {
    this.flush();
    this.inner.finished();
  }

  on(eventName: 'event', listener: StatusUpdateListener): this;
  on(eventName: 'finished', listener: FinishedListener): this;
  on(eventName: 'event' | 'finished', listener: StatusUpdateListener | FinishedListener): this {
    if (eventName === 'event') this.inner.on('event', listener as StatusUpdateListener);
    else this.inner.on('finished', listener as FinishedListener);
    return this;
  }

  off(eventName: 'event', listener: StatusUpdateListener): this;
  off(eventName: 'finished', listener: FinishedListener): this;
  off(eventName: 'event' | 'finished', listener: StatusUpdateListener | FinishedListener): this {
    if (eventName === 'event') this.inner.off('event', listener as StatusUpdateListener);
    else this.inner.off('finished', listener as FinishedListener);
    return this;
  }

  once(eventName: 'event', listener: StatusUpdateListener): this;
  once(eventName: 'finished', listener: FinishedListener): this;
  once(eventName: 'event' | 'finished', listener: StatusUpdateListener | FinishedListener): this {
    if (eventName === 'event') this.inner.once('event', listener as StatusUpdateListener);
    else this.inner.once('finished', listener as FinishedListener);
    return this;
  }

  removeAllListeners(eventName?: 'event' | 'finished'): this {
    if (eventName === undefined) this.inner.removeAllListeners();
    else this.inner.removeAllListeners(eventName);
    return this;
  }
}

/**
 * Wrap an execution event bus with streamed-delta coalescing.
 * `intervalMs <= 0` returns the original bus, preserving per-delta delivery.
 */
export function coalesceStreamUpdates(
  bus: ExecutionEventBus,
  intervalMs: number,
): ExecutionEventBus {
  return intervalMs > 0 ? new StreamUpdateCoalescer(bus, intervalMs) : bus;
}

export function flushStreamUpdates(bus: ExecutionEventBus): void {
  if (bus instanceof StreamUpdateCoalescer) bus.flush();
}
