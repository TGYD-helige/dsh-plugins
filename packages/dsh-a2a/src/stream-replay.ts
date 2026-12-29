import { type Message, TaskState } from '@a2a-js/sdk';
import type { AgentExecutionEvent } from '@a2a-js/sdk/server';

export function textOf(message?: Message) {
  const content = message?.parts[0]?.content;
  return content?.$case === 'text' ? content.value : undefined;
}

export function withText(message: Message, value: string): Message {
  return {
    ...message,
    parts: [{ ...message.parts[0], content: { $case: 'text', value } }, ...message.parts.slice(1)],
  };
}

/** Keep adjacent deltas separate from published objects until a subscriber needs the text. */
export class StreamReplay {
  private events: AgentExecutionEvent[] = [];
  private chunks: string[] = [];
  private messageId?: string;

  clear() {
    this.events = [];
    this.chunks = [];
    this.messageId = undefined;
  }

  push(event: AgentExecutionEvent) {
    const status = event.kind === 'statusUpdate' ? event.data.status : undefined;
    if (
      event.kind === 'task' ||
      (status?.state !== undefined &&
        status.state !== TaskState.TASK_STATE_WORKING &&
        status.state !== TaskState.TASK_STATE_SUBMITTED)
    )
      this.clear();
    const message = status?.state === TaskState.TASK_STATE_WORKING ? status.message : undefined;
    const text = textOf(message);
    if (message && text !== undefined && this.messageId === message.messageId) {
      this.chunks.push(text);
      this.events[this.events.length - 1] = event;
      return;
    }
    this.compact();
    this.events.push(event);
    this.messageId = text === undefined ? undefined : message?.messageId;
    this.chunks = text === undefined ? [] : [text];
  }

  private compact() {
    if (this.chunks.length < 2) return;
    const last = this.events.at(-1);
    if (last?.kind === 'statusUpdate' && last.data.status?.message) {
      const status = last.data.status;
      const value = this.chunks.join('');
      this.chunks = [value];
      this.events[this.events.length - 1] = {
        ...last,
        data: {
          ...last.data,
          status: { ...status, message: withText(last.data.status.message, value) },
        },
      };
    }
  }

  snapshot() {
    this.compact();
    return this.events.slice();
  }
}
