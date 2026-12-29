import { Message, type TaskState } from '@a2a-js/sdk';
import type { UserMessage } from '@deepseek-ai/dsh-llm/types';
import type { SessionEvent } from '@deepseek-ai/dsh-session';

type Source = Extract<UserMessage['source'], { kind: 'a2a' }>;

/** Index original session sources without keeping execution handles or cloned histories. */
export class InboxHistory {
  readonly retired = new Map<string, TaskState>();
  private readonly sources = new Map<string, { source: Source; committed: boolean }>();

  record(event: SessionEvent) {
    if (event.type === 'user/message') this.remember(event.data.source, true);
    if (event.type === 'agent/inbox/spliced')
      for (const item of event.data.inserted) this.remember(item.source, false);
  }

  remember(source: UserMessage['source'], committed: boolean, id?: string) {
    if (source?.kind !== 'a2a') return;
    if (!id) {
      try {
        id = JSON.parse(source.message).messageId;
      } catch (error) {
        console.error('[dsh-a2a] invalid historical message source:', error);
        return;
      }
    }
    // A committed user message takes precedence over later queue edits.
    if (typeof id === 'string' && !this.sources.get(id)?.committed)
      this.sources.set(id, { source, committed });
  }

  owner(messageId: string) {
    const entry = this.sources.get(messageId);
    if (!entry) return;
    return {
      taskId: entry.source.taskId,
      message: Message.fromJSON(JSON.parse(entry.source.message)),
      fromSplice: !entry.committed,
    };
  }
}
