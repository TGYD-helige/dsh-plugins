import type { Context } from '@deepseek-ai/cordis';
import type { ContentBlock } from '@deepseek-ai/dsh-llm';
import type { CollectorConfig, ObservationHandle } from './collector.js';
import { displayBlocks } from './media.js';
import type { InstrumentationReporter } from './types.js';
/** Trace input/output text: the message's text blocks, joined. */
export function messageText(message: { content: readonly ContentBlock[] }): string | undefined {
  const text = message.content.flatMap((block) => (block.type === 'text' ? [block.text] : []));
  return text.length > 0 ? text.join('\n') : undefined;
}

export function createMediaTracker(
  ctx: Context,
  config: CollectorConfig,
  reporter: InstrumentationReporter,
  diagnostic: string,
  parentOf: (id: string) => string | undefined,
) {
  type Handle =
    | NonNullable<ObservationHandle>
    | NonNullable<ReturnType<InstrumentationReporter['startGeneration']>>;
  const pendingMedia = new Map<Promise<void>, readonly string[]>();
  const mediaFor = new WeakMap<Handle, { pending: Promise<void>; sessions: readonly string[] }>();
  const mediaOptions = {
    enabled: config.captureContent && !!config.captureMedia && config.mediaEnabled !== false,
    maxBytes: config.maxMediaBytes ?? 5 * 1024 * 1024,
    timeoutMs: config.mediaTimeoutMs ?? 5000,
  };

  function mediaSessions(sessionId: string | undefined): string[] {
    const owners: string[] = [];
    while (sessionId && !owners.includes(sessionId)) {
      owners.push(sessionId);
      sessionId = parentOf(sessionId);
    }
    return owners;
  }

  function trackMedia(task: Promise<void>, owners: readonly string[]): Promise<void> {
    const pending = task.catch((error) => {
      console.error(`[${diagnostic}] media finalization failed:`, error);
    });
    pendingMedia.set(pending, owners);
    void pending.then(() => pendingMedia.delete(pending));
    return pending;
  }

  function enrichInput(
    handle: Handle | null,
    input: Promise<unknown>,
    sessionId: string | undefined,
  ): void {
    if (!handle) return;
    const owners = mediaSessions(sessionId);
    mediaFor.set(handle, {
      pending: trackMedia(
        input.then((value) => reporter.updateSpan(handle, { input: value })),
        owners,
      ),
      sessions: owners,
    });
  }

  function afterMedia(
    handle: Handle | null,
    close: (endedAt: Date) => void,
    endedAt = new Date(),
  ): void {
    const task = handle ? mediaFor.get(handle) : undefined;
    if (task)
      trackMedia(
        task.pending.then(() => close(endedAt)),
        task.sessions,
      );
    else close(endedAt);
  }

  function setMessageInput(
    handle: ObservationHandle,
    content: readonly ContentBlock[],
    sessionId: string,
  ): void {
    if (content.some((block) => block.type !== 'text')) {
      enrichInput(handle, displayBlocks(content, ctx.get('attachments'), mediaOptions), sessionId);
    } else reporter.updateSpan(handle, { input: messageText({ content }) });
  }

  async function drainMedia(sessionId?: string): Promise<void> {
    for (;;) {
      // Session-less observations have no narrower durability checkpoint.
      const pending = [...pendingMedia]
        .filter(([, owners]) => !sessionId || !owners.length || owners.includes(sessionId))
        .map(([task]) => task);
      if (!pending.length) return;
      await Promise.all(pending);
    }
  }

  return {
    mediaOptions,
    trackMedia,
    mediaSessions,
    enrichInput,
    afterMedia,
    setMessageInput,
    drainMedia,
  };
}
export type MediaTracker = ReturnType<typeof createMediaTracker>;
