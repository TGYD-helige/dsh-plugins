import { AsyncLocalStorage } from 'node:async_hooks';
import type { Context } from '@deepseek-ai/cordis';
import type { SessionEvent, SessionHeader, SessionId } from '@deepseek-ai/dsh-session';
import {
  assertContiguous,
  assertStoredId,
  materializeAppendBatch,
  type SessionAccess,
  SessionPersistence,
  type SessionPersistenceCreateOptions,
  type SessionPersistenceOpenOptions,
  type SessionPersistenceReserveDeletionOptions,
  type SessionPersistenceSnapshot,
} from '@deepseek-ai/dsh-session-persistence';
import * as jsonl from '@deepseek-ai/dsh-session-persistence-jsonl';

export const name = 'dsh-storage-persistence';
export const inject = [];
export const Config: typeof jsonl.Config = jsonl.Config;
type Load = () => Promise<{ header: SessionHeader; events: readonly SessionEvent[] } | undefined>;
const source = new AsyncLocalStorage<{ id: SessionId; load: Load }>();

/** Only the authorized request may supply a database reader for this exact session. */
export function withSessionSource<T>(id: SessionId, load: Load, read: () => Promise<T>) {
  return source.run({ id, load }, read);
}

export async function importMissing(
  local: SessionPersistence,
  id: SessionId,
  load: Load,
): Promise<SessionPersistenceSnapshot | undefined> {
  const snapshot = await local.stat(id);
  if (snapshot) return snapshot;
  const saved = await load();
  if (!saved) return;
  assertStoredId(id, saved.header);
  const events = materializeAppendBatch(saved.events);
  assertContiguous(id, events, 0);
  const handle = await local.create(saved.header);
  try {
    await handle.append(events);
    await handle.flush();
  } finally {
    await handle.close();
  }
}

class DatabasePersistence extends SessionPersistence {
  override readonly persistenceId;
  private readonly pending = new Map<
    SessionId,
    { readers: number; work: ReturnType<typeof importMissing> }
  >();
  constructor(
    ctx: Context,
    private readonly local: SessionPersistence,
  ) {
    super(ctx);
    this.persistenceId = local.persistenceId;
  }
  private async recover(id: SessionId, signal?: AbortSignal) {
    signal?.throwIfAborted();
    const request = source.getStore();
    if (request?.id !== id) return;
    let entry = this.pending.get(id);
    if (!entry) {
      const pending: { readers: number; work: ReturnType<typeof importMissing> } = {
        readers: 0,
        work: importMissing(this.local, id, async () => {
          if (!pending.readers) return;
          const saved = await request.load();
          return pending.readers ? saved : undefined;
        }).finally(() => this.pending.delete(id)),
      };
      this.pending.set(id, pending);
      entry = pending;
    }
    entry.readers++;
    let cancel: (() => void) | undefined;
    try {
      if (!signal) return await entry.work;
      const aborted = new Promise<never>((_, reject) => {
        cancel = () => reject(signal.reason);
        signal.addEventListener('abort', cancel, { once: true });
      });
      return await Promise.race([entry.work, aborted]);
    } finally {
      entry.readers--;
      if (cancel) signal?.removeEventListener('abort', cancel);
    }
  }
  async stat(id: SessionId, options?: SessionPersistenceOpenOptions) {
    const snapshot = await this.recover(id, options?.signal);
    options?.signal?.throwIfAborted();
    return snapshot ?? this.local.stat(id, options);
  }
  async open(id: SessionId, access: SessionAccess, options?: SessionPersistenceOpenOptions) {
    await this.recover(id, options?.signal);
    return this.local.open(id, access, options);
  }
  create(header: SessionHeader, options?: SessionPersistenceCreateOptions) {
    return this.local.create(header, options);
  }
  flush() {
    return this.local.flush();
  }
  override drainFlushed() {
    this.local.drainFlushed();
  }
  list(options?: SessionPersistenceOpenOptions) {
    return this.local.list(options);
  }
  capabilities() {
    return this.local.capabilities();
  }
  reserveDeletion(id: SessionId, options?: SessionPersistenceReserveDeletionOptions) {
    return this.local.reserveDeletion(id, options);
  }
}

export async function apply(ctx: Context, config: jsonl.Config) {
  const local = ctx.isolate('sessionPersistence');
  await jsonl.apply(local, config);
  new DatabasePersistence(ctx, local.get('sessionPersistence')!);
}
