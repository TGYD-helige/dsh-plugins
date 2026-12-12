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
  private readonly pending = new Map<SessionId, Promise<SessionPersistenceSnapshot | undefined>>();
  constructor(
    ctx: Context,
    private readonly local: SessionPersistence,
  ) {
    super(ctx);
  }
  private async recover(id: SessionId) {
    const request = source.getStore();
    if (request?.id !== id) return;
    const inflight = this.pending.get(id);
    if (inflight) return inflight;
    const work = importMissing(this.local, id, request.load);
    this.pending.set(id, work);
    try {
      return await work;
    } finally {
      this.pending.delete(id);
    }
  }
  async stat(id: SessionId, options?: SessionPersistenceOpenOptions) {
    options?.signal?.throwIfAborted();
    const snapshot = await this.recover(id);
    options?.signal?.throwIfAborted();
    return snapshot ?? this.local.stat(id, options);
  }
  async open(id: SessionId, access: SessionAccess, options?: SessionPersistenceOpenOptions) {
    options?.signal?.throwIfAborted();
    await this.recover(id);
    return this.local.open(id, access, options);
  }
  create(header: SessionHeader, options?: SessionPersistenceCreateOptions) {
    return this.local.create(header, options);
  }
  flush() {
    return this.local.flush();
  }
  list(options?: SessionPersistenceOpenOptions) {
    return this.local.list(options);
  }
}

export async function apply(ctx: Context, config: jsonl.Config) {
  const local = ctx.isolate('sessionPersistence');
  await jsonl.apply(local, config);
  new DatabasePersistence(ctx, local.get('sessionPersistence')!);
}
