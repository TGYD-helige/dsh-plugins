/**
 * dsh-storage — mirrors the dsh session event stream into the ai_messages /
 * ai_chat_histories tables (MySQL/PostgreSQL/SQLite/SQL Server).
 *
 * Design: dsh's own session persistence (JSONL/SQLite) stays authoritative.
 * This plugin taps `session/event` (the same seam the built-in persistence
 * coordinator uses) and projects events into MessageRow / SessionRow shaped
 * after the source project's ai_messages / ai_chat_histories tables.
 *
 * A2A task state (task metadata in Redis, workspace archives in GCS) is NOT
 * here — that belongs to the A2A layer, see dsh-a2a's TaskStore backends.
 *
 * Resume caveat (docs/subsystems/persistence.md): constructor seeds do not
 * emit events. On agent resume, only events >= `session.firstLiveSeq` fire
 * on this stream — historical rows must come from the database itself, not
 * from replaying the tap.
 *
 * @module dsh-storage
 */

import type { Context } from '@deepseek-ai/cordis';
import type {} from '@deepseek-ai/dsh-session';
import type { SessionPersistence } from '@deepseek-ai/dsh-session-persistence';
import Schema from '@deepseek-ai/schemastery';
import {
  AttachmentSyncManager,
  type EnsureLocalAttachmentResult,
  extractAttachmentRefsFromEvent,
  type FileAttachmentRefLike,
  type ImageAttachmentRefLike,
  type NativeAttachmentStoreLike,
  type TypedAttachmentRef,
} from './archive/attachments.js';
import {
  type PrepareSessionOptions,
  type PrepareSessionResult,
  SessionPreparer,
} from './archive/prepare.js';
import { fixedS3DestinationId, S3ArchiveTransport } from './archive/s3-transport.js';
import {
  type ArchiveDestination,
  ArchiveDestinationRouter,
  type ArchivePluginConfig,
  type DshArchiveResolverService,
  type GetObjectParams,
  type GetObjectResult,
  type HeadObjectParams,
  type HeadObjectResult,
  LocalSessionOwnership,
  type ObjectStorageTransport,
  type PutObjectParams,
  type PutObjectResult,
  type S3ArchiveConfig,
} from './archive/transport.js';
import {
  SessionArchiveWorker,
  type SyncSessionOptions,
  type SyncSessionOutcome,
} from './archive/worker.js';
import { BackendRouter, normalizeScope, scopedSessionKey } from './backend-router.js';
import {
  createDatabaseBackend,
  type DatabaseBackendAdapterOptions,
  type DatabaseBackendBaseOptions,
  type DatabaseBackendConfig,
  type DatabaseBackendOptions,
  type DatabaseBackendUrlOptions,
  type DatabaseProvider,
} from './backends/database.js';
import { compressionSnapshot } from './compaction.js';
import { replayAssistant } from './message-results.js';
import { mergeToolResult, projectEvent, toolResultCallId, usageSampleOf } from './projector.js';
import { SessionScopeRegistry } from './scope-registry.js';
import type {
  ArchivedAttachmentEntry,
  CommitArchiveInput,
  CommitArchiveResult,
  DshStorageResolverService,
  MessageRow,
  PruneArchivedMessagesInput,
  PruneArchivedMessagesResult,
  ScopedOperationOptions,
  SessionArchiveRecord,
  SessionRow,
  StorageBackend,
  StorageBackendLease,
  StorageScope,
  VerifiedCompactionCheckpoint,
  VerifiedToolResult,
} from './types.js';
import { staleMessageCode, toolWrite } from './types.js';

export type {
  ArchiveDestination,
  ArchivedAttachmentEntry,
  ArchivePluginConfig,
  CommitArchiveInput,
  CommitArchiveResult,
  DatabaseBackendAdapterOptions,
  DatabaseBackendBaseOptions,
  DatabaseBackendConfig,
  DatabaseBackendOptions,
  DatabaseBackendUrlOptions,
  DatabaseProvider,
  DshArchiveResolverService,
  DshStorageResolverService,
  EnsureLocalAttachmentResult,
  FileAttachmentRefLike,
  GetObjectParams,
  GetObjectResult,
  HeadObjectParams,
  HeadObjectResult,
  ImageAttachmentRefLike,
  MessageRow,
  NativeAttachmentStoreLike,
  ObjectStorageTransport,
  PrepareSessionOptions,
  PrepareSessionResult,
  PruneArchivedMessagesInput,
  PruneArchivedMessagesResult,
  PutObjectParams,
  PutObjectResult,
  S3ArchiveConfig,
  ScopedOperationOptions,
  SessionArchiveRecord,
  SessionRow,
  StorageBackend,
  StorageBackendLease,
  StorageScope,
  SyncSessionOptions,
  SyncSessionOutcome,
  TypedAttachmentRef,
  VerifiedCompactionCheckpoint,
  VerifiedToolResult,
};
export { createDatabaseBackend };

declare module '@deepseek-ai/cordis' {
  interface Context {
    dshStorage?: DshStorageService;
    dshStorageResolver?: DshStorageResolverService;
    dshArchiveResolver?: DshArchiveResolverService;
    dshArchiveTransport?: ObjectStorageTransport;
  }
}

export const name = 'dsh-storage';

// Event-tap only: no hard service dependency. Add 'sessionPersistence' to
// `inject` if you want fail-fast when persistence is not composed.
export const inject = [] as string[];

export const Config = Schema.object({
  enabled: Schema.boolean().default(false),
  database: Schema.object({
    enabled: Schema.boolean().default(false),
    provider: Schema.union(['mysql', 'postgresql', 'sqlite', 'sqlserver'] as const).default(
      'sqlite',
    ),
    url: Schema.string().role('secret').default(''),
    legacyMessageIds: Schema.boolean().default(false),
  }),
  archive: Schema.object({
    enabled: Schema.boolean().default(false),
    provider: Schema.union(['s3', 'custom'] as const).default('s3'),
    persistenceRoot: Schema.string().default(''),
    s3: Schema.object({
      endpoint: Schema.string().default(''),
      region: Schema.string().default('us-east-1'),
      bucket: Schema.string().default(''),
      prefix: Schema.string().default(''),
      forcePathStyle: Schema.boolean().default(false),
      accessKeyId: Schema.string().role('secret').default(''),
      secretAccessKey: Schema.string().role('secret').default(''),
      sessionToken: Schema.string().role('secret').default(''),
    }).default({
      endpoint: '',
      region: 'us-east-1',
      bucket: '',
      prefix: '',
      forcePathStyle: false,
      accessKeyId: '',
      secretAccessKey: '',
      sessionToken: '',
    }),
    triggers: Schema.object({
      compaction: Schema.boolean().default(true),
      sessionRollover: Schema.boolean().default(true),
      turnDebounceMs: Schema.number().default(0),
    }).default({
      compaction: true,
      sessionRollover: true,
      turnDebounceMs: 0,
    }),
    retention: Schema.object({
      pruneArchivedMessages: Schema.boolean().default(false),
    }).default({
      pruneArchivedMessages: false,
    }),
  }).default({
    enabled: false,
    provider: 's3',
    persistenceRoot: '',
    s3: {
      endpoint: '',
      region: 'us-east-1',
      bucket: '',
      prefix: '',
      forcePathStyle: false,
      accessKeyId: '',
      secretAccessKey: '',
      sessionToken: '',
    },
    triggers: {
      compaction: true,
      sessionRollover: true,
      turnDebounceMs: 0,
    },
    retention: {
      pruneArchivedMessages: false,
    },
  }),
});

export interface StoragePluginConfig {
  enabled: boolean;
  database: {
    enabled: boolean;
    provider: DatabaseProvider;
    url: string;
    legacyMessageIds?: boolean;
  };
  archive?: Partial<Omit<ArchivePluginConfig, 's3' | 'triggers' | 'retention'>> & {
    persistenceRoot?: string;
    s3?: Partial<S3ArchiveConfig>;
    triggers?: Partial<ArchivePluginConfig['triggers']>;
    retention?: Partial<ArchivePluginConfig['retention']>;
  };
}

/** Explicit service API for scope binding, archival, preparation, and session-clear flows. */
export interface DshStorageService {
  /**
   * Bind an opaque, stable storage scope to an authorized live Session before
   * its first event. Returns an unbind function.
   */
  bindSession(session: object, scope: StorageScope): () => void;
  /** Inspect the scope currently bound to a live Session, if any. */
  getSessionScope(session: object): StorageScope | undefined;
  /**
   * Archive active messages for a session.
   * In dynamic mode, `options.scope` is required (fails closed if omitted).
   */
  archiveSession(sessionId: string, options?: ScopedOperationOptions): Promise<string | null>;
  /** Prepare a session before its first writer opens (local hit, archive restore, or verified SQL seed). */
  prepareSession(sessionId: string, options?: PrepareSessionOptions): Promise<PrepareSessionResult>;
  /** Request an immediate verified whole-file sync for a session. */
  requestSync(sessionId: string, options?: SyncSessionOptions): Promise<SyncSessionOutcome>;
  /** Wait for all pending debounced and in-flight archive jobs, reporting any failures. */
  drainArchive(): Promise<void>;
  /** Ensure one authorized attachment exists locally and passes native DSH verification. */
  ensureLocalAttachment(
    sessionId: string,
    ref: TypedAttachmentRef,
    options?: { scope?: StorageScope; signal?: AbortSignal },
  ): Promise<EnsureLocalAttachmentResult>;
}

/** Per-session live rollup used to maintain the session row. */
interface SessionAccum {
  messageCount: number;
  totalTokens: number;
  title?: string;
  firstMessageAt?: Date;
  lastMessageAt?: Date;
  /** Existing history-row metadata, preserved verbatim across our writes. */
  metadata: Record<string, unknown>;
  /**
   * The highest committed usage event sequence and its sample. Session event
   * sequences are ordered, so this bounded high-water mark rejects redelivery
   * without retaining every seen ID; different attempts on one step still add.
   * Persisted in the row's metadata as `dsh-storage:lastUsage` (namespaced —
   * other writers' fields survive).
   */
  usageSample?: { key: string; input: number; output: number };
  /**
   * Logical database target that supplied this cached rollup (dynamic mode).
   * If a subsequent lease points to a different targetId, cached totals and
   * tool-call mappings are discarded and re-seeded from the new database.
   */
  targetId?: string;
}

/** Metadata key for our usage bookkeeping — namespaced so other writers' fields never collide with it. */
const LAST_USAGE_KEY = 'dsh-storage:lastUsage';
const TOKEN_BASELINE_KEY = 'dsh-storage:token-baseline';
const MESSAGE_COUNT_BASELINE_KEY = 'dsh-storage:message-count-baseline';
const ARCHIVE_IN_PROGRESS = 'dsh-storage:archive-in-progress';
const PARENT_SESSION_KEY = 'dsh-storage:parentSessionId';

/** Shape-guarded restore of our usage sample from arbitrary metadata. */
function usageSampleOfMetadata(value: unknown): SessionAccum['usageSample'] {
  const v = value as { key?: unknown; input?: unknown; output?: unknown } | null;
  return v &&
    typeof v.key === 'string' &&
    typeof v.input === 'number' &&
    typeof v.output === 'number'
    ? { key: v.key, input: v.input, output: v.output }
    : undefined;
}

export function apply(ctx: Context, config: StoragePluginConfig): void {
  // Lifecycle: this cordis fork has no 'ready'/'dispose' events — startup
  // work goes in ctx.effect() (runs immediately at plugin load; the returned
  // disposer runs on fiber unload at shutdown). Event taps verified against
  // @deepseek-ai/dsh-session@0.1.6-alpha.2: session/event(session, event),
  // session/disposed(session), and the awaited session/flush(session)
  // durability checkpoint. The type-only import above registers the event
  // names; handler params stay `any` because storage also mirrors
  // plugin-owned event types (e.g. session/title) it does not depend on.
  if (!config.enabled) return;

  const resolver = ctx.get('dshStorageResolver') as DshStorageResolverService | undefined;
  const hasFixedDatabase = Boolean(config.database.enabled && config.database.url.trim());
  if (!resolver && !hasFixedDatabase) return;

  const archiveEnabled = Boolean(config.archive?.enabled);
  const pruneRequested = Boolean(config.archive?.retention?.pruneArchivedMessages);
  if (pruneRequested && !archiveEnabled) {
    throw new Error('dsh-storage: pruneArchivedMessages requires archive.enabled to be true');
  }

  // Row writes are fire-and-forget during the run, but tracked so the
  // session/flush checkpoint and shutdown can drain them — a one-shot
  // (headless) run would otherwise lose the tail events to process exit.
  const pending = new Set<Promise<void>>();

  function track(task: Promise<void>): Promise<void> {
    pending.add(task);
    void task.then(
      () => pending.delete(task),
      () => pending.delete(task),
    );
    return task;
  }

  const router = new BackendRouter({
    resolver,
    fixedBackend: resolver
      ? undefined
      : createDatabaseBackend({
          provider: config.database.provider,
          url: config.database.url,
          ...(config.database.legacyMessageIds ? { legacyMessageIds: true } : {}),
        }),
    track,
  });

  // Initialize object-storage archival components ONLY when archive.enabled is true.
  // When archival is off, no S3 client or SDK is loaded and ai_session_archives is untouched.
  let destinationRouter: ArchiveDestinationRouter | undefined;
  let attachmentSync: AttachmentSyncManager | undefined;
  let archiveWorker: SessionArchiveWorker | undefined;
  let sessionPreparer: SessionPreparer | undefined;
  const localOwnership = new LocalSessionOwnership();
  const pendingSqlSeedProvenance = new Set<string>();
  const sessionDestinations = new Map<string, string>();
  const pendingArchiveTriggers = new Set<Promise<void>>();
  const childSessions = new Set<string>();
  /** Changed child sessions not yet handed off to `archiveWorker` (worker owns retries once scheduled). */
  const dirtyChildSessions = new Map<
    string,
    { scope: StorageScope | undefined; sessionId: string }
  >();

  function trackArchiveTrigger(task: Promise<void>): void {
    pendingArchiveTriggers.add(task);
    void task.finally(() => pendingArchiveTriggers.delete(task));
  }

  function syncDirtyChild(scopedKey: string): void {
    const entry = dirtyChildSessions.get(scopedKey);
    if (!archiveWorker || !entry) return;
    dirtyChildSessions.delete(scopedKey);
    void archiveWorker
      .requestSync(entry.sessionId, { scope: entry.scope, reportOnDrain: true })
      .catch((error) => console.error('[dsh-storage] archive sync error:', error));
  }

  function scheduleDirtyChildren(): void {
    for (const key of [...dirtyChildSessions.keys()]) {
      syncDirtyChild(key);
    }
  }

  const archiveTriggers = {
    compaction: config.archive?.triggers?.compaction ?? true,
    sessionRollover: config.archive?.triggers?.sessionRollover ?? true,
    turnDebounceMs: config.archive?.triggers?.turnDebounceMs ?? 0,
  };

  if (archiveEnabled) {
    const archiveResolver = ctx.get('dshArchiveResolver') as DshArchiveResolverService | undefined;
    const injectedTransport = ctx.get('dshArchiveTransport') as ObjectStorageTransport | undefined;
    const s3Config: S3ArchiveConfig = {
      endpoint: config.archive?.s3?.endpoint ?? '',
      region: config.archive?.s3?.region ?? 'us-east-1',
      bucket: config.archive?.s3?.bucket ?? '',
      prefix: config.archive?.s3?.prefix ?? '',
      forcePathStyle: Boolean(config.archive?.s3?.forcePathStyle),
      accessKeyId: config.archive?.s3?.accessKeyId ?? '',
      secretAccessKey: config.archive?.s3?.secretAccessKey ?? '',
      sessionToken: config.archive?.s3?.sessionToken ?? '',
    };

    let fixedDestination: ArchiveDestination | undefined;
    if (!archiveResolver) {
      if (injectedTransport) {
        fixedDestination = {
          destinationId: 'custom-transport',
          prefix: s3Config.prefix,
          transport: injectedTransport,
        };
      } else if ((config.archive?.provider ?? 's3') === 's3' && s3Config.bucket) {
        fixedDestination = {
          destinationId: fixedS3DestinationId(s3Config),
          prefix: s3Config.prefix,
          transport: new S3ArchiveTransport(s3Config),
        };
      }
    }

    destinationRouter = new ArchiveDestinationRouter({
      resolver: archiveResolver,
      fixedDestination,
    });

    const getPersistence = (): SessionPersistence | undefined =>
      ctx.get('sessionPersistence') as SessionPersistence | undefined;
    const configuredRoot = config.archive?.persistenceRoot || undefined;
    const resolveRoot = (): string | undefined =>
      configuredRoot ?? ((getPersistence() as any)?.config?.root as string | undefined);

    attachmentSync = new AttachmentSyncManager(
      () => ctx.get('attachments') as NativeAttachmentStoreLike | undefined,
      destinationRouter,
      sessionDestinations,
      async (scope, sessionId) =>
        router.withBackend(scope, async (backend) => {
          const row = await backend.readArchive?.(scope ?? '', sessionId);
          return row && row.revision > 0 && row.destinationId ? row.destinationId : undefined;
        }),
    );
    archiveWorker = new SessionArchiveWorker({
      backendRouter: router,
      destinationRouter,
      attachmentSync,
      getPersistence,
      get persistenceRoot() {
        return resolveRoot();
      },
      localOwnership,
      pendingSqlSeedProvenance,
      sessionDestinations,
      pruneArchivedMessages: pruneRequested,
    });
    sessionPreparer = new SessionPreparer({
      backendRouter: router,
      destinationRouter,
      getPersistence,
      get persistenceRoot() {
        return resolveRoot();
      },
      localOwnership,
      pendingSqlSeedProvenance,
      sessionDestinations,
      onVerifiedAttachments: (scope, sessionId, refs) => {
        attachmentSync?.authorizeSessionReferences(scope, sessionId, refs);
      },
    });
  }

  // All per-session state is keyed by (scope, sessionId) so distinct scopes with
  // overlapping session or tool IDs never share rollups, caches, batches, or queues.
  const sessions = new Map<string, SessionAccum>();
  const toolCallMessages = new Map<string, Map<string, string>>();
  function cachedSession(key: string, targetId: string | undefined) {
    const stored = sessions.get(key);
    if (stored?.targetId === targetId) return stored;
    sessions.delete(key);
    toolCallMessages.delete(key);
    return undefined;
  }

  const TOOL_CALL_CACHE_LIMIT = 1000;
  const requiresScope = router.isDynamic || Boolean(destinationRouter?.isDynamic);
  const scopeRegistry = new SessionScopeRegistry(requiresScope, resolver);

  function rememberToolCall(
    scopedKey: string,
    callId: string,
    messageId: string,
    fromResult: boolean,
  ) {
    const calls = toolCallMessages.get(scopedKey) ?? new Map<string, string>();
    if (fromResult && calls.has(callId)) return;
    // Bound each session's cache; Map iteration evicts the oldest insertion first.
    if (!calls.has(callId) && calls.size >= TOOL_CALL_CACHE_LIMIT) {
      const oldest = calls.keys().next().value;
      if (oldest !== undefined) calls.delete(oldest);
    }
    calls.set(callId, messageId);
    toolCallMessages.set(scopedKey, calls);
  }

  function knownMessageId(scopedKey: string, session: any, batch: ToolResultBatch, callId: string) {
    const cached = toolCallMessages.get(scopedKey)?.get(callId);
    if (cached || typeof session?.deriveMessages !== 'function') return cached;
    // Resolve only the current batch (at most 32 IDs), once per restored surface.
    if (!batch.owners) {
      const pending = new Set(batch.events.map(toolResultCallId));
      const owners = new Map<string, string>();
      const messages = session.deriveMessages();
      for (let index = messages.length - 1; index >= 0 && pending.size; index--) {
        const message = messages[index];
        if (
          message.role !== 'assistant' ||
          typeof message.id !== 'string' ||
          !Array.isArray(message.content)
        )
          continue;
        for (const block of message.content) {
          if (block?.type === 'tool-call' && pending.delete(block.id))
            owners.set(block.id, message.id);
        }
      }
      batch.owners = owners;
    }
    return batch.owners.get(callId);
  }

  async function readToolResultRows(
    backend: StorageBackend,
    sessionId: string,
    callId: string,
    batch: ToolResultBatch,
    messageId?: string,
  ): Promise<MessageRow[]> {
    if (messageId) {
      const matches = (row: MessageRow) =>
        row.sessionId === sessionId &&
        row.id === messageId &&
        row.type === 'model' &&
        Array.isArray(row.toolCalls) &&
        row.toolCalls.some((call) => call?.id === callId);
      const isActiveOwner = (row: MessageRow) => row.historyId == null && matches(row);
      const rows = await backend.readMessages(sessionId, messageId, { toolCallId: callId });
      const active = rows.find(isActiveOwner);
      if (active) return [active];
      if (backend.authoritativeToolLookup || rows.some(matches)) return [];

      // Older resolvers may only index calls separately. A reused call ID
      // must never redirect a result to a different logical message.
      const candidates = await backend.readToolCallMessages(sessionId, callId);
      const owner = candidates.find(isActiveOwner);
      return owner ? [owner] : [];
    }
    // Cold resume and eviction fall back to bounded database candidate pages.
    const rows =
      batch.events.length === 1
        ? await backend.readToolCallMessages(sessionId, callId)
        : await backend.readToolCallMessages(
            sessionId,
            callId,
            new Set(batch.events.map(toolResultCallId).filter((id): id is string => !!id)),
          );
    return rows.filter((row) => row.sessionId === sessionId && row.historyId == null);
  }

  // Per-(scope, session) serialization: all event processing for one session runs
  // through a promise chain, so rollup writes complete in event order
  // (latest-wins — concurrent absolute snapshots must not land out of order)
  // and the first event of an unknown session seeds its accumulator from the
  // stored row before any write (resume: constructor seeds are not re-emitted,
  // so history must come from the database, not from zero).
  const chains = new Map<string, Promise<void>>();
  type ToolResultBatch = { events: any[]; index: number; owners?: Map<string, string> };
  // Keep the original snapshot through both attempts. A new lookup could
  // overwrite the winning result or redirect the write to another owner.
  async function recoverToolBatch(
    backend: StorageBackend,
    session: SessionRow,
    batch: ToolResultBatch,
    end: number,
    stored: MessageRow[],
    failure: Error,
  ) {
    const excluded = new Set<string>();
    for (let attempt = 0; attempt < 2; attempt++) {
      console.error('[dsh-storage] mirror task error:', failure);
      if ('conflicts' in failure && failure.conflicts instanceof Set)
        for (const id of failure.conflicts) excluded.add(id);
      let retry: MessageRow | null = null;
      for (let i = batch.index; i <= end; i++) {
        const event = batch.events[i];
        const id = toolResultCallId(event);
        if (id && !excluded.has(id)) retry = mergeToolResult(event, retry ? [retry] : stored);
      }
      if (!retry) return;
      try {
        await backend.upsertEvent(retry, session);
        return;
      } catch (error) {
        failure = error instanceof Error ? error : new Error(String(error));
      }
    }
    // Exhausted groups are terminal. Resubmitting individual events against
    // new snapshots would bypass conflict rejection.
    console.error('[dsh-storage] mirror task error:', failure);
  }

  const toolBatches = new Map<string, ToolResultBatch>();

  function enqueue(scopedKey: string, task: () => Promise<void>): void {
    // Backend work checks init/lease inside mirrorEvent; cleanup needs only queue ordering.
    const next = (chains.get(scopedKey) ?? Promise.resolve())
      .then(task)
      .catch((error) => console.error('[dsh-storage] mirror task error:', error));
    chains.set(scopedKey, next);
    track(next);
  }

  async function seedAccum(backend: StorageBackend, sessionId: string): Promise<SessionAccum> {
    // "Row not found" (a new session) is the only zero-seed case. A read
    // failure is NOT "not found": fail the task so the next event re-seeds,
    // instead of accumulating from zero and overwriting the stored rollup.
    try {
      const row = await backend.readSession?.(sessionId);
      if (row) {
        return {
          messageCount: row.messageCount,
          totalTokens: row.totalTokens,
          title: row.title ?? undefined,
          firstMessageAt: row.firstMessageAt ?? undefined,
          lastMessageAt: row.lastMessageAt ?? undefined,
          // Preserve every existing metadata field; we only own our key.
          // The baseline distinguishes cumulative active totals from a
          // restart's fresh-segment deltas during archive recovery.
          metadata: {
            [TOKEN_BASELINE_KEY]: row.totalTokens,
            [MESSAGE_COUNT_BASELINE_KEY]: row.messageCount,
            ...(row.metadata ?? {}),
          },
          usageSample: usageSampleOfMetadata(row.metadata?.[LAST_USAGE_KEY]),
        };
      }
    } catch (error) {
      console.error(`[dsh-storage] ${backend.name} error:`, error);
      throw error;
    }
    return {
      messageCount: 0,
      totalTokens: 0,
      metadata: { [TOKEN_BASELINE_KEY]: 0, [MESSAGE_COUNT_BASELINE_KEY]: 0 },
    };
  }

  ctx.effect(() => {
    if (!router.isDynamic) {
      void router
        .ensureFixedStarted()
        .catch((error) => console.error('[dsh-storage] database error:', error));
    }
    return async () => {
      toolBatches.clear();
      while (pending.size > 0) {
        await Promise.allSettled([...pending]);
      }
      while (pendingArchiveTriggers.size > 0) {
        await Promise.allSettled([...pendingArchiveTriggers]);
      }
      if (sessionPreparer) {
        await sessionPreparer
          .drain()
          .catch((error) => console.error('[dsh-storage] archive prepare drain error:', error));
      }
      scheduleDirtyChildren();
      if (archiveWorker) {
        await archiveWorker
          .drain()
          .catch((error) => console.error('[dsh-storage] archive drain error:', error));
      }
      sessions.clear();
      toolCallMessages.clear();
      childSessions.clear();
      dirtyChildSessions.clear();
      localOwnership.clear();
      pendingSqlSeedProvenance.clear();
      sessionDestinations.clear();
      await destinationRouter?.close();
      await router.shutdown();
    };
  });

  ctx.provide('dshStorage', {
    bindSession(session: object, scope: StorageScope): () => void {
      const validScope = normalizeScope(scope);
      if (!validScope) {
        return scopeRegistry.bind(session, scope);
      }
      const id = (session as { id?: unknown }).id;
      if (archiveEnabled && typeof id === 'string' && id) {
        localOwnership.assertOwner(id, validScope);
      }
      const unbind = scopeRegistry.bind(session, validScope);
      if (archiveEnabled && typeof id === 'string' && id) {
        localOwnership.confirm(id, validScope);
      }
      return unbind;
    },
    getSessionScope(session: object): StorageScope | undefined {
      return scopeRegistry.getBoundScope(session);
    },
    archiveSession(sessionId: string, options?: ScopedOperationOptions): Promise<string | null> {
      let scope: StorageScope | undefined;
      if (requiresScope) {
        scope = normalizeScope(options?.scope);
        if (!scope) {
          return Promise.reject(
            new Error('Explicit storage scope is required for archiveSession in dynamic mode'),
          );
        }
      }
      const scopedKey = scopedSessionKey(scope, sessionId);
      toolBatches.delete(scopedKey);
      // Join the same per-(scope, session) chain as event writes, then discard the old
      // in-memory rollup only after the database transaction commits.
      let leasedTargetId = options?.expectedTargetId;
      const archived = (chains.get(scopedKey) ?? Promise.resolve()).then(() =>
        router.withBackend(
          scope,
          async (backend, targetId) => {
            leasedTargetId = targetId ?? leasedTargetId;
            const accum = cachedSession(scopedKey, targetId);
            if (accum && !accum.metadata[ARCHIVE_IN_PROGRESS]) {
              // Freeze inside the session queue: all earlier events have now
              // committed, and this first baseline survives every retry until
              // the archive actually succeeds.
              accum.metadata[TOKEN_BASELINE_KEY] = accum.totalTokens;
              accum.metadata[MESSAGE_COUNT_BASELINE_KEY] = accum.messageCount;
              accum.metadata[ARCHIVE_IN_PROGRESS] = true;
            }
            const id = await backend.archiveSession(sessionId);
            sessions.delete(scopedKey);
            toolCallMessages.delete(scopedKey);
            return id;
          },
          { expectedTargetId: options?.expectedTargetId },
        ),
      );
      const settled = archived.then(
        () => {},
        () => {},
      );
      chains.set(scopedKey, settled);
      track(settled);
      void settled.finally(() => {
        if (chains.get(scopedKey) === settled) chains.delete(scopedKey);
      });
      if (archiveWorker && archiveTriggers.sessionRollover) {
        trackArchiveTrigger(
          archived
            .then((historyId) => {
              if (!historyId) return;
              // When pruning is enabled on a dynamic resolver without a stable targetId, do not
              // run a cross-lease rollover sync on an unverified target; surface the error on drain.
              if (pruneRequested && router.isDynamic && !leasedTargetId) {
                const err = new Error(
                  `Cannot safely run rollover archive sync with pruning enabled for session '${sessionId}': dynamic backend lease omitted targetId`,
                );
                console.error('[dsh-storage] archive sync error:', err);
                archiveWorker!.recordDrainFailure(sessionId, scope, err);
                return;
              }
              return archiveWorker!
                .requestSync(sessionId, {
                  scope,
                  reportOnDrain: true,
                  forcePrune: pruneRequested,
                  expectedTargetId: leasedTargetId,
                })
                .then(() => {})
                .catch((error) => console.error('[dsh-storage] archive sync error:', error));
            })
            .catch(() => {}),
        );
      }
      return archived;
    },
    prepareSession(
      sessionId: string,
      options?: PrepareSessionOptions,
    ): Promise<PrepareSessionResult> {
      if (!sessionPreparer) {
        return Promise.reject(new Error('dsh-storage archive is not enabled'));
      }
      return sessionPreparer.prepareSession(sessionId, options);
    },
    requestSync(sessionId: string, options?: SyncSessionOptions): Promise<SyncSessionOutcome> {
      if (!archiveWorker) {
        return Promise.reject(new Error('dsh-storage archive is not enabled'));
      }
      return archiveWorker.requestSync(sessionId, options);
    },
    drainArchive(): Promise<void> {
      if (!archiveWorker) return Promise.resolve();
      return (async () => {
        // Wait only for already-queued tasks that can still schedule archive jobs (e.g. rollover),
        // never for unrelated global SQL mirror writes.
        const queuedTriggers = [...pendingArchiveTriggers];
        if (queuedTriggers.length > 0) {
          await Promise.allSettled(queuedTriggers);
        }
        scheduleDirtyChildren();
        await archiveWorker.drain();
      })();
    },
    async ensureLocalAttachment(
      sessionId: string,
      ref: TypedAttachmentRef,
      options?: { scope?: StorageScope; signal?: AbortSignal },
    ): Promise<EnsureLocalAttachmentResult> {
      if (!attachmentSync) {
        throw new Error('dsh-storage archive is not enabled');
      }
      const scope = requiresScope ? normalizeScope(options?.scope) : options?.scope;
      if (requiresScope && !scope) {
        throw new Error('Explicit storage scope is required for ensureLocalAttachment');
      }
      const archiveScope = scope ?? '';
      const archive = await router.withBackend(scope, async (backend) => {
        if (!backend.readArchive) {
          throw new Error('Storage backend does not support archive manifest reads');
        }
        return backend.readArchive(archiveScope, sessionId);
      });
      const manifestEntry =
        archive && archive.revision > 0 && archive.objectKey
          ? archive.attachments.find(
              (item) => item.attachmentId === ref.ref.attachmentId && item.kind === ref.kind,
            )
          : undefined;
      const authorizedLive = attachmentSync.isAuthorizedInSession(scope, sessionId, ref);
      if (!manifestEntry && !authorizedLive) {
        throw new Error(
          `Attachment '${ref.ref.attachmentId}' is not authorized in session '${sessionId}'`,
        );
      }
      return attachmentSync.ensureLocal(scope, ref, manifestEntry, {
        expectedDestinationId: manifestEntry ? archive?.destinationId : undefined,
        signal: options?.signal,
      });
    },
  } satisfies DshStorageService);

  async function mirrorEvent(
    scope: StorageScope | undefined,
    scopedKey: string,
    session: any,
    event: any,
    snapshot: MessageRow | null,
    batch?: ToolResultBatch,
  ): Promise<void> {
    const sessionId: string = session?.id ?? 'unknown';
    await router.withBackend(scope, async (backend, targetId) => {
      if (snapshot) {
        await backend.upsertMessage(snapshot);
        return;
      }
      let stored = cachedSession(scopedKey, targetId);
      if (!stored) {
        stored = { ...(await seedAccum(backend, sessionId)), targetId };
        sessions.set(scopedKey, stored);
      }
      // Stage every change on a copy. The live accumulator advances only
      // after the message + rollup transaction commits.
      const accum: SessionAccum = { ...stored, metadata: { ...stored.metadata } };
      if (session?.header?.parentSession)
        accum.metadata[PARENT_SESSION_KEY] = session.header.parentSession;

      const catalog = event.type === 'subagent/catalog';
      const descriptor = event.type === 'subagent/descriptor';
      if (catalog) {
        const previous = accum.metadata['dsh-storage:catalog'] ?? [];
        if (!Array.isArray(previous)) throw new Error('Invalid stored subagent catalog');
        const { version, childId, childCreatedAt, mode, name, label } = event.data;
        accum.metadata['dsh-storage:catalog'] = [
          ...previous.filter((item) => item.childId !== childId),
          { version, childId, childCreatedAt, mode, name, label },
        ];
      }
      if (descriptor) {
        // Only retain display identity. A mirror cannot authorize continuation.
        const { version, mode, provider, label } = event.data;
        accum.metadata['dsh-storage:descriptor'] = { version, mode, provider, label };
      }

      let row: MessageRow | null = projectEvent(session, event, sessionId);
      if (row && session.header?.createdAt !== undefined) {
        row.metadata = { ...row.metadata, sessionCreatedAt: session.header.createdAt };
      }
      const resultId = batch && toolResultCallId(event);
      const knownOwner =
        resultId && batch ? knownMessageId(scopedKey, session, batch, resultId) : undefined;
      const storedRows = resultId
        ? await readToolResultRows(backend, sessionId, resultId, batch, knownOwner)
        : row
          ? await backend.readMessages(sessionId, row.id)
          : [];
      let processedThrough = batch?.index;
      if (event?.type === 'tool/result') {
        row = mergeToolResult(event, storedRows);
        while (
          row &&
          batch &&
          processedThrough !== undefined &&
          processedThrough + 1 < batch.events.length
        ) {
          const following = batch.events[processedThrough + 1];
          const callId = toolResultCallId(following);
          const owner = callId && knownMessageId(scopedKey, session, batch, callId);
          if (
            !callId ||
            ((knownOwner || owner) && owner !== row.id) ||
            row[toolWrite]?.newer?.has(callId) ||
            row[toolWrite]?.separate?.has(callId) ||
            !Array.isArray(row.toolCalls) ||
            !row.toolCalls.some((call: any) => call?.id === callId)
          )
            break;
          row = mergeToolResult(following, [row]);
          processedThrough++;
        }
      }
      const existing = row && storedRows.find((storedRow) => storedRow.id === row?.id);
      if (event?.type === 'assistant/message' && row && existing) {
        row = replayAssistant(row, existing);
      }
      if (!row && event?.type === 'tool/result') {
        console.error('[dsh-storage] no matching model tool call for result');
      }
      if (row && !existing && event?.type !== 'tool/result') {
        accum.messageCount += 1;
        accum.firstMessageAt ??= row.createdAt;
        accum.lastMessageAt = row.createdAt;
      }

      // Every settled attempt/message is one model call; retries on the same
      // step are additive rather than replacement snapshots.
      const sampled = usageSampleOf(event);
      let usageDelta = 0;
      if (sampled) {
        const sequence = Number(sampled.key);
        const previous = Number(accum.usageSample?.key);
        const duplicate =
          Number.isSafeInteger(sequence) && Number.isSafeInteger(previous) && sequence <= previous;
        if (!duplicate) {
          usageDelta = sampled.sample.input + sampled.sample.output;
          accum.usageSample = { key: sampled.key, ...sampled.sample };
          accum.totalTokens += usageDelta;
        }
      }

      // Latest-wins title snapshot (log-only `session/title` event; payload
      // { title, messageSeqs, source } verified against dsh-session-title@0.1.6-alpha.2).
      if (event?.type === 'session/title' && typeof event.data?.title === 'string') {
        accum.title = event.data.title;
      }

      if (
        catalog ||
        descriptor ||
        row ||
        usageDelta !== 0 ||
        event?.type === 'turn/end' ||
        event?.type === 'session/title'
      ) {
        // Merge our bookkeeping into the existing metadata instead of
        // replacing the column — other fields (present or future) survive.
        const metadata = {
          ...accum.metadata,
          ...(accum.usageSample ? { [LAST_USAGE_KEY]: accum.usageSample } : {}),
        };
        const sessionRow: SessionRow = {
          sessionId,
          title: accum.title ?? null,
          messageCount: accum.messageCount,
          totalTokens: accum.totalTokens,
          firstMessageAt: accum.firstMessageAt ?? null,
          lastMessageAt: accum.lastMessageAt ?? null,
          ...(Object.keys(metadata).length > 0 ? { metadata } : {}),
        };
        try {
          await backend.upsertEvent(
            row,
            sessionRow,
            event.type === 'assistant/message' ? (existing ?? null) : undefined,
          );
        } catch (error) {
          if (
            !batch ||
            processedThrough === undefined ||
            processedThrough <= batch.index ||
            !(error instanceof Error) ||
            !('code' in error) ||
            error.code !== staleMessageCode
          )
            throw error;
          await recoverToolBatch(backend, sessionRow, batch, processedThrough, storedRows, error);
          batch.index = processedThrough;
          return;
        }
      }
      if (row?.type === 'model' && Array.isArray(row.toolCalls)) {
        if (
          batch &&
          processedThrough !== undefined &&
          (knownOwner || typeof session?.deriveMessages === 'function')
        ) {
          // A cold SQL hit is not proof of ownership for its sibling calls.
          for (let i = batch.index; i <= processedThrough; i++) {
            const id = toolResultCallId(batch.events[i]);
            if (id) rememberToolCall(scopedKey, id, row.id, true);
          }
        } else {
          for (const call of row.toolCalls)
            if (typeof call?.id === 'string' && !row[toolWrite]?.newer?.has(call.id))
              rememberToolCall(scopedKey, call.id, row.id, Boolean(batch));
        }
      }
      // Advance only after commit so a failed merged write cannot skip later results.
      if (batch && processedThrough !== undefined) batch.index = processedThrough;
      sessions.set(scopedKey, accum);
    });
  }

  /* eslint-disable @typescript-eslint/no-explicit-any */
  ctx.on('session/event', (session: any, event: any) => {
    if (!event?.type) return;
    const sessionId: string = session?.id ?? 'unknown';
    const scope = scopeRegistry.resolveForEvent(session);
    if (requiresScope && !scope) {
      console.error('[dsh-storage] unresolved storage scope for session:', sessionId);
      return;
    }
    if (archiveEnabled && scope !== undefined) {
      try {
        localOwnership.confirm(sessionId, scope);
      } catch (error) {
        console.error('[dsh-storage] cross-scope local session conflict:', error);
        return;
      }
    }
    const scopedKey = scopedSessionKey(scope, sessionId);
    // Track authorized native attachment references, child changes, and archive triggers
    // completely independently of SQL projection filtering or `compressionSnapshot()`.
    if (attachmentSync) {
      const eventRefs = extractAttachmentRefsFromEvent(event);
      if (eventRefs.length > 0) {
        attachmentSync.admitEventReferences(scope, sessionId, eventRefs);
      }
    }
    if (archiveWorker) {
      const isChildSession =
        childSessions.has(scopedKey) ||
        event.type === 'subagent/descriptor' ||
        (typeof session?.header?.parentSession === 'string' &&
          session.header.parentSession.length > 0);
      if (isChildSession) {
        childSessions.add(scopedKey);
        dirtyChildSessions.set(scopedKey, { scope, sessionId });
      }
      if (
        event.type === 'compaction/end' &&
        event.data?.error === undefined &&
        archiveTriggers.compaction
      ) {
        dirtyChildSessions.delete(scopedKey);
        void archiveWorker
          .requestSync(sessionId, { scope, reportOnDrain: true })
          .catch((error) => console.error('[dsh-storage] archive sync error:', error));
      } else if (event.type === 'turn/end') {
        if (archiveTriggers.turnDebounceMs > 0) {
          dirtyChildSessions.delete(scopedKey);
          void archiveWorker
            .scheduleDebouncedSync(sessionId, archiveTriggers.turnDebounceMs, {
              scope,
              reportOnDrain: true,
            })
            .catch((error) => console.error('[dsh-storage] archive sync error:', error));
        } else if (isChildSession) {
          syncDirtyChild(scopedKey);
        }
      }
    }

    if (
      ![
        'user/message',
        'assistant/message',
        'assistant/attempt',
        'tool/result',
        'turn/end',
        'session/title',
        'compaction/end',
        'subagent/catalog',
        'subagent/descriptor',
      ].includes(event.type)
    )
      return;

    let snapshot: MessageRow | null;
    try {
      // Capture the committed surface now; queued writes must not observe later steps.
      snapshot = compressionSnapshot(session, event);
    } catch (error) {
      console.error('[dsh-storage] compaction snapshot error:', error);
      return;
    }
    if (event.type === 'compaction/end' && !snapshot) return;
    if (event.type === 'tool/result') {
      const pendingBatch = toolBatches.get(scopedKey);
      if (pendingBatch && pendingBatch.events.length < 32) {
        pendingBatch.events.push(event);
        return;
      }
      const batch: ToolResultBatch = { events: [event], index: 0 };
      toolBatches.set(scopedKey, batch);
      enqueue(scopedKey, async () => {
        if (toolBatches.get(scopedKey) === batch) toolBatches.delete(scopedKey);
        for (; batch.index < batch.events.length; batch.index++) {
          try {
            await mirrorEvent(scope, scopedKey, session, batch.events[batch.index], null, batch);
          } catch (error) {
            console.error('[dsh-storage] mirror task error:', error);
          }
        }
      });
    } else {
      toolBatches.delete(scopedKey);
      enqueue(scopedKey, () => mirrorEvent(scope, scopedKey, session, event, snapshot));
    }
  });

  ctx.on('session/disposed', (session: any) => {
    const sessionId: string = session?.id ?? 'unknown';
    // Revoke live authorization synchronously on disposal so stale bindings never
    // outlive disposal while earlier queued writes are still draining.
    const scope = scopeRegistry.revokeOnDispose(session);
    if (requiresScope && !scope) return;
    attachmentSync?.clearSession(scope, sessionId);
    const scopedKey = scopedSessionKey(scope, sessionId);
    childSessions.delete(scopedKey);
    syncDirtyChild(scopedKey);
    toolBatches.delete(scopedKey);
    // The delete must run inside the session's chain — a synchronous delete
    // here races the queued event tasks (the map may not even have the entry
    // yet at emit time, and queued tasks would keep growing the accumulator
    // the dispose was meant to drop).
    enqueue(scopedKey, async () => {
      sessions.delete(scopedKey);
      toolCallMessages.delete(scopedKey);
      scopeRegistry.clearQueuedScope(session, scope);
    });
    // Delete the chain entry only once it has settled AND is still the same
    // entry — deleting earlier would let a recreated session race the
    // orphaned writes; skipping the delete when a new task has since chained
    // on preserves order.
    const chain = chains.get(scopedKey);
    chain?.finally(() => {
      if (chains.get(scopedKey) === chain) chains.delete(scopedKey);
    });
  });

  // Durability checkpoint: wait only for this session. Shutdown still drains
  // the global pending set; an unrelated slow session must not block this one.
  ctx.on('session/flush', async (session: any) => {
    const sessionId: string = session?.id ?? 'unknown';
    const scope = scopeRegistry.lookupQueuedScope(session);
    if (requiresScope && !scope) return;
    const scopedKey = scopedSessionKey(scope, sessionId);
    syncDirtyChild(scopedKey);
    toolBatches.delete(scopedKey);
    const chain = chains.get(scopedKey);
    if (chain) {
      await chain;
      return;
    }
    if (!router.isDynamic) {
      try {
        await router.ensureFixedStarted();
      } catch (error) {
        console.error('[dsh-storage] database error:', error);
      }
    }
  });
}
