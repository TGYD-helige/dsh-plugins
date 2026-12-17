/**
 * Shared row types and the backend contract.
 *
 * Row shapes mirror the `ai_messages` / `ai_chat_histories` Prisma models
 * (see prisma/schema.{mysql,postgresql,sqlite,sqlserver}.prisma), matching
 * the source project's tables.
 */

/** One row in `ai_messages`. */
export interface MessageRow {
  id: string;
  sessionId: string;
  historyId: string | null;
  /** 'user' | 'model' | 'tool' | 'utility_compressor' | plugin-defined */
  type: string;
  content: string;
  thoughts?: unknown;
  model?: string | null;
  tokens?: unknown;
  toolCalls?: unknown;
  agentId?: string | null;
  metadata?: Record<string, unknown>;
  createdAt: Date;
}

/** One row in `ai_chat_histories` — a per-session rollup. */
export interface SessionRow {
  sessionId: string;
  title?: string | null;
  messageCount: number;
  totalTokens: number;
  firstMessageAt?: Date | null;
  lastMessageAt?: Date | null;
  /** Plugin bookkeeping persisted in the row's JSON metadata column. */
  metadata?: Record<string, unknown>;
}

/**
 * A storage backend receives already-projected rows. Backend errors reject
 * into the plugin's per-session queue, whose catch/log boundary keeps
 * mirroring failures out of the agent loop.
 */
export interface StorageBackend {
  readonly name: string;
  init?(): Promise<void>;
  /** Read the stored session row, for seeding the live rollup on resume. */
  readSession?(sessionId: string): Promise<SessionRow | null>;
  /** Read one persisted logical message, including archived rows for redelivery. */
  readMessages(sessionId: string, messageId: string): Promise<MessageRow[]>;
  /** Find the newest active model message containing this exact tool call. */
  readToolCallMessages(sessionId: string, callId: string): Promise<MessageRow[]>;
  upsertMessage(row: MessageRow): Promise<void>;
  upsertSession(row: SessionRow): Promise<void>;
  /** Atomically persist one event's optional message and its session rollup. */
  upsertEvent(message: MessageRow | null, session: SessionRow): Promise<void>;
  /** Move active messages into a queryable history row; null when already empty. */
  archiveSession(sessionId: string): Promise<string | null>;
  close?(): Promise<void>;
}

/** Opaque, stable storage scope supplied by the host for multi-tenant isolation. */
export type StorageScope = string;

/** Host-owned backend lease for one authorized scope. */
export interface StorageBackendLease {
  readonly backend: StorageBackend;
  /**
   * Optional stable logical database identity used to reject cleanup or retries
   * if a scope resolves to a different logical database. Never store credentials here.
   */
  readonly targetId?: string;
  /** Release the lease back to the host pool after pending operations settle. */
  release(): Promise<void> | void;
}

/** Optional Cordis service (`dshStorageResolver`) supplied by dynamically routed hosts. */
export interface DshStorageResolverService {
  /**
   * Optional fallback scope resolver for a live Session when the host has not
   * explicitly called `dshStorage.bindSession(session, scope)`.
   */
  resolveSessionScope?(session: unknown): StorageScope | undefined;
  /**
   * Lease an initialized backend for an authorized scope.
   * Return null/undefined or reject to fail closed.
   */
  leaseBackend(scope: StorageScope): Promise<StorageBackendLease | null | undefined>;
}

/** Options for explicit storage operations without a live Session. */
export interface ScopedOperationOptions {
  /** Authorized opaque scope; required in dynamic mode. */
  scope?: StorageScope;
  /** Expected logical database identity; rejects if the leased backend differs. */
  expectedTargetId?: string;
}
