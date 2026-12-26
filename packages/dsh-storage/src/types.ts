/**
 * Shared row types and the backend contract.
 *
 * Row shapes mirror the `ai_messages` / `ai_chat_histories` Prisma models
 * (see prisma/schema.{mysql,postgresql,sqlite,sqlserver}.prisma), matching
 * the source project's tables.
 */

// Shared across separately installed plugin/backend copies, never serialized.
export const staleMessageCode = 'DSH_STORAGE_STALE_MESSAGE';
export const toolWrite = Symbol.for('@amaster.ai/dsh-storage/toolWrite');

/** One row in `ai_messages`. */
export interface MessageRow {
  readonly [toolWrite]?: {
    /** Same logical ID but a different physical row. */
    readonly separate?: ReadonlySet<string>;
    /** A newer message may own this call. Do not batch or cache it. */
    readonly newer?: ReadonlySet<string>;
  };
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
  /** A miss from readMessages with toolCallId is final, avoiding an active-call scan. */
  readonly authoritativeToolLookup?: boolean;
  /** Read a logical message. Only tool-result lookup may skip archived or unreadable calls. */
  readMessages(
    sessionId: string,
    messageId: string,
    lookup?: { toolCallId: string },
  ): Promise<MessageRow[]>;
  /** Find the newest active model message containing this exact tool call. Tool lookups may omit thoughts and tokens. */
  readToolCallMessages(
    sessionId: string,
    callId: string,
    batchIds?: ReadonlySet<string>,
  ): Promise<MessageRow[]>;
  upsertMessage(row: MessageRow): Promise<void>;
  upsertSession(row: SessionRow): Promise<void>;
  /** Persist event and rollup atomically. An assistant snapshot guards against intervening results. Pass null for an observed miss, omit for an unconditional projection. */
  upsertEvent(
    message: MessageRow | null,
    session: SessionRow,
    previous?: MessageRow | null,
  ): Promise<void>;
  /** Move active messages into a queryable history row; null when already empty. */
  archiveSession(sessionId: string): Promise<string | null>;
  /** Optional: read the committed whole-file archive manifest (only called when archive is enabled). */
  readArchive?(scope: string, sessionId: string): Promise<SessionArchiveRecord | null>;
  /** Optional: atomically publish a verified archive revision with scalar revision CAS. */
  commitArchiveRevision?(input: CommitArchiveInput): Promise<CommitArchiveResult>;
  /** Optional: record a blocked sync without overwriting committed archive pointers. */
  recordArchiveBlocked?(scope: string, sessionId: string, reason: string): Promise<void>;
  /**
   * Optional: bounded, CAS-guarded deletion of verified archived SQL message rows.
   * Only runs when `archive.retention.pruneArchivedMessages` is explicitly enabled.
   */
  pruneArchivedMessages?(input: PruneArchivedMessagesInput): Promise<PruneArchivedMessagesResult>;
  close?(): Promise<void>;
}

/** Verified attachment entry stored inside a session archive manifest (never credentials). */
export interface ArchivedAttachmentEntry {
  readonly attachmentId: string;
  readonly kind: 'image' | 'file';
  readonly objectKey: string;
  readonly objectVersion?: string;
  readonly sha256: string;
  readonly sizeBytes: number;
  readonly name?: string;
  readonly mediaType?: string;
}

/** One row in the optional `dsh_session_archives` table. */
export interface SessionArchiveRecord {
  readonly id: string;
  readonly scope: string;
  readonly sessionId: string;
  readonly revision: number;
  readonly destinationId: string;
  readonly objectKey: string;
  readonly objectVersion?: string | null;
  readonly relativePath: string;
  readonly sha256: string;
  readonly sizeBytes: number;
  readonly coveredSeq: number;
  readonly formatGeneration?: string | null;
  readonly attachments: readonly ArchivedAttachmentEntry[];
  readonly provenance: 'native' | 'sql-seed';
  readonly status: 'committed' | 'blocked';
  readonly blockedReason?: string | null;
  readonly cleanupWatermark?: number | null;
  readonly createdAt: Date;
  readonly updatedAt: Date;
}

/** Input for conditional scalar-revision publication into `dsh_session_archives`. */
export interface CommitArchiveInput {
  readonly scope: string;
  readonly sessionId: string;
  readonly expectedRevision: number;
  readonly destinationId: string;
  readonly objectKey: string;
  readonly objectVersion?: string;
  readonly relativePath: string;
  readonly sha256: string;
  readonly sizeBytes: number;
  readonly coveredSeq: number;
  readonly formatGeneration?: string;
  readonly attachments: readonly ArchivedAttachmentEntry[];
  readonly provenance: 'native' | 'sql-seed';
}

export type CommitArchiveResult =
  | { readonly committed: true; readonly revision: number }
  | { readonly committed: false; readonly reason: 'conflict' };

/** Verified compaction checkpoint identity from the committed native session log. */
export interface VerifiedCompactionCheckpoint {
  readonly compactionId: string;
  readonly seq: number;
}

/** Verified projected tool result payload present in a committed native archive object. */
export interface VerifiedToolResult {
  readonly callId: string;
  readonly result: unknown;
  readonly error?: { readonly name?: unknown; readonly code?: unknown };
}

/** Input for bounded, CAS-guarded SQL pruning of verified archived message rows. */
export interface PruneArchivedMessagesInput {
  readonly scope: string;
  readonly sessionId: string;
  /** Must match the current committed revision in `dsh_session_archives` (CAS winner only). */
  readonly expectedRevision: number;
  /** Must match `dsh_session_archives.coveredSeq` (the backend enforces the committed boundary). */
  readonly coveredSeq: number;
  /**
   * When set, active (`historyId == null`) non-checkpoint rows strictly below this compaction's
   * `seq` may be pruned — only after confirming this exact `(compactionId, seq)` `utility_compressor`
   * checkpoint row is persisted in SQL.
   */
  readonly pruneActiveBeforeCheckpoint?: VerifiedCompactionCheckpoint | null;
  /**
   * Projected message identities (`{ id, seq }`) verified to exist in the committed native
   * archive object. Required for destructive pruning; any prunable SQL candidate missing from
   * this set (or with a mismatched seq) fails closed without deletion.
   */
  readonly verifiedMessageEvents: ReadonlyArray<{ readonly id: string; readonly seq: number }>;
  /**
   * Projected tool results verified to exist in the committed native archive object.
   * Any candidate `model` row containing a persisted tool result/error that does not match
   * this set (or has an ambiguous duplicate call ID) fails closed without deletion.
   */
  readonly verifiedToolResults?: ReadonlyArray<VerifiedToolResult>;
  /**
   * Verified `compaction/end` checkpoints present in the committed native archive object.
   * Linked (`historyId != null`) `utility_compressor` rows must match this set to be pruned.
   */
  readonly verifiedCompactionCheckpoints?: ReadonlyArray<VerifiedCompactionCheckpoint>;
  /** Maximum rows scanned/deleted per bounded batch (default 100). */
  readonly batchSize?: number;
}

export interface PruneArchivedMessagesResult {
  readonly prunedCount: number;
  readonly cleanupWatermark: number | null;
  readonly skippedReason?:
    | 'revision-mismatch'
    | 'not-committed'
    | 'checkpoint-missing'
    | 'archive-in-progress'
    | 'divergent-rows'
    | 'verification-required';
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
