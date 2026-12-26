/**
 * MySQL/PostgreSQL/SQLite/SQL Server backend via Prisma 7. The clients are
 * pre-generated at package build time (`pnpm generate`, see
 * scripts/prisma-generate.mjs) from the schema variants in prisma/ and
 * shipped compiled in lib/generated — consumers never run `prisma generate`.
 *
 * Prisma 7 requires a driver adapter per database; `@prisma/client` and the
 * adapter for your provider are optional peer dependencies (sqlite uses
 * `@prisma/adapter-libsql` — no native build scripts, unlike
 * `@prisma/adapter-better-sqlite3`). Table creation
 * (`prisma db push` / migrations) uses the shipped schema variant with the
 * connection URL in the user's prisma.config.ts.
 */

/* eslint-disable @typescript-eslint/no-explicit-any */

import { isDeepStrictEqual } from 'node:util';
import { canReplayAssistant, rebaseResults, replayAssistant } from '../message-results.js';
import type {
  ArchivedAttachmentEntry,
  CommitArchiveInput,
  CommitArchiveResult,
  MessageRow,
  PruneArchivedMessagesInput,
  PruneArchivedMessagesResult,
  SessionArchiveRecord,
  SessionRow,
  StorageBackend,
  VerifiedCompactionCheckpoint,
} from '../types.js';
import { staleMessageCode, toolWrite } from '../types.js';
import {
  ARCHIVE_IN_PROGRESS,
  DatabaseRecords,
  messageKey,
  metadataOf,
  parseToolCalls,
  storedLogicalIdOf,
} from './database-records.js';
import { prepareMessageRollback, quarantineInterruptedArchive } from './maintenance.js';

export type DatabaseProvider = 'mysql' | 'postgresql' | 'sqlite' | 'sqlserver';

const VALID_PROVIDERS = new Set<DatabaseProvider>(['mysql', 'postgresql', 'sqlite', 'sqlserver']);

export interface DatabaseBackendBaseOptions {
  provider: DatabaseProvider;
  /**
   * Opt-in compatibility for databases containing older rows keyed by original
   * message ID instead of the hashed `(sessionId, messageId)` primary key.
   * Defaults to `false`.
   */
  legacyMessageIds?: boolean;
}

export interface DatabaseBackendUrlOptions extends DatabaseBackendBaseOptions {
  /** Full connection URL, e.g. mysql://user:pass@host:3306/dbname, file:/data/dsh.db */
  url: string;
  adapter?: never;
}

export interface DatabaseBackendAdapterOptions extends DatabaseBackendBaseOptions {
  /**
   * Host-configured Prisma 7 driver adapter (e.g. `PrismaMariaDb`, `PrismaPg`,
   * `PrismaLibSql`, `PrismaMssql`). Preserves host connection pool budgets and
   * driver ownership while reusing dsh-storage's pre-generated PrismaClient.
   */
  adapter: {
    readonly provider: string;
    readonly adapterName: string;
    connect(): Promise<unknown>;
  };
  url?: never;
}

export type DatabaseBackendOptions = DatabaseBackendUrlOptions | DatabaseBackendAdapterOptions;

export type DatabaseBackendConfig = DatabaseBackendUrlOptions;

interface PruneContext {
  readonly scope: string;
  readonly sessionId: string;
  readonly expectedRevision: number;
  readonly archiveRow: { readonly objectKey: string; readonly cleanupWatermark: number | null };
  readonly committedCoveredSeq: number;
  readonly batchSize: number;
  readonly pruneActiveBeforeCheckpoint: VerifiedCompactionCheckpoint | null;
  readonly hasVerifiedCheckpoint: boolean;
  readonly verifiedById: Map<string, number>;
  readonly verifiedToolResults: Map<string, string>;
  readonly verifiedCheckpoints: Map<string, number>;
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map((item) => canonicalJson(item)).join(',')}]`;
  const entries = Object.entries(value as Record<string, unknown>)
    .filter(([, v]) => v !== undefined)
    .sort(([a], [b]) => a.localeCompare(b));
  return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${canonicalJson(v)}`).join(',')}}`;
}

function toolResultDigest(result: unknown, error: unknown): string {
  return canonicalJson({
    result,
    ...(error !== undefined ? { error } : {}),
  });
}

class PruneRollbackError extends Error {}

class StaleMessage extends Error {
  readonly code = staleMessageCode;
  conflicts?: Set<string>;
}

// Survives mergeToolResult's object spread without entering serialized message data.
const toolSource = Symbol('toolSource');
interface ToolSource {
  id: string;
  logicalId: string;
  sessionId: string;
  toolCalls: unknown;
  historyId: string | null;
  metadata: Record<string, unknown>;
  storedMetadata: unknown;
}
type ToolSourceRow = MessageRow & { [toolSource]?: ToolSource };

const TOKEN_BASELINE_KEY = 'dsh-storage:token-baseline';
const MESSAGE_COUNT_BASELINE_KEY = 'dsh-storage:message-count-baseline';
const ARCHIVED_HISTORY_KEY = 'dsh-storage:archived-history';

function isArchivedHistory(metadata: unknown): boolean {
  return metadataOf(metadata)[ARCHIVED_HISTORY_KEY] === true;
}

function matchesSessionId(rowSessionId: unknown, expected: string): boolean {
  return rowSessionId === undefined || rowSessionId === expected;
}

function toDate(value: unknown): Date | null {
  if (value == null) return null;
  if (value instanceof Date) return value;
  const parsed = new Date(String(value));
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}

function minDate(a: Date | null | undefined, b: Date | null | undefined): Date | null {
  if (!a) return b ?? null;
  if (!b) return a;
  return a.getTime() <= b.getTime() ? a : b;
}

function maxDate(a: Date | null | undefined, b: Date | null | undefined): Date | null {
  if (!a) return b ?? null;
  if (!b) return a;
  return a.getTime() >= b.getTime() ? a : b;
}

/**
 * Parse the prisma-style sqlserver URL
 * (sqlserver://host:1433;database=d;user=u;password=p;encrypt=true;trustServerCertificate=true)
 * into a node-mssql config object. Values are URL-decoded — credentials with
 * special characters arrive percent-encoded.
 */
export function mssqlConfig(url: string): Record<string, unknown> {
  const decode = (value: string) => {
    try {
      return decodeURIComponent(value);
    } catch {
      return value; // plain value with a raw '%' — pass through unchanged
    }
  };
  const [authority, ...pairs] = url.replace(/^sqlserver:\/\//, '').split(';');
  const [server, port] = authority.split(':');
  const params = Object.fromEntries(
    pairs
      .filter((pair) => pair.includes('='))
      .map((pair) => [pair.slice(0, pair.indexOf('=')), decode(pair.slice(pair.indexOf('=') + 1))]),
  );
  for (const key of ['database', 'user', 'password']) {
    // Redact everything from 'password=' on: this error surfaces in logs via
    // the no-throw seam, and a malformed URL must not leak any fragment.
    if (params[key] == null)
      throw new Error(
        `sqlserver url is missing '${key}': ${url.replace(/(password=).*$/i, '$1***')}`,
      );
  }
  return {
    server,
    ...(port ? { port: Number(port) } : {}),
    database: params.database,
    user: params.user,
    password: params.password,
    options: {
      encrypt: params.encrypt === 'true',
      trustServerCertificate: params.trustServerCertificate === 'true',
    },
  };
}

export async function createAdapter(config: DatabaseBackendConfig): Promise<unknown> {
  switch (config.provider) {
    case 'mysql': {
      // The mariadb driver accepts mariadb:// URIs; mysql:// is the same wire.
      const { PrismaMariaDb } = await import('@prisma/adapter-mariadb');
      return new PrismaMariaDb(config.url.replace(/^mysql:\/\//, 'mariadb://'));
    }
    case 'postgresql': {
      const { PrismaPg } = await import('@prisma/adapter-pg');
      return new PrismaPg({ connectionString: config.url });
    }
    case 'sqlite': {
      // adapter-libsql (not adapter-better-sqlite3): its native binding ships
      // as platform optionalDependencies with no install scripts, so it works
      // under pnpm's default build-script block (dsh profiles install that way).
      const { PrismaLibSql } = await import('@prisma/adapter-libsql');
      return new PrismaLibSql({ url: config.url });
    }
    case 'sqlserver': {
      const { PrismaMssql } = await import('@prisma/adapter-mssql');
      return new PrismaMssql(mssqlConfig(config.url));
    }
  }
}

export function createDatabaseBackend(
  options: DatabaseBackendOptions,
): StorageBackend &
  Pick<DatabaseBackend, 'prepareMessageRollback' | 'quarantineInterruptedArchive'> {
  if (!options || typeof options !== 'object') {
    throw new Error('dsh-storage: createDatabaseBackend requires an options object');
  }
  if (!VALID_PROVIDERS.has(options.provider)) {
    throw new Error(`dsh-storage: unsupported database provider '${String(options.provider)}'`);
  }
  const hasUrl = options.url !== undefined;
  const hasAdapter = options.adapter !== undefined;
  if (hasUrl && hasAdapter) {
    throw new Error('dsh-storage: specify either url or adapter, not both');
  }
  if (hasAdapter) {
    const adapter = options.adapter;
    const expected = options.provider === 'postgresql' ? 'postgres' : options.provider;
    if (
      !adapter ||
      typeof adapter.connect !== 'function' ||
      typeof adapter.adapterName !== 'string' ||
      adapter.provider !== expected
    )
      throw new Error(
        'dsh-storage: expected a Prisma driver adapter matching the database provider',
      );
  } else if (typeof options.url !== 'string' || options.url.trim().length === 0) {
    throw new Error('dsh-storage: database url must be a non-empty string when adapter is omitted');
  }
  return new DatabaseBackend(options);
}

export class DatabaseBackend implements StorageBackend {
  private static readonly MAX_ACTIVE_ROLLUP_CACHE = 1024;
  readonly name = 'database';
  readonly authoritativeToolLookup = true;
  private prisma: any = null;
  private schema = '';

  // Prisma qualifies delegate queries but passes raw SQL through unchanged.
  private schemaAwareAdapter(adapter: any, token: number) {
    const { provider } = this.config;
    if (!adapter.connect || (provider !== 'sqlserver' && provider !== 'postgresql')) return adapter;
    return {
      provider: adapter.provider,
      adapterName: adapter.adapterName,
      connect: async () => {
        const connection = await adapter.connect();
        const name = connection.getConnectionInfo?.().schemaName;
        if (token === this.closeToken) {
          this.schema = !name
            ? ''
            : provider === 'sqlserver'
              ? `[${name.replaceAll(']', ']]')}].`
              : `"${name.replaceAll('"', '""')}".`;
        }
        return connection;
      },
    };
  }
  private initPromise: Promise<void> | null = null;
  private closeToken = 0;
  /** Bounded LRU cache (`sessionId -> ai_chat_histories.id`) to keep event writes O(1). */
  private readonly activeRollupIds = new Map<string, string>();

  private readonly records: DatabaseRecords;
  constructor(private config: DatabaseBackendOptions) {
    this.records = new DatabaseRecords(config);
  }

  private get caseInsensitiveSessionCollation(): boolean {
    return this.config.provider === 'mysql' || this.config.provider === 'sqlserver';
  }

  /**
   * Prefer ownership scalars (`id`, `session_id`, `deleted_at`, and scalar `metadata.id`)
   * without transferring full `metadata` payloads (e.g. large replayState blobs).
   */
  private async readMessageOwnership(
    client: any,
    ids: readonly string[],
  ): Promise<
    Array<{
      id: string;
      sessionId: string;
      deletedAt: Date | null;
      metaId: string | null;
      invalidMetadata: boolean;
    }>
  > {
    const provider = this.config.provider;
    // SQL Server's JSON_VALUE coerces scalar IDs and drops long ones.
    // Default mode must work below compatibility level 130 (no OPENJSON).
    if (provider === 'sqlserver' && !this.config.legacyMessageIds) {
      const row = await client.aiMessage.findFirst({
        where: { id: ids[0] },
        select: { id: true, sessionId: true, deletedAt: true, metadata: true },
      });
      if (!row) return [];
      return [
        {
          id: row.id,
          sessionId: row.sessionId,
          deletedAt: row.deletedAt,
          metaId: storedLogicalIdOf(metadataOf(row.metadata)) ?? null,
          invalidMetadata: false,
        },
      ];
    }
    // Encoded JSON strings have no top-level id and cannot establish ownership.
    const [metaIdExpr, invalidMetadata] = {
      postgresql: [
        "CASE WHEN jsonb_typeof(metadata::jsonb->'id') = 'string' THEN metadata->>'id' ELSE NULL END",
        "jsonb_typeof(metadata::jsonb) = 'string'",
      ],
      mysql: [
        "CASE WHEN JSON_TYPE(JSON_EXTRACT(metadata, '$.id')) = 'STRING' THEN JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.id')) ELSE NULL END",
        "JSON_TYPE(metadata) = 'STRING'",
      ],
      sqlserver: [
        "(SELECT [value] FROM OPENJSON(CASE WHEN ISJSON(metadata) = 1 THEN metadata ELSE N'{}' END) WHERE [key] = N'id' AND [type] = 1)",
        'ISJSON(metadata) = 0',
      ],
      sqlite: [
        "CASE WHEN json_valid(metadata) AND json_type(metadata, '$.id') = 'text' THEN json_extract(metadata, '$.id') ELSE NULL END",
        "CASE WHEN metadata IS NULL THEN 0 WHEN json_valid(metadata) THEN json_type(metadata) = 'text' ELSE 1 END = 1",
      ],
    }[provider];
    const validity = `, CASE WHEN ${invalidMetadata} THEN 1 ELSE 0 END AS invalid_metadata`;
    const placeholders = ids
      .map((_, i) =>
        provider === 'postgresql' ? `$${i + 1}` : provider === 'sqlserver' ? `@P${i + 1}` : '?',
      )
      .join(', ');
    const sql = `SELECT id, session_id, deleted_at, ${metaIdExpr} AS meta_id${validity} FROM ${this.schema}ai_messages WHERE id IN (${placeholders})`;
    const rows = (await client.$queryRawUnsafe(sql, ...ids)) ?? [];
    return rows.map((row: any) => ({
      id: row.id as string,
      sessionId: row.session_id as string,
      deletedAt: toDate(row.deleted_at),
      invalidMetadata: Number(row.invalid_metadata) === 1,
      metaId: typeof row.meta_id === 'string' && row.meta_id.length > 0 ? row.meta_id : null,
    }));
  }

  private anyJsonNull: unknown;

  private get needsLockedToolRead(): boolean {
    return this.config.provider === 'sqlserver' || this.config.provider === 'sqlite';
  }

  private async updateOwnedMessage(
    client: any,
    physicalId: string,
    sessionId: string,
    data: Record<string, unknown>,
    tool?: ToolSource,
  ): Promise<void> {
    const stale = 'dsh-storage: tool result source changed or is no longer an active model message';
    const where: Record<string, unknown> = { id: physicalId, sessionId, deletedAt: null };
    if (tool) {
      where.historyId = tool.historyId;
      where.type = 'model';
      if (this.needsLockedToolRead) {
        // SQL Server text equality can ignore case. SQLite compares JSON as
        // text, including whitespace. Compare exact values inside the write
        // transaction, which is already serializable for SQLite.
        const checkMetadata = data.metadata !== undefined;
        const current =
          this.config.provider === 'sqlite'
            ? await client.aiMessage.findUnique({
                where: { id: physicalId },
                select: { id: true, sessionId: true, toolCalls: true, metadata: checkMetadata },
              })
            : (
                await client.$queryRawUnsafe(
                  `SELECT id, session_id AS sessionId, tool_calls AS toolCalls,
            CASE WHEN @P1 = 1 THEN metadata END AS metadata
            FROM ${this.schema}ai_messages WITH (UPDLOCK) WHERE id = CAST(@P2 AS CHAR(36))`,
                  checkMetadata ? 1 : 0,
                  physicalId,
                )
              )[0];
        if (
          !current ||
          !this.records.matchesPhysicalId(current.id, physicalId) ||
          current.sessionId !== sessionId ||
          !isDeepStrictEqual(current.toolCalls, tool.toolCalls) ||
          (checkMetadata && !isDeepStrictEqual(current.metadata, tool.storedMetadata))
        )
          throw new StaleMessage(stale);
      } else {
        where.toolCalls = { equals: tool.toolCalls ?? this.anyJsonNull };
        if (data.metadata !== undefined)
          where.metadata = { equals: tool.storedMetadata ?? this.anyJsonNull };
      }
    }
    const res = await client.aiMessage.updateMany({ where, data });
    // MariaDB foundRows=false reports changed rows. Recheck the full CAS
    // predicate, not just the primary key, on an unchanged replay.
    if (res?.count === 0 && this.config.provider === 'mysql') {
      const matched = await client.aiMessage.findFirst({
        where,
        select: { id: true, sessionId: true },
      });
      if (matched?.id === physicalId && matched.sessionId === sessionId) return;
    }
    if (res?.count !== 1) {
      if (tool) throw new StaleMessage(stale);
      throw new Error('dsh-storage: message primary key is owned by a different session');
    }
  }

  private cacheActiveRollupId(sessionId: string, id: string): void {
    this.activeRollupIds.delete(sessionId);
    this.activeRollupIds.set(sessionId, id);
    if (this.activeRollupIds.size > DatabaseBackend.MAX_ACTIVE_ROLLUP_CACHE) {
      const oldest = this.activeRollupIds.keys().next().value;
      if (oldest !== undefined) this.activeRollupIds.delete(oldest);
    }
  }

  private client(): any {
    if (!this.prisma) throw new Error('dsh-storage database is not initialized');
    return this.prisma;
  }

  /** Load the pre-generated client for the configured provider (seam for tests). */
  protected async loadClient(): Promise<any> {
    const mod = await import(
      new URL(`../generated/${this.config.provider}/client.js`, import.meta.url).href
    );
    this.anyJsonNull = mod.Prisma.AnyNull;
    return mod.PrismaClient;
  }

  async init(): Promise<void> {
    if (this.prisma) return;
    if (this.initPromise) return this.initPromise;
    const token = this.closeToken;
    const ownsAdapter = this.config.adapter === undefined;
    const attempt = (async () => {
      const [PrismaClient, adapter] = await Promise.all([
        this.loadClient(),
        this.config.adapter === undefined
          ? createAdapter(this.config)
          : Promise.resolve(this.config.adapter),
      ]);
      if (this.closeToken !== token) {
        if (ownsAdapter) {
          await new PrismaClient({ adapter }).$disconnect?.().catch(() => {});
        }
        throw new Error('dsh-storage database initialization canceled by close');
      }
      const prisma = new PrismaClient({ adapter: this.schemaAwareAdapter(adapter, token) });
      try {
        await prisma.$connect();
      } catch (error) {
        await prisma.$disconnect?.().catch(() => {});
        throw error;
      }
      if (this.closeToken !== token) {
        await prisma.$disconnect?.().catch(() => {});
        throw new Error('dsh-storage database initialization canceled by close');
      }
      this.prisma = prisma;
    })();
    this.initPromise = attempt;
    try {
      await attempt;
    } finally {
      if (this.initPromise === attempt) {
        this.initPromise = null;
      }
    }
  }

  private toDbData(row: MessageRow): Record<string, unknown> {
    // SQL Server has no Prisma Json type: its variant uses text columns, so
    // JSON fields are serialized on write (derived from the provider — the
    // only valid combination, not a user knob).
    const { id: _ignored, ...restMetadata } = row.metadata ?? {};
    return {
      type: row.type,
      content: row.content,
      thoughts: this.records.jsonField(row.thoughts),
      model: row.model ?? undefined,
      tokens: this.records.jsonField(row.tokens),
      toolCalls: this.records.jsonField(row.toolCalls),
      agentId: row.agentId ?? undefined,
      metadata: this.records.jsonField({ id: row.id, ...restMetadata }),
      createdAt: row.createdAt,
    };
  }

  // A VARCHAR code page can silently substitute '?' for an unrepresentable key.
  private async createOwned(
    client: any,
    table: 'aiMessage' | 'aiChatHistory' | 'dshSessionArchive',
    args: { data: Record<string, unknown>; select?: { id: true } },
  ) {
    const { sessionId, scope } = args.data;
    if (
      this.config.provider !== 'sqlserver' ||
      !/[^\p{ASCII}]/u.test(String(sessionId) + String(scope ?? ''))
    )
      return client[table].create(args);
    const insert = async (tx: any) => {
      const row = await tx[table].create({
        data: args.data,
        select: { id: true, sessionId: true, ...(scope !== undefined ? { scope: true } : {}) },
      });
      if (row.sessionId !== sessionId || row.scope !== scope)
        throw new Error('dsh-storage: SQL Server cannot represent this session or scope exactly');
      return row;
    };
    return client === this.prisma ? client.$transaction(insert) : insert(client);
  }

  private async insertMessage(client: any, data: Record<string, unknown>): Promise<boolean> {
    // PostgreSQL rejects further commands in a transaction after a unique violation.
    if (this.config.provider === 'postgresql') {
      const result = await client.aiMessage.createMany({ data: [data], skipDuplicates: true });
      return result.count === 1;
    }
    // A host MSSQL adapter can enable XACT_ABORT. Reserve the key before
    // inserting so a duplicate cannot invalidate the surrounding transaction.
    if (this.config.provider === 'sqlserver' && this.config.adapter && client !== this.prisma) {
      const rows = await client.$queryRawUnsafe(
        `SELECT id FROM ${this.schema}ai_messages WITH (UPDLOCK, HOLDLOCK)
        WHERE id = CAST(@P1 AS CHAR(36))`,
        data.id,
      );
      if (rows.length) return false;
    }
    try {
      await this.createOwned(client, 'aiMessage', { data, select: { id: true } });
      return true;
    } catch (error: any) {
      if (error?.code !== 'P2002') throw error;
      return false;
    }
  }

  private async writeMessage(
    client: any,
    row: ToolSourceRow,
    previous?: ToolSourceRow | null,
  ): Promise<void> {
    let candidate = row;
    for (let attempt = 0; ; attempt++) {
      try {
        await this.writeSnapshot(client, candidate, previous);
        return;
      } catch (error) {
        const source = row[toolSource];
        if (attempt >= 2 || !(error instanceof StaleMessage) || !source || !row[toolWrite])
          throw error;
        // A replay and a sibling result may both win before this write.
        // Always rebase the original delta onto the same physical owner.
        const current = await client.aiMessage.findFirst({
          where: {
            id: source.id,
            sessionId: row.sessionId,
            historyId: null,
            deletedAt: null,
            type: 'model',
          },
          omit: { thoughts: true, tokens: true },
        });
        if (!current || current.id !== source.id || current.sessionId !== source.sessionId)
          throw error;
        const metadata = metadataOf(current.metadata);
        const logicalId = this.records.decodeLogicalId(storedLogicalIdOf(metadata), current.id);
        if (logicalId !== source.logicalId) throw error;
        const fresh = this.decodeMessage(current, metadata, logicalId, true);
        const retry = rebaseResults(parseToolCalls(source.toolCalls), source.metadata, row, fresh);
        if (!retry) throw error;
        if (retry instanceof Set) {
          error.conflicts = retry;
          throw error;
        }
        candidate = retry;
      }
    }
  }

  private async writeSnapshot(
    client: any,
    row: ToolSourceRow,
    previous?: ToolSourceRow | null,
  ): Promise<void> {
    const hashedId = messageKey(row.sessionId, row.id);
    const source = row[toolWrite] ? row[toolSource] : previous?.[toolSource];
    if (previous != null && !previous[toolSource])
      throw new Error('dsh-storage: original assistant snapshot required for replay');
    if (source && (source.logicalId !== row.id || source.sessionId !== row.sessionId))
      throw new Error('dsh-storage: source does not match message');
    if (row[toolWrite] && (!source || source.historyId != null || row.historyId != null))
      throw new Error('dsh-storage: tool result requires an active model message');
    const sourceId = source?.id;
    // Timestamp precision can be only one second. Compare the calls themselves
    // and leave unrelated fields untouched when applying a result.
    const data =
      source && row[toolWrite]
        ? {
            toolCalls: this.records.jsonField(row.toolCalls),
            ...(row.metadata?.attachments !== undefined &&
            !isDeepStrictEqual(row.metadata.attachments, source.metadata.attachments)
              ? {
                  metadata: this.records.jsonField({
                    ...source.metadata,
                    attachments: row.metadata.attachments,
                  }),
                }
              : {}),
          }
        : this.toDbData(row);
    if (sourceId !== undefined && !this.config.legacyMessageIds) {
      if (
        sourceId !== hashedId &&
        !(row[toolWrite] && this.records.matchesPhysicalId(sourceId, row.id))
      )
        throw new Error('dsh-storage: tool result source does not match message');
      return this.updateOwnedMessage(client, sourceId, row.sessionId, data, source);
    }
    if (row.historyId != null) {
      const history = await client.aiChatHistory.findFirst({
        where: { id: row.historyId },
        select: { id: true, sessionId: true, deletedAt: true },
      });
      if (
        !history ||
        history.deletedAt != null ||
        !this.records.matchesPhysicalId(history.id, row.historyId) ||
        history.sessionId !== row.sessionId
      ) {
        throw new Error('dsh-storage: message history is missing or owned by a different session');
      }
    }
    const create = { id: hashedId, sessionId: row.sessionId, historyId: row.historyId, ...data };
    // An observed miss is insert-only. A concurrent creator may already
    // have committed a result that this projection has never seen.
    const checkLegacy = this.records.canMatchLegacyId(row.id) && row.id !== hashedId;
    const staleReplay = 'dsh-storage: assistant source changed after lookup';
    if (previous === null && !source && !checkLegacy) {
      if (await this.insertMessage(client, create)) return;
      throw new Error(staleReplay);
    }
    // New default messages need no ownership lookup. On a duplicate, even a
    // hash may belong to an unrelated raw key from an older deployment.
    if (!this.config.legacyMessageIds && (await this.insertMessage(client, create))) return;
    const ids = sourceId !== undefined ? [sourceId] : checkLegacy ? [hashedId, row.id] : [hashedId];
    const existing = await this.readMessageOwnership(client, ids);
    const requireValidMetadata = (candidate: (typeof existing)[number]) => {
      if (candidate.invalidMetadata)
        throw new Error('dsh-storage: invalid metadata in stored message');
    };
    const findOwner = (rows: typeof existing) => {
      const owner = rows.find((candidate) =>
        this.records.matchesPhysicalId(candidate.id, hashedId),
      );
      if (owner && owner.sessionId !== row.sessionId) {
        throw new Error('dsh-storage: message primary key is owned by a different session');
      }
      if (owner) requireValidMetadata(owner);
      if (owner && owner.metaId !== row.id) {
        throw new Error('dsh-storage: message primary key belongs to a different logical message');
      }
      return owner;
    };
    let owner = findOwner(existing);
    if (checkLegacy && (!owner || owner.deletedAt != null)) {
      const legacy = existing.find(
        (candidate) =>
          candidate.sessionId === row.sessionId &&
          candidate.deletedAt == null &&
          this.records.matchesRawMessage(candidate.id, candidate.metaId, row.id),
      );
      if (legacy) {
        if (previous === null && !source) throw new Error(staleReplay);
        requireValidMetadata(legacy);
        await this.updateOwnedMessage(client, legacy.id, row.sessionId, data, source);
        return;
      }
    }
    if (sourceId !== undefined) {
      if (!owner || owner.deletedAt !== null)
        throw new Error('dsh-storage: tool result source no longer matches the message');
      await this.updateOwnedMessage(client, owner.id, row.sessionId, data, source);
      return;
    }
    if (!owner && this.config.legacyMessageIds) {
      if (await this.insertMessage(client, create)) return;
      owner = findOwner(await this.readMessageOwnership(client, [hashedId]));
    }
    if (previous === null) throw new Error(staleReplay);
    if (!owner) throw new Error('dsh-storage: cannot verify message primary key after conflict');
    await this.updateOwnedMessage(client, owner.id, row.sessionId, data);
  }

  async upsertMessage(row: MessageRow): Promise<void> {
    const client = this.client();
    if (this.needsLockedToolRead && row[toolWrite])
      return client.$transaction((tx: any) => this.writeMessage(tx, row));
    await this.writeMessage(client, row);
  }

  async readMessages(
    sessionId: string,
    messageId: string,
    lookup?: { toolCallId: string },
  ): Promise<MessageRow[]> {
    return this.readSnapshot(this.client(), sessionId, messageId, lookup);
  }

  private readSnapshot(
    client: any,
    sessionId: string,
    messageId: string,
    lookup?: { toolCallId: string },
  ) {
    const filter = lookup ? { historyId: null, type: 'model' } : {};
    const hashedId = messageKey(sessionId, messageId);
    const checkLegacy =
      this.records.canMatchLegacyId(messageId, Boolean(lookup)) && messageId !== hashedId;
    return this.readRows(
      {
        sessionId,
        deletedAt: null,
        ...filter,
        id: checkLegacy ? { in: [hashedId, messageId] } : hashedId,
      },
      {
        exactSessionId: sessionId,
        hashedId,
        expectedLogicalId: messageId,
        includeLegacyId: checkLegacy,
        toolCallId: lookup?.toolCallId,
        take: checkLegacy ? 2 : 1,
      },
      client,
    );
  }

  async readToolCallMessages(
    sessionId: string,
    callId: string,
    batchIds?: ReadonlySet<string>,
  ): Promise<MessageRow[]> {
    const prisma = this.client();
    const provider = this.config.provider;
    const sqlserver = provider === 'sqlserver';
    // SQL Server formats datetime2 with all seven fractional digits: a raw JS
    // Date would lose the 100ns precision needed by keyset pagination.
    const sortTime =
      provider === 'mysql'
        ? "DATE_FORMAT(created_at, '%Y-%m-%d %H:%i:%s.%f')"
        : provider === 'postgresql'
          ? "to_char(created_at, 'YYYY-MM-DD HH24:MI:SS.US')"
          : sqlserver
            ? "FORMAT(created_at, 'yyyy-MM-ddTHH:mm:ss.fffffff')"
            : 'CAST(created_at AS TEXT)';
    let cursor: { id: string; time: string | Date | null } | undefined;
    let nullPhase = false;
    // After the first 100 IDs, only track overlaps with this bounded batch.
    const newer = new Set<string>();
    const maxNewer = 100;

    for (;;) {
      const params: Array<string | Date | null> =
        provider === 'postgresql' ? [sessionId] : [sessionId, sessionId];
      let before = '';
      if (provider === 'postgresql') {
        // PostgreSQL defaults to NULLS FIRST, which cannot be paginated with a
        // single mixed-time cursor. Walk non-NULL timestamps first, then IDs
        // of NULL rows, instead of relying on a NULLS LAST index definition.
        if (nullPhase) {
          before =
            cursor?.time === null ? 'AND created_at IS NULL AND id < ?' : 'AND created_at IS NULL';
          if (cursor) params.push(cursor.id);
        } else {
          before = 'AND created_at IS NOT NULL';
          if (cursor?.time) {
            before += ' AND (created_at < ? OR (created_at = ? AND id < ?))';
            params.push(cursor.time, cursor.time, cursor.id);
          }
        }
      } else if (cursor) {
        if (cursor.time === null) {
          before = 'AND created_at IS NULL AND id < ?';
          params.push(cursor.id);
        } else {
          before = 'AND (created_at < ? OR (created_at = ? AND id < ?) OR created_at IS NULL)';
          params.push(cursor.time, cursor.time, cursor.id);
        }
      }
      const orderBy =
        provider === 'postgresql' && nullPhase ? 'id DESC' : 'created_at DESC, id DESC';
      if (sqlserver || provider === 'postgresql') {
        let index = sqlserver ? 2 : 1;
        before = before.replaceAll('?', () => `${sqlserver ? '@P' : '$'}${++index}`);
      }
      const sql = `SELECT ${sqlserver ? 'TOP 100 ' : ''}id, ${sqlserver ? 'session_id, ' : ''}tool_calls, ${sortTime} AS sort_time
        FROM ${this.schema}ai_messages WHERE ${this.caseInsensitiveSessionCollation ? this.exactSessionSqlPredicate() : provider === 'postgresql' ? 'session_id = $1' : 'session_id = ?'}
        ${provider === 'sqlite' ? 'AND session_id COLLATE BINARY = ?' : ''}
        AND deleted_at IS NULL AND history_id IS NULL AND type = 'model' AND tool_calls IS NOT NULL
        ${before} ORDER BY ${orderBy} ${sqlserver ? '' : 'LIMIT 100'}`;
      const page = await prisma.$queryRawUnsafe(sql, ...params);
      for (const row of page) {
        if (sqlserver && row.session_id !== undefined && row.session_id !== sessionId) continue;
        const calls = parseToolCalls(row.tool_calls);
        if (calls?.some((call) => call?.id === callId)) {
          const matched = await this.readRows(
            {
              sessionId,
              deletedAt: null,
              historyId: null,
              type: 'model',
              id: row.id,
            },
            { exactSessionId: sessionId },
          );
          if (
            !Array.isArray(matched[0]?.toolCalls) ||
            !matched[0].toolCalls.some((call) => call?.id === callId)
          )
            continue;
          const scannedRow = matched[0];
          const logicalId = scannedRow.id;
          const hashedId = messageKey(sessionId, logicalId);
          if (row.id !== hashedId) {
            if (!this.records.matchesPhysicalId(row.id, logicalId)) continue;
            const [canonical] = await this.readRows(
              { sessionId, deletedAt: null, historyId: null, type: 'model', id: hashedId },
              { exactSessionId: sessionId, hashedId, expectedLogicalId: logicalId },
            );
            if (canonical) matched[0] = this.chooseToolOwner(canonical, matched[0], callId);
          }
          // A raw hit may redirect to an older canonical row. Calls absent
          // from the scanned row can belong to an intervening message.
          const scanned =
            matched[0] !== scannedRow
              ? new Set(calls.slice(0, maxNewer).map((call) => call?.id))
              : undefined;
          if ((newer.size || scanned) && Array.isArray(matched[0].toolCalls)) {
            const ambiguous = matched[0].toolCalls
              .map((call) => call?.id)
              .filter(
                (id) =>
                  id !== callId &&
                  ((newer.size >= maxNewer && !batchIds?.has(id)) ||
                    newer.has(id) ||
                    (scanned && !scanned.has(id))),
              );
            if (ambiguous.length)
              Object.assign(matched[0], {
                [toolWrite]: { ...matched[0][toolWrite], newer: new Set(ambiguous) },
              });
          }
          return matched;
        }
        for (const call of calls ?? []) {
          if (typeof call?.id === 'string' && (newer.size < maxNewer || batchIds?.has(call.id)))
            newer.add(call.id);
        }
      }
      if (page.length < 100) {
        if (provider === 'postgresql' && !nullPhase) {
          nullPhase = true;
          cursor = undefined;
          continue;
        }
        return [];
      }
      const last = page.at(-1);
      cursor = { id: last.id, time: last.sort_time };
    }
  }

  private chooseToolOwner(canonical: MessageRow, raw: MessageRow, callId: string): MessageRow {
    if (!Array.isArray(canonical.toolCalls)) return raw;
    if (canonical.toolCalls.some((call) => call?.id === callId)) return canonical;
    // Split a raw batch only when a later result belongs on the canonical row.
    return Object.assign(raw, {
      [toolWrite]: { separate: new Set(canonical.toolCalls.map((call) => call?.id)) },
    });
  }

  private async readRows(
    where: Record<string, unknown>,
    options?: {
      exactSessionId?: string;
      hashedId?: string;
      expectedLogicalId?: string;
      includeLegacyId?: boolean;
      toolCallId?: string;
      take?: number;
    },
    client = this.client(),
  ): Promise<MessageRow[]> {
    const toolLookup = where.type === 'model';
    const rows =
      (await client.aiMessage.findMany({
        where,
        ...(toolLookup ? { omit: { thoughts: true, tokens: true } } : {}),
        orderBy: { createdAt: 'asc' },
        take: options?.take ?? 1,
      })) ?? [];
    const { exactSessionId, hashedId, expectedLogicalId, includeLegacyId, toolCallId } =
      options ?? {};
    // A query returns at most two keys. Ordinary replay should never need to
    // parse a shadowed raw row, even if it predates the canonical copy.
    if (hashedId && rows.length === 2 && rows[1].id === hashedId) rows.reverse();
    let canonical: MessageRow | undefined;
    for (const row of rows) {
      if (exactSessionId !== undefined && !matchesSessionId(row.sessionId, exactSessionId))
        continue;
      const hashed = row.id === hashedId;
      if (
        hashedId &&
        !hashed &&
        (!includeLegacyId ||
          expectedLogicalId === undefined ||
          !this.records.matchesPhysicalId(row.id, expectedLogicalId))
      )
        continue;
      let metadata: Record<string, unknown>;
      try {
        metadata = metadataOf(row.metadata);
      } catch (error) {
        if (toolLookup && error instanceof SyntaxError) continue;
        throw error;
      }
      const stored = storedLogicalIdOf(metadata);
      const id = this.records.decodeLogicalId(stored, row.id);
      if (expectedLogicalId !== undefined && (hashed ? stored : id) !== expectedLogicalId) continue;
      const message = this.decodeMessage(row, metadata, id, toolLookup);
      if (
        toolCallId === undefined ||
        (hashed &&
          Array.isArray(message.toolCalls) &&
          message.toolCalls.some((call) => call?.id === toolCallId))
      )
        return [message];
      if (hashed) canonical = message;
      else return [canonical ? this.chooseToolOwner(canonical, message, toolCallId) : message];
    }
    return canonical ? [canonical] : [];
  }

  private decodeMessage(
    row: any,
    metadata: Record<string, unknown>,
    id: string,
    toolLookup: boolean,
  ): MessageRow {
    const json = (value: unknown) => (typeof value === 'string' ? JSON.parse(value) : value);
    const toolCalls = toolLookup ? parseToolCalls(row.toolCalls) : json(row.toolCalls);
    const storedThoughts = json(row.thoughts);
    const thoughts = Array.isArray(storedThoughts)
      ? storedThoughts.map((thought) => {
          if (
            thought &&
            typeof thought === 'object' &&
            !('content' in thought) &&
            'description' in thought
          ) {
            const { description, ...rest } = thought;
            return { ...rest, content: description };
          }
          return thought;
        })
      : typeof storedThoughts === 'string'
        ? [{ content: storedThoughts }]
        : storedThoughts;
    const message: ToolSourceRow = {
      ...(toolLookup ? { [toolWrite]: {} } : {}),
      id,
      sessionId: row.sessionId,
      historyId: row.historyId,
      type: row.type,
      content: row.content,
      thoughts,
      model: row.model,
      tokens: json(row.tokens),
      toolCalls,
      agentId: row.agentId,
      // Keep mutable attachment lists separate from the write guard.
      metadata: toolLookup
        ? {
            ...metadata,
            ...(Array.isArray(metadata.attachments)
              ? { attachments: metadata.attachments.slice() }
              : {}),
          }
        : metadata,
      createdAt: row.createdAt,
    };
    // Pin both warm and cold hits before a concurrent replay can change
    // which physical row wins the logical-ID lookup.
    if (message.type === 'model')
      message[toolSource] = {
        id: row.id,
        logicalId: id,
        historyId: row.historyId ?? null,
        sessionId: row.sessionId,
        // A caller can assign call.result in place. Keep the original call
        // objects separate from the mutable values exposed by the public API.
        toolCalls: Array.isArray(row.toolCalls)
          ? row.toolCalls.map((call: any) =>
              call && typeof call === 'object' ? { ...call } : call,
            )
          : row.toolCalls,
        metadata,
        storedMetadata: row.metadata,
      };
    return message;
  }

  /**
   * Locate active (non-archived) rollup rows for a session using bounded cursor pages.
   * Archived histories carry `ARCHIVED_HISTORY_KEY: true` so deleting their last linked
   * message never turns an archived rollup back into the active one.
   */
  private async findActiveRollups(
    client: any,
    sessionId: string,
    options?: { excludeId?: string; onlyFirst?: boolean },
  ): Promise<any[]> {
    const excludeId = options?.excludeId;
    const onlyFirst = Boolean(options?.onlyFirst);
    // Fast O(1) path: look up the cached stable active rollup row ID by primary key.
    if (onlyFirst && !excludeId) {
      const cachedId = this.activeRollupIds.get(sessionId);
      if (cachedId) {
        const cached = await client.aiChatHistory.findFirst({
          where: { id: cachedId, sessionId, deletedAt: null, messages: { none: {} } },
        });
        if (
          cached &&
          matchesSessionId(cached.sessionId, sessionId) &&
          !isArchivedHistory(cached.metadata)
        ) {
          this.cacheActiveRollupId(sessionId, cachedId);
          return [cached];
        }
        this.activeRollupIds.delete(sessionId);
      }
    }

    const active: any[] = [];
    const pageSize = 50;
    let cursorId: string | undefined;
    while (true) {
      const where: Record<string, unknown> = {
        sessionId,
        deletedAt: null,
        messages: { none: {} },
        ...(excludeId ? { id: { not: excludeId } } : {}),
      };
      const rows =
        (await client.aiChatHistory.findMany({
          where,
          orderBy: [{ lastMessageAt: 'desc' }, { id: 'desc' }],
          ...(cursorId ? { cursor: { id: cursorId }, skip: 1 } : {}),
          take: pageSize,
        })) ?? [];
      if (rows.length === 0) break;
      for (const row of rows) {
        if (matchesSessionId(row?.sessionId, sessionId) && !isArchivedHistory(row?.metadata)) {
          active.push(row);
          if (onlyFirst) {
            if (typeof row?.id === 'string' && !excludeId) {
              this.cacheActiveRollupId(sessionId, row.id);
            }
            return active;
          }
        }
      }
      if (rows.length < pageSize) break;
      const lastId = rows.at(-1)?.id;
      if (typeof lastId !== 'string' || lastId === cursorId) break;
      cursorId = lastId;
    }
    if (active.length > 0 && typeof active[0]?.id === 'string' && !excludeId) {
      this.cacheActiveRollupId(sessionId, active[0].id);
    }
    return active;
  }

  async readSession(sessionId: string): Promise<SessionRow | null> {
    const [row] = await this.findActiveRollups(this.client(), sessionId, { onlyFirst: true });
    if (!row) return null;
    return {
      sessionId: row.sessionId,
      title: row.title,
      messageCount: row.messageCount,
      totalTokens: Number(row.totalTokens),
      firstMessageAt: row.firstMessageAt,
      lastMessageAt: row.lastMessageAt,
      // SQL Server stores JSON columns as text — parse them back on read.
      metadata:
        row.metadata == null
          ? undefined
          : typeof row.metadata === 'string'
            ? JSON.parse(row.metadata)
            : row.metadata,
    };
  }

  private async writeSession(
    client: any,
    row: SessionRow,
    mode: 'upsert' | 'seed' = 'upsert',
  ): Promise<void> {
    // Find-then-write is race-free because the plugin serializes event
    // processing per session (see the per-session chain in index.ts). The
    // cuid primary key matches the source project and early-scaffold rows,
    // so existing data is continued, never duplicated.
    const [existing] = await this.findActiveRollups(client, row.sessionId, { onlyFirst: true });
    // Tool results carry no usage, title or count delta. Their cached rollup
    // may predate an independent replay, including on a successful retry.
    if (existing && mode === 'seed') return;
    let cleanMetadata = row.metadata;
    if (cleanMetadata && ARCHIVED_HISTORY_KEY in cleanMetadata) {
      const { [ARCHIVED_HISTORY_KEY]: _omitted, ...rest } = cleanMetadata;
      cleanMetadata = rest;
    }
    const data = {
      sessionId: row.sessionId,
      title: row.title ?? undefined,
      messageCount: row.messageCount,
      totalTokens: BigInt(row.totalTokens),
      firstMessageAt: row.firstMessageAt ?? undefined,
      lastMessageAt: row.lastMessageAt ?? undefined,
      metadata: this.records.jsonField(cleanMetadata),
    };
    if (existing) {
      await client.aiChatHistory.update({ where: { id: existing.id }, data });
      if (typeof existing.id === 'string') {
        this.cacheActiveRollupId(row.sessionId, existing.id);
      }
    } else {
      const created = await this.createOwned(client, 'aiChatHistory', { data });
      if (typeof created?.id === 'string') {
        this.cacheActiveRollupId(row.sessionId, created.id);
      }
    }
  }

  async upsertSession(row: SessionRow): Promise<void> {
    await this.writeSession(this.client(), row);
  }

  async upsertEvent(
    message: MessageRow | null,
    session: SessionRow,
    previous?: MessageRow | null,
  ): Promise<void> {
    if (message && message.sessionId !== session.sessionId)
      throw new Error('dsh-storage: message and rollup belong to different sessions');
    const replay = message && previous && !message[toolWrite];
    const commit = async (tx: any) => {
      if (replay) await this.writeReplay(tx, message, previous);
      else if (message) await this.writeMessage(tx, message, previous);
      await this.writeSession(tx, session, message?.[toolWrite] ? 'seed' : 'upsert');
    };
    const client = this.client();
    if (!replay) {
      await client.$transaction(
        commit,
        this.config.provider === 'mysql' ? { isolationLevel: 'ReadCommitted' } : undefined,
      );
      return;
    }
    // A writer may finish after the serializable read but before UPDATE.
    // Only retry an explicitly rolled-back transaction, never an ambiguous commit.
    const options = { isolationLevel: 'Serializable' };
    try {
      await client.$transaction(commit, options);
    } catch (error) {
      if (!error || typeof error !== 'object' || !('code' in error) || error.code !== 'P2034')
        throw error;
      await client.$transaction(commit, options);
    }
  }

  // Only an existing assistant replay needs a full projection comparison.
  // The serializable transaction keeps the verified row stable through the
  // update, including fields whose SQL equality is case insensitive.
  private async writeReplay(client: any, row: MessageRow, previous: ToolSourceRow) {
    const source = previous[toolSource];
    if (!source) throw new Error('dsh-storage: original assistant snapshot required for replay');
    if (source.logicalId !== row.id || source.sessionId !== row.sessionId || row.type !== 'model')
      throw new Error('dsh-storage: source does not match message');
    if (source.historyId != null)
      return this.writeSnapshot(client, replayAssistant(row, previous), previous);
    const [fresh]: ToolSourceRow[] = await this.readSnapshot(client, row.sessionId, row.id);
    if (
      !fresh ||
      fresh[toolSource]?.id !== source.id ||
      fresh.historyId != null ||
      !canReplayAssistant(previous, fresh)
    )
      throw new Error('dsh-storage: assistant source changed after lookup');
    await this.updateOwnedMessage(
      client,
      source.id,
      row.sessionId,
      this.toDbData(replayAssistant(row, fresh)),
    );
  }

  /**
   * Indexed equality plus an exact binary residual predicate for case-insensitive
   * collations (MySQL and SQL Server). Always takes `[sessionId, sessionId]` as its
   * first two bind parameters.
   *
   * On SQL Server, `session_id` is VARCHAR(100) while the MSSQL driver binds JS
   * strings as NVARCHAR, so both operands are normalized to NVARCHAR(MAX) before
   * casting to VARBINARY(MAX) to compare identical UTF-16LE bytes without truncation.
   */
  private exactSessionSqlPredicate(): string {
    return this.config.provider === 'mysql'
      ? 'session_id = ? AND BINARY session_id = BINARY ?'
      : 'session_id = @P1 AND CAST(CAST(session_id AS NVARCHAR(MAX)) AS VARBINARY(MAX)) = CAST(CAST(@P2 AS NVARCHAR(MAX)) AS VARBINARY(MAX))';
  }

  private async activeMessageStats(
    tx: any,
    sessionId: string,
  ): Promise<{ count: number; minCreatedAt: Date | null; maxCreatedAt: Date | null }> {
    const where = { sessionId, historyId: null, deletedAt: null };
    if (!this.caseInsensitiveSessionCollation) {
      const stats = await tx.aiMessage.aggregate({
        where,
        _count: { _all: true },
        _min: { createdAt: true },
        _max: { createdAt: true },
      });
      return {
        count: stats._count._all as number,
        minCreatedAt: stats._min?.createdAt ?? null,
        maxCreatedAt: stats._max?.createdAt ?? null,
      };
    }

    // Push COUNT/MIN/MAX into one indexed SQL query with an exact binary residual
    // filter so MySQL/SQL Server CI collations isolate case-only siblings in O(1) calls.
    const sql = `SELECT COUNT(*) AS cnt, MIN(created_at) AS min_at, MAX(created_at) AS max_at
      FROM ${this.schema}ai_messages
      WHERE ${this.exactSessionSqlPredicate()}
        AND history_id IS NULL AND deleted_at IS NULL`;
    const rows = (await tx.$queryRawUnsafe(sql, sessionId, sessionId)) ?? [];
    const row = rows[0];
    return {
      count: Number(row?.cnt ?? 0),
      minCreatedAt: toDate(row?.min_at),
      maxCreatedAt: toDate(row?.max_at),
    };
  }

  async quarantineInterruptedArchive(
    sessionId: string,
    historyId: string,
    expectedCount: number,
    foreignMessageId: string,
  ) {
    await quarantineInterruptedArchive(
      this.client(),
      this.records,
      sessionId,
      historyId,
      expectedCount,
      foreignMessageId,
    );
    this.activeRollupIds.delete(sessionId);
  }

  prepareMessageRollback(sessionId: string, messageId: string) {
    return prepareMessageRollback(this.client(), this.records, sessionId, messageId);
  }

  async archiveSession(sessionId: string): Promise<string | null> {
    const client = this.client();
    const { expected, historyId } = await client.$transaction(async (tx: any) => {
      const stats = await this.activeMessageStats(tx, sessionId);
      const expected = stats.count;
      // A previous batch may have attached messages already. Resume that marked
      // history before considering a newer active rollup or an empty finalization.
      const interruptedHistoryId = await this.findInProgressHistoryId(tx, sessionId);
      if (interruptedHistoryId) return { expected, historyId: interruptedHistoryId };
      if (expected === 0) return { expected, historyId: null };

      // Active rollups have no attached messages and are not marked archived.
      const [active] = await this.findActiveRollups(tx, sessionId, { onlyFirst: true });
      const rollup = {
        messageCount: Math.max(active?.messageCount ?? 0, expected),
        firstMessageAt: minDate(active?.firstMessageAt, stats.minCreatedAt),
        lastMessageAt: maxDate(active?.lastMessageAt, stats.maxCreatedAt),
      };
      if (active) {
        await tx.aiChatHistory.update({
          where: { id: active.id },
          data: {
            ...rollup,
            metadata: this.records.jsonField({
              ...metadataOf(active.metadata),
              [TOKEN_BASELINE_KEY]: Number(active.totalTokens ?? 0n),
              [MESSAGE_COUNT_BASELINE_KEY]: rollup.messageCount,
              [ARCHIVE_IN_PROGRESS]: true,
            }),
          },
        });
        this.activeRollupIds.delete(sessionId);
        return { expected, historyId: active.id };
      }

      const history = await this.createOwned(tx, 'aiChatHistory', {
        data: {
          sessionId,
          ...rollup,
          totalTokens: 0n,
          metadata: this.records.jsonField({
            [MESSAGE_COUNT_BASELINE_KEY]: rollup.messageCount,
            [ARCHIVE_IN_PROGRESS]: true,
          }),
        },
        select: { id: true },
      });
      this.activeRollupIds.delete(sessionId);
      return { expected, historyId: history.id };
    });
    if (!historyId) return null;

    // Keep each write batch short instead of holding one transaction over the
    // entire active segment. The final aggregate is the correctness barrier.
    const sqlserver = this.config.provider === 'sqlserver';
    const candidateSql = this.caseInsensitiveSessionCollation
      ? `SELECT ${sqlserver ? 'TOP 100 ' : ''}id
        FROM ${this.schema}ai_messages
        WHERE ${this.exactSessionSqlPredicate()}
          AND history_id IS NULL AND deleted_at IS NULL${sqlserver ? '' : ' LIMIT 100'}`
      : null;
    const active = { historyId: null, deletedAt: null };
    let updated = 0;
    while (updated < expected) {
      const candidates = candidateSql
        ? await client.$queryRawUnsafe(candidateSql, sessionId, sessionId)
        : await client.aiMessage.findMany({
            where: { sessionId, ...active },
            select: { id: true },
            take: 100,
          });
      if (!candidates.length) break;
      const batch = await client.aiMessage.updateMany({
        where: { id: { in: candidates.map((row: any) => row.id) }, ...active },
        data: { historyId },
      });
      if (!batch.count) break;
      updated += batch.count;
    }
    if (updated !== expected) throw new Error('active messages changed during archive');

    await client.$transaction(async (tx: any) => {
      const stats = await tx.aiMessage.aggregate({
        where: { historyId, deletedAt: null },
        _count: { _all: true },
        _min: { createdAt: true },
        _max: { createdAt: true },
      });
      const current = await tx.aiChatHistory.findFirst({
        where: { id: historyId },
        select: {
          metadata: true,
          totalTokens: true,
          messageCount: true,
          firstMessageAt: true,
          lastMessageAt: true,
        },
      });
      const otherActiveRollups = await this.findActiveRollups(tx, sessionId, {
        excludeId: historyId,
      });
      const latestActive = otherActiveRollups[0];
      const currentTokens = current?.totalTokens ?? 0n;
      const baselineValue = metadataOf(latestActive?.metadata)[TOKEN_BASELINE_KEY];
      const baseline = Number(baselineValue);
      let totalTokens = currentTokens;
      if (latestActive && Number.isSafeInteger(baseline) && baseline >= 0) {
        // The baseline records the active rollup's seed total. Everything
        // after it belongs to this archive, including restart-only deltas.
        const delta = latestActive.totalTokens - BigInt(baseline);
        if (delta > 0n) totalTokens += delta;
      } else if (latestActive && latestActive.totalTokens > currentTokens) {
        // Legacy rows without a baseline keep the cumulative compatibility path.
        totalTokens = latestActive.totalTokens;
      }

      // Preserve restart-only message count deltas across an interrupted archive,
      // even when earlier rows were pruned before the interruption.
      const currentCount = current?.messageCount ?? 0;
      const countBaselineValue = metadataOf(latestActive?.metadata)[MESSAGE_COUNT_BASELINE_KEY];
      const countBaseline = Number(countBaselineValue);
      let messageCount = Math.max(currentCount, stats._count._all);
      if (latestActive && Number.isSafeInteger(countBaseline) && countBaseline >= 0) {
        const countDelta = (latestActive.messageCount ?? 0) - countBaseline;
        if (countDelta > 0) {
          messageCount = Math.max(messageCount, currentCount + countDelta);
        }
      } else if (
        latestActive &&
        (latestActive.messageCount ?? 0) > 0 &&
        currentCount > stats._count._all
      ) {
        // Restart-only active rollup without an explicit count baseline: add its delta on top
        // of the pruned lifetime count so post-restart messages are not lost when it is reset.
        messageCount = Math.max(messageCount, currentCount + latestActive.messageCount);
      }

      const metadata: Record<string, unknown> = {
        ...metadataOf(current?.metadata),
        [ARCHIVED_HISTORY_KEY]: true,
      };
      delete metadata[ARCHIVE_IN_PROGRESS];
      await tx.aiChatHistory.update({
        where: { id: historyId },
        data: {
          messageCount,
          totalTokens,
          firstMessageAt: minDate(
            minDate(current?.firstMessageAt, latestActive?.firstMessageAt),
            stats._min.createdAt,
          ),
          lastMessageAt: maxDate(
            maxDate(current?.lastMessageAt, latestActive?.lastMessageAt),
            stats._max.createdAt,
          ),
          metadata: this.records.jsonField(metadata),
        },
      });
      // A recovery may have created a second active rollup during the failed
      // batches. Reset only genuine active rollups by stable row ID so previously
      // archived histories (whose messages may have been pruned) are never touched.
      for (const active of otherActiveRollups) {
        const activeMetadata = { ...metadataOf(active.metadata) };
        delete activeMetadata[ARCHIVE_IN_PROGRESS];
        delete activeMetadata[TOKEN_BASELINE_KEY];
        delete activeMetadata[MESSAGE_COUNT_BASELINE_KEY];
        await tx.aiChatHistory.update({
          where: { id: active.id },
          data: {
            messageCount: 0,
            totalTokens: 0n,
            firstMessageAt: null,
            lastMessageAt: null,
            metadata: this.records.jsonField(activeMetadata),
          },
        });
      }
      this.activeRollupIds.delete(sessionId);
    });
    return historyId;
  }

  private checkArchiveKey(scope: string, sessionId: string): void {
    // Both VARCHAR unique keys can ignore trailing spaces even under binary collations.
    if (this.caseInsensitiveSessionCollation && (scope.endsWith(' ') || sessionId.endsWith(' ')))
      throw new Error(
        'dsh-storage: archive scope and session ID cannot end in a space on MySQL or SQL Server',
      );
  }

  async readArchive(scope: string, sessionId: string): Promise<SessionArchiveRecord | null> {
    this.checkArchiveKey(scope, sessionId);
    const row = await this.client().dshSessionArchive.findUnique({
      where: { scope_sessionId: { scope, sessionId } },
    });
    if (!row || !matchesSessionId(row.sessionId, sessionId) || row.scope !== scope) return null;
    const rawAttachments =
      typeof row.attachments === 'string' ? JSON.parse(row.attachments) : row.attachments;
    const attachments: ArchivedAttachmentEntry[] = Array.isArray(rawAttachments)
      ? rawAttachments
      : [];
    return {
      id: row.id,
      scope: row.scope,
      sessionId: row.sessionId,
      revision: row.revision,
      destinationId: row.destinationId,
      objectKey: row.objectKey,
      objectVersion: row.objectVersion ?? null,
      relativePath: row.relativePath,
      sha256: row.sha256,
      sizeBytes: Number(row.sizeBytes),
      coveredSeq: row.coveredSeq,
      formatGeneration: row.formatGeneration ?? null,
      attachments,
      provenance: row.provenance === 'sql-seed' ? 'sql-seed' : 'native',
      status: row.status === 'blocked' ? 'blocked' : 'committed',
      blockedReason: row.blockedReason ?? null,
      cleanupWatermark: row.cleanupWatermark ?? null,
      createdAt: row.createdAt,
      updatedAt: row.updatedAt,
    };
  }

  async commitArchiveRevision(input: CommitArchiveInput): Promise<CommitArchiveResult> {
    const client = this.client();
    const nextRevision = input.expectedRevision + 1;
    const data = {
      revision: nextRevision,
      destinationId: input.destinationId,
      objectKey: input.objectKey,
      objectVersion: input.objectVersion ?? null,
      relativePath: input.relativePath,
      sha256: input.sha256,
      sizeBytes: BigInt(input.sizeBytes),
      coveredSeq: input.coveredSeq,
      formatGeneration: input.formatGeneration ?? null,
      attachments: this.records.jsonField(input.attachments),
      provenance: input.provenance,
      status: 'committed',
      blockedReason: null,
    };

    const key = { scope: input.scope, sessionId: input.sessionId };
    const result = await this.updateOwnedArchive(client, key, data, input.expectedRevision);
    if (result === 'updated') return { committed: true, revision: nextRevision };
    if (result === 'conflict' || input.expectedRevision !== 0)
      return { committed: false, reason: 'conflict' };
    try {
      await this.createOwned(client, 'dshSessionArchive', { data: { ...key, ...data } });
      return { committed: true, revision: nextRevision };
    } catch (error: any) {
      if (error?.code === 'P2002') return { committed: false, reason: 'conflict' };
      throw error;
    }
  }

  private async updateOwnedArchive(
    client: any,
    key: { scope: string; sessionId: string },
    data: Record<string, unknown>,
    revision?: number,
  ): Promise<'updated' | 'conflict' | 'missing'> {
    this.checkArchiveKey(key.scope, key.sessionId);
    let where: typeof key | { id: string } = key;
    if (this.caseInsensitiveSessionCollation) {
      const existing = await client.dshSessionArchive.findUnique({
        where: { scope_sessionId: key },
        select: { id: true, scope: true, sessionId: true },
      });
      if (!existing) return 'missing';
      if (existing.scope !== key.scope || existing.sessionId !== key.sessionId) return 'conflict';
      where = { id: existing.id };
    }
    const updated = await client.dshSessionArchive.updateMany({
      where: revision === undefined ? where : { ...where, revision },
      data,
    });
    if (updated.count === 1) return 'updated';
    return this.caseInsensitiveSessionCollation ? 'conflict' : 'missing';
  }

  async recordArchiveBlocked(scope: string, sessionId: string, reason: string): Promise<void> {
    const client = this.client();
    const key = { scope, sessionId };
    const data = { blockedReason: reason };
    if ((await this.updateOwnedArchive(client, key, data)) !== 'missing') return;

    // First-sync block before any committed revision exists.
    try {
      await this.createOwned(client, 'dshSessionArchive', {
        data: {
          scope,
          sessionId,
          revision: 0,
          destinationId: '',
          objectKey: '',
          relativePath: '',
          sha256: '0'.repeat(64),
          sizeBytes: 0n,
          coveredSeq: -1,
          provenance: 'native',
          status: 'blocked',
          blockedReason: reason,
        },
      });
    } catch (error: any) {
      if (error?.code === 'P2002') {
        await this.updateOwnedArchive(client, key, data);
        return;
      }
      throw error;
    }
  }

  private async verifyPrunePreconditions(
    client: any,
    input: PruneArchivedMessagesInput,
  ): Promise<{ ok: false; result: PruneArchivedMessagesResult } | ({ ok: true } & PruneContext)> {
    this.checkArchiveKey(input.scope, input.sessionId);
    const archiveRow = await client.dshSessionArchive.findUnique({
      where: { scope_sessionId: { scope: input.scope, sessionId: input.sessionId } },
    });
    if (
      archiveRow?.status !== 'committed' ||
      !archiveRow.objectKey ||
      !matchesSessionId(archiveRow.sessionId, input.sessionId) ||
      (archiveRow.scope !== undefined && archiveRow.scope !== input.scope)
    ) {
      return {
        ok: false,
        result: { prunedCount: 0, cleanupWatermark: null, skippedReason: 'not-committed' },
      };
    }
    const existingWatermark = (archiveRow.cleanupWatermark as number | null) ?? null;
    const committedCoveredSeq = archiveRow.coveredSeq as number;
    if (
      archiveRow.revision !== input.expectedRevision ||
      !Number.isSafeInteger(committedCoveredSeq) ||
      input.coveredSeq !== committedCoveredSeq
    ) {
      return {
        ok: false,
        result: {
          prunedCount: 0,
          cleanupWatermark: existingWatermark,
          skippedReason: 'revision-mismatch',
        },
      };
    }
    if (!Array.isArray(input.verifiedMessageEvents)) {
      return {
        ok: false,
        result: {
          prunedCount: 0,
          cleanupWatermark: existingWatermark,
          skippedReason: 'verification-required',
        },
      };
    }

    const cp = input.pruneActiveBeforeCheckpoint ?? null;
    if (cp !== null) {
      if (
        typeof cp.compactionId !== 'string' ||
        cp.compactionId.length === 0 ||
        !Number.isSafeInteger(cp.seq) ||
        cp.seq > committedCoveredSeq
      ) {
        return {
          ok: false,
          result: {
            prunedCount: 0,
            cleanupWatermark: existingWatermark,
            skippedReason: 'revision-mismatch',
          },
        };
      }
    }

    // Confirm exact (compactionId, seq) checkpoint durability in SQL before pruning active rows.
    let hasVerifiedCheckpoint = false;
    if (cp !== null) {
      const checkpoints = this.caseInsensitiveSessionCollation
        ? await client.$queryRawUnsafe(
            `SELECT id, session_id AS sessionId, metadata FROM ${this.schema}ai_messages
           WHERE ${this.exactSessionSqlPredicate()} AND history_id IS NULL
             AND deleted_at IS NULL AND type = 'utility_compressor'`,
            input.sessionId,
            input.sessionId,
          )
        : ((await client.aiMessage.findMany({
            where: {
              sessionId: input.sessionId,
              historyId: null,
              deletedAt: null,
              type: 'utility_compressor',
            },
            select: { id: true, sessionId: true, metadata: true },
          })) ?? []);
      hasVerifiedCheckpoint = checkpoints.some((row: any) => {
        if (!matchesSessionId(row.sessionId, input.sessionId)) return false;
        const meta = metadataOf(row.metadata);
        const cpId = this.records.decodeLogicalId(storedLogicalIdOf(meta), row.id);
        return cpId === cp.compactionId && meta.seq === cp.seq;
      });
    }

    return {
      ok: true,
      scope: input.scope,
      sessionId: input.sessionId,
      expectedRevision: input.expectedRevision,
      archiveRow: {
        objectKey: archiveRow.objectKey as string,
        cleanupWatermark: existingWatermark,
      },
      committedCoveredSeq,
      batchSize: Math.max(1, input.batchSize ?? 100),
      pruneActiveBeforeCheckpoint: cp,
      hasVerifiedCheckpoint,
      verifiedById: new Map(input.verifiedMessageEvents.map((ev) => [ev.id, ev.seq])),
      verifiedToolResults: (() => {
        const map = new Map<string, string | null>();
        for (const item of input.verifiedToolResults ?? []) {
          const digest = toolResultDigest(item.result, item.error);
          const prev = map.get(item.callId);
          if (prev === undefined) map.set(item.callId, digest);
          else if (prev !== digest) map.set(item.callId, null);
        }
        const unique = new Map<string, string>();
        for (const [k, v] of map) {
          if (v !== null) unique.set(k, v);
        }
        return unique;
      })(),
      verifiedCheckpoints: new Map(
        (input.verifiedCompactionCheckpoints ?? []).map((item) => [item.compactionId, item.seq]),
      ),
    };
  }

  private async findInProgressHistoryId(tx: any, sessionId: string): Promise<string | null> {
    // Replay can refresh any linked message. The active rollup can also carry
    // the marker after a retry, so resume only the history with attached rows.
    const provider = this.config.provider;
    const sqlserver = provider === 'sqlserver';
    const marker = {
      sqlite: `json_type(CASE WHEN json_valid(metadata) THEN metadata END, '$."${ARCHIVE_IN_PROGRESS}"') = 'true'`,
      postgresql: `metadata::jsonb->'${ARCHIVE_IN_PROGRESS}' = 'true'::jsonb`,
      mysql: `JSON_TYPE(JSON_EXTRACT(metadata, '$."${ARCHIVE_IN_PROGRESS}"')) = 'BOOLEAN'
        AND JSON_CONTAINS(metadata, 'true', '$."${ARCHIVE_IN_PROGRESS}"') = 1`,
      sqlserver: `JSON_VALUE(CASE WHEN ISJSON(metadata) = 1 THEN metadata END,
        '$."${ARCHIVE_IN_PROGRESS}"') COLLATE Latin1_General_100_BIN2 = N'true'`,
    }[provider];
    // An interrupted batch may have linked only sibling rows. Check both owners.
    const session = sqlserver ? '@P1' : provider === 'postgresql' ? '$1' : '?';
    const historyOwner = sqlserver
      ? 'CAST(CAST(h.session_id AS NVARCHAR(MAX)) AS VARBINARY(MAX)) = CAST(CAST(@P2 AS NVARCHAR(MAX)) AS VARBINARY(MAX))'
      : 'BINARY h.session_id = BINARY ?';
    const linkedSession = this.caseInsensitiveSessionCollation
      ? ` AND (${historyOwner} OR (${this.exactSessionSqlPredicate()}))`
      : '';
    const sql = `SELECT ${sqlserver ? 'TOP 1 metadata, ' : ''}id, session_id FROM ${this.schema}ai_chat_histories h
      WHERE session_id = ${session} AND deleted_at IS NULL AND ${marker}
        AND EXISTS (SELECT 1 FROM ${this.schema}ai_messages m WHERE m.history_id = h.id AND m.deleted_at IS NULL${linkedSession})${sqlserver ? '' : ' LIMIT 1'}`;
    const params =
      provider === 'mysql'
        ? [sessionId, sessionId, sessionId, sessionId]
        : sqlserver
          ? [sessionId, sessionId]
          : [sessionId];
    const [candidate] = await tx.$queryRawUnsafe(sql, ...params);
    if (!candidate) return null;
    // JSON_VALUE also returns 'true' for a string. Never resume from a non-boolean.
    if (sqlserver && metadataOf(candidate.metadata)[ARCHIVE_IN_PROGRESS] !== true)
      throw new Error('dsh-storage: invalid archive marker');
    const historyId = candidate.id as string;
    if (candidate.session_id !== sessionId) {
      throw new Error('dsh-storage: in-progress archive history is owned by a different session');
    }
    // Older case-insensitive batches could link another session's messages
    // to this history. Never resume or finalize a mixed archive.
    const foreign = this.caseInsensitiveSessionCollation
      ? (
          await tx.$queryRawUnsafe(
            `SELECT ${sqlserver ? 'TOP 1 ' : ''}id FROM ${this.schema}ai_messages
           WHERE NOT (${this.exactSessionSqlPredicate()})
             AND history_id = ${sqlserver ? '@P3' : '?'} AND deleted_at IS NULL${sqlserver ? '' : ' LIMIT 1'}`,
            sessionId,
            sessionId,
            historyId,
          )
        )[0]
      : await tx.aiMessage.findFirst({
          where: { historyId, deletedAt: null, sessionId: { not: sessionId } },
          select: { id: true },
        });
    if (foreign)
      throw new Error(
        'dsh-storage: interrupted archive contains messages from a different session',
      );
    return historyId;
  }

  private readPrunePage(client: any, sessionId: string, batchSize: number, cursorId?: string) {
    if (!this.caseInsensitiveSessionCollation) {
      return client.aiMessage.findMany({
        where: {
          sessionId,
          deletedAt: null,
          ...(cursorId ? { id: { gt: cursorId } } : {}),
        },
        select: {
          id: true,
          sessionId: true,
          historyId: true,
          type: true,
          metadata: true,
          toolCalls: true,
          updatedAt: true,
        },
        orderBy: { id: 'asc' },
        take: batchSize,
      });
    }
    const sqlserver = this.config.provider === 'sqlserver';
    if (!Number.isSafeInteger(batchSize) || batchSize < 1)
      throw new RangeError('Invalid prune batch size');
    const cursor = cursorId === undefined ? '' : `AND id > ${sqlserver ? '@P3' : '?'}`;
    return client.$queryRawUnsafe(
      `SELECT ${sqlserver ? `TOP ${batchSize} ` : ''}id, session_id AS sessionId, history_id AS historyId,
        type, metadata, tool_calls AS toolCalls, updated_at AS updatedAt
       FROM ${this.schema}ai_messages WHERE ${this.exactSessionSqlPredicate()} AND deleted_at IS NULL ${cursor}
       ORDER BY id ASC${sqlserver ? '' : ` LIMIT ${batchSize}`}`,
      sessionId,
      sessionId,
      ...(cursorId === undefined ? [] : [cursorId]),
    );
  }

  private async forEachMessagePage(
    client: any,
    sessionId: string,
    batchSize: number,
    onPage: (page: any[]) => Promise<boolean> | boolean,
  ): Promise<void> {
    let cursorId: string | undefined;
    while (true) {
      const page = (await this.readPrunePage(client, sessionId, batchSize, cursorId)) ?? [];
      if (page.length === 0) break;
      cursorId = page.at(-1).id as string;
      const exactPage = page.filter((row: any) => matchesSessionId(row.sessionId, sessionId));
      const keepGoing = exactPage.length > 0 ? await onPage(exactPage) : true;
      if (!keepGoing || page.length < batchSize) break;
    }
  }

  private classifyPruneRow(
    row: any,
    ctx: PruneContext,
  ):
    | { kind: 'skip' }
    | { kind: 'missing-checkpoint' }
    | { kind: 'divergent' }
    | {
        kind: 'candidate';
        candidate: { id: string; historyId: string | null; type: string; updatedAt: Date | null };
      } {
    const meta = metadataOf(row.metadata);
    const seq = meta.seq;
    if (typeof seq !== 'number' || !Number.isSafeInteger(seq)) return { kind: 'skip' };
    if (seq > ctx.committedCoveredSeq) return { kind: 'skip' };

    if (row.historyId === null) {
      if (
        row.type === 'utility_compressor' ||
        ctx.pruneActiveBeforeCheckpoint === null ||
        seq >= ctx.pruneActiveBeforeCheckpoint.seq
      ) {
        return { kind: 'skip' };
      }
      if (!ctx.hasVerifiedCheckpoint) {
        return { kind: 'missing-checkpoint' };
      }
    }

    const logicalId = this.records.decodeLogicalId(storedLogicalIdOf(meta), row.id);
    if (row.type === 'utility_compressor') {
      if (ctx.verifiedCheckpoints.get(logicalId) !== seq) {
        return { kind: 'divergent' };
      }
    } else {
      if (ctx.verifiedById.get(logicalId) !== seq) {
        return { kind: 'divergent' };
      }
      if (row.type === 'model') {
        const parsedCalls = parseToolCalls(row.toolCalls);
        if (!parsedCalls) return { kind: 'divergent' };
        for (const call of parsedCalls) {
          if (
            call &&
            typeof call === 'object' &&
            (call.result !== undefined || call.error !== undefined)
          ) {
            if (typeof call.id !== 'string') {
              return { kind: 'divergent' };
            }
            const expectedDigest = ctx.verifiedToolResults.get(call.id);
            if (
              expectedDigest === undefined ||
              toolResultDigest(call.result, call.error) !== expectedDigest
            ) {
              return { kind: 'divergent' };
            }
          }
        }
      }
    }

    return {
      kind: 'candidate',
      candidate: {
        id: row.id as string,
        historyId: (row.historyId as string | null) ?? null,
        type: String(row.type ?? ''),
        updatedAt: toDate(row.updatedAt),
      },
    };
  }

  // With foundRows=false, an UPDATE used only for locking or a watermark
  // replay can match a row without changing any stored value.
  private async updateManifest(
    client: any,
    where: Record<string, unknown>,
    data: Record<string, unknown>,
  ) {
    const { count } = await client.dshSessionArchive.updateMany({ where, data });
    return (
      count === 1 ||
      (count === 0 &&
        this.config.provider === 'mysql' &&
        (await client.dshSessionArchive.count({ where: { ...where, ...data } })) === 1)
    );
  }

  private async executePruneBatch(
    client: any,
    ctx: PruneContext,
    toDelete: ReadonlyArray<{
      id: string;
      historyId: string | null;
      type: string;
      updatedAt: Date | null;
    }>,
    markedHistories: Set<string>,
    inProgressHistories: Set<string>,
  ): Promise<
    | { aborted: true; watermark: number | null }
    | { aborted: false; count: number; skippedInProgress: boolean; concurrentMutation: boolean }
  > {
    const rowPredicate = (
      rows: ReadonlyArray<{ id: string; historyId?: string | null; updatedAt: Date | null }>,
      fixedHistoryId?: string | null,
    ) => {
      const hasUpdatedAt = rows.some((r) => r.updatedAt !== null);
      if (fixedHistoryId !== undefined && !hasUpdatedAt) {
        return { id: { in: rows.map((r) => r.id) }, historyId: fixedHistoryId, deletedAt: null };
      }
      return {
        ...(fixedHistoryId !== undefined ? { historyId: fixedHistoryId } : {}),
        deletedAt: null,
        OR: rows.map((r) => ({
          id: r.id,
          ...(fixedHistoryId === undefined ? { historyId: r.historyId } : {}),
          ...(r.updatedAt ? { updatedAt: r.updatedAt } : {}),
        })),
      };
    };

    try {
      return await client.$transaction(async (tx: any) => {
        // Acquire an exclusive row-level write lock on the committed archive manifest so a
        // concurrent revision commit cannot interleave with this deletion batch under READ COMMITTED.
        const locked = await this.updateManifest(
          tx,
          {
            scope: ctx.scope,
            sessionId: ctx.sessionId,
            revision: ctx.expectedRevision,
            status: 'committed',
            objectKey: ctx.archiveRow.objectKey,
            coveredSeq: ctx.committedCoveredSeq,
          },
          { updatedAt: new Date() },
        );
        if (!locked) {
          const currentArchive = await tx.dshSessionArchive.findUnique({
            where: { scope_sessionId: { scope: ctx.scope, sessionId: ctx.sessionId } },
            select: { cleanupWatermark: true },
          });
          return {
            aborted: true as const,
            watermark: (currentArchive?.cleanupWatermark as number | null) ?? null,
          };
        }

        // Exclusively lock candidate model rows BEFORE re-reading them so a concurrent tool/result
        // writeback cannot commit between revalidation and deletion even within the same Timestamp(0) second.
        const modelRows = toDelete.filter((r) => r.type === 'model');
        const lockedModelUpdatedAt = new Map<string, Date>();
        if (modelRows.length > 0) {
          const modelIds = modelRows.map((r) => r.id);
          const mysql = this.config.provider === 'mysql';
          const where = rowPredicate(modelRows);
          if (mysql) {
            // TIMESTAMP(0) can stay unchanged. Lock by PK, then recheck
            // every original guard when reading the locked payload.
            await tx.$queryRawUnsafe(
              `SELECT id FROM ai_messages WHERE id IN (${modelIds.map(() => '?').join(',')}) FOR UPDATE`,
              ...modelIds,
            );
          } else {
            const lockedModels = await tx.aiMessage.updateMany({
              where,
              data: { updatedAt: new Date() },
            });
            if (lockedModels?.count !== undefined && lockedModels.count !== modelRows.length)
              throw new PruneRollbackError();
          }
          const freshModels =
            (await tx.aiMessage.findMany({
              where: mysql ? where : { id: { in: modelIds }, deletedAt: null },
              select: {
                id: true,
                historyId: true,
                type: true,
                metadata: true,
                toolCalls: true,
                updatedAt: true,
              },
            })) ?? [];
          const freshById = new Map(freshModels.map((r: any) => [r.id as string, r]));
          for (const candidate of modelRows) {
            const fresh = freshById.get(candidate.id) as any;
            if (
              !fresh ||
              fresh.historyId !== candidate.historyId ||
              this.classifyPruneRow(fresh, ctx).kind !== 'candidate'
            ) {
              throw new PruneRollbackError();
            }
            if (fresh.updatedAt instanceof Date) {
              lockedModelUpdatedAt.set(candidate.id, fresh.updatedAt);
            }
          }
        }

        // Group candidates by historyId (null = active segment) and guard against ARCHIVE_IN_PROGRESS.
        const byHistory = new Map<string | null, Array<{ id: string; updatedAt: Date | null }>>();
        for (const r of toDelete) {
          const list = byHistory.get(r.historyId) ?? [];
          list.push({ id: r.id, updatedAt: lockedModelUpdatedAt.get(r.id) ?? r.updatedAt });
          byHistory.set(r.historyId, list);
        }

        let skippedInProgress = false;
        let deletedTotal = 0;
        let expectedTotal = 0;

        for (const [hid, rows] of byHistory) {
          if (hid === null) {
            const [activeRollup] = await this.findActiveRollups(tx, ctx.sessionId, {
              onlyFirst: true,
            });
            const activeInProgress =
              (activeRollup && metadataOf(activeRollup.metadata)[ARCHIVE_IN_PROGRESS] === true) ||
              Boolean(await this.findInProgressHistoryId(tx, ctx.sessionId));
            if (activeInProgress) {
              skippedInProgress = true;
              continue;
            }
          } else {
            if (!markedHistories.has(hid) && !inProgressHistories.has(hid)) {
              const hist = await tx.aiChatHistory.findFirst({
                where: { id: hid },
                select: { id: true, sessionId: true, metadata: true },
              });
              if (!hist || hist.sessionId !== ctx.sessionId) throw new PruneRollbackError();
              if (metadataOf(hist.metadata)[ARCHIVE_IN_PROGRESS] === true) {
                inProgressHistories.add(hid);
              } else {
                if (!isArchivedHistory(hist.metadata)) {
                  await tx.aiChatHistory.update({
                    where: { id: hist.id },
                    data: {
                      metadata: this.records.jsonField({
                        ...metadataOf(hist.metadata),
                        [ARCHIVED_HISTORY_KEY]: true,
                      }),
                    },
                  });
                }
                markedHistories.add(hid);
              }
            }
            if (inProgressHistories.has(hid)) {
              skippedInProgress = true;
              continue;
            }
          }
          const res = await tx.aiMessage.deleteMany({ where: rowPredicate(rows, hid) });
          deletedTotal += (res?.count as number) ?? rows.length;
          expectedTotal += rows.length;
        }

        return {
          aborted: false as const,
          count: deletedTotal,
          skippedInProgress,
          concurrentMutation: deletedTotal < expectedTotal,
        };
      });
    } catch (error) {
      if (error instanceof PruneRollbackError) {
        return {
          aborted: false as const,
          count: 0,
          skippedInProgress: false,
          concurrentMutation: true,
        };
      }
      throw error;
    }
  }

  async pruneArchivedMessages(
    input: PruneArchivedMessagesInput,
  ): Promise<PruneArchivedMessagesResult> {
    const client = this.client();
    const check = await this.verifyPrunePreconditions(client, input);
    if (!check.ok) return check.result;

    // Pass 1 (O(1) memory): verify zero divergence across all prunable candidates BEFORE deleting.
    let divergent = false;
    let hasCandidates = false;
    let skippedActiveForMissingCheckpoint = false;
    await this.forEachMessagePage(client, check.sessionId, check.batchSize, (page) => {
      for (const row of page) {
        const verdict = this.classifyPruneRow(row, check);
        if (verdict.kind === 'divergent') {
          divergent = true;
          return false;
        }
        if (verdict.kind === 'missing-checkpoint') skippedActiveForMissingCheckpoint = true;
        if (verdict.kind === 'candidate') hasCandidates = true;
      }
      return true;
    });
    if (divergent) {
      return {
        prunedCount: 0,
        cleanupWatermark: check.archiveRow.cleanupWatermark,
        skippedReason: 'divergent-rows',
      };
    }

    // Pass 2 (bounded memory): stream candidates page-by-page and delete in locked batches.
    let prunedCount = 0;
    const markedHistories = new Set<string>();
    const inProgressHistories = new Set<string>();
    let skippedInProgress = false;
    let concurrentMutation = false;
    let earlyReturn: PruneArchivedMessagesResult | null = null;

    if (hasCandidates) {
      await this.forEachMessagePage(client, check.sessionId, check.batchSize, async (page) => {
        const batch: Array<{
          id: string;
          historyId: string | null;
          type: string;
          updatedAt: Date | null;
        }> = [];
        for (const row of page) {
          const verdict = this.classifyPruneRow(row, check);
          if (verdict.kind === 'divergent') {
            earlyReturn = {
              prunedCount,
              cleanupWatermark: check.archiveRow.cleanupWatermark,
              skippedReason: 'divergent-rows',
            };
            return false;
          }
          if (verdict.kind === 'missing-checkpoint') skippedActiveForMissingCheckpoint = true;
          if (verdict.kind === 'candidate') batch.push(verdict.candidate);
        }

        if (batch.length > 0) {
          const batchResult = await this.executePruneBatch(
            client,
            check,
            batch,
            markedHistories,
            inProgressHistories,
          );
          if (batchResult.aborted) {
            earlyReturn = {
              prunedCount,
              cleanupWatermark: batchResult.watermark,
              skippedReason: 'revision-mismatch',
            };
            return false;
          }
          prunedCount += batchResult.count;
          if (batchResult.skippedInProgress) skippedInProgress = true;
          if (batchResult.concurrentMutation) {
            concurrentMutation = true;
            return false;
          }
        }
        return true;
      });
    }
    if (earlyReturn) return earlyReturn;

    if (skippedActiveForMissingCheckpoint || skippedInProgress || concurrentMutation) {
      return {
        prunedCount,
        cleanupWatermark: check.archiveRow.cleanupWatermark,
        skippedReason: skippedInProgress
          ? 'archive-in-progress'
          : concurrentMutation
            ? 'divergent-rows'
            : 'checkpoint-missing',
      };
    }

    const updated = await this.updateManifest(
      client,
      {
        scope: check.scope,
        sessionId: check.sessionId,
        revision: check.expectedRevision,
        status: 'committed',
        objectKey: check.archiveRow.objectKey,
        coveredSeq: check.committedCoveredSeq,
      },
      { cleanupWatermark: check.committedCoveredSeq },
    );
    if (!updated) {
      const latest = await client.dshSessionArchive.findUnique({
        where: { scope_sessionId: { scope: check.scope, sessionId: check.sessionId } },
        select: { cleanupWatermark: true },
      });
      return {
        prunedCount,
        cleanupWatermark: (latest?.cleanupWatermark as number | null) ?? null,
        skippedReason: 'revision-mismatch',
      };
    }

    return { prunedCount, cleanupWatermark: check.committedCoveredSeq };
  }

  async close(): Promise<void> {
    this.closeToken++;
    this.activeRollupIds.clear();
    const inFlight = this.initPromise;
    this.initPromise = null;
    const prisma = this.prisma;
    this.prisma = null;
    if (inFlight) {
      await inFlight.catch(() => {});
    }
    await prisma?.$disconnect?.();
  }
}
