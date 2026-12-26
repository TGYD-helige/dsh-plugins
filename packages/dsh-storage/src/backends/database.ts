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

import { createHash } from 'node:crypto';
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
  adapter: object;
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

/**
 * Deterministic primary key for a row: one logical id maps to one row, so
 * redelivery (plugin reload, resume edge cases) updates in place instead of
 * duplicating. A PK upsert works on every Prisma connector — the source
 * project's `metadata.id` JSON-path lookup does not (advanced JSON filtering
 * is PostgreSQL/MySQL only). `metadata.id` is still written for
 * source-compatible read paths.
 */
function pk(value: string): string {
  return createHash('sha256').update(value).digest('hex').slice(0, 36);
}

const ARCHIVE_IN_PROGRESS = 'dsh-storage:archive-in-progress';
const TOKEN_BASELINE_KEY = 'dsh-storage:token-baseline';
const MESSAGE_COUNT_BASELINE_KEY = 'dsh-storage:message-count-baseline';
const ARCHIVED_HISTORY_KEY = 'dsh-storage:archived-history';

function metadataOf(value: unknown): Record<string, unknown> {
  const parsed = typeof value === 'string' ? JSON.parse(value) : value;
  return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
    ? (parsed as Record<string, unknown>)
    : {};
}

function isArchivedHistory(metadata: unknown): boolean {
  return metadataOf(metadata)[ARCHIVED_HISTORY_KEY] === true;
}

function parseToolCalls(value: unknown): { ok: true; calls: any[] } | { ok: false } {
  if (value == null) return { ok: true, calls: [] };
  try {
    const parsed = typeof value === 'string' ? JSON.parse(value) : value;
    return Array.isArray(parsed) ? { ok: true, calls: parsed } : { ok: false };
  } catch {
    return { ok: false };
  }
}

function matchesSessionId(rowSessionId: unknown, expected: string): boolean {
  return rowSessionId === undefined || rowSessionId === expected;
}

function storedLogicalIdOf(metadata: unknown): string | undefined {
  const id = metadataOf(metadata).id;
  return typeof id === 'string' && id.length > 0 ? id : undefined;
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
function mssqlConfig(url: string): Record<string, unknown> {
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

export function createDatabaseBackend(options: DatabaseBackendOptions): StorageBackend {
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
    if (options.adapter === null || typeof options.adapter !== 'object') {
      throw new Error('dsh-storage: database adapter must be a non-null object');
    }
  } else if (typeof options.url !== 'string' || options.url.trim().length === 0) {
    throw new Error('dsh-storage: database url must be a non-empty string when adapter is omitted');
  }
  return new DatabaseBackend(options);
}

export class DatabaseBackend implements StorageBackend {
  private static readonly MAX_ACTIVE_ROLLUP_CACHE = 1024;
  readonly name = 'database';
  private prisma: any = null;
  private initPromise: Promise<void> | null = null;
  private closeToken = 0;
  /** Bounded LRU cache (`sessionId -> ai_chat_histories.id`) to keep event writes O(1). */
  private readonly activeRollupIds = new Map<string, string>();

  constructor(private config: DatabaseBackendOptions) {}

  private get caseInsensitiveSessionCollation(): boolean {
    return this.config.provider === 'mysql' || this.config.provider === 'sqlserver';
  }

  private get fixedCharPk(): boolean {
    return this.config.provider === 'postgresql' || this.config.provider === 'sqlserver';
  }

  private canMatchLegacyId(messageId: string): boolean {
    return (
      Boolean(this.config.legacyMessageIds) &&
      (this.config.provider === 'sqlite' || messageId.length <= 36)
    );
  }

  private matchesPhysicalId(storedId: unknown, expectedId: string): boolean {
    if (typeof storedId !== 'string') return false;
    if (storedId === expectedId) return true;
    return this.fixedCharPk && expectedId.length < 36 && storedId === expectedId.padEnd(36);
  }

  private matchesLogicalId(storedLogicalId: string | null | undefined, logicalId: string): boolean {
    return !storedLogicalId || this.matchesPhysicalId(storedLogicalId, logicalId);
  }

  private matchesLogicalIdentity(metadata: unknown, logicalId: string): boolean {
    return this.matchesLogicalId(storedLogicalIdOf(metadata), logicalId);
  }

  /**
   * Read only ownership scalars (`id`, `session_id`, `deleted_at`, and scalar `metadata.id`)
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
    }>
  > {
    const provider = this.config.provider;
    const metaIdExpr =
      provider === 'postgresql'
        ? "CASE WHEN jsonb_typeof(metadata::jsonb->'id') = 'string' THEN metadata->>'id' ELSE NULL END"
        : provider === 'mysql'
          ? "CASE WHEN JSON_TYPE(JSON_EXTRACT(metadata, '$.id')) = 'STRING' THEN JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.id')) ELSE NULL END"
          : provider === 'sqlserver'
            ? "CASE WHEN ISJSON(metadata) = 1 THEN JSON_VALUE(metadata, '$.id') ELSE NULL END"
            : "CASE WHEN json_valid(metadata) AND json_type(metadata, '$.id') = 'text' THEN json_extract(metadata, '$.id') ELSE NULL END";
    const placeholders = ids
      .map((_, i) =>
        provider === 'postgresql' ? `$${i + 1}` : provider === 'sqlserver' ? `@P${i + 1}` : '?',
      )
      .join(', ');
    const sql = `SELECT id, session_id, deleted_at, ${metaIdExpr} AS meta_id FROM ai_messages WHERE id IN (${placeholders})`;
    const rows = (await client.$queryRawUnsafe(sql, ...ids)) ?? [];
    return rows.map((row: any) => ({
      id: row.id as string,
      sessionId: row.session_id as string,
      deletedAt: toDate(row.deleted_at),
      metaId: typeof row.meta_id === 'string' && row.meta_id.length > 0 ? row.meta_id : null,
    }));
  }

  private decodeLogicalId(metadata: unknown, physicalId: string): string {
    const stored = storedLogicalIdOf(metadata);
    if (stored !== undefined) return stored;
    return this.fixedCharPk ? physicalId.trimEnd() : physicalId;
  }

  private async updateOwnedMessage(
    client: any,
    physicalId: string,
    sessionId: string,
    data: Record<string, unknown>,
    options?: { activeOnly?: boolean },
  ): Promise<void> {
    const res = await client.aiMessage.updateMany({
      where: {
        id: physicalId,
        sessionId,
        ...(options?.activeOnly ? { deletedAt: null } : {}),
      },
      data,
    });
    if (res?.count !== 1) {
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
      const prisma = new PrismaClient({ adapter });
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

  /** JSON column value, text-serialized on SQL Server (no Prisma Json type). */
  private jsonField(value: unknown): unknown {
    return value == null
      ? undefined
      : this.config.provider === 'sqlserver'
        ? JSON.stringify(value)
        : value;
  }

  private toDbData(row: MessageRow): Record<string, unknown> {
    // SQL Server has no Prisma Json type: its variant uses text columns, so
    // JSON fields are serialized on write (derived from the provider — the
    // only valid combination, not a user knob).
    const { id: _ignored, ...restMetadata } = row.metadata ?? {};
    return {
      type: row.type,
      content: row.content,
      thoughts: this.jsonField(row.thoughts),
      model: row.model ?? undefined,
      tokens: this.jsonField(row.tokens),
      toolCalls: this.jsonField(row.toolCalls),
      agentId: row.agentId ?? undefined,
      metadata: this.jsonField({ id: row.id, ...restMetadata }),
      createdAt: row.createdAt,
    };
  }

  private async writeMessage(client: any, row: MessageRow, inTransaction = false): Promise<void> {
    // NUL-separated: a space-joined pair would be ambiguous ('a b','c' ≡ 'a','b c').
    const hashedId = pk(`message ${row.sessionId}\0${row.id}`);
    const data = this.toDbData(row);
    if (this.config.legacyMessageIds) {
      const checkLegacy = this.canMatchLegacyId(row.id) && row.id !== hashedId;
      const lookupIds = checkLegacy ? [hashedId, row.id] : [hashedId];
      const existing = await this.readMessageOwnership(client, lookupIds);
      const hashedCandidate = existing.find((candidate) =>
        this.matchesPhysicalId(candidate.id, hashedId),
      );
      if (hashedCandidate && hashedCandidate.sessionId !== row.sessionId) {
        throw new Error('dsh-storage: message primary key is owned by a different session');
      }
      if (hashedCandidate && !this.matchesLogicalId(hashedCandidate.metaId, row.id)) {
        throw new Error('dsh-storage: message primary key belongs to a different logical message');
      }
      if (hashedCandidate && hashedCandidate.deletedAt == null) {
        await this.updateOwnedMessage(client, hashedCandidate.id, row.sessionId, data);
        return;
      }
      if (checkLegacy) {
        const legacy = existing.find(
          (candidate) =>
            this.matchesPhysicalId(candidate.id, row.id) &&
            candidate.sessionId === row.sessionId &&
            candidate.deletedAt == null &&
            this.matchesLogicalId(candidate.metaId, row.id),
        );
        if (legacy) {
          await this.updateOwnedMessage(client, legacy.id, row.sessionId, data, {
            activeOnly: true,
          });
          return;
        }
      }
      if (hashedCandidate) {
        await this.updateOwnedMessage(client, hashedCandidate.id, row.sessionId, data);
        return;
      }
      // On PostgreSQL inside an interactive transaction, a failed INSERT aborts the
      // transaction (25P02) unless guarded by a SAVEPOINT before retrying on P2002.
      const useSavepoint =
        this.config.provider === 'postgresql' &&
        inTransaction &&
        typeof client.$executeRawUnsafe === 'function';
      if (useSavepoint) {
        await client.$executeRawUnsafe('SAVEPOINT dsh_msg_create');
      }
      try {
        await client.aiMessage.create({
          data: { id: hashedId, sessionId: row.sessionId, historyId: row.historyId, ...data },
        });
        if (useSavepoint) {
          await client.$executeRawUnsafe('RELEASE SAVEPOINT dsh_msg_create');
        }
        return;
      } catch (error: any) {
        if (useSavepoint) {
          await client.$executeRawUnsafe('ROLLBACK TO SAVEPOINT dsh_msg_create').catch(() => {});
        }
        if (error?.code !== 'P2002') throw error;
        const concurrent = await this.readMessageOwnership(client, [hashedId]);
        const owner = concurrent.find((candidate) =>
          this.matchesPhysicalId(candidate.id, hashedId),
        );
        if (!owner || owner.sessionId !== row.sessionId) {
          throw new Error('dsh-storage: message primary key is owned by a different session');
        }
        if (!this.matchesLogicalId(owner.metaId, row.id)) {
          throw new Error(
            'dsh-storage: message primary key belongs to a different logical message',
          );
        }
        await this.updateOwnedMessage(client, owner.id, row.sessionId, data);
        return;
      }
    }
    await client.aiMessage.upsert({
      where: { id: hashedId },
      create: { id: hashedId, sessionId: row.sessionId, historyId: row.historyId, ...data },
      update: data,
    });
  }

  async upsertMessage(row: MessageRow): Promise<void> {
    await this.writeMessage(this.client(), row);
  }

  async readMessages(sessionId: string, messageId: string): Promise<MessageRow[]> {
    const hashedId = pk(`message ${sessionId}\0${messageId}`);
    if (this.config.legacyMessageIds) {
      const checkLegacy = this.canMatchLegacyId(messageId) && messageId !== hashedId;
      return this.readRows(
        {
          sessionId,
          deletedAt: null,
          id: checkLegacy ? { in: [hashedId, messageId] } : hashedId,
        },
        {
          exactSessionId: sessionId,
          hashedId,
          expectedLogicalId: messageId,
          includeLegacyId: checkLegacy,
          take: checkLegacy ? 2 : 1,
        },
      );
    }
    return this.readRows(
      {
        sessionId,
        deletedAt: null,
        id: hashedId,
      },
      { exactSessionId: sessionId },
    );
  }

  async readToolCallMessages(sessionId: string, callId: string): Promise<MessageRow[]> {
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
    for (;;) {
      const params: Array<string | Date | null> =
        provider === 'mysql' || provider === 'sqlite' ? [sessionId, sessionId] : [sessionId];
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
      let sql = `SELECT ${sqlserver ? 'TOP 100 ' : ''}id, ${sqlserver ? 'session_id, ' : ''}tool_calls, ${sortTime} AS sort_time
        FROM ai_messages WHERE session_id = ?
        ${provider === 'sqlite' ? 'AND session_id COLLATE BINARY = ?' : ''}
        ${provider === 'mysql' ? 'AND BINARY session_id = BINARY ?' : ''}
        AND deleted_at IS NULL AND history_id IS NULL AND type = 'model' AND tool_calls IS NOT NULL
        ${before} ORDER BY ${orderBy} ${sqlserver ? '' : 'LIMIT 100'}`;
      if (sqlserver || provider === 'postgresql') {
        let index = 0;
        sql = sql.replaceAll('?', () => `${sqlserver ? '@P' : '$'}${++index}`);
      }
      const page = await prisma.$queryRawUnsafe(sql, ...params);
      for (const row of page) {
        // The SQL Server index can seek on session_id without a collation
        // expression; verify exact identity here instead of losing index use.
        if (sqlserver && row.session_id !== undefined && row.session_id !== sessionId) continue;
        let calls = row.tool_calls;
        if (typeof calls === 'string') {
          try {
            calls = JSON.parse(calls);
          } catch {
            continue;
          }
        }
        if (Array.isArray(calls) && calls.some((call: any) => call?.id === callId)) {
          return this.readRows(
            {
              sessionId,
              deletedAt: null,
              historyId: null,
              type: 'model',
              id: row.id,
            },
            { exactSessionId: sessionId },
          );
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

  private async readRows(
    where: Record<string, unknown>,
    options?: {
      exactSessionId?: string;
      hashedId?: string;
      expectedLogicalId?: string;
      includeLegacyId?: boolean;
      take?: number;
    },
  ): Promise<MessageRow[]> {
    const rows =
      (await this.client().aiMessage.findMany({
        where,
        orderBy: { createdAt: 'asc' },
        take: options?.take ?? 1,
      })) ?? [];
    const exactSessionId = options?.exactSessionId;
    const hashedId = options?.hashedId;
    const expectedLogicalId = options?.expectedLogicalId;
    const includeLegacyId = Boolean(options?.includeLegacyId);
    let matched = rows.filter((row: any) => {
      if (exactSessionId && !matchesSessionId(row.sessionId, exactSessionId)) return false;
      if (hashedId && expectedLogicalId) {
        const physicalMatch =
          this.matchesPhysicalId(row.id, hashedId) ||
          (includeLegacyId && this.matchesPhysicalId(row.id, expectedLogicalId));
        return physicalMatch && this.matchesLogicalIdentity(row.metadata, expectedLogicalId);
      }
      return true;
    });
    if (matched.length > 1) {
      const preferred = hashedId
        ? matched.find((row: any) => this.matchesPhysicalId(row.id, hashedId))
        : undefined;
      matched = [preferred ?? matched[0]];
    }
    const json = (value: unknown) => (typeof value === 'string' ? JSON.parse(value) : value);
    return matched.map((row: any) => {
      const metadata = json(row.metadata) ?? {};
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
      return {
        id: this.decodeLogicalId(metadata, row.id),
        sessionId: row.sessionId,
        historyId: row.historyId,
        type: row.type,
        content: row.content,
        thoughts,
        model: row.model,
        tokens: json(row.tokens),
        toolCalls: json(row.toolCalls),
        agentId: row.agentId,
        metadata,
        createdAt: row.createdAt,
      };
    });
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

  private async writeSession(client: any, row: SessionRow): Promise<void> {
    // Find-then-write is race-free because the plugin serializes event
    // processing per session (see the per-session chain in index.ts). The
    // cuid primary key matches the source project and early-scaffold rows,
    // so existing data is continued, never duplicated.
    const [existing] = await this.findActiveRollups(client, row.sessionId, { onlyFirst: true });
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
      metadata: this.jsonField(cleanMetadata),
    };
    if (existing) {
      await client.aiChatHistory.update({ where: { id: existing.id }, data });
      if (typeof existing.id === 'string') {
        this.cacheActiveRollupId(row.sessionId, existing.id);
      }
    } else {
      const created = await client.aiChatHistory.create({ data });
      if (typeof created?.id === 'string') {
        this.cacheActiveRollupId(row.sessionId, created.id);
      }
    }
  }

  async upsertSession(row: SessionRow): Promise<void> {
    await this.writeSession(this.client(), row);
  }

  async upsertEvent(message: MessageRow | null, session: SessionRow): Promise<void> {
    await this.client().$transaction(async (tx: any) => {
      if (message) await this.writeMessage(tx, message, true);
      await this.writeSession(tx, session);
    });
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
      FROM ai_messages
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
            metadata: this.jsonField({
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

      const history = await tx.aiChatHistory.create({
        data: {
          sessionId,
          ...rollup,
          totalTokens: 0n,
          metadata: this.jsonField({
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
    let updated = 0;
    if (this.caseInsensitiveSessionCollation) {
      const sqlserver = this.config.provider === 'sqlserver';
      const candidateSql = `SELECT ${sqlserver ? 'TOP 100 ' : ''}id
        FROM ai_messages
        WHERE ${this.exactSessionSqlPredicate()}
          AND history_id IS NULL AND deleted_at IS NULL
        ORDER BY id ASC${sqlserver ? '' : ' LIMIT 100'}`;
      while (updated < expected) {
        const candidates = (await client.$queryRawUnsafe(candidateSql, sessionId, sessionId)) ?? [];
        if (candidates.length === 0) break;
        const batch = await client.aiMessage.updateMany({
          where: {
            id: { in: candidates.map((row: any) => row.id) },
            historyId: null,
            deletedAt: null,
          },
          data: { historyId },
        });
        if (batch.count === 0) break;
        updated += batch.count;
      }
    } else {
      while (updated < expected) {
        const candidates = await client.aiMessage.findMany({
          where: { sessionId, historyId: null, deletedAt: null },
          select: { id: true },
          take: 100,
        });
        if (candidates.length === 0) break;
        const batch = await client.aiMessage.updateMany({
          where: { id: { in: candidates.map((row: any) => row.id) } },
          data: { historyId },
        });
        if (batch.count === 0) break;
        updated += batch.count;
      }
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
          metadata: this.jsonField(metadata),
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
            metadata: this.jsonField(activeMetadata),
          },
        });
      }
      this.activeRollupIds.delete(sessionId);
    });
    return historyId;
  }

  async readArchive(scope: string, sessionId: string): Promise<SessionArchiveRecord | null> {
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
      attachments: this.jsonField(input.attachments),
      provenance: input.provenance,
      status: 'committed',
      blockedReason: null,
    };

    if (this.caseInsensitiveSessionCollation) {
      const existing = await client.dshSessionArchive.findUnique({
        where: { scope_sessionId: { scope: input.scope, sessionId: input.sessionId } },
        select: { id: true, scope: true, sessionId: true },
      });
      if (existing) {
        if (existing.scope !== input.scope || existing.sessionId !== input.sessionId) {
          return { committed: false, reason: 'conflict' };
        }
        const updated = await client.dshSessionArchive.updateMany({
          where: { id: existing.id, revision: input.expectedRevision },
          data,
        });
        return updated.count === 1
          ? { committed: true, revision: nextRevision }
          : { committed: false, reason: 'conflict' };
      }
      if (input.expectedRevision !== 0) {
        return { committed: false, reason: 'conflict' };
      }
      try {
        await client.dshSessionArchive.create({
          data: { scope: input.scope, sessionId: input.sessionId, ...data },
        });
        return { committed: true, revision: nextRevision };
      } catch (error: any) {
        if (error?.code === 'P2002') {
          return { committed: false, reason: 'conflict' };
        }
        throw error;
      }
    }

    if (input.expectedRevision === 0) {
      // Promote an existing revision=0 blocked placeholder row if one was recorded earlier.
      const promoted = await client.dshSessionArchive.updateMany({
        where: { scope: input.scope, sessionId: input.sessionId, revision: 0 },
        data,
      });
      if (promoted.count === 1) {
        return { committed: true, revision: nextRevision };
      }
      try {
        await client.dshSessionArchive.create({
          data: {
            scope: input.scope,
            sessionId: input.sessionId,
            ...data,
          },
        });
        return { committed: true, revision: nextRevision };
      } catch (error: any) {
        if (error?.code === 'P2002') {
          return { committed: false, reason: 'conflict' };
        }
        throw error;
      }
    }

    const updated = await client.dshSessionArchive.updateMany({
      where: {
        scope: input.scope,
        sessionId: input.sessionId,
        revision: input.expectedRevision,
      },
      data,
    });
    return updated.count === 1
      ? { committed: true, revision: nextRevision }
      : { committed: false, reason: 'conflict' };
  }

  private async updateArchiveBlockedIfOwned(
    client: any,
    scope: string,
    sessionId: string,
    reason: string,
  ): Promise<'updated' | 'foreign-owner' | 'missing'> {
    if (!this.caseInsensitiveSessionCollation) {
      // Preserve any existing committed status & object pointers; only record the blocked reason.
      const updated = await client.dshSessionArchive.updateMany({
        where: { scope, sessionId },
        data: { blockedReason: reason },
      });
      return updated.count > 0 ? 'updated' : 'missing';
    }
    const existing = await client.dshSessionArchive.findUnique({
      where: { scope_sessionId: { scope, sessionId } },
      select: { id: true, scope: true, sessionId: true },
    });
    if (!existing) return 'missing';
    if (existing.scope !== scope || existing.sessionId !== sessionId) return 'foreign-owner';
    await client.dshSessionArchive.updateMany({
      where: { id: existing.id },
      data: { blockedReason: reason },
    });
    return 'updated';
  }

  async recordArchiveBlocked(scope: string, sessionId: string, reason: string): Promise<void> {
    const client = this.client();
    if ((await this.updateArchiveBlockedIfOwned(client, scope, sessionId, reason)) !== 'missing') {
      return;
    }

    // First-sync block before any committed revision exists: persist a revision=0 blocked record.
    try {
      await client.dshSessionArchive.create({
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
        await this.updateArchiveBlockedIfOwned(client, scope, sessionId, reason);
        return;
      }
      throw error;
    }
  }

  private async verifyPrunePreconditions(
    client: any,
    input: PruneArchivedMessagesInput,
  ): Promise<{ ok: false; result: PruneArchivedMessagesResult } | ({ ok: true } & PruneContext)> {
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
      const checkpoints =
        (await client.aiMessage.findMany({
          where: {
            sessionId: input.sessionId,
            historyId: null,
            deletedAt: null,
            type: 'utility_compressor',
          },
          select: { id: true, sessionId: true, metadata: true },
        })) ?? [];
      hasVerifiedCheckpoint = checkpoints.some((row: any) => {
        if (!matchesSessionId(row.sessionId, input.sessionId)) return false;
        const meta = metadataOf(row.metadata);
        const cpId = typeof meta.id === 'string' && meta.id ? meta.id : row.id;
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
    let historyId: string | null = null;
    if (this.caseInsensitiveSessionCollation) {
      const sqlserver = this.config.provider === 'sqlserver';
      const sql = `SELECT ${sqlserver ? 'TOP 1 ' : ''}history_id
        FROM ai_messages
        WHERE ${this.exactSessionSqlPredicate()}
          AND history_id IS NOT NULL AND deleted_at IS NULL
        ORDER BY updated_at DESC, id DESC${sqlserver ? '' : ' LIMIT 1'}`;
      const rows = (await tx.$queryRawUnsafe(sql, sessionId, sessionId)) ?? [];
      historyId = (rows[0]?.history_id as string | undefined) ?? null;
    } else {
      const latestLinked = await tx.aiMessage.findFirst({
        where: { sessionId, historyId: { not: null }, deletedAt: null },
        orderBy: [{ updatedAt: 'desc' }, { id: 'desc' }],
        select: { historyId: true },
      });
      historyId = (latestLinked?.historyId as string | undefined) ?? null;
    }
    if (!historyId) return null;
    const candidate = await tx.aiChatHistory.findFirst({
      where: { id: historyId },
      select: { sessionId: true, metadata: true },
    });
    if (metadataOf(candidate?.metadata)[ARCHIVE_IN_PROGRESS] !== true) return null;
    if (candidate?.sessionId !== undefined && candidate.sessionId !== sessionId) {
      throw new Error('dsh-storage: in-progress archive history is owned by a different session');
    }
    return historyId;
  }

  private async forEachMessagePage(
    client: any,
    sessionId: string,
    batchSize: number,
    onPage: (page: any[]) => Promise<boolean> | boolean,
  ): Promise<void> {
    let cursorId: string | undefined;
    while (true) {
      const page =
        (await client.aiMessage.findMany({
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
        })) ?? [];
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

    if (row.type === 'utility_compressor') {
      const cpId = typeof meta.id === 'string' && meta.id ? meta.id : row.id;
      if (ctx.verifiedCheckpoints.get(cpId) !== seq) {
        return { kind: 'divergent' };
      }
    } else {
      const logicalId = typeof meta.id === 'string' && meta.id ? meta.id : row.id;
      if (ctx.verifiedById.get(logicalId) !== seq) {
        return { kind: 'divergent' };
      }
      if (row.type === 'model') {
        const parsedCalls = parseToolCalls(row.toolCalls);
        if (!parsedCalls.ok) return { kind: 'divergent' };
        for (const call of parsedCalls.calls) {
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
        updatedAt: row.updatedAt instanceof Date ? row.updatedAt : null,
      },
    };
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
        const locked = await tx.dshSessionArchive.updateMany({
          where: {
            scope: ctx.scope,
            sessionId: ctx.sessionId,
            revision: ctx.expectedRevision,
            status: 'committed',
            objectKey: ctx.archiveRow.objectKey,
            coveredSeq: ctx.committedCoveredSeq,
          },
          data: { updatedAt: new Date() },
        });
        if (locked.count !== 1) {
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
          const lockedModels = await tx.aiMessage.updateMany({
            where: rowPredicate(modelRows),
            data: { updatedAt: new Date() },
          });
          if (lockedModels?.count !== undefined && lockedModels.count !== modelRows.length) {
            throw new PruneRollbackError();
          }
          const freshModels =
            (await tx.aiMessage.findMany({
              where: { id: { in: modelIds }, deletedAt: null },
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
                select: { id: true, metadata: true },
              });
              if (hist && metadataOf(hist.metadata)[ARCHIVE_IN_PROGRESS] === true) {
                inProgressHistories.add(hid);
              } else {
                if (hist && !isArchivedHistory(hist.metadata)) {
                  await tx.aiChatHistory.update({
                    where: { id: hist.id },
                    data: {
                      metadata: this.jsonField({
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
          if (batchResult.concurrentMutation) concurrentMutation = true;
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

    const updated = await client.dshSessionArchive.updateMany({
      where: {
        scope: check.scope,
        sessionId: check.sessionId,
        revision: check.expectedRevision,
        status: 'committed',
        objectKey: check.archiveRow.objectKey,
        coveredSeq: check.committedCoveredSeq,
      },
      data: { cleanupWatermark: check.committedCoveredSeq },
    });
    if (updated.count !== 1) {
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
