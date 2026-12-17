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
} from '../types.js';

export type DatabaseProvider = 'mysql' | 'postgresql' | 'sqlite' | 'sqlserver';

export interface DatabaseBackendConfig {
  provider: DatabaseProvider;
  /** Full connection URL, e.g. mysql://user:pass@host:3306/dbname, file:/data/dsh.db */
  url: string;
}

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

export class DatabaseBackend implements StorageBackend {
  readonly name = 'database';
  private prisma: any = null;

  constructor(private config: DatabaseBackendConfig) {}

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
    const [PrismaClient, adapter] = await Promise.all([
      this.loadClient(),
      createAdapter(this.config),
    ]);
    const prisma = new PrismaClient({ adapter });
    try {
      await prisma.$connect();
      this.prisma = prisma;
    } catch (error) {
      await prisma.$disconnect?.().catch(() => {});
      throw error;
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
    return {
      type: row.type,
      content: row.content,
      thoughts: this.jsonField(row.thoughts),
      model: row.model ?? undefined,
      tokens: this.jsonField(row.tokens),
      toolCalls: this.jsonField(row.toolCalls),
      agentId: row.agentId ?? undefined,
      metadata: this.jsonField({ id: row.id, ...(row.metadata ?? {}) }),
      createdAt: row.createdAt,
    };
  }

  private async writeMessage(client: any, row: MessageRow): Promise<void> {
    // NUL-separated: a space-joined pair would be ambiguous ('a b','c' ≡ 'a','b c').
    const id = pk(`message ${row.sessionId}\0${row.id}`);
    const data = this.toDbData(row);
    await client.aiMessage.upsert({
      where: { id },
      create: { id, sessionId: row.sessionId, historyId: row.historyId, ...data },
      update: data,
    });
  }

  async upsertMessage(row: MessageRow): Promise<void> {
    await this.writeMessage(this.client(), row);
  }

  async readMessages(sessionId: string, messageId: string): Promise<MessageRow[]> {
    return this.readRows({
      sessionId,
      deletedAt: null,
      id: pk(`message ${sessionId}\0${messageId}`),
    });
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
          return this.readRows({
            sessionId,
            deletedAt: null,
            historyId: null,
            type: 'model',
            id: row.id,
          });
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

  private async readRows(where: Record<string, unknown>): Promise<MessageRow[]> {
    const rows = await this.client().aiMessage.findMany({
      where,
      orderBy: { createdAt: 'asc' },
      take: 1,
    });
    const json = (value: unknown) => (typeof value === 'string' ? JSON.parse(value) : value);
    return rows.map((row: any) => {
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
        id: typeof metadata.id === 'string' ? metadata.id : row.id,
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
   * Locate active (non-archived) rollup rows for a session. Archived histories carry
   * `ARCHIVED_HISTORY_KEY: true` so deleting their last linked message never turns an
   * archived rollup back into the active one.
   */
  private async findActiveRollups(
    client: any,
    sessionId: string,
    excludeId?: string,
  ): Promise<any[]> {
    const where: Record<string, unknown> = {
      sessionId,
      deletedAt: null,
      messages: { none: {} },
    };
    if (excludeId) where.id = { not: excludeId };
    const rows =
      (await client.aiChatHistory.findMany({
        where,
        orderBy: [{ lastMessageAt: 'desc' }, { id: 'desc' }],
      })) ?? [];
    return rows.filter((row: any) => !isArchivedHistory(row?.metadata));
  }

  async readSession(sessionId: string): Promise<SessionRow | null> {
    const [row] = await this.findActiveRollups(this.client(), sessionId);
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
    const [existing] = await this.findActiveRollups(client, row.sessionId);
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
    } else {
      await client.aiChatHistory.create({ data });
    }
  }

  async upsertSession(row: SessionRow): Promise<void> {
    await this.writeSession(this.client(), row);
  }

  async upsertEvent(message: MessageRow | null, session: SessionRow): Promise<void> {
    await this.client().$transaction(async (tx: any) => {
      if (message) await this.writeMessage(tx, message);
      await this.writeSession(tx, session);
    });
  }

  async archiveSession(sessionId: string): Promise<string | null> {
    const client = this.client();
    const { expected, historyId } = await client.$transaction(async (tx: any) => {
      const where = { sessionId, historyId: null, deletedAt: null };
      const stats = await tx.aiMessage.aggregate({
        where,
        _count: { _all: true },
        _min: { createdAt: true },
        _max: { createdAt: true },
      });
      const expected = stats._count._all as number;
      // A previous batch may have attached messages already. Resume that marked
      // history before considering a newer active rollup or an empty finalization.
      const interrupted = await tx.aiMessage.findFirst({
        where: { sessionId, historyId: { not: null }, deletedAt: null },
        orderBy: [{ updatedAt: 'desc' }, { id: 'desc' }],
        select: { historyId: true },
      });
      if (interrupted?.historyId) {
        const candidate = await tx.aiChatHistory.findFirst({
          where: { id: interrupted.historyId },
          select: { metadata: true },
        });
        if (metadataOf(candidate?.metadata)[ARCHIVE_IN_PROGRESS] === true)
          return { expected, historyId: interrupted.historyId };
      }
      if (expected === 0) return { expected, historyId: null };

      // Active rollups have no attached messages and are not marked archived.
      const [active] = await this.findActiveRollups(tx, sessionId);
      const rollup = {
        messageCount: Math.max(active?.messageCount ?? 0, expected),
        firstMessageAt: minDate(active?.firstMessageAt, stats._min.createdAt),
        lastMessageAt: maxDate(active?.lastMessageAt, stats._max.createdAt),
      };
      if (active) {
        await tx.aiChatHistory.update({
          where: { id: active.id },
          data: {
            ...rollup,
            metadata: this.jsonField({
              ...metadataOf(active.metadata),
              [TOKEN_BASELINE_KEY]: Number(active.totalTokens ?? 0n),
              [ARCHIVE_IN_PROGRESS]: true,
            }),
          },
        });
        return { expected, historyId: active.id };
      }

      const history = await tx.aiChatHistory.create({
        data: {
          sessionId,
          ...rollup,
          totalTokens: 0n,
          metadata: this.jsonField({ [ARCHIVE_IN_PROGRESS]: true }),
        },
        select: { id: true },
      });
      return { expected, historyId: history.id };
    });
    if (!historyId) return null;

    // Keep each write batch short instead of holding one transaction over the
    // entire active segment. The final aggregate is the correctness barrier.
    let updated = 0;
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
      const otherActiveRollups = await this.findActiveRollups(tx, sessionId, historyId);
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
      const metadata: Record<string, unknown> = {
        ...metadataOf(current?.metadata),
        [ARCHIVED_HISTORY_KEY]: true,
      };
      delete metadata[ARCHIVE_IN_PROGRESS];
      await tx.aiChatHistory.update({
        where: { id: historyId },
        data: {
          messageCount: Math.max(current?.messageCount ?? 0, stats._count._all),
          totalTokens,
          firstMessageAt: minDate(current?.firstMessageAt, stats._min.createdAt),
          lastMessageAt: maxDate(current?.lastMessageAt, stats._max.createdAt),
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
    });
    return historyId;
  }

  async readArchive(scope: string, sessionId: string): Promise<SessionArchiveRecord | null> {
    const row = await this.client().dshSessionArchive.findUnique({
      where: { scope_sessionId: { scope, sessionId } },
    });
    if (!row) return null;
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

  async recordArchiveBlocked(scope: string, sessionId: string, reason: string): Promise<void> {
    const client = this.client();
    // Preserve any existing committed status & object pointers; only record the blocked reason.
    const updated = await client.dshSessionArchive.updateMany({
      where: { scope, sessionId },
      data: { blockedReason: reason },
    });
    if (updated.count > 0) return;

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
        await client.dshSessionArchive.updateMany({
          where: { scope, sessionId },
          data: { blockedReason: reason },
        });
        return;
      }
      throw error;
    }
  }

  async pruneArchivedMessages(
    input: PruneArchivedMessagesInput,
  ): Promise<PruneArchivedMessagesResult> {
    const client = this.client();
    const archiveRow = await client.dshSessionArchive.findUnique({
      where: { scope_sessionId: { scope: input.scope, sessionId: input.sessionId } },
    });
    if (archiveRow?.status !== 'committed' || !archiveRow.objectKey) {
      return { prunedCount: 0, cleanupWatermark: null, skippedReason: 'not-committed' };
    }
    if (archiveRow.revision !== input.expectedRevision) {
      return {
        prunedCount: 0,
        cleanupWatermark: archiveRow.cleanupWatermark ?? null,
        skippedReason: 'revision-mismatch',
      };
    }

    const batchSize = Math.max(1, input.batchSize ?? 100);
    const pruneActiveBeforeSeq =
      typeof input.pruneActiveBeforeSeq === 'number' &&
      Number.isSafeInteger(input.pruneActiveBeforeSeq)
        ? Math.min(input.pruneActiveBeforeSeq, input.coveredSeq + 1)
        : null;

    // Confirm compaction checkpoint durability in SQL before pruning any active rows.
    let hasVerifiedCheckpoint = false;
    if (pruneActiveBeforeSeq !== null) {
      const checkpoints =
        (await client.aiMessage.findMany({
          where: {
            sessionId: input.sessionId,
            historyId: null,
            deletedAt: null,
            type: 'utility_compressor',
          },
          select: { id: true, metadata: true },
        })) ?? [];
      hasVerifiedCheckpoint = checkpoints.some((cp: any) => {
        const seq = metadataOf(cp.metadata).seq;
        return typeof seq === 'number' && Number.isSafeInteger(seq) && seq >= pruneActiveBeforeSeq;
      });
    }

    let prunedCount = 0;
    let cursorId: string | undefined;
    const markedHistories = new Set<string>();
    const inProgressHistories = new Set<string>();
    let skippedInProgress = false;

    while (true) {
      const page =
        (await client.aiMessage.findMany({
          where: {
            sessionId: input.sessionId,
            deletedAt: null,
            ...(cursorId ? { id: { gt: cursorId } } : {}),
          },
          select: { id: true, historyId: true, type: true, metadata: true },
          orderBy: { id: 'asc' },
          take: batchSize,
        })) ?? [];
      if (page.length === 0) break;
      cursorId = page.at(-1).id as string;

      const toDelete: Array<{ id: string; historyId: string | null }> = [];
      for (const row of page) {
        const seq = metadataOf(row.metadata).seq;
        if (typeof seq !== 'number' || !Number.isSafeInteger(seq)) continue;
        if (seq > input.coveredSeq) continue;

        if (row.historyId !== null) {
          toDelete.push({ id: row.id, historyId: row.historyId });
        } else if (
          hasVerifiedCheckpoint &&
          pruneActiveBeforeSeq !== null &&
          row.type !== 'utility_compressor' &&
          seq < pruneActiveBeforeSeq
        ) {
          toDelete.push({ id: row.id, historyId: null });
        }
      }

      if (toDelete.length > 0) {
        const batchResult = await client.$transaction(async (tx: any) => {
          const currentArchive = await tx.dshSessionArchive.findUnique({
            where: { scope_sessionId: { scope: input.scope, sessionId: input.sessionId } },
            select: { revision: true, status: true, objectKey: true, cleanupWatermark: true },
          });
          if (
            currentArchive?.status !== 'committed' ||
            !currentArchive.objectKey ||
            currentArchive.revision !== input.expectedRevision
          ) {
            return {
              aborted: true as const,
              watermark: (currentArchive?.cleanupWatermark as number | null) ?? null,
            };
          }

          // Mark any legacy archived histories BEFORE deleting their linked messages so
          // deleting the last linked message never turns an archived rollup active.
          // Never mark or delete rows belonging to an `ARCHIVE_IN_PROGRESS` history.
          const historyIds = [
            ...new Set(
              toDelete
                .map((r) => r.historyId)
                .filter(
                  (id): id is string =>
                    typeof id === 'string' &&
                    id.length > 0 &&
                    !markedHistories.has(id) &&
                    !inProgressHistories.has(id),
                ),
            ),
          ];
          for (const hid of historyIds) {
            const hist = await tx.aiChatHistory.findFirst({
              where: { id: hid },
              select: { id: true, metadata: true },
            });
            if (hist && metadataOf(hist.metadata)[ARCHIVE_IN_PROGRESS] === true) {
              inProgressHistories.add(hid);
              continue;
            }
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

          const safeToDelete = toDelete.filter((r) => {
            if (r.historyId && inProgressHistories.has(r.historyId)) {
              skippedInProgress = true;
              return false;
            }
            return true;
          });
          if (safeToDelete.length === 0) {
            return { aborted: false as const, count: 0 };
          }

          const deleted = await tx.aiMessage.deleteMany({
            where: { id: { in: safeToDelete.map((r) => r.id) } },
          });
          return {
            aborted: false as const,
            count: (deleted?.count as number) ?? safeToDelete.length,
          };
        });

        if (batchResult.aborted) {
          return {
            prunedCount,
            cleanupWatermark: batchResult.watermark,
            skippedReason: 'revision-mismatch',
          };
        }
        prunedCount += batchResult.count;
      }

      if (page.length < batchSize) break;
    }

    if ((pruneActiveBeforeSeq !== null && !hasVerifiedCheckpoint) || skippedInProgress) {
      return {
        prunedCount,
        cleanupWatermark: archiveRow.cleanupWatermark ?? null,
        skippedReason: skippedInProgress ? 'archive-in-progress' : 'checkpoint-missing',
      };
    }

    const updated = await client.dshSessionArchive.updateMany({
      where: {
        scope: input.scope,
        sessionId: input.sessionId,
        revision: input.expectedRevision,
        status: 'committed',
      },
      data: { cleanupWatermark: input.coveredSeq },
    });
    if (updated.count !== 1) {
      const latest = await client.dshSessionArchive.findUnique({
        where: { scope_sessionId: { scope: input.scope, sessionId: input.sessionId } },
        select: { cleanupWatermark: true },
      });
      return {
        prunedCount,
        cleanupWatermark: (latest?.cleanupWatermark as number | null) ?? null,
        skippedReason: 'revision-mismatch',
      };
    }

    return { prunedCount, cleanupWatermark: input.coveredSeq };
  }

  async close(): Promise<void> {
    await this.prisma?.$disconnect?.();
  }
}
