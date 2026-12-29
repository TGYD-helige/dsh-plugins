import type { SessionRow } from '../types.js';
import type { DatabaseProvider } from './database.js';
import {
  ARCHIVE_IN_PROGRESS,
  ARCHIVED_HISTORY_KEY,
  type DatabaseRecords,
  isArchivedHistory,
  MESSAGE_COUNT_BASELINE_KEY,
  matchesSessionId,
  metadataOf,
  TOKEN_BASELINE_KEY,
  toDate,
} from './database-records.js';

export interface SqlAccess {
  provider: DatabaseProvider;
  records: DatabaseRecords;
  client(): any;
  schema(): string;
  caseInsensitiveSessionCollation: boolean;
  exactSessionSqlPredicate(): string;
  createOwned(
    client: any,
    table: 'aiChatHistory' | 'dshSessionArchive',
    args: { data: Record<string, unknown>; select?: { id: true } },
  ): Promise<any>;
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

export class SessionRepository {
  constructor(
    private db: SqlAccess,
    private activeRollupIds: Map<string, string>,
  ) {}
  private static readonly MAX_ACTIVE_ROLLUP_CACHE = 1024;
  private cacheActiveRollupId(sessionId: string, id: string): void {
    this.activeRollupIds.delete(sessionId);
    this.activeRollupIds.set(sessionId, id);
    if (this.activeRollupIds.size > SessionRepository.MAX_ACTIVE_ROLLUP_CACHE) {
      const oldest = this.activeRollupIds.keys().next().value;
      if (oldest !== undefined) this.activeRollupIds.delete(oldest);
    }
  }

  /**
   * Locate active (non-archived) rollup rows for a session using bounded cursor pages.
   * Archived histories carry `ARCHIVED_HISTORY_KEY: true` so deleting their last linked
   * message never turns an archived rollup back into the active one.
   */
  async findActiveRollups(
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
    const [row] = await this.findActiveRollups(this.db.client(), sessionId, { onlyFirst: true });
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

  async writeSession(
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
      metadata: this.db.records.jsonField(cleanMetadata),
    };
    if (existing) {
      await client.aiChatHistory.update({ where: { id: existing.id }, data });
      if (typeof existing.id === 'string') {
        this.cacheActiveRollupId(row.sessionId, existing.id);
      }
    } else {
      const created = await this.db.createOwned(client, 'aiChatHistory', { data });
      if (typeof created?.id === 'string') {
        this.cacheActiveRollupId(row.sessionId, created.id);
      }
    }
  }

  private async activeMessageStats(
    tx: any,
    sessionId: string,
  ): Promise<{ count: number; minCreatedAt: Date | null; maxCreatedAt: Date | null }> {
    const where = { sessionId, historyId: null, deletedAt: null };
    if (!this.db.caseInsensitiveSessionCollation) {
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
      FROM ${this.db.schema()}ai_messages
      WHERE ${this.db.exactSessionSqlPredicate()}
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
    const client = this.db.client();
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
            metadata: this.db.records.jsonField({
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

      const history = await this.db.createOwned(tx, 'aiChatHistory', {
        data: {
          sessionId,
          ...rollup,
          totalTokens: 0n,
          metadata: this.db.records.jsonField({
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
    const sqlserver = this.db.provider === 'sqlserver';
    const candidateSql = this.db.caseInsensitiveSessionCollation
      ? `SELECT ${sqlserver ? 'TOP 100 ' : ''}id
        FROM ${this.db.schema()}ai_messages
        WHERE ${this.db.exactSessionSqlPredicate()}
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
          metadata: this.db.records.jsonField(metadata),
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
            metadata: this.db.records.jsonField(activeMetadata),
          },
        });
      }
      this.activeRollupIds.delete(sessionId);
    });
    return historyId;
  }

  async findInProgressHistoryId(tx: any, sessionId: string): Promise<string | null> {
    // Replay can refresh any linked message. The active rollup can also carry
    // the marker after a retry, so resume only the history with attached rows.
    const provider = this.db.provider;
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
    const linkedSession = this.db.caseInsensitiveSessionCollation
      ? ` AND (${historyOwner} OR (${this.db.exactSessionSqlPredicate()}))`
      : '';
    const sql = `SELECT ${sqlserver ? 'TOP 1 metadata, ' : ''}id, session_id FROM ${this.db.schema()}ai_chat_histories h
      WHERE session_id = ${session} AND deleted_at IS NULL AND ${marker}
        AND EXISTS (SELECT 1 FROM ${this.db.schema()}ai_messages m WHERE m.history_id = h.id AND m.deleted_at IS NULL${linkedSession})${sqlserver ? '' : ' LIMIT 1'}`;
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
    const foreign = this.db.caseInsensitiveSessionCollation
      ? (
          await tx.$queryRawUnsafe(
            `SELECT ${sqlserver ? 'TOP 1 ' : ''}id FROM ${this.db.schema()}ai_messages
           WHERE NOT (${this.db.exactSessionSqlPredicate()})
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
}
