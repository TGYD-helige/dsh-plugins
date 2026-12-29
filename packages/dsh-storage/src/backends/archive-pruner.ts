import type {
  PruneArchivedMessagesInput,
  PruneArchivedMessagesResult,
  VerifiedCompactionCheckpoint,
} from '../types.js';
import type { ArchiveRepository } from './archive-repository.js';
import {
  ARCHIVE_IN_PROGRESS,
  ARCHIVED_HISTORY_KEY,
  isArchivedHistory,
  matchesSessionId,
  metadataOf,
  parseToolCalls,
  storedLogicalIdOf,
  toDate,
} from './database-records.js';
import type { SessionRepository, SqlAccess } from './session-repository.js';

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

export class ArchivePruner {
  constructor(
    private db: SqlAccess,
    private sessions: SessionRepository,
    private archives: ArchiveRepository,
  ) {}
  private async verifyPrunePreconditions(
    client: any,
    input: PruneArchivedMessagesInput,
  ): Promise<{ ok: false; result: PruneArchivedMessagesResult } | ({ ok: true } & PruneContext)> {
    this.archives.checkArchiveKey(input.scope, input.sessionId);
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
      const checkpoints = this.db.caseInsensitiveSessionCollation
        ? await client.$queryRawUnsafe(
            `SELECT id, session_id AS sessionId, metadata FROM ${this.db.schema()}ai_messages
           WHERE ${this.db.exactSessionSqlPredicate()} AND history_id IS NULL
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
        const cpId = this.db.records.decodeLogicalId(storedLogicalIdOf(meta), row.id);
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

  private readPrunePage(client: any, sessionId: string, batchSize: number, cursorId?: string) {
    if (!this.db.caseInsensitiveSessionCollation) {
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
    const sqlserver = this.db.provider === 'sqlserver';
    if (!Number.isSafeInteger(batchSize) || batchSize < 1)
      throw new RangeError('Invalid prune batch size');
    const cursor = cursorId === undefined ? '' : `AND id > ${sqlserver ? '@P3' : '?'}`;
    return client.$queryRawUnsafe(
      `SELECT ${sqlserver ? `TOP ${batchSize} ` : ''}id, session_id AS sessionId, history_id AS historyId,
        type, metadata, tool_calls AS toolCalls, updated_at AS updatedAt
       FROM ${this.db.schema()}ai_messages WHERE ${this.db.exactSessionSqlPredicate()} AND deleted_at IS NULL ${cursor}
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

    const logicalId = this.db.records.decodeLogicalId(storedLogicalIdOf(meta), row.id);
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
        this.db.provider === 'mysql' &&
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
          const mysql = this.db.provider === 'mysql';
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
            const [activeRollup] = await this.sessions.findActiveRollups(tx, ctx.sessionId, {
              onlyFirst: true,
            });
            const activeInProgress =
              (activeRollup && metadataOf(activeRollup.metadata)[ARCHIVE_IN_PROGRESS] === true) ||
              Boolean(await this.sessions.findInProgressHistoryId(tx, ctx.sessionId));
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
                      metadata: this.db.records.jsonField({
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
    const client = this.db.client();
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
}
