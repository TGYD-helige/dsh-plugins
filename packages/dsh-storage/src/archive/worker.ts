/**
 * Verified whole-file archive worker for native DSH session logs.
 *
 * - Coalesces concurrent sync requests per `(scope, sessionId)` and schedules
 *   another pass when new writes arrive mid-upload.
 * - Supports bounded debounced sync after turn completion plus immediate flush
 *   on compaction, session rollover, or drain.
 * - Verifies file stability via native `flush()` + `stat()` metadata, handles
 *   `migration-required` through native exclusive write open, verifies referenced
 *   attachments, uploads to a unique candidate key, and publishes via scalar CAS.
 * - Supports optional, CAS-guarded bounded SQL pruning when `pruneArchivedMessages`
 *   is explicitly enabled after verified archive publication.
 */

/* eslint-disable @typescript-eslint/no-explicit-any */

import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { basename, isAbsolute, relative, resolve } from 'node:path';
import type { SessionPersistence } from '@deepseek-ai/dsh-session-persistence';
import { type BackendRouter, normalizeScope, scopedSessionKey } from '../backend-router.js';
import { projectToolResultPayload } from '../projector.js';
import type {
  ArchivedAttachmentEntry,
  PruneArchivedMessagesInput,
  PruneArchivedMessagesResult,
  StorageScope,
  VerifiedCompactionCheckpoint,
  VerifiedToolResult,
} from '../types.js';
import {
  type AttachmentSyncManager,
  collectAttachmentRefs,
  sha256Hex,
  type TypedAttachmentRef,
} from './attachments.js';
import {
  type ArchiveDestinationRouter,
  joinObjectKey,
  type LocalSessionOwnership,
  raceAbort,
  revisionsEqual,
  verifyStoredObjectChecksum,
} from './transport.js';

export type SyncSessionOutcome =
  | { readonly status: 'committed'; readonly revision: number; readonly objectKey: string }
  | { readonly status: 'unchanged'; readonly revision: number }
  | { readonly status: 'conflict' }
  | { readonly status: 'missing-source' }
  | { readonly status: 'blocked'; readonly reason: string };

export interface SyncSessionOptions {
  readonly scope?: StorageScope;
  readonly provenance?: 'native' | 'sql-seed';
  /**
   * Set true when the host isolates `SessionPersistence` roots per scope so a local
   * artifact on restart is already proven to belong to `scope`.
   */
  readonly localScopeVerified?: boolean;
  readonly signal?: AbortSignal;
  /** Internal: mark fire-and-forget event/rollover triggers so failures surface on `drain()`. */
  readonly reportOnDrain?: boolean;
  /** Internal: run bounded SQL pruning on an unchanged archive (e.g., after `archiveSession` rollover). */
  readonly forcePrune?: boolean;
  /** Internal: pin database target identity across retries/coalescing so deferred cleanup never migrates databases. */
  readonly expectedTargetId?: string;
}

interface SyncSlot {
  readonly scope: StorageScope | undefined;
  readonly sessionId: string;
  inFlight?: Promise<SyncSessionOutcome>;
  rerun: boolean;
  pendingProvenance: 'native' | 'sql-seed';
  localScopeVerified: boolean;
  reportOnDrain: boolean;
  forcePrune: boolean;
  expectedTargetId?: string;
  debounceTimer?: ReturnType<typeof setTimeout>;
  debounceResolvers: Array<{
    resolve: (outcome: SyncSessionOutcome) => void;
    reject: (error: unknown) => void;
  }>;
}

interface FailedSyncEntry {
  readonly scope: StorageScope | undefined;
  readonly sessionId: string;
  readonly localScopeVerified: boolean;
  readonly provenance: 'native' | 'sql-seed';
  readonly forcePrune: boolean;
  readonly expectedTargetId?: string;
  readonly pruneOnly?: boolean;
  error: unknown;
  unreported: boolean;
}

/** Compute a normalized POSIX relative path under `root`, rejecting traversal outside `root`. */
export function safeRelativePath(root: string | undefined, artifactPath: string): string {
  if (!root) return basename(artifactPath);
  const absRoot = resolve(root);
  const absArtifact = resolve(artifactPath);
  const rel = relative(absRoot, absArtifact);
  if (!rel || rel.startsWith('..') || isAbsolute(rel)) {
    throw new Error(`Session artifact path escapes configured persistence root: '${artifactPath}'`);
  }
  return rel.split('\\').join('/');
}

function attachmentsManifestEqual(
  a: readonly ArchivedAttachmentEntry[],
  b: readonly ArchivedAttachmentEntry[],
): boolean {
  if (a.length !== b.length) return false;
  const sortKey = (item: ArchivedAttachmentEntry) => `${item.kind}:${item.attachmentId}`;
  const left = [...a].sort((x, y) => sortKey(x).localeCompare(sortKey(y)));
  const right = [...b].sort((x, y) => sortKey(x).localeCompare(sortKey(y)));
  for (let i = 0; i < left.length; i++) {
    const l = left[i];
    const r = right[i];
    if (
      l.kind !== r.kind ||
      l.attachmentId !== r.attachmentId ||
      l.objectKey !== r.objectKey ||
      (l.objectVersion ?? null) !== (r.objectVersion ?? null) ||
      l.sha256 !== r.sha256 ||
      l.sizeBytes !== r.sizeBytes
    ) {
      return false;
    }
  }
  return true;
}

export class SessionArchiveWorker {
  private readonly slots = new Map<string, SyncSlot>();
  /**
   * Unresolved `reportOnDrain` sync failures / non-committed outcomes per `(scope, sessionId)`.
   * Retried once per explicit `drain()` after transient outages and cleared on commit/unchanged.
   */
  private readonly failedSyncs = new Map<string, FailedSyncEntry>();
  /** Shared session destination ownership map (`scopedSessionKey -> destinationId`). */
  private readonly sessionDestinations: Map<string, string>;
  /** Active coalesced drain promise so concurrent callers share the exact same result/error. */
  private activeDrain?: Promise<void>;
  private readonly maxStabilityRetries = 3;

  constructor(
    private readonly deps: {
      readonly backendRouter: BackendRouter;
      readonly destinationRouter: ArchiveDestinationRouter;
      readonly attachmentSync: AttachmentSyncManager;
      readonly getPersistence: () => SessionPersistence | undefined;
      readonly persistenceRoot?: string;
      readonly localOwnership?: LocalSessionOwnership;
      readonly pendingSqlSeedProvenance?: Set<string>;
      readonly sessionDestinations?: Map<string, string>;
      readonly pruneArchivedMessages?: boolean;
    },
  ) {
    this.sessionDestinations = deps.sessionDestinations ?? new Map();
  }

  private archiveScopeOf(scope: StorageScope | undefined): string {
    return scope ?? '';
  }

  private requireValidScopeIfDynamic(scope: StorageScope | undefined): StorageScope | undefined {
    const needsScope = this.deps.backendRouter.isDynamic || this.deps.destinationRouter.isDynamic;
    if (!needsScope) return scope;
    const valid = normalizeScope(scope);
    if (!valid) {
      throw new Error('Explicit storage scope is required for archive sync in dynamic mode');
    }
    return valid;
  }

  /**
   * Schedule a debounced sync after turn completion with a bounded wait.
   * Multiple calls within `debounceMs` coalesce into one pass.
   */
  scheduleDebouncedSync(
    sessionId: string,
    debounceMs: number,
    options?: SyncSessionOptions,
  ): Promise<SyncSessionOutcome> {
    if (options?.signal?.aborted) {
      return Promise.reject(options.signal.reason ?? new Error('Aborted'));
    }
    if (debounceMs <= 0) {
      return this.requestSync(sessionId, options);
    }
    let scope: StorageScope | undefined;
    try {
      scope = this.requireValidScopeIfDynamic(options?.scope);
    } catch (error) {
      return Promise.reject(error);
    }
    const key = scopedSessionKey(scope, sessionId);
    const slot = this.getOrCreateSlot(key, scope, sessionId);
    if (
      options?.expectedTargetId &&
      slot.expectedTargetId &&
      slot.expectedTargetId !== options.expectedTargetId
    ) {
      return Promise.reject(
        new Error(
          `Database target mismatch for session '${sessionId}': expected '${slot.expectedTargetId}', got '${options.expectedTargetId}'`,
        ),
      );
    }
    if (options?.provenance === 'sql-seed') slot.pendingProvenance = 'sql-seed';
    if (options?.localScopeVerified) slot.localScopeVerified = true;
    if (options?.reportOnDrain) slot.reportOnDrain = true;
    if (options?.forcePrune) slot.forcePrune = true;
    if (options?.expectedTargetId) slot.expectedTargetId = options.expectedTargetId;

    const promise = new Promise<SyncSessionOutcome>((resolvePromise, rejectPromise) => {
      slot.debounceResolvers.push({ resolve: resolvePromise, reject: rejectPromise });
      if (slot.debounceTimer) return;
      slot.debounceTimer = setTimeout(() => {
        slot.debounceTimer = undefined;
        const waiters = slot.debounceResolvers.splice(0);
        const provenance = slot.pendingProvenance;
        slot.pendingProvenance = 'native';
        // Never bind the shared debounced timer to Caller 1's AbortSignal.
        void this.requestSync(sessionId, {
          scope,
          expectedTargetId: slot.expectedTargetId,
          provenance,
          localScopeVerified: slot.localScopeVerified,
          reportOnDrain: slot.reportOnDrain,
          forcePrune: slot.forcePrune,
        }).then(
          (outcome) => {
            for (const waiter of waiters) waiter.resolve(outcome);
          },
          (error) => {
            if (!slot.inFlight && !slot.debounceTimer && slot.debounceResolvers.length === 0) {
              if (this.slots.get(key) === slot) this.slots.delete(key);
            }
            for (const waiter of waiters) waiter.reject(error);
          },
        );
      }, debounceMs);
    });

    return raceAbort(promise, options?.signal);
  }

  /**
   * Immediately request a verified whole-file sync for `(scope, sessionId)`.
   * Cancels any pending debounce timer and coalesces with an in-flight pass
   * (scheduling a follow-up pass if writes arrived mid-upload).
   */
  async requestSync(sessionId: string, options?: SyncSessionOptions): Promise<SyncSessionOutcome> {
    // Reject pre-aborted callers before touching slots, claims, or starting work.
    options?.signal?.throwIfAborted();
    let scope: StorageScope | undefined;
    let releaseClaim: () => void;
    try {
      scope = this.requireValidScopeIfDynamic(options?.scope);
      // Synchronously claim in-flight ownership BEFORE mutating any slot, timer, or waiters.
      releaseClaim =
        this.deps.localOwnership?.claimInFlight(sessionId, scope, 'sync') ?? (() => {});
    } catch (error) {
      if (options?.reportOnDrain) {
        const errKey = scopedSessionKey(options.scope, sessionId);
        this.failedSyncs.set(errKey, {
          scope: options.scope,
          sessionId,
          localScopeVerified: Boolean(options.localScopeVerified),
          provenance: options.provenance ?? 'native',
          forcePrune: Boolean(options.forcePrune),
          expectedTargetId: options.expectedTargetId,
          error,
          unreported: true,
        });
      }
      throw error;
    }

    const key = scopedSessionKey(scope, sessionId);
    const slot = this.getOrCreateSlot(key, scope, sessionId);
    if (
      options?.expectedTargetId &&
      slot.expectedTargetId &&
      slot.expectedTargetId !== options.expectedTargetId
    ) {
      releaseClaim();
      throw new Error(
        `Database target mismatch for session '${sessionId}': expected '${slot.expectedTargetId}', got '${options.expectedTargetId}'`,
      );
    }

    if (slot.debounceTimer) {
      clearTimeout(slot.debounceTimer);
      slot.debounceTimer = undefined;
    }
    const pendingWaiters = slot.debounceResolvers.splice(0);
    if (options?.provenance === 'sql-seed') slot.pendingProvenance = 'sql-seed';
    if (options?.localScopeVerified) slot.localScopeVerified = true;
    if (options?.reportOnDrain) slot.reportOnDrain = true;
    if (options?.forcePrune) slot.forcePrune = true;
    if (options?.expectedTargetId) slot.expectedTargetId = options.expectedTargetId;

    let run: Promise<SyncSessionOutcome>;
    if (slot.inFlight) {
      slot.rerun = true;
      run = slot.inFlight;
    } else {
      // Do not bind the shared pass to Caller 1's AbortSignal; each caller races its own signal.
      run = this.startPass(key, slot, sessionId, scope);
    }

    void run.then(releaseClaim, releaseClaim);

    if (pendingWaiters.length > 0) {
      void run.then(
        (outcome) => {
          for (const waiter of pendingWaiters) waiter.resolve(outcome);
        },
        (error) => {
          for (const waiter of pendingWaiters) waiter.reject(error);
        },
      );
    }

    return raceAbort(run, options?.signal);
  }

  /** Flush every debounced, in-flight, and previously failed `reportOnDrain` sync job (plus event-driven attachment uploads). */
  drain(): Promise<void> {
    if (this.activeDrain) return this.activeDrain;
    let settled = false;
    let run!: Promise<void>;
    run = (async () => {
      try {
        const failures: unknown[] = [];
        const seenFailureKeys = new Set<string>();

        // Snapshot previously failed syncs and deferred cleanup retries once per explicit drain
        // so transient outages and skipped cleanups retry cleanly without spinning.
        for (const [key, entry] of [...this.failedSyncs.entries()]) {
          const existingSlot = this.slots.get(key);
          if (existingSlot?.inFlight || existingSlot?.debounceTimer) {
            if (entry.pruneOnly) {
              if (
                entry.expectedTargetId &&
                existingSlot.expectedTargetId &&
                existingSlot.expectedTargetId !== entry.expectedTargetId
              ) {
                this.failedSyncs.delete(key);
                failures.push(
                  new Error(
                    `Database target mismatch for session '${entry.sessionId}': expected '${entry.expectedTargetId}', got '${existingSlot.expectedTargetId}'`,
                  ),
                );
                continue;
              }
              this.failedSyncs.delete(key);
              existingSlot.forcePrune = true;
              if (entry.expectedTargetId && !existingSlot.expectedTargetId) {
                existingSlot.expectedTargetId = entry.expectedTargetId;
              }
              if (existingSlot.inFlight) existingSlot.rerun = true;
            }
            continue;
          }
          this.failedSyncs.delete(key);
          void this.requestSync(entry.sessionId, {
            scope: entry.scope,
            localScopeVerified: entry.localScopeVerified,
            provenance: entry.provenance,
            reportOnDrain: !entry.pruneOnly,
            forcePrune: entry.forcePrune,
            expectedTargetId: entry.expectedTargetId,
          }).catch(() => {});
        }

        let firstIteration = true;
        for (;;) {
          const syncTasks: Array<{
            key: string;
            promise: Promise<SyncSessionOutcome>;
            slot: SyncSlot;
          }> = [];
          for (const [key, slot] of [...this.slots.entries()]) {
            if (slot.debounceTimer) {
              clearTimeout(slot.debounceTimer);
              slot.debounceTimer = undefined;
              const waiters = slot.debounceResolvers.splice(0);
              const promise = this.requestSync(slot.sessionId, {
                scope: slot.scope,
                localScopeVerified: slot.localScopeVerified,
                reportOnDrain: true,
                forcePrune: slot.forcePrune,
                expectedTargetId: slot.expectedTargetId,
              });
              if (waiters.length > 0) {
                void promise.then(
                  (outcome) => {
                    for (const waiter of waiters) waiter.resolve(outcome);
                  },
                  (error) => {
                    for (const waiter of waiters) waiter.reject(error);
                  },
                );
              }
              syncTasks.push({ key, promise, slot });
            } else if (slot.inFlight) {
              slot.reportOnDrain = true;
              syncTasks.push({ key, promise: slot.inFlight, slot });
            }
          }

          const retryFailedUploads = firstIteration;
          firstIteration = false;
          const [syncResults, uploadResult] = await Promise.all([
            Promise.allSettled(syncTasks.map((t) => t.promise)),
            this.deps.attachmentSync.drainUploads({ retryFailed: retryFailedUploads }).then(
              () => ({ status: 'fulfilled' as const }),
              (reason) => ({ status: 'rejected' as const, reason }),
            ),
          ]);

          for (let i = 0; i < syncResults.length; i++) {
            const task = syncTasks[i];
            const result = syncResults[i];
            if (
              !task.slot.inFlight &&
              !task.slot.debounceTimer &&
              task.slot.debounceResolvers.length === 0
            ) {
              if (this.slots.get(task.key) === task.slot) this.slots.delete(task.key);
            }
            if (result.status === 'rejected' && !this.failedSyncs.has(task.key)) {
              failures.push(result.reason);
              seenFailureKeys.add(task.key);
            }
          }

          if (uploadResult.status === 'rejected') {
            failures.push(uploadResult.reason);
          }

          // Continue draining if new timers, sync passes, attachment uploads, or unreported
          // attachment upload failures arrived while awaiting.
          const hasMoreWork =
            [...this.slots.values()].some((slot) => Boolean(slot.debounceTimer || slot.inFlight)) ||
            this.deps.attachmentSync.hasPendingUploads() ||
            this.deps.attachmentSync.hasUnreportedFailures();
          if (!hasMoreWork) break;
        }

        for (const [key, entry] of this.failedSyncs.entries()) {
          if (entry.unreported) {
            entry.unreported = false;
            if (!seenFailureKeys.has(key)) failures.push(entry.error);
          }
        }

        if (failures.length === 1) throw failures[0];
        if (failures.length > 1) {
          throw new AggregateError(failures, `Archive drain failed with ${failures.length} errors`);
        }
      } finally {
        // Cleared in the exact same continuation as `!hasMoreWork` (no extra await hop).
        settled = true;
        if (this.activeDrain === run) this.activeDrain = undefined;
      }
    })();
    if (!settled) this.activeDrain = run;
    return run;
  }

  private getOrCreateSlot(
    key: string,
    scope: StorageScope | undefined,
    sessionId: string,
  ): SyncSlot {
    let slot = this.slots.get(key);
    if (!slot) {
      slot = {
        scope,
        sessionId,
        rerun: false,
        pendingProvenance: 'native',
        localScopeVerified: false,
        reportOnDrain: false,
        forcePrune: false,
        debounceResolvers: [],
      };
      this.slots.set(key, slot);
    }
    return slot;
  }

  private startPass(
    key: string,
    slot: SyncSlot,
    sessionId: string,
    scope: StorageScope | undefined,
  ): Promise<SyncSessionOutcome> {
    let pass!: Promise<SyncSessionOutcome>;
    pass = (async (): Promise<SyncSessionOutcome> => {
      try {
        for (;;) {
          slot.rerun = false;
          const provenance = slot.pendingProvenance;
          slot.pendingProvenance = 'native';
          const forcePrune = slot.forcePrune;
          slot.forcePrune = false;
          const expectedTargetId = slot.expectedTargetId;
          slot.expectedTargetId = undefined;
          let resolvedTargetId = expectedTargetId;
          const onTargetResolved = (id: string | undefined) => {
            if (id) resolvedTargetId = id;
          };
          const retryForcePrune = (targetId: string | undefined): boolean =>
            forcePrune && (!this.deps.backendRouter.isDynamic || Boolean(targetId));
          try {
            const outcome = await this.executeOnce(
              sessionId,
              scope,
              provenance,
              slot.localScopeVerified,
              forcePrune,
              expectedTargetId,
              onTargetResolved,
            );
            if (outcome.status === 'committed' || outcome.status === 'unchanged') {
              const existingFailed = this.failedSyncs.get(key);
              if (existingFailed && !existingFailed.pruneOnly) {
                this.failedSyncs.delete(key);
              }
            } else {
              const retryTargetId = resolvedTargetId ?? expectedTargetId;
              const keepForcePrune = retryForcePrune(retryTargetId);
              if (provenance === 'sql-seed') slot.pendingProvenance = 'sql-seed';
              if (keepForcePrune) slot.forcePrune = true;
              if (retryTargetId) slot.expectedTargetId ??= retryTargetId;
              if (slot.reportOnDrain) {
                const detail =
                  outcome.status === 'blocked' ? `blocked (${outcome.reason})` : outcome.status;
                this.failedSyncs.set(key, {
                  scope,
                  sessionId,
                  localScopeVerified: slot.localScopeVerified,
                  provenance,
                  forcePrune: keepForcePrune,
                  expectedTargetId: retryTargetId,
                  error: new Error(`Archive sync did not commit for ${key}: ${detail}`),
                  unreported: true,
                });
              }
            }
            if (!slot.rerun) return outcome;
          } catch (error) {
            const retryTargetId = resolvedTargetId ?? expectedTargetId;
            const keepForcePrune = retryForcePrune(retryTargetId);
            if (provenance === 'sql-seed') slot.pendingProvenance = 'sql-seed';
            if (keepForcePrune) slot.forcePrune = true;
            if (retryTargetId) slot.expectedTargetId ??= retryTargetId;
            if (slot.reportOnDrain) {
              this.failedSyncs.set(key, {
                scope,
                sessionId,
                localScopeVerified: slot.localScopeVerified,
                provenance,
                forcePrune: keepForcePrune,
                expectedTargetId: retryTargetId,
                error,
                unreported: true,
              });
            }
            // If a coalesced caller requested a rerun while this pass failed, execute the follow-up pass.
            if (!slot.rerun) throw error;
          }
        }
      } finally {
        // Clear synchronously before `pass` settles so a microtask continuation cannot
        // observe a settled `slot.inFlight` and drop its `rerun` request.
        if (slot.inFlight === pass) slot.inFlight = undefined;
        if (!slot.inFlight && !slot.debounceTimer && slot.debounceResolvers.length === 0) {
          if (this.slots.get(key) === slot) this.slots.delete(key);
        }
      }
    })();

    slot.inFlight = pass;
    return pass;
  }

  private async executeOnce(
    sessionId: string,
    scope: StorageScope | undefined,
    provenance: 'native' | 'sql-seed',
    localScopeVerified: boolean,
    forcePrune: boolean,
    expectedTargetId?: string,
    onTargetResolved?: (targetId: string | undefined) => void,
    signal?: AbortSignal,
  ): Promise<SyncSessionOutcome> {
    const persistence = this.deps.getPersistence();
    if (!persistence) {
      return { status: 'blocked', reason: 'SessionPersistence service is not available' };
    }

    const archiveScope = this.archiveScopeOf(scope);
    const scopedKey = scopedSessionKey(scope, sessionId);

    // Require proven local store ownership before reading/uploading on a shared store.
    if (
      scope !== undefined &&
      this.deps.localOwnership &&
      !this.deps.localOwnership.isConfirmed(sessionId, scope) &&
      !localScopeVerified
    ) {
      throw new Error(
        `Local session '${sessionId}' ownership for scope '${scope}' is unproven; refusing sync on shared store`,
      );
    }

    const effectiveProvenance: 'native' | 'sql-seed' =
      provenance === 'sql-seed' || this.deps.pendingSqlSeedProvenance?.has(scopedKey)
        ? 'sql-seed'
        : 'native';

    // Flush native writers before reading physical artifacts.
    await persistence.flush();

    let snapshot = await persistence.stat(sessionId as any, { signal });
    if (!snapshot) {
      return { status: 'missing-source' };
    }

    // Handle historical generations via native exclusive writable open before archiving.
    if (snapshot.formatStatus === 'migration-required') {
      try {
        const writeHandle = await persistence.open(sessionId as any, 'write', { signal });
        try {
          await writeHandle.flush();
        } finally {
          await writeHandle.close();
        }
        snapshot = await persistence.stat(sessionId as any, { signal });
        if (!snapshot || snapshot.formatStatus === 'migration-required') {
          const reason = 'Native format migration did not publish a current generation';
          await this.recordBlocked(scope, archiveScope, sessionId, reason);
          return { status: 'blocked', reason };
        }
      } catch (error) {
        const reason = `Native format migration failed: ${error instanceof Error ? error.message : String(error)}`;
        await this.recordBlocked(scope, archiveScope, sessionId, reason);
        return { status: 'blocked', reason };
      }
    }

    if (!snapshot.location?.path) {
      const reason = 'Native persistence snapshot has no materialized file location';
      await this.recordBlocked(scope, archiveScope, sessionId, reason);
      return { status: 'blocked', reason };
    }

    // Copy a stable whole-file snapshot AND inspect events under the same physical revision
    // so bytes, coveredSeq, and referenced attachments never suffer a TOCTOU mismatch.
    let bytes: Uint8Array | undefined;
    let coveredSeq = -1;
    let latestCompactionCheckpoint: VerifiedCompactionCheckpoint | null = null;
    let verifiedMessageEvents: Array<{ readonly id: string; readonly seq: number }> = [];
    let verifiedToolResults: VerifiedToolResult[] = [];
    let verifiedCompactionCheckpoints: VerifiedCompactionCheckpoint[] = [];
    let attachmentRefs: TypedAttachmentRef[] = [];
    let stableSnapshot = snapshot;
    for (let attempt = 0; attempt < this.maxStabilityRetries; attempt++) {
      signal?.throwIfAborted();
      const candidatePath = stableSnapshot.location?.path;
      if (!candidatePath) {
        const reason = 'Session artifact location disappeared during copy';
        await this.recordBlocked(scope, archiveScope, sessionId, reason);
        return { status: 'blocked', reason };
      }
      const candidateBytes = new Uint8Array(await readFile(candidatePath));
      const inspected = await this.inspectNativeEvents(persistence, sessionId, signal);
      const after = await persistence.stat(sessionId as any, { signal });
      if (
        after &&
        after.location?.path === candidatePath &&
        revisionsEqual(stableSnapshot.revision, after.revision) &&
        (after.sizeBytes === undefined || after.sizeBytes === candidateBytes.byteLength)
      ) {
        bytes = candidateBytes;
        coveredSeq = inspected.coveredSeq;
        latestCompactionCheckpoint = inspected.latestCompactionCheckpoint;
        verifiedMessageEvents = inspected.verifiedMessageEvents;
        verifiedToolResults = inspected.verifiedToolResults;
        verifiedCompactionCheckpoints = inspected.verifiedCompactionCheckpoints;
        attachmentRefs = inspected.attachmentRefs;
        stableSnapshot = after;
        break;
      }
      if (!after) return { status: 'missing-source' };
      stableSnapshot = after;
    }

    if (!bytes) {
      const reason = 'Source session file kept changing during archive copy';
      return { status: 'blocked', reason };
    }

    const relativePath = safeRelativePath(this.deps.persistenceRoot, stableSnapshot.location!.path);
    const sha256 = sha256Hex(bytes);

    const runUploadAndCommit = async (
      existing: Awaited<
        ReturnType<NonNullable<import('../types.js').StorageBackend['readArchive']>>
      >,
      commitOnBackend: (
        input: Parameters<
          NonNullable<import('../types.js').StorageBackend['commitArchiveRevision']>
        >[0],
      ) => Promise<
        Awaited<
          ReturnType<NonNullable<import('../types.js').StorageBackend['commitArchiveRevision']>>
        >
      >,
      pruneOnBackend: (
        input: PruneArchivedMessagesInput,
      ) => Promise<PruneArchivedMessagesResult | undefined>,
      pinnedTargetId: string | undefined,
    ): Promise<SyncSessionOutcome> => {
      const expectedRevision = existing?.revision ?? 0;

      // 2. Object storage lease: verify attachments, upload candidate object, verify checksum.
      if (existing && existing.revision > 0 && existing.destinationId) {
        this.sessionDestinations.set(scopedKey, existing.destinationId);
      }
      const expectedDestinationId =
        existing && existing.revision > 0 && existing.destinationId
          ? existing.destinationId
          : this.sessionDestinations.get(scopedKey);
      const uploadPhase = await this.deps.destinationRouter.withDestination(
        scope,
        async (destination) => {
          // 1. Re-check session destination after `leaseDestination` (no await between check and set)
          //    and validate any existing attachment destination pins BEFORE sending any bytes.
          const existingSessionDest = this.sessionDestinations.get(scopedKey);
          if (existingSessionDest && existingSessionDest !== destination.destinationId) {
            throw new Error(
              `Archive destination mismatch for session '${sessionId}': expected '${existingSessionDest}', got '${destination.destinationId}'`,
            );
          }
          const sameDestManifest =
            existing && existing.destinationId === destination.destinationId
              ? existing.attachments
              : undefined;
          this.deps.attachmentSync.assertPinnedDestinations(
            scope,
            attachmentRefs,
            destination.destinationId,
            sameDestManifest,
          );
          // 2. Record this session's logical destination BEFORE the first attachment or session
          //    transfer so retries and subsequent event admissions inherit the exact same target.
          if (!existingSessionDest) {
            this.sessionDestinations.set(scopedKey, destination.destinationId);
          }

          // Reuse verified manifest attachment entries from the same destination before
          // requiring local bytes (supports continuation after ephemeral local cache wipe).
          const syncedAttachments = await this.deps.attachmentSync.syncReferences(
            scope,
            attachmentRefs,
            destination,
            {
              existingManifestAttachments: sameDestManifest,
              signal,
            },
          );

          // Skip redundant uploads only when the file digest, path, destination, AND every
          // verified attachment identity/key/version/digest are unchanged. When SQL pruning
          // will run on this unchanged pass, first verify that the committed remote object
          // still exists and matches its expected checksum — if missing or damaged, fall
          // through to upload a fresh verified revision before pruning any SQL rows.
          if (
            existing &&
            existing.status === 'committed' &&
            existing.sha256 === sha256 &&
            existing.relativePath === relativePath &&
            existing.destinationId === destination.destinationId &&
            existing.coveredSeq >= coveredSeq &&
            attachmentsManifestEqual(existing.attachments, syncedAttachments)
          ) {
            const needsCleanup = Boolean(
              this.deps.pruneArchivedMessages &&
                (forcePrune ||
                  existing.cleanupWatermark == null ||
                  existing.cleanupWatermark < existing.coveredSeq),
            );
            if (!needsCleanup) {
              return {
                unchanged: true as const,
                revision: existing.revision,
                shouldPrune: false,
              };
            }
            const remoteVerified = await verifyStoredObjectChecksum(destination.transport, {
              key: existing.objectKey,
              versionId: existing.objectVersion ?? undefined,
              expectedSha256: existing.sha256,
              expectedSizeBytes: existing.sizeBytes,
              signal,
            });
            if (remoteVerified.verified) {
              return {
                unchanged: true as const,
                revision: existing.revision,
                shouldPrune: true,
              };
            }
          }

          // Use a unique candidate object key per revision so failed CAS never clobbers committed objects.
          const candidateKey = joinObjectKey(
            destination.prefix,
            'sessions',
            encodeURIComponent(archiveScope || 'default'),
            encodeURIComponent(sessionId),
            `rev-${expectedRevision + 1}-${randomUUID()}`,
            relativePath,
          );

          const put = await destination.transport.putObject({
            key: candidateKey,
            body: bytes,
            contentType: 'application/octet-stream',
            sha256,
            signal,
          });

          // Require backend-validated SHA-256 or full readback checksum verification before CAS.
          const verified = await verifyStoredObjectChecksum(destination.transport, {
            key: candidateKey,
            versionId: put.versionId,
            expectedSha256: sha256,
            expectedSizeBytes: bytes.byteLength,
            putSha256: put.sha256,
            signal,
          });
          if (!verified.verified) {
            throw new Error(
              `Uploaded archive object failed checksum verification: '${candidateKey}'`,
            );
          }

          return {
            unchanged: false as const,
            destinationId: destination.destinationId,
            candidateKey,
            objectVersion: verified.versionId ?? put.versionId,
            syncedAttachments,
          };
        },
        // Pin logical destination across updates AND first-revision retries (allowing fresh credentials for the same destination).
        expectedDestinationId ? { expectedDestinationId } : undefined,
      );

      const runPrune = async (targetRevision: number, targetCoveredSeq: number) => {
        const pruneRes = await pruneOnBackend({
          scope: archiveScope,
          sessionId,
          expectedRevision: targetRevision,
          coveredSeq: targetCoveredSeq,
          pruneActiveBeforeCheckpoint: latestCompactionCheckpoint,
          verifiedMessageEvents,
          verifiedToolResults,
          verifiedCompactionCheckpoints,
        });
        if (
          pruneRes?.skippedReason === 'checkpoint-missing' ||
          pruneRes?.skippedReason === 'archive-in-progress'
        ) {
          // Only queue cross-lease deferred cleanup retry when database identity can be pinned
          // across leases (fixed backend or dynamic lease with a stable `targetId`).
          if (!this.deps.backendRouter.isDynamic || pinnedTargetId) {
            this.failedSyncs.set(scopedKey, {
              scope,
              sessionId,
              localScopeVerified,
              provenance: 'native',
              forcePrune: true,
              expectedTargetId: pinnedTargetId,
              pruneOnly: true,
              error: undefined,
              unreported: false,
            });
          }
        } else if (this.failedSyncs.get(scopedKey)?.pruneOnly) {
          this.failedSyncs.delete(scopedKey);
        }
      };

      if (uploadPhase.unchanged) {
        if (uploadPhase.shouldPrune && existing) {
          await runPrune(existing.revision, existing.coveredSeq);
        }
        return { status: 'unchanged', revision: uploadPhase.revision };
      }

      const commit = await commitOnBackend({
        scope: archiveScope,
        sessionId,
        expectedRevision,
        destinationId: uploadPhase.destinationId,
        objectKey: uploadPhase.candidateKey,
        objectVersion: uploadPhase.objectVersion,
        relativePath,
        sha256,
        sizeBytes: bytes.byteLength,
        coveredSeq,
        formatGeneration: stableSnapshot.formatStatus ?? 'current',
        attachments: uploadPhase.syncedAttachments,
        provenance: effectiveProvenance,
      });

      if (!commit.committed) {
        return { status: 'conflict' };
      }

      this.deps.localOwnership?.confirm(sessionId, scope);
      this.deps.pendingSqlSeedProvenance?.delete(scopedKey);
      if (this.deps.pruneArchivedMessages) {
        await runPrune(commit.revision, coveredSeq);
      }
      return {
        status: 'committed',
        revision: commit.revision,
        objectKey: uploadPhase.candidateKey,
      };
    };

    // 1. Read existing manifest. Only split read and commit into separate SQL leases when we
    //    have a stable database identity (fixed backend or dynamic lease with `targetId`);
    //    otherwise keep the upload + CAS + pruning tied to the original leased backend so a dynamic
    //    resolver without `targetId` can never reroute the commit or cleanup to another database.
    const readPhase = await this.deps.backendRouter.withBackend(
      scope,
      async (backend, targetId) => {
        onTargetResolved?.(targetId);
        if (!backend.readArchive || !backend.commitArchiveRevision) {
          throw new Error('Storage backend does not support archive manifest operations');
        }
        const existing = await backend.readArchive(archiveScope, sessionId);
        // Never replace a verified archive with a shorter / partial local log.
        if (existing && existing.revision > 0 && coveredSeq < existing.coveredSeq) {
          const reason = `Local session log (seq ${coveredSeq}) is behind committed archive (seq ${existing.coveredSeq})`;
          await backend.recordArchiveBlocked?.(archiveScope, sessionId, reason);
          return { done: { status: 'blocked', reason } as SyncSessionOutcome };
        }
        if (this.deps.backendRouter.isDynamic && !targetId) {
          const outcome = await runUploadAndCommit(
            existing,
            (input) => backend.commitArchiveRevision!(input),
            (input) => backend.pruneArchivedMessages?.(input) ?? Promise.resolve(undefined),
            undefined,
          );
          return { done: outcome };
        }
        return { existing, targetId };
      },
      expectedTargetId ? { expectedTargetId } : undefined,
    );

    if ('done' in readPhase && readPhase.done !== undefined) {
      return readPhase.done;
    }

    const { existing, targetId } = readPhase;
    // 3. Short SQL lease pinned to the read target: publish the new revision via scalar CAS
    //    and, if enabled, run bounded cleanup on the exact same logical database target.
    return runUploadAndCommit(
      existing,
      (input) =>
        this.deps.backendRouter.withBackend(
          scope,
          async (backend) => {
            if (!backend.commitArchiveRevision) {
              throw new Error('Storage backend does not support archive manifest operations');
            }
            return backend.commitArchiveRevision(input);
          },
          targetId ? { expectedTargetId: targetId } : undefined,
        ),
      (input) =>
        this.deps.backendRouter.withBackend(
          scope,
          async (backend) => backend.pruneArchivedMessages?.(input),
          targetId ? { expectedTargetId: targetId } : undefined,
        ),
      targetId,
    );
  }

  private async inspectNativeEvents(
    persistence: SessionPersistence,
    sessionId: string,
    signal?: AbortSignal,
  ): Promise<{
    coveredSeq: number;
    latestCompactionCheckpoint: VerifiedCompactionCheckpoint | null;
    verifiedMessageEvents: Array<{ readonly id: string; readonly seq: number }>;
    verifiedToolResults: VerifiedToolResult[];
    verifiedCompactionCheckpoints: VerifiedCompactionCheckpoint[];
    attachmentRefs: TypedAttachmentRef[];
  }> {
    const handle = await persistence.open(sessionId as any, 'read', { signal });
    try {
      const read = await handle.read(0, undefined, { signal });
      const events = read.events;
      let coveredSeq = -1;
      let latestCompactionCheckpoint: VerifiedCompactionCheckpoint | null = null;
      const verifiedMessageEvents: Array<{ readonly id: string; readonly seq: number }> = [];
      const verifiedToolResults: VerifiedToolResult[] = [];
      const verifiedCompactionCheckpoints: VerifiedCompactionCheckpoint[] = [];
      for (const rawEvent of events) {
        const event = rawEvent as any;
        if (typeof event.seq === 'number') {
          if (event.seq > coveredSeq) coveredSeq = event.seq;
          if (event.type === 'user/message' && typeof event.data?.id === 'string') {
            verifiedMessageEvents.push({ id: event.data.id, seq: event.seq });
          } else if (
            event.type === 'assistant/message' &&
            typeof event.data?.message?.id === 'string'
          ) {
            verifiedMessageEvents.push({ id: event.data.message.id, seq: event.seq });
          } else if (
            event.type === 'compaction/end' &&
            event.data?.error === undefined &&
            typeof event.data?.compactionId === 'string' &&
            event.data.compactionId.length > 0
          ) {
            const checkpoint: VerifiedCompactionCheckpoint = {
              compactionId: event.data.compactionId,
              seq: event.seq,
            };
            verifiedCompactionCheckpoints.push(checkpoint);
            if (latestCompactionCheckpoint === null || event.seq > latestCompactionCheckpoint.seq) {
              latestCompactionCheckpoint = checkpoint;
            }
          } else if (event.type === 'tool/result') {
            const projected = projectToolResultPayload(event);
            if (projected) verifiedToolResults.push(projected);
          }
        }
      }
      return {
        coveredSeq,
        latestCompactionCheckpoint,
        verifiedMessageEvents,
        verifiedToolResults,
        verifiedCompactionCheckpoints,
        attachmentRefs: collectAttachmentRefs(events),
      };
    } finally {
      await handle.close();
    }
  }

  private async recordBlocked(
    scope: StorageScope | undefined,
    archiveScope: string,
    sessionId: string,
    reason: string,
  ): Promise<void> {
    try {
      await this.deps.backendRouter.withBackend(scope, async (backend) => {
        await backend.recordArchiveBlocked?.(archiveScope, sessionId, reason);
      });
    } catch (error) {
      console.error('[dsh-storage] failed to record blocked archive state:', error);
    }
  }
}
