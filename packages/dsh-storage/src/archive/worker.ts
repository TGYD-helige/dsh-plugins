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
 * - Keeps SQL pruning off (Delivery 2).
 */

/* eslint-disable @typescript-eslint/no-explicit-any */

import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { basename, isAbsolute, relative, resolve } from 'node:path';
import type {
  SessionPersistence,
  SessionPersistenceSnapshot,
} from '@deepseek-ai/dsh-session-persistence';
import { type BackendRouter, normalizeScope, scopedSessionKey } from '../backend-router.js';
import type { ArchivedAttachmentEntry, StorageScope } from '../types.js';
import {
  type AttachmentSyncManager,
  extractAttachmentRefsFromEvent,
  sha256Hex,
  type TypedAttachmentRef,
} from './attachments.js';
import {
  type ArchiveDestinationRouter,
  joinObjectKey,
  type LocalSessionOwnership,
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
}

interface SyncSlot {
  inFlight?: Promise<SyncSessionOutcome>;
  rerun: boolean;
  pendingProvenance: 'native' | 'sql-seed';
  localScopeVerified: boolean;
  reportOnDrain: boolean;
  debounceTimer?: ReturnType<typeof setTimeout>;
  debounceResolvers: Array<{
    resolve: (outcome: SyncSessionOutcome) => void;
    reject: (error: unknown) => void;
  }>;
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

function revisionsEqual(
  a: SessionPersistenceSnapshot['revision'],
  b: SessionPersistenceSnapshot['revision'],
): boolean {
  if (a === b) return true;
  if (a && b && typeof (a as any).equals === 'function') {
    return Boolean((a as any).equals(b));
  }
  return String(a) === String(b);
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

async function raceAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return promise;
  signal.throwIfAborted();
  let onAbort: (() => void) | undefined;
  const aborted = new Promise<never>((_resolve, reject) => {
    onAbort = () => reject(signal.reason ?? new Error('Aborted'));
    signal.addEventListener('abort', onAbort, { once: true });
  });
  try {
    return await Promise.race([promise, aborted]);
  } finally {
    if (onAbort) signal.removeEventListener('abort', onAbort);
  }
}

export class SessionArchiveWorker {
  private readonly slots = new Map<string, SyncSlot>();
  /** Latest unresolved sync failure or non-committed outcome per `(scope, sessionId)` for `drain()`. */
  private readonly unreportedErrors = new Map<string, unknown>();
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
    },
  ) {}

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
    const slot = this.getOrCreateSlot(key);
    if (options?.provenance === 'sql-seed') slot.pendingProvenance = 'sql-seed';
    if (options?.localScopeVerified) slot.localScopeVerified = true;
    if (options?.reportOnDrain) slot.reportOnDrain = true;

    return new Promise<SyncSessionOutcome>((resolvePromise, rejectPromise) => {
      slot.debounceResolvers.push({ resolve: resolvePromise, reject: rejectPromise });
      if (slot.debounceTimer) return;
      slot.debounceTimer = setTimeout(() => {
        slot.debounceTimer = undefined;
        const waiters = slot.debounceResolvers.splice(0);
        const provenance = slot.pendingProvenance;
        slot.pendingProvenance = 'native';
        void this.requestSync(sessionId, { ...options, scope, provenance }).then(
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
        this.unreportedErrors.set(errKey, error);
      }
      throw error;
    }

    const key = scopedSessionKey(scope, sessionId);
    const slot = this.getOrCreateSlot(key);

    if (slot.debounceTimer) {
      clearTimeout(slot.debounceTimer);
      slot.debounceTimer = undefined;
    }
    const pendingWaiters = slot.debounceResolvers.splice(0);
    if (options?.provenance === 'sql-seed') slot.pendingProvenance = 'sql-seed';
    if (options?.localScopeVerified) slot.localScopeVerified = true;
    if (options?.reportOnDrain) slot.reportOnDrain = true;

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

  /** Flush every debounced and in-flight sync job (plus event-driven attachment uploads) and report any failures. */
  async drain(): Promise<void> {
    const failures: unknown[] = [];
    const seenFailureKeys = new Set<string>();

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
          const { scope, sessionId } = parseScopedKey(key);
          const promise = this.requestSync(sessionId, {
            scope,
            localScopeVerified: slot.localScopeVerified,
            reportOnDrain: true,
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

      const [syncResults, uploadResult] = await Promise.all([
        Promise.allSettled(syncTasks.map((t) => t.promise)),
        this.deps.attachmentSync.drainUploads().then(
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
        if (result.status === 'rejected' && !this.unreportedErrors.has(task.key)) {
          failures.push(result.reason);
          seenFailureKeys.add(task.key);
        }
      }

      if (uploadResult.status === 'rejected') {
        failures.push(uploadResult.reason);
      }

      // Continue draining if new timers or sync passes arrived while awaiting the previous batch.
      const hasMoreWork = [...this.slots.values()].some((slot) =>
        Boolean(slot.debounceTimer || slot.inFlight),
      );
      if (!hasMoreWork) break;
    }

    for (const [key, err] of this.unreportedErrors.entries()) {
      if (!seenFailureKeys.has(key)) failures.push(err);
    }
    this.unreportedErrors.clear();

    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) {
      throw new AggregateError(failures, `Archive drain failed with ${failures.length} errors`);
    }
  }

  private getOrCreateSlot(key: string): SyncSlot {
    let slot = this.slots.get(key);
    if (!slot) {
      slot = {
        rerun: false,
        pendingProvenance: 'native',
        localScopeVerified: false,
        reportOnDrain: false,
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
          try {
            const outcome = await this.executeOnce(
              sessionId,
              scope,
              provenance,
              slot.localScopeVerified,
            );
            if (outcome.status === 'committed' || outcome.status === 'unchanged') {
              this.unreportedErrors.delete(key);
            } else {
              if (provenance === 'sql-seed') slot.pendingProvenance = 'sql-seed';
              if (slot.reportOnDrain) {
                const detail =
                  outcome.status === 'blocked' ? `blocked (${outcome.reason})` : outcome.status;
                this.unreportedErrors.set(
                  key,
                  new Error(`Archive sync did not commit for ${key}: ${detail}`),
                );
              }
            }
            if (!slot.rerun) return outcome;
          } catch (error) {
            if (provenance === 'sql-seed') slot.pendingProvenance = 'sql-seed';
            if (slot.reportOnDrain) {
              this.unreportedErrors.set(key, error);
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

    return this.deps.backendRouter.withBackend(scope, async (backend) => {
      if (!backend.readArchive || !backend.commitArchiveRevision) {
        throw new Error('Storage backend does not support archive manifest operations');
      }

      const existing = await backend.readArchive(archiveScope, sessionId);
      // Never replace a verified archive with a shorter / partial local log.
      if (existing && existing.revision > 0 && coveredSeq < existing.coveredSeq) {
        const reason = `Local session log (seq ${coveredSeq}) is behind committed archive (seq ${existing.coveredSeq})`;
        await backend.recordArchiveBlocked?.(archiveScope, sessionId, reason);
        return { status: 'blocked', reason } satisfies SyncSessionOutcome;
      }
      const expectedRevision = existing?.revision ?? 0;

      return this.deps.destinationRouter.withDestination(
        scope,
        async (destination) => {
          // Reuse verified manifest attachment entries from the same destination before
          // requiring local bytes (supports continuation after ephemeral local cache wipe).
          const syncedAttachments = await this.deps.attachmentSync.syncReferences(
            scope,
            attachmentRefs,
            destination,
            {
              existingManifestAttachments:
                existing && existing.destinationId === destination.destinationId
                  ? existing.attachments
                  : undefined,
              signal,
            },
          );

          // Skip redundant uploads only when the file digest, path, destination, AND every
          // verified attachment identity/key/version/digest are unchanged.
          if (
            existing &&
            existing.status === 'committed' &&
            existing.sha256 === sha256 &&
            existing.relativePath === relativePath &&
            existing.destinationId === destination.destinationId &&
            existing.coveredSeq >= coveredSeq &&
            attachmentsManifestEqual(existing.attachments, syncedAttachments)
          ) {
            return {
              status: 'unchanged',
              revision: existing.revision,
            } satisfies SyncSessionOutcome;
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

          const commit = await backend.commitArchiveRevision!({
            scope: archiveScope,
            sessionId,
            expectedRevision,
            destinationId: destination.destinationId,
            objectKey: candidateKey,
            objectVersion: verified.versionId ?? put.versionId,
            relativePath,
            sha256,
            sizeBytes: bytes.byteLength,
            coveredSeq,
            formatGeneration: stableSnapshot.formatStatus ?? 'current',
            attachments: syncedAttachments,
            provenance: effectiveProvenance,
          });

          if (!commit.committed) {
            return { status: 'conflict' } satisfies SyncSessionOutcome;
          }

          this.deps.localOwnership?.confirm(sessionId, scope);
          this.deps.pendingSqlSeedProvenance?.delete(scopedKey);
          return {
            status: 'committed',
            revision: commit.revision,
            objectKey: candidateKey,
          } satisfies SyncSessionOutcome;
        },
        // Pin logical destination across updates only when a committed revision already exists.
        existing && existing.revision > 0 && existing.destinationId
          ? { expectedDestinationId: existing.destinationId }
          : undefined,
      );
    });
  }

  private async inspectNativeEvents(
    persistence: SessionPersistence,
    sessionId: string,
    signal?: AbortSignal,
  ): Promise<{ coveredSeq: number; attachmentRefs: TypedAttachmentRef[] }> {
    const handle = await persistence.open(sessionId as any, 'read', { signal });
    try {
      const read = await handle.read(0, undefined, { signal });
      const events = read.events;
      let coveredSeq = -1;
      const refs: TypedAttachmentRef[] = [];
      const seen = new Set<string>();
      for (const event of events) {
        if (typeof event.seq === 'number' && event.seq > coveredSeq) {
          coveredSeq = event.seq;
        }
        for (const item of extractAttachmentRefsFromEvent(event)) {
          const key = `${item.kind}:${item.ref.attachmentId}`;
          if (!seen.has(key)) {
            seen.add(key);
            refs.push(item);
          }
        }
      }
      return { coveredSeq, attachmentRefs: refs };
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

function parseScopedKey(key: string): { scope?: StorageScope; sessionId: string } {
  if (key.startsWith('fixed:')) {
    return { sessionId: key.slice('fixed:'.length) };
  }
  const [scope, sessionId] = JSON.parse(key.slice('scoped:'.length)) as [string, string];
  return { scope, sessionId };
}
