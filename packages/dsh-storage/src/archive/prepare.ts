/**
 * Cold session preparation and verified whole-file restoration before a writer opens.
 *
 * Implements the Section 4 state table from Issue #136:
 * - Valid live or local session -> reuse locally with zero downloads.
 * - Local miss with committed archive -> whole-file download, SHA-256 verification,
 *   atomic installation (only if no live writer appeared), and native DSH reopen check.
 * - Proven new session -> allow native creation.
 * - Confirmed never archived with SQL history -> allow initial reconstruction via
 *   `withSessionSource` ONLY when complete, uncompacted, and verified against trusted records.
 * - Unknown archive status or transient download failure -> brief retry, then retryable error.
 * - Confirmed gap -> preserve readable data and refuse writes/pruning.
 */

/* eslint-disable @typescript-eslint/no-explicit-any */

import { unlink } from 'node:fs/promises';
import { isAbsolute, relative, resolve } from 'node:path';
import type { SessionEvent, SessionHeader } from '@deepseek-ai/dsh-session';
import type { SessionPersistence } from '@deepseek-ai/dsh-session-persistence';
import { type BackendRouter, scopedSessionKey } from '../backend-router.js';
import { withSessionSource } from '../persistence.js';
import type { SessionArchiveRecord, StorageScope } from '../types.js';
import { atomicWriteFile, sha256Hex } from './attachments.js';
import type { ArchiveDestinationRouter } from './transport.js';

export interface SqlReconstructionCandidate {
  readonly header: SessionHeader;
  readonly events: readonly SessionEvent[];
  /**
   * True only when the caller has verified message IDs, order, tool results, and
   * attachment references from the first message through the last acknowledged write,
   * with no missing writes, pruned rows, or summary-only compaction gaps.
   */
  readonly verifiedComplete: boolean;
  readonly gapReason?: string;
}

export interface PrepareSessionOptions {
  readonly scope?: StorageScope;
  /** Optional parent session ID to verify child ownership before restoring/continuing. */
  readonly expectedParentSessionId?: string;
  /** Optional SQL seed loader invoked only when confirmed never archived and locally absent. */
  readonly loadUnarchivedSqlSeed?: () => Promise<SqlReconstructionCandidate | undefined>;
  /** Number of retries for transient archive download failures (default 1). */
  readonly maxDownloadRetries?: number;
  readonly signal?: AbortSignal;
}

export type PrepareSessionResult =
  | { readonly state: 'local-ready'; readonly archive: SessionArchiveRecord | null }
  | { readonly state: 'restored-from-archive'; readonly archive: SessionArchiveRecord }
  | { readonly state: 'new-session' }
  | { readonly state: 'reconstructed-from-sql' }
  | { readonly state: 'gap'; readonly reason: string };

/** Resolve an archive relative path strictly inside `persistenceRoot`, rejecting traversal. */
function resolveInstallPath(persistenceRoot: string, relativePath: string): string {
  const absRoot = resolve(persistenceRoot);
  const target = resolve(absRoot, relativePath);
  const rel = relative(absRoot, target);
  if (!rel || rel.startsWith('..') || isAbsolute(rel)) {
    throw new Error(`Archive relativePath escapes persistence root: '${relativePath}'`);
  }
  return target;
}

export class SessionPreparer {
  /** Coalesce concurrent preparations per `(scope, sessionId)`. */
  private readonly inFlight = new Map<string, Promise<PrepareSessionResult>>();

  constructor(
    private readonly deps: {
      readonly backendRouter: BackendRouter;
      readonly destinationRouter: ArchiveDestinationRouter;
      readonly getPersistence: () => SessionPersistence | undefined;
      readonly persistenceRoot?: string;
    },
  ) {}

  prepareSession(
    sessionId: string,
    options?: PrepareSessionOptions,
  ): Promise<PrepareSessionResult> {
    const key = scopedSessionKey(options?.scope, sessionId);
    const existing = this.inFlight.get(key);
    if (existing) return existing;

    const work = this.runPrepare(sessionId, options).finally(() => {
      if (this.inFlight.get(key) === work) this.inFlight.delete(key);
    });
    this.inFlight.set(key, work);
    return work;
  }

  private async runPrepare(
    sessionId: string,
    options?: PrepareSessionOptions,
  ): Promise<PrepareSessionResult> {
    const persistence = this.deps.getPersistence();
    if (!persistence) {
      throw new Error('SessionPersistence service is not available');
    }

    const scope = options?.scope;
    const archiveScope = scope ?? '';
    const signal = options?.signal;
    signal?.throwIfAborted();

    // 1. Check local persistence first — warm/local hits never download from object storage.
    const localBefore = await persistence.stat(sessionId as any, { signal });

    // Query scoped SQL for archive manifest + session row (fail closed if archive status is unknown).
    const { archive, sessionRow } = await this.deps.backendRouter.withBackend(
      scope,
      async (backend) => {
        if (!backend.readArchive) {
          throw new Error('Storage backend does not support archive manifest reads');
        }
        const [foundArchive, foundSession] = await Promise.all([
          backend.readArchive(archiveScope, sessionId),
          backend.readSession?.(sessionId) ?? Promise.resolve(null),
        ]);
        return { archive: foundArchive, sessionRow: foundSession };
      },
    );

    // Verify child-parent ownership if caller specified an expected parent session.
    if (options?.expectedParentSessionId !== undefined) {
      const storedParent = sessionRow?.metadata?.['dsh-storage:parentSessionId'];
      const localParent = (localBefore?.header as any)?.parentSession;
      if (
        (typeof storedParent === 'string' && storedParent !== options.expectedParentSessionId) ||
        (typeof localParent === 'string' && localParent !== options.expectedParentSessionId)
      ) {
        throw new Error(
          `Child session '${sessionId}' parent mismatch: expected '${options.expectedParentSessionId}'`,
        );
      }
    }

    const hasCommittedArchive = Boolean(archive && archive.revision > 0 && archive.objectKey);

    if (localBefore) {
      // If a committed archive exists, check whether the local file is stale (behind archive.coveredSeq).
      let localStale = false;
      if (hasCommittedArchive && archive) {
        const localHandle = await persistence.open(sessionId as any, 'read', { signal });
        try {
          const read = await localHandle.read(0, undefined, { signal });
          const localMaxSeq = read.events.reduce(
            (max, ev) => (typeof ev.seq === 'number' && ev.seq > max ? ev.seq : max),
            -1,
          );
          if (localMaxSeq < archive.coveredSeq) {
            localStale = true;
          }
        } finally {
          await localHandle.close();
        }
      }
      if (!localStale) {
        // Valid, up-to-date local session exists: reuse it and never overwrite newer local state.
        return { state: 'local-ready', archive };
      }
    }

    // 2. Local miss (or stale cached local file) with a committed archive ->
    //    whole-file download, verify, atomic install, reopen & seq check.
    if (hasCommittedArchive && archive) {
      if (!this.deps.persistenceRoot) {
        throw new Error('persistenceRoot is required to install restored archive files locally');
      }

      const maxRetries = Math.max(0, options?.maxDownloadRetries ?? 1);
      let bytes: Uint8Array | undefined;
      let lastError: unknown;
      for (let attempt = 0; attempt <= maxRetries; attempt++) {
        signal?.throwIfAborted();
        try {
          bytes = await this.deps.destinationRouter.withDestination(
            scope,
            async (destination) => {
              const object = await destination.transport.getObject({
                key: archive.objectKey,
                versionId: archive.objectVersion ?? undefined,
                signal,
              });
              if (!object) {
                throw new Error(`Committed archive object not found: '${archive.objectKey}'`);
              }
              return object.body;
            },
            { expectedDestinationId: archive.destinationId },
          );
          break;
        } catch (error) {
          lastError = error;
        }
      }
      if (!bytes) {
        throw lastError ?? new Error('Failed to download committed archive');
      }

      const digest = sha256Hex(bytes);
      if (digest !== archive.sha256.toLowerCase()) {
        throw new Error(
          `Archive checksum mismatch for '${sessionId}': expected ${archive.sha256}, got ${digest}`,
        );
      }
      if (bytes.byteLength !== archive.sizeBytes) {
        throw new Error(
          `Archive byte length mismatch for '${sessionId}': expected ${archive.sizeBytes}, got ${bytes.byteLength}`,
        );
      }

      // Recheck right before installation when recovering a local miss so a late download
      // never overwrites a live writer that started concurrently.
      if (!localBefore) {
        const racedLocal = await persistence.stat(sessionId as any, { signal });
        if (racedLocal) {
          return { state: 'local-ready', archive };
        }
      }

      const targetPath = resolveInstallPath(this.deps.persistenceRoot, archive.relativePath);
      await atomicWriteFile(targetPath, bytes);

      // Reopen through DSH to verify the installed artifact, events, coveredSeq, and parent ownership.
      try {
        const handle = await persistence.open(sessionId as any, 'read', { signal });
        try {
          const read = await handle.read(0, undefined, { signal });
          const restoredMaxSeq = read.events.reduce(
            (max, ev) => (typeof ev.seq === 'number' && ev.seq > max ? ev.seq : max),
            -1,
          );
          if (restoredMaxSeq < archive.coveredSeq) {
            throw new Error(
              `Restored archive log for '${sessionId}' only reaches seq ${restoredMaxSeq}, expected >= ${archive.coveredSeq}`,
            );
          }
          if (
            options?.expectedParentSessionId !== undefined &&
            (handle.header as any)?.parentSession !== options.expectedParentSessionId
          ) {
            throw new Error(
              `Restored child session '${sessionId}' parent mismatch: expected '${options.expectedParentSessionId}'`,
            );
          }
        } finally {
          await handle.close();
        }
      } catch (error) {
        // Never leave an unverified or corrupt file on disk after failed reopen check.
        await unlink(targetPath).catch(() => {});
        throw error;
      }

      return { state: 'restored-from-archive', archive };
    }

    if (archive && archive.status === 'blocked') {
      return {
        state: 'gap',
        reason: archive.blockedReason ?? 'Session archive is in blocked state',
      };
    }

    // 3. Confirmed never archived (`archive === null`) and local miss.
    if (!sessionRow && !options?.loadUnarchivedSqlSeed) {
      return { state: 'new-session' };
    }

    if (!options?.loadUnarchivedSqlSeed) {
      return {
        state: 'gap',
        reason:
          'SQL history exists without an archive and no verified SQL reconstruction loader was supplied',
      };
    }

    const candidate = await options.loadUnarchivedSqlSeed();
    if (!candidate) {
      return sessionRow
        ? {
            state: 'gap',
            reason: 'SQL session row exists but reconstruction returned no complete log',
          }
        : { state: 'new-session' };
    }

    if (!candidate.verifiedComplete) {
      return {
        state: 'gap',
        reason:
          candidate.gapReason ??
          'SQL projection is incomplete or compacted; refusing reconstruction',
      };
    }

    // Reconstruct through native dsh-storage/persistence + withSessionSource and verify via reopen.
    await withSessionSource(
      sessionId as any,
      async () => ({ header: candidate.header, events: candidate.events }),
      () => persistence.stat(sessionId as any, { signal }),
    );

    const verifyHandle = await persistence.open(sessionId as any, 'read', { signal });
    try {
      const read = await verifyHandle.read(0, undefined, { signal });
      if (read.events.length !== candidate.events.length) {
        return {
          state: 'gap',
          reason: `Reconstructed event count mismatch: expected ${candidate.events.length}, got ${read.events.length}`,
        };
      }
    } finally {
      await verifyHandle.close();
    }

    return { state: 'reconstructed-from-sql' };
  }
}
