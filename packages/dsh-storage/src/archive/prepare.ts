/**
 * Cold session preparation and verified whole-file restoration before a writer opens.
 *
 * Implements the Section 4 state table from Issue #136:
 * - Valid live or local session -> reuse locally with zero downloads (only when it
 *   belongs to the same scope and meets both archive and trusted write continuity).
 * - Local miss (or stale local file) with committed archive -> whole-file download,
 *   SHA-256 verification, pre-install revision/manifest recheck, backup-preserving
 *   atomic installation, and native DSH reopen verification.
 * - Proven new session -> requires explicit host attestation (`isKnownNewSession`),
 *   never inferred from absent best-effort SQL mirror rows alone.
 * - Confirmed never archived with SQL history -> dynamically loads `../persistence.js`
 *   and allows initial reconstruction via `withSessionSource` ONLY when complete,
 *   uncompacted, and verified event-by-event on reopen (quarantining failed imports
 *   and recording `sql-seed` provenance for the first sync).
 */

/* eslint-disable @typescript-eslint/no-explicit-any */

import { readFile, unlink } from 'node:fs/promises';
import { isAbsolute, relative, resolve } from 'node:path';
import type { SessionEvent, SessionHeader } from '@deepseek-ai/dsh-session';
import type {
  SessionPersistence,
  SessionPersistenceSnapshot,
} from '@deepseek-ai/dsh-session-persistence';
import { type BackendRouter, scopedSessionKey } from '../backend-router.js';
import type { SessionArchiveRecord, StorageScope } from '../types.js';
import { atomicWriteFile, extractAttachmentRefsFromEvent, sha256Hex } from './attachments.js';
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
  /**
   * Trusted write boundary supplied by the host (highest acknowledged event seq).
   * If neither local nor archived data reaches `expectedMinSeq`, preparation returns
   * `{ state: 'gap' }` rather than resuming with silent data loss.
   */
  readonly expectedMinSeq?: number;
  /**
   * Explicit host attestation that this session is brand new with no prior acknowledged writes.
   * Absent best-effort SQL mirror rows alone cannot prove a new session.
   */
  readonly isKnownNewSession?: boolean;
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

interface SharedPrepareOutcome {
  readonly result: PrepareSessionResult;
  readonly verifiedParent?: string;
  readonly maxSeq: number;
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

function eventFingerprint(event: any): string {
  const type = String(event?.type ?? '');
  const seq = Number(event?.seq ?? -1);
  const msgId =
    type === 'user/message'
      ? event?.data?.id
      : type === 'assistant/message'
        ? event?.data?.message?.id
        : type === 'tool/result'
          ? (event?.data?.message?.toolCallId ?? event?.data?.message?.source?.callId)
          : undefined;
  const attachmentIds = extractAttachmentRefsFromEvent(event)
    .map((r) => `${r.kind}:${r.ref.attachmentId}`)
    .join(',');
  return `${seq}|${type}|${msgId ?? ''}|${attachmentIds}`;
}

function verifyTranscriptMatchesSeed(
  reopened: readonly SessionEvent[],
  expected: readonly SessionEvent[],
): string | null {
  if (reopened.length !== expected.length) {
    return `Reconstructed event count mismatch: expected ${expected.length}, got ${reopened.length}`;
  }
  for (let i = 0; i < expected.length; i++) {
    const actualFp = eventFingerprint(reopened[i]);
    const expectedFp = eventFingerprint(expected[i]);
    if (actualFp !== expectedFp) {
      return `Reconstructed transcript mismatch at index ${i}: expected '${expectedFp}', got '${actualFp}'`;
    }
  }
  return null;
}

export class SessionPreparer {
  /** Coalesce concurrent preparations per `(scope, sessionId)` while validating caller expectations individually. */
  private readonly inFlight = new Map<string, Promise<SharedPrepareOutcome>>();

  constructor(
    private readonly deps: {
      readonly backendRouter: BackendRouter;
      readonly destinationRouter: ArchiveDestinationRouter;
      readonly getPersistence: () => SessionPersistence | undefined;
      readonly persistenceRoot?: string;
      readonly localOwners?: Map<string, StorageScope>;
      readonly pendingSqlSeedProvenance?: Set<string>;
    },
  ) {}

  async prepareSession(
    sessionId: string,
    options?: PrepareSessionOptions,
  ): Promise<PrepareSessionResult> {
    const key = scopedSessionKey(options?.scope, sessionId);
    let shared = this.inFlight.get(key);
    if (!shared) {
      const work = this.runPrepare(sessionId, options).finally(() => {
        if (this.inFlight.get(key) === work) this.inFlight.delete(key);
      });
      this.inFlight.set(key, work);
      shared = work;
    }

    const outcome = await shared;

    // Validate caller-specific parent ownership independently for every caller (even coalesced ones).
    if (options?.expectedParentSessionId !== undefined && outcome.result.state !== 'gap') {
      if (outcome.verifiedParent !== options.expectedParentSessionId) {
        throw new Error(
          `Child session '${sessionId}' parent mismatch: expected '${options.expectedParentSessionId}', got '${outcome.verifiedParent ?? 'none'}'`,
        );
      }
    }

    // Validate caller-specific trusted write boundary independently for every caller.
    if (
      options?.expectedMinSeq !== undefined &&
      outcome.result.state !== 'gap' &&
      outcome.maxSeq < options.expectedMinSeq
    ) {
      return {
        state: 'gap',
        reason: `Prepared session '${sessionId}' reaches seq ${outcome.maxSeq}, behind trusted boundary seq ${options.expectedMinSeq}`,
      };
    }

    return outcome.result;
  }

  private assertLocalScopeOwnership(sessionId: string, scope: StorageScope | undefined): void {
    if (scope === undefined || !this.deps.localOwners) return;
    const owner = this.deps.localOwners.get(sessionId);
    if (owner !== undefined && owner !== scope) {
      throw new Error(
        `Local session '${sessionId}' belongs to a different storage scope; refusing cross-scope reuse`,
      );
    }
  }

  private async runPrepare(
    sessionId: string,
    options?: PrepareSessionOptions,
  ): Promise<SharedPrepareOutcome> {
    const persistence = this.deps.getPersistence();
    if (!persistence) {
      throw new Error('SessionPersistence service is not available');
    }

    const scope = options?.scope;
    const archiveScope = scope ?? '';
    const scopedKey = scopedSessionKey(scope, sessionId);
    const signal = options?.signal;
    signal?.throwIfAborted();

    this.assertLocalScopeOwnership(sessionId, scope);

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

    const sqlParent =
      typeof sessionRow?.metadata?.['dsh-storage:parentSessionId'] === 'string'
        ? (sessionRow.metadata['dsh-storage:parentSessionId'] as string)
        : undefined;
    const hasCommittedArchive = Boolean(archive && archive.revision > 0 && archive.objectKey);

    if (localBefore) {
      if (scope !== undefined) this.deps.localOwners?.set(sessionId, scope);
      const localHandle = await persistence.open(sessionId as any, 'read', { signal });
      let localMaxSeq = -1;
      let localParent: string | undefined;
      try {
        localParent =
          typeof (localHandle.header as any)?.parentSession === 'string'
            ? ((localHandle.header as any).parentSession as string)
            : undefined;
        const read = await localHandle.read(0, undefined, { signal });
        localMaxSeq = read.events.reduce(
          (max, ev) => (typeof ev.seq === 'number' && ev.seq > max ? ev.seq : max),
          -1,
        );
      } finally {
        await localHandle.close();
      }

      const verifiedParent = localParent ?? sqlParent;
      const isStaleBehindArchive = Boolean(
        hasCommittedArchive && archive && localMaxSeq < archive.coveredSeq,
      );

      if (!isStaleBehindArchive) {
        return {
          result: { state: 'local-ready', archive },
          verifiedParent,
          maxSeq: localMaxSeq,
        };
      }
    }

    // 2. Local miss (or stale local file) with a committed archive ->
    //    whole-file download, verify, pre-install recheck, backup-preserving install, reopen check.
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

      // Recheck manifest revision and local state right before installing so a late download
      // never overwrites a live writer or a newer revision.
      this.assertLocalScopeOwnership(sessionId, scope);
      const latestArchive = await this.deps.backendRouter.withBackend(scope, async (backend) =>
        backend.readArchive?.(archiveScope, sessionId),
      );
      if (!latestArchive || latestArchive.revision !== archive.revision) {
        throw new Error(
          `Archive manifest revision changed during restore for '${sessionId}' (expected ${archive.revision})`,
        );
      }

      const currentLocal = await persistence.stat(sessionId as any, { signal });
      if (!localBefore && currentLocal) {
        // A live writer materialized locally while we were downloading: reuse local, never overwrite.
        const handle = await persistence.open(sessionId as any, 'read', { signal });
        let currentMaxSeq = -1;
        let currentParent: string | undefined;
        try {
          currentParent =
            typeof (handle.header as any)?.parentSession === 'string'
              ? ((handle.header as any).parentSession as string)
              : undefined;
          const read = await handle.read(0, undefined, { signal });
          currentMaxSeq = read.events.reduce(
            (max, ev) => (typeof ev.seq === 'number' && ev.seq > max ? ev.seq : max),
            -1,
          );
        } finally {
          await handle.close();
        }
        return {
          result: { state: 'local-ready', archive },
          verifiedParent: currentParent ?? sqlParent,
          maxSeq: currentMaxSeq,
        };
      }
      if (
        localBefore &&
        (!currentLocal ||
          !revisionsEqual(localBefore.revision, currentLocal.revision) ||
          localBefore.sizeBytes !== currentLocal.sizeBytes)
      ) {
        throw new Error(
          `Local session '${sessionId}' changed during archive download; aborting replacement`,
        );
      }

      const targetPath = resolveInstallPath(this.deps.persistenceRoot, archive.relativePath);
      const previousBackup =
        localBefore && currentLocal?.location?.path === targetPath
          ? new Uint8Array(await readFile(targetPath))
          : undefined;

      await atomicWriteFile(targetPath, bytes);

      // Reopen through DSH to verify the installed artifact, events, and coveredSeq.
      let restoredMaxSeq = -1;
      let restoredParent: string | undefined;
      try {
        const handle = await persistence.open(sessionId as any, 'read', { signal });
        try {
          restoredParent =
            typeof (handle.header as any)?.parentSession === 'string'
              ? ((handle.header as any).parentSession as string)
              : undefined;
          const read = await handle.read(0, undefined, { signal });
          restoredMaxSeq = read.events.reduce(
            (max, ev) => (typeof ev.seq === 'number' && ev.seq > max ? ev.seq : max),
            -1,
          );
          if (restoredMaxSeq < archive.coveredSeq) {
            throw new Error(
              `Restored archive log for '${sessionId}' only reaches seq ${restoredMaxSeq}, expected >= ${archive.coveredSeq}`,
            );
          }
        } finally {
          await handle.close();
        }
      } catch (error) {
        // Restore prior local file if one existed; otherwise unlink the unverified file.
        if (previousBackup) {
          await atomicWriteFile(targetPath, previousBackup).catch(() => {});
        } else {
          await unlink(targetPath).catch(() => {});
        }
        throw error;
      }

      if (scope !== undefined) this.deps.localOwners?.set(sessionId, scope);
      return {
        result: { state: 'restored-from-archive', archive },
        verifiedParent: restoredParent ?? sqlParent,
        maxSeq: restoredMaxSeq,
      };
    }

    if (archive && archive.status === 'blocked') {
      return {
        result: {
          state: 'gap',
          reason: archive.blockedReason ?? 'Session archive is in blocked state',
        },
        verifiedParent: sqlParent,
        maxSeq: -1,
      };
    }

    // 3. Confirmed never archived (`archive === null`) and local miss.
    if (options?.loadUnarchivedSqlSeed) {
      const candidate = await options.loadUnarchivedSqlSeed();
      if (!candidate) {
        if (options.isKnownNewSession && !sessionRow) {
          return { result: { state: 'new-session' }, verifiedParent: sqlParent, maxSeq: -1 };
        }
        return {
          result: {
            state: 'gap',
            reason:
              'Confirmed unarchived session has no verified SQL seed and no new-session attestation',
          },
          verifiedParent: sqlParent,
          maxSeq: -1,
        };
      }

      if (!candidate.verifiedComplete) {
        return {
          result: {
            state: 'gap',
            reason:
              candidate.gapReason ??
              'SQL projection is incomplete or compacted; refusing reconstruction',
          },
          verifiedParent:
            typeof (candidate.header as any)?.parentSession === 'string'
              ? ((candidate.header as any).parentSession as string)
              : sqlParent,
          maxSeq: -1,
        };
      }

      // Lazy-load `../persistence.js` so SQL-only installations without optional persistence peers
      // never fail when importing `@amaster.ai/dsh-storage`.
      const { withSessionSource } = await import('../persistence.js');
      await withSessionSource(
        sessionId as any,
        async () => ({ header: candidate.header, events: candidate.events }),
        () => persistence.stat(sessionId as any, { signal }),
      );

      // Reopen and verify transcript fidelity; quarantine (remove) failed imports so retries
      // never treat a broken seed as `local-ready`.
      const importedStat = await persistence.stat(sessionId as any, { signal });
      let seedMaxSeq = -1;
      let seedParent: string | undefined;
      try {
        const verifyHandle = await persistence.open(sessionId as any, 'read', { signal });
        try {
          seedParent =
            typeof (verifyHandle.header as any)?.parentSession === 'string'
              ? ((verifyHandle.header as any).parentSession as string)
              : undefined;
          const read = await verifyHandle.read(0, undefined, { signal });
          const mismatch = verifyTranscriptMatchesSeed(read.events, candidate.events);
          if (mismatch) {
            if (importedStat?.location?.path) {
              await unlink(importedStat.location.path).catch(() => {});
            }
            return {
              result: { state: 'gap', reason: mismatch },
              verifiedParent: seedParent ?? sqlParent,
              maxSeq: -1,
            };
          }
          seedMaxSeq = read.events.reduce(
            (max, ev) => (typeof ev.seq === 'number' && ev.seq > max ? ev.seq : max),
            -1,
          );
        } finally {
          await verifyHandle.close();
        }
      } catch (error) {
        if (importedStat?.location?.path) {
          await unlink(importedStat.location.path).catch(() => {});
        }
        throw error;
      }

      if (scope !== undefined) this.deps.localOwners?.set(sessionId, scope);
      this.deps.pendingSqlSeedProvenance?.add(scopedKey);
      return {
        result: { state: 'reconstructed-from-sql' },
        verifiedParent: seedParent ?? sqlParent,
        maxSeq: seedMaxSeq,
      };
    }

    // Absent best-effort SQL mirror rows alone cannot prove a new session; require explicit host attestation.
    if (options?.isKnownNewSession === true && !sessionRow) {
      if (scope !== undefined) this.deps.localOwners?.set(sessionId, scope);
      return {
        result: { state: 'new-session' },
        verifiedParent: options.expectedParentSessionId,
        maxSeq: -1,
      };
    }

    return {
      result: {
        state: 'gap',
        reason:
          'Session continuity cannot be established without a committed archive, verified SQL seed, or host new-session attestation',
      },
      verifiedParent: sqlParent,
      maxSeq: -1,
    };
  }
}
