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
import type { SessionPersistence } from '@deepseek-ai/dsh-session-persistence';
import { type BackendRouter, normalizeScope, scopedSessionKey } from '../backend-router.js';
import type { SessionArchiveRecord, StorageScope } from '../types.js';
import {
  atomicWriteFile,
  collectAttachmentRefs,
  extractAttachmentRefsFromEvent,
  sha256Hex,
  type TypedAttachmentRef,
} from './attachments.js';
import {
  type ArchiveDestinationRouter,
  type LocalSessionOwnership,
  raceAbort,
  revisionsEqual,
} from './transport.js';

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
  /**
   * Set true when the host isolates `SessionPersistence` roots per scope so an existing
   * local file on restart is already proven to belong to `scope`.
   */
  readonly localScopeVerified?: boolean;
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
  readonly verifiedAttachments?: readonly TypedAttachmentRef[];
  readonly absentEverywhere?: boolean;
  readonly unarchivedMissingLocal?: boolean;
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
  private readonly inFlight = new Map<
    string,
    { promise: Promise<SharedPrepareOutcome>; localScopeVerified: boolean }
  >();

  constructor(
    private readonly deps: {
      readonly backendRouter: BackendRouter;
      readonly destinationRouter: ArchiveDestinationRouter;
      readonly getPersistence: () => SessionPersistence | undefined;
      readonly persistenceRoot?: string;
      readonly localOwnership?: LocalSessionOwnership;
      readonly pendingSqlSeedProvenance?: Set<string>;
      readonly sessionDestinations?: Map<string, string>;
      readonly onVerifiedAttachments?: (
        scope: StorageScope | undefined,
        sessionId: string,
        refs: readonly TypedAttachmentRef[],
      ) => void;
    },
  ) {}

  async prepareSession(
    sessionId: string,
    options?: PrepareSessionOptions,
  ): Promise<PrepareSessionResult> {
    // Reject pre-aborted callers before touching claims, slots, or starting work.
    options?.signal?.throwIfAborted();

    const needsScope = this.deps.backendRouter.isDynamic || this.deps.destinationRouter.isDynamic;
    const scope = needsScope ? normalizeScope(options?.scope) : options?.scope;
    if (needsScope && !scope) {
      throw new Error('Explicit storage scope is required for prepareSession in dynamic mode');
    }

    // Synchronous cross-scope and prepare/sync ownership claim BEFORE any await or slot creation.
    const releaseCallerClaim =
      this.deps.localOwnership?.claimInFlight(sessionId, scope, 'prepare') ?? (() => {});

    try {
      const key = scopedSessionKey(scope, sessionId);
      let entry = this.inFlight.get(key);
      const joinedExisting = Boolean(entry);
      if (!entry) {
        // Hold a separate claim for the shared background work so it remains protected even if
        // Caller 1 aborts early while `runPrepare` is still finishing.
        const releaseSharedClaim =
          this.deps.localOwnership?.claimInFlight(sessionId, scope, 'prepare') ?? (() => {});
        // Do not bind the shared work to Caller 1's AbortSignal; each caller races its own signal.
        const sharedOptions: PrepareSessionOptions = { ...options, scope, signal: undefined };
        const work = this.runPrepare(sessionId, sharedOptions).finally(() => {
          if (this.inFlight.get(key)?.promise === work) this.inFlight.delete(key);
          releaseSharedClaim();
        });
        entry = { promise: work, localScopeVerified: Boolean(options?.localScopeVerified) };
        this.inFlight.set(key, entry);
      }

      let outcome: SharedPrepareOutcome;
      try {
        outcome = await raceAbort(entry.promise, options?.signal);
      } catch (error) {
        // If this caller joined an unverified preparation that failed local ownership proof,
        // retry with this caller's own `localScopeVerified: true` attestation.
        if (
          joinedExisting &&
          !entry.localScopeVerified &&
          options?.localScopeVerified === true &&
          !options?.signal?.aborted &&
          error instanceof Error &&
          /ownership.*unproven/i.test(error.message)
        ) {
          return this.prepareSession(sessionId, options);
        }
        throw error;
      }

      // If this caller joined an earlier preparation that lacked a SQL seed loader and found no local
      // or archived session, run this caller's own SQL seed loader now that the shared slot settled.
      if (joinedExisting && outcome.unarchivedMissingLocal && options?.loadUnarchivedSqlSeed) {
        return this.prepareSession(sessionId, options);
      }

      // Validate caller-specific new-session attestation independently for every caller.
      let result = outcome.result;
      let verifiedParent = outcome.verifiedParent;
      let confirmNewSessionOwner = false;
      if (outcome.absentEverywhere) {
        if (options?.isKnownNewSession === true) {
          result = { state: 'new-session' };
          verifiedParent = options.expectedParentSessionId;
          confirmNewSessionOwner = true;
        } else {
          result = {
            state: 'gap',
            reason:
              'Session continuity cannot be established without a committed archive, verified SQL seed, or host new-session attestation',
          };
        }
      }

      // Validate caller-specific parent ownership independently for every caller (even coalesced ones).
      if (options?.expectedParentSessionId !== undefined && result.state !== 'gap') {
        if (verifiedParent !== options.expectedParentSessionId) {
          throw new Error(
            `Child session '${sessionId}' parent mismatch: expected '${options.expectedParentSessionId}', got '${verifiedParent ?? 'none'}'`,
          );
        }
      }

      // Validate caller-specific trusted write boundary independently for every caller.
      if (
        options?.expectedMinSeq !== undefined &&
        result.state !== 'gap' &&
        outcome.maxSeq < options.expectedMinSeq
      ) {
        return {
          state: 'gap',
          reason: `Prepared session '${sessionId}' reaches seq ${outcome.maxSeq}, behind trusted boundary seq ${options.expectedMinSeq}`,
        };
      }

      if (confirmNewSessionOwner) {
        this.deps.localOwnership?.confirm(sessionId, scope);
      }

      // Authorize verified historical attachments ONLY after caller-specific parent and continuity
      // checks have passed, so a rejected caller never gains attachment access.
      if (result.state !== 'gap' && outcome.verifiedAttachments?.length) {
        this.deps.onVerifiedAttachments?.(scope, sessionId, outcome.verifiedAttachments);
      }

      return result;
    } finally {
      releaseCallerClaim();
    }
  }

  /** Wait for all in-flight preparations to settle (used during plugin shutdown). */
  async drain(): Promise<void> {
    while (this.inFlight.size > 0) {
      await Promise.allSettled([...this.inFlight.values()].map((entry) => entry.promise));
    }
  }

  private assertLocalScopeOwnership(sessionId: string, scope: StorageScope | undefined): void {
    this.deps.localOwnership?.assertOwner(sessionId, scope);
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

    // Helper to download, verify SHA-256 + byte length, and recheck the manifest before install.
    const downloadAndRecheck = async (
      archiveToRestore: SessionArchiveRecord,
      recheckManifest: () => Promise<SessionArchiveRecord | null | undefined>,
    ): Promise<Uint8Array> => {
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
                key: archiveToRestore.objectKey,
                versionId: archiveToRestore.objectVersion ?? undefined,
                signal,
              });
              if (!object) {
                throw new Error(
                  `Committed archive object not found: '${archiveToRestore.objectKey}'`,
                );
              }
              return object.body;
            },
            { expectedDestinationId: archiveToRestore.destinationId },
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
      if (digest !== archiveToRestore.sha256.toLowerCase()) {
        throw new Error(
          `Archive checksum mismatch for '${sessionId}': expected ${archiveToRestore.sha256}, got ${digest}`,
        );
      }
      if (bytes.byteLength !== archiveToRestore.sizeBytes) {
        throw new Error(
          `Archive byte length mismatch for '${sessionId}': expected ${archiveToRestore.sizeBytes}, got ${bytes.byteLength}`,
        );
      }

      // Recheck manifest revision, target identity, and object digest right before installing
      // so a late download or mid-GET database reroute never installs mismatched bytes.
      this.assertLocalScopeOwnership(sessionId, scope);
      const latestArchive = await recheckManifest();
      if (
        !latestArchive ||
        latestArchive.revision !== archiveToRestore.revision ||
        latestArchive.destinationId !== archiveToRestore.destinationId ||
        latestArchive.objectKey !== archiveToRestore.objectKey ||
        latestArchive.sha256 !== archiveToRestore.sha256 ||
        latestArchive.sizeBytes !== archiveToRestore.sizeBytes
      ) {
        throw new Error(
          `Archive manifest changed during restore for '${sessionId}' (expected revision ${archiveToRestore.revision})`,
        );
      }
      return bytes;
    };

    const checkLocalReady = async (
      archive: SessionArchiveRecord | null,
      sqlParent: string | undefined,
      hasCommittedArchive: boolean,
    ): Promise<SharedPrepareOutcome | null> => {
      if (!localBefore) return null;
      // In scoped mode, a pre-existing local file whose ownership is not yet proven in this process
      // must be proven either by host scope isolation (`localScopeVerified`) or by matching the
      // committed archive's SHA-256 for this scope.
      if (
        scope !== undefined &&
        this.deps.localOwnership &&
        !this.deps.localOwnership.isConfirmed(sessionId, scope) &&
        !options?.localScopeVerified
      ) {
        let proven = false;
        if (hasCommittedArchive && archive && localBefore.location?.path) {
          const localBytes = new Uint8Array(await readFile(localBefore.location.path));
          if (sha256Hex(localBytes) === archive.sha256.toLowerCase()) {
            proven = true;
          }
        }
        if (!proven) {
          throw new Error(
            `Local session '${sessionId}' ownership for scope '${scope}' is unproven; refusing reuse on shared store`,
          );
        }
      }
      this.deps.localOwnership?.confirm(sessionId, scope);
      const localHandle = await persistence.open(sessionId as any, 'read', { signal });
      let localMaxSeq = -1;
      let localParent: string | undefined;
      let localAttachments: TypedAttachmentRef[] = [];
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
        localAttachments = collectAttachmentRefs(read.events);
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
          verifiedAttachments: localAttachments,
        };
      }
      return null;
    };

    // Query scoped SQL for archive manifest + session row (fail closed if archive status is unknown).
    // Match write-side lease semantics: only split read & pre-install recheck into two short SQL
    // leases when we have a stable database identity (fixed backend or dynamic lease with `targetId`);
    // when a dynamic resolver omits `targetId`, keep the original lease until manifest recheck finishes.
    const initialPhase = await this.deps.backendRouter.withBackend(
      scope,
      async (backend, resolvedTargetId) => {
        if (!backend.readArchive) {
          throw new Error('Storage backend does not support archive manifest reads');
        }
        const [archiveResult, sessionResult] = await Promise.allSettled([
          Promise.resolve().then(() => backend.readArchive!(archiveScope, sessionId)),
          Promise.resolve().then(() => backend.readSession?.(sessionId) ?? null),
        ]);
        if (archiveResult.status === 'rejected') {
          throw archiveResult.reason;
        }
        if (sessionResult.status === 'rejected') {
          throw sessionResult.reason;
        }
        const foundArchive = archiveResult.value;
        const foundSession = sessionResult.value;
        const sqlParent =
          typeof foundSession?.metadata?.['dsh-storage:parentSessionId'] === 'string'
            ? (foundSession.metadata['dsh-storage:parentSessionId'] as string)
            : undefined;
        const hasCommittedArchive = Boolean(
          foundArchive && foundArchive.revision > 0 && foundArchive.objectKey,
        );
        if (hasCommittedArchive && foundArchive?.destinationId) {
          this.deps.sessionDestinations?.set(scopedKey, foundArchive.destinationId);
        }

        if (this.deps.backendRouter.isDynamic && !resolvedTargetId) {
          const localOutcome = await checkLocalReady(foundArchive, sqlParent, hasCommittedArchive);
          if (localOutcome) {
            return {
              archive: foundArchive,
              sessionRow: foundSession,
              sqlParent,
              hasCommittedArchive,
              targetId: resolvedTargetId,
              localOutcome,
              verifiedBytes: undefined as Uint8Array | undefined,
            };
          }
          if (hasCommittedArchive && foundArchive) {
            const verifiedBytes = await downloadAndRecheck(foundArchive, () =>
              backend.readArchive!(archiveScope, sessionId),
            );
            return {
              archive: foundArchive,
              sessionRow: foundSession,
              sqlParent,
              hasCommittedArchive,
              targetId: resolvedTargetId,
              localOutcome: null as SharedPrepareOutcome | null,
              verifiedBytes,
            };
          }
        }

        return {
          archive: foundArchive,
          sessionRow: foundSession,
          sqlParent,
          hasCommittedArchive,
          targetId: resolvedTargetId,
          localOutcome: null as SharedPrepareOutcome | null,
          verifiedBytes: undefined as Uint8Array | undefined,
        };
      },
    );

    const { archive, sessionRow, sqlParent, hasCommittedArchive, targetId } = initialPhase;
    if (initialPhase.localOutcome) {
      return initialPhase.localOutcome;
    }

    if (initialPhase.verifiedBytes === undefined) {
      const localOutcome = await checkLocalReady(archive, sqlParent, hasCommittedArchive);
      if (localOutcome) return localOutcome;
    }

    // 2. Local miss (or stale local file) with a committed archive ->
    //    whole-file download, verify, pre-install recheck, backup-preserving install, reopen check.
    if (hasCommittedArchive && archive) {
      const bytes =
        initialPhase.verifiedBytes ??
        (await downloadAndRecheck(archive, () =>
          this.deps.backendRouter.withBackend(
            scope,
            async (backend) => backend.readArchive?.(archiveScope, sessionId),
            targetId ? { expectedTargetId: targetId } : undefined,
          ),
        ));

      const currentLocal = await persistence.stat(sessionId as any, { signal });
      if (!localBefore && currentLocal) {
        // A live writer materialized locally while we were downloading: preserve it, never overwrite,
        // but reject as a gap if it falls behind the committed archive's coveredSeq.
        const handle = await persistence.open(sessionId as any, 'read', { signal });
        let currentMaxSeq = -1;
        let currentParent: string | undefined;
        let currentAttachments: TypedAttachmentRef[] = [];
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
          currentAttachments = collectAttachmentRefs(read.events);
        } finally {
          await handle.close();
        }
        if (currentMaxSeq < archive.coveredSeq) {
          return {
            result: {
              state: 'gap',
              reason: `Concurrent local session '${sessionId}' (seq ${currentMaxSeq}) is behind committed archive (seq ${archive.coveredSeq})`,
            },
            verifiedParent: currentParent ?? sqlParent,
            maxSeq: currentMaxSeq,
          };
        }
        this.deps.localOwnership?.confirm(sessionId, scope);
        return {
          result: { state: 'local-ready', archive },
          verifiedParent: currentParent ?? sqlParent,
          maxSeq: currentMaxSeq,
          verifiedAttachments: currentAttachments,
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

      if (!this.deps.persistenceRoot) {
        throw new Error('persistenceRoot is required to install restored archive files locally');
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
      let restoredAttachments: TypedAttachmentRef[] = [];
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
          restoredAttachments = collectAttachmentRefs(read.events);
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

      this.deps.localOwnership?.confirm(sessionId, scope);
      return {
        result: { state: 'restored-from-archive', archive },
        verifiedParent: restoredParent ?? sqlParent,
        maxSeq: restoredMaxSeq,
        verifiedAttachments: restoredAttachments,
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
        return {
          result: {
            state: 'gap',
            reason:
              'Confirmed unarchived session has no verified SQL seed and no new-session attestation',
          },
          verifiedParent: sqlParent,
          maxSeq: -1,
          absentEverywhere: !sessionRow,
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
      let seedLoadedByUs = false;
      await withSessionSource(
        sessionId as any,
        async () => {
          seedLoadedByUs = true;
          return { header: candidate.header, events: candidate.events };
        },
        () => persistence.stat(sessionId as any, { signal }),
      );

      // If `importMissing` returned an existing file created by a concurrent writer without
      // invoking our loader, never unlink the writer's file.
      if (!seedLoadedByUs) {
        return {
          result: {
            state: 'gap',
            reason: `Concurrent local session '${sessionId}' appeared during SQL reconstruction`,
          },
          verifiedParent: sqlParent,
          maxSeq: -1,
        };
      }

      // Reopen and verify transcript fidelity; quarantine (remove) ONLY artifacts proven to be
      // created by this import with an unchanged revision.
      const importedStat = await persistence.stat(sessionId as any, { signal });
      const safeRemoveOurImport = async () => {
        if (!importedStat?.location?.path) return;
        const latest = await persistence.stat(sessionId as any, { signal }).catch(() => undefined);
        if (
          latest?.location?.path === importedStat.location.path &&
          revisionsEqual(importedStat.revision, latest.revision)
        ) {
          await unlink(importedStat.location.path).catch(() => {});
        }
      };

      let seedMaxSeq = -1;
      let seedParent: string | undefined;
      let seedAttachments: TypedAttachmentRef[] = [];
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
            await safeRemoveOurImport();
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
          seedAttachments = collectAttachmentRefs(read.events);
        } finally {
          await verifyHandle.close();
        }
      } catch (error) {
        await safeRemoveOurImport();
        throw error;
      }

      this.deps.localOwnership?.confirm(sessionId, scope);
      this.deps.pendingSqlSeedProvenance?.add(scopedKey);
      return {
        result: { state: 'reconstructed-from-sql' },
        verifiedParent: seedParent ?? sqlParent,
        maxSeq: seedMaxSeq,
        verifiedAttachments: seedAttachments,
      };
    }

    // Absent best-effort SQL mirror rows alone cannot prove a new session;
    // return `absentEverywhere: true` so each caller's own `isKnownNewSession` is checked individually.
    if (!sessionRow) {
      return {
        result: {
          state: 'gap',
          reason:
            'Session continuity cannot be established without a committed archive, verified SQL seed, or host new-session attestation',
        },
        verifiedParent: sqlParent,
        maxSeq: -1,
        absentEverywhere: true,
        unarchivedMissingLocal: true,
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
      unarchivedMissingLocal: true,
    };
  }
}
