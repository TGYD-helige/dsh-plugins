/**
 * Whole-file object storage transport contract and scoped destination routing.
 *
 * All transfers use whole-file `putObject`, `getObject`, and `headObject` calls —
 * no Range GETs or byte-offset indexing. Credentials never appear in manifests,
 * job payloads, or logs.
 */

import { createHash } from 'node:crypto';
import { normalizeScope } from '../backend-router.js';
import type { StorageScope } from '../types.js';

export interface PutObjectParams {
  readonly key: string;
  readonly body: Uint8Array;
  readonly contentType?: string;
  readonly sha256?: string;
  readonly signal?: AbortSignal;
}

export interface PutObjectResult {
  readonly versionId?: string;
  readonly etag?: string;
  /** Backend-validated hex SHA-256 checksum, when enforced by the storage backend (e.g. S3 ChecksumSHA256). */
  readonly sha256?: string;
}

export interface GetObjectParams {
  readonly key: string;
  readonly versionId?: string;
  readonly signal?: AbortSignal;
}

export interface GetObjectResult {
  readonly body: Uint8Array;
  readonly versionId?: string;
  readonly etag?: string;
}

export interface HeadObjectParams {
  readonly key: string;
  readonly versionId?: string;
  readonly signal?: AbortSignal;
}

export interface HeadObjectResult {
  readonly exists: boolean;
  readonly sizeBytes?: number;
  readonly versionId?: string;
  readonly etag?: string;
  /** Backend-validated hex SHA-256 checksum, when supported by the storage backend. */
  readonly sha256?: string;
}

/** Unified whole-file transport contract shared by built-in S3 and host-injected relays. */
export interface ObjectStorageTransport {
  putObject(params: PutObjectParams): Promise<PutObjectResult>;
  getObject(params: GetObjectParams): Promise<GetObjectResult | null>;
  headObject(params: HeadObjectParams): Promise<HeadObjectResult>;
  close?(): Promise<void> | void;
}

/** One resolved object-storage destination lease (non-secret destinationId). */
export interface ArchiveDestination {
  /** Stable, non-secret logical destination identity (e.g. logical bucket/region id). */
  readonly destinationId: string;
  /** Optional key prefix prepended to session/attachment keys. */
  readonly prefix?: string;
  readonly transport: ObjectStorageTransport;
  /** Optional release hook called after pending transfer work settles. */
  release?(): Promise<void> | void;
}

/** Optional Cordis service (`dshArchiveResolver`) for per-scope destination/credential selection. */
export interface DshArchiveResolverService {
  leaseDestination(scope: StorageScope): Promise<ArchiveDestination | null | undefined>;
}

export interface S3ArchiveConfig {
  endpoint: string;
  region: string;
  bucket: string;
  prefix: string;
  forcePathStyle: boolean;
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken: string;
}

export interface ArchivePluginConfig {
  enabled: boolean;
  provider: 's3' | 'custom';
  s3: S3ArchiveConfig;
  triggers: {
    compaction: boolean;
    sessionRollover: boolean;
    turnDebounceMs: number;
  };
  retention: {
    pruneArchivedMessages: boolean;
  };
}

/**
 * Shared local-store ownership coordinator for `SessionPreparer` and `SessionArchiveWorker`.
 * Prevents concurrent cross-scope prepare/sync races on a shared native `SessionPersistence`
 * store and tracks which scope has proven ownership of a local session artifact.
 */
export type LocalSessionOperationMode = 'prepare' | 'sync';

export class LocalSessionOwnership {
  private readonly confirmed = new Map<string, StorageScope>();
  private readonly inFlight = new Map<
    string,
    { scope: StorageScope | undefined; mode: LocalSessionOperationMode; count: number }
  >();

  /**
   * Synchronously verify that `sessionId` is neither confirmed nor in-flight under a
   * different scope (or conflicting operation mode), and acquire an in-flight claim
   * until the returned releaser runs.
   */
  claimInFlight(
    sessionId: string,
    scope: StorageScope | undefined,
    mode: LocalSessionOperationMode = 'sync',
  ): () => void {
    if (scope !== undefined) {
      const owner = this.confirmed.get(sessionId);
      if (owner !== undefined && owner !== scope) {
        throw new Error(
          `Local session '${sessionId}' belongs to a different storage scope; refusing cross-scope access`,
        );
      }
    }
    const active = this.inFlight.get(sessionId);
    if (active) {
      if (active.scope !== scope) {
        throw new Error(
          `Local session '${sessionId}' is currently in use by a different storage scope`,
        );
      }
      if (active.mode !== mode) {
        throw new Error(
          `Local session '${sessionId}' is currently running '${active.mode}'; refusing concurrent '${mode}'`,
        );
      }
      active.count++;
    } else {
      this.inFlight.set(sessionId, { scope, mode, count: 1 });
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const current = this.inFlight.get(sessionId);
      if (!current || current.scope !== scope || current.mode !== mode) return;
      current.count--;
      if (current.count <= 0) this.inFlight.delete(sessionId);
    };
  }

  assertOwner(sessionId: string, scope: StorageScope | undefined): void {
    if (scope === undefined) return;
    const owner = this.confirmed.get(sessionId);
    if (owner !== undefined && owner !== scope) {
      throw new Error(
        `Local session '${sessionId}' belongs to a different storage scope; refusing cross-scope access`,
      );
    }
    const active = this.inFlight.get(sessionId);
    if (active && active.scope !== scope) {
      throw new Error(
        `Local session '${sessionId}' is currently in use by a different storage scope`,
      );
    }
  }

  isConfirmed(sessionId: string, scope: StorageScope): boolean {
    return this.confirmed.get(sessionId) === scope;
  }

  confirm(sessionId: string, scope: StorageScope | undefined): void {
    if (scope === undefined) return;
    this.assertOwner(sessionId, scope);
    this.confirmed.set(sessionId, scope);
  }

  clear(): void {
    this.confirmed.clear();
    this.inFlight.clear();
  }
}

/** Normalize a key prefix so joins never produce double slashes or leading slashes. */
export function joinObjectKey(prefix: string | undefined, ...segments: string[]): string {
  const parts = [prefix ?? '', ...segments]
    .map((part) => part.replace(/^\/+|\/+$/g, ''))
    .filter((part) => part.length > 0);
  return parts.join('/');
}

/**
 * Verify that an object stored in `transport` matches `expectedSha256` and `expectedSizeBytes`.
 * Trusts a backend-validated `sha256` when returned by `putObject` or `headObject`; otherwise
 * performs a full whole-file `getObject` readback and hashes the bytes locally.
 */
export async function verifyStoredObjectChecksum(
  transport: ObjectStorageTransport,
  params: {
    readonly key: string;
    readonly versionId?: string;
    readonly expectedSha256: string;
    readonly expectedSizeBytes: number;
    readonly putSha256?: string;
    readonly signal?: AbortSignal;
  },
): Promise<{ readonly verified: boolean; readonly versionId?: string }> {
  const expected = params.expectedSha256.toLowerCase();
  if (params.putSha256 && params.putSha256.toLowerCase() === expected) {
    return { verified: true, versionId: params.versionId };
  }

  const head = await transport.headObject({
    key: params.key,
    versionId: params.versionId,
    signal: params.signal,
  });
  if (!head.exists) return { verified: false };
  if (head.sizeBytes !== undefined && head.sizeBytes !== params.expectedSizeBytes) {
    return { verified: false };
  }
  if (head.sha256) {
    return {
      verified: head.sha256.toLowerCase() === expected,
      versionId: head.versionId ?? params.versionId,
    };
  }

  // No backend-validated checksum available: perform a full whole-file readback and hash locally.
  const readback = await transport.getObject({
    key: params.key,
    versionId: head.versionId ?? params.versionId,
    signal: params.signal,
  });
  if (!readback || readback.body.byteLength !== params.expectedSizeBytes) {
    return { verified: false };
  }
  const actual = createHash('sha256').update(readback.body).digest('hex');
  return {
    verified: actual === expected,
    versionId: readback.versionId ?? head.versionId ?? params.versionId,
  };
}

/**
 * Resolves an ArchiveDestination for an operation, enforcing fail-closed isolation
 * when `dshArchiveResolver` is present (never falling back to a default bucket).
 */
export class ArchiveDestinationRouter {
  readonly isDynamic: boolean;
  private readonly resolver?: DshArchiveResolverService;
  private readonly fixedDestination?: ArchiveDestination;

  constructor(options: {
    resolver?: DshArchiveResolverService;
    fixedDestination?: ArchiveDestination;
  }) {
    this.isDynamic = Boolean(options.resolver);
    this.resolver = options.resolver;
    this.fixedDestination = this.isDynamic ? undefined : options.fixedDestination;
  }

  async withDestination<T>(
    scope: StorageScope | undefined,
    work: (destination: ArchiveDestination) => Promise<T>,
    options?: { expectedDestinationId?: string },
  ): Promise<T> {
    if (!this.isDynamic) {
      if (!this.fixedDestination) {
        throw new Error('Archive object storage destination is not configured');
      }
      if (
        options?.expectedDestinationId !== undefined &&
        this.fixedDestination.destinationId !== options.expectedDestinationId
      ) {
        throw new Error(
          `Archive destination mismatch: expected '${options.expectedDestinationId}', got '${this.fixedDestination.destinationId}'`,
        );
      }
      return work(this.fixedDestination);
    }

    const validScope = normalizeScope(scope);
    if (!validScope) {
      throw new Error('Unresolved storage scope for archive destination');
    }

    const destination = await this.resolver!.leaseDestination(validScope);
    if (!destination?.transport || !destination.destinationId) {
      throw new Error(`Archive resolver returned no destination for scope '${validScope}'`);
    }

    try {
      if (
        options?.expectedDestinationId !== undefined &&
        destination.destinationId !== options.expectedDestinationId
      ) {
        throw new Error(
          `Archive destination mismatch for scope: expected '${options.expectedDestinationId}', got '${destination.destinationId}'`,
        );
      }
      return await work(destination);
    } finally {
      try {
        await destination.release?.();
      } catch (error) {
        console.error('[dsh-storage] archive destination release error:', error);
      }
    }
  }

  async close(): Promise<void> {
    if (!this.isDynamic && this.fixedDestination?.transport.close) {
      try {
        await this.fixedDestination.transport.close();
      } catch (error) {
        console.error('[dsh-storage] archive transport close error:', error);
      }
    }
  }
}

/** Compare opaque DSH persistence revision tokens safely. */
export function revisionsEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a && b && typeof (a as { equals?: (other: unknown) => boolean }).equals === 'function') {
    return Boolean((a as { equals: (other: unknown) => boolean }).equals(b));
  }
  return String(a) === String(b);
}

/** Race a shared operation promise against one caller's optional AbortSignal without cancelling the shared work. */
export async function raceAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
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
