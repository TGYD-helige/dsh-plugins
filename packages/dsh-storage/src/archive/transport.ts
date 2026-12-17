/**
 * Whole-file object storage transport contract and scoped destination routing.
 *
 * All transfers use whole-file `putObject`, `getObject`, and `headObject` calls —
 * no Range GETs or byte-offset indexing. Credentials never appear in manifests,
 * job payloads, or logs.
 */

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

/** Normalize a key prefix so joins never produce double slashes or leading slashes. */
export function joinObjectKey(prefix: string | undefined, ...segments: string[]): string {
  const parts = [prefix ?? '', ...segments]
    .map((part) => part.replace(/^\/+|\/+$/g, ''))
    .filter((part) => part.length > 0);
  return parts.join('/');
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
