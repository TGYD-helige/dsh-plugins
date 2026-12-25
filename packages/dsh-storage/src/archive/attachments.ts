/**
 * Native DSH attachment sync and on-demand verified restoration.
 *
 * Uses the native `AttachmentStore` (`readImage`, `readFileStream`, `imageHostPath`,
 * `fileHostPath`) without introducing a separate attachment root or re-encoding images.
 * Uploads are admitted only when referenced by an authorized session event, deduplicated
 * by `(scope, attachmentId)`, and verified before archival commit or local installation.
 */

/* eslint-disable @typescript-eslint/no-explicit-any */

import { createHash, randomUUID } from 'node:crypto';
import { mkdir, readFile, rename, unlink, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { scopedSessionKey } from '../backend-router.js';
import type { ArchivedAttachmentEntry, StorageScope } from '../types.js';
import {
  type ArchiveDestination,
  type ArchiveDestinationRouter,
  joinObjectKey,
  raceAbort,
  verifyStoredObjectChecksum,
} from './transport.js';

export interface ImageAttachmentRefLike {
  readonly attachmentId: string;
  readonly mediaType: string;
  readonly bytes: number;
  readonly width: number;
  readonly height: number;
  readonly name?: string;
  readonly originalDimensions?: { readonly width: number; readonly height: number };
}

export interface FileAttachmentRefLike {
  readonly attachmentId: string;
  readonly name: string;
  readonly bytes: number;
}

export type TypedAttachmentRef =
  | { readonly kind: 'image'; readonly ref: ImageAttachmentRefLike }
  | { readonly kind: 'file'; readonly ref: FileAttachmentRefLike };

/** Minimal structural subset of `@deepseek-ai/dsh-attachment` `AttachmentStore`. */
export interface NativeAttachmentStoreLike {
  readImage(
    ref: any,
    signal?: AbortSignal,
  ): Promise<{ readonly data: Uint8Array; readonly ref?: any }>;
  readFileStream(ref: any, signal?: AbortSignal): AsyncIterable<Uint8Array>;
  imageHostPath(ref: any): string | undefined;
  fileHostPath(ref: any): string | undefined;
}

const SHA256_HEX = /^[a-f0-9]{64}$/i;

export function sha256Hex(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

function isImageAttachmentRef(value: any): value is ImageAttachmentRefLike {
  return (
    Boolean(value) &&
    typeof value === 'object' &&
    typeof value.attachmentId === 'string' &&
    value.attachmentId.length > 0 &&
    typeof value.mediaType === 'string' &&
    typeof value.bytes === 'number' &&
    typeof value.width === 'number' &&
    typeof value.height === 'number'
  );
}

function isFileAttachmentRef(value: any): value is FileAttachmentRefLike {
  return (
    Boolean(value) &&
    typeof value === 'object' &&
    typeof value.attachmentId === 'string' &&
    value.attachmentId.length > 0 &&
    typeof value.name === 'string' &&
    typeof value.bytes === 'number'
  );
}

/** Extract deduplicated typed image and file attachment references from message content blocks. */
export function extractAttachmentRefsFromContent(content: unknown): TypedAttachmentRef[] {
  if (!Array.isArray(content)) return [];
  const seen = new Set<string>();
  const refs: TypedAttachmentRef[] = [];
  for (const block of content) {
    if (!block || typeof block !== 'object') continue;
    const typed = block as any;
    if (typed.type === 'image' && isImageAttachmentRef(typed.attachment)) {
      const key = `image:${typed.attachment.attachmentId}`;
      if (!seen.has(key)) {
        seen.add(key);
        refs.push({ kind: 'image', ref: typed.attachment });
      }
    } else if (typed.type === 'file' && isFileAttachmentRef(typed.attachment)) {
      const key = `file:${typed.attachment.attachmentId}`;
      if (!seen.has(key)) {
        seen.add(key);
        refs.push({ kind: 'file', ref: typed.attachment });
      }
    } else if (typed.type === 'tool-result' && Array.isArray(typed.content)) {
      for (const nested of extractAttachmentRefsFromContent(typed.content)) {
        const key = `${nested.kind}:${nested.ref.attachmentId}`;
        if (!seen.has(key)) {
          seen.add(key);
          refs.push(nested);
        }
      }
    }
  }
  return refs;
}

/** Extract typed attachment references from any session event envelope. */
export function extractAttachmentRefsFromEvent(event: any): TypedAttachmentRef[] {
  if (!event || typeof event !== 'object') return [];
  const data = event.data;
  if (!data || typeof data !== 'object') return [];
  if (event.type === 'user/message') {
    return extractAttachmentRefsFromContent(data.content);
  }
  if (event.type === 'assistant/message' || event.type === 'tool/result') {
    return extractAttachmentRefsFromContent(data.message?.content);
  }
  if (event.type === 'agent/inbox/spliced' && Array.isArray(data.inserted)) {
    const refs: TypedAttachmentRef[] = [];
    const seen = new Set<string>();
    for (const item of data.inserted) {
      for (const ref of extractAttachmentRefsFromContent(item?.content)) {
        const key = `${ref.kind}:${ref.ref.attachmentId}`;
        if (!seen.has(key)) {
          seen.add(key);
          refs.push(ref);
        }
      }
    }
    return refs;
  }
  return [];
}

async function collectAsyncBytes(stream: AsyncIterable<Uint8Array>): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  let total = 0;
  for await (const chunk of stream) {
    chunks.push(chunk);
    total += chunk.byteLength;
  }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return merged;
}

async function readExactLocalBytes(
  store: NativeAttachmentStoreLike,
  item: TypedAttachmentRef,
  signal?: AbortSignal,
): Promise<Uint8Array> {
  if (item.kind === 'image') {
    // Prefer exact stored bytes from imageHostPath so images are never re-encoded.
    const hostPath = store.imageHostPath(item.ref);
    if (hostPath) {
      return new Uint8Array(await readFile(hostPath));
    }
    const stored = await store.readImage(item.ref, signal);
    return stored.data;
  }
  const hostPath = store.fileHostPath(item.ref);
  if (hostPath) {
    return new Uint8Array(await readFile(hostPath));
  }
  return collectAsyncBytes(store.readFileStream(item.ref, signal));
}

async function verifyViaNativeStore(
  store: NativeAttachmentStoreLike,
  item: TypedAttachmentRef,
  signal?: AbortSignal,
): Promise<boolean> {
  try {
    if (item.kind === 'image') {
      await store.readImage(item.ref, signal);
      return true;
    }
    for await (const _chunk of store.readFileStream(item.ref, signal)) {
      // Iterate to completion so the provider verifies integrity of the full stream.
    }
    return true;
  } catch (error: any) {
    if (signal?.aborted || error?.name === 'AbortError') {
      throw error;
    }
    return false;
  }
}

export async function atomicWriteFile(targetPath: string, bytes: Uint8Array): Promise<void> {
  const dir = dirname(targetPath);
  await mkdir(dir, { recursive: true });
  const tempPath = join(dir, `.dsh-tmp-${randomUUID()}`);
  try {
    await writeFile(tempPath, bytes);
    await rename(tempPath, targetPath);
  } catch (error) {
    await unlink(tempPath).catch(() => {});
    throw error;
  }
}

/** Deduplicate typed attachment references across a sequence of native session events. */
export function collectAttachmentRefs(events: readonly unknown[]): TypedAttachmentRef[] {
  const refs: TypedAttachmentRef[] = [];
  const seen = new Set<string>();
  for (const event of events) {
    for (const item of extractAttachmentRefsFromEvent(event)) {
      const key = `${item.kind}:${item.ref.attachmentId}`;
      if (!seen.has(key)) {
        seen.add(key);
        refs.push(item);
      }
    }
  }
  return refs;
}

function withRefMetadata(
  entry: ArchivedAttachmentEntry,
  item: TypedAttachmentRef,
): ArchivedAttachmentEntry {
  return {
    attachmentId: entry.attachmentId,
    kind: entry.kind,
    objectKey: entry.objectKey,
    ...(entry.objectVersion ? { objectVersion: entry.objectVersion } : {}),
    sha256: entry.sha256,
    sizeBytes: entry.sizeBytes,
    ...(item.ref.name ? { name: item.ref.name } : {}),
    ...(item.kind === 'image' ? { mediaType: item.ref.mediaType } : {}),
  };
}

export interface EnsureLocalAttachmentResult {
  readonly restored: boolean;
  readonly hostPath: string;
}

const UPLOADED_CACHE_LIMIT = 4096;

export class AttachmentSyncManager {
  /** Bounded scoped deduplication cache: `(scope, destinationId, kind, attachmentId) -> verified entry`. */
  private readonly uploaded = new Map<string, ArchivedAttachmentEntry>();
  /** Authorized attachment keys seen in live session events: `scopedSessionKey -> Set<kind:id>`. */
  private readonly authorizedBySession = new Map<string, Set<string>>();
  /** In-flight event-driven background uploads tracked for drain. */
  private readonly pendingUploads = new Set<Promise<void>>();
  /** Attachments currently being uploaded via event-driven admission (`failedKey`). */
  private readonly inFlightUploads = new Set<string>();
  /** Single-flight in-flight attachment transfers keyed by `errorKey` (claimed before first await). */
  private readonly activeTransfers = new Map<
    string,
    { destinationId: string; promise: Promise<ArchivedAttachmentEntry> }
  >();
  /**
   * Logical destination pinned for attachments with an in-flight or failed upload,
   * set before the first asynchronous read and cleared only after the transfer verifies.
   */
  private readonly pinnedDestinations = new Map<string, string>();
  /**
   * Unresolved event-driven upload obligations per `(scope, sessionId, kind, attachmentId)`.
   * Tracked per session so two sessions targeting different destinations keep independent
   * retries for shared file content; actual PUTs still deduplicate per destination.
   */
  private readonly failedUploads = new Map<
    string,
    {
      scope: StorageScope | undefined;
      sessionId: string;
      item: TypedAttachmentRef;
      error: unknown;
      unreported: boolean;
    }
  >();
  /** Secondary index `errorKey -> Set<failedKey>` so `clearSatisfiedFailures` is O(k), not O(N). */
  private readonly failedKeysByAttachment = new Map<string, Set<string>>();

  /** Active coalesced drain promise so concurrent callers share the exact same result/error. */
  private activeDrain?: Promise<void>;

  constructor(
    private readonly getAttachments: () => NativeAttachmentStoreLike | undefined,
    private readonly destinations: ArchiveDestinationRouter,
    private readonly sessionDestinations: Map<string, string> = new Map(),
    private readonly readCommittedDestination?: (
      scope: StorageScope | undefined,
      sessionId: string,
    ) => Promise<string | undefined>,
  ) {}

  private dedupKey(
    scope: StorageScope | undefined,
    destinationId: string,
    kind: 'image' | 'file',
    id: string,
  ): string {
    return JSON.stringify([scope ?? '', destinationId, kind, id]);
  }

  private sessionKey(scope: StorageScope | undefined, sessionId: string): string {
    return JSON.stringify([scope ?? '', sessionId]);
  }

  private rememberUploaded(cacheKey: string, entry: ArchivedAttachmentEntry): void {
    if (!this.uploaded.has(cacheKey) && this.uploaded.size >= UPLOADED_CACHE_LIMIT) {
      const oldest = this.uploaded.keys().next().value;
      if (oldest !== undefined) this.uploaded.delete(oldest);
    }
    this.uploaded.set(cacheKey, entry);
  }

  private errorKey(scope: StorageScope | undefined, kind: 'image' | 'file', id: string): string {
    return `${scope ?? ''}\0${kind}\0${id}`;
  }

  private failedKey(
    scope: StorageScope | undefined,
    sessionId: string,
    kind: 'image' | 'file',
    id: string,
  ): string {
    return JSON.stringify([scope ?? '', sessionId, kind, id]);
  }

  private clearSatisfiedFailures(
    scope: StorageScope | undefined,
    kind: 'image' | 'file',
    id: string,
    destinationId: string,
  ): void {
    const pinKey = this.errorKey(scope, kind, id);
    const fKeys = this.failedKeysByAttachment.get(pinKey);
    if (!fKeys) return;
    for (const fKey of [...fKeys]) {
      const entry = this.failedUploads.get(fKey);
      if (!entry) {
        fKeys.delete(fKey);
        continue;
      }
      const entryDest = this.sessionDestinations.get(
        scopedSessionKey(entry.scope, entry.sessionId),
      );
      if (entryDest === destinationId) {
        this.failedUploads.delete(fKey);
        fKeys.delete(fKey);
      }
    }
    if (fKeys.size === 0) {
      this.failedKeysByAttachment.delete(pinKey);
    }
  }

  private rememberUploadFailure(
    pinKey: string,
    fKey: string,
    scope: StorageScope | undefined,
    sessionId: string,
    item: TypedAttachmentRef,
    error: unknown,
    resolvedDestinationId?: string,
  ): void {
    if (resolvedDestinationId && !this.pinnedDestinations.has(pinKey)) {
      this.pinnedDestinations.set(pinKey, resolvedDestinationId);
    }
    this.failedUploads.set(fKey, {
      scope,
      sessionId,
      item,
      error,
      unreported: true,
    });
    let bucket = this.failedKeysByAttachment.get(pinKey);
    if (!bucket) {
      bucket = new Set();
      this.failedKeysByAttachment.set(pinKey, bucket);
    }
    bucket.add(fKey);
  }

  private enqueueUploadBatch(
    scope: StorageScope | undefined,
    sessionId: string,
    items: readonly TypedAttachmentRef[],
  ): void {
    if (items.length === 0) return;
    const pinKeys = items.map((item) => this.errorKey(scope, item.kind, item.ref.attachmentId));
    const fKeys = items.map((item) =>
      this.failedKey(scope, sessionId, item.kind, item.ref.attachmentId),
    );
    for (const fKey of fKeys) {
      this.inFlightUploads.add(fKey);
    }

    const sessionDestKey = scopedSessionKey(scope, sessionId);

    const job = (async () => {
      let resolvedSessionDest = this.sessionDestinations.get(sessionDestKey);
      let pinnedAttachmentDest: string | undefined;
      try {
        // Authoritative session destination comes ONLY from the session cache or SQL manifest,
        // never from an attachment pin (which may belong to another session sharing the file).
        if (!resolvedSessionDest && this.readCommittedDestination) {
          const committedDest = await this.readCommittedDestination(scope, sessionId);
          if (committedDest) {
            this.sessionDestinations.set(sessionDestKey, committedDest);
            resolvedSessionDest = committedDest;
          }
        }
        resolvedSessionDest ??= this.sessionDestinations.get(sessionDestKey);

        // Attachment pins act strictly as conflict constraints (never as session ownership).
        if (resolvedSessionDest) {
          this.assertPinnedDestinations(scope, items, resolvedSessionDest);
        } else {
          for (const pinKey of pinKeys) {
            const pin =
              this.activeTransfers.get(pinKey)?.destinationId ??
              this.pinnedDestinations.get(pinKey);
            if (!pin) continue;
            if (pinnedAttachmentDest && pinnedAttachmentDest !== pin) {
              throw new Error(
                `Conflicting attachment destination pins for session '${sessionId}': '${pinnedAttachmentDest}' vs '${pin}'`,
              );
            }
            pinnedAttachmentDest = pin;
          }
        }

        const expectedDest = resolvedSessionDest ?? pinnedAttachmentDest;
        await this.destinations.withDestination(
          scope,
          async (destination) => {
            const existingSessionDest = this.sessionDestinations.get(sessionDestKey);
            if (existingSessionDest && existingSessionDest !== destination.destinationId) {
              throw new Error(
                `Archive destination mismatch for session '${sessionId}': expected '${existingSessionDest}', got '${destination.destinationId}'`,
              );
            }
            this.assertPinnedDestinations(scope, items, destination.destinationId);
            if (!existingSessionDest) {
              this.sessionDestinations.set(sessionDestKey, destination.destinationId);
            }
            // Upload each attachment independently so a single failure does not
            // taint sibling attachments that succeeded with stale drain errors.
            for (let i = 0; i < items.length; i++) {
              const item = items[i];
              try {
                await this.syncReferences(scope, [item], destination);
              } catch (error) {
                console.error('[dsh-storage] attachment upload error:', error);
                this.rememberUploadFailure(
                  pinKeys[i],
                  fKeys[i],
                  scope,
                  sessionId,
                  item,
                  error,
                  destination.destinationId,
                );
              }
            }
          },
          expectedDest ? { expectedDestinationId: expectedDest } : undefined,
        );
      } catch (error) {
        console.error('[dsh-storage] attachment upload error:', error);
        // Never apply another session's `pinnedAttachmentDest` to unpinned sibling items.
        const failureDest = this.sessionDestinations.get(sessionDestKey) ?? resolvedSessionDest;
        for (let i = 0; i < items.length; i++) {
          this.rememberUploadFailure(
            pinKeys[i],
            fKeys[i],
            scope,
            sessionId,
            items[i],
            error,
            failureDest,
          );
        }
      } finally {
        for (const fKey of fKeys) {
          this.inFlightUploads.delete(fKey);
        }
      }
    })();
    this.pendingUploads.add(job);
    void job.finally(() => this.pendingUploads.delete(job));
  }

  /**
   * Establish scoped session authorization for attachment references already verified
   * from native persistence (e.g. after `prepareSession` warm reuse or SQL seed
   * reconstruction) without triggering eager uploads or downloads.
   */
  authorizeSessionReferences(
    scope: StorageScope | undefined,
    sessionId: string,
    refs: readonly TypedAttachmentRef[],
  ): void {
    if (refs.length === 0) return;
    const sKey = this.sessionKey(scope, sessionId);
    let allowed = this.authorizedBySession.get(sKey);
    if (!allowed) {
      allowed = new Set();
      this.authorizedBySession.set(sKey, allowed);
    }
    for (const item of refs) {
      allowed.add(`${item.kind}:${item.ref.attachmentId}`);
    }
  }

  /**
   * Admit attachment references from an authorized `session/event` and queue
   * background whole-file uploads (raw saves without a session event are never admitted).
   * Deduplicates concurrent in-flight admissions here and destination-scoped verified
   * uploads inside `syncReferences`, so destination rotations and failed retries always run.
   */
  admitEventReferences(
    scope: StorageScope | undefined,
    sessionId: string,
    refs: readonly TypedAttachmentRef[],
  ): void {
    if (refs.length === 0) return;
    this.authorizeSessionReferences(scope, sessionId, refs);

    const toUpload: TypedAttachmentRef[] = [];
    const seenBatch = new Set<string>();
    for (const item of refs) {
      const fKey = this.failedKey(scope, sessionId, item.kind, item.ref.attachmentId);
      if (seenBatch.has(fKey) || this.inFlightUploads.has(fKey)) {
        continue;
      }
      seenBatch.add(fKey);
      toUpload.push(item);
    }
    this.enqueueUploadBatch(scope, sessionId, toUpload);
  }

  /** Check whether an attachment reference was admitted for `(scope, sessionId)` in live events. */
  isAuthorizedInSession(
    scope: StorageScope | undefined,
    sessionId: string,
    item: TypedAttachmentRef,
  ): boolean {
    const allowed = this.authorizedBySession.get(this.sessionKey(scope, sessionId));
    return Boolean(allowed?.has(`${item.kind}:${item.ref.attachmentId}`));
  }

  /** Release per-session live authorization cache on session disposal. */
  clearSession(scope: StorageScope | undefined, sessionId: string): void {
    this.authorizedBySession.delete(this.sessionKey(scope, sessionId));
  }

  /** True when event-driven attachment uploads are currently in flight. */
  hasPendingUploads(): boolean {
    return this.pendingUploads.size > 0;
  }

  /** True when any failed attachment upload has not yet been reported by `drainUploads()`. */
  hasUnreportedFailures(): boolean {
    for (const entry of this.failedUploads.values()) {
      if (entry.unreported) return true;
    }
    return false;
  }

  /** Wait for all queued event-driven attachment uploads to settle and surface any failures. */
  drainUploads(options?: { retryFailed?: boolean }): Promise<void> {
    if (this.activeDrain) return this.activeDrain;
    const retryFailed = options?.retryFailed ?? true;
    let settled = false;
    let run!: Promise<void>;
    run = (async () => {
      try {
        // Snapshot previously failed admissions once per explicit drain so transient outages
        // retry after recovery without spinning in a loop on persistent failures.
        if (retryFailed && this.failedUploads.size > 0) {
          const bySession = new Map<
            string,
            {
              scope: StorageScope | undefined;
              sessionId: string;
              items: TypedAttachmentRef[];
            }
          >();
          for (const [key, entry] of [...this.failedUploads.entries()]) {
            if (this.inFlightUploads.has(key)) continue;
            const groupKey = scopedSessionKey(entry.scope, entry.sessionId);
            const group = bySession.get(groupKey) ?? {
              scope: entry.scope,
              sessionId: entry.sessionId,
              items: [],
            };
            group.items.push(entry.item);
            bySession.set(groupKey, group);
          }
          for (const group of bySession.values()) {
            this.enqueueUploadBatch(group.scope, group.sessionId, group.items);
          }
        }

        while (this.pendingUploads.size > 0) {
          await Promise.allSettled([...this.pendingUploads]);
        }
        const errors: unknown[] = [];
        for (const entry of this.failedUploads.values()) {
          if (entry.unreported) {
            entry.unreported = false;
            errors.push(entry.error);
          }
        }
        if (errors.length === 0) return;
        if (errors.length === 1) throw errors[0];
        throw new AggregateError(
          errors,
          `Attachment upload drain failed with ${errors.length} errors`,
        );
      } finally {
        settled = true;
        if (this.activeDrain === run) this.activeDrain = undefined;
      }
    })();
    if (!settled) this.activeDrain = run;
    return run;
  }

  /**
   * Verify that none of `refs` has an in-flight or unresolved failure pinned to a different
   * logical destination before any transfer (attachment or session log) begins.
   * Attachments already committed in `existingManifestAttachments` for `destinationId` are exempt.
   */
  assertPinnedDestinations(
    scope: StorageScope | undefined,
    refs: readonly TypedAttachmentRef[],
    destinationId: string,
    existingManifestAttachments?: readonly ArchivedAttachmentEntry[],
  ): void {
    const committedSet = existingManifestAttachments?.length
      ? new Set(existingManifestAttachments.map((e) => `${e.kind}:${e.attachmentId}`))
      : undefined;
    for (const item of refs) {
      const id = item.ref.attachmentId;
      if (committedSet?.has(`${item.kind}:${id}`)) continue;
      const key = this.errorKey(scope, item.kind, id);
      const pinnedDest =
        this.activeTransfers.get(key)?.destinationId ?? this.pinnedDestinations.get(key);
      if (pinnedDest && pinnedDest !== destinationId) {
        throw new Error(
          `Archive destination mismatch for attachment '${id}': expected '${pinnedDest}', got '${destinationId}'`,
        );
      }
    }
  }

  /**
   * Sync and verify every referenced attachment under the authorized `scope` and `destination`.
   * Reuses verified entries from `existingManifestAttachments` (for the same destination) before
   * requiring local bytes, so historical attachments absent after an ephemeral restart do not
   * block subsequent syncs. Verifies remote checksums (backend-validated or full readback)
   * before reuse or publication.
   */
  async syncReferences(
    scope: StorageScope | undefined,
    refs: readonly TypedAttachmentRef[],
    destination: ArchiveDestination,
    options?: {
      readonly existingManifestAttachments?: readonly ArchivedAttachmentEntry[];
      readonly signal?: AbortSignal;
    },
  ): Promise<ArchivedAttachmentEntry[]> {
    if (refs.length === 0) return [];
    this.assertPinnedDestinations(
      scope,
      refs,
      destination.destinationId,
      options?.existingManifestAttachments,
    );

    const signal = options?.signal;
    const manifestByKey = new Map<string, ArchivedAttachmentEntry>();
    for (const entry of options?.existingManifestAttachments ?? []) {
      manifestByKey.set(`${entry.kind}:${entry.attachmentId}`, entry);
    }

    const entries: ArchivedAttachmentEntry[] = [];
    const seen = new Set<string>();
    const scopeSegment = scope ?? 'default';

    for (const item of refs) {
      const id = item.ref.attachmentId;
      const seenKey = `${item.kind}:${id}`;
      if (seen.has(seenKey)) continue;
      seen.add(seenKey);

      const errKey = this.errorKey(scope, item.kind, id);
      const isCommittedInManifest = manifestByKey.has(seenKey);

      // Synchronously check in-flight single-flight transfers and pinned destinations BEFORE
      // the first asynchronous read: share same-target in-flight work, reject cross-target races.
      const active = this.activeTransfers.get(errKey);
      if (active) {
        if (active.destinationId === destination.destinationId) {
          const sharedEntry = await raceAbort(active.promise, signal);
          // Independently validate the shared transfer result against THIS caller's reference
          // so an inconsistent size/digest declaration is rejected without extra PUTs.
          if (sharedEntry.sizeBytes !== item.ref.bytes) {
            throw new Error(
              `Attachment byte length mismatch for '${id}': expected ${item.ref.bytes}, got ${sharedEntry.sizeBytes}`,
            );
          }
          if (SHA256_HEX.test(id) && sharedEntry.sha256.toLowerCase() !== id.toLowerCase()) {
            throw new Error(`Attachment SHA-256 mismatch for '${id}'`);
          }
          entries.push(withRefMetadata(sharedEntry, item));
          continue;
        }
        if (!isCommittedInManifest) {
          throw new Error(
            `Archive destination mismatch for attachment '${id}': expected '${active.destinationId}', got '${destination.destinationId}'`,
          );
        }
      }
      const existingPin = this.pinnedDestinations.get(errKey);
      if (existingPin && existingPin !== destination.destinationId && !isCommittedInManifest) {
        throw new Error(
          `Archive destination mismatch for attachment '${id}': expected '${existingPin}', got '${destination.destinationId}'`,
        );
      }

      // Claim ownership synchronously before the first await (`verifyStoredObjectChecksum` /
      // `readExactLocalBytes`) so no competing transfer can interleave or release the pin early.
      const cacheKey = this.dedupKey(scope, destination.destinationId, item.kind, id);
      const reusable = this.uploaded.get(cacheKey) ?? manifestByKey.get(seenKey);
      if (!isCommittedInManifest && !existingPin) {
        this.pinnedDestinations.set(errKey, destination.destinationId);
      }

      let settled = false;
      let transferPromise!: Promise<ArchivedAttachmentEntry>;
      transferPromise = (async (): Promise<ArchivedAttachmentEntry> => {
        try {
          const entry = await this.transferSingleAttachment(
            scopeSegment,
            item,
            destination,
            cacheKey,
            reusable,
          );
          const pinned = this.pinnedDestinations.get(errKey);
          if (!pinned || pinned === destination.destinationId) {
            this.pinnedDestinations.delete(errKey);
          }
          this.clearSatisfiedFailures(scope, item.kind, id, destination.destinationId);
          return entry;
        } finally {
          settled = true;
          if (this.activeTransfers.get(errKey)?.promise === transferPromise) {
            this.activeTransfers.delete(errKey);
          }
        }
      })();
      if (!settled && !isCommittedInManifest) {
        this.activeTransfers.set(errKey, {
          destinationId: destination.destinationId,
          promise: transferPromise,
        });
      }
      entries.push(await raceAbort(transferPromise, signal));
    }

    return entries;
  }

  private async transferSingleAttachment(
    scopeSegment: string,
    item: TypedAttachmentRef,
    destination: ArchiveDestination,
    cacheKey: string,
    reusable: ArchivedAttachmentEntry | undefined,
  ): Promise<ArchivedAttachmentEntry> {
    const id = item.ref.attachmentId;
    const reusableMatchesRef =
      Boolean(reusable) &&
      reusable!.sizeBytes === item.ref.bytes &&
      (!SHA256_HEX.test(id) || reusable!.sha256.toLowerCase() === id.toLowerCase());
    if (reusable && reusableMatchesRef) {
      const check = await verifyStoredObjectChecksum(destination.transport, {
        key: reusable.objectKey,
        versionId: reusable.objectVersion,
        expectedSha256: reusable.sha256,
        expectedSizeBytes: reusable.sizeBytes,
      });
      if (check.verified) {
        const verifiedEntry = withRefMetadata(
          {
            ...reusable,
            ...(check.versionId ? { objectVersion: check.versionId } : {}),
          },
          item,
        );
        this.rememberUploaded(cacheKey, verifiedEntry);
        return verifiedEntry;
      }
      this.uploaded.delete(cacheKey);
    } else if (reusable) {
      this.uploaded.delete(cacheKey);
    }

    const attachments = this.getAttachments();
    if (!attachments) {
      throw new Error('Native AttachmentStore is required to sync referenced attachments');
    }

    const objectKey = joinObjectKey(
      destination.prefix,
      'attachments',
      'v1',
      encodeURIComponent(scopeSegment),
      item.kind,
      encodeURIComponent(id),
    );

    const bytes = await readExactLocalBytes(attachments, item);
    const digest = sha256Hex(bytes);
    if (bytes.byteLength !== item.ref.bytes) {
      throw new Error(
        `Attachment byte length mismatch for '${id}': expected ${item.ref.bytes}, got ${bytes.byteLength}`,
      );
    }
    if (SHA256_HEX.test(id) && digest !== id.toLowerCase()) {
      throw new Error(`Attachment SHA-256 mismatch for '${id}'`);
    }

    const existingCheck = await verifyStoredObjectChecksum(destination.transport, {
      key: objectKey,
      expectedSha256: digest,
      expectedSizeBytes: bytes.byteLength,
    });

    let objectVersion = existingCheck.versionId;
    if (!existingCheck.verified) {
      const put = await destination.transport.putObject({
        key: objectKey,
        body: bytes,
        contentType: item.kind === 'image' ? item.ref.mediaType : 'application/octet-stream',
        sha256: digest,
      });
      const uploadedCheck = await verifyStoredObjectChecksum(destination.transport, {
        key: objectKey,
        versionId: put.versionId,
        expectedSha256: digest,
        expectedSizeBytes: bytes.byteLength,
        putSha256: put.sha256,
      });
      if (!uploadedCheck.verified) {
        throw new Error(`Uploaded attachment failed checksum verification: '${objectKey}'`);
      }
      objectVersion = uploadedCheck.versionId ?? put.versionId;
    }

    const entry: ArchivedAttachmentEntry = {
      attachmentId: id,
      kind: item.kind,
      objectKey,
      ...(objectVersion ? { objectVersion } : {}),
      sha256: digest,
      sizeBytes: bytes.byteLength,
      ...(item.ref.name ? { name: item.ref.name } : {}),
      ...(item.kind === 'image' ? { mediaType: item.ref.mediaType } : {}),
    };
    this.rememberUploaded(cacheKey, entry);
    return entry;
  }

  /**
   * Ensure one authorized attachment exists locally and passes native DSH verification.
   * Performs zero downloads on a valid local hit; on a miss, downloads the whole object,
   * verifies its SHA-256 digest, installs atomically at the native host path, and re-verifies
   * via `AttachmentStore` (unlinking the file if verification fails).
   */
  async ensureLocal(
    scope: StorageScope | undefined,
    item: TypedAttachmentRef,
    entry: ArchivedAttachmentEntry | undefined,
    options?: { expectedDestinationId?: string; signal?: AbortSignal },
  ): Promise<EnsureLocalAttachmentResult> {
    const attachments = this.getAttachments();
    if (!attachments) {
      throw new Error('Native AttachmentStore is not available for attachment restoration');
    }
    if (entry && (entry.attachmentId !== item.ref.attachmentId || entry.kind !== item.kind)) {
      throw new Error('Attachment reference does not match archive manifest entry');
    }

    const hostPath =
      item.kind === 'image'
        ? attachments.imageHostPath(item.ref)
        : attachments.fileHostPath(item.ref);
    if (!hostPath) {
      throw new Error(
        `Attachment provider exposes no safe local host path for '${item.ref.attachmentId}' (unsupported restoration)`,
      );
    }

    if (await verifyViaNativeStore(attachments, item, options?.signal)) {
      return { restored: false, hostPath };
    }

    if (!entry) {
      throw new Error(
        `Attachment '${item.ref.attachmentId}' is missing locally and has no committed archive entry`,
      );
    }

    const bytes = await this.destinations.withDestination(
      scope,
      async (destination) => {
        const result = await destination.transport.getObject({
          key: entry.objectKey,
          versionId: entry.objectVersion,
          signal: options?.signal,
        });
        if (!result) {
          throw new Error(
            `Archived attachment object missing: '${entry.objectKey}' for '${entry.attachmentId}'`,
          );
        }
        return result.body;
      },
      { expectedDestinationId: options?.expectedDestinationId },
    );

    const digest = sha256Hex(bytes);
    if (digest !== entry.sha256.toLowerCase()) {
      throw new Error(
        `Archived attachment checksum mismatch for '${entry.attachmentId}': expected ${entry.sha256}, got ${digest}`,
      );
    }
    if (bytes.byteLength !== entry.sizeBytes) {
      throw new Error(
        `Archived attachment size mismatch for '${entry.attachmentId}': expected ${entry.sizeBytes}, got ${bytes.byteLength}`,
      );
    }

    await atomicWriteFile(hostPath, bytes);
    const verified = await verifyViaNativeStore(attachments, item, options?.signal);
    if (!verified) {
      await unlink(hostPath).catch(() => {});
      throw new Error(
        `Restored attachment failed native DSH verification for '${entry.attachmentId}'`,
      );
    }

    return { restored: true, hostPath };
  }
}
