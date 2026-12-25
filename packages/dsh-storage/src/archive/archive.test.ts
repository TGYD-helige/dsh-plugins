import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm, unlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session';
import { SessionId } from '@deepseek-ai/dsh-session/types';
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted';
import * as jsonl from '@deepseek-ai/dsh-session-persistence-jsonl';
import { Session } from '@deepseek-ai/dsh-session-store';
import { beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest';
import { compressionSnapshot } from '../compaction.js';
import {
  apply,
  type CommitArchiveInput,
  type CommitArchiveResult,
  type DshArchiveResolverService,
  type DshStorageResolverService,
  type NativeAttachmentStoreLike,
  type ObjectStorageTransport,
  type PruneArchivedMessagesInput,
  type PruneArchivedMessagesResult,
  type SessionArchiveRecord,
  type StorageBackend,
} from '../index.js';
import { S3ArchiveTransport } from './s3-transport.js';

function sha256(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

function createMemoryTransport(options?: { returnServerSha256?: boolean }) {
  const objects = new Map<string, { body: Uint8Array; versionId: string; sha256?: string }>();
  let versionCounter = 0;
  const returnServerSha256 = options?.returnServerSha256 ?? true;
  const transport = {
    objects,
    putObject: vi.fn(async (params: any) => {
      const versionId = `v${++versionCounter}`;
      const body = new Uint8Array(params.body);
      const actualSha = sha256(body);
      objects.set(params.key, {
        body,
        versionId,
        sha256: actualSha,
      });
      return {
        versionId,
        etag: `"${versionId}"`,
        ...(returnServerSha256 ? { sha256: actualSha } : {}),
      };
    }),
    getObject: vi.fn(async (params: any) => {
      // Whole-file only contract: callers must never pass Range.
      expect(params.Range).toBeUndefined();
      expect(params.range).toBeUndefined();
      const entry = objects.get(params.key);
      if (!entry) return null;
      if (params.versionId && entry.versionId !== params.versionId) return null;
      return { body: new Uint8Array(entry.body), versionId: entry.versionId };
    }),
    headObject: vi.fn(async (params: any) => {
      const entry = objects.get(params.key);
      if (!entry) return { exists: false };
      if (params.versionId && entry.versionId !== params.versionId) return { exists: false };
      return {
        exists: true,
        sizeBytes: entry.body.byteLength,
        versionId: entry.versionId,
        ...(returnServerSha256 && entry.sha256 ? { sha256: entry.sha256 } : {}),
      };
    }),
    close: vi.fn(async () => {}),
  } satisfies ObjectStorageTransport & {
    objects: Map<string, { body: Uint8Array; versionId: string; sha256?: string }>;
  };
  return transport;
}

function createArchiveMemoryBackend(label: string) {
  const archives = new Map<string, SessionArchiveRecord>();
  const sessions = new Map<string, any>();
  const archiveKey = (scope: string, sessionId: string) => `${scope}\0${sessionId}`;

  const backend = {
    name: `mem-${label}`,
    archives,
    sessions,
    readSession: vi.fn(async (sessionId: string) => sessions.get(sessionId) ?? null),
    readMessages: vi.fn(async () => []),
    readToolCallMessages: vi.fn(async () => []),
    upsertMessage: vi.fn(async () => {}),
    upsertSession: vi.fn(async (row: any) => {
      sessions.set(row.sessionId, row);
    }),
    upsertEvent: vi.fn(async (_msg: any, row: any) => {
      sessions.set(row.sessionId, row);
    }),
    archiveSession: vi.fn(async () => 'hist-1'),
    readArchive: vi.fn(async (scope: string, sessionId: string) => {
      return archives.get(archiveKey(scope, sessionId)) ?? null;
    }),
    commitArchiveRevision: vi.fn(
      async (input: CommitArchiveInput): Promise<CommitArchiveResult> => {
        const key = archiveKey(input.scope, input.sessionId);
        const current = archives.get(key);
        const currentRev = current?.revision ?? 0;
        if (currentRev !== input.expectedRevision) {
          return { committed: false, reason: 'conflict' };
        }
        const nextRev = input.expectedRevision + 1;
        const now = new Date();
        archives.set(key, {
          id: `arc-${nextRev}`,
          scope: input.scope,
          sessionId: input.sessionId,
          revision: nextRev,
          destinationId: input.destinationId,
          objectKey: input.objectKey,
          objectVersion: input.objectVersion ?? null,
          relativePath: input.relativePath,
          sha256: input.sha256,
          sizeBytes: input.sizeBytes,
          coveredSeq: input.coveredSeq,
          formatGeneration: input.formatGeneration ?? null,
          attachments: [...input.attachments],
          provenance: input.provenance,
          status: 'committed',
          blockedReason: null,
          cleanupWatermark: null,
          createdAt: current?.createdAt ?? now,
          updatedAt: now,
        });
        return { committed: true, revision: nextRev };
      },
    ),
    recordArchiveBlocked: vi.fn(async (scope: string, sessionId: string, reason: string) => {
      const key = archiveKey(scope, sessionId);
      const current = archives.get(key);
      if (current) {
        archives.set(key, { ...current, status: 'blocked', blockedReason: reason });
      }
    }),
    pruneArchivedMessages: vi.fn(
      async (input: PruneArchivedMessagesInput): Promise<PruneArchivedMessagesResult> => {
        const key = archiveKey(input.scope, input.sessionId);
        const current = archives.get(key);
        if (current?.status !== 'committed' || !current.objectKey) {
          return {
            prunedCount: 0,
            cleanupWatermark: null,
            skippedReason: 'not-committed' as const,
          };
        }
        if (current.revision !== input.expectedRevision) {
          return {
            prunedCount: 0,
            cleanupWatermark: current.cleanupWatermark ?? null,
            skippedReason: 'revision-mismatch' as const,
          };
        }
        archives.set(key, { ...current, cleanupWatermark: input.coveredSeq });
        return { prunedCount: 1, cleanupWatermark: input.coveredSeq };
      },
    ),
  } satisfies StorageBackend & {
    archives: Map<string, SessionArchiveRecord>;
    sessions: Map<string, any>;
  };
  return backend;
}

function createDiskAttachmentStore(rootDir: string): NativeAttachmentStoreLike {
  const imagePath = (ref: any) => join(rootDir, 'attachments', 'v1', 'images', ref.attachmentId);
  const filePath = (ref: any) => join(rootDir, 'attachments', 'v1', 'files', ref.attachmentId);
  return {
    imageHostPath: (ref) => imagePath(ref),
    fileHostPath: (ref) => filePath(ref),
    readImage: async (ref) => {
      const data = new Uint8Array(await readFile(imagePath(ref)));
      if (data.byteLength !== ref.bytes || sha256(data) !== ref.attachmentId) {
        throw new Error('corrupt image');
      }
      return { data, ref };
    },
    readFileStream: async function* (ref) {
      const data = new Uint8Array(await readFile(filePath(ref)));
      if (data.byteLength !== ref.bytes || sha256(data) !== ref.attachmentId) {
        throw new Error('corrupt file');
      }
      yield data;
    },
  };
}

async function buildNativeSession(id: string, cwd: string, populate: (session: Session) => void) {
  const seedCtx = new Context();
  try {
    new PersistedSessionDataService(seedCtx);
    const session = Session.fromData(
      await seedCtx.sessionData.create({
        version: SESSION_FORMAT_VERSION,
        id: SessionId(id),
        cwd,
        createdAt: 1700000000000,
        isSeeded: false,
        delegationDepth: 0,
      }),
      { mode: 'create' },
    );
    populate(session);
    return { header: session.header, events: session.snapshotEvents() };
  } finally {
    await seedCtx.fiber.dispose();
  }
}

describe('dsh-storage verified whole-file archival (Delivery 2)', () => {
  let ctx: Context;
  let tempRoot: string;

  beforeEach(async () => {
    ctx = new Context();
    tempRoot = await mkdtemp(join(tmpdir(), 'dsh-storage-archive-'));
    onTestFinished(async () => {
      await ctx.fiber.dispose();
      await rm(tempRoot, { recursive: true, force: true });
    });
    vi.restoreAllMocks();
  });

  it('rejects pruneArchivedMessages when archive is disabled and never touches archive table when off', () => {
    const backend = createArchiveMemoryBackend('off');
    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);

    expect(() =>
      apply(ctx, {
        enabled: true,
        database: { enabled: false, provider: 'sqlite', url: '' },
        archive: { enabled: false, retention: { pruneArchivedMessages: true } },
      }),
    ).toThrow(/pruneArchivedMessages/i);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: false },
    });
    expect(backend.readArchive).not.toHaveBeenCalled();
  });

  it('S3ArchiveTransport dynamically imports SDK only on first use and never passes Range', async () => {
    const sent: any[] = [];
    const destroy = vi.fn();
    const fakeSdk = {
      S3Client: class {
        constructor(public opts: any) {}
        send = vi.fn(async (cmd: any) => {
          sent.push(cmd);
          if (cmd._type === 'put') return { VersionId: 'ver-1', ETag: '"e1"' };
          if (cmd._type === 'get') {
            if (cmd.input.Key === 'missing') {
              const err: any = new Error('not found');
              err.$metadata = { httpStatusCode: 404 };
              throw err;
            }
            return {
              Body: { transformToByteArray: async () => new Uint8Array([1, 2, 3]) },
              VersionId: 'ver-1',
            };
          }
          if (cmd._type === 'head') return { ContentLength: 3, VersionId: 'ver-1' };
          return {};
        });
        destroy = destroy;
      },
      PutObjectCommand: class {
        _type = 'put';
        constructor(public input: any) {}
      },
      GetObjectCommand: class {
        _type = 'get';
        constructor(public input: any) {}
      },
      HeadObjectCommand: class {
        _type = 'head';
        constructor(public input: any) {}
      },
    };
    const loadSdk = vi.fn(async () => fakeSdk);
    const transport = new S3ArchiveTransport(
      {
        endpoint: 'http://localhost:9000',
        region: 'us-east-1',
        bucket: 'test-bucket',
        prefix: 'sessions/',
        forcePathStyle: true,
        accessKeyId: 'ak',
        secretAccessKey: 'sk',
        sessionToken: '',
      },
      loadSdk,
    );

    // Constructing transport does not load SDK until an operation runs.
    expect(loadSdk).not.toHaveBeenCalled();

    const put = await transport.putObject({ key: 'k1', body: new Uint8Array([1, 2, 3]) });
    expect(loadSdk).toHaveBeenCalledTimes(1);
    expect(put.versionId).toBe('ver-1');

    const got = await transport.getObject({ key: 'k1', versionId: 'ver-1' });
    expect(got?.body).toEqual(new Uint8Array([1, 2, 3]));
    expect(sent.find((c) => c._type === 'get').input.Range).toBeUndefined();

    expect(await transport.getObject({ key: 'missing' })).toBeNull();
    expect(await transport.headObject({ key: 'k1' })).toEqual({
      exists: true,
      sizeBytes: 3,
      versionId: 'ver-1',
    });

    await transport.close();
    expect(destroy).toHaveBeenCalledTimes(1);
  });

  it('round-trips a real native JSONL session through an injected transport without S3 SDK, skips unchanged uploads, and restores on cold miss', async () => {
    const persistenceRoot = join(tempRoot, 'sessions');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'zstd' });
    const persistence = ctx.get('sessionPersistence')!;

    const backend = createArchiveMemoryBackend('roundtrip');
    const transport = createMemoryTransport();

    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, targetId: 'db-1', release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveTransport', transport);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    // Create a genuine native DSH session log.
    const sessionId = SessionId('session-rt-1');
    const built = await buildNativeSession(sessionId, tempRoot, (session) => {
      session.append('turn/start', { turn: 1 });
      session.append(
        'user/message',
        {
          id: 'u1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'hello native world' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const handle = await persistence.create(built.header);
    await handle.append(built.events);
    await handle.flush();
    await handle.close();

    const statBefore = await persistence.stat(sessionId);
    expect(statBefore?.location?.path).toBeTruthy();
    const originalBytes = new Uint8Array(await readFile(statBefore!.location!.path));
    const originalHash = sha256(originalBytes);

    const service = ctx.get('dshStorage')!;
    service.bindSession({ id: sessionId }, 'scope-a');

    // First sync commits revision 1.
    const sync1 = await service.requestSync(sessionId, { scope: 'scope-a' });
    expect(sync1.status).toBe('committed');
    if (sync1.status === 'committed') {
      expect(sync1.revision).toBe(1);
    }
    expect(transport.putObject).toHaveBeenCalledTimes(1);

    // Second sync with unchanged file skips upload.
    const sync2 = await service.requestSync(sessionId, { scope: 'scope-a' });
    expect(sync2).toEqual({ status: 'unchanged', revision: 1 });
    expect(transport.putObject).toHaveBeenCalledTimes(1);

    // Warm/local hit performs zero downloads.
    const warm = await service.prepareSession(sessionId, { scope: 'scope-a' });
    expect(warm.state).toBe('local-ready');
    expect(transport.getObject).not.toHaveBeenCalled();

    // Simulate ephemeral worker loss: delete local native file.
    await unlink(statBefore!.location!.path);
    expect(await persistence.stat(sessionId)).toBeUndefined();

    // Cold prepare downloads whole file, verifies hash, installs atomically, and reopens via unmodified DSH.
    const cold = await service.prepareSession(sessionId, { scope: 'scope-a' });
    expect(cold.state).toBe('restored-from-archive');
    expect(transport.getObject).toHaveBeenCalledTimes(1);

    const restoredStat = await persistence.stat(sessionId);
    expect(restoredStat?.location?.path).toBe(statBefore!.location!.path);
    const restoredBytes = new Uint8Array(await readFile(restoredStat!.location!.path));
    expect(sha256(restoredBytes)).toBe(originalHash);

    const reopened = await persistence.open(sessionId, 'read');
    try {
      const read = await reopened.read();
      expect(read.events.map((e: any) => e.seq)).toEqual([0, 1]);
    } finally {
      await reopened.close();
    }
  });

  it('syncs authorized image and file attachments byte-for-byte, ignores canceled uploads, deduplicates by scope, and restores on local loss', async () => {
    const persistenceRoot = join(tempRoot, 'sessions');
    const attachmentRoot = join(tempRoot, 'att');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;
    const attachmentStore = createDiskAttachmentStore(attachmentRoot);

    const imgBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 1, 2, 3, 4]);
    const fileBytes = new Uint8Array(Buffer.from('plain attachment file bytes'));
    const canceledBytes = new Uint8Array(Buffer.from('canceled upload never referenced'));
    const imgId = sha256(imgBytes);
    const fileId = sha256(fileBytes);
    const canceledId = sha256(canceledBytes);

    const imgRef = {
      attachmentId: imgId,
      mediaType: 'image/png',
      bytes: imgBytes.byteLength,
      width: 4,
      height: 4,
      name: 'pic.png',
    };
    const fileRef = {
      attachmentId: fileId,
      name: 'doc.txt',
      bytes: fileBytes.byteLength,
    };

    // Write native attachment files on disk (including an unreferenced canceled upload).
    const imgHostPath = attachmentStore.imageHostPath(imgRef)!;
    const fileHostPath = attachmentStore.fileHostPath(fileRef)!;
    const canceledPath = attachmentStore.fileHostPath({ attachmentId: canceledId })!;
    await writeFile(join(tempRoot, 'dummy'), ''); // ensure root exists
    const { mkdir } = await import('node:fs/promises');
    await mkdir(join(attachmentRoot, 'attachments', 'v1', 'images'), { recursive: true });
    await mkdir(join(attachmentRoot, 'attachments', 'v1', 'files'), { recursive: true });
    await writeFile(imgHostPath, imgBytes);
    await writeFile(fileHostPath, fileBytes);
    await writeFile(canceledPath, canceledBytes);

    const backend = createArchiveMemoryBackend('att');
    const transport = createMemoryTransport();
    ctx.provide('attachments' as any, attachmentStore);
    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveTransport', transport);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const sessionId = SessionId('sess-att-1');
    const built = await buildNativeSession(sessionId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'u1' as any,
          role: 'user',
          content: [
            { type: 'image', attachment: imgRef },
            { type: 'file', attachment: fileRef },
          ],
          source: { kind: 'user' },
        } as any,
        { surfaceOp: 'append' },
      );
    });
    const handle = await persistence.create(built.header);
    await handle.append(built.events);
    await handle.flush();
    await handle.close();

    const service = ctx.get('dshStorage')!;
    service.bindSession({ id: sessionId }, 'scope-att');
    const synced = await service.requestSync(sessionId, { scope: 'scope-att' });
    expect(synced.status).toBe('committed');

    // Only referenced image & file were uploaded; canceled upload was ignored.
    const uploadedKeys = [...transport.objects.keys()];
    expect(uploadedKeys.some((k) => k.includes(imgId))).toBe(true);
    expect(uploadedKeys.some((k) => k.includes(fileId))).toBe(true);
    expect(uploadedKeys.some((k) => k.includes(canceledId))).toBe(false);

    // Local hit performs zero downloads.
    const localHit = await service.ensureLocalAttachment(
      sessionId,
      { kind: 'image', ref: imgRef },
      { scope: 'scope-att' },
    );
    expect(localHit).toEqual({ restored: false, hostPath: imgHostPath });
    expect(transport.getObject).not.toHaveBeenCalled();

    // Unauthorized attachment reference is rejected even if file exists on disk.
    await expect(
      service.ensureLocalAttachment(
        sessionId,
        {
          kind: 'file',
          ref: { attachmentId: canceledId, name: 'x', bytes: canceledBytes.byteLength },
        },
        { scope: 'scope-att' },
      ),
    ).rejects.toThrow(/not authorized/i);

    // Delete both local attachment files -> ensureLocalAttachment restores exact bytes.
    await unlink(imgHostPath);
    await unlink(fileHostPath);

    const restoredImg = await service.ensureLocalAttachment(
      sessionId,
      { kind: 'image', ref: imgRef },
      { scope: 'scope-att' },
    );
    expect(restoredImg).toEqual({ restored: true, hostPath: imgHostPath });
    expect(new Uint8Array(await readFile(imgHostPath))).toEqual(imgBytes);

    const restoredFile = await service.ensureLocalAttachment(
      sessionId,
      { kind: 'file', ref: fileRef },
      { scope: 'scope-att' },
    );
    expect(restoredFile).toEqual({ restored: true, hostPath: fileHostPath });
    expect(new Uint8Array(await readFile(fileHostPath))).toEqual(fileBytes);

    // Compaction snapshot preserves typed attachment references in metadata while keeping legacy Content[].
    const snap = compressionSnapshot(
      {
        id: sessionId,
        deriveMessages: () => [
          {
            role: 'user',
            content: [
              { type: 'image', attachment: imgRef },
              { type: 'file', attachment: fileRef },
            ],
          },
        ],
      },
      { type: 'compaction/end', seq: 2, time: 2000, data: { compactionId: 'c1', turn: 0 } },
    )!;
    expect(snap.metadata?.attachments).toEqual([
      { kind: 'image', ref: imgRef },
      { kind: 'file', ref: fileRef },
    ]);
  });

  it('fails closed when dshArchiveResolver fails and handles CAS revision conflicts safely', async () => {
    const persistenceRoot = join(tempRoot, 'sessions');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;

    const backend = createArchiveMemoryBackend('cas');
    const transportA = createMemoryTransport();

    const archiveResolver: DshArchiveResolverService = {
      leaseDestination: vi.fn(async (scope) => {
        if (scope === 'scope-ok') {
          return { destinationId: 'dest-a', prefix: 'tenant-a/', transport: transportA };
        }
        return null;
      }),
    };
    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveResolver', archiveResolver);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: {
        enabled: true,
        provider: 's3',
        persistenceRoot,
        s3: { bucket: 'should-never-fallback' },
      },
    });

    const sessionId = SessionId('sess-cas');
    const built = await buildNativeSession(sessionId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'u1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'v1' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const handle = await persistence.create(built.header);
    await handle.append(built.events);
    await handle.flush();
    await handle.close();

    const service = ctx.get('dshStorage')!;

    // Unresolved archive scope fails closed and never falls back to default bucket.
    await expect(
      service.requestSync(sessionId, { scope: 'scope-missing', localScopeVerified: true }),
    ).rejects.toThrow(/no destination/i);

    // Simulate a competing revision committing right before CAS update.
    const originalCommit = backend.commitArchiveRevision.getMockImplementation()!;
    backend.commitArchiveRevision.mockImplementationOnce(async (input) => {
      // Another worker wins revision 1 first.
      await originalCommit({ ...input, objectKey: 'winner-key-rev-1' });
      // Our stale expectedRevision=0 now loses CAS.
      return originalCommit(input);
    });

    const outcome = await service.requestSync(sessionId, {
      scope: 'scope-ok',
      localScopeVerified: true,
    });
    expect(outcome).toEqual({ status: 'conflict' });
    // Committed winner pointer remains intact.
    expect(backend.archives.get('scope-ok\0sess-cas')?.objectKey).toBe('winner-key-rev-1');
  });

  it('supports verified initial SQL reconstruction, rejects gaps, and proves new sessions', async () => {
    const persistenceRoot = join(tempRoot, 'sessions');
    const storagePersistence = await import('../persistence.js');
    await storagePersistence.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;

    const backend = createArchiveMemoryBackend('seed');
    const transport = createMemoryTransport();
    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveTransport', transport);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const service = ctx.get('dshStorage')!;

    // 1. Absent SQL rows alone cannot prove a new session; explicit host attestation is required.
    expect((await service.prepareSession('brand-new', { scope: 'scope-a' })).state).toBe('gap');
    expect(
      await service.prepareSession('brand-new', { scope: 'scope-a', isKnownNewSession: true }),
    ).toEqual({
      state: 'new-session',
    });

    // 2. Incomplete / pruned / summary-only SQL projection returns gap and writes nothing locally.
    backend.sessions.set('gapped-session', { sessionId: 'gapped-session', messageCount: 5 });
    const gappedBuilt = await buildNativeSession('gapped-session', tempRoot, () => {});
    const gap = await service.prepareSession('gapped-session', {
      scope: 'scope-a',
      loadUnarchivedSqlSeed: async () => ({
        header: gappedBuilt.header,
        events: [],
        verifiedComplete: false,
        gapReason: 'summary-only recovery detected',
      }),
    });
    expect(gap).toEqual({ state: 'gap', reason: 'summary-only recovery detected' });
    expect(await persistence.stat('gapped-session' as any)).toBeUndefined();

    // 3. Complete, uncompacted SQL projection reconstructs and verifies via native reopen.
    const seedId = SessionId('seed-session');
    const seedBuilt = await buildNativeSession(seedId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'u1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'seeded' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const reconstructed = await service.prepareSession(seedId, {
      scope: 'scope-a',
      loadUnarchivedSqlSeed: async () => ({
        header: seedBuilt.header,
        events: seedBuilt.events,
        verifiedComplete: true,
      }),
    });
    expect(reconstructed).toEqual({ state: 'reconstructed-from-sql' });
    expect(await persistence.stat(seedId)).toBeDefined();

    // First sync after SQL reconstruction preserves `sql-seed` provenance automatically.
    const firstSeedSync = await service.requestSync(seedId, { scope: 'scope-a' });
    expect(firstSeedSync.status).toBe('committed');
    expect(backend.archives.get(`scope-a\0${seedId}`)?.provenance).toBe('sql-seed');
  });

  it('refuses replacing a committed archive with a shorter log, rejects corrupt downloads without leaving files, and enforces child parent ownership', async () => {
    const persistenceRoot = join(tempRoot, 'sessions');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;

    const backend = createArchiveMemoryBackend('guard');
    const transport = createMemoryTransport();
    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveTransport', transport);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const sessionId = SessionId('sess-guard');
    const built = await buildNativeSession(sessionId, tempRoot, (session) => {
      session.append('turn/start', { turn: 1 });
      session.append(
        'user/message',
        {
          id: 'u1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'first' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const handle = await persistence.create(built.header);
    await handle.append(built.events);
    await handle.flush();
    await handle.close();

    const service = ctx.get('dshStorage')!;
    service.bindSession({ id: sessionId }, 'scope-a');
    const committed = await service.requestSync(sessionId, { scope: 'scope-a' });
    expect(committed.status).toBe('committed');

    // Pretend committed archive already covers seq 10 -> syncing local seq 1 must be blocked,
    // and must keep the committed archive status intact.
    const existing = backend.archives.get('scope-a\0sess-guard')!;
    backend.archives.set('scope-a\0sess-guard', { ...existing, coveredSeq: 10 });

    const blocked = await service.requestSync(sessionId, { scope: 'scope-a' });
    expect(blocked.status).toBe('blocked');
    expect(backend.archives.get('scope-a\0sess-guard')?.revision).toBe(1);

    // Corrupt the stored object bytes in transport and delete local file -> prepareSession fails checksum
    // and leaves no corrupt file on disk.
    const statBefore = await persistence.stat(sessionId);
    await unlink(statBefore!.location!.path);
    const storedObj = transport.objects.get(existing.objectKey)!;
    transport.objects.set(existing.objectKey, {
      ...storedObj,
      body: new Uint8Array(Buffer.from('corrupted bytes')),
    });

    await expect(
      service.prepareSession(sessionId, { scope: 'scope-a', maxDownloadRetries: 0 }),
    ).rejects.toThrow(/checksum|size/i);
    expect(await persistence.stat(sessionId)).toBeUndefined();

    // Restore valid bytes and archive metadata before verifying expectedParentSessionId mismatch fails closed.
    transport.objects.set(existing.objectKey, storedObj);
    backend.archives.set('scope-a\0sess-guard', existing);
    backend.sessions.set(sessionId, {
      sessionId,
      metadata: { 'dsh-storage:parentSessionId': 'real-parent' },
    });
    await expect(
      service.prepareSession(sessionId, {
        scope: 'scope-a',
        expectedParentSessionId: 'wrong-parent',
      }),
    ).rejects.toThrow(/parent mismatch/i);
  });

  it('coalesces concurrent requestSync without detached extra passes and preserves typed attachments in incremental projections', async () => {
    const persistenceRoot = join(tempRoot, 'sessions');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;

    const backend = createArchiveMemoryBackend('coalesce');
    const transport = createMemoryTransport();

    let releaseFirstPut!: () => void;
    const firstPutBlocked = new Promise<void>((resolve) => {
      releaseFirstPut = resolve;
    });
    let markFirstPutEntered!: () => void;
    const firstPutEntered = new Promise<void>((resolve) => {
      markFirstPutEntered = resolve;
    });
    const origPut = transport.putObject.getMockImplementation()!;
    transport.putObject.mockImplementationOnce(async (params) => {
      markFirstPutEntered();
      await firstPutBlocked;
      return origPut(params);
    });

    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveTransport', transport);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const sessionId = SessionId('sess-coal');
    const built = await buildNativeSession(sessionId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'u1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'coalesce' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const handle = await persistence.create(built.header);
    await handle.append(built.events);
    await handle.flush();
    await handle.close();

    const service = ctx.get('dshStorage')!;
    service.bindSession({ id: sessionId }, 'scope-a');
    const p1 = service.requestSync(sessionId, { scope: 'scope-a' });
    await firstPutEntered;
    // Concurrent request while pass 1 is mid-upload sets rerun on the same tracked pass.
    const p2 = service.requestSync(sessionId, { scope: 'scope-a' });
    releaseFirstPut();

    const [r1, r2] = await Promise.all([p1, p2]);
    // Both resolve to the final pass outcome ('unchanged' on pass 2 after pass 1 committed), with only 1 upload.
    expect(r1).toEqual({ status: 'unchanged', revision: 1 });
    expect(r2).toEqual({ status: 'unchanged', revision: 1 });
    expect(transport.putObject).toHaveBeenCalledTimes(1);

    // Incremental projection on assistant/message preserves typed attachments in metadata.
    const { projectEvent } = await import('../projector.js');
    const fileRef = { attachmentId: 'abc123', name: 'report.pdf', bytes: 42 };
    const projected = projectEvent(
      { id: sessionId },
      {
        type: 'assistant/message',
        seq: 3,
        time: 1700000000300,
        data: {
          message: {
            id: 'a1',
            role: 'assistant',
            content: [
              { type: 'text', text: 'Here is the file' },
              { type: 'file', attachment: fileRef },
            ],
          },
        },
      },
      sessionId,
    );
    expect(projected?.metadata?.attachments).toEqual([{ kind: 'file', ref: fileRef }]);
  });

  it('survives full local directory wipe + restart, reuses manifest attachments on continuation sync, and enforces continuity, scope, checksum, and drain guards', async () => {
    const persistenceRoot = join(tempRoot, 'ephemeral', 'sessions');
    const attachmentRoot = join(tempRoot, 'ephemeral', 'att');
    const { mkdir } = await import('node:fs/promises');

    const imgBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 9, 8, 7, 6]);
    const imgId = sha256(imgBytes);
    const imgRef = {
      attachmentId: imgId,
      mediaType: 'image/png',
      bytes: imgBytes.byteLength,
      width: 2,
      height: 2,
      name: 'old.png',
    };

    const backend = createArchiveMemoryBackend('ephemeral-restart');
    // Transport without server-side checksums forces full readback SHA-256 verification.
    const transport = createMemoryTransport({ returnServerSha256: false });

    // --- Worker 1: create session with attachment, sync rev 1 ---
    const ctx1 = new Context();
    onTestFinished(() => ctx1.fiber.dispose());
    await jsonl.apply(ctx1, { root: persistenceRoot, compression: 'zstd' });
    const attStore1 = createDiskAttachmentStore(attachmentRoot);
    await mkdir(join(attachmentRoot, 'attachments', 'v1', 'images'), { recursive: true });
    await writeFile(attStore1.imageHostPath(imgRef)!, imgBytes);

    ctx1.provide('attachments' as any, attStore1);
    ctx1.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx1.provide('dshArchiveTransport', transport);
    apply(ctx1, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const sessionId = SessionId('sess-ephemeral');
    const built = await buildNativeSession(sessionId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'u1' as any,
          role: 'user',
          content: [{ type: 'image', attachment: imgRef }],
          source: { kind: 'user' },
        } as any,
        { surfaceOp: 'append' },
      );
    });
    const h1 = await ctx1.get('sessionPersistence')!.create(built.header);
    await h1.append(built.events);
    await h1.flush();
    await h1.close();

    ctx1.get('dshStorage')!.bindSession({ id: sessionId }, 'scope-a');
    const sync1 = await ctx1.get('dshStorage')!.requestSync(sessionId, { scope: 'scope-a' });
    expect(sync1.status).toBe('committed');

    // Cross-scope sync on the same local session file fails closed.
    await expect(
      ctx1.get('dshStorage')!.requestSync(sessionId, { scope: 'scope-b' }),
    ).rejects.toThrow(/different storage scope/i);

    await ctx1.fiber.dispose();

    // --- Wipe ENTIRE ephemeral local directory (both sessions and attachments) ---
    await rm(join(tempRoot, 'ephemeral'), { recursive: true, force: true });

    // --- Worker 2: fresh Context, cold prepare, continue writing WITHOUT fetching old attachment ---
    const ctx2 = new Context();
    onTestFinished(() => ctx2.fiber.dispose());
    await jsonl.apply(ctx2, { root: persistenceRoot, compression: 'zstd' });
    const attStore2 = createDiskAttachmentStore(attachmentRoot);
    ctx2.provide('attachments' as any, attStore2);
    ctx2.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx2.provide('dshArchiveTransport', transport);
    apply(ctx2, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const service2 = ctx2.get('dshStorage')!;

    // Continuity guard: if host trusted boundary is seq 5 while archive only covers seq 0 -> gap.
    const behindGap = await service2.prepareSession(sessionId, {
      scope: 'scope-a',
      expectedMinSeq: 5,
    });
    expect(behindGap.state).toBe('gap');

    // Concurrent prepare with wrong expectedParentSessionId rejects that caller even on warm root.
    await expect(
      service2.prepareSession(sessionId, {
        scope: 'scope-a',
        expectedParentSessionId: 'nonexistent-parent',
      }),
    ).rejects.toThrow(/parent mismatch/i);

    // Continue appending seq 1 while historical attachment `imgId` is still absent locally.
    const h2 = await ctx2.get('sessionPersistence')!.open(sessionId, 'write');
    await h2.append([
      {
        type: 'user/message',
        seq: 1,
        time: 1700000000500,
        surfaceOp: 'append',
        data: {
          id: 'u2' as any,
          role: 'user',
          content: [{ type: 'text', text: 'continued after wipe' }],
          source: { kind: 'user' },
        },
      } as any,
    ]);
    await h2.flush();
    await h2.close();

    // Revision 2 succeeds by reusing verified manifest entry for historical `imgId` without local file!
    const sync2 = await service2.requestSync(sessionId, { scope: 'scope-a' });
    expect(sync2.status).toBe('committed');
    if (sync2.status === 'committed') expect(sync2.revision).toBe(2);

    // Wipe again and verify cold restore brings back both seq 0 and seq 1 cleanly.
    await rm(join(tempRoot, 'ephemeral'), { recursive: true, force: true });
    const ctx3 = new Context();
    onTestFinished(() => ctx3.fiber.dispose());
    await jsonl.apply(ctx3, { root: persistenceRoot, compression: 'zstd' });
    ctx3.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx3.provide('dshArchiveTransport', transport);
    apply(ctx3, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const restored2 = await ctx3.get('dshStorage')!.prepareSession(sessionId, {
      scope: 'scope-a',
      expectedMinSeq: 1,
    });
    expect(restored2.state).toBe('restored-from-archive');

    const h3 = await ctx3.get('sessionPersistence')!.open(sessionId, 'read');
    try {
      const read = await h3.read(0, undefined);
      expect(read.events.map((e) => e.seq)).toEqual([0, 1]);
    } finally {
      await h3.close();
    }

    // Same-size corrupted upload detected via full readback before CAS.
    const corruptTransport = createMemoryTransport({ returnServerSha256: false });
    const origCorruptPut = corruptTransport.putObject.getMockImplementation()!;
    corruptTransport.putObject.mockImplementation(async (params: any) => {
      if (params.key.startsWith('sessions/')) {
        const flipped = new Uint8Array(params.body);
        flipped[0] ^= 0xff;
        corruptTransport.objects.set(params.key, {
          body: flipped,
          versionId: 'v-bad',
        });
        return { versionId: 'v-bad', etag: '"v-bad"' };
      }
      return origCorruptPut(params);
    });
    await mkdir(join(attachmentRoot, 'attachments', 'v1', 'images'), { recursive: true });
    await writeFile(attStore1.imageHostPath(imgRef)!, imgBytes);
    const ctx4 = new Context();
    onTestFinished(() => ctx4.fiber.dispose());
    await jsonl.apply(ctx4, { root: persistenceRoot, compression: 'zstd' });
    const backend4 = createArchiveMemoryBackend('corrupt-put');
    ctx4.provide('attachments' as any, attStore1);
    ctx4.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend: backend4, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx4.provide('dshArchiveTransport', corruptTransport);
    apply(ctx4, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: {
        enabled: true,
        provider: 'custom',
        persistenceRoot,
        triggers: { turnDebounceMs: 60_000 },
      },
    });
    // Triggering drainArchive on a CAS conflict must surface the failure.
    const service4 = ctx4.get('dshStorage')!;
    service4.bindSession({ id: sessionId }, 'scope-a');
    await expect(service4.requestSync(sessionId, { scope: 'scope-a' })).rejects.toThrow(
      /checksum verification/i,
    );
    expect(backend4.archives.size).toBe(0);

    // Queued debounced sync hitting a CAS conflict must reject `drainArchive()`.
    const backend5 = createArchiveMemoryBackend('drain-conflict');
    backend5.commitArchiveRevision.mockResolvedValue({ committed: false, reason: 'conflict' });
    const ctx5 = new Context();
    onTestFinished(() => ctx5.fiber.dispose());
    await jsonl.apply(ctx5, { root: persistenceRoot, compression: 'zstd' });
    ctx5.provide('attachments' as any, attStore1);
    ctx5.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend: backend5, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx5.provide('dshArchiveTransport', transport);
    apply(ctx5, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: {
        enabled: true,
        provider: 'custom',
        persistenceRoot,
        triggers: { turnDebounceMs: 60_000 },
      },
    });
    const service5 = ctx5.get('dshStorage')!;
    const liveSess = { id: sessionId };
    service5.bindSession(liveSess, 'scope-a');
    ctx5.emit(
      'session/event',
      liveSess as any,
      { type: 'turn/end', seq: 2, time: 1, data: {} } as any,
    );
    await ctx5.parallel('session/flush', liveSess as any);
    await expect(service5.drainArchive()).rejects.toThrow(/conflict/i);
  });

  it('blocks concurrent cross-scope prepare, isolates per-caller isKnownNewSession, republishes repaired attachment versions, surfaces attachment-only drain failures, and runs archive triggers despite SQL failures', async () => {
    const persistenceRoot = join(tempRoot, 'edge', 'sessions');
    const attachmentRoot = join(tempRoot, 'edge', 'att');
    const { mkdir } = await import('node:fs/promises');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;
    const attStore = createDiskAttachmentStore(attachmentRoot);

    const fileBytes = new Uint8Array(Buffer.from('attachment-repair-test'));
    const fileId = sha256(fileBytes);
    const fileRef = { attachmentId: fileId, name: 'r.txt', bytes: fileBytes.byteLength };
    await mkdir(join(attachmentRoot, 'attachments', 'v1', 'files'), { recursive: true });
    await writeFile(attStore.fileHostPath(fileRef)!, fileBytes);

    const backend = createArchiveMemoryBackend('edges');
    const transport = createMemoryTransport();

    ctx.provide('attachments' as any, attStore);
    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveTransport', transport);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: {
        enabled: true,
        provider: 'custom',
        persistenceRoot,
        triggers: { turnDebounceMs: 60_000, compaction: true },
      },
    });

    const service = ctx.get('dshStorage')!;

    // 1. Concurrent prepare with { isKnownNewSession: true } vs {} must evaluate per caller.
    const [rKnown, rUnknown] = await Promise.all([
      service.prepareSession('empty-race', { scope: 'scope-a', isKnownNewSession: true }),
      service.prepareSession('empty-race', { scope: 'scope-a' }),
    ]);
    expect(rKnown).toEqual({ state: 'new-session' });
    expect(rUnknown.state).toBe('gap');

    // 2. Concurrent first prepares for scopes A and B on the same session ID must reject the second scope.
    const raceResults = await Promise.allSettled([
      service.prepareSession('cross-race', { scope: 'scope-a', isKnownNewSession: true }),
      service.prepareSession('cross-race', { scope: 'scope-b', isKnownNewSession: true }),
    ]);
    expect(raceResults.filter((r) => r.status === 'fulfilled')).toHaveLength(1);
    expect(raceResults.filter((r) => r.status === 'rejected')).toHaveLength(1);

    // 3. Repairing a missing attachment version advances manifest revision (never returns `unchanged`).
    const repairId = SessionId('sess-repair-att');
    const built = await buildNativeSession(repairId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'u1' as any,
          role: 'user',
          content: [{ type: 'file', attachment: fileRef }],
          source: { kind: 'user' },
        } as any,
        { surfaceOp: 'append' },
      );
    });
    const h = await persistence.create(built.header);
    await h.append(built.events);
    await h.flush();
    await h.close();

    service.bindSession({ id: repairId }, 'scope-a');
    const s1 = await service.requestSync(repairId, { scope: 'scope-a' });
    expect(s1.status).toBe('committed');
    const rev1Entry = backend.archives.get(`scope-a\0${repairId}`)!.attachments[0];
    expect(rev1Entry.objectVersion).toBeTruthy();

    // Delete the attachment object from remote storage -> next sync repairs it with a new objectVersion
    // and MUST publish revision 2 instead of returning `unchanged`.
    transport.objects.delete(rev1Entry.objectKey);
    const s2 = await service.requestSync(repairId, { scope: 'scope-a' });
    expect(s2.status).toBe('committed');
    if (s2.status === 'committed') expect(s2.revision).toBe(2);
    const rev2Entry = backend.archives.get(`scope-a\0${repairId}`)!.attachments[0];
    expect(rev2Entry.objectVersion).not.toBe(rev1Entry.objectVersion);

    // 4. SQL write failure on turn/end must NOT block archive trigger, and immediate drainArchive()
    //    observes the scheduled job right after emit.
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    backend.readArchive.mockClear();
    backend.upsertEvent.mockClear();
    backend.upsertEvent.mockRejectedValueOnce(new Error('transient SQL failure'));
    const live = { id: repairId };
    service.bindSession(live, 'scope-a');
    ctx.emit('session/event', live as any, { type: 'turn/end', seq: 5, time: 1, data: {} } as any);
    // Call drainArchive immediately without waiting for SQL queue first.
    await service.drainArchive();
    expect(backend.readArchive).toHaveBeenCalledWith('scope-a', repairId);
    // Wait for the SQL mirror queue and confirm the injected SQL failure actually ran and logged.
    await ctx.parallel('session/flush', live as any);
    expect(backend.upsertEvent).toHaveBeenCalledTimes(1);
    expect(errorSpy).toHaveBeenCalledWith(
      expect.stringContaining('[dsh-storage]'),
      expect.objectContaining({ message: 'transient SQL failure' }),
    );

    // 5. Event-driven attachment PUT failure stays non-throwing on emit, but surfaces in drainArchive().
    const failingFileBytes = new Uint8Array(Buffer.from('fail-att-put'));
    const failingFileId = sha256(failingFileBytes);
    const failingRef = {
      attachmentId: failingFileId,
      name: 'fail.txt',
      bytes: failingFileBytes.byteLength,
    };
    await writeFile(attStore.fileHostPath(failingRef)!, failingFileBytes);
    transport.putObject.mockRejectedValueOnce(new Error('attachment S3 outage'));

    ctx.emit(
      'session/event',
      live as any,
      {
        type: 'user/message',
        seq: 6,
        time: 2,
        data: {
          id: 'u-fail',
          role: 'user',
          content: [{ type: 'file', attachment: failingRef }],
          source: { kind: 'user' },
        },
      } as any,
    );
    await expect(service.drainArchive()).rejects.toThrow(/attachment S3 outage/i);
  });

  it('requires proven ownership before requestSync, blocks concurrent cross-scope requestSync, and rejects pre-aborted signals before starting work', async () => {
    const persistenceRoot = join(tempRoot, 'ownership', 'sessions');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;

    const backend = createArchiveMemoryBackend('ownership');
    const transportA = createMemoryTransport();
    const transportB = createMemoryTransport();
    const archiveResolver: DshArchiveResolverService = {
      leaseDestination: vi.fn(async (scope) => ({
        destinationId: scope === 'scope-a' ? 'dest-a' : 'dest-b',
        prefix: `${scope}/`,
        transport: scope === 'scope-a' ? transportA : transportB,
      })),
    };

    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveResolver', archiveResolver);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const sessionId = SessionId('sess-cross-sync');
    const built = await buildNativeSession(sessionId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'u1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'ownership-guard' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const h = await persistence.create(built.header);
    await h.append(built.events);
    await h.flush();
    await h.close();

    const service = ctx.get('dshStorage')!;

    // 1. Direct requestSync without proven ownership fails closed before reading/uploading.
    await expect(service.requestSync(sessionId, { scope: 'scope-a' })).rejects.toThrow(/unproven/i);
    expect(transportA.putObject).not.toHaveBeenCalled();

    // 2. Concurrent first requestSync for scopes A and B on the same session ID must reject the second scope
    //    synchronously and upload to only one destination.
    const syncRace = await Promise.allSettled([
      service.requestSync(sessionId, { scope: 'scope-a', localScopeVerified: true }),
      service.requestSync(sessionId, { scope: 'scope-b', localScopeVerified: true }),
    ]);
    expect(syncRace.filter((r) => r.status === 'fulfilled')).toHaveLength(1);
    expect(syncRace.filter((r) => r.status === 'rejected')).toHaveLength(1);
    expect(transportA.putObject.mock.calls.length + transportB.putObject.mock.calls.length).toBe(1);
    expect(transportB.putObject).not.toHaveBeenCalled();

    // 3. Pre-aborted signals reject before starting any sync pass or cold restore download.
    transportA.putObject.mockClear();
    transportA.getObject.mockClear();
    const preAborted = AbortSignal.abort(new Error('caller-already-aborted'));

    await expect(
      service.requestSync(sessionId, { scope: 'scope-a', signal: preAborted }),
    ).rejects.toThrow(/caller-already-aborted/);
    expect(transportA.putObject).not.toHaveBeenCalled();

    const stat = await persistence.stat(sessionId);
    await unlink(stat!.location!.path);
    await expect(
      service.prepareSession(sessionId, { scope: 'scope-a', signal: preAborted }),
    ).rejects.toThrow(/caller-already-aborted/);
    expect(transportA.getObject).not.toHaveBeenCalled();

    // No detached background work was scheduled by the pre-aborted calls.
    await service.drainArchive();
    expect(transportA.putObject).not.toHaveBeenCalled();
    expect(transportA.getObject).not.toHaveBeenCalled();
  });

  it('archives changed child sessions independently without compaction, does not block drainArchive on unrelated SQL writes, and authorizes prepared historical attachments', async () => {
    const persistenceRoot = join(tempRoot, 'isolation', 'sessions');
    const attachmentRoot = join(tempRoot, 'isolation', 'att');
    const { mkdir } = await import('node:fs/promises');
    const storagePersistence = await import('../persistence.js');
    await storagePersistence.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;
    const attStore = createDiskAttachmentStore(attachmentRoot);

    const allowedBytes = new Uint8Array(Buffer.from('historical-seed-attachment'));
    const unrelatedBytes = new Uint8Array(Buffer.from('unrelated-attachment-on-disk'));
    const allowedId = sha256(allowedBytes);
    const unrelatedId = sha256(unrelatedBytes);
    const allowedRef = {
      attachmentId: allowedId,
      name: 'seed.txt',
      bytes: allowedBytes.byteLength,
    };
    const unrelatedRef = {
      attachmentId: unrelatedId,
      name: 'other.txt',
      bytes: unrelatedBytes.byteLength,
    };
    await mkdir(join(attachmentRoot, 'attachments', 'v1', 'files'), { recursive: true });
    await writeFile(attStore.fileHostPath(allowedRef)!, allowedBytes);
    await writeFile(attStore.fileHostPath(unrelatedRef)!, unrelatedBytes);

    const backend = createArchiveMemoryBackend('isolation');
    const transport = createMemoryTransport();
    ctx.provide('attachments' as any, attStore);
    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveTransport', transport);

    // Default triggers: compaction=true, sessionRollover=true, turnDebounceMs=0 (no global turn backup).
    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const service = ctx.get('dshStorage')!;

    // 1. P1: Uncompacted child session syncs independently on completion + dispose without global turn backups.
    const childId = SessionId('child-uncompacted');
    const childBuilt = await buildNativeSession(childId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'cu1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'child task' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const ch = await persistence.create(childBuilt.header);
    await ch.append(childBuilt.events);
    await ch.flush();
    await ch.close();

    const childSess = { id: childId };
    service.bindSession(childSess, 'scope-a');
    ctx.emit(
      'session/event',
      childSess as any,
      {
        type: 'subagent/descriptor',
        seq: 1,
        time: 100,
        data: { version: 1, mode: 'subagent', provider: 'test', label: 'worker' },
      } as any,
    );
    ctx.emit(
      'session/event',
      childSess as any,
      { type: 'turn/end', seq: 2, time: 101, data: {} } as any,
    );
    ctx.emit('session/disposed', childSess as any);
    await service.drainArchive();

    expect(transport.putObject).toHaveBeenCalledTimes(1);
    expect(backend.archives.get(`scope-a\0${childId}`)?.revision).toBe(1);

    // A regular root session with default turnDebounceMs=0 still does NOT trigger per-turn backup.
    const rootId = SessionId('root-no-turn-backup');
    const rootSess = { id: rootId };
    service.bindSession(rootSess, 'scope-a');
    ctx.emit(
      'session/event',
      rootSess as any,
      { type: 'turn/end', seq: 1, time: 102, data: {} } as any,
    );
    await service.drainArchive();
    expect(transport.putObject).toHaveBeenCalledTimes(1);

    // 2. P2: Unrelated stalled SQL mirror write (e.g. session/title) MUST NOT block drainArchive().
    let releaseHungSql!: () => void;
    const hungSql = new Promise<void>((resolve) => {
      releaseHungSql = resolve;
    });
    const origUpsert = backend.upsertEvent.getMockImplementation()!;
    backend.upsertEvent.mockImplementationOnce(async (msg, sess) => {
      await hungSql;
      return origUpsert(msg, sess);
    });
    const slowTenantSess = { id: 'slow-tenant-session' };
    service.bindSession(slowTenantSess, 'scope-slow');
    ctx.emit(
      'session/event',
      slowTenantSess as any,
      { type: 'session/title', seq: 1, time: 200, data: { title: 'Slow Title' } } as any,
    );
    // drainArchive resolves immediately while the unrelated SQL upsert is still pending.
    let drainResolved = false;
    const drainPromise = service.drainArchive().then(() => {
      drainResolved = true;
    });
    await drainPromise;
    expect(drainResolved).toBe(true);
    // Release the hung SQL task so test teardown shutdown finishes cleanly.
    releaseHungSql();

    // 3. P2: Verified SQL seed and warm restart before first archive authorize referenced historical
    //    attachments without eager downloads, while still rejecting unrelated references.
    transport.getObject.mockClear();
    const seedAttId = SessionId('sess-seed-att');
    const seedBuilt = await buildNativeSession(seedAttId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'su1' as any,
          role: 'user',
          content: [{ type: 'file', attachment: allowedRef }],
          source: { kind: 'user' },
        } as any,
        { surfaceOp: 'append' },
      );
    });
    const seedPrep = await service.prepareSession(seedAttId, {
      scope: 'scope-a',
      loadUnarchivedSqlSeed: async () => ({
        header: seedBuilt.header,
        events: seedBuilt.events,
        verifiedComplete: true,
      }),
    });
    expect(seedPrep).toEqual({ state: 'reconstructed-from-sql' });

    const seedLocal = await service.ensureLocalAttachment(
      seedAttId,
      { kind: 'file', ref: allowedRef },
      { scope: 'scope-a' },
    );
    expect(seedLocal).toEqual({ restored: false, hostPath: attStore.fileHostPath(allowedRef) });
    expect(transport.getObject).not.toHaveBeenCalled();

    await expect(
      service.ensureLocalAttachment(
        seedAttId,
        { kind: 'file', ref: unrelatedRef },
        { scope: 'scope-a' },
      ),
    ).rejects.toThrow(/not authorized/i);

    // Warm restart (fresh Context) before first archive: local-ready prepare also authorizes historical refs.
    const ctxWarm = new Context();
    onTestFinished(() => ctxWarm.fiber.dispose());
    await storagePersistence.apply(ctxWarm, { root: persistenceRoot, compression: 'none' });
    ctxWarm.provide('attachments' as any, attStore);
    ctxWarm.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctxWarm.provide('dshArchiveTransport', transport);
    apply(ctxWarm, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });
    const warmService = ctxWarm.get('dshStorage')!;
    const warmPrep = await warmService.prepareSession(seedAttId, {
      scope: 'scope-a',
      localScopeVerified: true,
    });
    expect(warmPrep.state).toBe('local-ready');

    const warmLocal = await warmService.ensureLocalAttachment(
      seedAttId,
      { kind: 'file', ref: allowedRef },
      { scope: 'scope-a' },
    );
    expect(warmLocal).toEqual({ restored: false, hostPath: attStore.fileHostPath(allowedRef) });
    expect(transport.getObject).not.toHaveBeenCalled();

    await expect(
      warmService.ensureLocalAttachment(
        seedAttId,
        { kind: 'file', ref: unrelatedRef },
        { scope: 'scope-a' },
      ),
    ).rejects.toThrow(/not authorized/i);
  });

  it('supports resolveSessionScope archival, isolates prepare vs sync concurrency, preserves child tracking across flush, and merges tool/result attachments', async () => {
    const persistenceRoot = join(tempRoot, 'resolver-and-flush', 'sessions');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;

    const backend = createArchiveMemoryBackend('resolver-flush');
    const transport = createMemoryTransport();
    const sessionScopes = new WeakMap<object, string>();

    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
      resolveSessionScope: (session) =>
        session && typeof session === 'object' ? sessionScopes.get(session) : undefined,
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveTransport', transport);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const service = ctx.get('dshStorage')!;

    // 1. resolveSessionScope-authorized child session syncs automatically across session/flush + post-flush turn/end.
    const childId = SessionId('child-via-resolver');
    const childBuilt = await buildNativeSession(childId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'r1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'turn 1' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const h = await persistence.create(childBuilt.header);
    await h.append(childBuilt.events);
    await h.flush();
    await h.close();

    const childSess = { id: childId };
    sessionScopes.set(childSess, 'scope-resolver');
    ctx.emit(
      'session/event',
      childSess as any,
      {
        type: 'subagent/descriptor',
        seq: 1,
        time: 100,
        data: { version: 1, mode: 'subagent', provider: 'test', label: 'worker' },
      } as any,
    );
    await ctx.parallel('session/flush', childSess as any);
    await service.drainArchive();
    expect(backend.archives.get(`scope-resolver\0${childId}`)?.revision).toBe(1);

    // Append a second event locally and emit turn/end AFTER session/flush -> child tracking must survive flush.
    const h2 = await persistence.open(childId, 'write');
    await h2.append([
      {
        type: 'user/message',
        seq: 1,
        time: 200,
        surfaceOp: 'append',
        data: {
          id: 'r2' as any,
          role: 'user',
          content: [{ type: 'text', text: 'turn 2 after flush' }],
          source: { kind: 'user' },
        },
      } as any,
    ]);
    await h2.flush();
    await h2.close();

    ctx.emit(
      'session/event',
      childSess as any,
      { type: 'turn/end', seq: 2, time: 201, data: {} } as any,
    );
    await service.drainArchive();
    expect(backend.archives.get(`scope-resolver\0${childId}`)?.revision).toBe(2);

    // 2. prepareSession returning `gap` due to expectedMinSeq does NOT confirm ownership for that scope.
    const gapId = 'gap-no-owner';
    const gapResult = await service.prepareSession(gapId, {
      scope: 'scope-a',
      isKnownNewSession: true,
      expectedMinSeq: 0,
    });
    expect(gapResult.state).toBe('gap');
    const otherScopeResult = await service.prepareSession(gapId, {
      scope: 'scope-b',
      isKnownNewSession: true,
    });
    expect(otherScopeResult).toEqual({ state: 'new-session' });

    // 3. Same-scope concurrent prepareSession and requestSync are mutually exclusive.
    let releaseRead!: () => void;
    const blockRead = new Promise<void>((resolve) => {
      releaseRead = resolve;
    });
    let markReadEntered!: () => void;
    const readEntered = new Promise<void>((resolve) => {
      markReadEntered = resolve;
    });
    const origReadArchive = backend.readArchive.getMockImplementation()!;
    backend.readArchive.mockImplementationOnce(async (scope, id) => {
      markReadEntered();
      await blockRead;
      return origReadArchive(scope, id);
    });
    const prepPromise = service.prepareSession(childId, { scope: 'scope-resolver' });
    await readEntered;
    await expect(service.requestSync(childId, { scope: 'scope-resolver' })).rejects.toThrow(
      /currently running 'prepare'/i,
    );
    releaseRead();
    expect((await prepPromise).state).toBe('local-ready');

    // 4. Incremental mergeToolResult preserves typed attachment refs in metadata.attachments.
    const { mergeToolResult } = await import('../projector.js');
    const toolFileRef = { attachmentId: 'tool-att-1', name: 'out.csv', bytes: 128 };
    const merged = mergeToolResult(
      {
        type: 'tool/result',
        seq: 4,
        time: 300,
        data: {
          message: {
            toolCallId: 'call-1',
            content: [{ type: 'file', attachment: toolFileRef }],
          },
        },
      },
      [
        {
          id: 'm1',
          sessionId: childId,
          historyId: null,
          type: 'model',
          content: '',
          toolCalls: [{ id: 'call-1', name: 'export', args: {} }],
          createdAt: new Date(100),
        },
      ],
    );
    expect(merged?.metadata?.attachments).toEqual([{ kind: 'file', ref: toolFileRef }]);
  });

  it('withholds attachment auth on failed parent checks, retries failed child and attachment uploads after recovery, and tracks non-SQL native child events', async () => {
    const persistenceRoot = join(tempRoot, 'recovery', 'sessions');
    const attachmentRoot = join(tempRoot, 'recovery', 'att');
    const { mkdir } = await import('node:fs/promises');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;
    const attStore = createDiskAttachmentStore(attachmentRoot);

    const childFileBytes = new Uint8Array(Buffer.from('child-secret-file'));
    const childFileId = sha256(childFileBytes);
    const childFileRef = {
      attachmentId: childFileId,
      name: 'child.txt',
      bytes: childFileBytes.byteLength,
    };
    const retryFileBytes = new Uint8Array(Buffer.from('retry-attachment-file'));
    const retryFileId = sha256(retryFileBytes);
    const retryFileRef = {
      attachmentId: retryFileId,
      name: 'retry.txt',
      bytes: retryFileBytes.byteLength,
    };
    await mkdir(join(attachmentRoot, 'attachments', 'v1', 'files'), { recursive: true });
    await writeFile(attStore.fileHostPath(childFileRef)!, childFileBytes);
    await writeFile(attStore.fileHostPath(retryFileRef)!, retryFileBytes);

    const backend = createArchiveMemoryBackend('recovery');
    const transport = createMemoryTransport();
    let failLeaseOnce = false;
    const archiveResolver: DshArchiveResolverService = {
      leaseDestination: vi.fn(async () => {
        if (failLeaseOnce) {
          failLeaseOnce = false;
          throw new Error('transient destination lease outage');
        }
        return { destinationId: 'dest-rec', prefix: 'rec/', transport };
      }),
    };

    ctx.provide('attachments' as any, attStore);
    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveResolver', archiveResolver);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const service = ctx.get('dshStorage')!;
    vi.spyOn(console, 'error').mockImplementation(() => {});

    // 1. P1: Failed expectedParentSessionId check MUST NOT authorize historical attachments.
    const parentCheckedChildId = SessionId('child-parent-check');
    const parentBuilt = await buildNativeSession(parentCheckedChildId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'p1' as any,
          role: 'user',
          content: [{ type: 'file', attachment: childFileRef }],
          source: { kind: 'user' },
        } as any,
        { surfaceOp: 'append' },
      );
    });
    const childHeaderWithParent = {
      ...parentBuilt.header,
      parentSession: SessionId('real-parent'),
    };
    const ph = await persistence.create(childHeaderWithParent as any);
    await ph.append(parentBuilt.events);
    await ph.flush();
    await ph.close();

    await expect(
      service.ensureLocalAttachment(
        parentCheckedChildId,
        { kind: 'file', ref: childFileRef },
        { scope: 'scope-a' },
      ),
    ).rejects.toThrow(/not authorized/i);

    await expect(
      service.prepareSession(parentCheckedChildId, {
        scope: 'scope-a',
        localScopeVerified: true,
        expectedParentSessionId: 'wrong-parent',
      }),
    ).rejects.toThrow(/parent mismatch/i);

    // Still rejected after failed parent check!
    await expect(
      service.ensureLocalAttachment(
        parentCheckedChildId,
        { kind: 'file', ref: childFileRef },
        { scope: 'scope-a' },
      ),
    ).rejects.toThrow(/not authorized/i);

    // Succeeds once caller validation passes.
    const okPrep = await service.prepareSession(parentCheckedChildId, {
      scope: 'scope-a',
      localScopeVerified: true,
      expectedParentSessionId: 'real-parent',
    });
    expect(okPrep.state).toBe('local-ready');
    const okAtt = await service.ensureLocalAttachment(
      parentCheckedChildId,
      { kind: 'file', ref: childFileRef },
      { scope: 'scope-a' },
    );
    expect(okAtt).toEqual({ restored: false, hostPath: attStore.fileHostPath(childFileRef) });

    // 2. P1: Child upload failure at turn/end + disposal retains dirty state for next drainArchive after recovery.
    const retryChildId = SessionId('child-retry-after-outage');
    const retryChildBuilt = await buildNativeSession(retryChildId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'rc1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'must survive outage' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const rch = await persistence.create(retryChildBuilt.header);
    await rch.append(retryChildBuilt.events);
    await rch.flush();
    await rch.close();

    let failChildPuts = true;
    const origPut = transport.putObject.getMockImplementation()!;
    transport.putObject.mockImplementation(async (params) => {
      if (failChildPuts && params.key.includes(retryChildId)) {
        throw new Error('transient S3 PUT outage');
      }
      return origPut(params);
    });

    const retryChildSess = { id: retryChildId, header: { parentSession: 'parent-1' } };
    service.bindSession(retryChildSess, 'scope-a');
    ctx.emit(
      'session/event',
      retryChildSess as any,
      { type: 'turn/end', seq: 1, time: 100, data: {} } as any,
    );
    ctx.emit('session/disposed', retryChildSess as any);

    await expect(service.drainArchive()).rejects.toThrow(/transient S3 PUT outage/i);
    expect(backend.archives.get(`scope-a\0${retryChildId}`)).toBeUndefined();

    // Storage recovers -> second drainArchive retries and commits revision 1.
    failChildPuts = false;
    await service.drainArchive();
    expect(backend.archives.get(`scope-a\0${retryChildId}`)?.revision).toBe(1);

    // Third drainArchive performs zero additional PUTs (dirty state cleared after commit).
    transport.putObject.mockClear();
    await service.drainArchive();
    expect(transport.putObject).not.toHaveBeenCalled();

    // 3. P2: Transient destination lease failure on attachment admission retries on re-admission/drain.
    const attRetrySess = { id: 'sess-att-lease-retry' };
    service.bindSession(attRetrySess, 'scope-a');
    failLeaseOnce = true;
    ctx.emit(
      'session/event',
      attRetrySess as any,
      {
        type: 'user/message',
        seq: 1,
        time: 200,
        data: {
          id: 'u-att-retry',
          role: 'user',
          content: [{ type: 'file', attachment: retryFileRef }],
          source: { kind: 'user' },
        },
      } as any,
    );
    await expect(service.drainArchive()).rejects.toThrow(/transient destination lease outage/i);
    expect([...transport.objects.keys()].some((k) => k.includes(retryFileId))).toBe(false);

    // After destination recovers, re-admitting and draining uploads the attachment cleanly.
    ctx.emit(
      'session/event',
      attRetrySess as any,
      {
        type: 'user/message',
        seq: 2,
        time: 201,
        data: {
          id: 'u-att-retry-2',
          role: 'user',
          content: [{ type: 'file', attachment: retryFileRef }],
          source: { kind: 'user' },
        },
      } as any,
    );
    await service.drainArchive();
    expect([...transport.objects.keys()].some((k) => k.includes(retryFileId))).toBe(true);

    // 4. P2: Child with header.parentSession emitting only non-SQL native events still syncs on dispose/drain.
    const nonSqlChildId = SessionId('child-non-sql-event');
    const nonSqlBuilt = await buildNativeSession(nonSqlChildId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'ns1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'native only' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const nsh = await persistence.create(nonSqlBuilt.header);
    await nsh.append(nonSqlBuilt.events);
    await nsh.flush();
    await nsh.close();

    backend.upsertEvent.mockClear();
    const nonSqlChildSess = { id: nonSqlChildId, header: { parentSession: 'parent-1' } };
    service.bindSession(nonSqlChildSess, 'scope-a');
    ctx.emit(
      'session/event',
      nonSqlChildSess as any,
      { type: 'model/selection', seq: 1, time: 300, data: { model: 'deepseek-chat' } } as any,
    );
    ctx.emit('session/disposed', nonSqlChildSess as any);
    await service.drainArchive();

    expect(backend.archives.get(`scope-a\0${nonSqlChildId}`)?.revision).toBe(1);
    expect(backend.upsertEvent).not.toHaveBeenCalled();
  });

  it('retries failed regular-session compaction syncs on next drain, decouples compaction archival from SQL snapshot errors, and releases SQL leases before S3 uploads', async () => {
    const persistenceRoot = join(tempRoot, 'ha-isolation', 'sessions');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;

    const backend = createArchiveMemoryBackend('ha-iso');
    const transport = createMemoryTransport();
    let activeSqlLeases = 0;
    let sqlLeasesDuringPut = -1;
    let failNextPut = true;

    const origPut = transport.putObject.getMockImplementation()!;
    transport.putObject.mockImplementation(async (params) => {
      sqlLeasesDuringPut = activeSqlLeases;
      if (failNextPut) {
        throw new Error('transient regular-session S3 outage');
      }
      return origPut(params);
    });

    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => {
        activeSqlLeases++;
        return {
          backend,
          targetId: 'db-ha',
          release: vi.fn(() => {
            activeSqlLeases--;
          }),
        };
      }),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveTransport', transport);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    const service = ctx.get('dshStorage')!;
    vi.spyOn(console, 'error').mockImplementation(() => {});

    const sessId = SessionId('regular-compaction-ha');
    const built = await buildNativeSession(sessId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'ha1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'compacted regular session' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
    });
    const h = await persistence.create(built.header);
    await h.append(built.events);
    await h.flush();
    await h.close();

    // Even if legacy SQL `compressionSnapshot` throws via `deriveMessages`, native compaction archival runs.
    const regularSess = {
      id: sessId,
      deriveMessages: () => {
        throw new Error('legacy SQL snapshot failure');
      },
    };
    service.bindSession(regularSess, 'scope-a');
    ctx.emit(
      'session/event',
      regularSess as any,
      { type: 'compaction/end', seq: 2, time: 500, data: { compactionId: 'c1', turn: 0 } } as any,
    );

    // Concurrent first drains BOTH reject while S3 outage is active, and SQL lease was NOT held during S3 putObject.
    const [d1, d2] = await Promise.allSettled([service.drainArchive(), service.drainArchive()]);
    expect(d1.status).toBe('rejected');
    expect(d2.status).toBe('rejected');
    if (d1.status === 'rejected') {
      expect(String(d1.reason)).toMatch(/transient regular-session S3 outage/i);
    }
    if (d2.status === 'rejected') {
      expect(String(d2.reason)).toMatch(/transient regular-session S3 outage/i);
    }
    expect(sqlLeasesDuringPut).toBe(0);
    expect(backend.archives.get(`scope-a\0${sessId}`)).toBeUndefined();

    // S3 recovers -> second drain retries the failed regular-session sync and commits revision 1.
    failNextPut = false;
    await service.drainArchive();
    expect(sqlLeasesDuringPut).toBe(0);
    expect(backend.archives.get(`scope-a\0${sessId}`)?.revision).toBe(1);

    // Third drain performs zero additional PUTs.
    transport.putObject.mockClear();
    await service.drainArchive();
    expect(transport.putObject).not.toHaveBeenCalled();
  });

  async function setupDualDestHarness(options?: { omitTargetId?: boolean }) {
    const persistenceRoot = join(tempRoot, 'dual', 'sessions');
    const attachmentRoot = join(tempRoot, 'dual', 'att');
    const { mkdir } = await import('node:fs/promises');
    await jsonl.apply(ctx, { root: persistenceRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;
    const attStore = createDiskAttachmentStore(attachmentRoot);
    await mkdir(join(attachmentRoot, 'attachments', 'v1', 'files'), { recursive: true });

    const backendA = createArchiveMemoryBackend('db-1');
    const backendB = createArchiveMemoryBackend('db-2');
    const transportA = createMemoryTransport();
    const transportB = createMemoryTransport();

    const state = {
      activeDb: 'db-1' as 'db-1' | 'db-2',
      activeDest: 'dest-a' as 'dest-a' | 'dest-b',
      failPutA: false,
    };
    const origPutA = transportA.putObject.getMockImplementation()!;
    transportA.putObject.mockImplementation(async (params) => {
      if (state.failPutA) throw new Error('transient outage on dest-a');
      return origPutA(params);
    });

    ctx.provide('attachments' as any, attStore);
    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({
        backend: state.activeDb === 'db-1' ? backendA : backendB,
        ...(options?.omitTargetId ? {} : { targetId: state.activeDb }),
        release: vi.fn(),
      })),
    } satisfies DshStorageResolverService);
    const archiveResolver: DshArchiveResolverService = {
      leaseDestination: vi.fn(async () => ({
        destinationId: state.activeDest,
        prefix: `${state.activeDest}/`,
        transport: state.activeDest === 'dest-a' ? transportA : transportB,
      })),
    };
    ctx.provide('dshArchiveResolver', archiveResolver);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot },
    });

    vi.spyOn(console, 'error').mockImplementation(() => {});
    const service = ctx.get('dshStorage')!;

    async function writeFileAttachment(name: string, content: string) {
      const bytes = new Uint8Array(Buffer.from(content));
      const id = sha256(bytes);
      const ref = { attachmentId: id, name, bytes: bytes.byteLength };
      await writeFile(attStore.fileHostPath(ref)!, bytes);
      return { id, bytes, ref };
    }

    async function createLocalSession(
      rawId: string,
      fileRef?: { attachmentId: string; name: string; bytes: number },
    ) {
      const id = SessionId(rawId);
      const built = await buildNativeSession(id, tempRoot, (session) => {
        session.append(
          'user/message',
          {
            id: `u-${rawId}` as any,
            role: 'user',
            content: fileRef
              ? [{ type: 'file', attachment: fileRef }]
              : [{ type: 'text', text: rawId }],
            source: { kind: 'user' },
          } as any,
          { surfaceOp: 'append' },
        );
      });
      const h = await persistence.create(built.header);
      await h.append(built.events);
      await h.flush();
      await h.close();
      return id;
    }

    return {
      persistence,
      attStore,
      backendA,
      backendB,
      transportA,
      transportB,
      archiveResolver,
      service,
      state,
      writeFileAttachment,
      createLocalSession,
    };
  }

  it('pins destination across automatic, direct, historical-attachment, and deferred retries', async () => {
    const h = await setupDualDestHarness();
    const f1 = await h.writeFileAttachment('pin.txt', 'pin-dest-attachment');
    const sessId = await h.createLocalSession('pin-dest-sess', f1.ref);

    // 1. Automatic retry (event + child turn/end) pins dest-a.
    h.state.failPutA = true;
    const liveSess = { id: sessId, header: { parentSession: 'parent-pin' } };
    h.service.bindSession(liveSess, 'scope-a');
    ctx.emit(
      'session/event',
      liveSess as any,
      {
        type: 'user/message',
        seq: 0,
        time: 100,
        data: {
          id: 'p1',
          role: 'user',
          content: [{ type: 'file', attachment: f1.ref }],
          source: { kind: 'user' },
        },
      } as any,
    );
    ctx.emit(
      'session/event',
      liveSess as any,
      { type: 'turn/end', seq: 1, time: 101, data: {} } as any,
    );
    const firstErr = await h.service.drainArchive().catch((e) => e);
    expect(firstErr).toBeInstanceOf(AggregateError);

    h.state.activeDest = 'dest-b';
    const mismatchErr = await h.service.drainArchive().catch((e) => e);
    expect(mismatchErr).toBeInstanceOf(AggregateError);
    expect(
      (mismatchErr as AggregateError).errors
        .map(String)
        .every((s) => /destination mismatch/i.test(s)),
    ).toBe(true);
    expect(h.transportB.putObject).not.toHaveBeenCalled();

    h.state.activeDest = 'dest-a';
    h.state.failPutA = false;
    await h.service.drainArchive();
    expect(h.backendA.archives.get(`scope-a\0${sessId}`)?.revision).toBe(1);

    // 2. Direct public requestSync (without reportOnDrain) & historical attachment (no live event) pin dest-a.
    const fHist = await h.writeFileAttachment('hist.txt', 'historical-att-pin-bytes');
    const histId = await h.createLocalSession('pin-hist-sess', fHist.ref);
    h.service.bindSession({ id: histId }, 'scope-a');
    h.state.failPutA = true;
    await expect(h.service.requestSync(histId, { scope: 'scope-a' })).rejects.toThrow(
      /transient outage on dest-a/i,
    );
    h.state.activeDest = 'dest-b';
    h.transportB.putObject.mockClear();
    await expect(h.service.requestSync(histId, { scope: 'scope-a' })).rejects.toThrow(
      /destination mismatch/i,
    );
    expect(h.transportB.putObject).not.toHaveBeenCalled();
    h.state.activeDest = 'dest-a';
    h.state.failPutA = false;
    expect((await h.service.requestSync(histId, { scope: 'scope-a' })).status).toBe('committed');

    // 3. Deferred leaseDestination retry keeps pin visible to concurrent requestSync.
    const fDef = await h.writeFileAttachment('def.txt', 'deferred-retry-pin-bytes');
    const defId = await h.createLocalSession('pin-deferred-sess', fDef.ref);
    const defSess = { id: defId };
    h.service.bindSession(defSess, 'scope-a');
    h.state.failPutA = true;
    ctx.emit(
      'session/event',
      defSess as any,
      {
        type: 'user/message',
        seq: 0,
        time: 106,
        data: {
          id: 'df1',
          role: 'user',
          content: [{ type: 'file', attachment: fDef.ref }],
          source: { kind: 'user' },
        },
      } as any,
    );
    await expect(h.service.drainArchive()).rejects.toThrow(/transient outage on dest-a/i);

    h.state.activeDest = 'dest-b';
    h.transportB.putObject.mockClear();
    let releaseLease!: () => void;
    const holdLease = new Promise<void>((r) => {
      releaseLease = r;
    });
    let markLeaseEntered!: () => void;
    const leaseEntered = new Promise<void>((r) => {
      markLeaseEntered = r;
    });
    const origLease = (h.archiveResolver.leaseDestination as any).getMockImplementation();
    (h.archiveResolver.leaseDestination as any).mockImplementationOnce(async (scope: any) => {
      markLeaseEntered();
      await holdLease;
      return origLease(scope);
    });
    const heldDrain = h.service.drainArchive();
    await leaseEntered;
    await expect(h.service.requestSync(defId, { scope: 'scope-a' })).rejects.toThrow(
      /destination mismatch/i,
    );
    expect(h.transportB.putObject).not.toHaveBeenCalled();
    releaseLease();
    await expect(heldDrain).rejects.toThrow(/destination mismatch/i);
    expect(h.transportB.putObject).not.toHaveBeenCalled();
  });

  it('enforces committed session destination for new unseen attachments and blocks paused-read races', async () => {
    const h = await setupDualDestHarness();
    const fInit = await h.writeFileAttachment('init.txt', 'init-committed-bytes');
    const sessId = await h.createLocalSession('sess-committed-a', fInit.ref);
    const sess = { id: sessId };
    h.service.bindSession(sess, 'scope-a');
    expect((await h.service.requestSync(sessId, { scope: 'scope-a' })).status).toBe('committed');

    // Brand-new unseen attachment after reroute to dest-b must inherit dest-a (0 PUTs to dest-b).
    const fNew = await h.writeFileAttachment('new.txt', 'brand-new-after-commit-bytes');
    h.state.activeDest = 'dest-b';
    h.transportB.putObject.mockClear();
    ctx.emit(
      'session/event',
      sess as any,
      {
        type: 'user/message',
        seq: 1,
        time: 107,
        data: {
          id: 'df2',
          role: 'user',
          content: [{ type: 'file', attachment: fNew.ref }],
          source: { kind: 'user' },
        },
      } as any,
    );
    await expect(h.service.drainArchive()).rejects.toThrow(/destination mismatch/i);
    expect(h.transportB.putObject).not.toHaveBeenCalled();

    h.state.activeDest = 'dest-a';
    await h.service.drainArchive();
    expect([...h.transportA.objects.keys()].some((k) => k.includes(fNew.id))).toBe(true);

    // Paused native read on dest-a blocks competing requestSync on dest-b (claim before first async read).
    const fRace = await h.writeFileAttachment('race.txt', 'paused-read-race-bytes');
    const raceId = await h.createLocalSession('sess-paused-read', fRace.ref);
    const raceSess = { id: raceId };
    h.service.bindSession(raceSess, 'scope-a');

    let releaseRead!: () => void;
    const holdRead = new Promise<void>((r) => {
      releaseRead = r;
    });
    let markReadEntered!: () => void;
    const readEntered = new Promise<void>((r) => {
      markReadEntered = r;
    });
    const origHostPath = h.attStore.fileHostPath.bind(h.attStore);
    const origStream = h.attStore.readFileStream.bind(h.attStore);
    const hostSpy = vi
      .spyOn(h.attStore, 'fileHostPath')
      .mockImplementation((ref) => (ref.attachmentId === fRace.id ? undefined : origHostPath(ref)));
    const streamSpy = vi
      .spyOn(h.attStore, 'readFileStream')
      .mockImplementationOnce(async function* (ref, signal) {
        markReadEntered();
        await holdRead;
        yield* origStream(ref, signal);
      });

    h.state.activeDest = 'dest-a';
    h.transportB.putObject.mockClear();
    ctx.emit(
      'session/event',
      raceSess as any,
      {
        type: 'user/message',
        seq: 0,
        time: 108,
        data: {
          id: 'rc-1',
          role: 'user',
          content: [{ type: 'file', attachment: fRace.ref }],
          source: { kind: 'user' },
        },
      } as any,
    );
    await readEntered;

    h.state.activeDest = 'dest-b';
    await expect(h.service.requestSync(raceId, { scope: 'scope-a' })).rejects.toThrow(
      /destination mismatch/i,
    );
    expect(h.transportB.putObject).not.toHaveBeenCalled();

    releaseRead();
    await h.service.drainArchive();
    h.state.activeDest = 'dest-a';
    expect((await h.service.requestSync(raceId, { scope: 'scope-a' })).status).toBe('committed');
    expect(h.transportB.putObject).not.toHaveBeenCalled();
    hostSpy.mockRestore();
    streamSpy.mockRestore();
  });

  it('waits on concurrent drain after empty drain and rejects SQL target switch during cold restore', async () => {
    const h = await setupDualDestHarness();
    const sessId = await h.createLocalSession('sess-drain-and-restore');
    h.service.bindSession({ id: sessId }, 'scope-a');
    expect((await h.service.requestSync(sessId, { scope: 'scope-a' })).status).toBe('committed');

    // Empty drain followed by microtasks + new sync held on flush -> second drain MUST wait.
    let releaseFlush!: () => void;
    const holdFlush = new Promise<void>((r) => {
      releaseFlush = r;
    });
    const flushSpy = vi.spyOn(h.persistence, 'flush').mockImplementationOnce(async () => {
      await holdFlush;
    });
    const emptyDrain = h.service.drainArchive();
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();
    const pendingSync = h.service.requestSync(sessId, { scope: 'scope-a' });
    let secondDrainSettled = false;
    const secondDrain = h.service.drainArchive().then(() => {
      secondDrainSettled = true;
    });
    await emptyDrain;
    await Promise.resolve();
    await Promise.resolve();
    expect(secondDrainSettled).toBe(false);
    releaseFlush();
    await Promise.all([pendingSync, secondDrain]);
    expect(secondDrainSettled).toBe(true);
    flushSpy.mockRestore();

    // Cold restore rejects when SQL target switches during GET (even with equal revision 1).
    const stat = await h.persistence.stat(sessId);
    await unlink(stat!.location!.path);
    const rev1 = h.backendA.archives.get(`scope-a\0${sessId}`)!;
    h.backendB.archives.set(`scope-a\0${sessId}`, {
      ...rev1,
      objectKey: 'different-object-key-on-db-2',
      sha256: '0'.repeat(64),
    });
    const origGetA = h.transportA.getObject.getMockImplementation()!;
    h.transportA.getObject.mockImplementationOnce(async (params) => {
      h.state.activeDb = 'db-2';
      return origGetA(params);
    });
    await expect(
      h.service.prepareSession(sessId, { scope: 'scope-a', maxDownloadRetries: 0 }),
    ).rejects.toThrow(/target|mismatch|changed/i);
    expect(await h.persistence.stat(sessId)).toBeUndefined();
  });

  it('keeps backup commit tied to original database when dynamic resolver omits targetId', async () => {
    const h = await setupDualDestHarness({ omitTargetId: true });
    const sessId = await h.createLocalSession('sess-no-target-id');
    h.service.bindSession({ id: sessId }, 'scope-a');

    // Switch resolver to db-2 DURING S3 putObject; because targetId was omitted, the worker
    // must keep the operation on db-1 and never write to db-2.
    const origPut = h.transportA.putObject.getMockImplementation()!;
    h.transportA.putObject.mockImplementationOnce(async (params) => {
      h.state.activeDb = 'db-2';
      return origPut(params);
    });

    const res = await h.service.requestSync(sessId, { scope: 'scope-a' });
    expect(res.status).toBe('committed');
    expect(h.backendA.archives.get(`scope-a\0${sessId}`)?.revision).toBe(1);
    expect(h.backendB.archives.get(`scope-a\0${sessId}`)).toBeUndefined();

    // Cold restore also succeeds when a dynamic resolver omits targetId and returns fresh
    // backend wrapper objects per lease (holding the original lease through manifest recheck).
    h.state.activeDb = 'db-1';
    const stat = await h.persistence.stat(sessId);
    await unlink(stat!.location!.path);
    const storageResolver = ctx.get('dshStorageResolver') as DshStorageResolverService;
    (storageResolver.leaseBackend as any).mockImplementation(async () => ({
      backend: { ...h.backendA },
      release: vi.fn(),
    }));
    const restored = await h.service.prepareSession(sessId, { scope: 'scope-a' });
    expect(restored.state).toBe('restored-from-archive');
  });

  it('retries coalesced prepareSession caller when second caller supplies localScopeVerified: true', async () => {
    const h = await setupDualDestHarness();
    const sessId = await h.createLocalSession('sess-coalesced-verified');

    // Hold readArchive so Caller 1 (unverified) and Caller 2 (localScopeVerified: true) coalesce.
    let releaseRead!: () => void;
    const holdRead = new Promise<void>((r) => {
      releaseRead = r;
    });
    let markReadEntered!: () => void;
    const readEntered = new Promise<void>((r) => {
      markReadEntered = r;
    });
    const origRead = h.backendA.readArchive.getMockImplementation()!;
    h.backendA.readArchive.mockImplementationOnce(async (scope, id) => {
      markReadEntered();
      await holdRead;
      return origRead(scope, id);
    });

    const pUnverified = h.service.prepareSession(sessId, { scope: 'scope-a' });
    await readEntered;
    const pVerified = h.service.prepareSession(sessId, {
      scope: 'scope-a',
      localScopeVerified: true,
    });
    releaseRead();

    const [rUnverified, rVerified] = await Promise.allSettled([pUnverified, pVerified]);
    expect(rUnverified.status).toBe('rejected');
    expect(rVerified.status).toBe('fulfilled');
    if (rVerified.status === 'fulfilled') {
      expect(rVerified.value.state).toBe('local-ready');
    }
  });

  it('isolates shared-attachment retries across sessions/destinations and retains unknown-destination retries during SQL outages', async () => {
    const h = await setupDualDestHarness();
    const fShared = await h.writeFileAttachment('shared-f.txt', 'shared-file-f-bytes');
    const fYOnly = await h.writeFileAttachment('y-only-g.txt', 'y-only-file-g-bytes');

    const sessYId = SessionId('sess-y-committed-b');
    h.backendA.archives.set(`scope-a\0${sessYId}`, {
      id: 'arch-y-1',
      scope: 'scope-a',
      sessionId: sessYId,
      status: 'committed',
      revision: 1,
      destinationId: 'dest-b',
      objectKey: 'dest-b/sessions/scope-a/sess-y-committed-b/rev-1/sess.jsonl',
      objectVersion: 'v1',
      relativePath: 'sess.jsonl',
      sha256: 'a'.repeat(64),
      sizeBytes: 10,
      coveredSeq: 0,
      formatGeneration: 'current',
      attachments: [],
      provenance: 'native',
      blockedReason: null,
      createdAt: new Date(),
      updatedAt: new Date(),
    });

    const sessX = { id: 'sess-x-failed-a' };
    h.service.bindSession(sessX, 'scope-a');
    h.state.activeDest = 'dest-a';
    h.state.failPutA = true;
    ctx.emit(
      'session/event',
      sessX as any,
      {
        type: 'user/message',
        seq: 0,
        time: 400,
        data: {
          id: 'x1',
          role: 'user',
          content: [{ type: 'file', attachment: fShared.ref }],
          source: { kind: 'user' },
        },
      } as any,
    );
    await expect(h.service.drainArchive()).rejects.toThrow(/transient outage on dest-a/i);

    h.state.failPutA = false;
    const sessY = { id: sessYId };
    h.service.bindSession(sessY, 'scope-a');
    ctx.emit(
      'session/event',
      sessY as any,
      {
        type: 'user/message',
        seq: 1,
        time: 401,
        data: {
          id: 'y1',
          role: 'user',
          content: [{ type: 'file', attachment: fShared.ref }],
          source: { kind: 'user' },
        },
      } as any,
    );
    await expect(h.service.drainArchive()).rejects.toThrow(/destination mismatch/i);

    ctx.emit(
      'session/event',
      sessY as any,
      {
        type: 'user/message',
        seq: 2,
        time: 402,
        data: {
          id: 'y2',
          role: 'user',
          content: [{ type: 'file', attachment: fYOnly.ref }],
          source: { kind: 'user' },
        },
      } as any,
    );
    const yDrainErr = await h.service.drainArchive().catch((e) => e);
    expect(yDrainErr).toBeInstanceOf(AggregateError);
    expect(
      (yDrainErr as AggregateError).errors
        .map(String)
        .every((s) => /destination mismatch/i.test(s)),
    ).toBe(true);
    expect([...h.transportA.objects.keys()].some((k) => k.includes(fYOnly.id))).toBe(false);

    h.state.activeDest = 'dest-b';
    await h.service.drainArchive();
    expect([...h.transportB.objects.keys()].some((k) => k.includes(fYOnly.id))).toBe(true);
    expect([...h.transportB.objects.keys()].some((k) => k.includes(fShared.id))).toBe(true);
    expect([...h.transportA.objects.keys()].some((k) => k.includes(fShared.id))).toBe(true);
    expect([...h.transportA.objects.keys()].some((k) => k.includes(fYOnly.id))).toBe(false);

    // Transient SQL outage leaving session Z's destination unknown retains Z's retry across X's recovery.
    const fSql = await h.writeFileAttachment('sql-outage.txt', 'sql-outage-shared-bytes');
    const sessZId = SessionId('sess-z-sql-outage');
    h.backendA.archives.set(`scope-a\0${sessZId}`, {
      id: 'arch-z-1',
      scope: 'scope-a',
      sessionId: sessZId,
      status: 'committed',
      revision: 1,
      destinationId: 'dest-b',
      objectKey: 'dest-b/sessions/scope-a/sess-z-sql-outage/rev-1/sess.jsonl',
      objectVersion: 'v1',
      relativePath: 'sess.jsonl',
      sha256: 'b'.repeat(64),
      sizeBytes: 10,
      coveredSeq: 0,
      formatGeneration: 'current',
      attachments: [],
      provenance: 'native',
      blockedReason: null,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    h.state.activeDest = 'dest-a';
    h.state.failPutA = true;
    ctx.emit(
      'session/event',
      sessX as any,
      {
        type: 'user/message',
        seq: 1,
        time: 500,
        data: {
          id: 'x-sql-1',
          role: 'user',
          content: [{ type: 'file', attachment: fSql.ref }],
          source: { kind: 'user' },
        },
      } as any,
    );
    await expect(h.service.drainArchive()).rejects.toThrow(/transient outage on dest-a/i);

    const origReadArchive = h.backendA.readArchive.getMockImplementation()!;
    let failReadForZ = true;
    h.backendA.readArchive.mockImplementation(async (scope, id) => {
      if (failReadForZ && id === sessZId) throw new Error('transient SQL read outage');
      return origReadArchive(scope, id);
    });
    const sessZ = { id: sessZId };
    h.service.bindSession(sessZ, 'scope-a');
    ctx.emit(
      'session/event',
      sessZ as any,
      {
        type: 'user/message',
        seq: 1,
        time: 501,
        data: {
          id: 'z-sql-1',
          role: 'user',
          content: [{ type: 'file', attachment: fSql.ref }],
          source: { kind: 'user' },
        },
      } as any,
    );
    h.state.failPutA = false;
    await expect(h.service.drainArchive()).rejects.toThrow(/transient SQL read outage/i);
    expect([...h.transportA.objects.keys()].some((k) => k.includes(fSql.id))).toBe(true);
    expect([...h.transportB.objects.keys()].some((k) => k.includes(fSql.id))).toBe(false);

    failReadForZ = false;
    h.backendA.readArchive.mockImplementation(origReadArchive);
    h.state.activeDest = 'dest-b';
    await h.service.drainArchive();
    expect([...h.transportB.objects.keys()].some((k) => k.includes(fSql.id))).toBe(true);
  });

  it('never evicts pending attachment retries at 4096 and preserves per-caller filenames with single-flight dedup', async () => {
    const h = await setupDualDestHarness();
    const { AttachmentSyncManager } = await import('./attachments.js');
    const { ArchiveDestinationRouter } = await import('./transport.js');

    // 1. 4,097 failed references are all retained (never silently evicted).
    let failCount = 4097;
    const dummyTransport = createMemoryTransport();
    const router4097 = new ArchiveDestinationRouter({
      resolver: {
        leaseDestination: async () => {
          if (failCount > 0) {
            failCount--;
            throw new Error('bulk outage');
          }
          return { destinationId: 'dest-bulk', transport: dummyTransport };
        },
      },
    });
    const mgr = new AttachmentSyncManager(() => h.attStore, router4097);
    const bulkRefs = Array.from({ length: 4097 }, (_, i) => ({
      kind: 'file' as const,
      ref: { attachmentId: `bulk-id-${i}`, name: `f${i}.txt`, bytes: 1 },
    }));
    mgr.admitEventReferences('scope-bulk', 'sess-bulk', bulkRefs);
    await expect(mgr.drainUploads()).rejects.toThrow();
    expect((mgr as any).failedUploads.size).toBe(4097);

    // 2. Concurrent & cached dedup share 1 PUT while preserving distinct filenames and validating byte length.
    const f1 = await h.writeFileAttachment('first.txt', 'A');
    const secondRef = { attachmentId: f1.id, name: 'second.txt', bytes: 1 };
    const thirdRef = { attachmentId: f1.id, name: 'third.txt', bytes: 1 };
    const badRef = { attachmentId: f1.id, name: 'bad.txt', bytes: 99 };

    let releaseConcPut!: () => void;
    const holdConcPut = new Promise<void>((r) => {
      releaseConcPut = r;
    });
    let markConcPutEntered!: () => void;
    const concPutEntered = new Promise<void>((r) => {
      markConcPutEntered = r;
    });
    const concTransport = createMemoryTransport();
    const origConcPut = concTransport.putObject.getMockImplementation()!;
    concTransport.putObject.mockImplementationOnce(async (params) => {
      markConcPutEntered();
      await holdConcPut;
      return origConcPut(params);
    });
    const concDest = { destinationId: 'dest-conc', transport: concTransport };
    const concMgr = new AttachmentSyncManager(
      () => h.attStore,
      new ArchiveDestinationRouter({ fixedDestination: concDest }),
    );
    const pFirst = concMgr.syncReferences('scope-conc', [{ kind: 'file', ref: f1.ref }], concDest);
    await concPutEntered;
    const pSecond = concMgr.syncReferences(
      'scope-conc',
      [{ kind: 'file', ref: secondRef }],
      concDest,
    );
    const pBad = concMgr.syncReferences('scope-conc', [{ kind: 'file', ref: badRef }], concDest);
    releaseConcPut();

    const [resFirst, resSecond, resBad] = await Promise.allSettled([pFirst, pSecond, pBad]);
    expect(resFirst.status).toBe('fulfilled');
    expect(resSecond.status).toBe('fulfilled');
    expect(resBad.status).toBe('rejected');
    if (resFirst.status === 'fulfilled') expect(resFirst.value[0].name).toBe('first.txt');
    if (resSecond.status === 'fulfilled') expect(resSecond.value[0].name).toBe('second.txt');
    if (resBad.status === 'rejected') {
      expect(String(resBad.reason)).toMatch(/byte length mismatch/i);
    }
    const resThird = await concMgr.syncReferences(
      'scope-conc',
      [{ kind: 'file', ref: thirdRef }],
      concDest,
    );
    expect(resThird[0].name).toBe('third.txt');
    expect(concTransport.putObject).toHaveBeenCalledTimes(1);
  });

  it('waits for both parallel SQL queries to settle before releasing the database lease on prepareSession failure', async () => {
    await jsonl.apply(ctx, { root: tempRoot, compression: 'none' });
    const transport = createMemoryTransport();

    let mode: 'archive-fails' | 'session-fails' = 'archive-fails';
    let finishSlowQuery!: () => void;
    let slowQueryDone = new Promise<void>((r) => {
      finishSlowQuery = r;
    });
    let order: string[] = [];

    const resolver: DshStorageResolverService = {
      leaseBackend: async () => {
        const currentMode = mode;
        const currentDone = slowQueryDone;
        const currentOrder = order;
        const backend: StorageBackend = {
          ...createArchiveMemoryBackend('db-parallel-lease'),
          readArchive: async () => {
            if (currentMode === 'archive-fails') {
              currentOrder.push('readArchive-reject');
              throw new Error('readArchive failed');
            }
            currentOrder.push('readArchive-start');
            await currentDone;
            currentOrder.push('readArchive-end');
            return null;
          },
          readSession: async () => {
            if (currentMode === 'session-fails') {
              currentOrder.push('readSession-reject');
              throw new Error('readSession failed');
            }
            currentOrder.push('readSession-start');
            await currentDone;
            currentOrder.push('readSession-end');
            return null;
          },
        };
        return {
          backend,
          targetId: 'db-parallel-lease',
          release: () => {
            currentOrder.push('lease-release');
          },
        };
      },
    };

    ctx.provide('dshStorageResolver', resolver);
    ctx.provide('dshArchiveResolver', {
      leaseDestination: async () => ({
        destinationId: 'dest-parallel-lease',
        transport,
      }),
    });
    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot: tempRoot },
    });
    const service = ctx.get('dshStorage')!;

    // Direction 1: readArchive rejects while readSession is still pending.
    const p1 = service.prepareSession('sess-1', { scope: 'scope-1' });
    await new Promise((r) => setTimeout(r, 15));
    expect(order).not.toContain('lease-release');
    finishSlowQuery();
    await expect(p1).rejects.toThrow(/readArchive failed/);
    expect(order.indexOf('readSession-end')).toBeLessThan(order.indexOf('lease-release'));

    // Direction 2: readSession rejects while readArchive is still pending.
    mode = 'session-fails';
    order = [];
    slowQueryDone = new Promise<void>((r) => {
      finishSlowQuery = r;
    });
    const p2 = service.prepareSession('sess-2', { scope: 'scope-2' });
    await new Promise((r) => setTimeout(r, 15));
    expect(order).not.toContain('lease-release');
    finishSlowQuery();
    await expect(p2).rejects.toThrow(/readSession failed/);
    expect(order.indexOf('readArchive-end')).toBeLessThan(order.indexOf('lease-release'));
  });

  it('runs opt-in SQL pruning only for CAS winners, retries post-commit cleanup without re-uploading, and respects failure boundaries', async () => {
    await jsonl.apply(ctx, { root: tempRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;
    const backend = createArchiveMemoryBackend('prune-db');
    const transport = createMemoryTransport();

    const sessId = SessionId('sess-prune-1');
    const built = await buildNativeSession(sessId, tempRoot, (session) => {
      session.append('turn/start', { turn: 1 } as any);
      session.append(
        'user/message',
        {
          id: 'u1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'before compaction' }],
          source: { kind: 'user' },
        } as any,
        { surfaceOp: 'append' },
      );
      (session as any).append('compaction/start', { compactionId: 'cmp-1', turn: 1 });
      (session as any).append('compaction/summary', {
        compactionId: 'cmp-1',
        turn: 1,
        shadowedRange: { start: 1, end: 1 },
        shadowedSeqs: [1],
        summary: 'compact summary',
      });
      (session as any).append('compaction/end', { compactionId: 'cmp-1', turn: 1 });
      session.append('turn/end', { turn: 1 } as any);
      session.append(
        'user/message',
        {
          id: 'u2' as any,
          role: 'user',
          content: [{ type: 'text', text: 'after compaction' }],
          source: { kind: 'user' },
        } as any,
        { surfaceOp: 'append' },
      );
    });
    const handle = await persistence.create(built.header);
    await handle.append(built.events);
    await handle.flush();
    await handle.close();

    ctx.provide('dshStorageResolver', {
      leaseBackend: async () => ({
        backend,
        targetId: 'db-prune-1',
        release: () => {},
      }),
    });
    ctx.provide('dshArchiveResolver', {
      leaseDestination: async () => ({
        destinationId: 'dest-prune',
        transport,
      }),
    });
    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: {
        enabled: true,
        provider: 'custom',
        persistenceRoot: tempRoot,
        retention: { pruneArchivedMessages: true },
      },
    });
    const service = ctx.get('dshStorage')!;
    service.bindSession({ id: sessId }, 'scope-p');

    // 1. Failure before upload -> neither commit nor prune runs.
    transport.putObject.mockRejectedValueOnce(new Error('upload failed'));
    await expect(
      service.requestSync(sessId, { scope: 'scope-p', localScopeVerified: true }),
    ).rejects.toThrow(/upload failed/);
    expect(backend.commitArchiveRevision).not.toHaveBeenCalled();
    expect(backend.pruneArchivedMessages).not.toHaveBeenCalled();

    // 2. CAS conflict -> loser NEVER prunes.
    backend.commitArchiveRevision.mockResolvedValueOnce({ committed: false, reason: 'conflict' });
    const conflictOutcome = await service.requestSync(sessId, {
      scope: 'scope-p',
      localScopeVerified: true,
    });
    expect(conflictOutcome).toEqual({ status: 'conflict' });
    expect(backend.pruneArchivedMessages).not.toHaveBeenCalled();

    // 3. Failure AFTER manifest commit (during pruning) -> archive stays committed with null watermark,
    //    and a retry on the unchanged file resumes pruning without re-uploading.
    backend.pruneArchivedMessages.mockRejectedValueOnce(new Error('prune transient error'));
    const putsBeforeCommit = transport.putObject.mock.calls.length;
    await expect(
      service.requestSync(sessId, { scope: 'scope-p', localScopeVerified: true }),
    ).rejects.toThrow(/prune transient error/);
    expect(transport.putObject.mock.calls.length).toBe(putsBeforeCommit + 1);
    const committedBeforeRetry = backend.archives.get(`scope-p\0${sessId}`);
    expect(committedBeforeRetry?.revision).toBe(1);
    expect(committedBeforeRetry?.cleanupWatermark).toBeNull();

    const retryOutcome = await service.requestSync(sessId, {
      scope: 'scope-p',
      localScopeVerified: true,
    });
    expect(retryOutcome).toEqual({ status: 'unchanged', revision: 1 });
    // No extra upload was performed on the unchanged retry!
    expect(transport.putObject.mock.calls.length).toBe(putsBeforeCommit + 1);
    expect(backend.pruneArchivedMessages).toHaveBeenLastCalledWith({
      scope: 'scope-p',
      sessionId: sessId,
      expectedRevision: 1,
      coveredSeq: 6,
      pruneActiveBeforeCheckpoint: { compactionId: 'cmp-1', seq: 4 },
      verifiedMessageEvents: [
        { id: 'u1', seq: 1 },
        { id: 'u2', seq: 6 },
      ],
      verifiedToolResults: [],
      verifiedCompactionCheckpoints: [{ compactionId: 'cmp-1', seq: 4 }],
    });
    expect(backend.archives.get(`scope-p\0${sessId}`)?.cleanupWatermark).toBe(6);

    // 4. If the remote object was deleted/corrupted before an unchanged cleanup retry,
    //    do NOT prune on the missing backup — re-upload a fresh verified revision (rev 2) first.
    const committedRev1 = backend.archives.get(`scope-p\0${sessId}`)!;
    transport.objects.delete(committedRev1.objectKey);
    backend.archives.set(`scope-p\0${sessId}`, { ...committedRev1, cleanupWatermark: null });
    const healOutcome = await service.requestSync(sessId, {
      scope: 'scope-p',
      localScopeVerified: true,
    });
    expect(healOutcome.status).toBe('committed');
    if (healOutcome.status === 'committed') {
      expect(healOutcome.revision).toBe(2);
    }
    expect(backend.archives.get(`scope-p\0${sessId}`)?.cleanupWatermark).toBe(6);

    // 5. When cleanup is skipped due to `checkpoint-missing`, drainArchive() retries cleanup once
    //    the checkpoint arrives and advances cleanupWatermark.
    const rev2 = backend.archives.get(`scope-p\0${sessId}`)!;
    backend.archives.set(`scope-p\0${sessId}`, { ...rev2, cleanupWatermark: null });
    backend.pruneArchivedMessages.mockResolvedValueOnce({
      prunedCount: 0,
      cleanupWatermark: null,
      skippedReason: 'checkpoint-missing',
    });
    const skippedSync = await service.requestSync(sessId, {
      scope: 'scope-p',
      localScopeVerified: true,
    });
    expect(skippedSync).toEqual({ status: 'unchanged', revision: 2 });
    expect(backend.archives.get(`scope-p\0${sessId}`)?.cleanupWatermark).toBeNull();
    await service.drainArchive();
    expect(backend.archives.get(`scope-p\0${sessId}`)?.cleanupWatermark).toBe(6);
  });

  it('triggers forcePrune on archiveSession rollover and rejects pruning if dynamic targetId changes', async () => {
    await jsonl.apply(ctx, { root: tempRoot, compression: 'none' });
    const persistence = ctx.get('sessionPersistence')!;
    const backend = createArchiveMemoryBackend('rollover-db');
    const transport = createMemoryTransport();

    const sessId = SessionId('sess-rollover-prune');
    const built = await buildNativeSession(sessId, tempRoot, (session) => {
      session.append(
        'user/message',
        {
          id: 'r1' as any,
          role: 'user',
          content: [{ type: 'text', text: 'rollover msg' }],
          source: { kind: 'user' },
        } as any,
        { surfaceOp: 'append' },
      );
    });
    const handle = await persistence.create(built.header);
    await handle.append(built.events);
    await handle.flush();
    await handle.close();

    let activeTargetId = 'db-target-a';
    ctx.provide('dshStorageResolver', {
      leaseBackend: async () => ({
        backend,
        targetId: activeTargetId,
        release: () => {},
      }),
    });
    ctx.provide('dshArchiveResolver', {
      leaseDestination: async () => ({
        destinationId: 'dest-rollover',
        transport,
      }),
    });
    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: {
        enabled: true,
        provider: 'custom',
        persistenceRoot: tempRoot,
        retention: { pruneArchivedMessages: true },
      },
    });
    const service = ctx.get('dshStorage')!;
    service.bindSession({ id: sessId }, 'scope-r');

    // Initial sync commits rev 1 and sets cleanupWatermark = 0.
    const first = await service.requestSync(sessId, {
      scope: 'scope-r',
      localScopeVerified: true,
    });
    expect(first.status).toBe('committed');
    expect(backend.pruneArchivedMessages).toHaveBeenCalledTimes(1);

    // archiveSession rollover triggers forcePrune even though the native file is unchanged,
    // and preserves forcePrune across a transient failure so drainArchive() retries and prunes.
    backend.pruneArchivedMessages.mockRejectedValueOnce(
      new Error('transient rollover prune error'),
    );
    await service.archiveSession(sessId, { scope: 'scope-r' });
    await service.drainArchive();
    expect(backend.pruneArchivedMessages).toHaveBeenCalledTimes(3);

    // If dynamic resolver switches database target between read and prune, pruning is rejected.
    backend.archives.set(`scope-r\0${sessId}`, {
      ...backend.archives.get(`scope-r\0${sessId}`)!,
      cleanupWatermark: null,
    });
    const origReadArchive = backend.readArchive.getMockImplementation()!;
    backend.readArchive.mockImplementationOnce(async (sc, sid) => {
      const res = await origReadArchive(sc, sid);
      activeTargetId = 'db-target-b';
      return res;
    });
    await expect(
      service.requestSync(sessId, { scope: 'scope-r', localScopeVerified: true }),
    ).rejects.toThrow(/target mismatch/i);
    expect(backend.pruneArchivedMessages).toHaveBeenCalledTimes(3);

    // Deferred cleanup retry after checkpoint-missing pins the original targetId across drain():
    // if the resolver switches to db-target-b before drain(), drain() rejects and NEVER prunes on B.
    activeTargetId = 'db-target-a';
    backend.archives.set(`scope-r\0${sessId}`, {
      ...backend.archives.get(`scope-r\0${sessId}`)!,
      cleanupWatermark: null,
    });
    backend.pruneArchivedMessages.mockResolvedValueOnce({
      prunedCount: 0,
      cleanupWatermark: null,
      skippedReason: 'checkpoint-missing',
    });
    const skippedOnA = await service.requestSync(sessId, {
      scope: 'scope-r',
      localScopeVerified: true,
    });
    expect(skippedOnA).toEqual({ status: 'unchanged', revision: 1 });
    const pruneCallsBeforeSwitch = backend.pruneArchivedMessages.mock.calls.length;
    activeTargetId = 'db-target-b';
    await expect(service.drainArchive()).rejects.toThrow(/target mismatch/i);
    expect(backend.pruneArchivedMessages).toHaveBeenCalledTimes(pruneCallsBeforeSwitch);

    // Exceptional rollover cleanup failure on backend A: switching resolver to separate backend B
    // inside A's thrown pruneArchivedMessages MUST pin retry to A and NEVER call B.pruneArchivedMessages.
    const backendB = createArchiveMemoryBackend('rollover-db-b');
    backendB.archives.set(`scope-r\0${sessId}`, {
      ...backend.archives.get(`scope-r\0${sessId}`)!,
      cleanupWatermark: null,
    });
    const origLease = (ctx.get('dshStorageResolver') as any).leaseBackend;
    (ctx.get('dshStorageResolver') as any).leaseBackend = async () =>
      activeTargetId === 'db-target-a'
        ? { backend, targetId: 'db-target-a', release: () => {} }
        : { backend: backendB, targetId: 'db-target-b', release: () => {} };
    try {
      activeTargetId = 'db-target-a';
      backend.pruneArchivedMessages.mockImplementationOnce(async () => {
        activeTargetId = 'db-target-b';
        throw new Error('backend A prune crashed');
      });
      await service.archiveSession(sessId, { scope: 'scope-r', expectedTargetId: 'db-target-a' });
      await expect(service.drainArchive()).rejects.toThrow(/target mismatch/i);
      expect(backendB.pruneArchivedMessages).not.toHaveBeenCalled();

      // Dynamic resolver WITHOUT targetId: when cleanup fails on backend A and resolver switches
      // to backend B, drainArchive() surfaces the error and MUST NOT auto-replay or prune on B.
      let useBackendB = false;
      (ctx.get('dshStorageResolver') as any).leaseBackend = async () =>
        useBackendB ? { backend: backendB, release: () => {} } : { backend, release: () => {} };
      backend.archives.set(`scope-r\0${sessId}`, {
        ...backend.archives.get(`scope-r\0${sessId}`)!,
        cleanupWatermark: null,
      });
      backend.pruneArchivedMessages.mockImplementationOnce(async () => {
        useBackendB = true;
        throw new Error('unpinned A prune crashed');
      });
      await expect(
        service.requestSync(sessId, {
          scope: 'scope-r',
          localScopeVerified: true,
          reportOnDrain: true,
        }),
      ).rejects.toThrow(/unpinned A prune crashed/);
      await expect(service.drainArchive()).rejects.toThrow(/unpinned A prune crashed/);
      expect(backendB.pruneArchivedMessages).not.toHaveBeenCalled();

      // Rollover with pruning enabled on a dynamic resolver that omits targetId (fresh session,
      // no prior sync): MUST fail closed and surface missing targetId via drainArchive() instead of
      // silently succeeding with zero archive commits.
      const unpinnedSessId = SessionId('sess-rollover-no-target-id');
      const unpinnedBuilt = await buildNativeSession(unpinnedSessId, tempRoot, (session) => {
        session.append(
          'user/message',
          {
            id: 'unp-1' as any,
            role: 'user',
            content: [{ type: 'text', text: 'rollover without targetId' }],
            source: { kind: 'user' },
          } as any,
          { surfaceOp: 'append' },
        );
      });
      const unpinnedHandle = await persistence.create(unpinnedBuilt.header);
      await unpinnedHandle.append(unpinnedBuilt.events);
      await unpinnedHandle.flush();
      await unpinnedHandle.close();

      (ctx.get('dshStorageResolver') as any).leaseBackend = async () => ({
        backend: backendB,
        release: () => {},
      });
      const commitsBefore = backendB.commitArchiveRevision.mock.calls.length;
      const prunesBefore = backendB.pruneArchivedMessages.mock.calls.length;
      await service.archiveSession(unpinnedSessId, { scope: 'scope-r' });
      await expect(service.drainArchive()).rejects.toThrow(/omitted targetId/i);
      await expect(service.drainArchive()).resolves.toBeUndefined();
      expect(backendB.commitArchiveRevision).toHaveBeenCalledTimes(commitsBefore);
      expect(backendB.pruneArchivedMessages).toHaveBeenCalledTimes(prunesBefore);
    } finally {
      (ctx.get('dshStorageResolver') as any).leaseBackend = origLease;
    }
  });

  it('extracts, archives, and cold-recovers attachments from queued agent/inbox/spliced events', async () => {
    const persistenceRoot1 = join(tempRoot, 'spliced-sessions-1');
    const attachmentRoot1 = join(tempRoot, 'spliced-att-1');
    await jsonl.apply(ctx, { root: persistenceRoot1, compression: 'none' });
    const persistence1 = ctx.get('sessionPersistence')!;
    const attachmentStore1 = createDiskAttachmentStore(attachmentRoot1);

    const imgBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 9, 8, 7, 6]);
    const fileBytes = new Uint8Array(Buffer.from('queued inbox attachment payload'));
    const imgId = sha256(imgBytes);
    const fileId = sha256(fileBytes);
    const imgRef = {
      attachmentId: imgId,
      mediaType: 'image/png',
      bytes: imgBytes.byteLength,
      width: 8,
      height: 8,
      name: 'queued.png',
    };
    const fileRef = {
      attachmentId: fileId,
      name: 'queued.txt',
      bytes: fileBytes.byteLength,
    };

    const { mkdir } = await import('node:fs/promises');
    await mkdir(join(attachmentRoot1, 'attachments', 'v1', 'images'), { recursive: true });
    await mkdir(join(attachmentRoot1, 'attachments', 'v1', 'files'), { recursive: true });
    await writeFile(attachmentStore1.imageHostPath(imgRef)!, imgBytes);
    await writeFile(attachmentStore1.fileHostPath(fileRef)!, fileBytes);

    const backend = createArchiveMemoryBackend('spliced-att');
    const transport = createMemoryTransport();
    ctx.provide('attachments' as any, attachmentStore1);
    ctx.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx.provide('dshArchiveTransport', transport);

    apply(ctx, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot: persistenceRoot1 },
    });

    const sessionId = SessionId('sess-spliced-att-1');
    const built = await buildNativeSession(sessionId, tempRoot, (session) => {
      // Queue an input with image & file attachments (with a duplicate ref) before it is claimed into user/message.
      session.append(
        'agent/inbox/spliced' as any,
        {
          target: 'next-turn',
          start: 0,
          removedCount: 0,
          inserted: [
            {
              id: 'q1',
              role: 'user',
              content: [
                { type: 'image', attachment: imgRef },
                { type: 'file', attachment: fileRef },
                { type: 'image', attachment: imgRef },
              ],
              source: { kind: 'a2a' },
            },
          ],
        } as any,
      );
      // Even if a later splice removes the queued item, historical event-log extraction retains the refs.
      session.append(
        'agent/inbox/spliced' as any,
        {
          target: 'next-turn',
          start: 0,
          removedCount: 1,
          inserted: [],
          outcome: 'canceled',
        } as any,
      );
    });
    const handle = await persistence1.create(built.header);
    await handle.append(built.events);
    await handle.flush();
    await handle.close();

    const service1 = ctx.get('dshStorage')!;
    service1.bindSession({ id: sessionId }, 'scope-spliced');
    const synced = await service1.requestSync(sessionId, { scope: 'scope-spliced' });
    expect(synced.status).toBe('committed');

    const manifest = backend.archives.get(`scope-spliced\0${sessionId}`);
    expect(manifest).toBeDefined();
    expect(manifest!.attachments.map((a) => `${a.kind}:${a.attachmentId}`).sort()).toEqual(
      [`file:${fileId}`, `image:${imgId}`].sort(),
    );
    const uploadedKeys = [...transport.objects.keys()];
    expect(uploadedKeys.some((k) => k.includes(imgId))).toBe(true);
    expect(uploadedKeys.some((k) => k.includes(fileId))).toBe(true);

    // Cold recovery on a replacement pod with completely fresh persistenceRoot and attachmentRoot.
    const ctx2 = new Context();
    onTestFinished(async () => {
      await ctx2.fiber.dispose();
    });
    const persistenceRoot2 = join(tempRoot, 'spliced-sessions-2');
    const attachmentRoot2 = join(tempRoot, 'spliced-att-2');
    await jsonl.apply(ctx2, { root: persistenceRoot2, compression: 'none' });
    const attachmentStore2 = createDiskAttachmentStore(attachmentRoot2);
    ctx2.provide('attachments' as any, attachmentStore2);
    ctx2.provide('dshStorageResolver', {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    } satisfies DshStorageResolverService);
    ctx2.provide('dshArchiveTransport', transport);

    apply(ctx2, {
      enabled: true,
      database: { enabled: false, provider: 'sqlite', url: '' },
      archive: { enabled: true, provider: 'custom', persistenceRoot: persistenceRoot2 },
    });

    const service2 = ctx2.get('dshStorage')!;
    const prepared = await service2.prepareSession(sessionId, { scope: 'scope-spliced' });
    expect(prepared.state).toBe('restored-from-archive');

    const restoredImg = await service2.ensureLocalAttachment(
      sessionId,
      { kind: 'image', ref: imgRef },
      { scope: 'scope-spliced' },
    );
    expect(restoredImg.restored).toBe(true);
    expect(new Uint8Array(await readFile(restoredImg.hostPath))).toEqual(imgBytes);

    const restoredFile = await service2.ensureLocalAttachment(
      sessionId,
      { kind: 'file', ref: fileRef },
      { scope: 'scope-spliced' },
    );
    expect(restoredFile.restored).toBe(true);
    expect(new Uint8Array(await readFile(restoredFile.hostPath))).toEqual(fileBytes);
  });
});
