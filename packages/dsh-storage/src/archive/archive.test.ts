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
  type SessionArchiveRecord,
  type StorageBackend,
} from '../index.js';
import { S3ArchiveTransport } from './s3-transport.js';

function sha256(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

function createMemoryTransport() {
  const objects = new Map<string, { body: Uint8Array; versionId: string; sha256?: string }>();
  let versionCounter = 0;
  const transport = {
    objects,
    putObject: vi.fn(async (params: any) => {
      const versionId = `v${++versionCounter}`;
      objects.set(params.key, {
        body: new Uint8Array(params.body),
        versionId,
        sha256: params.sha256,
      });
      return { versionId, etag: `"${versionId}"` };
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
      return { exists: true, sizeBytes: entry.body.byteLength, versionId: entry.versionId };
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
    await expect(service.requestSync(sessionId, { scope: 'scope-missing' })).rejects.toThrow(
      /no destination/i,
    );

    // Simulate a competing revision committing right before CAS update.
    const originalCommit = backend.commitArchiveRevision.getMockImplementation()!;
    backend.commitArchiveRevision.mockImplementationOnce(async (input) => {
      // Another worker wins revision 1 first.
      await originalCommit({ ...input, objectKey: 'winner-key-rev-1' });
      // Our stale expectedRevision=0 now loses CAS.
      return originalCommit(input);
    });

    const outcome = await service.requestSync(sessionId, { scope: 'scope-ok' });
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

    // 1. Proven new session (no local file, no archive, no SQL row).
    expect(await service.prepareSession('brand-new', { scope: 'scope-a' })).toEqual({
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

    // Verify expectedParentSessionId mismatch fails closed.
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
});
