/**
 * Focused E2E scenarios for @amaster.ai/dsh-storage:
 *   1. PR 1 dynamic database routing: 3 distinct sessions routed via one
 *      `dshStorageResolver` to real SQLite, MySQL, and PostgreSQL databases.
 *   2. `archive.enabled: false` (no `dsh_session_archives` table, zero S3 writes)
 *      vs `archive.enabled: true` (manifest commit + RustFS object verification).
 *   3. Before vs after compaction (`compaction/end`) state transitions across SQL
 *      and S3 archive (PostgreSQL + RustFS), with pruning off -> on + cold restore.
 */

import { ok as assert, deepStrictEqual, rejects } from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { run } from './ci-shared.mjs';

const pkgUrl = (rel) => new URL(`../../../../packages/dsh-storage/${rel}`, import.meta.url);

function pushSchema(provider, url) {
  run('pnpm', [
    'dlx',
    'prisma@7.9.1',
    'db',
    'push',
    '--schema',
    fileURLToPath(pkgUrl(`prisma/schema.${provider}.prisma`)),
    '--url',
    url,
  ]);
}

async function loadModules(workDir) {
  const pkgDir = fileURLToPath(pkgUrl('.'));
  const pkgRequire = createRequire(pkgUrl('package.json'));
  const importFromPkg = (spec) => import(pathToFileURL(pkgRequire.resolve(spec)).href);
  const { CreateBucketCommand, HeadObjectCommand, ListObjectsV2Command, S3Client } =
    await importFromPkg('@aws-sdk/client-s3');
  const { Context } = await importFromPkg('@deepseek-ai/cordis');
  const { SESSION_FORMAT_VERSION } = await importFromPkg('@deepseek-ai/dsh-session');
  const { SessionId } = await importFromPkg('@deepseek-ai/dsh-session/types');
  const PersistedSessionDataService = (
    await importFromPkg('@deepseek-ai/dsh-session-data-persisted')
  ).default;
  const jsonl = await importFromPkg('@deepseek-ai/dsh-session-persistence-jsonl');
  const { Session } = await importFromPkg('@deepseek-ai/dsh-session-store');
  const adapterPgPath = pkgRequire.resolve('@prisma/adapter-pg');
  const { PrismaPg } = await import(pathToFileURL(adapterPgPath).href);
  const pgMod = await import(pathToFileURL(createRequire(adapterPgPath).resolve('pg')).href);
  const pg = pgMod.default ?? pgMod;

  // Install the packed tarball into an isolated consumer directory and load @amaster.ai/dsh-storage
  // through its published package.json#exports (no direct checkout lib/ imports).
  const consumerDir = join(workDir, 'packed-consumer');
  const installedPkgDir = join(consumerDir, 'node_modules', '@amaster.ai', 'dsh-storage');
  mkdirSync(installedPkgDir, { recursive: true });
  let tarballPath = process.env.DSH_PKG_TARBALL ? resolve(process.env.DSH_PKG_TARBALL) : '';
  if (!tarballPath) {
    const out = execFileSync('pnpm', ['--dir', pkgDir, 'pack', '--pack-destination', consumerDir], {
      encoding: 'utf8',
    });
    tarballPath = out.trim().split('\n').at(-1).trim();
  }
  run('tar', ['-xzf', tarballPath, '-C', installedPkgDir, '--strip-components=1']);
  writeFileSync(
    join(consumerDir, 'package.json'),
    JSON.stringify({ name: 'dsh-storage-packed-consumer', private: true, type: 'module' }),
  );
  for (const scope of ['@deepseek-ai', '@prisma', '@aws-sdk']) {
    const src = join(pkgDir, 'node_modules', scope);
    if (existsSync(src)) {
      symlinkSync(src, join(consumerDir, 'node_modules', scope));
    }
  }
  const consumerRequire = createRequire(join(consumerDir, 'package.json'));
  let blockedPrivateImport = false;
  try {
    consumerRequire.resolve('@amaster.ai/dsh-storage/lib/backends/database.js');
  } catch (error) {
    blockedPrivateImport = error?.code === 'ERR_PACKAGE_PATH_NOT_EXPORTED';
  }
  assert(
    blockedPrivateImport,
    'expected private subpath @amaster.ai/dsh-storage/lib/backends/database.js to fail with ERR_PACKAGE_PATH_NOT_EXPORTED',
  );
  const publicEntry = consumerRequire.resolve('@amaster.ai/dsh-storage');
  const { apply, createDatabaseBackend } = await import(pathToFileURL(publicEntry).href);
  assert(
    typeof createDatabaseBackend === 'function',
    'packed @amaster.ai/dsh-storage root must export createDatabaseBackend',
  );

  return {
    CreateBucketCommand,
    HeadObjectCommand,
    ListObjectsV2Command,
    S3Client,
    Context,
    SESSION_FORMAT_VERSION,
    SessionId,
    PersistedSessionDataService,
    jsonl,
    Session,
    PrismaPg,
    pg,
    apply,
    createDatabaseBackend,
  };
}

async function emitEvent(ctx, session, type, data, opts) {
  const ev = session.append(type, data, opts);
  await ctx.events.parallel('session/event', session, ev);
  return ev;
}

// Independent test observers inspect physical rows, including duplicates that
// the packed consumer's single-message API intentionally hides.
async function openObserver(provider, url) {
  const { PrismaClient } = await import(pkgUrl(`lib/generated/${provider}/client.js`).href);
  const { createAdapter } = await import(pkgUrl('lib/backends/database.js').href);
  return new PrismaClient({ adapter: await createAdapter({ provider, url }) });
}

async function readSessionMessages(observer, sessionId) {
  const rows = await observer.aiMessage.findMany({
    where: { sessionId, deletedAt: null },
    orderBy: [{ createdAt: 'asc' }, { id: 'asc' }],
  });
  return rows.map((row) => {
    const metadata =
      typeof row.metadata === 'string' ? JSON.parse(row.metadata) : (row.metadata ?? {});
    const toolCalls = typeof row.toolCalls === 'string' ? JSON.parse(row.toolCalls) : row.toolCalls;
    return { ...row, logicalId: metadata?.id ?? row.id, metadata, toolCalls };
  });
}

async function bootSessionContext(mods, { sessionsRoot, withSessionData = true, storageConfig }) {
  mkdirSync(sessionsRoot, { recursive: true });
  const ctx = new mods.Context();
  if (withSessionData) new mods.PersistedSessionDataService(ctx);
  await mods.jsonl.apply(ctx, { root: sessionsRoot, compression: 'none' });
  mods.apply(ctx, storageConfig);
  return {
    ctx,
    service: ctx.get('dshStorage'),
    persistence: ctx.get('sessionPersistence'),
  };
}

async function verifyDynamicRouting(mods, { sqliteBackend, mysqlBackend, pgBackend, observers }) {
  const backendsByScope = new Map([
    [
      'scope-sqlite',
      {
        sessionId: 'sess-dyn-sqlite',
        backend: sqliteBackend,
        observer: observers.sqlite,
        targetId: 'db-sqlite',
        text: 'sqlite-only-payload',
      },
    ],
    [
      'scope-mysql',
      {
        sessionId: 'sess-dyn-mysql',
        backend: mysqlBackend,
        observer: observers.mysql,
        targetId: 'db-mysql',
        text: 'mysql-only-payload',
      },
    ],
    [
      'scope-pg',
      {
        sessionId: 'sess-dyn-pg',
        backend: pgBackend,
        observer: observers.postgresql,
        targetId: 'db-pg',
        text: 'pg-only-payload',
      },
    ],
  ]);
  const leaseCounts = new Map();
  const releaseCounts = new Map();

  const dynCtx = new mods.Context();
  dynCtx.provide('dshStorageResolver', {
    leaseBackend: async (scope) => {
      const entry = backendsByScope.get(scope);
      if (!entry) return null;
      leaseCounts.set(scope, (leaseCounts.get(scope) ?? 0) + 1);
      return {
        backend: entry.backend,
        targetId: entry.targetId,
        release: () => {
          releaseCounts.set(scope, (releaseCounts.get(scope) ?? 0) + 1);
        },
      };
    },
  });
  mods.apply(dynCtx, {
    enabled: true,
    database: { enabled: true, provider: 'sqlite', url: '' },
    archive: { enabled: false },
  });
  const dynService = dynCtx.get('dshStorage');

  const liveSessions = [];
  for (const [scope, entry] of backendsByScope) {
    const sess = { id: entry.sessionId };
    dynService.bindSession(sess, scope);
    liveSessions.push(sess);
    await dynCtx.events.parallel('session/event', sess, {
      type: 'user/message',
      seq: 1,
      time: 1700001000000,
      data: {
        id: `msg-${entry.sessionId}`,
        role: 'user',
        content: [{ type: 'text', text: entry.text }],
        source: { kind: 'user' },
      },
    });
  }
  // Unbound session must fail closed without writing to any database.
  await dynCtx.events.parallel(
    'session/event',
    { id: 'unbound-dyn-sess' },
    {
      type: 'user/message',
      seq: 1,
      time: 1700001000001,
      data: {
        id: 'unbound-msg-1',
        role: 'user',
        content: [{ type: 'text', text: 'must-not-land' }],
        source: { kind: 'user' },
      },
    },
  );

  // Also verify overlapping session and message IDs stay isolated across dynamic targets.
  for (const [scope, entry] of backendsByScope) {
    const overlapSess = { id: 'shared-overlap-sess' };
    dynService.bindSession(overlapSess, scope);
    liveSessions.push(overlapSess);
    await dynCtx.events.parallel('session/event', overlapSess, {
      type: 'user/message',
      seq: 1,
      time: 1700001000002,
      data: {
        id: 'shared-overlap-msg',
        role: 'user',
        content: [{ type: 'text', text: `overlap-${entry.text}` }],
        source: { kind: 'user' },
      },
    });
  }

  for (const sess of liveSessions) {
    await dynCtx.events.parallel('session/flush', sess);
    dynCtx.events.emit('session/disposed', sess);
  }
  // Verify every lease was released during normal operation, before dispose() runs router.shutdown().
  for (const scope of backendsByScope.keys()) {
    assert(
      (leaseCounts.get(scope) ?? 0) >= 1 && leaseCounts.get(scope) === releaseCounts.get(scope),
      `${scope} lease/release mismatch before dispose: leased=${leaseCounts.get(scope)} released=${releaseCounts.get(scope)}`,
    );
  }
  await dynCtx.fiber.dispose();

  const allSessionIds = [...backendsByScope.values()].map((e) => e.sessionId);
  for (const [scope, entry] of backendsByScope) {
    const rows = await entry.backend.readMessages(entry.sessionId, `msg-${entry.sessionId}`);
    assert(
      rows.length === 1 && rows[0].content === entry.text,
      `${scope} expected 1 message '${entry.text}' for ${entry.sessionId}, got ${JSON.stringify(rows)}`,
    );
    const overlapRows = await entry.backend.readMessages(
      'shared-overlap-sess',
      'shared-overlap-msg',
    );
    assert(
      overlapRows.length === 1 && overlapRows[0].content === `overlap-${entry.text}`,
      `${scope} overlap isolation failed: ${JSON.stringify(overlapRows)}`,
    );
    const physical = await entry.observer.aiMessage.findMany({
      where: {
        sessionId: { in: [...allSessionIds, 'shared-overlap-sess', 'unbound-dyn-sess'] },
        deletedAt: null,
      },
      select: { sessionId: true },
    });
    deepStrictEqual(
      physical.map((row) => row.sessionId).sort(),
      [entry.sessionId, 'shared-overlap-sess'].sort(),
      `${scope} has duplicate, foreign or unbound rows`,
    );
    const rollup = await entry.backend.readSession(entry.sessionId);
    assert(
      rollup?.messageCount === 1,
      `${scope} expected messageCount=1, got ${rollup?.messageCount}`,
    );
  }
  console.log('Scenario 1 passed: dynamic routing across SQLite, MySQL, and PostgreSQL');
}

async function verifyArchiveToggle(
  mods,
  { workDir, sqliteUrl, sqliteBackend, observer, s3, s3Bucket, s3Config },
) {
  // 2a. archive.enabled: false with dsh_session_archives dropped AND real S3 config supplied
  //     (must not touch dsh_session_archives and must upload zero objects to the bucket).
  const archiveOffDbPath = join(workDir, 'archive-off.db');
  const archiveOffUrl = `file:${archiveOffDbPath}`;
  pushSchema('sqlite', archiveOffUrl);
  const rawOffDb = new DatabaseSync(archiveOffDbPath);
  rawOffDb.exec('DROP TABLE dsh_session_archives');
  rawOffDb.close();

  const offRoot = join(workDir, 'archive-off-sessions');
  const off = await bootSessionContext(mods, {
    sessionsRoot: offRoot,
    storageConfig: {
      enabled: true,
      database: { enabled: true, provider: 'sqlite', url: archiveOffUrl },
      archive: {
        enabled: false,
        provider: 's3',
        persistenceRoot: offRoot,
        s3: s3Config('ci-archive-off/'),
      },
    },
  });
  const offSessId = mods.SessionId('sess-archive-off');
  const offSession = mods.Session.fromData(
    await off.ctx.sessionData.create({
      version: mods.SESSION_FORMAT_VERSION,
      id: offSessId,
      cwd: workDir,
      createdAt: 1700002000000,
      isSeeded: false,
      delegationDepth: 0,
    }),
    { mode: 'create' },
  );
  await emitEvent(
    off.ctx,
    offSession,
    'user/message',
    {
      id: 'off-u1',
      role: 'user',
      content: [{ type: 'text', text: 'archive disabled message' }],
      source: { kind: 'user' },
    },
    { surfaceOp: 'append' },
  );
  await off.persistence.flush(offSessId);
  await off.ctx.events.parallel('session/flush', offSession);
  const offHistoryId = await off.service.archiveSession(offSessId);
  assert(
    typeof offHistoryId === 'string' && offHistoryId.length > 0,
    'archiveSession failed with archive=false',
  );

  let prepOffErr = null;
  try {
    await off.service.prepareSession(offSessId);
  } catch (err) {
    prepOffErr = err;
  }
  assert(
    prepOffErr && /archive is not enabled/i.test(String(prepOffErr)),
    `expected archive-not-enabled error on prepareSession, got ${prepOffErr}`,
  );
  await offSession.data.close();
  await off.ctx.fiber.dispose();

  const bucketBeforeOn = await s3.send(new mods.ListObjectsV2Command({ Bucket: s3Bucket }));
  assert(
    (bucketBeforeOn.Contents?.length ?? 0) === 0,
    `archive=false unexpectedly uploaded to S3: ${JSON.stringify(bucketBeforeOn.Contents)}`,
  );

  // 2b. archive.enabled: true with pruneArchivedMessages: false (default backup mode).
  const onRoot = join(workDir, 'archive-on-sessions');
  const on = await bootSessionContext(mods, {
    sessionsRoot: onRoot,
    storageConfig: {
      enabled: true,
      database: { enabled: true, provider: 'sqlite', url: sqliteUrl },
      archive: {
        enabled: true,
        provider: 's3',
        persistenceRoot: onRoot,
        s3: s3Config('ci-archive-on/'),
        retention: { pruneArchivedMessages: false },
      },
    },
  });
  const onSessId = mods.SessionId('sess-archive-on');
  const onSession = mods.Session.fromData(
    await on.ctx.sessionData.create({
      version: mods.SESSION_FORMAT_VERSION,
      id: onSessId,
      cwd: workDir,
      createdAt: 1700002100000,
      isSeeded: false,
      delegationDepth: 0,
    }),
    { mode: 'create' },
  );
  await emitEvent(
    on.ctx,
    onSession,
    'user/message',
    {
      id: 'on-u1',
      role: 'user',
      content: [{ type: 'text', text: 'archive enabled message' }],
      source: { kind: 'user' },
    },
    { surfaceOp: 'append' },
  );
  await on.persistence.flush(onSessId);
  await on.ctx.events.parallel('session/flush', onSession);
  const onSync = await on.service.requestSync(onSessId, { localScopeVerified: true });
  assert(
    onSync.status === 'committed' && onSync.revision === 1,
    `archive=true sync failed: ${JSON.stringify(onSync)}`,
  );
  await on.service.drainArchive();
  await onSession.data.close();
  await on.ctx.fiber.dispose();

  const onManifest = await sqliteBackend.readArchive('', onSessId);
  assert(
    onManifest?.status === 'committed' &&
      onManifest.revision === 1 &&
      onManifest.cleanupWatermark === null,
    `unexpected archive=true manifest: ${JSON.stringify(onManifest)}`,
  );
  const onHead = await s3.send(
    new mods.HeadObjectCommand({ Bucket: s3Bucket, Key: onManifest.objectKey }),
  );
  assert(
    onHead.ContentLength === onManifest.sizeBytes,
    'RustFS object size mismatch for archive=true',
  );
  const onSqlRows = await readSessionMessages(observer, onSessId);
  assert(
    onSqlRows.length === 1 && onSqlRows[0].logicalId === 'on-u1',
    'SQL row should stay intact when pruning is off',
  );
  console.log('Scenario 2 passed: archive.enabled false vs true');
}

async function verifyCompactionTransitions(
  mods,
  { workDir, pgUrl, pgBackend, observer, s3, s3Bucket, s3Config },
) {
  const cmpRoot = join(workDir, 'pg-compaction-sessions');
  const cmpSessId = mods.SessionId('sess-pg-compaction-e2e');
  const cmpS3 = s3Config('ci-compaction/');

  const cmp = await bootSessionContext(mods, {
    sessionsRoot: cmpRoot,
    storageConfig: {
      enabled: true,
      database: { enabled: true, provider: 'postgresql', url: pgUrl },
      archive: {
        enabled: true,
        provider: 's3',
        persistenceRoot: cmpRoot,
        s3: cmpS3,
        triggers: { compaction: false },
        retention: { pruneArchivedMessages: false },
      },
    },
  });
  const cmpSession = mods.Session.fromData(
    await cmp.ctx.sessionData.create({
      version: mods.SESSION_FORMAT_VERSION,
      id: cmpSessId,
      cwd: workDir,
      createdAt: 1700003000000,
      isSeeded: false,
      delegationDepth: 0,
    }),
    { mode: 'create' },
  );

  // Phase A: Before compaction (user + assistant tool-call + tool/result).
  const toolArgs = JSON.stringify({ path: 'notes.md' });
  await emitEvent(cmp.ctx, cmpSession, 'turn/start', { turn: 1 });
  await emitEvent(
    cmp.ctx,
    cmpSession,
    'user/message',
    {
      id: 'cmp-u1',
      role: 'user',
      content: [{ type: 'text', text: 'before compaction' }],
      source: { kind: 'user' },
    },
    { surfaceOp: 'append' },
  );
  await emitEvent(cmp.ctx, cmpSession, 'step/start', { turn: 1, step: 1 });
  await emitEvent(
    cmp.ctx,
    cmpSession,
    'assistant/message',
    {
      turn: 1,
      step: 1,
      stream: [],
      message: {
        id: 'cmp-a1',
        role: 'assistant',
        content: [{ type: 'tool-call', id: 'cmp-call-1', name: 'read_file', arguments: toolArgs }],
        source: { kind: 'model', provider: 'deepseek-official', model: 'deepseek-v4-flash' },
      },
      usage: { inputTokens: 20, outputTokens: 10 },
    },
    { surfaceOp: 'append' },
  );
  await emitEvent(cmp.ctx, cmpSession, 'tool/call', {
    turn: 1,
    step: 1,
    callId: 'cmp-call-1',
    name: 'read_file',
    arguments: toolArgs,
  });
  await emitEvent(
    cmp.ctx,
    cmpSession,
    'tool/result',
    {
      turn: 1,
      step: 1,
      stream: [],
      message: {
        id: 'cmp-tr-1',
        role: 'tool',
        toolCallId: 'cmp-call-1',
        content: [{ type: 'text', text: 'pg-tool-result-ok' }],
        source: { kind: 'tool', callId: 'cmp-call-1' },
      },
    },
    { surfaceOp: 'append' },
  );
  await emitEvent(cmp.ctx, cmpSession, 'step/end', { turn: 1, step: 1 });

  const phaseALastSeq = cmpSession.snapshotEvents().at(-1).seq;
  await cmp.persistence.flush(cmpSessId);
  await cmp.ctx.events.parallel('session/flush', cmpSession);
  const syncA = await cmp.service.requestSync(cmpSessId, { localScopeVerified: true });
  assert(
    syncA.status === 'committed' && syncA.revision === 1,
    `Phase A sync failed: ${JSON.stringify(syncA)}`,
  );

  const sqlPhaseA = await readSessionMessages(observer, cmpSessId);
  assert(
    sqlPhaseA.some((r) => r.logicalId === 'cmp-u1') &&
      sqlPhaseA.some(
        (r) =>
          r.logicalId === 'cmp-a1' &&
          Array.isArray(r.toolCalls) &&
          JSON.stringify(r.toolCalls[0]?.result).includes('pg-tool-result-ok'),
      ) &&
      !sqlPhaseA.some((r) => r.type === 'utility_compressor'),
    `Phase A SQL mismatch: ${JSON.stringify(sqlPhaseA.map((r) => ({ id: r.logicalId, type: r.type })))}`,
  );
  const manifestA = await pgBackend.readArchive('', cmpSessId);
  assert(
    manifestA?.revision === 1 &&
      manifestA.coveredSeq === phaseALastSeq &&
      manifestA.cleanupWatermark === null,
    `Phase A manifest mismatch: ${JSON.stringify(manifestA)}`,
  );
  await s3.send(new mods.HeadObjectCommand({ Bucket: s3Bucket, Key: manifestA.objectKey }));

  // Phase B: Trigger compaction + append post-compaction message (pruning still OFF).
  await emitEvent(cmp.ctx, cmpSession, 'compaction/start', { compactionId: 'pg-cmp-1', turn: 1 });
  await emitEvent(cmp.ctx, cmpSession, 'compaction/summary', {
    compactionId: 'pg-cmp-1',
    turn: 1,
    shadowedRange: { start: 1, end: 5 },
    shadowedSeqs: [1, 3, 5],
    summary: 'compacted summary',
  });
  await emitEvent(cmp.ctx, cmpSession, 'compaction/end', { compactionId: 'pg-cmp-1', turn: 1 });
  await emitEvent(cmp.ctx, cmpSession, 'turn/end', { turn: 1 });
  await emitEvent(
    cmp.ctx,
    cmpSession,
    'user/message',
    {
      id: 'cmp-u2',
      role: 'user',
      content: [{ type: 'text', text: 'after compaction' }],
      source: { kind: 'user' },
    },
    { surfaceOp: 'append' },
  );

  const phaseBEvents = cmpSession.snapshotEvents();
  const phaseBLastSeq = phaseBEvents.at(-1).seq;
  await cmp.persistence.flush(cmpSessId);
  await cmp.ctx.events.parallel('session/flush', cmpSession);
  const syncB = await cmp.service.requestSync(cmpSessId, { localScopeVerified: true });
  assert(
    syncB.status === 'committed' && syncB.revision === 2,
    `Phase B sync failed: ${JSON.stringify(syncB)}`,
  );
  const rollupBeforePrune = await pgBackend.readSession(cmpSessId);
  assert(
    rollupBeforePrune !== null &&
      rollupBeforePrune.messageCount === 3 &&
      rollupBeforePrune.totalTokens === 30 &&
      rollupBeforePrune.firstMessageAt instanceof Date &&
      !Number.isNaN(rollupBeforePrune.firstMessageAt.getTime()) &&
      rollupBeforePrune.lastMessageAt instanceof Date &&
      !Number.isNaN(rollupBeforePrune.lastMessageAt.getTime()) &&
      rollupBeforePrune.lastMessageAt.getTime() >= rollupBeforePrune.firstMessageAt.getTime(),
    `Phase B rollup mismatch before pruning: ${JSON.stringify(rollupBeforePrune)}`,
  );
  await cmpSession.data.close();
  await cmp.ctx.fiber.dispose();

  const sqlPhaseB = await readSessionMessages(observer, cmpSessId);
  assert(
    sqlPhaseB.some((r) => r.logicalId === 'cmp-u1') &&
      sqlPhaseB.some((r) => r.logicalId === 'cmp-a1') &&
      sqlPhaseB.some((r) => r.type === 'utility_compressor' && JSON.parse(r.content).length > 0) &&
      sqlPhaseB.some((r) => r.logicalId === 'cmp-u2'),
    `Phase B SQL mismatch: ${JSON.stringify(sqlPhaseB.map((r) => ({ id: r.logicalId, type: r.type })))}`,
  );
  const manifestB = await pgBackend.readArchive('', cmpSessId);
  assert(
    manifestB?.revision === 2 &&
      manifestB.coveredSeq === phaseBLastSeq &&
      manifestB.cleanupWatermark === null &&
      manifestB.objectKey !== manifestA.objectKey,
    `Phase B manifest mismatch: ${JSON.stringify(manifestB)}`,
  );
  await s3.send(new mods.HeadObjectCommand({ Bucket: s3Bucket, Key: manifestA.objectKey }));
  await s3.send(new mods.HeadObjectCommand({ Bucket: s3Bucket, Key: manifestB.objectKey }));

  // Phase C: Enable pruning on fresh Context -> prunes pre-compaction rows without re-uploading,
  // preserves checkpoint + post-compaction row + lifetime rollup, and cold restore recovers full history.
  const pruneStorageConfig = {
    enabled: true,
    database: { enabled: true, provider: 'postgresql', url: pgUrl },
    archive: {
      enabled: true,
      provider: 's3',
      persistenceRoot: cmpRoot,
      s3: cmpS3,
      retention: { pruneArchivedMessages: true },
    },
  };
  const prune = await bootSessionContext(mods, {
    sessionsRoot: cmpRoot,
    withSessionData: false,
    storageConfig: pruneStorageConfig,
  });
  const pruneSync = await prune.service.requestSync(cmpSessId, { localScopeVerified: true });
  assert(
    pruneSync.status === 'unchanged' && pruneSync.revision === 2,
    `Phase C expected unchanged rev 2 cleanup without re-upload, got ${JSON.stringify(pruneSync)}`,
  );
  await prune.service.drainArchive();
  await prune.ctx.fiber.dispose();

  const sqlPhaseC = await readSessionMessages(observer, cmpSessId);
  assert(
    !sqlPhaseC.some((r) => r.logicalId === 'cmp-u1') &&
      !sqlPhaseC.some((r) => r.logicalId === 'cmp-a1') &&
      sqlPhaseC.some((r) => r.type === 'utility_compressor') &&
      sqlPhaseC.some((r) => r.logicalId === 'cmp-u2'),
    `Phase C SQL after pruning mismatch: ${JSON.stringify(sqlPhaseC.map((r) => ({ id: r.logicalId, type: r.type })))}`,
  );
  const rollupAfterPrune = await pgBackend.readSession(cmpSessId);
  assert(
    rollupAfterPrune !== null &&
      rollupAfterPrune.messageCount === rollupBeforePrune.messageCount &&
      rollupAfterPrune.totalTokens === rollupBeforePrune.totalTokens &&
      rollupAfterPrune.firstMessageAt instanceof Date &&
      rollupAfterPrune.firstMessageAt.getTime() === rollupBeforePrune.firstMessageAt.getTime() &&
      rollupAfterPrune.lastMessageAt instanceof Date &&
      rollupAfterPrune.lastMessageAt.getTime() === rollupBeforePrune.lastMessageAt.getTime(),
    `Phase C lifetime rollup drifted after pruning: before=${JSON.stringify(rollupBeforePrune)} after=${JSON.stringify(rollupAfterPrune)}`,
  );
  const manifestC = await pgBackend.readArchive('', cmpSessId);
  assert(
    manifestC?.revision === 2 && manifestC.cleanupWatermark === phaseBLastSeq,
    `Phase C manifest mismatch: ${JSON.stringify(manifestC)}`,
  );

  // Wipe local sessionsRoot and cold-restore from RustFS -> full ordered history matches Phase B.
  rmSync(cmpRoot, { recursive: true, force: true });
  const restore = await bootSessionContext(mods, {
    sessionsRoot: cmpRoot,
    withSessionData: false,
    storageConfig: pruneStorageConfig,
  });
  const prep = await restore.service.prepareSession(cmpSessId);
  assert(
    prep.state === 'restored-from-archive',
    `expected restored-from-archive, got ${JSON.stringify(prep)}`,
  );
  const readH = await restore.persistence.open(cmpSessId, 'read');
  const restored = await readH.read(0);
  await readH.close();
  deepStrictEqual(restored.events, phaseBEvents);
  await restore.ctx.fiber.dispose();
  console.log(
    'Scenario 3 passed: compaction before/after SQL + RustFS archive transitions & cold restore',
  );
}

async function verifyAdapterPoolRotation(mods, { pgUrl }) {
  const pool1 = new mods.pg.Pool({ connectionString: pgUrl, max: 1 });
  const pool2 = new mods.pg.Pool({ connectionString: pgUrl, max: 1 });
  let writerPid;
  pool1.on('connect', (client) => {
    writerPid = client.processID;
  });
  const blocker = new mods.pg.Client({ connectionString: pgUrl });
  const inspector = new mods.pg.Client({ connectionString: pgUrl });

  const backend1 = mods.createDatabaseBackend({
    provider: 'postgresql',
    adapter: new mods.PrismaPg(pool1),
  });
  const backend2 = mods.createDatabaseBackend({
    provider: 'postgresql',
    adapter: new mods.PrismaPg(pool2),
  });

  const target1 = {
    id: 'pg-pool-v1',
    backend: backend1,
    pool: pool1,
    refs: 0,
    retired: false,
    closed: false,
  };
  const target2 = {
    id: 'pg-pool-v2',
    backend: backend2,
    pool: pool2,
    refs: 0,
    retired: false,
    closed: false,
  };
  let activeTarget = target1;

  let blockerTxOpen = false;
  const rotCtx = new mods.Context();
  try {
    await Promise.all([backend1.init(), backend2.init(), blocker.connect(), inspector.connect()]);
    // Seed a row on backend1 so we can lock it with an independent PostgreSQL transaction.
    await backend1.upsertMessage({
      id: 'rot-lock-msg',
      sessionId: 'sess-rot-1',
      historyId: null,
      type: 'user',
      content: 'initial',
      metadata: { id: 'rot-lock-msg', seq: 1 },
      createdAt: new Date(1700010000000),
    });

    rotCtx.provide('dshStorageResolver', {
      leaseBackend: async () => {
        const target = activeTarget;
        target.refs += 1;
        let released = false;
        return {
          backend: target.backend,
          targetId: target.id,
          release: async () => {
            if (released) return;
            released = true;
            target.refs -= 1;
            if (target.retired && target.refs === 0 && !target.closed) {
              target.closed = true;
              await target.backend.close();
              await target.pool.end();
            }
          },
        };
      },
    });
    mods.apply(rotCtx, {
      enabled: true,
      database: { enabled: false, provider: 'postgresql', url: '' },
      archive: { enabled: false },
    });
    const service = rotCtx.get('dshStorage');
    const sess1 = { id: 'sess-rot-1' };
    const sess2 = { id: 'sess-rot-2' };
    service.bindSession(sess1, 'rot-scope-1');
    service.bindSession(sess2, 'rot-scope-2');
    const queued = { id: 'sess-rot-queued' };
    service.bindSession(queued, 'rot-scope-queued');
    async function write(session, id, text, seq = 1) {
      await rotCtx.events.parallel('session/event', session, {
        type: 'user/message',
        seq,
        time: 1700010000000 + seq * 1000,
        data: { id, role: 'user', content: [{ type: 'text', text }], source: { kind: 'user' } },
      });
    }

    // Hold a real row-level lock so backend1's upsertEvent transaction stays genuinely in flight.
    await blocker.query('BEGIN');
    blockerTxOpen = true;
    await blocker.query(`SELECT id FROM ai_messages WHERE session_id = 'sess-rot-1' FOR UPDATE`);

    // Start sess1 write on backend1 (blocks on the PostgreSQL row lock).
    await write(sess1, 'rot-lock-msg', 'updated-after-lock', 2);
    const deadline = Date.now() + 4000;
    while (true) {
      const { rows } = await inspector.query(
        'SELECT $1::int = ANY(pg_blocking_pids($2::int)) AS blocked',
        [blocker.processID, writerPid],
      );
      if (rows[0].blocked) break;
      assert(Date.now() < deadline, 'the injected pool did not block on the test row lock');
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    // A different scope must borrow the same pool before rotation.
    await write(queued, 'queued-msg', 'queued-on-v1');
    while (pool1.waitingCount === 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    assert(
      pool1.totalCount === 1 && pool1.waitingCount === 1,
      'expected one connection and one queued borrower',
    );
    assert(activeTarget.refs === 2, 'expected two leases on the retiring target');

    // Rotate credentials mid-transaction: retire backend1 and route new leases to backend2.
    activeTarget.retired = true;
    const retiredTarget = activeTarget;
    activeTarget = target2;
    assert(!retiredTarget.closed, 'retired backend1 must stay open while transaction is in flight');

    // New scope immediately uses rotated backend2 while backend1 is still blocked in flight.
    await write(sess2, 'rot-new-msg', 'written-on-v2');
    await rotCtx.events.parallel('session/flush', sess2);
    const v2Rows = await backend2.readMessages('sess-rot-2', 'rot-new-msg');
    assert(
      v2Rows.length === 1 && v2Rows[0].content === 'written-on-v2',
      `expected backend2 write during rotation, got ${JSON.stringify(v2Rows)}`,
    );
    assert(!retiredTarget.closed, 'retired backend1 closed before in-flight transaction drained');

    // Release the PostgreSQL row lock so backend1 drains its in-flight transaction and disposes cleanly.
    await blocker.query('COMMIT');
    blockerTxOpen = false;
    await Promise.all(
      [sess1, queued].map((session) => rotCtx.events.parallel('session/flush', session)),
    );
    const [queuedRow] = await backend2.readMessages(queued.id, 'queued-msg');
    assert(queuedRow?.content === 'queued-on-v1', 'queued v1 write was lost during rotation');
    assert(retiredTarget.closed, 'expected retired backend1 to close once in-flight lease drained');

    const v1Rows = await backend2.readMessages('sess-rot-1', 'rot-lock-msg');
    assert(
      v1Rows.length === 1 && v1Rows[0].content === 'updated-after-lock',
      `expected in-flight backend1 transaction to commit, got ${JSON.stringify(v1Rows)}`,
    );

    await rotCtx.fiber.dispose();
    // Ensure backend2 remains usable after plugin dispose (host owns close()).
    const postDispose = await backend2.readMessages('sess-rot-2', 'rot-new-msg');
    assert(postDispose.length === 1, 'expected host-owned backend2 to remain open after dispose');
    await rejects(() => backend1.readMessages('sess-rot-1', 'rot-lock-msg'), /not initialized/i);
    console.log(
      'Scenario 4 passed: injected PrismaPg bounded pool (max=1) + mid-transaction rotation',
    );
  } finally {
    if (blockerTxOpen) {
      await blocker.query('ROLLBACK').catch(() => {});
    }
    await blocker.end().catch(() => {});
    await inspector.end().catch(() => {});
    await rotCtx.fiber.dispose().catch(() => {});
    if (!target1.closed) {
      await backend1.close().catch(() => {});
      await pool1.end().catch(() => {});
    }
    if (!target2.closed) {
      await backend2.close().catch(() => {});
      await pool2.end().catch(() => {});
    }
  }
}

export async function runDynamicMultiDbLeg() {
  const sqliteUrl = process.env.DSH_DB_URL;
  const mysqlUrl = process.env.DSH_MYSQL_URL;
  const pgUrl = process.env.DSH_PG_URL;
  const s3Endpoint = process.env.DSH_S3_ENDPOINT;
  assert(
    sqliteUrl && mysqlUrl && pgUrl && s3Endpoint,
    'DSH_DB_URL, DSH_MYSQL_URL, DSH_PG_URL, DSH_S3_ENDPOINT are required',
  );

  const s3Bucket = process.env.DSH_S3_BUCKET || 'dsh-archive';
  const s3AccessKeyId = process.env.DSH_S3_ACCESS_KEY_ID || 'dsh-ci-key';
  const s3SecretAccessKey = process.env.DSH_S3_SECRET_ACCESS_KEY || 'dsh-ci-secret';
  const s3Config = (prefix) => ({
    endpoint: s3Endpoint,
    region: 'us-east-1',
    bucket: s3Bucket,
    prefix,
    forcePathStyle: true,
    accessKeyId: s3AccessKeyId,
    secretAccessKey: s3SecretAccessKey,
  });

  const workDir = join(process.env.RUNNER_TEMP ?? tmpdir(), 'dsh-storage-dynamic-e2e');
  rmSync(workDir, { recursive: true, force: true });
  mkdirSync(workDir, { recursive: true });

  pushSchema('sqlite', sqliteUrl);
  pushSchema('mysql', mysqlUrl);
  pushSchema('postgresql', pgUrl);

  const mods = await loadModules(workDir);
  const s3 = new mods.S3Client({
    endpoint: s3Endpoint,
    region: 'us-east-1',
    forcePathStyle: true,
    credentials: { accessKeyId: s3AccessKeyId, secretAccessKey: s3SecretAccessKey },
  });
  try {
    await s3.send(new mods.CreateBucketCommand({ Bucket: s3Bucket }));
  } catch (err) {
    if (err?.name !== 'BucketAlreadyOwnedByYou' && err?.name !== 'BucketAlreadyExists') {
      throw err;
    }
  }

  const sqliteBackend = mods.createDatabaseBackend({ provider: 'sqlite', url: sqliteUrl });
  const mysqlBackend = mods.createDatabaseBackend({ provider: 'mysql', url: mysqlUrl });
  const pgBackend = mods.createDatabaseBackend({ provider: 'postgresql', url: pgUrl });

  const observers = {};
  try {
    observers.sqlite = await openObserver('sqlite', sqliteUrl);
    observers.mysql = await openObserver('mysql', mysqlUrl);
    observers.postgresql = await openObserver('postgresql', pgUrl);
    await Promise.all([sqliteBackend.init(), mysqlBackend.init(), pgBackend.init()]);
    await verifyDynamicRouting(mods, { sqliteBackend, mysqlBackend, pgBackend, observers });
    await verifyArchiveToggle(mods, {
      workDir,
      sqliteUrl,
      sqliteBackend,
      observer: observers.sqlite,
      s3,
      s3Bucket,
      s3Config,
    });
    await verifyCompactionTransitions(mods, {
      workDir,
      pgUrl,
      pgBackend,
      observer: observers.postgresql,
      s3,
      s3Bucket,
      s3Config,
    });
    await verifyAdapterPoolRotation(mods, { pgUrl });
  } finally {
    s3.destroy();
    await Promise.all([
      sqliteBackend.close(),
      mysqlBackend.close(),
      pgBackend.close(),
      ...Object.values(observers).map((client) => client.$disconnect()),
    ]);
  }

  console.log('SCENARIO_OK dynamic (multi-db + archive toggle + compaction E2E)');
}
