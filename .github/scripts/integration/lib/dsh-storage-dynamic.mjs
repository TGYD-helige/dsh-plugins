/**
 * Focused E2E scenarios for @amaster.ai/dsh-storage:
 *   1. PR 1 dynamic database routing: 3 sessions with overlapping IDs routed via one
 *      `dshStorageResolver` to real SQLite, MySQL, and PostgreSQL databases.
 *   2. `archive.enabled: false` (no `dsh_session_archives` table, zero S3 writes)
 *      vs `archive.enabled: true` (manifest commit + RustFS object verification).
 *   3. Before vs after compaction (`compaction/end`) state transitions across SQL
 *      and S3 archive (PostgreSQL + RustFS), with pruning off -> on + cold restore.
 */

import { deepStrictEqual } from 'node:assert/strict';
import { mkdirSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { run } from './ci-shared.mjs';

function assert(cond, msg) {
  if (!cond) throw new Error(`assertion failed: ${msg}`);
}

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

async function loadModules() {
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
  const { apply } = await import(pkgUrl('lib/index.js').href);
  const { DatabaseBackend } = await import(pkgUrl('lib/backends/database.js').href);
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
    apply,
    DatabaseBackend,
  };
}

function createS3Config({ endpoint, bucket, prefix, accessKeyId, secretAccessKey }) {
  return {
    endpoint,
    region: 'us-east-1',
    bucket,
    prefix,
    forcePathStyle: true,
    accessKeyId,
    secretAccessKey,
  };
}

async function emitEvent(ctx, session, type, data, opts) {
  const ev = session.append(type, data, opts);
  await ctx.events.parallel('session/event', session, ev);
  return ev;
}

async function readSessionMessages(backend, sessionId) {
  const rows = await backend.client().aiMessage.findMany({
    where: { sessionId, deletedAt: null },
    orderBy: [{ createdAt: 'asc' }, { id: 'asc' }],
  });
  return rows.map((row) => {
    const metadata =
      typeof row.metadata === 'string' ? JSON.parse(row.metadata) : (row.metadata ?? {});
    const toolCalls = typeof row.toolCalls === 'string' ? JSON.parse(row.toolCalls) : row.toolCalls;
    return {
      ...row,
      logicalId: metadata?.id ?? row.id,
      metadata,
      toolCalls,
    };
  });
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

  const workDir = join(process.env.RUNNER_TEMP ?? tmpdir(), 'dsh-storage-dynamic-e2e');
  rmSync(workDir, { recursive: true, force: true });
  mkdirSync(workDir, { recursive: true });

  // Push schemas to all three real databases.
  pushSchema('sqlite', sqliteUrl);
  pushSchema('mysql', mysqlUrl);
  pushSchema('postgresql', pgUrl);

  const {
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
    apply,
    DatabaseBackend,
  } = await loadModules();

  const s3 = new S3Client({
    endpoint: s3Endpoint,
    region: 'us-east-1',
    forcePathStyle: true,
    credentials: { accessKeyId: s3AccessKeyId, secretAccessKey: s3SecretAccessKey },
  });
  try {
    await s3.send(new CreateBucketCommand({ Bucket: s3Bucket }));
  } catch (err) {
    if (err?.name !== 'BucketAlreadyOwnedByYou' && err?.name !== 'BucketAlreadyExists') {
      throw err;
    }
  }

  const sqliteBackend = new DatabaseBackend({ provider: 'sqlite', url: sqliteUrl });
  const mysqlBackend = new DatabaseBackend({ provider: 'mysql', url: mysqlUrl });
  const pgBackend = new DatabaseBackend({ provider: 'postgresql', url: pgUrl });
  await Promise.all([sqliteBackend.init(), mysqlBackend.init(), pgBackend.init()]);

  try {
    // =========================================================================
    // 1. PR 1 dynamic database routing: 3 distinct sessions -> SQLite / MySQL / PostgreSQL
    // =========================================================================
    const backendsByScope = new Map([
      [
        'scope-sqlite',
        {
          sessionId: 'sess-dyn-sqlite',
          backend: sqliteBackend,
          targetId: 'db-sqlite',
          text: 'sqlite-only-payload',
        },
      ],
      [
        'scope-mysql',
        {
          sessionId: 'sess-dyn-mysql',
          backend: mysqlBackend,
          targetId: 'db-mysql',
          text: 'mysql-only-payload',
        },
      ],
      [
        'scope-pg',
        {
          sessionId: 'sess-dyn-pg',
          backend: pgBackend,
          targetId: 'db-pg',
          text: 'pg-only-payload',
        },
      ],
    ]);
    const leaseCounts = new Map();
    const releaseCounts = new Map();

    const dynCtx = new Context();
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
    apply(dynCtx, {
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
    const unboundSess = { id: 'unbound-dyn-sess' };
    await dynCtx.events.parallel('session/event', unboundSess, {
      type: 'user/message',
      seq: 1,
      time: 1700001000001,
      data: {
        id: 'unbound-msg-1',
        role: 'user',
        content: [{ type: 'text', text: 'must-not-land' }],
        source: { kind: 'user' },
      },
    });

    for (const sess of liveSessions) {
      await dynCtx.events.parallel('session/flush', sess);
      dynCtx.events.emit('session/disposed', sess);
    }
    await dynCtx.fiber.dispose();

    const allDynamicSessionIds = [...backendsByScope.values()].map((e) => e.sessionId);
    for (const [scope, entry] of backendsByScope) {
      const rows = await readSessionMessages(entry.backend, entry.sessionId);
      assert(
        rows.length === 1 && rows[0].content === entry.text,
        `${scope} expected 1 message '${entry.text}' for ${entry.sessionId}, got ${JSON.stringify(rows)}`,
      );
      for (const otherId of allDynamicSessionIds) {
        if (otherId === entry.sessionId) continue;
        const leaked = await readSessionMessages(entry.backend, otherId);
        assert(leaked.length === 0, `${scope} unexpectedly received rows from ${otherId}`);
      }
      const unboundRows = await readSessionMessages(entry.backend, 'unbound-dyn-sess');
      assert(unboundRows.length === 0, `${scope} unexpectedly wrote unbound session`);
      const rollup = await entry.backend.readSession(entry.sessionId);
      assert(
        rollup?.messageCount === 1,
        `${scope} expected messageCount=1, got ${rollup?.messageCount}`,
      );
      assert(
        (leaseCounts.get(scope) ?? 0) >= 1 && leaseCounts.get(scope) === releaseCounts.get(scope),
        `${scope} lease/release mismatch: leased=${leaseCounts.get(scope)} released=${releaseCounts.get(scope)}`,
      );
    }
    console.log('Scenario 1 passed: dynamic routing across SQLite, MySQL, and PostgreSQL');

    // =========================================================================
    // 2. archive.enabled: false (no archive table, 0 S3 objects) vs true
    // =========================================================================
    const archiveOffDbPath = join(workDir, 'archive-off.db');
    const archiveOffUrl = `file:${archiveOffDbPath}`;
    pushSchema('sqlite', archiveOffUrl);
    // Drop dsh_session_archives to prove archive.enabled=false never touches it.
    const rawOffDb = new DatabaseSync(archiveOffDbPath);
    rawOffDb.exec('DROP TABLE dsh_session_archives');
    rawOffDb.close();

    const offSessionsRoot = join(workDir, 'archive-off-sessions');
    mkdirSync(offSessionsRoot, { recursive: true });
    const offCtx = new Context();
    new PersistedSessionDataService(offCtx);
    await jsonl.apply(offCtx, { root: offSessionsRoot, compression: 'none' });
    apply(offCtx, {
      enabled: true,
      database: { enabled: true, provider: 'sqlite', url: archiveOffUrl },
      archive: { enabled: false },
    });
    const offService = offCtx.get('dshStorage');
    const offSessId = SessionId('sess-archive-off');
    const offSession = Session.fromData(
      await offCtx.sessionData.create({
        version: SESSION_FORMAT_VERSION,
        id: offSessId,
        cwd: workDir,
        createdAt: 1700002000000,
        isSeeded: false,
        delegationDepth: 0,
      }),
      { mode: 'create' },
    );
    await emitEvent(
      offCtx,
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
    await offCtx.get('sessionPersistence').flush(offSessId);
    await offCtx.events.parallel('session/flush', offSession);
    const offHistoryId = await offService.archiveSession(offSessId);
    assert(
      typeof offHistoryId === 'string' && offHistoryId.length > 0,
      'archiveSession failed with archive=false',
    );

    let prepOffErr = null;
    try {
      await offService.prepareSession(offSessId);
    } catch (err) {
      prepOffErr = err;
    }
    assert(
      prepOffErr && /archive is not enabled/i.test(String(prepOffErr)),
      `expected archive-not-enabled error on prepareSession, got ${prepOffErr}`,
    );
    await offSession.data.close();
    await offCtx.fiber.dispose();

    const offListed = await s3.send(
      new ListObjectsV2Command({ Bucket: s3Bucket, Prefix: 'ci-archive-off/' }),
    );
    assert((offListed.Contents?.length ?? 0) === 0, 'archive=false unexpectedly uploaded to S3');

    // Now archive.enabled: true with pruneArchivedMessages: false (default backup mode).
    const onSessionsRoot = join(workDir, 'archive-on-sessions');
    mkdirSync(onSessionsRoot, { recursive: true });
    const onCtx = new Context();
    new PersistedSessionDataService(onCtx);
    await jsonl.apply(onCtx, { root: onSessionsRoot, compression: 'none' });
    apply(onCtx, {
      enabled: true,
      database: { enabled: true, provider: 'sqlite', url: sqliteUrl },
      archive: {
        enabled: true,
        provider: 's3',
        persistenceRoot: onSessionsRoot,
        s3: createS3Config({
          endpoint: s3Endpoint,
          bucket: s3Bucket,
          prefix: 'ci-archive-on/',
          accessKeyId: s3AccessKeyId,
          secretAccessKey: s3SecretAccessKey,
        }),
        retention: { pruneArchivedMessages: false },
      },
    });
    const onService = onCtx.get('dshStorage');
    const onSessId = SessionId('sess-archive-on');
    const onSession = Session.fromData(
      await onCtx.sessionData.create({
        version: SESSION_FORMAT_VERSION,
        id: onSessId,
        cwd: workDir,
        createdAt: 1700002100000,
        isSeeded: false,
        delegationDepth: 0,
      }),
      { mode: 'create' },
    );
    await emitEvent(
      onCtx,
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
    await onCtx.get('sessionPersistence').flush(onSessId);
    await onCtx.events.parallel('session/flush', onSession);
    const onSync = await onService.requestSync(onSessId, { localScopeVerified: true });
    assert(
      onSync.status === 'committed' && onSync.revision === 1,
      `archive=true sync failed: ${JSON.stringify(onSync)}`,
    );
    await onService.drainArchive();
    await onSession.data.close();
    await onCtx.fiber.dispose();

    const onManifest = await sqliteBackend.readArchive('', onSessId);
    assert(
      onManifest?.status === 'committed' &&
        onManifest.revision === 1 &&
        onManifest.cleanupWatermark === null,
      `unexpected archive=true manifest: ${JSON.stringify(onManifest)}`,
    );
    const onHead = await s3.send(
      new HeadObjectCommand({ Bucket: s3Bucket, Key: onManifest.objectKey }),
    );
    assert(
      onHead.ContentLength === onManifest.sizeBytes,
      'RustFS object size mismatch for archive=true',
    );
    const onSqlRows = await readSessionMessages(sqliteBackend, onSessId);
    assert(
      onSqlRows.length === 1 && onSqlRows[0].logicalId === 'on-u1',
      'SQL row should stay intact when pruning is off',
    );
    console.log('Scenario 2 passed: archive.enabled false vs true');

    // =========================================================================
    // 3. Compaction before/after state transitions on PostgreSQL + RustFS
    // =========================================================================
    const cmpRoot = join(workDir, 'pg-compaction-sessions');
    mkdirSync(cmpRoot, { recursive: true });
    const cmpSessId = SessionId('sess-pg-compaction-e2e');
    const cmpS3 = createS3Config({
      endpoint: s3Endpoint,
      bucket: s3Bucket,
      prefix: 'ci-compaction/',
      accessKeyId: s3AccessKeyId,
      secretAccessKey: s3SecretAccessKey,
    });

    const cmpCtx = new Context();
    new PersistedSessionDataService(cmpCtx);
    await jsonl.apply(cmpCtx, { root: cmpRoot, compression: 'none' });
    apply(cmpCtx, {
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
    });
    const cmpService = cmpCtx.get('dshStorage');
    const cmpPersistence = cmpCtx.get('sessionPersistence');
    const cmpSession = Session.fromData(
      await cmpCtx.sessionData.create({
        version: SESSION_FORMAT_VERSION,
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
    await emitEvent(cmpCtx, cmpSession, 'turn/start', { turn: 1 });
    await emitEvent(
      cmpCtx,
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
    await emitEvent(cmpCtx, cmpSession, 'step/start', { turn: 1, step: 1 });
    await emitEvent(
      cmpCtx,
      cmpSession,
      'assistant/message',
      {
        turn: 1,
        step: 1,
        stream: [],
        message: {
          id: 'cmp-a1',
          role: 'assistant',
          content: [
            { type: 'tool-call', id: 'cmp-call-1', name: 'read_file', arguments: toolArgs },
          ],
          source: { kind: 'model', provider: 'deepseek-official', model: 'deepseek-v4-flash' },
        },
        usage: { inputTokens: 20, outputTokens: 10 },
      },
      { surfaceOp: 'append' },
    );
    await emitEvent(cmpCtx, cmpSession, 'tool/call', {
      turn: 1,
      step: 1,
      callId: 'cmp-call-1',
      name: 'read_file',
      arguments: toolArgs,
    });
    await emitEvent(
      cmpCtx,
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
    await emitEvent(cmpCtx, cmpSession, 'step/end', { turn: 1, step: 1 });

    const phaseALastSeq = cmpSession.snapshotEvents().at(-1).seq;
    await cmpPersistence.flush(cmpSessId);
    await cmpCtx.events.parallel('session/flush', cmpSession);
    const syncA = await cmpService.requestSync(cmpSessId, { localScopeVerified: true });
    assert(
      syncA.status === 'committed' && syncA.revision === 1,
      `Phase A sync failed: ${JSON.stringify(syncA)}`,
    );

    const sqlPhaseA = await readSessionMessages(pgBackend, cmpSessId);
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
    await s3.send(new HeadObjectCommand({ Bucket: s3Bucket, Key: manifestA.objectKey }));

    // Phase B: Trigger compaction + append post-compaction message (pruning still OFF).
    await emitEvent(cmpCtx, cmpSession, 'compaction/start', { compactionId: 'pg-cmp-1', turn: 1 });
    await emitEvent(cmpCtx, cmpSession, 'compaction/summary', {
      compactionId: 'pg-cmp-1',
      turn: 1,
      shadowedRange: { start: 1, end: 5 },
      shadowedSeqs: [1, 3, 5],
      summary: 'compacted summary',
    });
    await emitEvent(cmpCtx, cmpSession, 'compaction/end', { compactionId: 'pg-cmp-1', turn: 1 });
    await emitEvent(cmpCtx, cmpSession, 'turn/end', { turn: 1 });
    await emitEvent(
      cmpCtx,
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
    await cmpPersistence.flush(cmpSessId);
    await cmpCtx.events.parallel('session/flush', cmpSession);
    const syncB = await cmpService.requestSync(cmpSessId, { localScopeVerified: true });
    assert(
      syncB.status === 'committed' && syncB.revision === 2,
      `Phase B sync failed: ${JSON.stringify(syncB)}`,
    );
    const rollupBeforePrune = await pgBackend.readSession(cmpSessId);
    await cmpSession.data.close();
    await cmpCtx.fiber.dispose();

    const sqlPhaseB = await readSessionMessages(pgBackend, cmpSessId);
    assert(
      sqlPhaseB.some((r) => r.logicalId === 'cmp-u1') &&
        sqlPhaseB.some((r) => r.logicalId === 'cmp-a1') &&
        sqlPhaseB.some(
          (r) => r.type === 'utility_compressor' && JSON.parse(r.content).length > 0,
        ) &&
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
    // Both rev-1 and rev-2 objects remain intact in RustFS.
    await s3.send(new HeadObjectCommand({ Bucket: s3Bucket, Key: manifestA.objectKey }));
    await s3.send(new HeadObjectCommand({ Bucket: s3Bucket, Key: manifestB.objectKey }));

    // Phase C: Enable pruning on fresh Context -> prunes pre-compaction rows without re-uploading,
    // preserves checkpoint + post-compaction row + lifetime rollup, and cold restore recovers full history.
    const pruneCtx = new Context();
    await jsonl.apply(pruneCtx, { root: cmpRoot, compression: 'none' });
    apply(pruneCtx, {
      enabled: true,
      database: { enabled: true, provider: 'postgresql', url: pgUrl },
      archive: {
        enabled: true,
        provider: 's3',
        persistenceRoot: cmpRoot,
        s3: cmpS3,
        retention: { pruneArchivedMessages: true },
      },
    });
    const pruneSync = await pruneCtx.get('dshStorage').requestSync(cmpSessId, {
      localScopeVerified: true,
    });
    assert(
      pruneSync.status === 'unchanged' && pruneSync.revision === 2,
      `Phase C expected unchanged rev 2 cleanup without re-upload, got ${JSON.stringify(pruneSync)}`,
    );
    await pruneCtx.get('dshStorage').drainArchive();
    await pruneCtx.fiber.dispose();

    const sqlPhaseC = await readSessionMessages(pgBackend, cmpSessId);
    assert(
      !sqlPhaseC.some((r) => r.logicalId === 'cmp-u1') &&
        !sqlPhaseC.some((r) => r.logicalId === 'cmp-a1') &&
        sqlPhaseC.some((r) => r.type === 'utility_compressor') &&
        sqlPhaseC.some((r) => r.logicalId === 'cmp-u2'),
      `Phase C SQL after pruning mismatch: ${JSON.stringify(sqlPhaseC.map((r) => ({ id: r.logicalId, type: r.type })))}`,
    );
    const rollupAfterPrune = await pgBackend.readSession(cmpSessId);
    assert(
      rollupAfterPrune?.messageCount === rollupBeforePrune?.messageCount &&
        rollupAfterPrune?.totalTokens === rollupBeforePrune?.totalTokens &&
        rollupAfterPrune?.firstMessageAt?.getTime() ===
          rollupBeforePrune?.firstMessageAt?.getTime() &&
        rollupAfterPrune?.lastMessageAt?.getTime() === rollupBeforePrune?.lastMessageAt?.getTime(),
      `Phase C lifetime rollup drifted after pruning: before=${JSON.stringify(rollupBeforePrune)} after=${JSON.stringify(rollupAfterPrune)}`,
    );
    const manifestC = await pgBackend.readArchive('', cmpSessId);
    assert(
      manifestC?.revision === 2 && manifestC.cleanupWatermark === phaseBLastSeq,
      `Phase C manifest mismatch: ${JSON.stringify(manifestC)}`,
    );

    // Wipe local sessionsRoot and cold-restore from RustFS -> full ordered history matches Phase B!
    rmSync(cmpRoot, { recursive: true, force: true });
    mkdirSync(cmpRoot, { recursive: true });
    const restoreCtx = new Context();
    await jsonl.apply(restoreCtx, { root: cmpRoot, compression: 'none' });
    apply(restoreCtx, {
      enabled: true,
      database: { enabled: true, provider: 'postgresql', url: pgUrl },
      archive: {
        enabled: true,
        provider: 's3',
        persistenceRoot: cmpRoot,
        s3: cmpS3,
        retention: { pruneArchivedMessages: true },
      },
    });
    const prep = await restoreCtx.get('dshStorage').prepareSession(cmpSessId);
    assert(
      prep.state === 'restored-from-archive',
      `expected restored-from-archive, got ${JSON.stringify(prep)}`,
    );
    const readH = await restoreCtx.get('sessionPersistence').open(cmpSessId, 'read');
    const restored = await readH.read(0);
    await readH.close();
    deepStrictEqual(restored.events, phaseBEvents);
    await restoreCtx.fiber.dispose();
    console.log(
      'Scenario 3 passed: compaction before/after SQL + RustFS archive transitions & cold restore',
    );
  } finally {
    s3.destroy();
    await Promise.all([sqliteBackend.close(), mysqlBackend.close(), pgBackend.close()]);
  }

  console.log('SCENARIO_OK dynamic (multi-db + archive toggle + compaction E2E)');
}
