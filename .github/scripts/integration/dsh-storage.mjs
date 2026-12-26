/**
 * dsh-storage integration scenario, two leg shapes driven by DSH_PROVIDER:
 *
 * - base leg (DSH_PROVIDER unset / 'sqlite'): boot the dsh headless profile
 *   with the packed plugin, run one real LLM query ($DSH_INTEGRATION_MODEL,
 *   default deepseek-v4-flash, through the integration gateway), then assert
 *   the session mirror landed in SQLite.
 * - backend-only leg (DSH_DB_URL set; sqlite/mysql/postgresql/sqlserver): no dsh
 *   boot, no LLM, no secrets — db push the variant schema and drive
 *   DatabaseBackend against the service database in DSH_DB_URL.
 *
 * Contract with .github/workflows/integration.yml:
 *   env in : DSH_INTEGRATION_BASE_URL, DSH_INTEGRATION_API_KEY, DSH_PKG_TARBALL (base leg)
 *            DSH_DB_URL (provider legs)
 *   env opt: DSH_PROVIDER, DSH_INTEGRATION_MODEL, DSH_HOME (default
 *            <workdir>/dsh-home), DSH_CLI (default 'dsh'), RUNNER_TEMP
 *            (default os.tmpdir())
 *   exit   : non-zero on any failure
 */

import { deepStrictEqual, rejects } from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import {
  integrationModel,
  modelPerformancePatch,
  netEnv,
  requireEnv,
  run,
} from './lib/ci-shared.mjs';

const workDir = join(process.env.RUNNER_TEMP ?? tmpdir(), 'dsh-storage-e2e');
mkdirSync(workDir, { recursive: true });
const dbPath = join(workDir, 'dsh.db');
const dshHome = process.env.DSH_HOME ?? join(workDir, 'dsh-home');
const dsh = process.env.DSH_CLI ?? 'dsh';

const provider = process.env.DSH_PROVIDER || 'sqlite';
if (process.env.DSH_SIGKILL_PHASE) {
  await runSigkillChildPhase(process.env.DSH_SIGKILL_PHASE);
  process.exit(0);
}
if (provider === 'dynamic') {
  const { runDynamicMultiDbLeg } = await import('./lib/dsh-storage-dynamic.mjs');
  await runDynamicMultiDbLeg();
  process.exit(0);
}
if (process.env.DSH_DB_URL) {
  await backendOnlyLeg(provider);
  process.exit(0);
}

const { DSH_INTEGRATION_BASE_URL, DSH_INTEGRATION_API_KEY, DSH_PKG_TARBALL } = process.env;
requireEnv(['DSH_INTEGRATION_BASE_URL', 'DSH_INTEGRATION_API_KEY', 'DSH_PKG_TARBALL']);
const expectedModel = integrationModel();

const dshHomeEnv = { DSH_HOME: dshHome };

// 1. Install the packed bundle — `dsh plugin` forwards to pnpm in the profile
//    directory and auto-registers any dependency with a dsh.bundle patch.
run(dsh, ['plugin', '--profile', 'headless', 'add', resolve(DSH_PKG_TARBALL)], {
  cwd: workDir,
  env: dshHomeEnv,
});

// 2. The profile template sets autoInstallPeers: false, so the plugin's
//    runtime peers (Prisma 7 client + the sqlite driver adapter) must be
//    added explicitly. The PrismaClient itself ships pre-generated in the
//    bundle — no generate step here.
run(
  dsh,
  [
    'plugin',
    '--profile',
    'headless',
    'add',
    '@prisma/client@7.9.1',
    '@prisma/adapter-libsql@7.9.1',
  ],
  { cwd: workDir, env: dshHomeEnv },
);

// 3. Enable the sqlite mirror through the profile's user patch layer (an
//    id-targeted row replaces the bundle row's whole config). The template
//    file is one top-level YAML array (`[]`), so rewrite it wholesale. The
//    agent-default-model row restates the model explicitly so the scenario is
//    pinned rather than inheriting the dsh-base default. The
//    llm-deepseek row disables thinking: with reasoning enabled, this
//    gateway stochastically garbles tool calls (empty tool name — observed
//    in CI), and the scenario does not need thinking.
const patchPath = join(dshHome, 'profiles', 'headless', 'cordis.patch.yml');
writeFileSync(
  patchPath,
  `# dsh-storage integration scenario: enable the sqlite mirror, pin the model.
- id: storage-mirror
  config:
    enabled: true
    database:
      enabled: true
      provider: sqlite
      url: file:${dbPath}

- id: agent-default-model
  config:
    provider: deepseek-official
    model: ${expectedModel}

- id: llm-deepseek
  config:
    thinking: disabled
    # Scenarios need only short answers; dsh's 256000 default is rejected by
    # smaller-cap models (glm-5.3-flash caps max_tokens at 131072).
    maxTokens: 16384
${modelPerformancePatch(dshHome)}
`,
);
console.log(`--- ${patchPath} ---\n${readFileSync(patchPath, 'utf8')}`);

// 4. Create the tables with the schema variant shipped in the bundle
//    (`db push --url` still works in Prisma 7; the URL moved out of the
//    schema only for config-file flows).
const schemaPath = join(
  dshHome,
  'profiles',
  'headless',
  'node_modules',
  '@amaster.ai',
  'dsh-storage',
  'prisma',
  'schema.sqlite.prisma',
);
run(
  'pnpm',
  ['dlx', 'prisma@7.9.1', 'db', 'push', '--schema', schemaPath, '--url', `file:${dbPath}`],
  { cwd: workDir },
);

// 5. One real query, seeded to force a tool round-trip: the marker file's
//    unique content can only reach the transcript through a tool result, so
//    the database assertions below prove the full
//    user → assistant(tool-call) → tool/result → assistant chain landed.
//    The gateway and key arrive through the adapter's documented env seams
//    (@deepseek-ai/dsh-llm-deepseek README: apiKeyEnv defaults to
//    DEEPSEEK_API_KEY, baseURL falls back to $DEEPSEEK_BASE_URL); the model
//    is pinned via the agent-default-model patch row above.
const markerFile = 'ci-marker.txt';
const markerContent = 'ci-dsh-storage-marker-7788';
writeFileSync(join(workDir, markerFile), `${markerContent}\n`);
const prompt = `请用工具读取当前目录下的 ${markerFile}，并把它的内容原样复述给我`;

function dbHasMarkerResult() {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    return (
      db
        .prepare(
          "SELECT COUNT(*) c FROM ai_messages WHERE type = 'model' AND tool_calls LIKE '%' || ? || '%'",
        )
        .get(markerContent).c > 0
    );
  } finally {
    db.close();
  }
}

// deepseek-v4-flash through the gateway stochastically emits malformed tool
// calls (empty tool name — observed in CI), and may also finish a tool
// round-trip with empty wrap-up prose. Both are model variance, so retry
// with a fresh database until the marker-bearing tool result lands (the real
// acceptance gate) or the attempts run out.
for (let attempt = 1; attempt <= 3; attempt++) {
  if (attempt > 1) {
    // A retried run is a new session in the same file — start clean.
    rmSync(dbPath, { force: true });
    run(
      'pnpm',
      ['dlx', 'prisma@7.9.1', 'db', 'push', '--schema', schemaPath, '--url', `file:${dbPath}`],
      { cwd: workDir },
    );
  }
  console.log(`\n$ dsh --profile headless "${prompt}" (attempt ${attempt})`);
  const query = spawnSync(dsh, ['--profile', 'headless', prompt], {
    cwd: workDir,
    encoding: 'utf8',
    timeout: 8 * 60_000,
    env: {
      ...netEnv(),
      ...dshHomeEnv,
      DSH_TELEMETRY_DISABLED: '1',
      // Ephemeral CI workspace: never stall on tool approval prompts.
      DSH_PERMISSION_MODE: 'danger-full-access',
      DEEPSEEK_BASE_URL: DSH_INTEGRATION_BASE_URL,
      DEEPSEEK_API_KEY: DSH_INTEGRATION_API_KEY,
    },
  });
  process.stdout.write(query.stdout ?? '');
  process.stderr.write(query.stderr ?? '');
  if (query.error) throw query.error;
  if (query.status !== 0) throw new Error(`dsh headless exited ${query.status}`);
  if (!query.stdout?.trim()) console.log('::warning::empty answer from dsh headless');
  if (dbHasMarkerResult()) break;
  console.log('::warning::attempt produced no marker-bearing tool result');
}

// 6. Assert the mirror in SQLite.
console.log('\n--- ai_messages ---');
const db = new DatabaseSync(dbPath, { readOnly: true });
const messages = db
  .prepare(
    'SELECT session_id, type, content, model, metadata, tool_calls FROM ai_messages ORDER BY rowid',
  )
  .all();
for (const m of messages) {
  console.log(
    ` [${m.type}] model=${m.model ?? '-'} content=${JSON.stringify(String(m.content).slice(0, 80))} metadata=${m.metadata}`,
  );
}
console.log('--- ai_chat_histories ---');
const histories = db.prepare('SELECT * FROM ai_chat_histories').all();
for (const h of histories) console.log(` ${JSON.stringify(h)}`);
db.close();

function assert(cond, msg) {
  if (!cond) throw new Error(`assertion failed: ${msg}`);
}

const user = messages.find((m) => m.type === 'user' && String(m.content).includes(markerFile));
// The tool-calling assistant row can carry an empty text body (the model may
// finish with no wrap-up prose), so don't require non-empty content here.
const model = messages.find((m) => m.type === 'model');
assert(user, 'user message row with the prompt missing');
assert(model, 'assistant message row missing');
assert(model.model === expectedModel, `expected model=${expectedModel}, got ${model.model}`);
for (const m of messages) {
  const meta = JSON.parse(m.metadata);
  assert(
    typeof meta.id === 'string' && meta.id.length > 0,
    `row missing metadata.id: ${m.metadata}`,
  );
}

// The tool round-trip, proven from the database: the marker content only
// exists on disk, so it can only appear in the transcript via a tool result.
const toolCallIds = new Set();
let markerResult = false;
for (const m of messages) {
  if (m.type !== 'model' || !m.tool_calls) continue;
  for (const block of JSON.parse(m.tool_calls)) {
    toolCallIds.add(block.id);
    if (JSON.stringify(block.result ?? '').includes(markerContent)) markerResult = true;
  }
}
assert(!messages.some((m) => m.type === 'tool'), 'tool/result must not create a separate tool row');
assert(markerResult, 'no model tool_calls result contains the marker content');
assert(toolCallIds.size > 0, 'no tool-call block in any assistant row');
// Repeating the marker in prose is the model's choice, not a correctness gate.
if (!messages.some((m) => m.type === 'model' && String(m.content).includes(markerContent))) {
  console.log('::warning::no assistant row repeated the marker content (empty wrap-up prose)');
}

assert(histories.length === 1, `expected 1 session row, got ${histories.length}`);
const history = histories[0];
assert(history.session_id === user.session_id, 'session row id mismatch');
assert(
  Number(history.message_count) >= 3,
  `message_count=${history.message_count} < 3 (user + assistant/tool-call + assistant)`,
);
assert(Number(history.total_tokens) > 0, `total_tokens=${history.total_tokens} == 0`);
assert(
  history.first_message_at != null && history.last_message_at != null,
  'message timestamps missing',
);

console.log(
  `\nSCENARIO_OK (messages=${messages.length}, toolCalls=${toolCallIds.size}, title=${JSON.stringify(history.title)})`,
);

/**
 * Backend-only provider leg: db push the variant schema, drive
 * DatabaseBackend against the service database in DSH_DB_URL, and read the
 * rows back through the provider's own pre-generated client. No dsh boot,
 * no LLM, no secrets — the per-provider delta lives entirely in the
 * adapter/schema/read-write path this exercises.
 */
async function backendOnlyLeg(dbProvider) {
  const url = process.env.DSH_DB_URL;
  if (!url) throw new Error('DSH_DB_URL is required for provider legs');
  const pkgUrl = (rel) => new URL(`../../../packages/dsh-storage/${rel}`, import.meta.url);

  // 1. Create the tables with the shipped schema variant.
  const pushSchema = (databaseUrl = url) =>
    run('pnpm', [
      'dlx',
      'prisma@7.9.1',
      'db',
      'push',
      '--schema',
      fileURLToPath(pkgUrl(`prisma/schema.${dbProvider}.prisma`)),
      '--url',
      databaseUrl,
    ]);
  pushSchema();

  // 2. Write through the real backend (same code path as production).
  const { DatabaseBackend, createAdapter } = await import(pkgUrl('lib/backends/database.js').href);
  const { mergeToolResult } = await import(pkgUrl('lib/projector.js').href);
  const backend = new DatabaseBackend({ provider: dbProvider, url });
  await backend.init();
  await backend.upsertEvent(
    {
      id: 'm1',
      sessionId: 's1',
      historyId: null,
      type: 'user',
      content: `hello from ${dbProvider}`,
      metadata: { event: 'user/message', seq: 1 },
      createdAt: new Date(1700000000000),
    },
    {
      sessionId: 's1',
      messageCount: 1,
      totalTokens: 0,
      firstMessageAt: new Date(1700000000000),
      lastMessageAt: new Date(1700000000000),
    },
  );
  const replayState = {
    response: {
      kind: 'deepseek-messages',
      version: 1,
      model: 'deepseek-v4-flash',
      requestId: 'r1',
    },
    blocks: [
      { type: 'reasoning', signature: 'opaque-signature' },
      { type: 'text' },
      { type: 'tool-call' },
    ],
  };
  await backend.upsertMessage({
    id: 'a1',
    sessionId: 's1',
    historyId: null,
    type: 'model',
    content: 'hi',
    thoughts: [{ content: 'thinking…', thoughtSignature: 'opaque-signature' }],
    model: 'deepseek-v4-flash',
    tokens: { inputTokens: 10, outputTokens: 5 },
    toolCalls: [{ type: 'tool-call', id: 'c1', name: 'read', arguments: '{}' }],
    metadata: {
      event: 'assistant/message',
      seq: 2,
      source: { kind: 'model', provider: 'deepseek', model: 'deepseek-v4-flash', replayState },
    },
    createdAt: new Date(1700000001000),
  });
  const toolResultContent = [
    { type: 'text', text: 'file contents' },
    {
      type: 'image',
      attachment: {
        attachmentId: 'image-1',
        mediaType: 'image/png',
        bytes: 4,
        width: 1,
        height: 1,
      },
    },
    { type: 'text', text: 'end of result' },
  ];
  const resultEvent = {
    type: 'tool/result',
    data: {
      message: {
        role: 'tool',
        source: { kind: 'tool', callId: 'c1' },
        toolCallId: 'c1',
        isError: true,
        content: toolResultContent,
      },
    },
  };
  for (let delivery = 0; delivery < 2; delivery++) {
    const row = mergeToolResult(resultEvent, await backend.readToolCallMessages('s1', 'c1'));
    assert(
      row?.id === 'a1',
      `tool result did not match the persisted model call: ${JSON.stringify(row)}`,
    );
    await backend.upsertMessage(row);
  }
  // Redelivery must update in place, not duplicate (deterministic PK).
  await backend.upsertMessage({
    id: 'm1',
    sessionId: 's1',
    historyId: null,
    type: 'user',
    content: `hello from ${dbProvider} (edited)`,
    metadata: { event: 'user/message', seq: 1 },
    createdAt: new Date(1700000000000),
  });
  await backend.upsertSession({
    sessionId: 's1',
    title: 'CI',
    messageCount: 2,
    totalTokens: 15,
    firstMessageAt: new Date(1700000000000),
    lastMessageAt: new Date(1700000001000),
  });

  // 3. Read back through the provider's own generated client + adapter.
  const { PrismaClient } = await import(pkgUrl(`lib/generated/${dbProvider}/client.js`).href);
  const prisma = new PrismaClient({ adapter: await createAdapter({ provider: dbProvider, url }) });
  if (dbProvider === 'mysql' || dbProvider === 'sqlserver') {
    const publish = (scope, sessionId, expectedRevision = 0) =>
      backend.commitArchiveRevision({
        scope,
        sessionId,
        expectedRevision,
        destinationId: 'ci-dest',
        objectKey: `${scope}/${sessionId}/${expectedRevision + 1}`,
        relativePath: 'session.v4.jsonl',
        sha256: 'a'.repeat(64),
        sizeBytes: 128,
        coveredSeq: 6,
        attachments: [],
        provenance: 'native',
      });
    for (const [scope, id] of [
      ['Scope ', 'Alice'],
      ['Scope', 'Alice '],
    ]) {
      await rejects(() => backend.readArchive(scope, id), /cannot end in a space/);
      await rejects(() => publish(scope, id), /cannot end in a space/);
      await rejects(
        () => backend.recordArchiveBlocked(scope, id, 'collision'),
        /cannot end in a space/,
      );
    }
    // Default CI collations must fail closed until the archive key upgrade.
    assert((await publish('Scope', 'Alice')).committed, 'initial manifest missing');
    const original = await backend.readArchive('Scope', 'Alice');
    assert(original?.objectKey === 'Scope/Alice/1', 'legacy manifest unreadable');
    assert(!(await publish('Scope', 'alice')).committed, 'sibling overwrote legacy manifest');
    await backend.recordArchiveBlocked('Scope', 'alice', 'legacy collision');
    deepStrictEqual(await backend.readArchive('Scope', 'Alice'), original);
    assert((await backend.readArchive('Scope', 'alice')) === null, 'sibling read legacy manifest');

    await prisma.$executeRawUnsafe(
      readFileSync(pkgUrl(`prisma/archive-key.${dbProvider}.sql`), 'utf8'),
    );
    pushSchema();
    deepStrictEqual(await backend.readArchive('Scope', 'Alice'), original);
    await backend.recordArchiveBlocked('Scope', 'alice', 'first sync blocked');
    assert((await backend.readArchive('Scope', 'alice'))?.status === 'blocked', 'block missing');
    assert((await publish('Scope', 'alice')).committed, 'case-only session commit failed');
    assert((await publish('scope', 'Alice')).committed, 'case-only scope commit failed');
    assert((await publish('Scope', 'alice', 1)).committed, 'sibling CAS failed');
    assert(!(await publish('Scope', 'alice', 1)).committed, 'stale sibling CAS won');
    deepStrictEqual(await backend.readArchive('Scope', 'Alice'), original);
    assert(
      (await backend.readArchive('Scope', 'alice'))?.objectKey === 'Scope/alice/2' &&
        (await backend.readArchive('scope', 'Alice'))?.objectKey === 'scope/Alice/1',
      'independent manifests unavailable for restore',
    );
  }

  const messages = await prisma.aiMessage.findMany({ orderBy: { createdAt: 'asc' } });
  const sessions = await prisma.aiChatHistory.findMany();
  for (const m of messages)
    console.log(` [${m.type}] ${JSON.stringify(m.content)} tokens=${JSON.stringify(m.tokens)}`);
  for (const h of sessions)
    console.log(
      ` history title=${JSON.stringify(h.title)} count=${h.messageCount} tokens=${h.totalTokens}`,
    );

  const parseJsonColumn = (value) => (typeof value === 'string' ? JSON.parse(value) : value);
  assert(messages.length === 2, `expected 2 messages, got ${messages.length}`);
  assert(
    messages[0].content === `hello from ${dbProvider} (edited)`,
    'redelivery did not update in place',
  );
  assert(parseJsonColumn(messages[1].metadata).id === 'a1', 'metadata did not round-trip');
  assert(parseJsonColumn(messages[1].tokens).inputTokens === 10, 'tokens did not round-trip');
  deepStrictEqual(parseJsonColumn(messages[1].metadata).source.replayState, replayState);
  assert(
    parseJsonColumn(messages[1].thoughts)[0].thoughtSignature === 'opaque-signature',
    'thought signature did not round-trip',
  );
  deepStrictEqual(
    parseJsonColumn(messages[1].toolCalls)[0].result,
    { type: 'tool-result', toolCallId: 'c1', content: toolResultContent, isError: true },
    'multi-block tool result did not round-trip inside the model row',
  );
  assert(sessions.length === 1 && Number(sessions[0].totalTokens) === 15, 'session rollup wrong');

  const archiveId = await backend.archiveSession('s1');
  assert(archiveId === sessions[0].id, 'archive did not retain the active rollup');
  assert((await backend.archiveSession('s1')) === null, 'empty archive was not idempotent');
  assert((await backend.readSession('s1')) === null, 'archived rollup was selected as active');
  await backend.upsertMessage({
    id: 'm2',
    sessionId: 's1',
    historyId: null,
    type: 'user',
    content: 'after clear',
    createdAt: new Date(1700000002000),
  });
  await backend.upsertSession({ sessionId: 's1', messageCount: 1, totalTokens: 0 });
  const archivedRows = await prisma.aiMessage.findMany({ where: { historyId: archiveId } });
  const activeRows = await backend.readMessages('s1', 'm2');
  assert(
    (await backend.readToolCallMessages('s1', 'c1')).length === 0,
    'tool-call lookup includes archived history',
  );
  const activeRollup = await backend.readSession('s1');
  assert(archivedRows.length === 2, 'archived messages are not queryable by history ID');
  assert(
    activeRows.length === 1 && activeRows[0].id === 'm2' && activeRows[0].historyId === null,
    'active message query includes history',
  );
  assert(activeRollup?.messageCount === 1, 'new active rollup reused archived counts');

  {
    // Real provider paging: the only matching old call sits beyond 100 candidates.
    // Make just this test database's timestamp nullable to model legacy rows.
    if (dbProvider === 'sqlite') {
      await prisma.$executeRawUnsafe('DROP INDEX IF EXISTS idx_created');
      await prisma.$executeRawUnsafe('DROP INDEX IF EXISTS idx_session_agent_type_created');
      await prisma.$executeRawUnsafe('DROP INDEX IF EXISTS idx_tool_call_lookup');
      await prisma.$executeRawUnsafe('ALTER TABLE ai_messages DROP COLUMN created_at');
      await prisma.$executeRawUnsafe('ALTER TABLE ai_messages ADD COLUMN created_at DATETIME');
      await prisma.$executeRawUnsafe(
        'CREATE INDEX idx_tool_call_lookup ON ai_messages (session_id, history_id, deleted_at, type, created_at, id)',
      );
    } else if (dbProvider === 'mysql') {
      await prisma.$executeRawUnsafe('ALTER TABLE ai_messages MODIFY created_at TIMESTAMP NULL');
    } else if (dbProvider === 'postgresql') {
      await prisma.$executeRawUnsafe(
        'ALTER TABLE ai_messages ALTER COLUMN created_at DROP NOT NULL',
      );
    } else if (dbProvider === 'sqlserver') {
      await prisma.$executeRawUnsafe(
        'ALTER TABLE ai_messages ALTER COLUMN created_at datetime2 NULL',
      );
    }
    for (let index = 0; index < 105; index++) {
      const id = `page-${index}`;
      await backend.upsertMessage({
        id,
        sessionId: 'p1',
        historyId: null,
        type: 'model',
        content: '',
        toolCalls: [
          {
            type: 'tool-call',
            id: index === 0 ? 'old-call' : `other-${index}`,
            name: 'read',
            arguments: '{}',
          },
        ],
        createdAt: new Date(1700000000000 + index),
      });
    }
    const nullMarkers =
      dbProvider === 'postgresql' ? '$1, $2' : dbProvider === 'sqlserver' ? '@P1, @P2' : '?, ?';
    // Mix NULL and non-NULL timestamps so keyset pagination must transition
    // between both groups without returning the same row twice.
    await prisma.$executeRawUnsafe(
      `UPDATE ai_messages SET created_at = NULL WHERE session_id = ${nullMarkers.split(', ')[0]} AND created_at < ${nullMarkers.split(', ')[1]}`,
      'p1',
      new Date(1700000000050),
    );

    const old = await backend.readToolCallMessages('p1', 'old-call');
    assert(old.length === 1 && old[0].id === 'page-0', 'NULL timestamp paging lost the old call');

    // Verify the query planner can use the new composite index instead of
    // repeatedly scanning archived rows. Other providers log their real plans
    // for CI review; SQLite additionally asserts the index is selected.
    const sessionMarker =
      dbProvider === 'postgresql' ? '$1' : dbProvider === 'sqlserver' ? '@P1' : '?';
    const nonNullTime = dbProvider === 'postgresql' ? 'AND created_at IS NOT NULL' : '';
    const planQuery = `SELECT ${dbProvider === 'sqlserver' ? 'TOP 100 ' : ''}id FROM ai_messages WHERE session_id = ${sessionMarker} AND deleted_at IS NULL AND history_id IS NULL AND type = 'model' AND tool_calls IS NOT NULL ${nonNullTime} ORDER BY created_at DESC, id DESC ${dbProvider === 'sqlserver' ? '' : 'LIMIT 100'}`;
    if (dbProvider === 'sqlserver') {
      const plan = await prisma.$transaction(async (tx) => {
        await tx.$executeRawUnsafe('SET SHOWPLAN_ALL ON');
        try {
          return await tx.$queryRawUnsafe(planQuery, 'p1');
        } finally {
          await tx.$executeRawUnsafe('SET SHOWPLAN_ALL OFF');
        }
      });
      console.log('query plan (sqlserver):', JSON.stringify(plan).slice(0, 1200));
    } else if (dbProvider === 'sqlite') {
      const planDb = new DatabaseSync(url.replace(/^file:/, ''));
      try {
        const plan = planDb.prepare(`EXPLAIN QUERY PLAN ${planQuery}`).all('p1');
        assert(
          JSON.stringify(plan).includes('idx_tool_call_lookup'),
          'SQLite did not use the tool-call composite index',
        );
        console.log('query plan (sqlite):', JSON.stringify(plan).slice(0, 1200));
      } finally {
        planDb.close();
      }
    } else {
      const explain = dbProvider === 'postgresql' ? 'EXPLAIN (FORMAT JSON) ' : 'EXPLAIN ';
      const plan = await prisma.$queryRawUnsafe(explain + planQuery, 'p1');
      console.log(`query plan (${dbProvider}):`);
      console.dir(plan, { depth: null });
    }

    const pagedArchiveId = await backend.archiveSession('p1');
    assert(pagedArchiveId, 'paged archive did not create a history');
    assert((await backend.archiveSession('p1')) === null, 'paged archive was not idempotent');
    const archivedCount = await prisma.aiMessage.count({ where: { historyId: pagedArchiveId } });
    assert(archivedCount === 105, `archive linked ${archivedCount} messages instead of 105`);
    const archivedRollup = await prisma.aiChatHistory.findFirst({ where: { id: pagedArchiveId } });
    assert(archivedRollup?.messageCount === 105, 'archive rollup count is not 105');
    const archiveMetadata =
      typeof archivedRollup.metadata === 'string'
        ? JSON.parse(archivedRollup.metadata)
        : archivedRollup.metadata;
    assert(!archiveMetadata?.['dsh-storage:archive-in-progress'], 'archive marker was not cleared');
  }

  if (dbProvider === 'sqlite') {
    // A successful first batch followed by a new event must resume the same history.
    for (let index = 0; index < 105; index++) {
      await backend.upsertMessage({
        id: `retry-${index}`,
        sessionId: 'r1',
        historyId: null,
        type: 'model',
        content: '',
        createdAt: new Date(1700000000000 + index),
      });
    }
    const client = backend.prisma;
    const originalUpdateMany = client.aiMessage.updateMany;
    let archiveWrites = 0;
    client.aiMessage.updateMany = async (...args) => {
      archiveWrites += 1;
      if (archiveWrites === 2 || archiveWrites === 3)
        throw new Error('injected consecutive archive batch failure');
      return originalUpdateMany(...args);
    };
    let failed = false;
    try {
      await backend.archiveSession('r1');
    } catch {
      failed = true;
    }
    assert(failed, 'archive failure injection did not run');
    await backend.upsertEvent(
      {
        id: 'retry-new-event',
        sessionId: 'r1',
        historyId: null,
        type: 'user',
        content: 'created during archive recovery',
        createdAt: new Date(1700000002000),
      },
      {
        sessionId: 'r1',
        title: 'Recovered title',
        messageCount: 99,
        totalTokens: 110,
        metadata: { custom: 'keep-me', 'dsh-storage:token-baseline': 100 },
      },
    );
    let failedAgain = false;
    try {
      await backend.archiveSession('r1');
    } catch {
      failedAgain = true;
    } finally {
      client.aiMessage.updateMany = originalUpdateMany;
    }
    assert(failedAgain, 'consecutive archive failure injection did not run');
    await backend.upsertEvent(
      {
        id: 'retry-second-event',
        sessionId: 'r1',
        historyId: null,
        type: 'user',
        content: 'created after the second archive failure',
        createdAt: new Date(1700000002500),
      },
      {
        sessionId: 'r1',
        title: 'Recovered title',
        messageCount: 100,
        totalTokens: 115,
        metadata: { custom: 'keep-me', 'dsh-storage:token-baseline': 100 },
      },
    );
    const marked = (await prisma.aiChatHistory.findMany({ where: { sessionId: 'r1' } })).find(
      (row) => {
        const metadata = typeof row.metadata === 'string' ? JSON.parse(row.metadata) : row.metadata;
        return metadata?.['dsh-storage:archive-in-progress'];
      },
    );
    assert(marked, 'interrupted history was not marked');
    await prisma.aiChatHistory.update({ where: { id: marked.id }, data: { totalTokens: 100n } });
    const recoveredId = await backend.archiveSession('r1');
    assert(recoveredId === marked.id, 'archive recovery switched to the newer active rollup');
    const recoveredHistory = await prisma.aiChatHistory.findFirst({ where: { id: recoveredId } });
    assert(
      recoveredHistory.totalTokens === 115n,
      `archive recovery lost the active token total: ${recoveredHistory.totalTokens}`,
    );
    const recoveredCount = await prisma.aiMessage.count({ where: { historyId: recoveredId } });
    assert(
      recoveredCount === 107,
      `recovered history has ${recoveredCount} messages instead of 107`,
    );

    await backend.upsertEvent(
      {
        id: 'retry-next-event',
        sessionId: 'r1',
        historyId: null,
        type: 'user',
        content: 'first event after recovery',
        createdAt: new Date(1700000003000),
      },
      { sessionId: 'r1', messageCount: 1, totalTokens: 20 },
    );
    const nextActive = await backend.readSession('r1');
    assert(nextActive?.messageCount === 1, 'next event inherited the old active message count');
    assert(nextActive.totalTokens === 20, 'next event inherited the old active token count');
    assert(nextActive.title === 'Recovered title', 'active title was not preserved');
    assert(nextActive.metadata?.custom === 'keep-me', 'active metadata was not preserved');
    assert(
      !nextActive.metadata?.['dsh-storage:archive-in-progress'],
      'archive marker survived recovery',
    );
    assert(
      nextActive.metadata?.['dsh-storage:token-baseline'] === undefined,
      'stale token baseline survived recovery',
    );

    // A later segment must freeze a new baseline instead of reusing the first
    // archive's 100-token marker.
    const nextActiveRow = await prisma.aiChatHistory.findFirst({
      where: { sessionId: 'r1', deletedAt: null, messages: { none: {} } },
      select: { id: true },
    });
    assert(nextActiveRow, 'next segment active history is missing');
    client.aiMessage.updateMany = async () => {
      throw new Error('next segment archive failure');
    };
    let nextFailed = false;
    try {
      await backend.archiveSession('r1');
    } catch {
      nextFailed = true;
    } finally {
      client.aiMessage.updateMany = originalUpdateMany;
    }
    assert(nextFailed, 'next segment archive failure did not run');
    await backend.upsertEvent(
      {
        id: 'retry-next-segment-event',
        sessionId: 'r1',
        historyId: null,
        type: 'user',
        content: 'created after the next segment archive failure',
        createdAt: new Date(1700000004000),
      },
      {
        sessionId: 'r1',
        messageCount: 2,
        totalTokens: 25,
        metadata: { custom: 'keep-me', 'dsh-storage:token-baseline': 20 },
      },
    );
    const nextRecoveredId = await backend.archiveSession('r1');
    assert(
      nextRecoveredId === nextActiveRow.id,
      `next segment recovery switched history: ${nextRecoveredId} !== ${nextActiveRow.id}`,
    );
    const nextRecovered = await prisma.aiChatHistory.findFirst({ where: { id: nextRecoveredId } });
    assert(nextRecovered.totalTokens === 25n, 'next segment recovery lost token delta');
    const remainingActive = await prisma.aiChatHistory.findMany({
      where: { sessionId: 'r1', deletedAt: null, messages: { none: {} } },
    });
    for (const active of remainingActive) {
      assert(active.messageCount === 0, 'next segment active count was not reset');
      assert(active.totalTokens === 0n, 'next segment active tokens were not reset');
      const metadata =
        typeof active.metadata === 'string' ? JSON.parse(active.metadata) : active.metadata;
      assert(
        !metadata?.['dsh-storage:archive-in-progress'],
        'next segment archive marker survived recovery',
      );
      assert(
        metadata?.['dsh-storage:token-baseline'] === undefined,
        'next segment baseline survived recovery',
      );
    }
  }

  if (dbProvider === 'sqlite') {
    const planDb = new DatabaseSync(url.replace(/^file:/, ''));
    try {
      const plan = planDb
        .prepare(
          `EXPLAIN QUERY PLAN SELECT id, session_id FROM ai_chat_histories h
           WHERE session_id = ? AND deleted_at IS NULL
             AND json_type(CASE WHEN json_valid(metadata) THEN metadata END, '$."dsh-storage:archive-in-progress"') = 'true'
             AND EXISTS (SELECT 1 FROM ai_messages m WHERE m.history_id = h.id AND m.deleted_at IS NULL)
           LIMIT 1`,
        )
        .all('r1');
      assert(
        JSON.stringify(plan).includes('idx_chat_history_session') &&
          JSON.stringify(plan).includes('idx_history'),
        'SQLite did not use the archive recovery index',
      );
      assert(
        !JSON.stringify(plan).includes('USE TEMP B-TREE'),
        'archive recovery still sorts the history rows',
      );
      console.log('archive recovery plan (sqlite):', JSON.stringify(plan).slice(0, 1200));
    } finally {
      planDb.close();
    }
  }

  // 5. Real SQL archive CAS, opt-in bounded pruning, and deleted-last-message rollup identity
  //    across every supported SQL provider (sqlite, mysql, postgresql, sqlserver).
  {
    const sid = 'archive-prune-e2e';
    const t0 = new Date(1700001000000);
    const t1 = new Date(1700001001000);
    const t2 = new Date(1700001002000);
    const t3 = new Date(1700001003000);
    await backend.upsertEvent(
      {
        id: 'ap-old-1',
        sessionId: sid,
        historyId: null,
        type: 'user',
        content: 'archived segment message',
        metadata: { event: 'user/message', seq: 1 },
        createdAt: t0,
      },
      {
        sessionId: sid,
        title: 'Prune E2E',
        messageCount: 1,
        totalTokens: 50,
        firstMessageAt: t0,
        lastMessageAt: t0,
      },
    );
    const archivedHistoryId = await backend.archiveSession(sid);
    assert(archivedHistoryId, 'archiveSession did not create history for prune E2E');

    // Write active rows: pre-compaction (seq 2), unverified (no seq), checkpoint (seq 4),
    // post-compaction effective (seq 5), and newer uncovered (seq 8).
    await backend.upsertEvent(
      {
        id: 'ap-pre-cmp',
        sessionId: sid,
        historyId: null,
        type: 'user',
        content: 'before compaction',
        metadata: { event: 'user/message', seq: 2 },
        createdAt: t1,
      },
      {
        sessionId: sid,
        title: 'Prune E2E',
        messageCount: 2,
        totalTokens: 80,
        firstMessageAt: t0,
        lastMessageAt: t1,
      },
    );
    await backend.upsertMessage({
      id: 'ap-unverified',
      sessionId: sid,
      historyId: null,
      type: 'user',
      content: 'legacy unverified row without seq',
      metadata: { event: 'user/message' },
      createdAt: t1,
    });
    await backend.upsertMessage({
      id: 'ap-checkpoint',
      sessionId: sid,
      historyId: null,
      type: 'utility_compressor',
      content: '[]',
      metadata: { event: 'compaction/end', seq: 4 },
      createdAt: t2,
    });
    await backend.upsertMessage({
      id: 'ap-post-cmp',
      sessionId: sid,
      historyId: null,
      type: 'user',
      content: 'after compaction',
      metadata: { event: 'user/message', seq: 5 },
      createdAt: t2,
    });
    await backend.upsertEvent(
      {
        id: 'ap-newer',
        sessionId: sid,
        historyId: null,
        type: 'user',
        content: 'newer uncovered write',
        metadata: { event: 'user/message', seq: 8 },
        createdAt: t3,
      },
      {
        sessionId: sid,
        title: 'Prune E2E',
        messageCount: 5,
        totalTokens: 150,
        firstMessageAt: t0,
        lastMessageAt: t3,
      },
    );

    // CAS race: rev 0 -> 1 succeeds, competing rev 0 -> conflict.
    const win1 = await backend.commitArchiveRevision({
      scope: 'ci-scope',
      sessionId: sid,
      expectedRevision: 0,
      destinationId: 'ci-dest',
      objectKey: 'sessions/ci-scope/archive-prune-e2e/rev-1/session.v4.jsonl',
      relativePath: 'session.v4.jsonl',
      sha256: 'a'.repeat(64),
      sizeBytes: 128,
      coveredSeq: 6,
      attachments: [],
      provenance: 'native',
    });
    assert(win1.committed && win1.revision === 1, 'initial CAS commit failed');
    const lose1 = await backend.commitArchiveRevision({
      scope: 'ci-scope',
      sessionId: sid,
      expectedRevision: 0,
      destinationId: 'ci-dest',
      objectKey: 'sessions/ci-scope/archive-prune-e2e/rev-1-loser/session.v4.jsonl',
      relativePath: 'session.v4.jsonl',
      sha256: 'b'.repeat(64),
      sizeBytes: 128,
      coveredSeq: 6,
      attachments: [],
      provenance: 'native',
    });
    assert(!lose1.committed && lose1.reason === 'conflict', 'stale CAS should conflict');

    // Stale revision cannot prune.
    const verifiedPruneEvents = [
      { id: 'ap-old-1', seq: 1 },
      { id: 'ap-pre-cmp', seq: 2 },
      { id: 'ap-post-cmp', seq: 5 },
      { id: 'ap-newer', seq: 8 },
    ];
    const verifiedPruneCheckpoints = [{ compactionId: 'ap-checkpoint', seq: 4 }];
    const stalePrune = await backend.pruneArchivedMessages({
      scope: 'ci-scope',
      sessionId: sid,
      expectedRevision: 99,
      coveredSeq: 6,
      pruneActiveBeforeCheckpoint: { compactionId: 'ap-checkpoint', seq: 4 },
      verifiedMessageEvents: verifiedPruneEvents,
      verifiedCompactionCheckpoints: verifiedPruneCheckpoints,
    });
    assert(
      stalePrune.prunedCount === 0 && stalePrune.skippedReason === 'revision-mismatch',
      `expected revision-mismatch, got ${JSON.stringify(stalePrune)}`,
    );

    const pruneInput = {
      scope: 'ci-scope',
      sessionId: sid,
      expectedRevision: 1,
      coveredSeq: 6,
      pruneActiveBeforeCheckpoint: { compactionId: 'ap-checkpoint', seq: 4 },
      verifiedMessageEvents: verifiedPruneEvents,
      verifiedCompactionCheckpoints: verifiedPruneCheckpoints,
    };
    // A newer linked row in a completed history must not hide an interrupted
    // batch from retention. The active pre-checkpoint row is still needed.
    const interrupted = await prisma.aiChatHistory.create({
      data: {
        sessionId: sid,
        metadata:
          dbProvider === 'sqlserver'
            ? '{"dsh-storage:archive-in-progress":true}'
            : { 'dsh-storage:archive-in-progress': true },
      },
    });
    const attached = await prisma.aiMessage.create({
      data: {
        id: 'prune-partial',
        sessionId: sid,
        historyId: interrupted.id,
        type: 'user',
        content: 'partial',
        createdAt: t0,
        updatedAt: t0,
      },
    });
    const paused = await backend.pruneArchivedMessages(pruneInput);
    assert(
      paused.skippedReason === 'archive-in-progress' && paused.cleanupWatermark == null,
      'pruning missed interrupted history',
    );
    assert((await backend.readMessages(sid, 'ap-pre-cmp')).length === 1, 'pruned pending message');
    await prisma.aiMessage.delete({ where: { id: attached.id } });
    await prisma.aiChatHistory.delete({ where: { id: interrupted.id } });

    // Once the obstruction is gone, both eligible rows can be pruned across the two passes.
    const pruned = await backend.pruneArchivedMessages(pruneInput);
    assert(
      paused.prunedCount + pruned.prunedCount === 2 && pruned.cleanupWatermark === 6,
      `expected 2 pruned & watermark 6, got ${JSON.stringify(pruned)}`,
    );
    const remainingIds = (
      await prisma.aiMessage.findMany({ where: { sessionId: sid }, select: { metadata: true } })
    ).map((r) => (typeof r.metadata === 'string' ? JSON.parse(r.metadata) : r.metadata)?.id);
    assert(
      !remainingIds.includes('ap-old-1') && !remainingIds.includes('ap-pre-cmp'),
      `covered rows were not pruned: ${JSON.stringify(remainingIds)}`,
    );
    assert(
      remainingIds.includes('ap-unverified') &&
        remainingIds.includes('ap-checkpoint') &&
        remainingIds.includes('ap-post-cmp') &&
        remainingIds.includes('ap-newer'),
      `retained rows missing after prune: ${JSON.stringify(remainingIds)}`,
    );

    // Deleting the last linked message of archivedHistoryId must NOT turn it into the active rollup.
    const activeAfterPrune = await backend.readSession(sid);
    assert(
      activeAfterPrune &&
        activeAfterPrune.messageCount === 5 &&
        activeAfterPrune.totalTokens === 150 &&
        activeAfterPrune.firstMessageAt?.getTime() === t0.getTime() &&
        activeAfterPrune.lastMessageAt?.getTime() === t3.getTime(),
      `active rollup corrupted after deleting last linked message: ${JSON.stringify(activeAfterPrune)}`,
    );

    // Archiving the remaining active segment must create/freeze a distinct history and preserve lifetime totals.
    const secondHistoryId = await backend.archiveSession(sid);
    assert(
      secondHistoryId && secondHistoryId !== archivedHistoryId,
      `archiveSession reused pruned archived history ${archivedHistoryId}`,
    );
    const secondHistory = await prisma.aiChatHistory.findFirst({ where: { id: secondHistoryId } });
    assert(
      secondHistory.messageCount === 5 &&
        secondHistory.firstMessageAt?.getTime() === t0.getTime() &&
        secondHistory.lastMessageAt?.getTime() === t3.getTime(),
      `lifetime counts/timestamps lost on archiveSession after prune: count=${secondHistory.messageCount} first=${secondHistory.firstMessageAt} last=${secondHistory.lastMessageAt}`,
    );

    // Interleaved two-connection race test: connection 2 commits revision 2 while connection 1's
    // pruning batch is about to lock and delete revision 1 -> connection 1 must abort with 0 deletions.
    const raceSid = 'archive-prune-race-e2e';
    await backend.upsertMessage({
      id: 'race-m1',
      sessionId: raceSid,
      historyId: null,
      type: 'user',
      content: 'race row 1',
      metadata: { event: 'user/message', seq: 1 },
      createdAt: t0,
    });
    await backend.upsertMessage({
      id: 'race-m2',
      sessionId: raceSid,
      historyId: null,
      type: 'user',
      content: 'race row 2',
      metadata: { event: 'user/message', seq: 2 },
      createdAt: t1,
    });
    await backend.archiveSession(raceSid);
    const raceCommit1 = await backend.commitArchiveRevision({
      scope: 'ci-scope',
      sessionId: raceSid,
      expectedRevision: 0,
      destinationId: 'ci-dest',
      objectKey: 'sessions/ci-scope/archive-prune-race-e2e/rev-1/session.v4.jsonl',
      relativePath: 'session.v4.jsonl',
      sha256: 'c'.repeat(64),
      sizeBytes: 64,
      coveredSeq: 2,
      attachments: [],
      provenance: 'native',
    });
    assert(raceCommit1.committed && raceCommit1.revision === 1, 'race rev 1 commit failed');

    const backend2 = new DatabaseBackend({ provider: dbProvider, url });
    await backend2.init();
    const backendClient = backend.client();
    const origTransaction = backendClient.$transaction.bind(backendClient);
    let injectedCommit = false;
    const commitRev2OnConn2 = async () => {
      if (injectedCommit) return;
      injectedCommit = true;
      const raceCommit2 = await backend2.commitArchiveRevision({
        scope: 'ci-scope',
        sessionId: raceSid,
        expectedRevision: 1,
        destinationId: 'ci-dest',
        objectKey: 'sessions/ci-scope/archive-prune-race-e2e/rev-2/session.v4.jsonl',
        relativePath: 'session.v4.jsonl',
        sha256: 'd'.repeat(64),
        sizeBytes: 96,
        coveredSeq: 2,
        attachments: [],
        provenance: 'native',
      });
      assert(raceCommit2.committed && raceCommit2.revision === 2, 'race rev 2 commit failed');
    };
    backendClient.$transaction = async (fn, ...rest) => {
      if (dbProvider === 'sqlite') {
        await commitRev2OnConn2();
        return origTransaction(fn, ...rest);
      }
      return origTransaction(
        async (tx) => {
          await commitRev2OnConn2();
          return fn(tx);
        },
        ...rest,
      );
    };
    try {
      const raceResult = await backend.pruneArchivedMessages({
        scope: 'ci-scope',
        sessionId: raceSid,
        expectedRevision: 1,
        coveredSeq: 2,
        verifiedMessageEvents: [
          { id: 'race-m1', seq: 1 },
          { id: 'race-m2', seq: 2 },
        ],
        batchSize: 1,
      });
      assert(
        raceResult.prunedCount === 0 && raceResult.skippedReason === 'revision-mismatch',
        `expected stale batch abort on two-connection race, got ${JSON.stringify(raceResult)}`,
      );
      const raceSurvivors = await prisma.aiMessage.findMany({ where: { sessionId: raceSid } });
      assert(
        raceSurvivors.length === 2,
        `stale revision deleted rows during concurrent commit: ${raceSurvivors.length} left`,
      );
    } finally {
      backendClient.$transaction = origTransaction;
      await backend2.close();
    }

    // Same-second model tool/result writeback serialization test:
    // 1) A tool/result committed by connection 2 right before connection 1 locks & revalidates
    //    the model row (within the same wall-clock second) MUST abort pruning with 0 deletions.
    const toolRaceSid = 'archive-prune-tool-race-e2e';
    await backend.upsertMessage({
      id: 'tr-model-1',
      sessionId: toolRaceSid,
      historyId: null,
      type: 'model',
      content: 'calling tool',
      toolCalls: [{ id: 'tr-call-1', name: 'exec', arguments: '{}' }],
      metadata: { event: 'assistant/message', seq: 1 },
      createdAt: t0,
    });
    await backend.archiveSession(toolRaceSid);
    const trCommit = await backend.commitArchiveRevision({
      scope: 'ci-scope',
      sessionId: toolRaceSid,
      expectedRevision: 0,
      destinationId: 'ci-dest',
      objectKey: 'sessions/ci-scope/archive-prune-tool-race-e2e/rev-1/session.v4.jsonl',
      relativePath: 'session.v4.jsonl',
      sha256: 'e'.repeat(64),
      sizeBytes: 64,
      coveredSeq: 1,
      attachments: [],
      provenance: 'native',
    });
    assert(trCommit.committed && trCommit.revision === 1, 'tool-race rev 1 commit failed');

    const backendToolConn2 = new DatabaseBackend({ provider: dbProvider, url });
    await backendToolConn2.init();
    const origToolTx = backendClient.$transaction.bind(backendClient);
    let injectedToolResult = false;
    const mergeUnarchivedToolResultOnConn2 = async () => {
      if (injectedToolResult) return;
      injectedToolResult = true;
      await backendToolConn2.upsertMessage({
        id: 'tr-model-1',
        sessionId: toolRaceSid,
        historyId: null,
        type: 'model',
        content: 'calling tool',
        toolCalls: [
          { id: 'tr-call-1', name: 'exec', arguments: '{}', result: { out: 'late-unarchived' } },
        ],
        metadata: { event: 'assistant/message', seq: 1 },
        createdAt: t0,
      });
    };
    backendClient.$transaction = async (fn, ...rest) => {
      if (dbProvider === 'sqlite') {
        await mergeUnarchivedToolResultOnConn2();
        return origToolTx(fn, ...rest);
      }
      return origToolTx(
        async (tx) => {
          await mergeUnarchivedToolResultOnConn2();
          return fn(tx);
        },
        ...rest,
      );
    };
    try {
      const toolRaceRes = await backend.pruneArchivedMessages({
        scope: 'ci-scope',
        sessionId: toolRaceSid,
        expectedRevision: 1,
        coveredSeq: 1,
        verifiedMessageEvents: [{ id: 'tr-model-1', seq: 1 }],
        verifiedToolResults: [],
      });
      assert(
        toolRaceRes.prunedCount === 0 && toolRaceRes.skippedReason === 'divergent-rows',
        `expected divergent-rows on same-second tool writeback, got ${JSON.stringify(toolRaceRes)}`,
      );
      const trSurvivors = await prisma.aiMessage.findMany({ where: { sessionId: toolRaceSid } });
      assert(
        trSurvivors.length === 1,
        `unarchived tool/result model row was deleted: ${trSurvivors.length} left`,
      );
    } finally {
      backendClient.$transaction = origToolTx;
      await backendToolConn2.close();
    }
  }

  // 6. Real S3-compatible (RustFS / SeaweedFS) round-trip when DSH_S3_ENDPOINT is set.
  if (process.env.DSH_S3_ENDPOINT) {
    const { createHash } = await import('node:crypto');
    const {
      CreateBucketCommand,
      S3Client,
      Context,
      SESSION_FORMAT_VERSION,
      SessionId,
      PersistedSessionDataService,
      jsonl,
      Session,
      apply,
    } = await loadStorageE2eModules();

    const s3Bucket = process.env.DSH_S3_BUCKET || 'dsh-archive';
    const s3AccessKeyId = process.env.DSH_S3_ACCESS_KEY_ID || 'dsh-ci-key';
    const s3SecretAccessKey = process.env.DSH_S3_SECRET_ACCESS_KEY || 'dsh-ci-secret';
    const s3Setup = new S3Client({
      endpoint: process.env.DSH_S3_ENDPOINT,
      region: 'us-east-1',
      forcePathStyle: true,
      credentials: { accessKeyId: s3AccessKeyId, secretAccessKey: s3SecretAccessKey },
    });
    try {
      await s3Setup.send(new CreateBucketCommand({ Bucket: s3Bucket }));
    } catch (err) {
      if (err?.name !== 'BucketAlreadyOwnedByYou' && err?.name !== 'BucketAlreadyExists') {
        throw err;
      }
    } finally {
      s3Setup.destroy();
    }

    const s3WorkDir = join(workDir, `${dbProvider}-rustfs-e2e`);
    const sessionsRoot = join(s3WorkDir, 'sessions');
    const attRoot = join(s3WorkDir, 'attachments');
    mkdirSync(join(attRoot, 'attachments', 'v1', 'files'), { recursive: true });

    const attBytes = new Uint8Array(Buffer.from('seaweedfs-verified-attachment-payload'));
    const attId = createHash('sha256').update(attBytes).digest('hex');
    const attRef = { attachmentId: attId, name: 'report.txt', bytes: attBytes.byteLength };
    const attPath = join(attRoot, 'attachments', 'v1', 'files', attId);
    writeFileSync(attPath, attBytes);

    const attStore = createDiskAttachmentStore(attRoot);
    const sessId = SessionId('sess-s3-multiprocess-e2e');
    const storageConfig = {
      enabled: true,
      database: { enabled: true, provider: dbProvider, url },
      archive: {
        enabled: true,
        provider: 's3',
        persistenceRoot: sessionsRoot,
        s3: createS3Config({
          endpoint: process.env.DSH_S3_ENDPOINT,
          bucket: s3Bucket,
          prefix: 'ci-e2e/',
          accessKeyId: s3AccessKeyId,
          secretAccessKey: s3SecretAccessKey,
        }),
        retention: { pruneArchivedMessages: true },
      },
    };

    const bootWorker = async () => {
      const workerCtx = new Context();
      new PersistedSessionDataService(workerCtx);
      await jsonl.apply(workerCtx, { root: sessionsRoot, compression: 'none' });
      workerCtx.provide('attachments', attStore);
      apply(workerCtx, storageConfig);
      return {
        ctx: workerCtx,
        persistence: workerCtx.get('sessionPersistence'),
        service: workerCtx.get('dshStorage'),
      };
    };

    // Process 1: project real DSH events (attachment, tool-call/result, real compaction snapshot,
    // post-compaction message), flush, archive to S3, and verify opt-in SQL pruning.
    const p1 = await bootWorker();
    const session1 = Session.fromData(
      await p1.ctx.sessionData.create({
        version: SESSION_FORMAT_VERSION,
        id: sessId,
        cwd: s3WorkDir,
        createdAt: 1700002000000,
        isSeeded: false,
        delegationDepth: 0,
      }),
      { mode: 'create' },
    );
    const appendAndEmit = async (worker, session, type, data, opts) => {
      const ev = session.append(type, data, opts);
      await worker.ctx.events.parallel('session/event', session, ev);
      return ev;
    };
    await appendAndEmit(p1, session1, 'turn/start', { turn: 1 });
    await appendAndEmit(
      p1,
      session1,
      'user/message',
      {
        id: 'sw-u1',
        role: 'user',
        content: [
          { type: 'text', text: 'upload me to s3' },
          { type: 'file', attachment: attRef },
        ],
        source: { kind: 'user' },
      },
      { surfaceOp: 'append' },
    );
    await appendAndEmit(p1, session1, 'step/start', { turn: 1, step: 1 });
    const toolArgs = JSON.stringify({ path: 'report.txt' });
    await appendAndEmit(
      p1,
      session1,
      'assistant/message',
      {
        turn: 1,
        step: 1,
        stream: [],
        message: {
          id: 'sw-a1',
          role: 'assistant',
          content: [
            {
              type: 'tool-call',
              id: 'sw-call-1',
              name: 'read_file',
              arguments: toolArgs,
            },
          ],
          source: { kind: 'model', provider: 'deepseek-official', model: 'deepseek-v4-flash' },
        },
        usage: { inputTokens: 10, outputTokens: 5 },
      },
      { surfaceOp: 'append' },
    );
    await appendAndEmit(p1, session1, 'tool/call', {
      turn: 1,
      step: 1,
      callId: 'sw-call-1',
      name: 'read_file',
      arguments: toolArgs,
    });
    await appendAndEmit(
      p1,
      session1,
      'tool/result',
      {
        turn: 1,
        step: 1,
        stream: [],
        message: {
          id: 'sw-tr-1',
          role: 'tool',
          toolCallId: 'sw-call-1',
          content: [{ type: 'text', text: 'tool-output-verified' }],
          source: { kind: 'tool', callId: 'sw-call-1' },
        },
      },
      { surfaceOp: 'append' },
    );
    await appendAndEmit(p1, session1, 'step/end', { turn: 1, step: 1 });
    await appendAndEmit(p1, session1, 'compaction/start', { compactionId: 'sw-cmp-1', turn: 1 });
    await appendAndEmit(p1, session1, 'compaction/summary', {
      compactionId: 'sw-cmp-1',
      turn: 1,
      shadowedRange: { start: 1, end: 5 },
      shadowedSeqs: [1, 3, 5],
      summary: 'summary with tool output',
    });
    await appendAndEmit(p1, session1, 'compaction/end', { compactionId: 'sw-cmp-1', turn: 1 });
    await appendAndEmit(p1, session1, 'turn/end', { turn: 1 });
    await appendAndEmit(
      p1,
      session1,
      'user/message',
      {
        id: 'sw-u2',
        role: 'user',
        content: [{ type: 'text', text: 'after compaction' }],
        source: { kind: 'user' },
      },
      { surfaceOp: 'append' },
    );

    const p1Events = session1.snapshotEvents();
    await p1.persistence.flush(sessId);
    await p1.ctx.events.parallel('session/flush', session1);

    const sync1 = await p1.service.requestSync(sessId, { localScopeVerified: true });
    assert(
      (sync1.status === 'committed' || sync1.status === 'unchanged') && sync1.revision >= 1,
      `Process 1 S3 archive sync failed: ${JSON.stringify(sync1)}`,
    );
    await p1.service.drainArchive();

    const p1LastSeq = p1Events.at(-1).seq;
    const manifest1 = await backend.readArchive('', sessId);
    assert(
      manifest1?.cleanupWatermark === p1LastSeq,
      `expected cleanupWatermark=${p1LastSeq} after Process 1 sync, got ${manifest1?.cleanupWatermark}`,
    );
    const postPruneMsgs = await prisma.aiMessage.findMany({
      where: { sessionId: sessId },
      select: { type: true, content: true, metadata: true },
    });
    const postPruneIds = postPruneMsgs.map(
      (r) => (typeof r.metadata === 'string' ? JSON.parse(r.metadata) : r.metadata)?.id,
    );
    assert(
      !postPruneIds.includes('sw-u1') && !postPruneIds.includes('sw-a1'),
      `pre-compaction SQL rows were not pruned: ${JSON.stringify(postPruneIds)}`,
    );
    const cpRow = postPruneMsgs.find((r) => r.type === 'utility_compressor');
    assert(
      cpRow && JSON.parse(cpRow.content).length > 0 && postPruneIds.includes('sw-u2'),
      `real utility_compressor checkpoint or post-compaction row missing: ${JSON.stringify(postPruneIds)}`,
    );
    await p1.ctx.fiber.dispose();

    const scriptPath = fileURLToPath(import.meta.url);
    const coldEventsPath = join(s3WorkDir, 'expected-events.json');
    writeFileSync(coldEventsPath, JSON.stringify(p1Events));

    // Wipe ALL local state before spawning real Process 2 (fresh OS process).
    rmSync(sessionsRoot, { recursive: true, force: true });
    mkdirSync(sessionsRoot, { recursive: true });
    rmSync(attPath, { force: true });

    const coldEnv = {
      ...process.env,
      DSH_SIGKILL_DB_PROVIDER: dbProvider,
      DSH_SIGKILL_DB_URL: url,
      DSH_SIGKILL_SESSIONS_ROOT: sessionsRoot,
      DSH_SIGKILL_SESSION_ID: sessId,
      DSH_SIGKILL_S3_BUCKET: s3Bucket,
      DSH_SIGKILL_S3_ACCESS_KEY_ID: s3AccessKeyId,
      DSH_SIGKILL_S3_SECRET_ACCESS_KEY: s3SecretAccessKey,
      DSH_COLD_ATT_ROOT: attRoot,
      DSH_COLD_ATT_REF: JSON.stringify(attRef),
      DSH_COLD_EVENTS_PATH: coldEventsPath,
      DSH_COLD_EXPECTED_REV: String(sync1.revision),
    };

    // Process 2 (fresh child process): cold restore, deepStrictEqual ordered history + attachment hash,
    // resume Session, append sw-u3, commit rev 2, and write expected p2Events.
    const coldContinue = spawnSync(process.execPath, [scriptPath], {
      env: { ...coldEnv, DSH_SIGKILL_PHASE: 'cold-continue' },
      encoding: 'utf8',
    });
    assert(
      coldContinue.status === 0,
      `Process 2 cold-continue child failed (status=${coldContinue.status}): ${coldContinue.stderr}`,
    );

    // Wipe ALL local state a second time before spawning real Process 3 (fresh OS process).
    rmSync(sessionsRoot, { recursive: true, force: true });
    mkdirSync(sessionsRoot, { recursive: true });
    rmSync(attPath, { force: true });

    // Process 3 (fresh child process): second cold restore, deepStrictEqual full ordered history
    // against p2Events (proving zero reordering/replacement, tool result, attachment hash, and exactly-once sw-u3).
    const coldVerify = spawnSync(process.execPath, [scriptPath], {
      env: { ...coldEnv, DSH_SIGKILL_PHASE: 'cold-verify' },
      encoding: 'utf8',
    });
    assert(
      coldVerify.status === 0,
      `Process 3 cold-verify child failed (status=${coldVerify.status}): ${coldVerify.stderr}`,
    );
    console.log(`${dbProvider} + S3 cross-process cold-restore & continuation E2E passed`);

    // Real abrupt process crash (SIGKILL) recovery test:
    // Child process 1 commits revision 1 to S3 + SQL and terminates via SIGKILL before pruning;
    // child process 2 boots fresh and finishes cleanup without re-uploading or losing data.
    const sigkillSessionsRoot = join(s3WorkDir, 'sigkill-sessions');
    mkdirSync(sigkillSessionsRoot, { recursive: true });
    const sigkillSessId = 'sess-s3-sigkill-e2e';
    const childEnv = {
      ...process.env,
      DSH_SIGKILL_DB_PROVIDER: dbProvider,
      DSH_SIGKILL_DB_URL: url,
      DSH_SIGKILL_SESSIONS_ROOT: sigkillSessionsRoot,
      DSH_SIGKILL_SESSION_ID: sigkillSessId,
      DSH_SIGKILL_S3_BUCKET: s3Bucket,
      DSH_SIGKILL_S3_ACCESS_KEY_ID: s3AccessKeyId,
      DSH_SIGKILL_S3_SECRET_ACCESS_KEY: s3SecretAccessKey,
    };

    const crashRun = spawnSync(process.execPath, [scriptPath], {
      env: { ...childEnv, DSH_SIGKILL_PHASE: 'crash' },
      encoding: 'utf8',
    });
    assert(
      crashRun.signal === 'SIGKILL',
      `expected child to die via SIGKILL, got status=${crashRun.status} signal=${crashRun.signal} stderr=${crashRun.stderr}`,
    );

    const manifestAfterKill = await backend.readArchive('sigkill-scope', sigkillSessId);
    assert(
      manifestAfterKill?.status === 'committed' &&
        manifestAfterKill.revision === 1 &&
        manifestAfterKill.cleanupWatermark === null,
      `expected committed rev 1 with null watermark after SIGKILL, got ${JSON.stringify(manifestAfterKill)}`,
    );
    const rowsAfterKill = (
      await prisma.aiMessage.findMany({
        where: { sessionId: sigkillSessId },
        select: { metadata: true },
      })
    ).map((r) => (typeof r.metadata === 'string' ? JSON.parse(r.metadata) : r.metadata)?.id);
    assert(
      rowsAfterKill.includes('sk-u1') && rowsAfterKill.includes('sk-u2'),
      `expected pre-prune SQL rows intact after SIGKILL, got ${JSON.stringify(rowsAfterKill)}`,
    );

    const recoverRun = spawnSync(process.execPath, [scriptPath], {
      env: { ...childEnv, DSH_SIGKILL_PHASE: 'recover' },
      encoding: 'utf8',
    });
    assert(
      recoverRun.status === 0,
      `recovery child failed (status=${recoverRun.status}): ${recoverRun.stderr}`,
    );

    const manifestAfterRecover = await backend.readArchive('sigkill-scope', sigkillSessId);
    assert(
      manifestAfterRecover?.revision === 1 &&
        manifestAfterRecover.cleanupWatermark === manifestAfterRecover.coveredSeq,
      `expected rev 1 watermark=${manifestAfterRecover?.coveredSeq} after SIGKILL recovery, got ${JSON.stringify(manifestAfterRecover)}`,
    );
    const rowsAfterRecover = (
      await prisma.aiMessage.findMany({
        where: { sessionId: sigkillSessId },
        select: { type: true, metadata: true },
      })
    ).map((r) => ({
      type: r.type,
      id: (typeof r.metadata === 'string' ? JSON.parse(r.metadata) : r.metadata)?.id,
    }));
    assert(
      !rowsAfterRecover.some((r) => r.id === 'sk-u1') &&
        rowsAfterRecover.some((r) => r.type === 'utility_compressor') &&
        rowsAfterRecover.some((r) => r.id === 'sk-u2'),
      `unexpected SQL rows after SIGKILL recovery: ${JSON.stringify(rowsAfterRecover)}`,
    );

    // Loss window 1: SIGKILL BEFORE first upload -> wipe local state -> fresh process with
    // expectedMinSeq detects a gap, SQL stays intact, no manifest committed.
    const preUploadRoot = join(s3WorkDir, 'sigkill-preupload');
    mkdirSync(preUploadRoot, { recursive: true });
    const preUploadSessId = 'sess-s3-sigkill-preupload';
    const preUploadEnv = {
      ...childEnv,
      DSH_SIGKILL_SESSIONS_ROOT: preUploadRoot,
      DSH_SIGKILL_SESSION_ID: preUploadSessId,
    };
    const preUploadCrash = spawnSync(process.execPath, [scriptPath], {
      env: { ...preUploadEnv, DSH_SIGKILL_PHASE: 'crash-before-first-upload' },
      encoding: 'utf8',
    });
    assert(
      preUploadCrash.signal === 'SIGKILL',
      `expected pre-upload child to die via SIGKILL, got status=${preUploadCrash.status} signal=${preUploadCrash.signal} stderr=${preUploadCrash.stderr}`,
    );
    assert(
      (await backend.readArchive('sigkill-scope', preUploadSessId)) === null,
      'unexpected archive manifest committed before first upload',
    );
    const preUploadSqlRows = await prisma.aiMessage.findMany({
      where: { sessionId: preUploadSessId },
    });
    assert(
      preUploadSqlRows.length === 1,
      `expected intact SQL row before first upload, got ${preUploadSqlRows.length}`,
    );
    rmSync(preUploadRoot, { recursive: true, force: true });
    mkdirSync(preUploadRoot, { recursive: true });
    const preUploadGap = spawnSync(process.execPath, [scriptPath], {
      env: { ...preUploadEnv, DSH_SIGKILL_PHASE: 'prepare-gap', DSH_SIGKILL_EXPECTED_MIN_SEQ: '1' },
      encoding: 'utf8',
    });
    assert(
      preUploadGap.status === 0,
      `pre-upload prepare-gap child failed (status=${preUploadGap.status}): ${preUploadGap.stderr}`,
    );

    // Loss window 2: SIGKILL DURING an observed in-flight HTTP PUT for rev 2 (via loopback proxy
    // that waits for the first real PUT body chunk while holding completion) -> wipe local state ->
    // fresh process with expectedMinSeq=2 detects a gap, rev 1 manifest & watermark stay unchanged.
    const { createServer, request: httpRequest } = await import('node:http');
    const midTransferRoot = join(s3WorkDir, 'sigkill-midtransfer');
    mkdirSync(midTransferRoot, { recursive: true });
    const midTransferSessId = 'sess-s3-sigkill-midtransfer';
    const upstreamS3 = new URL(process.env.DSH_S3_ENDPOINT);
    let inFlightPutBarrierReached = false;
    let midChild = null;
    const heldResponses = [];
    const proxy = createServer((req, res) => {
      if (req.method === 'PUT' && req.url?.includes('/rev-2-')) {
        heldResponses.push(res);
        req.once('data', () => {
          inFlightPutBarrierReached = true;
          midChild?.kill('SIGKILL');
        });
        return;
      }
      const upstreamReq = httpRequest(
        {
          hostname: upstreamS3.hostname,
          port: upstreamS3.port,
          path: req.url,
          method: req.method,
          headers: req.headers,
        },
        (upstreamRes) => {
          res.writeHead(upstreamRes.statusCode ?? 502, upstreamRes.headers);
          upstreamRes.pipe(res);
        },
      );
      upstreamReq.on('error', (err) => {
        if (!res.headersSent) res.writeHead(502);
        res.end(String(err));
      });
      req.pipe(upstreamReq);
    });
    await new Promise((resolve) => proxy.listen(0, '127.0.0.1', resolve));
    const proxyEndpoint = `http://127.0.0.1:${proxy.address().port}`;
    const midTransferEnv = {
      ...childEnv,
      DSH_S3_ENDPOINT: proxyEndpoint,
      DSH_SIGKILL_SESSIONS_ROOT: midTransferRoot,
      DSH_SIGKILL_SESSION_ID: midTransferSessId,
    };
    let midTransferStderr = '';
    let midTransferSignal = null;
    let midTransferStatus = null;
    try {
      await new Promise((resolve, reject) => {
        midChild = spawn(process.execPath, [scriptPath], {
          env: { ...midTransferEnv, DSH_SIGKILL_PHASE: 'crash-during-transfer' },
          stdio: ['ignore', 'ignore', 'pipe'],
        });
        midChild.stderr.on('data', (chunk) => {
          midTransferStderr += chunk.toString();
        });
        midChild.on('error', reject);
        midChild.on('exit', (code, signal) => {
          midTransferStatus = code;
          midTransferSignal = signal;
          resolve();
        });
      });
    } finally {
      for (const r of heldResponses) r.destroy();
      await new Promise((resolve) => proxy.close(resolve));
    }
    assert(
      inFlightPutBarrierReached && midTransferSignal === 'SIGKILL',
      `expected in-flight rev-2 PUT barrier + SIGKILL, got barrier=${inFlightPutBarrierReached} status=${midTransferStatus} signal=${midTransferSignal} stderr=${midTransferStderr}`,
    );
    const manifestMidTransfer = await backend.readArchive('sigkill-scope', midTransferSessId);
    assert(
      manifestMidTransfer?.revision === 1 &&
        manifestMidTransfer.coveredSeq === 1 &&
        manifestMidTransfer.cleanupWatermark === 1,
      `expected rev 1 manifest & watermark unchanged after mid-transfer SIGKILL, got ${JSON.stringify(manifestMidTransfer)}`,
    );
    const midTransferSqlIds = (
      await prisma.aiMessage.findMany({
        where: { sessionId: midTransferSessId },
        select: { metadata: true },
      })
    ).map((r) => (typeof r.metadata === 'string' ? JSON.parse(r.metadata) : r.metadata)?.id);
    assert(
      midTransferSqlIds.includes('mt-u2'),
      `expected unarchived turn 2 SQL row intact after mid-transfer SIGKILL, got ${JSON.stringify(midTransferSqlIds)}`,
    );
    rmSync(midTransferRoot, { recursive: true, force: true });
    mkdirSync(midTransferRoot, { recursive: true });
    const midTransferGap = spawnSync(process.execPath, [scriptPath], {
      env: {
        ...childEnv,
        DSH_SIGKILL_SESSIONS_ROOT: midTransferRoot,
        DSH_SIGKILL_SESSION_ID: midTransferSessId,
        DSH_SIGKILL_PHASE: 'prepare-gap',
        DSH_SIGKILL_EXPECTED_MIN_SEQ: '2',
      },
      encoding: 'utf8',
    });
    assert(
      midTransferGap.status === 0,
      `mid-transfer prepare-gap child failed (status=${midTransferGap.status}): ${midTransferGap.stderr}`,
    );

    console.log(`${dbProvider} + S3 real SIGKILL crash-recovery (all 3 loss windows) E2E passed`);
  }

  // Issue #146: verify public createDatabaseBackend, exact case-only session isolation
  // (including MySQL/SQL Server CI collations), and opt-in legacyMessageIds writeback
  // across backend recreation.
  {
    const { createDatabaseBackend, apply } = await import(pkgUrl('lib/index.js').href);
    const isoBackend = createDatabaseBackend({ provider: dbProvider, url });
    await isoBackend.init();
    try {
      const upperSid = 'CaseIsolateA';
      const lowerSid = 'caseisolatea';
      const tCase = new Date(1700008000000);
      await isoBackend.upsertEvent(
        {
          id: 'case-msg-1',
          sessionId: upperSid,
          historyId: null,
          type: 'model',
          content: 'upper-content',
          toolCalls: [{ id: 'case-call-1', name: 'echo', arguments: '{}' }],
          metadata: { id: 'case-msg-1', seq: 1 },
          createdAt: tCase,
        },
        {
          sessionId: upperSid,
          title: 'upper-title',
          messageCount: 1,
          totalTokens: 11,
          firstMessageAt: tCase,
          lastMessageAt: tCase,
        },
      );
      await isoBackend.upsertEvent(
        {
          id: 'case-msg-1',
          sessionId: lowerSid,
          historyId: null,
          type: 'model',
          content: 'lower-content',
          toolCalls: [{ id: 'case-call-1', name: 'echo', arguments: '{}' }],
          metadata: { id: 'case-msg-1', seq: 1 },
          createdAt: tCase,
        },
        {
          sessionId: lowerSid,
          title: 'lower-title',
          messageCount: 2,
          totalTokens: 22,
          firstMessageAt: tCase,
          lastMessageAt: tCase,
        },
      );

      const upperMsgs = await isoBackend.readMessages(upperSid, 'case-msg-1');
      const lowerMsgs = await isoBackend.readMessages(lowerSid, 'case-msg-1');
      assert(
        upperMsgs.length === 1 && upperMsgs[0].content === 'upper-content',
        `case-only upper read mismatch: ${JSON.stringify(upperMsgs)}`,
      );
      assert(
        lowerMsgs.length === 1 && lowerMsgs[0].content === 'lower-content',
        `case-only lower read mismatch: ${JSON.stringify(lowerMsgs)}`,
      );

      const upperRollup = await isoBackend.readSession(upperSid);
      const lowerRollup = await isoBackend.readSession(lowerSid);
      assert(
        upperRollup?.title === 'upper-title' && upperRollup?.messageCount === 1,
        `case-only upper rollup mismatch: ${JSON.stringify(upperRollup)}`,
      );
      assert(
        lowerRollup?.title === 'lower-title' && lowerRollup?.messageCount === 2,
        `case-only lower rollup mismatch: ${JSON.stringify(lowerRollup)}`,
      );

      const upperArchivedId = await isoBackend.archiveSession(upperSid);
      assert(upperArchivedId, 'expected upper case-only session archive id');

      const linked = await prisma.aiMessage.findMany({
        where: { sessionId: upperSid },
        select: { sessionId: true, historyId: true },
      });
      assert(
        linked.some((row) => row.sessionId === upperSid && row.historyId === upperArchivedId),
        'target message was not linked',
      );
      if (dbProvider === 'mysql') {
        assert(
          linked.some((row) => row.sessionId === lowerSid && row.historyId === null),
          'expected case-insensitive MySQL lookup with an unlinked sibling',
        );
      }

      // Archiving upperSid must leave lowerSid active messages and rollup untouched.
      const lowerActive = await isoBackend.readToolCallMessages(lowerSid, 'case-call-1');
      assert(
        lowerActive.length === 1 &&
          lowerActive[0].sessionId === lowerSid &&
          lowerActive[0].historyId === null,
        `archiving ${upperSid} affected ${lowerSid}: ${JSON.stringify(lowerActive)}`,
      );
      const lowerRollupAfter = await isoBackend.readSession(lowerSid);
      assert(
        lowerRollupAfter?.title === 'lower-title' && lowerRollupAfter?.messageCount === 2,
        `archiving ${upperSid} altered ${lowerSid} rollup: ${JSON.stringify(lowerRollupAfter)}`,
      );
    } finally {
      await isoBackend.close();
    }

    // Legacy message IDs + hashed message IDs across backend recreation.
    const legacySid = 'legacy-e2e-sess';
    const otherLegacySid = 'legacy-e2e-other';
    const legacyJson = (v) => (dbProvider === 'sqlserver' ? JSON.stringify(v) : v);
    const tLegacy = new Date(1700009000000);
    await prisma.aiMessage.create({
      data: {
        id: 'legacy-e2e-m1',
        sessionId: legacySid,
        type: 'model',
        content: 'legacy model call',
        toolCalls: legacyJson([{ id: 'legacy-call-1', name: 'read', arguments: '{}' }]),
        // Non-string IDs must fall back to the raw key on both read and write.
        metadata: legacyJson({ id: 123, seq: 1 }),
        createdAt: tLegacy,
      },
    });
    await prisma.aiMessage.create({
      data: {
        id: 'legacy-other-m1',
        sessionId: otherLegacySid,
        type: 'model',
        content: 'other session untouched',
        toolCalls: legacyJson([{ id: 'other-call-1', name: 'noop', arguments: '{}' }]),
        metadata: legacyJson({ id: 'legacy-other-m1', seq: 1 }),
        createdAt: tLegacy,
      },
    });

    // Upgrades must still deliver late results without opting into ordinary legacy replay.
    const [oldCall] = await backend.readToolCallMessages(legacySid, 'legacy-call-1');
    assert(oldCall?.id === 'legacy-e2e-m1', 'default cold lookup lost original ID');
    oldCall.toolCalls[0].result = { upgraded: true };
    await backend.upsertMessage(oldCall);
    const [warmOld] = await backend.readMessages(legacySid, oldCall.id, {
      toolCallId: 'legacy-call-1',
    });
    assert(warmOld?.toolCalls[0].result.upgraded, 'default warm lookup lost original ID');

    if (dbProvider === 'sqlserver') {
      const { createRequire } = await import('node:module');
      await prisma.$executeRawUnsafe(
        "IF SCHEMA_ID('tenant_a') IS NULL EXEC('CREATE SCHEMA tenant_a')",
      );
      pushSchema(`${url};schema=tenant_a`);
      const { PrismaMssql } = createRequire(pkgUrl('package.json'))('@prisma/adapter-mssql');
      const { mssqlConfig } = await import(pkgUrl('lib/backends/database.js').href);
      const config = mssqlConfig(url);
      config.options.abortTransactionOnError = true;
      const host = createDatabaseBackend({
        provider: dbProvider,
        adapter: new PrismaMssql(config, { schema: 'tenant_a' }),
      });
      await host.init();
      try {
        const message = {
          id: 'dup',
          sessionId: 'abort-on-error',
          type: 'model',
          toolCalls: [{ id: 'c1' }],
          historyId: null,
          content: 'first',
          createdAt: tLegacy,
        };
        const session = { sessionId: message.sessionId, messageCount: 1, totalTokens: 0 };
        await host.upsertEvent(message, session);
        await host.upsertEvent({ ...message, content: 'second' }, { ...session, totalTokens: 2 });
        assert(
          (await host.readMessages(message.sessionId, message.id))[0]?.content === 'second',
          'duplicate aborted host transaction',
        );
        assert(
          Number((await host.readSession(message.sessionId)).totalTokens) === 2,
          'rollup did not commit',
        );
        await host.upsertMessage(
          mergeToolResult(resultEvent, await host.readToolCallMessages(message.sessionId, 'c1')),
        );
        assert(await host.archiveSession(message.sessionId), 'custom schema archive failed');
        assert(
          !(await backend.readMessages(message.sessionId, message.id)).length,
          'wrong schema modified',
        );
      } finally {
        await host.close();
      }
    }

    if (dbProvider === 'mysql') {
      const { createRequire } = await import('node:module');
      const { PrismaMariaDb } = createRequire(pkgUrl('package.json'))('@prisma/adapter-mariadb');
      const db = new URL(url);
      const host = createDatabaseBackend({
        provider: dbProvider,
        adapter: new PrismaMariaDb({
          host: db.hostname,
          port: Number(db.port || 3306),
          user: decodeURIComponent(db.username),
          password: decodeURIComponent(db.password),
          database: db.pathname.slice(1),
          foundRows: false,
        }),
      });
      await host.init();
      try {
        const message = {
          id: 'unchanged',
          sessionId: 'unchanged',
          type: 'model',
          metadata: { seq: 1 },
          content: 'same',
          historyId: null,
          createdAt: tLegacy,
        };
        for (const totalTokens of [1, 2, 3])
          await host.upsertEvent(message, {
            sessionId: message.sessionId,
            messageCount: 1,
            totalTokens,
          });
        assert(
          (await host.readSession(message.sessionId)).totalTokens === 3,
          'unchanged replay rolled back session',
        );
        await host.archiveSession(message.sessionId);
        const key = { scope: 'host', sessionId: message.sessionId, coveredSeq: 1 };
        await host.commitArchiveRevision({
          ...key,
          expectedRevision: 0,
          destinationId: 'test',
          objectKey: 'test',
          relativePath: 'test',
          sha256: 'a'.repeat(64),
          sizeBytes: 1,
          attachments: [],
          provenance: 'native',
        });
        const cleanup = await host.pruneArchivedMessages({
          ...key,
          expectedRevision: 1,
          verifiedMessageEvents: [{ id: message.id, seq: 1 }],
        });
        assert(cleanup.prunedCount === 1, 'same-second MySQL lock lost an unchanged model');
      } finally {
        await host.close();
      }
    }

    const leg1 = createDatabaseBackend({ provider: dbProvider, url, legacyMessageIds: true });
    await leg1.init();
    try {
      await leg1.upsertMessage({
        id: 'hashed-e2e-m2',
        sessionId: legacySid,
        historyId: null,
        type: 'model',
        content: 'hashed model call',
        toolCalls: [{ id: 'hashed-call-2', name: 'calc', arguments: '{}' }],
        metadata: { id: 'hashed-e2e-m2', seq: 2 },
        createdAt: new Date(1700009001000),
      });
    } finally {
      await leg1.close();
    }

    const leg2 = createDatabaseBackend({ provider: dbProvider, url, legacyMessageIds: true });
    await leg2.init();
    try {
      const [foundLegacy] = await leg2.readToolCallMessages(legacySid, 'legacy-call-1');
      assert(foundLegacy?.id === 'legacy-e2e-m1', 'failed to locate seeded legacy tool call');
      await leg2.upsertMessage({
        ...foundLegacy,
        toolCalls: [{ id: 'legacy-call-1', name: 'read', arguments: '{}', result: { v: 1 } }],
      });
      const [foundHashed] = await leg2.readMessages(legacySid, 'hashed-e2e-m2');
      assert(foundHashed?.id === 'hashed-e2e-m2', 'failed to locate hashed tool call');
      await leg2.upsertMessage({
        ...foundHashed,
        toolCalls: [{ id: 'hashed-call-2', name: 'calc', arguments: '{}', result: { sum: 10 } }],
      });
    } finally {
      await leg2.close();
    }

    const leg3 = createDatabaseBackend({ provider: dbProvider, url, legacyMessageIds: true });
    await leg3.init();
    try {
      const [foundLegacyAgain] = await leg3.readMessages(legacySid, 'legacy-e2e-m1');
      assert(
        foundLegacyAgain?.toolCalls?.[0]?.result?.v === 1,
        'legacy writeback did not persist across backend recreation',
      );
      await leg3.upsertMessage({
        ...foundLegacyAgain,
        toolCalls: [{ id: 'legacy-call-1', name: 'read', arguments: '{}', result: { v: 2 } }],
      });
      const [foundHashedAgain] = await leg3.readMessages(legacySid, 'hashed-e2e-m2');
      assert(
        foundHashedAgain?.toolCalls?.[0]?.result?.sum === 10,
        'hashed writeback did not persist across backend recreation',
      );
      await leg3.upsertMessage({
        ...foundHashedAgain,
        toolCalls: [{ id: 'hashed-call-2', name: 'calc', arguments: '{}', result: { sum: 42 } }],
      });
      await leg3.upsertMessage({
        id: 'legacy-other-m1',
        sessionId: legacySid,
        historyId: null,
        type: 'user',
        content: 'same logical id in legacySid',
        metadata: { id: 'legacy-other-m1', seq: 3 },
        createdAt: new Date(1700009002000),
      });
    } finally {
      await leg3.close();
    }

    const legacyRows = await prisma.aiMessage.findMany({ where: { sessionId: legacySid } });
    assert(
      legacyRows.length === 3,
      `expected 3 rows in ${legacySid} (no duplicates), got ${legacyRows.length}`,
    );
    const updatedLegacyRow = legacyRows.find((r) => r.id.trimEnd() === 'legacy-e2e-m1');
    const parsedCalls =
      typeof updatedLegacyRow?.toolCalls === 'string'
        ? JSON.parse(updatedLegacyRow.toolCalls)
        : updatedLegacyRow?.toolCalls;
    assert(
      parsedCalls?.[0]?.result?.v === 2,
      `expected in-place legacy update v=2, got ${JSON.stringify(parsedCalls)}`,
    );
    const updatedHashedRow = legacyRows.find((r) => {
      const meta = typeof r.metadata === 'string' ? JSON.parse(r.metadata) : r.metadata;
      return meta?.id === 'hashed-e2e-m2';
    });
    const parsedHashedCalls =
      typeof updatedHashedRow?.toolCalls === 'string'
        ? JSON.parse(updatedHashedRow.toolCalls)
        : updatedHashedRow?.toolCalls;
    assert(
      parsedHashedCalls?.[0]?.result?.sum === 42,
      `expected in-place hashed update sum=42, got ${JSON.stringify(parsedHashedCalls)}`,
    );
    const untouchedOther = await prisma.aiMessage.findFirst({ where: { id: 'legacy-other-m1' } });
    assert(
      untouchedOther?.sessionId === otherLegacySid &&
        untouchedOther?.content === 'other session untouched',
      `other session legacy row was mutated: ${JSON.stringify(untouchedOther)}`,
    );

    // Regression: physical PK of (A, original) used as a second logical message ID in A must not alias,
    // and an existing session-B row occupying A's computed hashed PK must fail closed.
    const legGuard = createDatabaseBackend({ provider: dbProvider, url, legacyMessageIds: true });
    await legGuard.init();
    try {
      const { createHash } = await import('node:crypto');
      const pkOf = (sid, mid) =>
        createHash('sha256').update(`message ${sid}\0${mid}`).digest('hex').slice(0, 36);
      // The first read can miss a concurrent insert or see an assistant with no calls yet.
      for (const writer of [backend, legGuard]) {
        const sessionId = writer === backend ? 'empty-default' : 'empty-legacy';
        const assistant = {
          sessionId,
          id: 'model',
          type: 'model',
          content: '',
          createdAt: tLegacy,
          historyId: null,
        };
        await writer.upsertMessage(assistant);
        const [withoutCalls] = await writer.readMessages(sessionId, assistant.id);
        const resultCalls = [{ id: 'done', result: { ok: true } }];
        await writer.upsertMessage({ ...assistant, toolCalls: resultCalls });
        await rejects(
          () =>
            writer.upsertEvent(
              assistant,
              { sessionId, messageCount: 1, totalTokens: 0 },
              structuredClone(withoutCalls),
            ),
          /snapshot required/,
        );
        for (const previous of [null, withoutCalls]) {
          await rejects(
            () =>
              writer.upsertEvent(
                { ...assistant, toolCalls: [{ id: 'done' }] },
                { sessionId, messageCount: 1, totalTokens: 0 },
                previous,
              ),
            /source changed/,
          );
        }
        deepStrictEqual(
          (await writer.readMessages(sessionId, assistant.id))[0].toolCalls,
          resultCalls,
        );
        assert(!(await writer.readSession(sessionId)), 'stale replay created a rollup');
      }

      // Independent writers can receive different results from the same snapshot.
      const dual = {
        sessionId: 'dual',
        id: 'dual',
        historyId: null,
        type: 'model',
        content: '',
        createdAt: tLegacy,
        toolCalls: [{ id: 'c1' }, { id: 'c2' }],
      };
      await backend.upsertMessage(dual);
      const first = mergeToolResult(resultEvent, await backend.readToolCallMessages('dual', 'c1'));
      const second = mergeToolResult(
        { type: 'tool/result', data: { message: { toolCallId: 'c2', content: [] } } },
        await legGuard.readToolCallMessages('dual', 'c2'),
      );
      const conflicting = mergeToolResult(
        { type: 'tool/result', data: { message: { toolCallId: 'c1', content: [] } } },
        await legGuard.readToolCallMessages('dual', 'c1'),
      );
      await backend.upsertMessage(first);
      const dualSession = { sessionId: 'dual', messageCount: 1, totalTokens: 2 };
      await legGuard.upsertEvent(second, dualSession);
      await rejects(
        () => legGuard.upsertEvent(conflicting, { ...dualSession, totalTokens: 99 }),
        /source changed/,
      );
      const [both] = await backend.readMessages('dual', 'dual');
      deepStrictEqual(
        both.toolCalls.map((c) => c.result.toolCallId),
        ['c1', 'c2'],
      );
      deepStrictEqual(both.metadata.attachments, first.metadata.attachments);
      assert(
        (await backend.readSession('dual')).totalTokens === 2,
        'conflicting write changed rollup',
      );

      // Reverse the race: projection and another call commit after result lookup.
      const race = { ...dual, sessionId: 'attachment-race', metadata: { interrupted: true } };
      await backend.upsertMessage(race);
      const delayed = mergeToolResult(
        resultEvent,
        await backend.readToolCallMessages(race.sessionId, 'c1'),
      );
      const file = { attachmentId: 'file-2', name: 'two.txt', bytes: 4 };
      const sibling = mergeToolResult(
        {
          type: 'tool/result',
          data: { message: { toolCallId: 'c2', content: [{ type: 'file', attachment: file }] } },
        },
        await legGuard.readToolCallMessages(race.sessionId, 'c2'),
      );
      const [prior] = await legGuard.readMessages(race.sessionId, race.id);
      const stale = { ...dualSession, sessionId: race.sessionId, title: 'old' };
      const latest = {
        ...stale,
        title: 'replayed',
        totalTokens: 100,
        messageCount: 3,
        metadata: { revision: 2 },
      };
      await legGuard.upsertEvent(
        { ...race, content: 'latest', metadata: { source: 'replayed', seq: 5 } },
        latest,
        prior,
      );
      if (dbProvider === 'postgresql') {
        await Promise.all([
          legGuard.upsertEvent(sibling, stale),
          backend.upsertEvent(delayed, stale),
        ]);
      } else {
        await legGuard.upsertEvent(sibling, stale);
        await backend.upsertEvent(delayed, stale);
      }
      await backend.upsertEvent(delayed, stale);
      const preserved = await backend.readSession(race.sessionId);
      assert(
        preserved.title === latest.title &&
          preserved.totalTokens === latest.totalTokens &&
          preserved.messageCount === latest.messageCount,
        'delayed result overwrote newer rollup',
      );
      deepStrictEqual(preserved.metadata, latest.metadata);
      const [combined] = await backend.readMessages(race.sessionId, race.id);
      assert(combined.content === 'latest');
      combined.metadata.attachments.sort((a, b) => a.kind.localeCompare(b.kind));
      deepStrictEqual(combined.metadata, {
        id: race.id,
        source: 'replayed',
        seq: 5,
        attachments: [{ kind: 'file', ref: file }, ...delayed.metadata.attachments],
      });
      deepStrictEqual(
        combined.toolCalls.map((call) => call.result.toolCallId),
        ['c1', 'c2'],
      );

      // A result delivered after the assistant snapshot must survive replay.
      for (const writer of [backend, legGuard]) {
        const sessionId = writer === backend ? 'replay-default' : 'replay-legacy';
        const model = { ...dual, sessionId };
        await writer.upsertMessage(model);
        const [snapshot] = await writer.readMessages(sessionId, model.id);
        const completed = mergeToolResult(
          resultEvent,
          await backend.readToolCallMessages(sessionId, 'c1'),
        );
        await backend.upsertMessage(completed);
        await writer.upsertEvent(
          { ...model, content: 'replayed' },
          { ...dualSession, sessionId, totalTokens: 17 },
          snapshot,
        );
        const [after] = await writer.readMessages(sessionId, model.id);
        assert(after.content === 'replayed' && after.toolCalls[0].result.toolCallId === 'c1');
        deepStrictEqual(after.metadata.attachments, completed.metadata.attachments);
        assert((await writer.readSession(sessionId)).totalTokens === 17);
        const rollup = { ...dualSession, sessionId, totalTokens: 18 };
        await writer.upsertEvent({ ...model, content: 'winner' }, rollup, after);
        const [winner] = await writer.readMessages(sessionId, model.id);
        deepStrictEqual(winner.toolCalls, after.toolCalls);
        deepStrictEqual(winner.metadata.attachments, after.metadata.attachments);
        await rejects(
          () =>
            writer.upsertEvent(
              { ...model, content: 'stale' },
              { ...rollup, totalTokens: 99 },
              after,
            ),
          /source changed/,
        );
        assert((await writer.readMessages(sessionId, model.id))[0].content === 'winner');
        assert((await writer.readSession(sessionId)).totalTokens === 18);
      }

      // A legacy row can have SQL NULL metadata until replay adds the model source.
      const emptyMeta = {
        sessionId: 'null-source',
        id: 'null-raw',
        type: 'model',
        content: 'old',
        createdAt: tLegacy,
        toolCalls: [{ id: 'c1' }],
      };
      await prisma.aiMessage.create({
        data: { ...emptyMeta, toolCalls: legacyJson(emptyMeta.toolCalls) },
      });
      await rejects(
        () =>
          legGuard.upsertEvent(
            { ...emptyMeta, historyId: null },
            { sessionId: emptyMeta.sessionId, messageCount: 1, totalTokens: 0 },
            null,
          ),
        /source changed/,
      );
      const withAttachment = mergeToolResult(
        resultEvent,
        await legGuard.readMessages(emptyMeta.sessionId, emptyMeta.id),
      );
      assert(withAttachment?.metadata?.attachments?.length, 'missing result attachment');
      await legGuard.upsertMessage({ ...emptyMeta, metadata: { source: 'new' } });
      await legGuard.upsertMessage(withAttachment);
      const [mergedLegacy] = await legGuard.readMessages(emptyMeta.sessionId, emptyMeta.id);
      assert(mergedLegacy.metadata.source === 'new');
      deepStrictEqual(mergedLegacy.metadata.attachments, withAttachment.metadata.attachments);
      assert(mergedLegacy.toolCalls[0].result.toolCallId === 'c1');

      await legGuard.archiveSession(emptyMeta.sessionId);
      const [archivedRaw] = await legGuard.readMessages(emptyMeta.sessionId, emptyMeta.id);
      assert(archivedRaw.historyId, 'missing archived raw source');
      const activeCopy = { ...emptyMeta, historyId: null, toolCalls: [{ id: 'live', result: 42 }] };
      await backend.upsertMessage(activeCopy);
      await legGuard.upsertEvent(
        { ...emptyMeta, historyId: null },
        { sessionId: emptyMeta.sessionId, messageCount: 1, totalTokens: 0 },
        archivedRaw,
      );
      deepStrictEqual(
        (await backend.readMessages(activeCopy.sessionId, activeCopy.id))[0].toolCalls,
        activeCopy.toolCalls,
      );

      // Hold a warm read across a replay by a second, non-legacy writer.
      const raceSession = 'legacy-owner-race';
      const raceMessage = {
        id: 'race-raw',
        sessionId: raceSession,
        type: 'model',
        content: 'raw',
        createdAt: tLegacy,
      };
      await prisma.aiMessage.create({
        data: {
          ...raceMessage,
          metadata: legacyJson({ id: raceMessage.id }),
          toolCalls: legacyJson([{ id: 'c1' }]),
        },
      });
      if (dbProvider === 'sqlite') {
        await prisma.$executeRaw`UPDATE ai_messages SET tool_calls = '[ { "id": "c1" } ]',
          metadata = '{ "id": "race-raw" }' WHERE id = ${raceMessage.id}`;
      }
      const [beforeReplay] = await legGuard.readMessages(raceSession, raceMessage.id);
      const warm = mergeToolResult(resultEvent, [beforeReplay]);
      assert(warm, 'expected a warm legacy tool hit');
      const newer = [{ id: 'different', result: { keep: true } }];
      await backend.upsertMessage({
        ...raceMessage,
        historyId: null,
        content: 'newer',
        toolCalls: newer,
      });
      const rollup = { sessionId: raceSession, messageCount: 1, totalTokens: 0 };
      await legGuard.upsertEvent(warm, rollup);
      const [replayed] = await backend.readMessages(raceSession, raceMessage.id);
      assert(replayed.content === 'newer', 'warm write changed the replayed content');
      deepStrictEqual(replayed.toolCalls, newer);
      const [raw] = await legGuard.readToolCallMessages(raceSession, 'c1');
      const staleReplay = { ...raceMessage, historyId: null, toolCalls: [{ id: 'c1' }] };
      await rejects(
        () => legGuard.upsertEvent(staleReplay, rollup, beforeReplay),
        /source changed/,
      );
      assert(raw.toolCalls[0].result?.toolCallId === 'c1', 'warm write missed the raw row');

      const pendingResult = (message, toolCallId) =>
        mergeToolResult({ type: 'tool/result', data: { message: { toolCallId, content: [] } } }, [
          message,
        ]);
      const pendingWrite = pendingResult(replayed, 'different');
      assert(pendingWrite, 'missing pending result');
      // Replay on the same primary key can also replace the original calls.
      await backend.upsertMessage({
        ...raceMessage,
        content: 'replaced',
        toolCalls: [{ ...newer[0], id: 'DIFFERENT' }],
      });
      await rejects(() => backend.upsertEvent(pendingWrite, rollup), /active model/i);
      const [replacement] = await backend.readMessages(raceSession, raceMessage.id);
      deepStrictEqual(replacement.toolCalls, [{ ...newer[0], id: 'DIFFERENT' }]);

      // Archive through another backend between lookup and write, for both keys.
      const historyId = await backend.archiveSession(raceSession);
      assert(historyId, 'missing race archive');
      for (const stale of [pendingResult(raw, 'c1'), pendingResult(replacement, 'DIFFERENT')]) {
        await rejects(() => legGuard.upsertEvent(stale, rollup), /active model/i);
      }
      const [alreadyArchived] = await backend.readMessages(raceSession, raceMessage.id);
      const archivedWrite = pendingResult(alreadyArchived, 'DIFFERENT');
      assert(archivedWrite, 'missing archived result');
      await rejects(() => backend.upsertMessage(archivedWrite), /active model/i);
      const archived = await prisma.aiMessage.findMany({
        where: { historyId },
        select: { content: true },
      });
      deepStrictEqual(archived.map((row) => row.content).sort(), ['raw', 'replaced']);
      const linked = { ...raceMessage, id: 'linked-own', historyId };
      await backend.upsertMessage(linked);
      for (const writer of [backend, legGuard]) {
        await rejects(
          () =>
            writer.upsertMessage({
              ...linked,
              id: 'linked-foreign',
              sessionId: raceSession.toUpperCase(),
            }),
          /different session/i,
        );
      }

      await backend.upsertMessage({
        ...replacement,
        content: 'normal replay',
        id: 'fresh',
        historyId: null,
      });
      const [fresh] = await backend.readMessages(raceSession, 'fresh');
      assert(fresh?.content === 'normal replay', 'ordinary message replay lost content');

      // A replay may already have written a second copy under the hashed PK.
      const sid = 'legacy-tool-owner';
      const original = {
        sessionId: sid,
        type: 'model',
        createdAt: tLegacy,
        metadata: legacyJson({ id: 'm' }),
      };
      const calls = [{ id: 'current', result: { keep: true } }, { id: 'shared' }];
      const lateCalls = Array.from({ length: 32 }, (_, i) => ({ id: `late${i}` }));
      await prisma.aiMessage.create({
        data: {
          ...original,
          id: 'm',
          content: 'old',
          toolCalls: legacyJson([...lateCalls, { id: 'shared' }]),
        },
      });
      await prisma.aiMessage.create({
        data: { ...original, id: pkOf(sid, 'm'), content: 'current', toolCalls: legacyJson(calls) },
      });
      await prisma.aiMessage.update({
        where: { id: 'm' },
        data: { createdAt: new Date(tLegacy.getTime() + 2000) },
      });
      await prisma.aiMessage.create({
        data: {
          ...original,
          id: 'wrong-owner',
          content: 'wrong',
          createdAt: new Date(tLegacy.getTime() + 4000),
          toolCalls: legacyJson([{ id: 'late0' }]),
        },
      });
      const [defaultCold] = await backend.readToolCallMessages(sid, 'shared');
      assert(defaultCold?.content === 'current', 'a legacy row hid the canonical call');
      const [cold] = await legGuard.readToolCallMessages(sid, 'shared');
      assert(cold?.content === 'current', 'cold lookup missed the canonical shared call');
      await legGuard.upsertMessage({
        ...cold,
        metadata: { attachments: withAttachment.metadata.attachments },
      });
      const [checked] = await legGuard.readMessages(sid, 'm');
      assert(checked?.content === 'current', 'attachment update lost canonical identity');
      deepStrictEqual(checked.metadata.attachments, withAttachment.metadata.attachments);
      const [direct] = await legGuard.readToolCallMessages(sid, 'late0');
      assert(direct.content === 'old', 'invalid physical owner hid the writable call');
      direct.toolCalls[0].result = { direct: true };
      direct.metadata.attachments = withAttachment.metadata.attachments;
      await legGuard.upsertMessage(direct);
      const [directHit] = await legGuard.readToolCallMessages(sid, 'late0');
      deepStrictEqual(directHit.metadata.attachments, withAttachment.metadata.attachments);
      assert(directHit.toolCalls[0].result?.direct, 'direct write missed the raw row');
      const [afterDirect] = await legGuard.readMessages(sid, 'm');
      deepStrictEqual(afterDirect.toolCalls, calls);
      const { createRequire } = await import('node:module');
      const { Context } = await import(
        createRequire(pkgUrl('package.json')).resolve('@deepseek-ai/cordis')
      );
      const ctx = new Context();
      let scans = 0;
      let writes = 0;
      const counted = Object.create(legGuard);
      counted.readToolCallMessages = (...args) => {
        scans++;
        return legGuard.readToolCallMessages(...args);
      };
      counted.upsertEvent = (...args) => {
        writes++;
        return legGuard.upsertEvent(...args);
      };
      try {
        ctx.provide('dshStorageResolver', {
          leaseBackend: async () => ({ backend: counted, targetId: 't', release() {} }),
        });
        apply(ctx, { enabled: true, database: { enabled: false, provider: dbProvider, url: '' } });
        const session = { id: sid };
        ctx.get('dshStorage').bindSession(session, 'owner');
        for (const toolCallId of lateCalls.map((call) => call.id)) {
          ctx.events.emit('session/event', session, {
            type: 'tool/result',
            data: { message: { toolCallId, content: [] } },
          });
        }
        await ctx.events.parallel('session/flush', session);
        deepStrictEqual({ scans, writes }, { scans: 1, writes: 1 });
        const [batch] = await legGuard.readToolCallMessages(sid, 'late0');
        deepStrictEqual(
          batch.toolCalls.slice(0, 32).map((call) => call.result?.toolCallId),
          lateCalls.map((call) => call.id),
        );
        for (const toolCallId of ['late1', 'late2', 'shared']) {
          ctx.events.emit('session/event', session, {
            type: 'tool/result',
            data: { message: { toolCallId, content: [] } },
          });
        }
        await ctx.events.parallel('session/flush', session);
        deepStrictEqual({ scans, writes }, { scans: 1, writes: 3 });

        const deep = { id: 'deep-batch' };
        ctx.get('dshStorage').bindSession(deep, 'owner');
        await backend.upsertMessage({
          ...dual,
          sessionId: deep.id,
          id: 'older',
          toolCalls: lateCalls,
        });
        await backend.upsertMessage({
          ...dual,
          sessionId: deep.id,
          id: 'newer',
          createdAt: new Date(tLegacy.getTime() + 1000),
          toolCalls: Array.from({ length: 101 }, (_, i) => ({ id: `noise${i}` })),
        });
        for (const { id: toolCallId } of lateCalls)
          ctx.events.emit('session/event', deep, {
            type: 'tool/result',
            data: { message: { toolCallId, content: [] } },
          });
        await ctx.events.parallel('session/flush', deep);
        deepStrictEqual({ scans, writes }, { scans: 2, writes: 4 });
        assert(
          (await backend.readMessages(deep.id, 'older'))[0].toolCalls.every((c) => c.result),
          'incomplete deep batch',
        );

        for (const rawFirst of [false, true]) {
          const coldSession = { id: rawFirst ? 'cold-redirect' : 'cold-overlap' };
          ctx.get('dshStorage').bindSession(coldSession, 'owner');
          for (const [id, ids, offset] of [
            ['old', ['one', 'two'], 0],
            ['new', ['two'], 1000],
          ]) {
            await backend.upsertMessage({
              id,
              sessionId: coldSession.id,
              type: 'model',
              historyId: null,
              createdAt: new Date(tLegacy.getTime() + offset),
              content: id,
              toolCalls: ids.map((id) => ({ id })),
            });
          }
          if (rawFirst)
            await prisma.aiMessage.create({
              data: {
                sessionId: coldSession.id,
                id: 'old',
                type: 'model',
                content: 'raw',
                createdAt: new Date(tLegacy.getTime() + 2000),
                metadata: legacyJson({ id: 'old' }),
                toolCalls: legacyJson([{ id: 'one' }]),
              },
            });
          for (const toolCallId of ['one', 'two']) {
            ctx.events.emit('session/event', coldSession, {
              type: 'tool/result',
              data: { message: { toolCallId, content: [] } },
            });
          }
          await ctx.events.parallel('session/flush', coldSession);
          const [older] = await backend.readMessages(coldSession.id, 'old');
          const [newest] = await backend.readMessages(coldSession.id, 'new');
          assert(
            older.toolCalls[0].result && !older.toolCalls[1].result && newest.toolCalls[0].result,
            'cold batch stole a newer call',
          );
        }
      } finally {
        await ctx.fiber.dispose();
      }
      const [current] = await legGuard.readMessages(sid, 'm');
      assert(current.content === 'current', 'late result overwrote the newer hashed message');
      deepStrictEqual(current.toolCalls[0], calls[0]);
      assert(
        current.toolCalls[1].result?.toolCallId === 'shared',
        'batched result missed its canonical row',
      );

      if (dbProvider === 'sqlserver') {
        // Tool lookup should not fetch or parse unrelated SQL Server text columns.
        await prisma.aiMessage.update({
          where: { id: pkOf(sid, 'm') },
          data: { thoughts: '[bad', tokens: '{bad' },
        });
        const [shared] = await legGuard.readToolCallMessages(sid, 'shared');
        assert(shared?.content === 'current', 'unrelated JSON hid a valid canonical call');
        // NVARCHAR accepts malformed calls even when metadata is valid.
        await prisma.aiMessage.update({
          where: { id: pkOf(sid, 'm') },
          data: { toolCalls: '[bad' },
        });
        const [fallback] = await legGuard.readToolCallMessages(sid, 'late0');
        assert(fallback?.content === 'old', 'malformed canonical calls hid the valid raw hit');
      } else {
        const id = 'encoded-metadata';
        await prisma.aiMessage.create({
          data: {
            ...original,
            id,
            content: 'preserve',
            metadata: JSON.stringify({ id: 'different' }),
          },
        });
        deepStrictEqual(await legGuard.readMessages(sid, id), []);
        await rejects(
          () =>
            legGuard.upsertMessage({
              sessionId: sid,
              type: 'user',
              createdAt: tLegacy,
              id,
              content: 'overwrite',
            }),
          /invalid metadata/i,
        );
        const preserved = await prisma.aiMessage.findUnique({ where: { id } });
        assert(preserved.content === 'preserve', 'overwrote encoded metadata owner');
      }

      // A legacy replay can refresh an older archive after the last batch was attached.
      const replay = {
        id: 'legacy-history-replay',
        sessionId: 'archive-replay',
        type: 'user',
        content: 'original',
        createdAt: tLegacy,
      };
      await prisma.aiMessage.create({ data: replay });
      const completed = await legGuard.archiveSession(replay.sessionId);
      const interrupted = await prisma.aiChatHistory.create({
        data: {
          sessionId: replay.sessionId,
          metadata: legacyJson({ 'dsh-storage:archive-in-progress': true }),
        },
      });
      await prisma.aiMessage.create({
        data: { ...replay, id: 'last-batch', historyId: interrupted.id, updatedAt: tLegacy },
      });
      await legGuard.upsertMessage({ ...replay, content: 'replayed', historyId: null });
      const refreshed = await prisma.aiMessage.findUnique({ where: { id: replay.id } });
      assert(
        completed && refreshed.historyId === completed && refreshed.content === 'replayed',
        'legacy replay did not update the completed history',
      );
      assert(
        (await legGuard.archiveSession(replay.sessionId)) === interrupted.id,
        'replay hid an unfinished archive after its last batch',
      );

      // A pre-upgrade writer reads only the session hash, including after archival.
      for (const sessionId of ['rollback-raw', 'rollback-pair', 'rollback-live']) {
        const duplicate = sessionId !== 'rollback-raw';
        const old = {
          ...dual,
          sessionId,
          id: sessionId,
          toolCalls: [...dual.toolCalls, { id: 'error', error: { name: 'failed' } }],
        };
        await prisma.aiMessage.create({
          data: {
            ...old,
            toolCalls: legacyJson(old.toolCalls),
            metadata: legacyJson({ id: old.id }),
          },
        });
        const hit = await backend.readToolCallMessages(sessionId, 'c1');
        await backend.upsertMessage(mergeToolResult(resultEvent, hit));
        if (duplicate)
          await backend.upsertMessage({
            ...old,
            toolCalls: [{ id: 'c1' }, { id: 'c2', result: 42 }, { id: 'error' }],
          });
        const live = sessionId === 'rollback-live';
        const hid = live ? null : await backend.archiveSession(sessionId);
        assert(live || hid, 'missing history for rollback');
        await backend.prepareMessageRollback(sessionId, old.id);
        await backend.prepareMessageRollback(sessionId, old.id);
        if (live) {
          const active = await prisma.aiMessage.findMany({
            where: { sessionId, deletedAt: null, historyId: null, type: 'model' },
          });
          deepStrictEqual(
            active.map((row) => row.id),
            [pkOf(sessionId, old.id)],
          );
        }
        const [visible] = await backend.readMessages(sessionId, old.id);
        assert(
          visible?.historyId === hid && visible.toolCalls[0].result.toolCallId === 'c1',
          'old reader lost result',
        );
        assert(visible.toolCalls[2].error.name === 'failed', 'error-only legacy outcome lost');
        if (duplicate) assert(visible.toolCalls[1].result === 42, 'existing result lost');
        deepStrictEqual(visible.metadata.attachments, first.metadata.attachments);
      }

      const held = await prisma.aiChatHistory.create({
        data: {
          sessionId: 'hold',
          metadata: legacyJson({ 'dsh-storage:archive-in-progress': true }),
        },
      });
      await prisma.aiMessage.create({
        data: {
          id: 'held-other',
          sessionId: 'Hold',
          historyId: held.id,
          type: 'user',
          content: 'evidence',
          createdAt: tLegacy,
        },
      });
      await backend.upsertMessage({ ...dual, sessionId: 'hold', id: 'safe' });
      await rejects(
        () => backend.quarantineInterruptedArchive('Hold', held.id, 1, 'held-other'),
        /owner/,
      );
      await rejects(
        () => backend.quarantineInterruptedArchive('hold', held.id, 2, 'held-other'),
        /count/,
      );
      await backend.quarantineInterruptedArchive('hold', held.id, 1, 'held-other');
      const evidence = await prisma.aiMessage.findUnique({ where: { id: 'held-other' } });
      assert(
        evidence.deletedAt && evidence.historyId === held.id && evidence.content === 'evidence',
        'lost quarantined link',
      );
      assert((await backend.archiveSession('hold')) !== held.id, 'quarantined history reused');
      assert((await backend.readMessages('hold', 'safe'))[0].historyId, 'active row still blocked');

      // Older case-insensitive linking could attach a sibling to an interrupted archive.
      const history = await prisma.aiChatHistory.create({
        data: {
          sessionId: 'mixed',
          metadata: legacyJson({ 'dsh-storage:archive-in-progress': true }),
        },
      });
      for (const [id, sessionId, historyId] of [
        ['mixed-own', 'mixed', history.id],
        ['mixed-other', 'Mixed', history.id],
        ['mixed-new', 'mixed', null],
      ]) {
        await prisma.aiMessage.create({
          data: { id, sessionId, historyId, type: 'user', content: id, createdAt: tLegacy },
        });
      }
      await rejects(() => legGuard.archiveSession('mixed'), /different session/i);
      // A crash after the first batch may leave only sibling rows linked.
      await prisma.aiMessage.delete({ where: { id: 'mixed-own' } });
      await rejects(() => legGuard.archiveSession('mixed'), /different session/i);
      if (dbProvider === 'mysql' || dbProvider === 'sqlserver') {
        await rejects(() => legGuard.archiveSession('Mixed'), /different session/i);
      }
      const pending = await prisma.aiMessage.findUnique({ where: { id: 'mixed-new' } });
      assert(pending.historyId === null, 'mixed archive attached a new message');

      // An operator verified this exact foreign link was active before interruption.
      const repaired = await prisma.aiMessage.updateMany({
        where: { id: 'mixed-other', historyId: history.id, sessionId: 'Mixed' },
        data: { historyId: null },
      });
      assert(repaired.count === 1, 'unexpected link count during repair');
      const resumed = await legGuard.archiveSession('mixed');
      assert(
        resumed &&
          (await prisma.aiMessage.findUnique({ where: { id: 'mixed-new' } })).historyId === resumed,
        'repaired archive did not resume',
      );
      assert(
        (await prisma.aiMessage.findUnique({ where: { id: 'mixed-other' } })).historyId === null,
        'sibling reattached during recovery',
      );

      const guardSessA = 'legacy-guard-a';
      const guardSessB = guardSessA.toUpperCase();
      await legGuard.upsertMessage({
        id: 'orig-1',
        sessionId: guardSessA,
        historyId: null,
        type: 'user',
        content: 'original-row-content',
        metadata: { id: 'orig-1', seq: 1 },
        createdAt: tLegacy,
      });
      const origPhysicalId = pkOf(guardSessA, 'orig-1');
      assert(
        (await legGuard.readMessages(guardSessA, origPhysicalId)).length === 0,
        'readMessages aliased original row when queried by its physical PK as logical ID',
      );
      await legGuard.upsertMessage({
        id: origPhysicalId,
        sessionId: guardSessA,
        historyId: null,
        type: 'user',
        content: 'second-row-content',
        metadata: { id: origPhysicalId, seq: 2 },
        createdAt: new Date(1700009003000),
      });
      const [origAgain] = await legGuard.readMessages(guardSessA, 'orig-1');
      const [secondAgain] = await legGuard.readMessages(guardSessA, origPhysicalId);
      assert(
        origAgain?.content === 'original-row-content' &&
          secondAgain?.content === 'second-row-content',
        'both messages must remain independently readable',
      );

      // Seed session B with a raw PK equal to the computed hashed PK of (guardSessA, 'colliding').
      const occupiedPk = pkOf(guardSessA, 'colliding');
      await prisma.aiMessage.create({
        data: {
          id: occupiedPk,
          sessionId: guardSessB,
          type: 'user',
          content: 'session-b-owner',
          metadata: legacyJson({ id: occupiedPk }),
          createdAt: tLegacy,
        },
      });
      for (const writer of [backend, legGuard]) {
        await rejects(
          () =>
            writer.upsertMessage({
              id: 'colliding',
              sessionId: guardSessA,
              historyId: null,
              type: 'user',
              content: 'session-a-overwrite-attempt',
              metadata: { id: 'colliding', seq: 3 },
              createdAt: new Date(1700009004000),
            }),
          /different session/i,
        );
      }
      const bRow = await prisma.aiMessage.findFirst({ where: { id: occupiedPk } });
      assert(
        bRow?.sessionId === guardSessB && bRow?.content === 'session-b-owner',
        `session B row was mutated: ${JSON.stringify(bRow)}`,
      );

      // Reverse-order collision: raw row in guardSessC whose PK and metadata.id equal H(C, 'logical').
      const guardSessC = 'legacy-guard-c';
      const reversePk = pkOf(guardSessC, 'logical');
      await prisma.aiMessage.create({
        data: {
          id: reversePk,
          sessionId: guardSessC,
          type: 'user',
          content: 'raw-named-after-hash',
          metadata: legacyJson({ id: reversePk }),
          createdAt: tLegacy,
        },
      });
      for (const writer of [backend, legGuard]) {
        deepStrictEqual(await writer.readMessages(guardSessC, 'logical'), []);
        await rejects(
          () =>
            writer.upsertMessage({
              id: 'logical',
              sessionId: guardSessC,
              historyId: null,
              type: 'user',
              content: 'replacement-should-fail',
              createdAt: tLegacy,
            }),
          /different logical message/i,
        );
      }
      const cRow = await prisma.aiMessage.findFirst({ where: { id: reversePk } });
      assert(
        cRow?.content === 'raw-named-after-hash',
        `reverse-order raw row was mutated: ${JSON.stringify(cRow)}`,
      );

      // Empty metadata.id round-trip must preserve one row and decode back to physical PK.
      await prisma.aiMessage.create({
        data: {
          id: 'legacy-blank-meta',
          sessionId: guardSessC,
          type: 'user',
          content: 'blank-initial',
          metadata: legacyJson({ id: '' }),
          createdAt: tLegacy,
        },
      });
      const [blankRow] = await legGuard.readMessages(guardSessC, 'legacy-blank-meta');
      assert(
        blankRow?.id === 'legacy-blank-meta',
        `expected blank metadata.id to decode to physical PK, got ${JSON.stringify(blankRow)}`,
      );
      await legGuard.upsertMessage({ ...blankRow, content: 'blank-updated' });
      const blankMatches = await prisma.aiMessage.findMany({
        where: { sessionId: guardSessC, content: { in: ['blank-initial', 'blank-updated'] } },
      });
      assert(
        blankMatches.length === 1 && blankMatches[0].content === 'blank-updated',
        `expected 1 in-place updated row for blank metadata.id, got ${JSON.stringify(blankMatches)}`,
      );
    } finally {
      await legGuard.close();
    }
  }

  await prisma.$disconnect();
  await backend.close();

  console.log(`SCENARIO_OK ${dbProvider} (backend-only leg)`);
}

async function loadStorageE2eModules() {
  const { createRequire } = await import('node:module');
  const { pathToFileURL } = await import('node:url');
  const pkgUrl = (rel) => new URL(`../../../packages/dsh-storage/${rel}`, import.meta.url);
  const pkgRequire = createRequire(pkgUrl('package.json'));
  const importFromPkg = (spec) => import(pathToFileURL(pkgRequire.resolve(spec)).href);
  const { CreateBucketCommand, S3Client } = await importFromPkg('@aws-sdk/client-s3');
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
  const { S3ArchiveTransport } = await import(pkgUrl('lib/archive/s3-transport.js').href);
  return {
    CreateBucketCommand,
    S3Client,
    Context,
    SESSION_FORMAT_VERSION,
    SessionId,
    PersistedSessionDataService,
    jsonl,
    Session,
    apply,
    DatabaseBackend,
    S3ArchiveTransport,
  };
}

function createDiskAttachmentStore(attRoot) {
  return {
    imageHostPath: (ref) => join(attRoot, 'attachments', 'v1', 'images', ref.attachmentId),
    fileHostPath: (ref) => join(attRoot, 'attachments', 'v1', 'files', ref.attachmentId),
    readImage: async () => {
      throw new Error('unexpected image read');
    },
    readFileStream: async function* (ref) {
      yield new Uint8Array(
        readFileSync(join(attRoot, 'attachments', 'v1', 'files', ref.attachmentId)),
      );
    },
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

async function runSigkillChildPhase(phase) {
  const {
    Context,
    SESSION_FORMAT_VERSION,
    SessionId,
    PersistedSessionDataService,
    jsonl,
    Session,
    apply,
    DatabaseBackend,
    S3ArchiveTransport,
  } = await loadStorageE2eModules();

  const sessionsRoot = process.env.DSH_SIGKILL_SESSIONS_ROOT;
  const sessId = SessionId(process.env.DSH_SIGKILL_SESSION_ID);

  if (phase === 'cold-continue' || phase === 'cold-verify') {
    const { createHash } = await import('node:crypto');
    const attRoot = process.env.DSH_COLD_ATT_ROOT;
    const attRef = JSON.parse(process.env.DSH_COLD_ATT_REF);
    const attPath = join(attRoot, 'attachments', 'v1', 'files', attRef.attachmentId);
    const ctx = new Context();
    if (phase === 'cold-continue') new PersistedSessionDataService(ctx);
    await jsonl.apply(ctx, { root: sessionsRoot, compression: 'none' });
    ctx.provide('attachments', createDiskAttachmentStore(attRoot));
    apply(ctx, {
      enabled: true,
      database: {
        enabled: true,
        provider: process.env.DSH_SIGKILL_DB_PROVIDER,
        url: process.env.DSH_SIGKILL_DB_URL,
      },
      archive: {
        enabled: true,
        provider: 's3',
        persistenceRoot: sessionsRoot,
        s3: createS3Config({
          endpoint: process.env.DSH_S3_ENDPOINT,
          bucket: process.env.DSH_SIGKILL_S3_BUCKET,
          prefix: 'ci-e2e/',
          accessKeyId: process.env.DSH_SIGKILL_S3_ACCESS_KEY_ID,
          secretAccessKey: process.env.DSH_SIGKILL_S3_SECRET_ACCESS_KEY,
        }),
        retention: { pruneArchivedMessages: true },
      },
    });
    const service = ctx.get('dshStorage');
    const persistence = ctx.get('sessionPersistence');
    const prep = await service.prepareSession(sessId);
    assert(
      prep.state === 'restored-from-archive',
      `${phase} expected restored-from-archive, got ${JSON.stringify(prep)}`,
    );
    const readH = await persistence.open(sessId, 'read');
    const restored = await readH.read(0);
    await readH.close();
    const expectedEvents = JSON.parse(readFileSync(process.env.DSH_COLD_EVENTS_PATH, 'utf8'));
    deepStrictEqual(restored.events, expectedEvents);
    const restoredAtt = await service.ensureLocalAttachment(sessId, {
      kind: 'file',
      ref: attRef,
    });
    assert(
      restoredAtt.restored === true &&
        createHash('sha256').update(readFileSync(attPath)).digest('hex') === attRef.attachmentId,
      `${phase} attachment restore hash mismatch: ${JSON.stringify(restoredAtt)}`,
    );
    if (phase === 'cold-continue') {
      const session2 = Session.fromData(await ctx.sessionData.open(sessId, { mode: 'write' }), {
        mode: 'resume',
      });
      for (const ev of session2.snapshotEvents().slice(restored.events.length)) {
        await ctx.events.parallel('session/event', session2, ev);
      }
      const u3 = session2.append(
        'user/message',
        {
          id: 'sw-u3',
          role: 'user',
          content: [{ type: 'text', text: 'turn 2 after cold restore' }],
          source: { kind: 'user' },
        },
        { surfaceOp: 'append' },
      );
      await ctx.events.parallel('session/event', session2, u3);
      await persistence.flush(sessId);
      await ctx.events.parallel('session/flush', session2);
      const p2Events = session2.snapshotEvents();
      const sync2 = await service.requestSync(sessId, { localScopeVerified: true });
      const prevRev = Number(process.env.DSH_COLD_EXPECTED_REV);
      assert(
        sync2.status === 'committed' && sync2.revision === prevRev + 1,
        `cold-continue sync rev 2 failed: ${JSON.stringify(sync2)}`,
      );
      writeFileSync(process.env.DSH_COLD_EVENTS_PATH, JSON.stringify(p2Events));
      await session2.data.close();
    }
    await ctx.fiber.dispose();
    return;
  }

  const db = new DatabaseBackend({
    provider: process.env.DSH_SIGKILL_DB_PROVIDER,
    url: process.env.DSH_SIGKILL_DB_URL,
  });
  await db.init();
  if (phase === 'crash') {
    db.pruneArchivedMessages = async () => {
      process.kill(process.pid, 'SIGKILL');
      return new Promise(() => {});
    };
  }

  const s3Transport = new S3ArchiveTransport(
    createS3Config({
      endpoint: process.env.DSH_S3_ENDPOINT,
      bucket: process.env.DSH_SIGKILL_S3_BUCKET,
      prefix: 'ci-sigkill/',
      accessKeyId: process.env.DSH_SIGKILL_S3_ACCESS_KEY_ID,
      secretAccessKey: process.env.DSH_SIGKILL_S3_SECRET_ACCESS_KEY,
    }),
  );
  const killNextPut = phase === 'crash-before-first-upload';
  const origPutObject = s3Transport.putObject.bind(s3Transport);
  s3Transport.putObject = async (params) => {
    if (killNextPut) {
      process.kill(process.pid, 'SIGKILL');
      return new Promise(() => {});
    }
    return origPutObject(params);
  };

  const ctx = new Context();
  if (phase !== 'recover' && phase !== 'prepare-gap') new PersistedSessionDataService(ctx);
  await jsonl.apply(ctx, { root: sessionsRoot, compression: 'none' });
  ctx.provide('dshStorageResolver', {
    leaseBackend: async () => ({ backend: db, targetId: 'sigkill-db', release: () => {} }),
  });
  ctx.provide('dshArchiveTransport', s3Transport);
  apply(ctx, {
    enabled: true,
    database: { enabled: false, provider: process.env.DSH_SIGKILL_DB_PROVIDER, url: '' },
    archive: {
      enabled: true,
      provider: 'custom',
      persistenceRoot: sessionsRoot,
      triggers: { compaction: false },
      retention: { pruneArchivedMessages: true },
    },
  });

  const service = ctx.get('dshStorage');
  if (phase === 'prepare-gap') {
    const expectedMinSeq = Number(process.env.DSH_SIGKILL_EXPECTED_MIN_SEQ);
    const prep = await service.prepareSession(sessId, {
      scope: 'sigkill-scope',
      expectedMinSeq,
    });
    assert(
      prep.state === 'gap',
      `expected gap for expectedMinSeq=${expectedMinSeq}, got ${JSON.stringify(prep)}`,
    );
    await ctx.fiber.dispose();
    await db.close();
    return;
  }

  if (phase === 'crash-before-first-upload' || phase === 'crash-during-transfer') {
    const persistence = ctx.get('sessionPersistence');
    const session = Session.fromData(
      await ctx.sessionData.create({
        version: SESSION_FORMAT_VERSION,
        id: sessId,
        cwd: sessionsRoot,
        createdAt: 1700003100000,
        isSeeded: false,
        delegationDepth: 0,
      }),
      { mode: 'create' },
    );
    service.bindSession(session, 'sigkill-scope');
    const emit = async (type, data, opts) => {
      const ev = session.append(type, data, opts);
      await ctx.events.parallel('session/event', session, ev);
    };
    await emit('turn/start', { turn: 1 });
    await emit(
      'user/message',
      {
        id: phase === 'crash-before-first-upload' ? 'pu-u1' : 'mt-u1',
        role: 'user',
        content: [{ type: 'text', text: 'turn 1' }],
        source: { kind: 'user' },
      },
      { surfaceOp: 'append' },
    );
    await persistence.flush(sessId);
    await ctx.events.parallel('session/flush', session);
    if (phase === 'crash-before-first-upload') {
      await service.requestSync(sessId, { scope: 'sigkill-scope', localScopeVerified: true });
      return;
    }
    const rev1 = await service.requestSync(sessId, {
      scope: 'sigkill-scope',
      localScopeVerified: true,
    });
    assert(
      rev1.status === 'committed' && rev1.revision === 1,
      `expected rev 1, got ${JSON.stringify(rev1)}`,
    );
    await emit(
      'user/message',
      {
        id: 'mt-u2',
        role: 'user',
        content: [{ type: 'text', text: 'turn 2 lost mid-transfer' }],
        source: { kind: 'user' },
      },
      { surfaceOp: 'append' },
    );
    await persistence.flush(sessId);
    await ctx.events.parallel('session/flush', session);
    // Proxy observes the first HTTP PUT body chunk for rev-2 and SIGKILLs this process in-flight.
    await service.requestSync(sessId, { scope: 'sigkill-scope', localScopeVerified: true });
    return;
  }
  if (phase === 'crash') {
    const persistence = ctx.get('sessionPersistence');
    const session = Session.fromData(
      await ctx.sessionData.create({
        version: SESSION_FORMAT_VERSION,
        id: sessId,
        cwd: sessionsRoot,
        createdAt: 1700003000000,
        isSeeded: false,
        delegationDepth: 0,
      }),
      { mode: 'create' },
    );
    service.bindSession(session, 'sigkill-scope');
    const emit = async (type, data, opts) => {
      const ev = session.append(type, data, opts);
      await ctx.events.parallel('session/event', session, ev);
    };
    await emit('turn/start', { turn: 1 });
    await emit(
      'user/message',
      {
        id: 'sk-u1',
        role: 'user',
        content: [{ type: 'text', text: 'before sigkill' }],
        source: { kind: 'user' },
      },
      { surfaceOp: 'append' },
    );
    await emit('compaction/start', { compactionId: 'sk-cmp-1', turn: 1 });
    await emit('compaction/summary', {
      compactionId: 'sk-cmp-1',
      turn: 1,
      shadowedRange: { start: 1, end: 1 },
      shadowedSeqs: [1],
      summary: 'sigkill summary',
    });
    await emit('compaction/end', { compactionId: 'sk-cmp-1', turn: 1 });
    await emit('turn/end', { turn: 1 });
    await emit(
      'user/message',
      {
        id: 'sk-u2',
        role: 'user',
        content: [{ type: 'text', text: 'after compaction' }],
        source: { kind: 'user' },
      },
      { surfaceOp: 'append' },
    );
    await persistence.flush(sessId);
    await ctx.events.parallel('session/flush', session);
    await service.requestSync(sessId, { scope: 'sigkill-scope', localScopeVerified: true });
    return;
  }

  const outcome = await service.requestSync(sessId, {
    scope: 'sigkill-scope',
    localScopeVerified: true,
  });
  assert(
    outcome.status === 'unchanged' && outcome.revision === 1,
    `expected unchanged rev 1 recovery, got ${JSON.stringify(outcome)}`,
  );
  await ctx.fiber.dispose();
  await db.close();
}
