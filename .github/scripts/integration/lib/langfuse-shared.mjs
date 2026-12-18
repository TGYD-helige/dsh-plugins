/**
 * Shared machinery for the dsh-langfuse integration legs. A leg is a thin
 * script declaring its case; `runScenario` does the rest:
 *
 * - real mode (LANGFUSE_PUBLIC_KEY + LANGFUSE_SECRET_KEY present): boot the
 *   dsh headless profile with the packed plugin pointed at the REAL Langfuse
 *   project, run the leg's seeded LLM query (the $DSH_INTEGRATION_MODEL,
 *   default deepseek-v4-flash; a marker file
 *   forces a tool round-trip), then poll the v1 Observations API until the
 *   ingested trace shows the expected shape — the data is really in Langfuse.
 * - fake mode (LANGFUSE_* absent): same boot against an in-process fake
 *   OTLP endpoint with in-memory assertions, so the leg still proves the
 *   plugin wiring without a Langfuse instance. Fork PRs reach these scripts
 *   after the protected environment approval. Fake mode covers LANGFUSE-keyless
 *   runs and local development for the base/subagent legs. The hook leg
 *   requires real Langfuse keys so a green result proves API read-back.
 * - tool-hooks leg: an E2E-only producer executes BeforeTool/AfterTool processes
 *   and verifies their inputs, parsed results, masking, truncation and parenting
 *   through real Langfuse API read-back.
 * - cancel-hook leg: cancel at a real tool boundary, queue the next turn, then
 *   verify a detached UserCancel process remains under the aborted root.
 * - hook leg: mount dsh-hooks-codex, run a script that reads the hook payload
 *   and a workspace file, then verify stdout reaches the LLM request and the
 *   result recorded through stderr reaches the completed Langfuse span.
 *
 * The query runs via async spawn: in fake mode the endpoint lives in THIS
 * process, so the event loop must stay responsive while dsh runs.
 *
 * Contract with .github/workflows/integration.yml:
 *   env in : DSH_INTEGRATION_BASE_URL, DSH_INTEGRATION_API_KEY, DSH_PKG_TARBALL
 *   env opt: LANGFUSE_PUBLIC_KEY, LANGFUSE_SECRET_KEY, LANGFUSE_BASE_URL,
 *            DSH_HOME (default <workdir>/dsh-home), DSH_CLI (default 'dsh'),
 *            RUNNER_TEMP (default os.tmpdir()),
 *            GITHUB_RUN_ID/GITHUB_RUN_ATTEMPT (codeword uniqueness)
 *   exit   : non-zero on any failure
 */

import strictAssert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { copyFileSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { expandAssistantStream } from '@deepseek-ai/dsh-llm/assistant-stream';
import {
  integrationModel,
  integrationRevision,
  modelPerformancePatch,
  netEnv,
  requireEnv,
  run,
} from './ci-shared.mjs';
import { runPhoenixVerification } from './phoenix-shared.mjs';

// ---------------------------------------------------------------------------
// Real-Langfuse verification (efficient v2 Observations API, with v1 fallback
// for self-hosted v3; the deprecated /api/public/traces path is never used). Ingestion lands
// piecemeal, so a poll that finds the trace but not the full shape is
// retried, never failed immediately; 429s honor Retry-After (org-shared rate
// limits), and resource-limit 422s retry within the same deadline. Other 4xx fail fast with a
// bounded slice of the validation body. Ported from pi's
// telemetry-langfuse-verify.mjs.
// ---------------------------------------------------------------------------

const DEFAULT_BASE_URL = 'https://cloud.langfuse.com';
const VERIFY_DEADLINE_MS = 5 * 60 * 1000;
const POLL_INTERVAL_MS = 15_000;
const REQUEST_TIMEOUT_MS = 15_000;
const MAX_PAGES = 20;
const MAX_QUERY_RANGE_MS = 5 * 60 * 1000;
const QUERY_PAGE_LIMIT = '50';
const EXPECTED_MODEL = integrationModel();
const HOOK_CONTEXT = 'ci-hook-context-verification';
const HOOK_RESULT = 'hook-script-result: marker-verified';

// Non-empty trimmed value or fallback — GitHub injects unset secrets as '',
// which `??` would happily keep.
function envOr(value, fallback) {
  return value?.trim() || fallback;
}

export function assert(cond, msg) {
  if (!cond) throw new Error(`assertion failed: ${msg}`);
}

// Returns a list of problems; empty list means the trace fully matches.
// Parenting note (v5): the trace IS its root span, so "parented at the trace
// root" means parentObservationId === the `dsh-turn` root span's id, not null.
export function evaluateTrace(observations, codeword) {
  const spans = observations.filter((o) => o.type === 'SPAN' || o.type === 'TOOL');
  const generations = observations.filter((o) => o.type === 'GENERATION');
  const problems = [];
  const need = (condition, message) => {
    if (!condition) problems.push(message);
  };

  const root = spans.find((o) => o.name === 'dsh-turn' && o.parentObservationId == null);
  need(root, 'missing "dsh-turn" root span');
  need(!root || root.endTime != null, '"dsh-turn" root span has no endTime (never completed)');

  const generation = generations.find(
    // The plugin renames generations to `llm-call [<first line>]` at close,
    // so match by prefix — and skip purpose calls (`metadata.purpose`), which
    // share the prefix form (`llm-call [session-title]`).
    (o) => o.name?.startsWith('llm-call') && o.metadata?.purpose == null,
  );
  need(generation, 'missing main "llm-call*" generation');
  if (generation) {
    need(
      generation.model === EXPECTED_MODEL,
      `generation model is ${generation.model ?? 'null'}, expected ${EXPECTED_MODEL}`,
    );
    need(generation.endTime != null, 'generation "llm-call" has no endTime (never completed)');
    // Skipped (not misreported) when the root itself is missing.
    need(
      !root || generation.parentObservationId === root.id,
      'generation "llm-call" is not parented at the trace root',
    );
    const total = generation.usage?.total ?? generation.usageDetails?.total ?? 0;
    need(total > 0, `generation "llm-call" total token usage is ${total}`);
  }

  const toolSpan = spans.find(
    (o) => o.name?.startsWith('tool:') && JSON.stringify(o.input ?? '').includes(codeword),
  );
  need(toolSpan, 'missing codeword-bearing "tool:*" span');
  if (toolSpan) {
    need(toolSpan.type === 'TOOL', 'tool observation must have type TOOL');
    need(toolSpan.endTime != null, `"${toolSpan.name}" span has no endTime (never completed)`);
    need(
      !root || toolSpan.parentObservationId === root.id,
      `"${toolSpan.name}" span is not parented at the trace root`,
    );
  }

  // A turn has several llm-request spans (one per generation, incl. purpose
  // calls) — pin the check to the MAIN generation's own span.
  const requestSpan = generation
    ? spans.find((o) => o.name === 'llm-request' && o.parentObservationId === generation.id)
    : undefined;
  need(requestSpan, 'missing nested "llm-request" span under the main generation');
  if (requestSpan) {
    need(requestSpan.endTime != null, '"llm-request" span has no endTime (never completed)');
    need(
      Array.isArray(requestSpan.output) && requestSpan.output.length > 0,
      '"llm-request" span has no response chunks',
    );
  }
  return problems;
}

// The provider may return no reasoning even at max effort; compare against the durable stream.
export function readReasoningSource(dshHome, fromStartTime) {
  const sessions = join(dshHome, 'sessions');
  const expected = [];
  let settled = 0;
  for (const file of readdirSync(sessions, { recursive: true })) {
    if (!/session(?:\.v\d+)?\.jsonl$/.test(file)) continue;
    const rows = readFileSync(join(sessions, file), 'utf8');
    for (const line of rows.trim().split('\n')) {
      const event = JSON.parse(line);
      if (
        !['assistant/message', 'assistant/attempt'].includes(event.type) ||
        event.time < Date.parse(fromStartTime)
      )
        continue;
      const chunks = expandAssistantStream(event.data.stream);
      settled++;
      const reasoning = chunks
        .filter(({ chunk }) => chunk.type === 'reasoning-delta')
        .map(({ chunk }) => chunk.text)
        .join('');
      if (reasoning) expected.push(reasoning);
    }
  }
  assert(settled > 0, 'no settled model stream for reasoning verification');
  return expected;
}

export function evaluateReasoning(observations, expected) {
  const generations = observations.filter((o) => o.type === 'GENERATION' && !o.metadata?.purpose);
  const ids = new Set(generations.map((o) => o.id));
  const raw = observations
    .filter((o) => o.name === 'llm-request' && ids.has(o.parentObservationId))
    .map((o) =>
      Array.isArray(o.output)
        ? o.output
            .filter((c) => c.type === 'reasoning-delta')
            .map((c) => c.text)
            .join('')
        : '',
    )
    .filter(Boolean);
  const displayed = generations
    .map((o) =>
      Array.isArray(o.output?.thinking)
        ? o.output.thinking
            .filter((part) => part.type === 'thinking')
            .map((part) => part.content)
            .join('')
        : '',
    )
    .filter(Boolean);
  const matches = (values) =>
    JSON.stringify([...values].sort()) === JSON.stringify([...expected].sort());
  return [
    ...(!matches(raw) ? ['raw reasoning differs from the source stream'] : []),
    ...(!matches(displayed) ? ['displayed reasoning differs from the source stream'] : []),
  ];
}

// A real UserPromptSubmit command hook must inject context into the LLM
// request and produce a completed observation in that same turn.
export function evaluateHookTrace(observations, codeword) {
  const problems = [];
  const generation = observations.find(
    (o) =>
      o.type === 'GENERATION' &&
      o.metadata?.purpose == null &&
      JSON.stringify(o.input ?? '').includes(codeword),
  );
  const root = observations.find(
    (o) =>
      o.type === 'SPAN' &&
      o.name === 'dsh-turn' &&
      o.parentObservationId == null &&
      o.id === generation?.parentObservationId,
  );
  const hook = observations.find(
    (o) =>
      o.type === 'SPAN' && o.name === 'hook:UserPromptSubmit' && o.parentObservationId === root?.id,
  );
  if (!root?.endTime) problems.push('missing completed turn trace');
  if (!generation?.endTime) problems.push('missing completed codeworded LLM generation');
  if (generation && !JSON.stringify(generation.input ?? '').includes(HOOK_CONTEXT)) {
    problems.push('hook context did not reach the LLM request');
  }
  if (!hook) problems.push('missing hook:UserPromptSubmit span');
  else {
    if (!hook.endTime) problems.push('hook span has no endTime');
    if (hook.metadata?.dialect !== 'codex' || hook.metadata?.point !== 'UserPromptSubmit') {
      problems.push('hook span has incorrect dialect or hook point');
    }
    if (
      hook.output?.decision !== 'pass' ||
      hook.output?.exitCode !== 0 ||
      hook.output?.stderrSummary !== HOOK_RESULT
    ) {
      problems.push('hook span did not report the successful script result');
    }
    if (
      hook.metadata?.durationMs == null ||
      !Number.isFinite(Number(hook.metadata.durationMs)) ||
      Number(hook.metadata.durationMs) < 0
    ) {
      problems.push('hook span has no durationMs');
    }
  }
  return problems;
}

// The separate tool-hooks leg runs a real process in each tool phase.
export function evaluateToolHookTrace(observations, codeword) {
  const problems = evaluateTrace(observations, codeword);
  const tools = observations.filter(
    (o) => o.type === 'TOOL' && JSON.stringify(o.input ?? '').includes(codeword),
  );
  for (const tool of tools) {
    for (const point of ['BeforeTool', 'AfterTool']) {
      const hook = observations.find(
        (o) =>
          o.name === `hook:${point}:verify-marker` &&
          o.parentObservationId === tool.id &&
          o.metadata?.callId === tool.metadata?.callId,
      );
      if (!hook) {
        problems.push(`missing ${point} under tool call ${tool.metadata?.callId}`);
        continue;
      }
      const times = [tool.startTime, tool.endTime, hook.startTime, hook.endTime].map(Date.parse);
      if (
        times.some((time) => !Number.isFinite(time)) ||
        times[2] < times[0] ||
        times[3] > times[1]
      ) {
        problems.push(`${point} is unfinished or outside the tool lifetime`);
      }
      if (
        hook.input?.callId !== tool.metadata?.callId ||
        hook.input?.toolName !== tool.metadata?.toolName ||
        !JSON.stringify(hook.input?.arguments ?? '').includes(codeword) ||
        hook.input?.token !== '[REDACTED]'
      ) {
        problems.push(`${point} input is missing, mismatched, or unmasked`);
      }
      if (
        point === 'AfterTool' &&
        !JSON.stringify(hook.input?.toolResult?.content ?? '').includes(`${codeword}-content`)
      ) {
        problems.push('AfterTool input does not contain the real tool result');
      }
      const output = hook.output;
      if (
        output?.decision !== 'pass' ||
        output?.outcome !== 'success' ||
        output?.exitCode !== 0 ||
        output?.result?.reason !== 'marker-verified' ||
        output?.result?.additionalContext !== codeword ||
        output?.result?.continue !== true ||
        output?.result?.token !== '[REDACTED]' ||
        output?.stdout?.length !== 4096 ||
        String(hook.metadata?.stdoutTruncated) !== 'true' ||
        output?.stderr !== `marker-verified:${point}`
      ) {
        problems.push(
          `${point} output is missing status, structured result, masking, or truncation`,
        );
      }
      if (
        hook.metadata?.durationMs == null ||
        !Number.isFinite(Number(hook.metadata?.durationMs)) ||
        Number(hook.metadata?.durationMs) < 0
      ) {
        problems.push(`${point} has no valid duration`);
      }
      if (JSON.stringify(hook).includes('sk-lf-hook-fixture-private')) {
        problems.push(`${point} exported an unmasked credential`);
      }
    }
  }
  return problems;
}

// Cancelled turns have no final answer; verify their own root and the delayed hook.
export function evaluateCancelHookTrace(observations, codeword) {
  const problems = [];
  const generation = observations.find(
    (o) =>
      o.type === 'GENERATION' &&
      o.name?.startsWith('llm-call') &&
      o.metadata?.purpose == null &&
      JSON.stringify(o.input ?? '').includes(codeword),
  );
  const root = observations.find(
    (o) => o.name === 'dsh-turn' && o.id === generation?.parentObservationId,
  );
  const hook = observations.find((o) => o.name === 'hook:UserCancel:cancel-observer');
  if (!generation?.endTime) problems.push('missing completed codeworded generation');
  if (!root?.endTime || root.metadata?.endReason !== 'aborted' || root.level !== 'WARNING') {
    problems.push('originating root must retain its aborted status');
  }
  if (!hook || hook.parentObservationId !== root?.id || hook.traceId !== root?.traceId) {
    problems.push('UserCancel must share the cancelled root trace and parent span ID');
  }
  const times = [root?.endTime, hook?.startTime, hook?.endTime].map(Date.parse);
  if (times.some((time) => !Number.isFinite(time)) || times[0] > times[1] || times[1] >= times[2]) {
    problems.push('UserCancel must run after the original root ended with its own duration');
  }
  if (
    !hook?.input?.marker?.includes(codeword) ||
    !(Number(hook.input.nextTurn) > Number(root?.metadata?.turn)) ||
    hook.output?.outcome !== 'success' ||
    hook.output?.exitCode !== 0 ||
    hook.output?.result?.reason !== 'cancel-observed' ||
    !(Number(hook.metadata?.durationMs) >= 50)
  ) {
    problems.push('missing successful detached process output after the next turn started');
  }
  if (observations.some((o) => o.metadata?.detachedHook)) problems.push('unexpected detached root');
  return problems;
}

// The subagent shape: the delegation tool call, the subagent span parented
// under it, and the child's own generation + tool span nested one level
// deeper — all inside the ONE parent trace (a child leaking its own trace
// fails the delegation-span check). Parenting note (v5): the trace IS its
// root span, so the delegation span parents at the `dsh-turn` root span's id.
export function evaluateSubagentTrace(observations, codeword) {
  const spans = observations.filter((o) => o.type === 'SPAN' || o.type === 'TOOL');
  const generations = observations.filter((o) => o.type === 'GENERATION');
  const problems = [];
  const need = (condition, message) => {
    if (!condition) problems.push(message);
  };

  const root = spans.find((o) => o.name === 'dsh-turn' && o.parentObservationId == null);
  need(root, 'missing "dsh-turn" root span');
  need(!root || root.endTime != null, '"dsh-turn" root span has no endTime (never completed)');

  const delegation = spans.find((o) => o.name?.startsWith('tool:subagent'));
  need(delegation, 'missing delegation "tool:subagent*" span');
  if (delegation) {
    need(delegation.type === 'TOOL', 'delegation observation must have type TOOL');
    need(delegation.endTime != null, 'delegation span has no endTime (never completed)');
    need(
      !root || delegation.parentObservationId === root.id,
      'delegation span is not parented at the trace root',
    );
  }

  const subSpan = spans.find(
    (o) =>
      (o.name === 'subagent' || o.name?.startsWith('subagent:')) &&
      o.parentObservationId === delegation?.id,
  );
  need(subSpan, 'missing "subagent" span');
  if (subSpan && delegation) {
    need(
      subSpan.parentObservationId === delegation.id,
      '"subagent" span is not parented under the delegation span',
    );
    need(subSpan.endTime != null, '"subagent" span has no endTime (never completed)');
  }

  const childGeneration = generations.find((o) => subSpan && o.parentObservationId === subSpan.id);
  need(childGeneration, 'no generation nested under the "subagent" span');
  const childIds = new Set(
    spans.filter((o) => o.name === 'subagent' || o.name?.startsWith('subagent:')).map((o) => o.id),
  );
  // A fixture read needs two model calls; allow two retries, but catch search loops in CI.
  need(
    generations.filter((o) => childIds.has(o.parentObservationId)).length <= 4,
    'fixture subagent exceeded four LLM calls',
  );
  if (childGeneration) {
    need(
      childGeneration.model === EXPECTED_MODEL,
      `child generation model is ${childGeneration.model ?? 'null'}, expected ${EXPECTED_MODEL}`,
    );
    need(childGeneration.endTime != null, 'child generation has no endTime (never completed)');
  }

  const childTool = spans.find(
    (o) =>
      subSpan &&
      o.parentObservationId === subSpan.id &&
      o.name?.startsWith('tool:read') &&
      o.level !== 'ERROR' &&
      o.statusCode !== 'ERROR' &&
      o.endTime != null &&
      JSON.stringify(o.input ?? '').includes(codeword) &&
      JSON.stringify(o.output ?? '').includes(codeword),
  );
  need(childTool, 'no successful completed fixture read under the "subagent" span');
  if (childTool) need(childTool.type === 'TOOL', 'child tool observation must have type TOOL');
  return problems;
}

// Fake mode folds exported OTLP spans into the same observation shape the
// evaluators consume (identical to what the v1 Observations API returns in
// real mode): a span's OTEL spanId/parentSpanId become id/parentObservationId,
// and the `langfuse.*` span attributes carry the observation's kind, IO,
// model, usage and metadata (the v5 SDK serializes IO/usage as JSON strings;
// metadata flattens to per-key attributes with serialized values).
function otlpAttrValue(entry) {
  const v = entry?.value ?? {};
  return v.stringValue ?? v.intValue ?? v.doubleValue ?? v.boolValue ?? null;
}

function otlpAttr(span, key) {
  const entry = (span.attributes ?? []).find((a) => a.key === key);
  return entry ? otlpAttrValue(entry) : null;
}

function otlpJsonAttr(span, key) {
  const raw = otlpAttr(span, key);
  if (typeof raw !== 'string') return undefined;
  try {
    return JSON.parse(raw);
  } catch {
    return raw;
  }
}

function spanToObservation(span) {
  const metadataPrefix = 'langfuse.observation.metadata.';
  const metadata = { ...otlpJsonAttr(span, 'langfuse.observation.metadata') };
  for (const entry of span.attributes ?? []) {
    if (entry.key.startsWith(metadataPrefix)) {
      metadata[entry.key.slice(metadataPrefix.length)] = otlpAttrValue(entry);
    }
  }
  return {
    id: span.spanId,
    traceId: span.traceId,
    parentObservationId: span.parentSpanId || null,
    name: span.name,
    type: (otlpAttr(span, 'langfuse.observation.type') ?? 'span').toUpperCase(),
    input: otlpJsonAttr(span, 'langfuse.observation.input'),
    output: otlpJsonAttr(span, 'langfuse.observation.output'),
    model: otlpAttr(span, 'langfuse.observation.model.name') ?? undefined,
    level: otlpAttr(span, 'langfuse.observation.level') ?? 'DEFAULT',
    usageDetails: otlpJsonAttr(span, 'langfuse.observation.usage_details'),
    sessionId: otlpAttr(span, 'session.id') ?? undefined,
    metadata: Object.keys(metadata).length > 0 ? metadata : undefined,
    endTime: span.endTimeUnixNano ?? null,
  };
}

// Spans export exactly once (on end), so folding is a plain map.
export function capturedToObservations(captured) {
  return captured.map(spanToObservation);
}

// Polls the v1 Observations API until a codeworded observation's trace matches
// the expected shape or the deadline passes. Returns { ok, state }.
export async function runVerification({
  baseUrl,
  publicKey,
  secretKey,
  fromStartTime,
  toStartTime,
  codeword,
  evaluate,
  model = EXPECTED_MODEL,
  observationName,
}) {
  const origin = baseUrl.replace(/\/+$/, '');
  const deadline = Date.now() + VERIFY_DEADLINE_MS;
  const auth = `Basic ${Buffer.from(`${publicKey}:${secretKey}`).toString('base64')}`;
  let apiVersion = 2;
  // Full observation IO is expensive. Keep every discovery/read-back request
  // inside one short, non-future window even if a caller supplied a wide range.
  function timeRange() {
    const now = Date.now();
    const requestedTo = Date.parse(toStartTime);
    const boundedTo = Number.isFinite(requestedTo) ? Math.min(requestedTo, now) : now;
    const requestedFrom = Date.parse(fromStartTime);
    const boundedFrom = Math.max(
      Number.isFinite(requestedFrom) ? requestedFrom : boundedTo - MAX_QUERY_RANGE_MS,
      boundedTo - MAX_QUERY_RANGE_MS,
    );
    return {
      fromStartTime: new Date(boundedFrom).toISOString(),
      toStartTime: new Date(boundedTo).toISOString(),
    };
  }

  async function fetchObservations(params) {
    const rows = [];
    let cursor;
    for (let page = 1; page <= MAX_PAGES; page += 1) {
      // Small pages on purpose: the API docs warn that large page sizes
      // trigger request errors on some deployments.
      const query = new URLSearchParams({
        ...timeRange(),
        limit: QUERY_PAGE_LIMIT,
        ...params,
      });
      if (apiVersion === 2) {
        query.set('fields', 'core,basic,io,metadata,model,usage');
        if (cursor) query.set('cursor', cursor);
        if (params.model) {
          query.delete('model');
          // v2 advanced filters override fixed filters, so retain time/type bounds.
          query.set(
            'filter',
            JSON.stringify([
              {
                type: 'datetime',
                column: 'startTime',
                operator: '>=',
                value: query.get('fromStartTime'),
              },
              {
                type: 'datetime',
                column: 'startTime',
                operator: '<',
                value: query.get('toStartTime'),
              },
              { type: 'stringOptions', column: 'type', operator: 'any of', value: [params.type] },
              { type: 'string', column: 'model', operator: '=', value: params.model },
            ]),
          );
        }
      } else query.set('page', String(page));
      // A hung fetch must not outlive the polling deadline.
      const remaining = deadline - Date.now();
      const path = apiVersion === 2 ? '/api/public/v2/observations' : '/api/public/observations';
      const response = await fetch(`${origin}${path}?${query}`, {
        headers: { authorization: auth, accept: 'application/json' },
        signal: AbortSignal.timeout(Math.min(REQUEST_TIMEOUT_MS, Math.max(1000, remaining))),
      });
      if (apiVersion === 2 && (response.status === 404 || response.status === 405)) {
        await response.body?.cancel();
        apiVersion = 1;
        rows.length = 0;
        cursor = undefined;
        console.log('Langfuse Observations v2 unavailable; using the v1 compatibility API');
        page = 0;
        continue;
      }
      // Langfuse also maps ClickHouse resource exhaustion to 422; it is not
      // a malformed query. Retry only that documented error within the same deadline.
      if (response.status >= 400 && response.status < 500 && response.status !== 429) {
        const body = await response.text();
        let message;
        try {
          message = JSON.parse(body).message;
        } catch {
          /* Non-JSON validation errors stay fatal. */
        }
        if (
          response.status === 422 &&
          typeof message === 'string' &&
          message.startsWith('Your query could not be completed. Please narrow your request')
        ) {
          throw new Error(
            'Langfuse query hit server resource limits (HTTP 422); retrying bounded query',
          );
        }
        const detail = body.slice(0, 300);
        throw Object.assign(
          new Error(
            `Langfuse observations v${apiVersion} query rejected (HTTP ${response.status}): ${detail}`,
          ),
          { fatal: true },
        );
      }
      if (response.status === 429) {
        // Rate limits are shared per organization — honor Retry-After
        // instead of burning the deadline on failures.
        const retryAfterSeconds = Number(response.headers.get('retry-after'));
        const retryAfterMs =
          Number.isFinite(retryAfterSeconds) && retryAfterSeconds > 0
            ? Math.min(retryAfterSeconds * 1000, 120_000)
            : POLL_INTERVAL_MS;
        throw Object.assign(new Error('Langfuse rate limited the observations query (HTTP 429)'), {
          retryAfterMs,
        });
      }
      if (!response.ok) {
        // Status only — a 5xx body can carry request details or internals.
        throw new Error(`Langfuse observations query failed with HTTP ${response.status}`);
      }
      // Parse manually: response.json() error messages embed a snippet of the
      // response body, which must never reach the CI log.
      let body;
      try {
        body = JSON.parse(await response.text());
      } catch {
        throw new Error(`Langfuse observations v${apiVersion} query returned invalid JSON`);
      }
      for (const row of body.data ?? []) {
        if (apiVersion === 2) {
          for (const field of ['input', 'output']) {
            if (typeof row[field] !== 'string') continue;
            try {
              row[field] = JSON.parse(row[field]);
            } catch {
              /* Plain text IO remains text. */
            }
          }
        }
        rows.push(row);
      }
      if (apiVersion === 2) {
        cursor = body.meta?.cursor;
        if (!cursor) return rows;
      } else if (page >= (body.meta?.totalPages ?? 1)) return rows;
    }
    throw new Error(`Langfuse observations query exceeded ${MAX_PAGES} pages`);
  }

  let lastState = 'no candidate trace seen yet';
  while (true) {
    let waitMs = POLL_INTERVAL_MS;
    try {
      // Named inbox discoveries are SPAN reads: narrow them on the server by
      // both name and type. Generation discovery cannot use an exact name —
      // generations are renamed `llm-call [<first line>]` at close — so it
      // filters by type/model and then by prefix/codeword client-side. Purpose
      // calls or later turns may arrive first; rediscover candidates on every poll.
      const candidates = await fetchObservations(
        observationName ? { name: observationName, type: 'SPAN' } : { type: 'GENERATION', model },
      );
      const traceIds = [
        ...new Set(
          candidates
            .filter(
              (o) =>
                (observationName ? o.name === observationName : o.name?.startsWith('llm-call')) &&
                o.metadata?.purpose == null &&
                JSON.stringify(o).includes(codeword),
            )
            .map((o) => o.traceId),
        ),
      ];

      for (const traceId of traceIds) {
        const observations = await fetchObservations({ traceId });
        console.log(`--- candidate trace ${traceId}: ${observations.length} observation(s) ---`);
        for (const o of observations) {
          console.log(
            `  ${o.type}:${o.name} parent=${o.parentObservationId ?? 'null'} end=${o.endTime ?? 'null'}`,
          );
        }
        const problems = evaluate(observations, codeword);
        if (problems.length === 0) {
          return {
            ok: true,
            state: `trace ${traceId} matches the expected dsh-langfuse shape`,
            trace: observations,
          };
        }
        lastState = `trace ${traceId} incomplete: ${problems.join('; ')}`;
        console.log(`  not complete yet: ${problems.join('; ')}`);
      }
      if (traceIds.length === 0) {
        lastState = 'no trace with the codeword seen yet';
      }
    } catch (error) {
      console.log(`Langfuse poll failed: ${error.message}`);
      lastState = `poll error: ${error.message}`;
      // Fatal errors (e.g. a route that does not exist) abort the whole
      // verification now instead of timing out the deadline.
      if (error.fatal) return { ok: false, state: lastState };
      if (error.retryAfterMs) waitMs = error.retryAfterMs;
    }

    if (Date.now() > deadline) {
      return { ok: false, state: lastState };
    }
    await new Promise((resolve) =>
      setTimeout(resolve, Math.min(waitMs, Math.max(0, deadline - Date.now()))),
    );
  }
}

// In-process fake Langfuse endpoint for the secrets-free mode: the v5 SDK
// exports OTLP/HTTP JSON (application/json) — capture every span from
// POST /api/public/otel/v1/traces in memory; anything else 404s loudly.
export async function startFakeIngestion(captured) {
  const server = createServer((req, res) => {
    if (req.method !== 'POST' || !req.url?.startsWith('/api/public/otel/v1/traces')) {
      console.log(`::warning::unexpected ${req.method} ${req.url}`);
      res.writeHead(404).end();
      return;
    }
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => {
      const payload = JSON.parse(Buffer.concat(chunks).toString('utf8'));
      for (const resourceSpan of payload.resourceSpans ?? []) {
        for (const scopeSpan of resourceSpan.scopeSpans ?? []) {
          captured.push(...(scopeSpan.spans ?? []));
        }
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end('{}');
    });
  });
  server.unref();
  await new Promise((resolveListen) => server.listen(0, '127.0.0.1', resolveListen));
  return server;
}

export async function verifyLangfuseSession({
  baseUrl,
  publicKey,
  secretKey,
  sessionId,
  traceIds,
  release,
  tags,
}) {
  const response = await fetch(
    `${baseUrl.replace(/\/$/, '')}/api/public/sessions/${encodeURIComponent(sessionId)}`,
    {
      headers: {
        Authorization: `Basic ${Buffer.from(`${publicKey}:${secretKey}`).toString('base64')}`,
      },
      signal: AbortSignal.timeout(15_000),
    },
  );
  strictAssert.ok(response.ok, `Langfuse session read-back HTTP ${response.status}`);
  let session;
  try {
    session = JSON.parse(await response.text());
  } catch {
    throw new Error('Langfuse session read-back returned invalid JSON');
  }
  strictAssert.equal(session.id, sessionId);
  for (const id of traceIds) {
    const trace = session.traces?.find((trace) => trace.id === id);
    strictAssert.ok(trace, 'missing task trace in Langfuse session');
    strictAssert.equal(trace.sessionId, sessionId);
    strictAssert.equal(trace.environment, 'ci');
    strictAssert.equal(trace.release, release);
    strictAssert.deepEqual(new Set(trace.tags), new Set(tags));
  }
}

/**
 * Run one leg to green: { tag, name, prompt, evaluate, hook?, toolHooks?, cancelHook?, metadata? }. The marker file
 * `${codeword}.txt` is written into the workspace and its name is the
 * codeword the leg verifies on. Failures log `::error::` and exit non-zero.
 */
export async function runScenario(opts) {
  try {
    await scenarioMain(opts);
  } catch (error) {
    console.error(`::error::${error.message}`);
    process.exit(1);
  }
}

export function subagentPrompt(markerFile, workDir) {
  return `请调用 subagent 工具，委派一个子代理用 read 工具读取绝对路径 ${JSON.stringify(join(workDir, markerFile))} 并原样返回文件内容，然后立即结束。委派时须完整保留该路径，不要猜测或改写路径；不要搜索其他文件。你自己不要读取。`;
}

async function scenarioMain({
  tag,
  name,
  prompt,
  evaluate,
  hook = false,
  toolHooks = false,
  cancelHook = false,
  metadata = false,
  telemetryBackend,
  reasoning = false,
}) {
  const workDir = join(process.env.RUNNER_TEMP ?? tmpdir(), `dsh-langfuse-${tag}-e2e`);
  mkdirSync(workDir, { recursive: true });
  const dshHome = process.env.DSH_HOME ?? join(workDir, 'dsh-home');
  const dsh = process.env.DSH_CLI ?? 'dsh';

  const { DSH_INTEGRATION_BASE_URL, DSH_INTEGRATION_API_KEY, DSH_PKG_TARBALL } = process.env;
  requireEnv(['DSH_INTEGRATION_BASE_URL', 'DSH_INTEGRATION_API_KEY', 'DSH_PKG_TARBALL']);

  const publicKey = envOr(process.env.LANGFUSE_PUBLIC_KEY, '');
  const secretKey = envOr(process.env.LANGFUSE_SECRET_KEY, '');
  if (
    (hook || toolHooks || cancelHook || metadata || telemetryBackend === 'langfuse') &&
    telemetryBackend !== 'phoenix' &&
    (!publicKey || !secretKey)
  ) {
    throw new Error('hook/metadata E2E requires LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY');
  }
  // A half-configured pair is a misconfiguration — never silently fake it.
  if (Boolean(publicKey) !== Boolean(secretKey)) {
    console.log(
      '::warning::only one of LANGFUSE_PUBLIC_KEY / LANGFUSE_SECRET_KEY is set — running in fake mode',
    );
  }
  if (telemetryBackend === 'phoenix') {
    requireEnv(['PHOENIX_API_KEY', 'PHOENIX_COLLECTOR_ENDPOINT', 'PHOENIX_PROJECT_NAME']);
    process.env.OTEL_EXPORTER_OTLP_TRACES_COMPRESSION ??= 'gzip';
  }
  const realMode = telemetryBackend === 'phoenix' || Boolean(publicKey && secretKey);
  const baseUrl = envOr(process.env.LANGFUSE_BASE_URL, DEFAULT_BASE_URL);
  if (telemetryBackend === 'langfuse') {
    try {
      const response = await fetch(`${baseUrl.replace(/\/+$/, '')}/api/public/health`, {
        signal: AbortSignal.timeout(5000),
      });
      const { version } = await response.json();
      console.log(
        `Langfuse server version: ${typeof version === 'string' && /^[a-zA-Z0-9.+_-]{1,60}$/.test(version) ? version : 'not reported'}`,
      );
    } catch {
      console.log('Langfuse server version: not reported');
    }
  }
  console.log(`mode: ${realMode ? `real Langfuse (${baseUrl})` : 'fake OTLP endpoint'}`);

  // Fake mode only: the capture sink the assertions read from.
  const captured = [];
  let pluginConnection;
  if (realMode) {
    // YAML-double-quoted scalars are JSON-compatible — keys can't break the
    // patch. NEVER log the patch in this mode: it carries the real keys.
    pluginConnection = {
      publicKey: JSON.stringify(publicKey),
      secretKey: JSON.stringify(secretKey),
      baseUrl: JSON.stringify(baseUrl),
    };
  } else {
    const fakeServer = await startFakeIngestion(captured);
    const fakeUrl = `http://127.0.0.1:${fakeServer.address().port}`;
    console.log(`fake langfuse OTLP endpoint at ${fakeUrl}`);
    pluginConnection = { publicKey: 'pk-lf-ci', secretKey: 'sk-lf-ci', baseUrl: fakeUrl };
  }

  const dshHomeEnv = { DSH_HOME: dshHome };
  const runId = envOr(process.env.GITHUB_RUN_ID, 'local');
  const runAttempt = envOr(process.env.GITHUB_RUN_ATTEMPT, '1');

  // Install the packed bundle (idempotent — the workflow's Stage A already
  // did it once), then the Langfuse SDK v5 peer stack: the profile template
  // sets autoInstallPeers: false, so runtime peers are added explicitly —
  // including the OTEL api/exporter packages @langfuse/otel itself peers on.
  // The dsh-* peers ship with the profile itself.
  run(
    dsh,
    [
      'plugin',
      '--profile',
      'headless',
      'add',
      ...(process.env.DSH_TELEMETRY_CORE_TARBALL
        ? [resolve(process.env.DSH_TELEMETRY_CORE_TARBALL)]
        : []),
      resolve(DSH_PKG_TARBALL),
    ],
    {
      cwd: workDir,
      env: dshHomeEnv,
    },
  );
  run(
    dsh,
    [
      'plugin',
      '--profile',
      'headless',
      'add',
      ...(telemetryBackend
        ? ['@opentelemetry/resources@2.10.0']
        : [
            '@langfuse/tracing@5.10.1',
            '@langfuse/otel@5.10.1',
            '@opentelemetry/exporter-trace-otlp-http@0.221.0',
          ]),
      '@opentelemetry/sdk-trace-node@2.10.0',
      '@opentelemetry/api@1.9.1',
    ],
    { cwd: workDir, env: dshHomeEnv },
  );

  let hookPatch = '';
  if (hook) {
    const version = envOr(process.env.DSH_CLI_VERSION, '0.3.0-rc.4');
    run(
      dsh,
      [
        'plugin',
        '--profile',
        'headless',
        'add',
        `@deepseek-ai/dsh-hooks-codex@${version}`,
        `@deepseek-ai/dsh-hook-protocol@${version}`,
        `@deepseek-ai/dsh-shell@${version}`,
      ],
      { cwd: workDir, env: dshHomeEnv },
    );
    copyFileSync(new URL('./hook-script.mjs', import.meta.url), join(workDir, 'hook-script.mjs'));
    const hookConfigPath = join(workDir, 'hooks.json');
    writeFileSync(
      hookConfigPath,
      JSON.stringify({
        hooks: {
          UserPromptSubmit: [{ hooks: [{ type: 'command', command: 'node hook-script.mjs' }] }],
        },
      }),
    );
    hookPatch = `
- insert:
    - id: langfuse-hook-e2e
      name: '@deepseek-ai/dsh-hooks-codex'
      config:
        configPath: ${JSON.stringify(hookConfigPath)}
        model: ${JSON.stringify(EXPECTED_MODEL)}
`;
  }

  if (toolHooks || cancelHook || metadata) {
    const bridge = metadata
      ? 'metadata-context-bridge.mjs'
      : cancelHook
        ? 'cancel-hook-bridge.mjs'
        : 'tool-hook-bridge.mjs';
    const fixtureDir = join(dshHome, 'profiles', 'headless', `${tag}-fixture`);
    mkdirSync(fixtureDir, { recursive: true });
    // An anonymous manifest excludes the loose fixture from DeepSeek's package inventory.
    writeFileSync(join(fixtureDir, 'package.json'), JSON.stringify({ private: true }));
    for (const file of toolHooks ? [bridge, 'tool-hook-script.mjs'] : [bridge]) {
      copyFileSync(new URL(`./${file}`, import.meta.url), join(fixtureDir, file));
    }
    hookPatch = `
- insert:
    - id: langfuse-${tag}-e2e
      name: ${JSON.stringify(join(fixtureDir, bridge))}
`;
  }

  // Enable the plugin through the profile's user patch layer (an id-targeted
  // row replaces the bundle row's whole config). The agent-default-model row
  // pins the integration model; the llm-deepseek row turns thinking ON at max
  // effort. Any reasoning the provider returns must survive collection.
  // Caveat: reasoning enabled makes this gateway
  // stochastically garble or hang on tool calls (observed in CI) — the retry
  // loop absorbs it.
  const patchPath = join(dshHome, 'profiles', 'headless', 'cordis.patch.yml');
  writeFileSync(
    patchPath,
    `# dsh-langfuse integration scenario (${tag}): enable the plugin against ${realMode ? 'the real Langfuse' : 'the fake endpoint'}.
- id: ${telemetryBackend ? 'telemetry' : 'langfuse'}
  config:
    enabled: true
${telemetryBackend ? `    backend: ${telemetryBackend}\n` : ''}    publicKey: ${pluginConnection.publicKey}
    secretKey: ${pluginConnection.secretKey}
    baseUrl: ${pluginConnection.baseUrl}
    environment: ci
    release: ${JSON.stringify(integrationRevision())}
    tags: ${JSON.stringify(['ci', `scenario:${tag}`, `run:${runId}`, `attempt:${runAttempt}`])}
${metadata ? '    redactFields: ["password"]\n' : ''}
${
  reasoning
    ? `
- id: session-persistence-jsonl
  config:
    root: ${JSON.stringify(join(dshHome, 'sessions'))}
    compression: none
`
    : ''
}
- id: agent-default-model
  config:
    provider: deepseek-official
    model: ${EXPECTED_MODEL}

- id: llm-deepseek
  config:
    thinking: enabled
    reasoningEffort: max
    # Scenarios need only short answers; dsh's 256000 default is rejected by
    # smaller-cap models (glm-5.3-flash caps max_tokens at 131072).
    maxTokens: 16384
${hookPatch}
${modelPerformancePatch(dshHome)}
`,
  );
  if (!realMode) console.log(`--- ${patchPath} ---\n${readFileSync(patchPath, 'utf8')}`);
  // The patch carries the real keys in real mode — it must not outlive the
  // scenario (CI uploads artifacts from the runner; process 'exit' also
  // covers the throw paths).
  process.once('exit', () => rmSync(patchPath, { force: true }));

  // Marker FILE NAMES are the codewords: they flow into tool-span inputs and
  // generation IO, and are unique per leg × CI run so concurrent legs against
  // the same Langfuse project can't cross-match.
  const codeword = `ci-marker-${tag}-${runId}-${runAttempt}`;

  function runQuery(prompt) {
    console.log(`\n$ dsh --profile headless "${prompt}"`);
    return new Promise((resolveRun, rejectRun) => {
      let stdout = '';
      const child = spawn(dsh, ['--profile', 'headless', prompt], {
        cwd: workDir,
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
      child.stdout.on('data', (d) => {
        stdout += d;
        process.stdout.write(d);
      });
      child.stderr.on('data', (d) => process.stderr.write(d));
      child.on('error', rejectRun);
      const killer = setTimeout(() => child.kill('SIGKILL'), 8 * 60_000);
      child.on('close', (code) => {
        clearTimeout(killer);
        if (code !== 0) return rejectRun(new Error(`dsh headless exited ${code}`));
        if (!stdout.trim()) console.log('::warning::empty answer from dsh headless');
        resolveRun();
      });
    });
  }

  // deepseek-v4-flash through the gateway stochastically garbles tool calls
  // (observed in CI), so attempts retry. Fake mode gates on the captured
  // shapes via the same evaluator; real mode gates on the Langfuse read-back.
  const maxAttempts = realMode ? 2 : 3;
  const markerFile = `${codeword}.txt`;
  writeFileSync(join(workDir, markerFile), `${codeword}-content\n`);
  let state;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    console.log(`\n(${name} attempt ${attempt}/${maxAttempts})`);
    captured.length = 0;
    const runStartedAt = new Date(Date.now() - 1000).toISOString();
    await runQuery(prompt(markerFile, workDir));
    const source = reasoning ? readReasoningSource(dshHome, runStartedAt) : undefined;
    if (source) console.log(`Source reasoning: ${source.length} model stream(s)`);
    const evaluateRun = (observations, marker) => [
      ...evaluate(observations, marker),
      ...(source ? evaluateReasoning(observations, source) : []),
    ];
    let problems;
    if (realMode) {
      const result = await (telemetryBackend === 'phoenix'
        ? runPhoenixVerification
        : runVerification)({
        baseUrl,
        publicKey,
        secretKey,
        fromStartTime: runStartedAt,
        toStartTime: new Date().toISOString(),
        codeword,
        evaluate: evaluateRun,
      });
      if (result.ok) {
        state = result.state;
        break;
      }
      console.log(`::warning::${name} attempt ${attempt} did not verify: ${result.state}`);
    } else {
      problems = evaluateRun(capturedToObservations(captured), codeword);
      if (problems.length === 0) {
        state = 'captured shape matches';
        break;
      }
      console.log(`::warning::${name} attempt ${attempt} did not verify: ${problems.join('; ')}`);
    }
  }
  assert(state !== undefined, `${name}: attempts exhausted`);

  if (!realMode) {
    // Fake mode: the loop already proved the shape; the trace itself is the
    // one thing the evaluators (observation-scoped) don't cover. In v5 a
    // trace IS its root span: look for the `dsh-turn` root carrying the
    // correlating session.id attribute.
    const observations = capturedToObservations(captured);
    console.log(`\n--- captured ${observations.length} spans ---`);
    for (const o of observations) {
      console.log(
        ` ${o.type}:${o.name} parent=${o.parentObservationId ?? 'null'} end=${o.endTime ?? 'null'}`,
      );
    }
    const trace = observations.find(
      (o) => o.name === 'dsh-turn' && o.parentObservationId == null && o.sessionId,
    );
    assert(trace, 'no dsh-turn root span with a session id was exported');
  }

  console.log(`\nSCENARIO_OK (${name}: ${state})`);
}

/** Create, enter, and announce an in-memory DSH session for SDK wire checks. */
export async function createLiveSession(ctx, SessionId, meta) {
  const data = await ctx.sessionData.create(SessionId(randomUUID()), meta);
  const session = ctx.sessions.prepare(data, { mode: 'create' });
  ctx.sessions.enter(session);
  ctx.sessions.announce(session);
  return session;
}
