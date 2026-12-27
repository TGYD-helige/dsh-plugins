/** Real loop, A2A HTTP, and JSONL restart; only model responses are scripted. */
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { cp, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { Context } from '@deepseek-ai/cordis';
import AgentRegistry, { type Agent } from '@deepseek-ai/dsh-agent';
import AgentLoop from '@deepseek-ai/dsh-agent-loop';
import LlmRuntime from '@deepseek-ai/dsh-llm';
import { createUserMessage } from '@deepseek-ai/dsh-llm/message';
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted';
import * as JsonlSessionPersistence from '@deepseek-ai/dsh-session-persistence-jsonl';
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection';
import SessionStore from '@deepseek-ai/dsh-session-store';
import SystemPrompt from '@deepseek-ai/dsh-system-prompt';
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native';
import ToolRuntime, { defineTool } from '@deepseek-ai/dsh-tools';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { A2aBridge } from '../../../packages/dsh-a2a/src/bridge.js';
import { DshAgentExecutor } from '../../../packages/dsh-a2a/src/executor.js';
import { INBOX_EXTENSION, NativeInbox } from '../../../packages/dsh-a2a/src/inbox.js';
import * as A2aPlugin from '../../../packages/dsh-a2a/src/index.js';
import { startA2aServer } from '../../../packages/dsh-a2a/src/server.js';
import { FilesystemTaskStore } from '../../../packages/dsh-a2a/src/stores/filesystem.js';
import { MemoryTaskStore, SanitizedTaskStore } from '../../../packages/dsh-a2a/src/task-store.js';
import * as Langfuse from '../../../packages/dsh-langfuse/src/index.js';
import { freePort } from './lib/a2a-shared.mjs';
import { integrationRevision } from './lib/ci-shared.mjs';
import {
  capturedToObservations,
  runVerification,
  startFakeIngestion,
} from './lib/langfuse-shared.mjs';

const require = createRequire(new URL('../../../packages/dsh-a2a/package.json', import.meta.url));
const { Message, TaskState } = await import(pathToFileURL(require.resolve('@a2a-js/sdk')).href);
const { ServerCallContext } = await import(
  pathToFileURL(require.resolve('@a2a-js/sdk/server')).href
);

import { type GenerateOptions, LlmAdapter, type StreamChunk } from '@deepseek-ai/dsh-llm';

function textResponse(text: string): StreamChunk[] {
  return [
    { type: 'block-start', index: 0, blockType: 'text' },
    { type: 'text-delta', index: 0, text },
    { type: 'block-end', index: 0, block: { type: 'text', text } },
    { type: 'usage', usage: { inputTokens: 10, outputTokens: text.length } },
    { type: 'finish', reason: { kind: 'stop' } },
  ];
}
class MockAdapter extends LlmAdapter {
  requests: GenerateOptions[] = [];
  constructor(private script: Array<StreamChunk[] | 'hang' | (() => StreamChunk[])>) {
    super();
  }
  async resolveModel(provider: string, model: string) {
    return { provider, id: model, name: model };
  }
  async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.requests.push(options);
    const reply = this.script.shift();
    if (reply === 'hang') {
      await new Promise<void>((_, reject) => {
        const abort = () => reject(new Error('aborted'));
        if (options.signal?.aborted) abort();
        else options.signal?.addEventListener('abort', abort, { once: true });
      });
    } else {
      if (!reply) throw new Error('Script exhausted');
      for (const chunk of typeof reply === 'function' ? reply() : reply) {
        options.signal?.throwIfAborted();
        yield chunk;
      }
    }
  }
}
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const dispose of cleanups.splice(0).reverse()) await dispose();
});

async function boot(
  options: {
    root?: string;
    store?: SanitizedTaskStore;
    backend?: MemoryTaskStore;
    script?: Array<StreamChunk[] | 'hang' | (() => StreamChunk[])>;
    langfuseUrl?: string;
    langfuse?: Langfuse.LangfusePluginConfig;
    contextId?: string;
    protocols?: boolean;
    retainPending?: boolean;
    streamUpdateIntervalMs?: number;
  } = {},
) {
  const ctx = new Context();
  cleanups.push(() => ctx.fiber.dispose());
  for (const plugin of [
    LlmRuntime,
    SessionStore,
    PersistedSessionDataService,
    SessionProjectionRegistry,
    SystemPrompt,
    ToolRuntime,
    NativeToolRegistry,
    AgentRegistry,
  ])
    await ctx.plugin(plugin);
  if (options.root)
    await ctx.plugin(JsonlSessionPersistence, { root: options.root, compression: 'none' });
  await ctx.plugin(AgentLoop);
  if (options.langfuse || options.langfuseUrl)
    await ctx.plugin(
      Langfuse,
      options.langfuse ?? {
        enabled: true,
        publicKey: 'public-inbox-test',
        secretKey: 'secret-inbox-test',
        baseUrl: options.langfuseUrl,
        captureContent: false,
      },
    );
  const adapter = new MockAdapter(
    options.script ?? Array.from({ length: 8 }, () => textResponse('ok')),
  );
  ctx.llm.registerAdapter(['mock'], adapter);
  const bridge = new A2aBridge(ctx, {
    cwd: '/tmp',
    agentOptions: { provider: 'mock', model: 'mock' },
  });
  const backend = options.backend ?? new MemoryTaskStore();
  const store = options.store ?? new SanitizedTaskStore(backend);
  const inbox = new NativeInbox(ctx, bridge, store, options.retainPending);
  const server = await startA2aServer({
    inbox,
    extensions: [{ uri: INBOX_EXTENSION, description: '', required: false, params: undefined }],
    host: '127.0.0.1',
    port: 0,
    basePath: '/a2a',
    rest: options.protocols,
    grpc: { enabled: options.protocols ?? false, port: 0 },
    pushNotifications: options.protocols,
    card: { name: 'test', description: '', version: '1' },
    taskStore: store,
    executor: new DshAgentExecutor(bridge, undefined, options.streamUpdateIntervalMs),
    beforeMessage: (message, context) => inbox.beforeMessage(message, context),
    beforeTask: (taskId, context) => inbox.beforeTask(taskId, context),
    approvalGuard: (message) => bridge.reserveApprovalMessage(message),
  });
  inbox.server = server;
  cleanups.push(() => server.close());
  cleanups.push(() => bridge.dispose());
  const contextId = options.contextId ?? 'native-test';
  const rpc = async (method: string, params: unknown, extensions = false) =>
    (
      await fetch(`http://127.0.0.1:${server.port}/a2a/`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'A2A-Version': '1.0',
          ...(extensions ? { 'A2A-Extensions': INBOX_EXTENSION } : {}),
        },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
      })
    ).json();
  const send = async (
    id: string,
    controls: Record<string, unknown> = {},
    taskId?: string,
    text = id,
  ) => {
    const response = await rpc('SendMessage', {
      message: {
        messageId: id,
        role: 'ROLE_USER',
        contextId,
        taskId,
        parts: [{ text }],
        metadata: { [INBOX_EXTENSION]: controls },
      },
      configuration: { returnImmediately: true },
    });
    expect(response.error).toBeUndefined();
    return response.result.task;
  };
  const completed = async (id: string) => {
    await expect
      .poll(async () => (await rpc('GetTask', { id })).result.status.state, {
        timeout:
          options.langfuse && process.env.DSH_NATIVE_OWNERSHIP_LANGFUSE_LIVE === 'true'
            ? 15_000
            : 1_000,
      })
      .toBe('TASK_STATE_COMPLETED');
  };
  const history = async (id: string) =>
    (await rpc('GetTask', { id })).result.history.map((message) => message.parts[0].text);
  return { ctx, adapter, bridge, inbox, store, backend, server, rpc, send, completed, history };
}

describe('official protocol bindings', () => {
  it('bounds paged bytes while preserving an oversized individual A2A message', async () => {
    const f = await boot();
    for (let index = 0; index < 20; index++)
      await f.send(`large-page-${index}`, { wakeup: false }, undefined, 'x'.repeat(128 * 1024));
    const first = (await f.rpc('inbox/get', { contextId: 'native-test', pageSize: 100 })).result;
    expect(first.nextTurn.length).toBeLessThan(20);
    expect(
      Buffer.byteLength(JSON.stringify([...first.nextStep, ...first.nextTurn])),
    ).toBeLessThanOrEqual(1024 * 1024);
    expect(first.nextPageToken).not.toBe('');
    await f.rpc('inbox/clear', { contextId: 'native-test' });
    await f.send('oversize-single', { wakeup: false }, undefined, 'z'.repeat(2 * 1024 * 1024));
    await f.send('after-oversize', { wakeup: false });
    const oversized = (await f.rpc('inbox/get', { contextId: 'native-test' })).result;
    expect(oversized.nextTurn).toHaveLength(1);
    expect(oversized.nextTurn[0].message.parts[0].text.length).toBe(2 * 1024 * 1024);
    const next = (
      await f.rpc('inbox/get', { contextId: 'native-test', pageToken: oversized.nextPageToken })
    ).result;
    expect(next.nextTurn[0].message.messageId).toBe('after-oversize');
  });

  it('bounds inbox pages and mutation responses without decoding the entire pending queue', async () => {
    const f = await boot();
    for (let index = 0; index < 55; index++) await f.send(`page-${index}`, { wakeup: false });
    const agent = await f.inbox.resolve('native-test');
    for (const text of ['native-step-one', 'native-step-two'])
      agent.inbox.append(
        'next-step',
        createUserMessage({ content: [{ type: 'text', text }], source: { kind: 'user' } }),
      );
    const first = (await f.rpc('inbox/get', { contextId: 'native-test' })).result;
    expect(first.nextStep.length + first.nextTurn.length).toBe(50);
    expect(first.totalSize).toBe(57);
    const second = (
      await f.rpc('inbox/get', {
        contextId: 'native-test',
        pageToken: first.nextPageToken,
        pageSize: 4,
      })
    ).result;
    expect(second.nextStep).toEqual([]);
    expect(second.nextTurn).toHaveLength(4);
    const last = (
      await f.rpc('inbox/get', { contextId: 'native-test', pageToken: second.nextPageToken })
    ).result;
    expect(last.nextTurn).toHaveLength(3);
    expect(last.nextPageToken).toBe('');
    const ids = [...first.nextStep, ...first.nextTurn, ...second.nextTurn, ...last.nextTurn].map(
      (item) => item.id,
    );
    expect(ids).toEqual(
      [...agent.inbox.nextStep, ...agent.inbox.nextTurn].map((message) => message.id),
    );
    expect((await f.inbox.get('native-test')).nextTurn).toHaveLength(55);
    const before = agent.session.seq;
    const invalid = await f.rpc('inbox/remove', {
      contextId: 'native-test',
      id: ids.at(-1),
      pageSize: 0,
    });
    expect(invalid.error).toBeDefined();
    expect(agent.session.seq).toBe(before);
    const moved = await f.rpc('inbox/move', {
      contextId: 'native-test',
      id: ids.at(-1),
      index: 53,
      pageSize: 1,
    });
    expect(moved.result.nextStep).toHaveLength(1);
    expect(moved.result.nextTurn).toEqual([]);
    expect(moved.result.totalSize).toBe(57);
    expect(
      (await f.rpc('inbox/get', { contextId: 'native-test', pageToken: first.nextPageToken }))
        .error,
    ).toBeDefined();
  });

  it('cancels a borrowed A2A turn before awaiting shutdown without canceling later native work', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-borrowed-active-stop-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await boot({ root });
    const handle = await f.ctx.agents.create({
      sessionId: 'native-test',
      meta: { cwd: '/tmp' },
      agentOptions: { provider: 'mock', model: 'mock' },
    });
    await f.rpc('inbox/get', { contextId: 'native-test' });
    let releaseFirst!: () => void, releaseNative!: () => void, releaseStorage!: () => void;
    const firstGate = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    const nativeGate = new Promise<void>((resolve) => {
      releaseNative = resolve;
    });
    const storageGate = new Promise<void>((resolve) => {
      releaseStorage = resolve;
    });
    let firstSignal: AbortSignal | undefined, nativeSignal: AbortSignal | undefined;
    f.ctx.on('agent/request', async (detail, next) => {
      if (!firstSignal) {
        firstSignal = detail.signal;
        await firstGate;
      } else {
        nativeSignal = detail.signal;
        await nativeGate;
      }
      detail.signal.throwIfAborted();
      return next();
    });
    cleanups.push(async () => {
      releaseFirst();
      releaseNative();
      releaseStorage();
    });
    await f.send('active');
    await expect.poll(() => Boolean(firstSignal)).toBe(true);
    let blocked = false;
    const flush = f.ctx.sessionPersistence.flush.bind(f.ctx.sessionPersistence);
    const barrier = vi.spyOn(f.ctx.sessionPersistence, 'flush').mockImplementation(async () => {
      if (!blocked) {
        blocked = true;
        await storageGate;
      }
      await flush();
    });
    const stopping = f.inbox.shutdown();
    try {
      await expect.poll(() => blocked).toBe(true);
      expect(firstSignal!.aborted).toBe(true);
      releaseFirst();
      await handle.agent.whenIdle();
      handle.agent.followup(
        createUserMessage({
          content: [{ type: 'text', text: 'native during shutdown' }],
          source: { kind: 'user' },
        }),
      );
      await expect.poll(() => Boolean(nativeSignal)).toBe(true);
      releaseStorage();
      await stopping;
      expect(nativeSignal!.aborted).toBe(false);
      releaseNative();
      await handle.agent.whenIdle();
      expect(f.adapter.requests).toHaveLength(1);
    } finally {
      releaseFirst();
      releaseNative();
      releaseStorage();
      await stopping;
      barrier.mockRestore();
    }
  });

  it('retains late committed admissions without inserting them into a detached borrowed queue', async () => {
    const f = await boot({ retainPending: true });
    const handle = await f.ctx.agents.create({
      sessionId: 'native-test',
      meta: { cwd: '/tmp' },
      agentOptions: { provider: 'mock', model: 'mock' },
    });
    await f.rpc('inbox/get', { contextId: 'native-test' });
    const save = f.backend.save.bind(f.backend);
    let entered = false;
    let taskId = '';
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    cleanups.push(async () => {
      release();
    });
    vi.spyOn(f.backend, 'save').mockImplementation(async (task, context) => {
      if (!entered && task.history.some((message) => message.messageId === 'late-A2A')) {
        entered = true;
        taskId = task.id;
        await gate;
      }
      await save(task, context);
    });
    const sending = f.rpc('SendMessage', {
      message: {
        messageId: 'late-A2A',
        role: 'ROLE_USER',
        contextId: 'native-test',
        parts: [{ text: 'late borrowed input' }],
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
      },
      configuration: { returnImmediately: true },
    });
    await expect.poll(() => entered).toBe(true);
    const stopping = f.inbox.shutdown();
    release();
    await stopping;
    await f.bridge.dispose();
    await sending;
    expect(handle.agent.inbox.nextTurn).toEqual([]);
    const task = await f.store.load(taskId, new ServerCallContext());
    expect(task.metadata[`${INBOX_EXTENSION}#retained-inputs`]).toContain('late borrowed input');
    handle.agent.followup(
      createUserMessage({
        content: [{ type: 'text', text: 'native after stop' }],
        source: { kind: 'user' },
      }),
    );
    await handle.agent.whenIdle();
    expect(f.adapter.requests).toHaveLength(1);
  });

  it('retains owned input without leaving it executable on a borrowed native agent', async () => {
    const f = await boot({ retainPending: true });
    const handle = await f.ctx.agents.create({
      sessionId: 'native-test',
      meta: { cwd: '/tmp' },
      agentOptions: { provider: 'mock', model: 'mock' },
    });
    await f.rpc('inbox/get', { contextId: 'native-test' });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    cleanups.push(async () => {
      release();
    });
    let entered = false;
    f.ctx.on('agent/request', async (_detail, next) => {
      entered = true;
      await gate;
      return next();
    });
    handle.agent.followup(
      createUserMessage({
        content: [{ type: 'text', text: 'native turn' }],
        source: { kind: 'user' },
      }),
    );
    await expect.poll(() => entered).toBe(true);
    const queued = await f.send('retained A2A', { wakeup: false });
    await f.inbox.shutdown();
    await f.bridge.dispose();
    release();
    await handle.agent.whenIdle();
    expect(f.adapter.requests).toHaveLength(1);
    expect(handle.agent.inbox.nextTurn).toEqual([]);
    const retained = await f.store.load(queued.id, new ServerCallContext());
    expect(retained.status.state).toBe(TaskState.TASK_STATE_SUBMITTED);
    expect(retained.metadata[`${INBOX_EXTENSION}#retained-inputs`]).toContain('retained A2A');
  });

  it('observes an existing native agent without taking its lifecycle ownership', async () => {
    const f = await boot();
    const handle = await f.ctx.agents.create({
      sessionId: 'native-test',
      meta: { cwd: '/tmp' },
      agentOptions: { provider: 'mock', model: 'mock' },
    });
    const native = createUserMessage({
      content: [{ type: 'text', text: 'existing producer' }],
      source: { kind: 'user' },
    });
    handle.agent.inbox.append('next-turn', native);
    const snapshot = await f.rpc('inbox/get', { contextId: 'native-test' });
    expect(snapshot.error).toBeUndefined();
    expect(snapshot.result.nextTurn[0].id).toBe(native.id);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    cleanups.push(async () => {
      release();
    });
    f.ctx.on('agent/request', async (_detail, next) => {
      await gate;
      return next();
    });
    expect((await f.rpc('inbox/execute', { contextId: 'native-test' })).error).toBeUndefined();
    await f.inbox.shutdown();
    await f.bridge.dispose();
    expect(f.ctx.agents.get('native-test')).toBe(handle.agent);
    release();
    await handle.agent.whenIdle();
    expect(f.adapter.requests).toHaveLength(1);
    handle.agent.followup(
      createUserMessage({
        content: [{ type: 'text', text: 'after plugin stop' }],
        source: { kind: 'user' },
      }),
    );
    await handle.agent.whenIdle();
    expect(f.adapter.requests).toHaveLength(2);
  });

  it('does not interfere with native producers after reading their inbox', async () => {
    const f = await boot();
    expect((await f.rpc('inbox/get', { contextId: 'native-test' })).error).toBeUndefined();
    const agent = f.ctx.agents.get('native-test')!;
    const native = createUserMessage({
      content: [{ type: 'text', text: 'native producer' }],
      source: { kind: 'user' },
    });
    agent.send(native, 'next-turn', true);
    await agent.whenIdle();
    expect(f.adapter.requests).toHaveLength(1);
    const task = await f.send('A2A input');
    await f.completed(task.id);
    agent.followup(
      createUserMessage({
        content: [{ type: 'text', text: 'native again' }],
        source: { kind: 'user' },
      }),
    );
    await agent.whenIdle();
    expect(f.adapter.requests).toHaveLength(3);
    expect(
      agent.session
        .snapshotEvents()
        .filter((event) => event.type === 'user/message')
        .map((event) => event.data.content[0].text),
    ).toEqual(['native producer', 'A2A input', 'native again']);
  });

  it('keeps a claimed native input executable when another window executes again', async () => {
    const f = await boot();
    const agent = await f.inbox.resolve('native-test');
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    cleanups.push(async () => {
      release();
    });
    let entered = false;
    f.ctx.on('system-prompt/assemble', async (_assembly, _context, next) => {
      entered = true;
      await gate;
      return next();
    });
    const native = createUserMessage({
      content: [{ type: 'text', text: 'claimed' }],
      source: { kind: 'user' },
    });
    agent.inbox.append('next-turn', native);
    expect((await f.rpc('inbox/execute', { contextId: 'native-test' })).error).toBeUndefined();
    await expect.poll(() => entered).toBe(true);
    expect(agent.inbox.nextTurn).toEqual([]);
    expect((await f.rpc('inbox/execute', { contextId: 'native-test' })).error).toBeUndefined();
    release();
    await agent.whenIdle();
    expect(f.adapter.requests).toHaveLength(1);
  });

  it('preserves explicit native execution while a canceled driver drains', async () => {
    const f = await boot();
    let entered!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    cleanups.push(async () => {
      release();
    });
    let first = true;
    f.ctx.on('agent/request', async (detail, next) => {
      if (first) {
        first = false;
        entered();
        await new Promise<void>((resolve) => {
          if (detail.signal.aborted) resolve();
          else detail.signal.addEventListener('abort', () => resolve(), { once: true });
        });
        await gate;
        detail.signal.throwIfAborted();
      }
      return next();
    });
    const active = await f.send('active');
    await started;
    expect((await f.rpc('CancelTask', { id: active.id })).error).toBeUndefined();
    const agent = await f.inbox.resolve('native-test');
    const native = createUserMessage({
      content: [{ type: 'text', text: 'after cancellation' }],
      source: { kind: 'user' },
    });
    agent.inbox.append('next-turn', native);
    expect(
      (await f.rpc('inbox/execute', { contextId: 'native-test', id: native.id })).error,
    ).toBeUndefined();
    release();
    await agent.whenIdle();
    expect(f.adapter.requests).toHaveLength(1);
    expect(
      agent.session
        .snapshotEvents()
        .some((event) => event.type === 'user/message' && event.data.id === native.id),
    ).toBe(true);
  });

  it('wakes native work behind maintenance without rewriting the inbox', async () => {
    const f = await boot();
    const agent = await f.inbox.resolve('native-test');
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    cleanups.push(async () => {
      release();
    });
    const maintenance = agent.runMaintenance(() => gate);
    const native = createUserMessage({
      content: [{ type: 'text', text: 'after maintenance' }],
      source: { kind: 'user' },
    });
    agent.inbox.append('next-turn', native);
    const beforeWake = agent.session.seq;
    expect(
      (await f.rpc('inbox/execute', { contextId: 'native-test', id: native.id })).error,
    ).toBeUndefined();
    expect(agent.session.seq).toBe(beforeWake);
    expect(f.adapter.requests).toHaveLength(0);
    release();
    await maintenance;
    await agent.whenIdle();
    expect(f.adapter.requests).toHaveLength(1);
    expect(
      agent.session
        .snapshotEvents()
        .some((event) => event.type === 'user/message' && event.data.id === native.id),
    ).toBe(true);
  });

  it('executes native-only and mixed-producer inboxes in the selected order', async () => {
    const f = await boot();
    const agent = await f.inbox.resolve('native-test');
    const native = createUserMessage({
      content: [{ type: 'text', text: 'native-only' }],
      source: { kind: 'user' },
    });
    agent.inbox.append('next-turn', native);
    expect(
      (await f.rpc('inbox/execute', { contextId: 'native-test', id: native.id })).error,
    ).toBeUndefined();
    await agent.whenIdle();
    expect(f.adapter.requests).toHaveLength(1);
    const a = await f.send('a', { wakeup: false });
    const middle = createUserMessage({
      content: [{ type: 'text', text: 'native-middle' }],
      source: { kind: 'user' },
    });
    agent.inbox.append('next-turn', middle);
    const b = await f.send('b', { wakeup: false });
    const last = agent.inbox.nextTurn.at(-1)!;
    expect(
      (await f.rpc('inbox/execute', { contextId: 'native-test', id: last.id })).error,
    ).toBeUndefined();
    await agent.whenIdle();
    await f.completed(a.id);
    await f.completed(b.id);
    const messages = agent.session
      .snapshotEvents()
      .filter((event) => event.type === 'user/message');
    expect(messages.map((event) => event.data.content[0].text)).toEqual([
      'native-only',
      'b',
      'a',
      'native-middle',
    ]);
  });

  it('clears pending tasks without canceling active work', async () => {
    const f = await boot();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    cleanups.push(async () => {
      release();
    });
    f.ctx.on('agent/request', async (_detail, next) => {
      await gate;
      return next();
    });
    const active = await f.send('active');
    const queued = await f.send('queued', { wakeup: false });
    const cleared = await f.rpc('inbox/clear', { contextId: 'native-test' });
    expect(cleared.error).toBeUndefined();
    expect(cleared.result.nextTurn).toEqual([]);
    expect((await f.rpc('GetTask', { id: active.id })).result.status.state).toBe(
      'TASK_STATE_WORKING',
    );
    release();
    await f.completed(active.id);
    await expect
      .poll(async () => (await f.rpc('GetTask', { id: queued.id })).result.status.state)
      .toBe('TASK_STATE_CANCELED');
  });

  it('rejects malformed inbox edits and subscriptions without durability', async () => {
    const f = await boot();
    await f.send('queued', { wakeup: false });
    const snapshot = (await f.rpc('inbox/get', { contextId: 'native-test' })).result;
    const item = snapshot.nextTurn[0];
    for (const message of [
      { ...item.message, messageId: 'changed' },
      { ...item.message, parts: [] },
      { ...item.message, parts: [{ text: null }] },
      { ...item.message, role: 'ROLE_AGENT' },
    ]) {
      const edited = await f.rpc('inbox/update', {
        contextId: 'native-test',
        id: item.id,
        message,
      });
      expect(edited.error.code).toBe(-32602);
    }
    const subscription = await f.rpc('inbox/subscribe', { contextId: 'native-test' });
    expect(subscription.error).toBeDefined();
    expect((await f.rpc('inbox/get', { contextId: 'native-test' })).result).toEqual(snapshot);
  });

  it('notifies two inbox subscribers only after checkpoint and includes native consumption', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-inbox-events-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await boot({ root });
    const task = await f.send('queued', { wakeup: false });
    const agent = await f.inbox.resolve('native-test');
    const subscribe = async () => {
      const controller = new AbortController();
      const response = await fetch(`http://127.0.0.1:${f.server.port}/a2a/`, {
        method: 'POST',
        signal: controller.signal,
        headers: {
          'Content-Type': 'application/json',
          'A2A-Version': '1.0',
        },
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 7,
          method: 'inbox/subscribe',
          params: { contextId: 'native-test' },
        }),
      });
      expect(response.headers.get('content-type')).toContain('text/event-stream');
      expect(response.headers.get('a2a-extensions')).toBeNull();
      const events: Array<{ contextId: string; version: number }> = [];
      const reading = (async () => {
        let buffer = '';
        for await (const chunk of response.body!) {
          buffer += Buffer.from(chunk).toString();
          let boundary = buffer.indexOf('\n\n');
          while (boundary >= 0) {
            const frame = JSON.parse(buffer.slice(0, boundary).replace(/^data: /, ''));
            expect(frame.error).toBeUndefined();
            events.push(frame.result);
            buffer = buffer.slice(boundary + 2);
            boundary = buffer.indexOf('\n\n');
          }
        }
      })().catch((error) => {
        if (!controller.signal.aborted) throw error;
      });
      cleanups.push(async () => {
        controller.abort();
        await reading;
      });
      await expect.poll(() => events.length).toBeGreaterThan(0);
      return events;
    };
    const a = await subscribe();
    const b = await subscribe();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let checkpointEntered = false;
    let blocking = true;
    f.ctx.on('session/flush', async () => {
      if (!blocking) return;
      checkpointEntered = true;
      await gate;
    });
    const before = [a.length, b.length];
    const queued = agent.inbox.nextTurn[0];
    agent.inbox.replace(queued.id, { ...queued, content: [{ type: 'text', text: 'native edit' }] });
    const editedVersion = agent.session.seq - 1;
    await expect.poll(() => checkpointEntered).toBe(true);
    expect([a.length, b.length]).toEqual(before);
    blocking = false;
    release();
    await expect.poll(() => a.at(-1)?.version).toBeGreaterThanOrEqual(editedVersion);
    await expect.poll(() => b.at(-1)?.version).toBeGreaterThanOrEqual(editedVersion);
    const execution = await f.rpc('inbox/execute', { contextId: 'native-test' });
    expect(execution.error).toBeUndefined();
    await f.completed(task.id);
    const consumed = agent.session
      .snapshotEvents()
      .filter((event) => event.type === 'agent/inbox/spliced')
      .at(-1)!;
    await expect.poll(() => a.at(-1)?.version).toBeGreaterThanOrEqual(consumed.seq);
    await expect.poll(() => b.at(-1)?.version).toBeGreaterThanOrEqual(consumed.seq);
    expect((await f.rpc('inbox/get', { contextId: 'native-test' })).result.nextTurn).toEqual([]);
  });

  it('manages the native inbox without extension negotiation', async () => {
    const f = await boot();
    await f.send('parked-a', { wakeup: false });
    await f.send('parked-b', { wakeup: false });
    const get = await f.rpc('inbox/get', { contextId: 'native-test' });
    expect(get.error).toBeUndefined();
    expect(get.result.nextTurn.map((item: any) => item.message.messageId)).toEqual([
      'parked-a',
      'parked-b',
    ]);
    const negotiated = await f.rpc('inbox/get', { contextId: 'native-test' }, true);
    expect(negotiated.error).toBeUndefined();
    const legacy = await f.rpc('dsh/inbox/get', { contextId: 'native-test' });
    expect(legacy.error?.code).toBe(-32601);
    const [a, b] = get.result.nextTurn;
    let editHeaders: unknown;
    f.ctx.on('a2a/before-followup', (detail) => {
      editHeaders = detail.requestHeaders;
    });
    const updated = await f.rpc('inbox/update', {
      contextId: 'native-test',
      id: a.id,
      message: { ...a.message, parts: [{ text: 'edited input' }] },
    });
    expect(updated.error).toBeUndefined();
    expect(editHeaders).toMatchObject({ 'a2a-version': '1.0' });
    expect(editHeaders).not.toHaveProperty('a2a-extensions');
    expect(updated.result.nextTurn[0].message.parts).toEqual([{ text: 'edited input' }]);
    const moved = await f.rpc('inbox/move', { contextId: 'native-test', id: b.id, index: 0 });
    expect(moved.result.nextTurn.map((item: any) => item.id)).toEqual([b.id, a.id]);
    const stale = await f.rpc('inbox/move', { contextId: 'native-test', id: b.id, index: 9 });
    expect(stale.error).toBeDefined();
    const removed = await f.rpc('inbox/remove', { contextId: 'native-test', id: b.id });
    expect(removed.result.nextTurn.map((item: any) => item.id)).toEqual([a.id]);
    await expect
      .poll(async () => (await f.rpc('GetTask', { id: b.message.taskId })).result.status.state)
      .toBe('TASK_STATE_CANCELED');
    const executed = await f.rpc('inbox/execute', { contextId: 'native-test', id: a.id });
    expect(executed.error).toBeUndefined();
    await f.completed(a.message.taskId);
    expect(
      f.adapter.requests[0].messages.some((message: any) =>
        message.content?.some((block: any) => block.text === 'edited input'),
      ),
    ).toBe(true);
    await f.send('parked-c', { wakeup: false });
    const cleared = await f.rpc('inbox/clear', { contextId: 'native-test' });
    expect(cleared.result.nextTurn).toEqual([]);
  });

  it('executes real DSH turns over REST and gRPC with shared task state', async () => {
    const sdk = await import(pathToFileURL(require.resolve('@a2a-js/sdk')).href);
    const { A2AService } = await import(
      pathToFileURL(require.resolve('@a2a-js/sdk/server/grpc')).href
    );
    const grpc = await import(pathToFileURL(require.resolve('@grpc/grpc-js')).href);
    const f = await boot({
      protocols: true,
      script: [textResponse('rest-first'), textResponse('grpc-followup')],
    });
    const base = `http://127.0.0.1:${f.server.port}`;
    const sent = await fetch(`${base}/a2a/rest/message:send`, {
      method: 'POST',
      headers: { 'content-type': 'application/a2a+json', 'A2A-Version': '1.0' },
      body: JSON.stringify({
        message: {
          messageId: 'rest-entry',
          contextId: 'native-test',
          role: 'ROLE_USER',
          parts: [{ text: 'first' }],
        },
        configuration: { returnImmediately: true },
      }),
    });
    expect(sent.status).toBe(200);
    const { task } = await sent.json();
    await f.completed(task.id);
    const Client = grpc.makeGenericClientConstructor(A2AService, 'A2AService');
    const client = new Client(`127.0.0.1:${f.server.grpcPort}`, grpc.credentials.createInsecure());
    const metadata = new grpc.Metadata();
    metadata.set('a2a-version', '1.0');
    try {
      const loaded = await new Promise<any>((resolve, reject) =>
        client.getTask(
          sdk.GetTaskRequest.fromJSON({ id: task.id }),
          metadata,
          { deadline: Date.now() + 5000 },
          (error, value) => (error ? reject(error) : resolve(value)),
        ),
      );
      expect(loaded.status.state).toBe(TaskState.TASK_STATE_COMPLETED);
      const events: any[] = [];
      await new Promise<void>((resolve, reject) => {
        client
          .sendStreamingMessage(
            sdk.SendMessageRequest.fromJSON({
              message: {
                messageId: 'grpc-entry',
                contextId: 'native-test',
                role: 'ROLE_USER',
                parts: [{ text: 'second' }],
              },
            }),
            metadata,
            { deadline: Date.now() + 5000 },
          )
          .on('data', (event) => events.push(event))
          .on('end', resolve)
          .on('error', reject);
      });
      expect(events[0].payload.$case).toBe('task');
      expect(events.at(-1).payload.value.status.state).toBe(TaskState.TASK_STATE_COMPLETED);
      const final = await f.rpc('GetTask', { id: events[0].payload.value.id });
      expect(JSON.stringify(final.result.history)).toContain('grpc-followup');
      const listing = await (
        await fetch(`${base}/a2a/rest/tasks?contextId=native-test`, {
          headers: { 'A2A-Version': '1.0' },
        })
      ).json();
      expect(listing.tasks.map((item) => item.id)).toEqual(
        expect.arrayContaining([task.id, events[0].payload.value.id]),
      );
      expect(f.adapter.requests).toHaveLength(2);
      const agent = await f.inbox.resolve('native-test');
      const log = JSON.stringify(agent.session.snapshotEvents());
      expect(log).toContain('rest-first');
      expect(log).toContain('grpc-followup');
    } finally {
      client.close();
    }
  });

  it('delivers authenticated official push callbacks from a real DSH turn', async () => {
    const received: Array<{ body: any; authorization: string | undefined }> = [];
    const receiver = createServer(async (request, response) => {
      const chunks: Buffer[] = [];
      for await (const chunk of request) chunks.push(Buffer.from(chunk));
      received.push({
        body: JSON.parse(Buffer.concat(chunks).toString()),
        authorization: request.headers.authorization,
      });
      response.writeHead(204).end();
    });
    receiver.listen(0, '127.0.0.1');
    await once(receiver, 'listening');
    cleanups.push(async () => {
      receiver.closeAllConnections();
      await new Promise<void>((resolve) => receiver.close(() => resolve()));
    });
    const f = await boot({ protocols: true, script: [textResponse('push-completed')] });
    const sent = await f.rpc('SendMessage', {
      message: {
        messageId: 'push-entry',
        contextId: 'native-test',
        role: 'ROLE_USER',
        parts: [{ text: 'run' }],
      },
      configuration: {
        returnImmediately: true,
        taskPushNotificationConfig: {
          url: `http://127.0.0.1:${receiver.address().port}/callback`,
          authentication: { scheme: 'Bearer', credentials: 'integration-callback' },
        },
      },
    });
    expect(sent.error).toBeUndefined();
    const id = sent.result.task.id;
    await f.completed(id);
    await expect
      .poll(() =>
        received.some(
          ({ body }) =>
            body.statusUpdate?.taskId === id &&
            body.statusUpdate.status.state === 'TASK_STATE_COMPLETED',
        ),
      )
      .toBe(true);
    expect(received.every((event) => event.authorization === 'Bearer integration-callback')).toBe(
      true,
    );
    const saved = await f.rpc('GetTask', { id });
    expect(JSON.stringify(saved.result.history)).toContain('push-completed');
  });
});

it('removes failed admission input from the official queue after a flush error', async () => {
  const f = await boot();
  const agent = await f.inbox.resolve('native-test');
  let failFlush = true;
  f.ctx.on('session/flush', () => {
    if (failFlush && agent.inbox.nextTurn.length) {
      failFlush = false;
      throw new Error('admission checkpoint failed');
    }
  });
  const task = await f.send('failed-admission', { wakeup: false });
  await expect
    .poll(async () => (await f.rpc('GetTask', { id: task.id })).result.status.state)
    .toBe('TASK_STATE_FAILED');
  expect(agent.inbox.nextTurn).toHaveLength(0);
  const next = await f.send('next');
  await f.completed(next.id);
  expect(f.adapter.requests).toHaveLength(1);
  expect(JSON.stringify(f.adapter.requests[0])).not.toContain('failed-admission');
});

it('uses the official published DSH queue without a capability patch', async () => {
  const f = await boot();
  const first = await f.send('first');
  await f.completed(first.id);
  expect(f.adapter.requests).toHaveLength(1);
});

it.each([true, false])(
  'records steering in the active turn while ordinary input waits with captureContent=%s',
  async (captureContent) => {
    const captured: unknown[] = [];
    const collector = await startFakeIngestion(captured);
    cleanups.push(
      () =>
        new Promise<void>((resolve, reject) =>
          collector.close((error) => (error ? reject(error) : resolve())),
        ),
    );
    const f = await boot({
      langfuse: {
        enabled: true,
        publicKey: 'public-inbox-test',
        secretKey: 'secret-inbox-test',
        baseUrl: `http://127.0.0.1:${collector.address().port}`,
        captureContent,
      },
    });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    f.ctx.on('agent/request', async (detail, next) => {
      if (detail.turn === 1 && detail.step === 1) await gate;
      return next();
    });
    const first = await f.send('first');
    const agent = await f.inbox.resolve('native-test');
    await expect.poll(() => agent.status).toBe('running');
    const ordinary = await f.send('later');
    const steeringText = 'Do not publish; only build and test';
    try {
      await f.send('steer', { target: 'next-step' }, first.id, steeringText);
    } finally {
      release();
    }
    await agent.whenIdle();
    await f.completed(first.id);
    await f.completed(ordinary.id);
    const seen: Array<[number, number, string]> = [];
    let turn = 0,
      step = 0;
    for (const event of agent.session.snapshotEvents()) {
      if (event.type === 'step/start') {
        turn = event.data.turn;
        step = event.data.step;
      }
      if (event.type === 'user/message') seen.push([turn, step, event.data.content[0].text]);
    }
    expect(seen).toEqual([
      [1, 1, 'first'],
      [1, 2, steeringText],
      [2, 1, 'later'],
    ]);
    await f.ctx.parallel('session/flush', agent.session);
    const observations = capturedToObservations(captured);
    const roots = observations.filter((observation) => observation.name === 'a2a-task');
    expect(roots).toHaveLength(2);
    expect(observations.some((observation) => observation.name === 'inbox:wait')).toBe(false);
    const steering = observations.find((observation) => observation.name === 'inbox:steering');
    expect(steering.metadata).toMatchObject({
      taskId: first.id,
      messageId: 'steer',
      target: 'next-step',
      turn: '1',
      step: '2',
    });
    const turnSpan = observations.find(
      (observation) =>
        observation.name === 'agent:turn' && observation.metadata.taskId === first.id,
    );
    expect(turnSpan.parentObservationId).toBe(
      roots.find((root) => root.metadata.taskId === first.id).id,
    );
    expect(steering.parentObservationId).toBe(turnSpan.id);
    expect(steering.input).toBe(captureContent ? steeringText : undefined);
    expect(Number(steering.metadata.waitMs)).toBeGreaterThanOrEqual(0);
    if (!captureContent) expect(JSON.stringify(captured)).not.toContain(steeringText);
  },
);

it('inserts queued tasks during an active turn without consuming or duplicating them', async () => {
  const f = await boot();
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let firstRequest = false;
  f.ctx.on('agent/request', async (detail, next) => {
    if (detail.turn === 1 && detail.step === 1) {
      firstRequest = true;
      await gate;
    }
    return next();
  });
  const order: string[] = [];
  f.ctx.on('a2a/before-step', (detail) => {
    order.push(detail.a2aMessage.messageId);
  });
  try {
    const active = await f.send('active');
    await expect.poll(() => firstRequest).toBe(true);
    const queued = [await f.send('queued-one'), await f.send('queued-two')];
    const agent = await f.inbox.resolve('native-test');
    expect(new Set([active.id, ...queued.map((task) => task.id)]).size).toBe(3);
    for (const task of queued) {
      expect((await f.rpc('GetTask', { id: task.id })).result.status.state).toBe(
        'TASK_STATE_SUBMITTED',
      );
    }
    const nativeIds = agent.inbox.nextTurn.map((message) => message.id);
    expect(nativeIds).toHaveLength(2);
    expect(order).toEqual(['active']);
    expect(
      agent.session
        .snapshotEvents()
        .filter((e) => e.type === 'user/message' && e.data.content[0].text.startsWith('queued-')),
    ).toEqual([]);
    release();
    await agent.whenIdle();
    for (const task of [active, ...queued]) await f.completed(task.id);
    expect(order).toEqual(['active', 'queued-one', 'queued-two']);
    const committed = agent.session.snapshotEvents().filter((e) => e.type === 'user/message');
    expect(committed.map((e) => e.data.content[0].text)).toEqual([
      'active',
      'queued-one',
      'queued-two',
    ]);
    expect(committed.slice(1).map((e) => e.data.id)).toEqual(nativeIds);
    expect(new Set(committed.map((e) => e.data.id)).size).toBe(3);
    expect(agent.inbox.nextTurn).toHaveLength(0);
    expect(f.adapter.requests).toHaveLength(3);
  } finally {
    release();
  }
});

it('streams committed steering between replies while parked inputs retain FIFO ownership', async () => {
  const f = await boot({
    script: [
      textResponse('before'),
      textResponse('after'),
      textResponse('later-one'),
      textResponse('later-two'),
    ],
  });
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  cleanups.push(async () => {
    release();
  });
  f.ctx.on('agent/request', async (detail, next) => {
    if (detail.turn === 1 && detail.step === 1) await gate;
    return next();
  });
  const active = await f.send('active');
  const agent = await f.inbox.resolve('native-test');
  const response = await fetch(`http://127.0.0.1:${f.server.port}/a2a/`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: 10,
      method: 'tasks/resubscribe',
      params: { id: active.id },
    }),
  });
  const stream = response.text();
  const later = [
    await f.send('later-one', { wakeup: false }),
    await f.send('later-two', { wakeup: false }),
  ];
  const queuedStreams = await Promise.all(
    later.map((task) =>
      fetch(`http://127.0.0.1:${f.server.port}/a2a/`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 11,
          method: 'tasks/resubscribe',
          params: { id: task.id },
        }),
      }),
    ),
  );
  const queuedResults = queuedStreams.map((response) => response.text());
  const parts = [{ text: 'steered input' }, { data: { visible: 'original payload' } }];
  const steering = await f.rpc('SendMessage', {
    message: {
      messageId: 'steer',
      role: 'ROLE_USER',
      contextId: 'native-test',
      taskId: active.id,
      parts,
      metadata: { [INBOX_EXTENSION]: { target: 'next-step' } },
    },
    configuration: { returnImmediately: true },
  });
  expect(steering.error).toBeUndefined();
  const pendingTask = (await f.rpc('GetTask', { id: active.id })).result;
  expect(
    pendingTask.history.find((message) => message.messageId === 'steer').metadata?.dshAgent
      ?.inboxPending,
  ).toBe(true);
  const attached = await fetch(`http://127.0.0.1:${f.server.port}/a2a/`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: 13,
      method: 'tasks/resubscribe',
      params: { id: active.id },
    }),
  });
  const attachedResult = attached.text();

  const duplicate = await f.rpc('SendMessage', {
    message: {
      messageId: 'steer',
      role: 'ROLE_USER',
      contextId: 'native-test',
      taskId: active.id,
      parts,
      metadata: { [INBOX_EXTENSION]: { target: 'next-step' } },
    },
    configuration: { returnImmediately: true },
  });
  expect(duplicate.error).toBeUndefined();
  expect(duplicate.result.task.id).toBe(active.id);
  expect(
    agent.session
      .snapshotEvents()
      .filter((event) => event.type === 'user/message')
      .map((event) =>
        event.data.source.kind === 'a2a' ? JSON.parse(event.data.source.message).messageId : '',
      ),
  ).toEqual([]);
  release();
  await agent.whenIdle();
  for (const task of [active, ...later]) await f.completed(task.id);
  const frames = (await stream)
    .split('\n\n')
    .filter((frame) => frame.startsWith('data: '))
    .map((frame) => JSON.parse(frame.slice(6)).result);
  const messages = frames
    .filter(
      (event) =>
        event.kind === 'status-update' && event.status.state === 'working' && event.status.message,
    )
    .map((event) => event.status.message);
  expect(messages.map((message) => [message.role, message.parts[0].text])).toEqual([
    ['user', 'active'],
    ['agent', 'before'],
    ['user', 'steered input'],
    ['agent', 'after'],
  ]);
  expect(messages[2]).toMatchObject({
    messageId: 'steer',
    taskId: active.id,
    contextId: 'native-test',
    parts: [
      { kind: 'text', text: 'steered input' },
      { kind: 'data', data: { visible: 'original payload' } },
    ],
  });
  expect(
    agent.session
      .snapshotEvents()
      .filter((event) => event.type === 'user/message' && event.data.source.kind === 'a2a')
      .map((event) => JSON.parse(event.data.source.message).messageId),
  ).toEqual(['active', 'steer', 'later-one', 'later-two']);
  for (const [index, wire] of (await Promise.all(queuedResults)).entries()) {
    const updates = wire
      .split('\n\n')
      .filter((frame) => frame.startsWith('data: '))
      .map((frame) => JSON.parse(frame.slice(6)).result)
      .filter(
        (event) =>
          event.kind === 'status-update' &&
          event.status.state === 'working' &&
          event.status.message,
      );
    expect(
      updates.map((event) => [event.status.message.role, event.status.message.parts[0].text]),
    ).toEqual([
      ['user', `later-${index === 0 ? 'one' : 'two'}`],
      ['agent', `later-${index === 0 ? 'one' : 'two'}`],
    ]);
  }
  const recovered = (await f.rpc('GetTask', { id: active.id })).result;
  expect(recovered.history.filter((message) => message.messageId === 'steer')).toHaveLength(1);
  expect(recovered.history.map((message) => [message.role, message.parts[0]?.text])).toEqual([
    ['ROLE_USER', 'active'],
    ['ROLE_AGENT', 'before'],
    ['ROLE_USER', 'steered input'],
    ['ROLE_AGENT', 'after'],
  ]);
  expect(recovered.status.message.parts[0].text).toBe('after');
  expect(recovered.history.find((message) => message.messageId === 'steer')).toMatchObject({
    parts,
  });
  expect(
    recovered.history.find((message) => message.messageId === 'steer').metadata?.dshAgent
      ?.inboxPending,
  ).toBeUndefined();
  const reconnectFrames = (await attachedResult)
    .split('\n\n')
    .filter((frame) => frame.startsWith('data: '))
    .map((frame) => JSON.parse(frame.slice(6)).result);
  expect(
    reconnectFrames
      .find((event) => event.kind === 'task')
      .history.find((message) => message.messageId === 'steer').metadata?.dshAgent?.inboxPending,
  ).toBe(true);
  expect(
    reconnectFrames.filter(
      (event) => event.kind === 'status-update' && event.status.message?.messageId === 'steer',
    ),
  ).toHaveLength(1);
});

it('persists completion when a legacy streaming send disconnects', async () => {
  const f = await boot();
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  f.ctx.on('a2a/before-step', () => gate);
  const abort = new AbortController();
  try {
    const response = await fetch(`http://127.0.0.1:${f.server.port}/a2a/`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      signal: abort.signal,
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 9,
        method: 'message/stream',
        params: {
          message: {
            kind: 'message',
            messageId: 'legacy-disconnect',
            contextId: 'native-test',
            role: 'user',
            parts: [{ kind: 'text', text: 'one' }],
          },
        },
      }),
    });
    const reader = response.body!.getReader();
    const first = await reader.read();
    const anchor = new TextDecoder()
      .decode(first.value)
      .split('\n\n')
      .filter((frame) => frame.startsWith('data: '))
      .map((frame) => JSON.parse(frame.slice(6)).result)
      .find((event) => event.kind === 'task');
    expect(anchor).toBeDefined();
    abort.abort();
    await reader.cancel().catch(() => {});
    await f.rpc('GetTask', { id: anchor.id });
    release();
    await (await f.inbox.resolve('native-test')).whenIdle();
    await f.completed(anchor.id);
  } finally {
    abort.abort();
    release();
  }
});

it.each([false, true])(
  'distinguishes Langfuse resource-limit 422 from malformed queries (%s)',
  async (resourceLimit) => {
    let reads = 0;
    const server = createServer((request, response) => {
      const url = new URL(request.url!, 'http://localhost');
      if (url.pathname.includes('/v2/')) {
        response.writeHead(404).end();
        return;
      }
      reads++;
      if (reads === 1 || !resourceLimit) {
        response.writeHead(422, { 'content-type': 'application/json' }).end(
          JSON.stringify({
            message: resourceLimit
              ? 'Your query could not be completed. Please narrow your request by adding more specific filters (e.g., a shorter date range).'
              : 'Invalid query: unknown observation type',
          }),
        );
        return;
      }
      response.setHeader('content-type', 'application/json');
      response.end(
        JSON.stringify({
          data: [{ id: 'obs', traceId: 'trace', name: 'run-specific-root', input: 'marker' }],
          meta: { totalPages: 1 },
        }),
      );
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const realTimeout = globalThis.setTimeout;
    const timer = vi
      .spyOn(globalThis, 'setTimeout')
      .mockImplementation((handler, ms, ...args) =>
        realTimeout(handler, ms === 15_000 ? 0 : ms, ...args),
      );
    try {
      const result = await runVerification({
        baseUrl: `http://127.0.0.1:${server.address().port}`,
        publicKey: 'fixture',
        secretKey: 'fixture',
        fromStartTime: new Date(Date.now() - 60_000).toISOString(),
        codeword: 'marker',
        observationName: 'run-specific-root',
        evaluate: () => [],
      });
      expect(result.ok).toBe(resourceLimit);
      expect(reads).toBe(resourceLimit ? 3 : 1);
    } finally {
      timer.mockRestore();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  },
);

it('rediscovers late inbox traces and filters admissions through the Langfuse read-back API', async () => {
  const queries: URLSearchParams[] = [];
  const maxRangeMs = 5 * 60 * 1000;
  let discovered = false;
  const server = createServer((request, response) => {
    const query = new URL(request.url!, 'http://localhost').searchParams;
    queries.push(query);
    const from = Date.parse(query.get('fromStartTime') ?? '');
    const to = Date.parse(query.get('toStartTime') ?? '');
    const name = query.get('name');
    if (
      !Number.isFinite(from) ||
      !Number.isFinite(to) ||
      to <= from ||
      to - from > maxRangeMs ||
      to > Date.now() ||
      query.get('limit') !== '50' ||
      (name?.startsWith('inbox:') && query.get('type') !== 'SPAN')
    ) {
      response.writeHead(422, { 'content-type': 'application/json' }).end(
        JSON.stringify({
          message:
            'Your query could not be completed. Please narrow your request by adding more specific filters (e.g., a shorter date range).',
        }),
      );
      return;
    }
    const observationName = name ?? 'llm-call';
    const traceId = query.get('traceId') ?? (discovered ? 'trace' : 'later-turn');
    if (!query.has('traceId')) discovered = true;
    response.writeHead(200, { 'content-type': 'application/json' }).end(
      JSON.stringify({
        data: [
          {
            id: 'observation',
            traceId,
            name: observationName,
            metadata: { messageId: 'inbox-api-marker' },
          },
        ],
        meta: { totalPages: 1 },
      }),
    );
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  cleanups.push(
    () =>
      new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      ),
  );
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  for (const observationName of [undefined, 'inbox:admitted']) {
    const result = await runVerification({
      baseUrl,
      publicKey: 'test-public',
      secretKey: 'test-secret',
      fromStartTime: new Date(0).toISOString(),
      toStartTime: new Date().toISOString(),
      codeword: 'inbox-api-marker',
      model: 'mock',
      observationName,
      evaluate: (observations) =>
        observations.length === 1 && observations[0].traceId === 'trace'
          ? []
          : ['waiting for the original turn'],
    });
    expect(result.ok, result.state).toBe(true);
  }
  expect(JSON.parse(queries[0].get('filter')!).find((item) => item.column === 'model').value).toBe(
    'mock',
  );
  expect(queries[0].get('type')).toBe('GENERATION');
  expect(
    queries.filter((query) =>
      JSON.parse(query.get('filter') ?? '[]').some(
        (item) => item.column === 'model' && item.value === 'mock',
      ),
    ),
  ).toHaveLength(2);
  const admission = queries.find((query) => query.get('name') === 'inbox:admitted');
  expect(admission?.has('model')).toBe(false);
  expect(admission?.get('type')).toBe('SPAN');
  for (const query of queries) {
    const from = Date.parse(query.get('fromStartTime')!);
    const to = Date.parse(query.get('toStartTime')!);
    expect(to - from).toBeLessThanOrEqual(maxRangeMs);
    expect(to).toBeLessThanOrEqual(Date.now());
    expect(query.get('limit')).toBe('50');
  }
}, 25_000);

it('drains parked official inbox input on a real waking send in FIFO order', async () => {
  const f = await boot();
  const first = await f.send('one', { wakeup: false });
  const second = await f.send('two', { wakeup: false });
  const agent = await f.inbox.resolve('native-test');
  expect(f.adapter.requests).toHaveLength(0);
  const ids = agent.inbox.nextTurn.map((message) => message.id);
  const third = await f.send('three');
  for (const task of [first, second, third]) await f.completed(task.id);
  const messages = agent.session.snapshotEvents().filter((event) => event.type === 'user/message');
  expect(messages.map((event) => event.data.content[0].text)).toEqual(['one', 'two', 'three']);
  expect(messages.slice(0, 2).map((event) => event.data.id)).toEqual(ids);
  const insertions = agent.session
    .snapshotEvents()
    .filter((event) => event.type === 'agent/inbox/spliced')
    .flatMap((event) => event.data.inserted.map((message) => message.id));
  expect(insertions).toEqual(messages.map((event) => event.data.id));
});

function retryFirstStop(ctx: Context, wait?: Promise<void>) {
  ctx.once('agent/request-finish', async ({ reason }, next) => {
    if (reason.kind !== 'stop') return next();
    if (wait) await wait;
    return { kind: 'retry' as const };
  });
}

function discardedResponse(): StreamChunk[] {
  return [
    { type: 'block-start', index: 1, blockType: 'reasoning' },
    { type: 'reasoning-delta', index: 1, text: 'discarded thought' },
    { type: 'block-end', index: 1, block: { type: 'reasoning', text: 'discarded thought' } },
    ...textResponse('discarded'),
  ];
}

it('keeps only the accepted answer when request-finish retries a successful attempt', async () => {
  const f = await boot({ script: [discardedResponse(), textResponse('accepted')] });
  retryFirstStop(f.ctx);
  const response = await f.rpc('SendMessage', {
    message: {
      messageId: 'retry-success',
      contextId: 'native-test',
      role: 'ROLE_USER',
      parts: [{ text: 'question' }],
    },
  });
  const task = response.result.task;
  expect(f.adapter.requests).toHaveLength(2);
  for (const result of [task, (await f.rpc('GetTask', { id: task.id })).result]) {
    expect(result.status.message.parts[0].text).toBe('accepted');
    expect(result.history.map((message) => [message.role, message.parts[0].text])).toEqual([
      ['ROLE_USER', 'question'],
      ['ROLE_AGENT', 'accepted'],
    ]);
  }
});

function retryGate() {
  let resolve!: () => void;
  const promise = new Promise<void>((release) => {
    resolve = release;
  });
  return { promise, resolve };
}

async function pauseRetry(f: Awaited<ReturnType<typeof boot>>, expected = ['first', 'discarded']) {
  const retry = retryGate();
  const writing = retryGate();
  const release = retryGate();
  cleanups.push(async () => {
    retry.resolve();
    release.resolve();
  });
  retryFirstStop(f.ctx, retry.promise);
  const { id } = await f.send('first');
  await expect.poll(() => f.history(id)).toEqual(expected);
  return { id, retry, writing, release };
}

async function pauseRetraction(f: Awaited<ReturnType<typeof boot>>) {
  const { id, retry, writing, release } = await pauseRetry(f);
  await f.send('second', {}, id);
  const save = f.store.save.bind(f.store);
  const correction = vi.spyOn(f.store, 'save').mockImplementationOnce(async (task, context) => {
    writing.resolve();
    await release.promise;
    await save(task, context);
  });
  retry.resolve();
  await writing.promise;
  expect(correction.mock.calls[0][0].status?.message?.parts[0].content).toMatchObject({
    value: { kind: 'attempt-discarded' },
  });
  return { id, release };
}

it('never writes a discarded draft when a retry starts during the follow-up history read', async () => {
  const f = await boot({ script: [textResponse('discarded'), 'hang'] });
  const { id, retry } = await pauseRetry(f);
  const load = f.store.load.bind(f.store);
  vi.spyOn(f.store, 'load').mockImplementationOnce((...args) => {
    const snapshot = load(...args);
    retry.resolve();
    return snapshot;
  });
  const writes = vi.spyOn(f.backend, 'save');
  await f.inbox.enqueue(
    id,
    Message.fromJSON({ messageId: 'second', role: 'ROLE_USER', parts: [{ text: 'second' }] }),
  );
  expect(
    writes.mock.calls.map(([task]) => task.history.map((m) => m.parts[0].content?.value)),
  ).toEqual([['first', 'second']]);
  await f.inbox.cancel(id);
});

it.each(['retrying', 'next turn'])(
  'waits for a queued retraction before checkpointing another HTTP follow-up (%s)',
  async (phase) => {
    const f = await boot({
      script: [
        textResponse('discarded'),
        phase === 'retrying' ? 'hang' : textResponse('accepted'),
        'hang',
      ],
    });
    const { id, release } = await pauseRetraction(f);
    await expect.poll(() => f.adapter.requests.length).toBe(phase === 'retrying' ? 2 : 3);
    const history = async () => {
      const task = await f.backend.load(id, new ServerCallContext());
      return task?.history.map((message) => message.parts[0].content?.value);
    };
    const drain = vi.spyOn(f.server, 'drainCorrections');
    const followUp = f.send('third', {}, id);
    await expect.poll(() => drain.mock.calls.length).toBe(1);
    expect(await history()).toEqual(['first', 'second']);
    release.resolve();
    await followUp;
    const expected =
      phase === 'retrying'
        ? ['first', 'second', 'third']
        : ['first', 'accepted', 'second', 'third'];
    expect(await f.history(id)).toEqual(expected);
    expect(await history()).toEqual(expected);
    await f.inbox.cancel(id);
    expect((await history())?.slice(0, expected.length)).toEqual(expected);
  },
);

it('cancels an admission waiting on a queued retraction', async () => {
  const f = await boot({ script: [textResponse('discarded'), 'hang'] });
  const { id, release } = await pauseRetraction(f);
  const drain = vi.spyOn(f.server, 'drainCorrections');
  const followUp = f.inbox.enqueue(
    id,
    Message.fromJSON({ messageId: 'third', role: 'ROLE_USER', parts: [{ text: 'third' }] }),
  );
  await expect.poll(() => drain.mock.calls.length).toBe(1);
  await Promise.all([
    expect(followUp).rejects.toThrow('admission interrupted'),
    f.inbox.cancel(id),
  ]);
  release.resolve();
  const task = await f.backend.load(id, new ServerCallContext());
  expect(task?.history.map((message) => message.parts[0].content?.value)).toEqual([
    'first',
    'second',
  ]);
});

it('persists the SDK failure fallback when saving a completed task fails', async () => {
  const f = await boot();
  const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
  cleanups.push(async () => errors.mockRestore());
  const save = f.backend.save.bind(f.backend);
  vi.spyOn(f.backend, 'save').mockImplementation(async (task, context) => {
    if (task.status?.state === TaskState.TASK_STATE_COMPLETED)
      throw new Error('completion write failed');
    await save(task, context);
  });

  const { id } = await f.send('first');
  await expect
    .poll(async () => (await f.rpc('GetTask', { id })).result.status.state)
    .toBe('TASK_STATE_FAILED');
  expect(errors.mock.calls.flat().join(' ')).toContain('completion write failed');
  const recovered = await f.backend.load(id, new ServerCallContext());
  expect(recovered?.status?.state).toBe(TaskState.TASK_STATE_FAILED);
});

it.each(['saved', 'failed'])(
  'only publishes durable retry corrections to task subscribers (write %s)',
  async (outcome) => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-retry-checkpoint-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const backend = new FilesystemTaskStore({ root });
    const store = new SanitizedTaskStore(backend);
    cleanups.push(() => store.close());
    const f = await boot({
      store,
      script: [discardedResponse(), textResponse('accepted'), textResponse('done')],
    });
    const draft = ['first', 'discarded thought', 'discarded'];
    const { id, retry, writing, release } = await pauseRetry(f, draft);
    await f.inbox.enqueue(
      id,
      Message.fromJSON({ messageId: 'second', role: 'ROLE_USER', parts: [{ text: 'second' }] }),
    );
    const coldHistory = async () => {
      const task = await new FilesystemTaskStore({ root }).load(id, new ServerCallContext());
      return task?.history.map((message) => message.parts[0].content?.value);
    };
    expect(await coldHistory()).toEqual(['first', 'second']);
    // Seed an older checkpoint that included the draft so a real repair write is required.
    const context = new ServerCallContext();
    await store.checkpoint((await store.load(id, context))!, context);
    const response = await fetch(`http://127.0.0.1:${f.server.port}/a2a/`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'SubscribeToTask', params: { id } }),
    });
    let output = '';
    const reading = (async () => {
      for await (const chunk of response.body!) output += Buffer.from(chunk).toString();
    })();
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    cleanups.push(async () => errors.mockRestore());
    const save = backend.save.bind(backend);
    vi.spyOn(backend, 'save').mockImplementationOnce(async (task, context) => {
      writing.resolve();
      await release.promise;
      if (outcome === 'failed') throw new Error('correction write failed');
      await save(task, context);
    });
    retry.resolve();
    await writing.promise;
    // Inspect the restart snapshot while the replacement write is still blocked.
    expect(await coldHistory()).toEqual([...draft, 'second']);
    const pending = output;
    release.resolve();
    await reading;
    expect(pending).not.toMatch(/attempt-discarded|accepted/);
    if (outcome === 'failed') {
      expect(output).not.toMatch(/attempt-discarded|accepted/);
      expect(errors.mock.calls.flat().join(' ')).toContain('correction write failed');
      await expect
        .poll(async () => (await f.rpc('GetTask', { id })).result.status.state)
        .toBe('TASK_STATE_FAILED');
    } else {
      expect(output).toMatch(/attempt-discarded.*accepted/s);
      await f.completed(id);
    }
    const history = await coldHistory();
    expect(history).not.toContain('discarded');
    expect(history).not.toContain('discarded thought');
  },
);

async function retryAcrossFollowUp(
  timing: 'task' | 'session' | 'after',
  outcome: 'cancel' | 'cancel-next' | 'complete',
) {
  const f = await boot({
    script: [
      textResponse('discarded'),
      outcome === 'cancel' ? 'hang' : textResponse('answer one'),
      outcome === 'complete' ? textResponse('answer two') : 'hang',
    ],
  });
  const { id, retry, writing, release } = await pauseRetry(f);

  const blockWrite = () => {
    writing.resolve();
    return release.promise;
  };
  if (timing === 'session') f.ctx.once('session/flush', blockWrite);
  if (timing === 'task') {
    const save = f.backend.save.bind(f.backend);
    vi.spyOn(f.backend, 'save').mockImplementationOnce(async (task, context) => {
      await blockWrite();
      await save(task, context);
    });
  }
  const followUp = f.send('second', {}, id);
  if (timing === 'after') await followUp;
  else await writing.promise;
  retry.resolve();
  await expect.poll(() => f.adapter.requests.length).toBeGreaterThanOrEqual(2);
  if (outcome === 'complete' && timing === 'task')
    await (await f.inbox.resolve('native-test')).whenIdle();
  release.resolve();
  await followUp;
  return { f, id };
}

it.each(['task', 'after'] as const)(
  'keeps discarded text out of recovery and cancellation (retry timing: %s)',
  async (timing) => {
    const { f, id } = await retryAcrossFollowUp(timing, 'cancel');
    await expect.poll(() => f.history(id)).toEqual(['first', 'second']);
    const cold = new SanitizedTaskStore(f.backend);
    await expect
      .poll(async () => {
        const snapshot = await cold.load(id, new ServerCallContext());
        return snapshot?.history.map((message) => message.parts[0].content?.value);
      })
      .toEqual(['first', 'second']);
    expect((await f.rpc('CancelTask', { id })).result.status.state).toBe('TASK_STATE_CANCELED');
    expect(await f.history(id)).not.toContain('discarded');
  },
);

it('keeps the accepted retry when the next turn is canceled', async () => {
  const { f, id } = await retryAcrossFollowUp('after', 'cancel-next');
  await expect.poll(() => f.history(id)).toEqual(['first', 'answer one', 'second']);
  expect((await f.rpc('CancelTask', { id })).result.status.state).toBe('TASK_STATE_CANCELED');
  expect((await f.history(id)).slice(0, 3)).toEqual(['first', 'answer one', 'second']);
});

it.each(['task', 'session'] as const)(
  'preserves the accepted retry that finishes during a follow-up %s write',
  async (timing) => {
    const { f, id } = await retryAcrossFollowUp(timing, 'complete');
    await f.completed(id);
    expect(await f.history(id)).toEqual(['first', 'answer one', 'second', 'answer two']);
  },
);

it('does not replay a discard over accepted deltas when a follow-up checkpoints the task', async () => {
  const f = await boot({
    script: [textResponse('discarded'), textResponse('answer one'), textResponse('answer two')],
  });
  retryFirstStop(f.ctx);
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  cleanups.push(async () => release());
  f.ctx.on('agent/request-finish', async (_, next) => {
    if (f.adapter.requests.length === 2) await gate;
    return next();
  });
  const { id } = await f.send('first');
  await expect.poll(() => f.history(id)).toEqual(['first', 'answer one']);
  await f.send('second', {}, id);
  release();
  await f.completed(id);
  expect(await f.history(id)).toEqual(['first', 'answer one', 'second', 'answer two']);
});

it('accepts controls without negotiation and rejects steering without an active task', async () => {
  const f = await boot();
  const task = await f.send('parked', { wakeup: false });
  const inactive = await f.rpc('SendMessage', {
    message: {
      messageId: 'steer',
      taskId: task.id,
      role: 'ROLE_USER',
      parts: [{ text: 'steer' }],
      metadata: { [INBOX_EXTENSION]: { target: 'next-step' } },
    },
    configuration: { returnImmediately: true },
  });
  expect(inactive.error).toBeDefined();
  const unnegotiated = await f.rpc(
    'SendMessage',
    {
      message: {
        messageId: 'unnegotiated',
        contextId: 'native-test',
        role: 'ROLE_USER',
        parts: [{ text: 'no negotiation' }],
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
      },
      configuration: { returnImmediately: true },
    },
    false,
  );
  expect(unnegotiated.error).toBeUndefined();
  const trigger = await f.send('trigger');
  await f.completed(task.id);
  await f.completed(trigger.id);
  await f.completed(unnegotiated.result.task.id);
});

describe('message retries', () => {
  const retry = (id: string, text = id, taskId?: string) => ({
    message: {
      messageId: id,
      role: 'ROLE_USER',
      contextId: 'native-test',
      taskId,
      parts: [{ text }],
    },
  });
  const streamed = async (port: number, params: unknown) =>
    (
      await (
        await fetch(`http://127.0.0.1:${port}/a2a/`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
          body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'SendStreamingMessage', params }),
        })
      ).text()
    )
      .split('\n\n')
      .filter((frame) => frame.startsWith('data: '))
      .map((frame) => JSON.parse(frame.slice(6)));

  it('separates coalesced deltas from the next attempt on the live stream', async () => {
    const f = await boot({
      script: [textResponse('discarded'), textResponse('accepted')],
      streamUpdateIntervalMs: 3000,
    });
    retryFirstStop(f.ctx);
    const frames = await streamed(f.server.port, retry('stream-retry'));
    const updates = frames
      .map((frame) => frame.result.statusUpdate)
      .filter(
        (event) =>
          event?.status.state === 'TASK_STATE_WORKING' &&
          event.status.message?.role === 'ROLE_AGENT',
      );
    expect(updates.map((event) => event.status.message.parts[0])).toMatchObject([
      { text: 'discarded' },
      { data: { kind: 'attempt-discarded', truncateTo: 0 } },
      { text: 'accepted' },
    ]);
    expect(updates[1].metadata.dshAgent.reason).toBe('attempt-discarded');
    expect(new Set(updates.map((event) => event.status.message.messageId)).size).toBe(1);
    const final = frames.at(-1).result.statusUpdate;
    expect(final.status.message.parts[0].text).toBe('accepted');
    expect(final.metadata.usage).toMatchObject({ inputTokens: 20, outputTokens: 17 });
  });

  it('returns the original task instead of a new failed task', async () => {
    const f = await boot();
    const original = await f.send('once');
    await f.completed(original.id);
    for (const taskId of [undefined, original.id]) {
      const again = await f.rpc('SendMessage', retry('once', 'once', taskId));
      expect(again.error).toBeUndefined();
      expect(again.result.task.id).toBe(original.id);
      expect(again.result.task.status.state).toBe('TASK_STATE_COMPLETED');
    }
    const frames = await streamed(f.server.port, retry('once'));
    expect(frames.map((frame) => frame.error)).toEqual([undefined]);
    expect(frames[0].result.task.id).toBe(original.id);
    const changed = await f.rpc('SendMessage', retry('once', 'different'));
    expect(changed.error?.message).toContain('different message');
    const listed = await f.rpc('ListTasks', { contextId: 'native-test' });
    expect(listed.result.tasks.map((task) => task.id)).toEqual([original.id]);
    expect(f.adapter.requests).toHaveLength(1);
  });

  it('waits for a working original task to settle', async () => {
    const f = await boot();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    cleanups.push(async () => release());
    f.ctx.on('a2a/before-step', () => gate);
    const original = await f.send('busy');
    const blocking = f.rpc('SendMessage', retry('busy'));
    const streaming = streamed(f.server.port, retry('busy'));
    await new Promise((resolve) => setTimeout(resolve, 25));
    release();
    const [again, frames] = await Promise.all([blocking, streaming]);
    expect(again.error).toBeUndefined();
    expect(again.result.task.id).toBe(original.id);
    expect(again.result.task.status.state).toBe('TASK_STATE_COMPLETED');
    expect(frames.every((frame) => frame.error === undefined)).toBe(true);
    expect(frames.at(-1).result.statusUpdate.status.state).toBe('TASK_STATE_COMPLETED');
    expect(f.adapter.requests).toHaveLength(1);
  });

  it('recognizes a retry after restart from the persisted session', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-message-retry-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await boot({ root });
    const original = await first.send('durable');
    await first.completed(original.id);
    await first.ctx.parallel('session/flush', (await first.inbox.resolve('native-test')).session);
    await first.bridge.dispose();
    const second = await boot({ root, backend: first.backend });
    const again = await second.rpc('SendMessage', retry('durable'));
    expect(again.error).toBeUndefined();
    expect(again.result.task.id).toBe(original.id);
    expect(second.adapter.requests).toHaveLength(0);
  });
});

it('keeps CancelTask terminal and removes only its queued input', async () => {
  const f = await boot();
  const canceled = await f.send('cancel-me', { wakeup: false });
  const other = await f.send('keep-me', { wakeup: false });
  const result = await f.rpc('CancelTask', { id: canceled.id });
  expect(result.error).toBeUndefined();
  expect(result.result.status.state).toBe('TASK_STATE_CANCELED');
  const retry = await f.rpc('SendMessage', {
    message: {
      messageId: 'retry',
      taskId: canceled.id,
      role: 'ROLE_USER',
      parts: [{ text: 'retry' }],
    },
  });
  expect(retry.error).toBeDefined();
  const trigger = await f.send('new-task');
  await f.completed(other.id);
  await f.completed(trigger.id);
  const agent = await f.inbox.resolve('native-test');
  expect(
    agent.session
      .snapshotEvents()
      .filter((event) => event.type === 'user/message')
      .map((event) => event.data.content[0].text),
  ).toEqual(['keep-me', 'new-task']);
});

it('preserves other queued tasks when canceling an active task using the official API', async () => {
  const f = await boot({ script: ['hang', textResponse('other'), textResponse('new')] });
  const active = await f.send('active');
  await expect.poll(() => f.adapter.requests.length).toBe(1);
  const other = await f.send('other');
  expect((await f.rpc('CancelTask', { id: active.id })).result.status.state).toBe(
    'TASK_STATE_CANCELED',
  );
  const agent = await f.inbox.resolve('native-test');
  await agent.whenIdle();
  expect(agent.inbox.nextTurn).toHaveLength(1);
  expect((await f.rpc('GetTask', { id: other.id })).result.status.state).toBe(
    'TASK_STATE_SUBMITTED',
  );
  const next = await f.send('next');
  await f.completed(other.id);
  await f.completed(next.id);
  expect((await f.rpc('GetTask', { id: active.id })).result.status.state).toBe(
    'TASK_STATE_CANCELED',
  );
});

it('keeps multiple turns and resubscription inside one standard A2A task', async () => {
  const f = await boot({ script: [textResponse('answer-one'), textResponse('answer-two')] });
  const task = await f.send('one', { wakeup: false });
  const subscription = await fetch(`http://127.0.0.1:${f.server.port}/a2a/`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: 2,
      method: 'SubscribeToTask',
      params: { id: task.id },
    }),
  });
  const output = subscription.text();
  await f.send('two', {}, task.id);
  await f.completed(task.id);
  const events = (await output)
    .split('\n\n')
    .filter((frame) => frame.startsWith('data: '))
    .map((frame) => JSON.parse(frame.slice(6)).result);
  expect(events.at(-1).statusUpdate.status.state).toBe('TASK_STATE_COMPLETED');
  expect((await f.rpc('GetTask', { id: task.id })).result.status.message.parts[0].text).toBe(
    'answer-two',
  );
  expect(f.adapter.requests).toHaveLength(2);
});

it('runs preparation at the official pre-step boundary after system-prompt assembly', async () => {
  const f = await boot();
  const order: string[] = [];
  const assemble = f.ctx.systemPrompt.assemble.bind(f.ctx.systemPrompt);
  f.ctx.systemPrompt.assemble = async (...args) => {
    order.push('assemble');
    return assemble(...args);
  };
  f.ctx.on('a2a/before-step', () => {
    order.push('prepare');
  });
  const task = await f.send('one');
  await f.completed(task.id);
  expect(order.slice(0, 2)).toEqual(['assemble', 'prepare']);
});

it('fails a claimed task if official prompt assembly fails before pre-step', async () => {
  const f = await boot();
  const assemble = f.ctx.systemPrompt.assemble.bind(f.ctx.systemPrompt);
  f.ctx.systemPrompt.assemble = async () => {
    throw new Error('assembly failed');
  };
  const task = await f.send('bad');
  await expect
    .poll(async () => (await f.rpc('GetTask', { id: task.id })).result.status.state)
    .toBe('TASK_STATE_FAILED');
  f.ctx.systemPrompt.assemble = assemble;
  const next = await f.send('next');
  await f.completed(next.id);
  expect(f.adapter.requests).toHaveLength(1);
});

it('nests assembly-time hooks under the claimed task even if assembly fails', async () => {
  const captured: unknown[] = [];
  const collector = await startFakeIngestion(captured);
  cleanups.push(
    () =>
      new Promise<void>((resolve, reject) =>
        collector.close((error) => (error ? reject(error) : resolve())),
      ),
  );
  const f = await boot({ langfuseUrl: `http://127.0.0.1:${collector.address().port}` });
  f.ctx.systemPrompt.assemble = async () => {
    const agent = await f.inbox.resolve('native-test');
    const hook = {
      turn: 1,
      point: 'BeforeAgent',
      handlerId: 'assembly',
      invocationId: 'assembly-1',
    };
    Langfuse.appendHookEvent(agent.session, 'hook/invoked', { ...hook, dialect: 'test' });
    Langfuse.appendHookEvent(agent.session, 'hook/result', {
      ...hook,
      decision: 'pass',
      outcome: 'success',
      durationMs: 0,
    });
    throw new Error('assembly failed');
  };
  const task = await f.send('one');
  await expect
    .poll(async () => (await f.rpc('GetTask', { id: task.id })).result.status.state)
    .toBe('TASK_STATE_FAILED');
  const agent = await f.inbox.resolve('native-test');
  await f.ctx.parallel('session/flush', agent.session);
  const observations = capturedToObservations(captured);
  const root = observations.find((observation) => observation.name === 'a2a-task');
  const turn = observations.find((observation) => observation.name === 'agent:turn');
  const hook = observations.find((observation) => observation.name === 'hook:BeforeAgent');
  expect(root.metadata.taskState).toBe('failed');
  expect(turn.parentObservationId).toBe(root.id);
  expect(hook.parentObservationId).toBe(turn.id);
  expect(observations.every((observation) => observation.endTime)).toBe(true);
});

it('restores official pending ownership before concurrent waking sends after a crash snapshot', async () => {
  const root = await mkdtemp(join(tmpdir(), 'official-inbox-snapshot-'));
  const restoredRoot = `${root}-restored`;
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  cleanups.push(() => rm(restoredRoot, { recursive: true, force: true }));
  const first = await boot({ root });
  const tasks = [
    await first.send('one', { wakeup: false }),
    await first.send('two', { wakeup: false }),
  ];
  const original = await first.inbox.resolve('native-test');
  const ids = original.inbox.nextTurn.map((message) => message.id);
  const canceled = await first.send('canceled-before-crash', { wakeup: false });
  await first.ctx.parallel('session/flush', original.session);
  await cp(root, restoredRoot, { recursive: true });
  const backend = new MemoryTaskStore();
  for (const task of tasks)
    await backend.save(
      await first.store.load(task.id, new ServerCallContext()),
      new ServerCallContext(),
    );
  const terminal = await first.store.load(canceled.id, new ServerCallContext());
  terminal.status.state = TaskState.TASK_STATE_CANCELED;
  await backend.save(terminal, new ServerCallContext());
  await first.bridge.dispose();
  const second = await boot({ root: restoredRoot, backend });
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const load = backend.load.bind(backend);
  let loading = false;
  backend.load = async (...args) => {
    if (args[0] === tasks[0].id && !loading) {
      loading = true;
      await gate;
    }
    return load(...args);
  };
  let restoredIds: string[] = [];
  let claimed = 0;
  second.ctx.on('agent/created', ({ agent }) => {
    restoredIds = agent.inbox.nextTurn.map((message) => message.id);
  });
  second.ctx.on('agent/inbox/claimed', () => {
    claimed++;
  });
  const restoring = second.inbox.resolve('native-test');
  await expect.poll(() => loading).toBe(true);
  const sending = second.send('trigger');
  try {
    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(claimed).toBe(0);
  } finally {
    release();
  }
  const agent = await restoring;
  const trigger = await sending;
  expect(restoredIds.slice(0, 2)).toEqual(ids);
  expect(restoredIds).toHaveLength(3);
  expect((await second.rpc('GetTask', { id: canceled.id })).result.status.state).toBe(
    'TASK_STATE_CANCELED',
  );
  for (const task of [...tasks, trigger]) await second.completed(task.id);
  const messages = agent.session.snapshotEvents().filter((event) => event.type === 'user/message');
  expect(messages.map((event) => event.data.content[0].text)).toEqual(['one', 'two', 'trigger']);
  expect(messages.slice(0, 2).map((event) => event.data.id)).toEqual(ids);
});

it('fails every consumed task owner if a recovered mixed batch fails before pre-step', async () => {
  const root = await mkdtemp(join(tmpdir(), 'official-inbox-mixed-'));
  const restoredRoot = `${root}-restored`;
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  cleanups.push(() => rm(restoredRoot, { recursive: true, force: true }));
  const first = await boot({ root, script: ['hang'] });
  const active = await first.send('active');
  await expect.poll(() => first.adapter.requests.length).toBe(1);
  await first.send('steering', { target: 'next-step' }, active.id);
  const ordinary = await first.send('ordinary', { wakeup: false });
  const original = await first.inbox.resolve('native-test');
  await first.ctx.parallel('session/flush', original.session);
  await cp(root, restoredRoot, { recursive: true });
  const backend = new MemoryTaskStore();
  for (const task of [active, ordinary])
    await backend.save(
      await first.store.load(task.id, new ServerCallContext()),
      new ServerCallContext(),
    );
  await first.bridge.dispose();
  const second = await boot({ root: restoredRoot, backend });
  second.ctx.systemPrompt.assemble = async () => {
    throw new Error('assembly failed');
  };
  await second.send('trigger');
  for (const task of [active, ordinary])
    await expect
      .poll(async () => (await second.rpc('GetTask', { id: task.id })).result.status.state)
      .toBe('TASK_STATE_FAILED');
  expect(second.adapter.requests).toHaveLength(0);
});

it('reports a cold interrupted task as failed without replaying consumed input', async () => {
  const root = await mkdtemp(join(tmpdir(), 'official-inbox-interrupted-'));
  const restoredRoot = `${root}-restored`;
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  cleanups.push(() => rm(restoredRoot, { recursive: true, force: true }));
  const first = await boot({ root, script: ['hang'] });
  const task = await first.send('committed');
  await expect.poll(() => first.adapter.requests.length).toBe(1);
  const agent = await first.inbox.resolve('native-test');
  await first.ctx.parallel('session/flush', agent.session);
  await cp(root, restoredRoot, { recursive: true });
  const backend = new MemoryTaskStore();
  await backend.save(
    await first.backend.load(task.id, new ServerCallContext()),
    new ServerCallContext(),
  );
  await first.bridge.dispose();
  const second = await boot({ root: restoredRoot, backend });
  const subscription = await fetch(`http://127.0.0.1:${second.server.port}/a2a/`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: 2,
      method: 'SubscribeToTask',
      params: { id: task.id },
    }),
  });
  await subscription.body?.cancel();
  await expect
    .poll(async () => (await second.rpc('GetTask', { id: task.id })).result.status.state)
    .toBe('TASK_STATE_FAILED');
  expect(second.adapter.requests).toHaveLength(0);
  expect(
    (await second.rpc('GetTask', { id: task.id })).result.history.filter(
      (message) => message.messageId === 'committed',
    ),
  ).toHaveLength(1);
  expect(
    (await second.rpc('GetTask', { id: task.id })).result.history.find(
      (message) => message.messageId === 'committed',
    ).metadata?.dshAgent?.inboxPending,
  ).toBeUndefined();
});

it('fails the whole task when its first accepted turn fails with more owned input queued', async () => {
  const f = await boot();
  const task = await f.send('bad', { wakeup: false });
  await f.send('same-task-pending', { wakeup: false }, task.id);
  f.ctx.on('a2a/before-step', (detail) => {
    if (detail.a2aMessage.messageId === 'bad') throw new Error('prepare failed');
  });
  const trigger = await f.send('different-task-trigger');
  await expect
    .poll(async () => (await f.rpc('GetTask', { id: task.id })).result.status.state)
    .toBe('TASK_STATE_FAILED');
  const agent = await f.inbox.resolve('native-test');
  expect(agent.inbox.nextTurn.map((message) => message.source.taskId)).not.toContain(task.id);
  expect((await f.rpc('GetTask', { id: trigger.id })).result.status.state).toBe(
    'TASK_STATE_SUBMITTED',
  );
  expect(f.adapter.requests).toHaveLength(0);
});

it('preserves official tool additionalContexts in the active task', async () => {
  const call: StreamChunk[] = [
    { type: 'block-start', index: 0, blockType: 'tool-call' },
    {
      type: 'block-end',
      index: 0,
      block: { type: 'tool-call', id: 'context-call', name: 'context', arguments: '{}' },
    },
    { type: 'finish', reason: { kind: 'tool-calls' } },
  ];
  const f = await boot({ script: [call, textResponse('done')] });
  f.ctx.tools.register(
    defineTool({
      name: 'context',
      description: 'Provide context',
      parameters: {},
      output: {
        schema: { type: 'string' },
        render: (_args, value) => [{ type: 'text', text: value }],
      },
      execute: async () => 'tool result',
    }),
  );
  f.ctx.on('tools/execute', async (_exec, next) => ({
    ...(await next()),
    additionalContexts: [
      createUserMessage({
        content: [{ type: 'text', text: 'official tool context' }],
        source: { kind: 'user' },
      }),
    ],
  }));
  const task = await f.send('use context');
  await f.completed(task.id);
  expect(f.adapter.requests).toHaveLength(2);
  expect(JSON.stringify(f.adapter.requests[1])).toContain('official tool context');
});

it('cancels active continuation and discards owned queued input after settlement failure', async () => {
  const f = await boot({ script: [textResponse('one'), 'hang', textResponse('must not run')] });
  let reject!: () => void;
  const gate = new Promise<void>((resolve) => {
    reject = resolve;
  });
  f.ctx.on('a2a/task-settlement', async () => {
    await gate;
    throw new Error('settlement failed');
  });
  const task = await f.send('one', { wakeup: false });
  await f.send('active-continuation', {}, task.id);
  await expect.poll(() => f.adapter.requests.length).toBe(2);
  await f.send('future-continuation', { wakeup: false }, task.id);
  reject();
  await expect
    .poll(async () => (await f.rpc('GetTask', { id: task.id })).result.status.state)
    .toBe('TASK_STATE_FAILED');
  const agent = await f.inbox.resolve('native-test');
  await expect.poll(() => agent.status).toBe('idle');
  expect(agent.inbox.nextTurn).toHaveLength(0);
  expect(f.adapter.requests).toHaveLength(2);
});

it('clears pending input and terminates its protocol task while idle', async () => {
  const f = await boot();
  const task = await f.send('clear-me', { wakeup: false });
  const agent = await f.inbox.resolve('native-test');
  await f.inbox.clear('native-test');
  expect(agent.inbox.nextTurn).toHaveLength(0);
  await expect
    .poll(async () => (await f.rpc('GetTask', { id: task.id })).result.status.state)
    .toBe('TASK_STATE_CANCELED');
  expect(f.adapter.requests).toHaveLength(0);
});

it.each([true, false])(
  'exports one full task lifecycle with official DSH and captureContent=%s',
  async (captureContent) => {
    const captured: unknown[] = [];
    const collector = await startFakeIngestion(captured);
    cleanups.push(
      () =>
        new Promise<void>((resolve, reject) =>
          collector.close((error) => (error ? reject(error) : resolve())),
        ),
    );
    const f = await boot({
      langfuse: {
        enabled: true,
        publicKey: 'public-inbox-test',
        secretKey: 'secret-inbox-test',
        baseUrl: `http://127.0.0.1:${collector.address().port}`,
        captureContent,
      },
    });
    const assemble = f.ctx.systemPrompt.assemble.bind(f.ctx.systemPrompt);
    f.ctx.systemPrompt.assemble = async (...args) => {
      await new Promise((resolve) => setTimeout(resolve, 20));
      return assemble(...args);
    };
    const first = await f.send('first', { wakeup: false }, undefined, 'private-first');
    const canceled = await f.send('canceled', { wakeup: false }, undefined, 'private-canceled');
    await f.rpc('CancelTask', { id: canceled.id });
    await f.send('second', {}, first.id, 'private-second');
    await f.completed(first.id);
    const agent = await f.inbox.resolve('native-test');
    await f.ctx.parallel('session/flush', agent.session);
    const observations = capturedToObservations(captured);
    const roots = observations.filter((observation) => observation.name === 'a2a-task');
    expect(roots).toHaveLength(2);
    const complete = roots.find((root) => root.metadata.taskId === first.id);
    expect(complete.metadata.taskState).toBe('completed');
    const preparation = observations.find((observation) => observation.name === 'inbox:prepare');
    expect(preparation.metadata.waitMs).toBe(complete.metadata.waitMs);
    expect(Number(preparation.metadata.prepareMs)).toBeGreaterThanOrEqual(20);
    const turns = observations.filter((observation) => observation.name === 'agent:turn');
    expect(turns).toHaveLength(2);
    expect(
      turns.every(
        (turn) => turn.parentObservationId === complete.id && turn.traceId === complete.traceId,
      ),
    ).toBe(true);
    expect(
      observations
        .filter((observation) => observation.type === 'GENERATION')
        .every((generation) => turns.some((turn) => turn.id === generation.parentObservationId)),
    ).toBe(true);
    const canceledRoot = roots.find((root) => root.metadata.taskId === canceled.id);
    expect(canceledRoot.metadata.taskState).toBe('canceled');
    expect(
      observations
        .filter((observation) => observation.parentObservationId === canceledRoot.id)
        .map((observation) => observation.name),
    ).toEqual(['inbox:admitted', 'inbox:canceled']);
    expect(observations.every((observation) => observation.endTime)).toBe(true);
    expect(observations.some((observation) => observation.name === 'inbox:wait')).toBe(false);
    if (captureContent) expect(complete.input).toBe('private-first');
    else
      expect(JSON.stringify(captured)).not.toMatch(/private-first|private-second|private-canceled/);
  },
);

it.skipIf(process.env.DSH_INBOX_LANGFUSE_LIVE !== 'true')(
  'persists searchable inbox traces in the real Langfuse project',
  async () => {
    const {
      LANGFUSE_PUBLIC_KEY: publicKey,
      LANGFUSE_SECRET_KEY: secretKey,
      LANGFUSE_BASE_URL: baseUrl,
    } = process.env;
    expect(
      publicKey && secretKey && baseUrl,
      'Live inbox verification requires LANGFUSE_* credentials and URL',
    ).toBeTruthy();
    const runId = process.env.GITHUB_RUN_ID ?? Date.now().toString();
    const attempt = process.env.GITHUB_RUN_ATTEMPT ?? '1';
    const contextId = `ci-inbox-${runId}-${attempt}-${randomUUID()}`;
    const traceName = `dsh-inbox:${contextId}`;
    const fromStartTime = new Date(Date.now() - 60_000).toISOString();
    const replies = [
      '发布前检查待办：\n1. 构建项目\n2. 运行测试\n3. 检查发布说明',
      '已遵循运行中的引导：只列构建和测试，不执行发布。\n1. 构建项目\n2. 运行测试',
      '按补充要求调整：\n1. 运行测试\n2. 构建项目',
    ];
    const f = await boot({
      contextId,
      script: replies.map((reply) => textResponse(reply)),
      langfuse: {
        enabled: true,
        publicKey,
        secretKey,
        baseUrl,
        traceName,
        captureContent: true,
        environment: 'ci',
        release: integrationRevision(),
        tags: ['ci', 'scenario:inbox', `run:${runId}`, `attempt:${attempt}`],
      },
    });
    const inputs = [`${contextId}-first`, `${contextId}-second`];
    const prompts = [
      `请为发布前检查列出三项待办：构建、测试、检查发布说明。先不要执行命令。\n测试编号：${inputs[0]}`,
      `补充上一条要求：只保留构建和测试，并把测试排在第一位。\n测试编号：${inputs[1]}`,
    ];
    const tasks = [await f.send(inputs[0], { wakeup: false }, undefined, prompts[0])];
    const canceled = await f.send(
      `${contextId}-canceled`,
      { wakeup: false },
      undefined,
      '这条排队输入将在执行前取消，不应进入模型请求。',
    );
    await f.inbox.cancel(canceled.id);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let requested = false;
    f.ctx.on('agent/request', async (detail, next) => {
      if (detail.turn === 1 && detail.step === 1) {
        requested = true;
        await gate;
      }
      return next();
    });
    const steeringId = `${contextId}-steering`;
    const steeringText = `运行中引导：不要发布，只保留构建和测试；当前任务继续，不另起一轮。\n测试编号：${steeringId}`;
    const agent = await f.inbox.resolve(contextId);
    try {
      tasks.push(await f.send(inputs[1], {}, undefined, prompts[1]));
      await expect.poll(() => requested).toBe(true);
      await f.send(steeringId, { target: 'next-step' }, tasks[0].id, steeringText);
    } finally {
      release();
    }
    await agent.whenIdle();
    for (const task of tasks) await f.completed(task.id);
    await f.ctx.parallel('session/flush', agent.session);
    const toStartTime = new Date(Date.now() + 60_000).toISOString();
    await Promise.all(
      inputs.map(async (codeword, index) => {
        const result = await runVerification({
          baseUrl,
          publicKey,
          secretKey,
          fromStartTime,
          toStartTime,
          codeword,
          observationName: traceName,
          evaluate(observations) {
            const root = observations.find((observation) => observation.name === traceName);
            const problems = [];
            if (!root?.endTime || root.metadata?.taskId !== tasks[index].id)
              problems.push('missing ended task-attributed root');
            const waitMs = Number(root?.metadata?.waitMs);
            if (!Number.isFinite(waitMs) || waitMs < 0)
              problems.push('missing queue wait on execution root');
            if (root?.input !== prompts[index] || root?.output !== replies[index + 1])
              problems.push('missing readable turn conversation');
            const turn = observations.find(
              (observation) =>
                observation.name === 'agent:turn' && observation.parentObservationId === root?.id,
            );
            if (!turn?.endTime || root?.metadata?.taskState !== 'completed')
              problems.push('missing completed lifecycle and ended turn');
            for (const phase of ['admitted', 'completed']) {
              if (
                !observations.some(
                  (observation) =>
                    observation.name === `inbox:${phase}` &&
                    observation.parentObservationId === root?.id,
                )
              )
                problems.push(`missing task child ${phase}`);
            }
            if (
              !observations.some(
                (observation) =>
                  observation.name === 'inbox:prepare' &&
                  observation.parentObservationId === turn?.id,
              )
            )
              problems.push('missing preparation child');
            const generations = observations.filter(
              (observation) =>
                observation.type === 'GENERATION' && observation.parentObservationId === turn?.id,
            );
            if (generations.length !== (index === 0 ? 2 : 1))
              problems.push('wrong number of model steps');
            const steering = observations.find(
              (observation) => observation.name === 'inbox:steering',
            );
            if (index === 0) {
              if (
                !steering?.endTime ||
                steering.parentObservationId !== turn?.id ||
                steering.input !== steeringText ||
                steering.metadata?.taskId !== tasks[0].id ||
                steering.metadata?.messageId !== steeringId ||
                steering.metadata?.target !== 'next-step' ||
                Number(steering.metadata?.turn) !== 1 ||
                Number(steering.metadata?.step) !== 2
              )
                problems.push('missing steering content/ownership/application step');
              if (
                !generations.some((generation) =>
                  JSON.stringify(generation.input ?? '').includes(steeringId),
                )
              )
                problems.push('steering never reached the model request');
            } else if (steering) problems.push('steering leaked into the next turn');
            return problems;
          },
        });
        expect(result.ok, result.state).toBe(true);
        console.log(`Langfuse inbox ${contextId}: ${result.state}`);
      }),
    );
    const cancellation = await runVerification({
      baseUrl,
      publicKey,
      secretKey,
      fromStartTime,
      toStartTime,
      codeword: canceled.id,
      observationName: traceName,
      evaluate(observations) {
        const root = observations.find(
          (observation) =>
            observation.name === traceName && observation.metadata?.taskId === canceled.id,
        );
        const phases = observations
          .filter((observation) => observation.parentObservationId === root?.id)
          .map((observation) => observation.name);
        return root?.endTime &&
          root.metadata?.taskState === 'canceled' &&
          ['inbox:admitted', 'inbox:canceled'].every((phase) => phases.includes(phase)) &&
          !observations.some(
            (observation) => observation.type === 'GENERATION' || observation.name === 'agent:turn',
          )
          ? []
          : ['missing complete queued cancellation lifecycle'];
      },
    });
    expect(cancellation.ok, cancellation.state).toBe(true);
    console.log(`Langfuse canceled inbox ${contextId}: ${cancellation.state}`);
  },
  6 * 60_000,
);

describe('native ownership', () => {
  it('keeps the original task stream open for reserved Goal continuations', async () => {
    const f = await boot({
      script: [
        () => {
          const agent = f.ctx.agents.get('native-test')!;
          f.ctx.goals.create(agent, { objective: 'finish the job', maxGoalRounds: 2 });
          return textResponse('working');
        },
        () => {
          const agent = f.ctx.agents.get('native-test')!;
          const goal = f.ctx.goals.get(agent)!;
          f.ctx.goals.complete(agent, { id: goal.id, revision: goal.revision });
          return textResponse('done');
        },
      ],
    });
    const { default: Goals } = await import('@deepseek-ai/dsh-goal');
    const driver = await import('@deepseek-ai/dsh-goal-round-driver');
    await f.ctx.plugin(Goals);
    await f.ctx.plugin(driver);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    f.ctx.on('agent/request', async (detail, next) => {
      if (detail.turn === 1) await gate;
      return next();
    });
    const task = await f.send('goal-start');
    const subscription = await fetch(`http://127.0.0.1:${f.server.port}/a2a/`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 2,
        method: 'SubscribeToTask',
        params: { id: task.id },
      }),
    });
    const stream = subscription.text();
    release();
    await f.completed(task.id);
    const frames = (await stream)
      .split('\n\n')
      .filter((frame) => frame.startsWith('data: '))
      .map((frame) => JSON.parse(frame.slice(6)).result);
    expect(frames.at(-1).statusUpdate.status.state).toBe('TASK_STATE_COMPLETED');
    expect(JSON.stringify(frames)).toContain('working');
    expect(JSON.stringify(frames)).toContain('done');
    expect(f.adapter.requests).toHaveLength(2);
    const agent = await f.inbox.resolve('native-test');
    const messages = agent.session.snapshotEvents().filter((e) => e.type === 'user/message');
    expect(messages.some((e) => e.data.source.kind === 'goal' && e.data.source.round === 1)).toBe(
      true,
    );
    expect(f.ctx.goals.get(agent)?.phase).toBe('complete');
  });

  it('promotes an independent queued turn once, preserving both message identities', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-completed-promotion-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await boot({ root: join(root, 'live') });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    f.ctx.on('agent/request', async (detail, next) => {
      if (detail.turn === 1 && detail.step === 1) await gate;
      return next();
    });
    const a = await f.send('active');
    const agent = await f.inbox.resolve('native-test');
    const b = await f.send('queued', { wakeup: false });
    const nativeId = agent.inbox.nextTurn[0].id;
    const steered = await f.rpc('inbox/steer', {
      contextId: 'native-test',
      id: nativeId,
      taskId: a.id,
    });
    expect(steered.error).toBeUndefined();
    expect(agent.inbox.nextStep[0].id).toBe(nativeId);
    release();
    await agent.whenIdle();
    await f.completed(a.id);
    expect((await f.rpc('GetTask', { id: b.id })).result.status.state).toBe('TASK_STATE_CANCELED');
    const messages = agent.session.snapshotEvents().filter((e) => e.type === 'user/message');
    expect(messages.map((e) => e.data.id).filter((id) => id === nativeId)).toHaveLength(1);
    expect(messages.at(-1)?.data.source.taskId).toBe(a.id);
    expect(JSON.parse(messages.at(-1)!.data.source.message).messageId).toBe('queued');
    await expect(f.inbox.promote('native-test', nativeId, a.id)).rejects.toThrow();
    await f.ctx.parallel('session/flush', agent.session);
    await cp(join(root, 'live'), join(root, 'restored'), { recursive: true });
    const restored = await boot({ root: join(root, 'restored') });
    expect((await restored.inbox.resolve('native-test')).inbox.nextTurn).toHaveLength(0);
  });

  it('rejects promotion when consumption wins the recipient checkpoint race', async () => {
    const f = await boot();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    f.ctx.on('agent/request', async (detail, next) => {
      if (detail.turn === 1) await gate;
      return next();
    });
    const a = await f.send('active');
    const b = await f.send('queued', { wakeup: false });
    const agent = await f.inbox.resolve('native-test');
    const id = agent.inbox.nextTurn[0].id;
    const checkpoint = f.store.checkpoint.bind(f.store);
    let reached!: () => void;
    const waiting = new Promise<void>((resolve) => {
      reached = resolve;
    });
    let finishCheckpoint!: () => void;
    const blocked = new Promise<void>((resolve) => {
      finishCheckpoint = resolve;
    });
    f.store.checkpoint = async (...args) => {
      reached();
      await blocked;
      return checkpoint(...args);
    };
    const promotion = f.inbox.promote('native-test', id, a.id);
    const rejected = expect(promotion).rejects.toThrow('Promotion raced');
    await waiting;
    release();
    await agent.whenIdle();
    finishCheckpoint();
    await rejected;
    await f.completed(a.id);
    await f.completed(b.id);
    expect(
      agent.session.snapshotEvents().filter((e) => e.type === 'user/message' && e.data.id === id),
    ).toHaveLength(1);
    expect(
      (await f.rpc('GetTask', { id: a.id })).result.history.some((m) => m.messageId === 'queued'),
    ).toBe(false);
  });

  it.skipIf(!process.env.A2A_CRASH_ROOT)(
    'crash fixture persists local pending input then dies without cleanup',
    async () => {
      const root = process.env.A2A_CRASH_ROOT!;
      const stage = process.env.A2A_PROMOTION_STAGE;
      const f = await boot({
        root: join(root, 'sessions'),
        store: new SanitizedTaskStore(new FilesystemTaskStore({ root: join(root, 'tasks') })),
        ...(stage ? { script: ['hang'] } : {}),
      });
      let tasks: any[], ids: string[];
      if (!stage) {
        tasks = [await f.send('one', { wakeup: false }), await f.send('two', { wakeup: false })];
        ids = (await f.inbox.resolve('native-test')).inbox.nextTurn.map((m) => m.id);
      } else {
        const active = await f.send('active');
        await expect.poll(() => f.adapter.requests.length).toBe(1);
        const queued = await f.send('queued', { wakeup: false });
        const agent = await f.inbox.resolve('native-test');
        ids = [agent.inbox.nextTurn[0].id];
        const append = agent.session.append.bind(agent.session);
        const insert = agent.inbox.append.bind(agent.inbox);
        if (stage === 'replacement')
          agent.session.append = ((type, data, ...args) => {
            if (
              type === 'agent/inbox/spliced' &&
              data.target === 'next-turn' &&
              data.removedCount &&
              !data.inserted.length
            )
              throw new Error('stop after ownership replacement');
            return append(type, data, ...args);
          }) as typeof agent.session.append;
        if (stage === 'removal')
          agent.inbox.append = (target, message) => {
            if (target === 'next-step') throw new Error('stop after removal');
            insert(target, message);
          };
        const transfer = f.inbox.promote('native-test', ids[0], active.id);
        if (stage === 'placement') await transfer;
        else await expect(transfer).rejects.toThrow('stop after');
        agent.session.append = append;
        agent.inbox.append = insert;
        await f.ctx.parallel('session/flush', agent.session);
        tasks = [active, queued];
      }
      await writeFile(join(root, 'admitted.json'), JSON.stringify({ tasks, ids }));
      process.kill(process.pid, 'SIGKILL');
    },
  );

  function crashWorker(root: string, fixture: string, stage?: string) {
    const crashed = spawnSync(
      process.execPath,
      [fileURLToPath(new URL('../check-inbox.mjs', import.meta.url)), '-t', fixture],
      {
        env: { ...process.env, A2A_CRASH_ROOT: root, A2A_PROMOTION_STAGE: stage },
        encoding: 'utf8',
        timeout: 10000,
      },
    );
    expect(crashed.error).toBeUndefined();
    expect(crashed.status).not.toBe(0);
  }

  it.skipIf(!process.env.A2A_CRASH_ROOT)('crash fixture interrupts retry persistence', async () => {
    const root = process.env.A2A_CRASH_ROOT!;
    const f = await boot({
      root: join(root, 'sessions'),
      store: new SanitizedTaskStore(new FilesystemTaskStore({ root: join(root, 'tasks') })),
      script: [textResponse('discarded'), 'hang'],
    });
    const { id } = await pauseRetraction(f);
    const agent = await f.inbox.resolve('native-test');
    await f.ctx.parallel('session/flush', agent.session);
    await writeFile(join(root, 'task-id'), id);
    process.kill(process.pid, 'SIGKILL');
  });

  it('keeps discarded output out of a recovered follow-up after SIGKILL', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-retry-crash-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    crashWorker(root, 'crash fixture interrupts retry persistence');
    const id = await readFile(join(root, 'task-id'), 'utf8');
    const f = await boot({
      root: join(root, 'sessions'),
      store: new SanitizedTaskStore(new FilesystemTaskStore({ root: join(root, 'tasks') })),
    });
    expect(await f.history(id)).toEqual(['first', 'second']);
    const agent = await f.inbox.resolve('native-test');
    expect(agent.session.snapshotEvents().some((e) => e.type === 'assistant/attempt')).toBe(true);
    await f.inbox.wakeRecovered('native-test', new Set(agent.inbox.nextTurn.map((m) => m.id)));
    await f.completed(id);
    expect(await f.history(id)).toEqual(['first', 'second', 'ok']);
    expect(f.adapter.requests).toHaveLength(1);
  });

  it('recovers local task ownership after SIGKILL and wakes without new input', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-local-crash-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    crashWorker(root, 'crash fixture persists');
    const admitted = JSON.parse(await readFile(join(root, 'admitted.json'), 'utf8'));
    const restored = await boot({
      root: join(root, 'sessions'),
      store: new SanitizedTaskStore(new FilesystemTaskStore({ root: join(root, 'tasks') })),
    });
    expect(await restored.inbox.recoveryCandidates()).toEqual(['native-test']);
    expect(restored.adapter.requests).toHaveLength(0);
    const agent = await restored.inbox.resolve('native-test');
    expect(agent.inbox.nextTurn.map((m) => m.id)).toEqual(admitted.ids);
    await restored.inbox.wakeRecovered('native-test', new Set(admitted.ids));
    for (const task of admitted.tasks) await restored.completed(task.id);
    const committed = agent.session.snapshotEvents().filter((e) => e.type === 'user/message');
    expect(committed.map((e) => e.data.id)).toEqual(admitted.ids);
    expect(restored.adapter.requests).toHaveLength(2);
  });

  it.each(['flush', 'recipient'])(
    'settles the original owner after a post-transfer %s checkpoint failure',
    async (failure) => {
      const f = await boot({ script: ['hang'] });
      const a = await f.send('active');
      await expect.poll(() => f.adapter.requests.length).toBe(1);
      const b = await f.send('queued', { wakeup: false });
      const agent = await f.inbox.resolve('native-test');
      const id = agent.inbox.nextTurn[0].id;
      if (failure === 'flush') {
        let once = true;
        f.ctx.on('session/flush', () => {
          if (once && agent.inbox.nextStep.length) {
            once = false;
            throw new Error('promotion flush failed');
          }
        });
      } else {
        const checkpoint = f.store.checkpoint.bind(f.store);
        f.store.checkpoint = async (task, context) => {
          if (task.id === a.id && task.history.some((m) => m.messageId === 'queued'))
            throw new Error('recipient checkpoint failed');
          return checkpoint(task, context);
        };
      }
      await expect(f.inbox.promote('native-test', id, a.id)).rejects.toThrow();
      const expected = failure === 'flush' ? 'TASK_STATE_SUBMITTED' : 'TASK_STATE_CANCELED';
      await expect
        .poll(async () => (await f.rpc('GetTask', { id: b.id })).result.status.state)
        .toBe(expected);
      expect(
        (failure === 'flush' ? agent.inbox.nextTurn : agent.inbox.nextStep).map((m) => m.id),
      ).toEqual([id]);
    },
  );

  it.each(['replacement', 'removal', 'placement'])(
    'recovers promotion after SIGKILL following %s',
    async (stage) => {
      const root = await mkdtemp(join(tmpdir(), 'a2a-transfer-crash-'));
      cleanups.push(() => rm(root, { recursive: true, force: true }));
      crashWorker(root, 'crash fixture persists', stage);
      const admitted = JSON.parse(await readFile(join(root, 'admitted.json'), 'utf8'));
      const restored = await boot({
        root: join(root, 'sessions'),
        store: new SanitizedTaskStore(new FilesystemTaskStore({ root: join(root, 'tasks') })),
      });
      const agent = await restored.inbox.resolve('native-test');
      expect(agent.inbox.nextStep.map((m) => m.id)).toEqual(admitted.ids);
      const waking = await restored.send('wake');
      await restored.completed(admitted.tasks[0].id);
      await restored.completed(waking.id);
      expect(
        (await restored.rpc('GetTask', { id: admitted.tasks[1].id })).result.status.state,
      ).toBe('TASK_STATE_CANCELED');
      const messages = agent.session.snapshotEvents().filter((e) => e.type === 'user/message');
      expect(messages.filter((e) => e.data.id === admitted.ids[0])).toHaveLength(1);
      expect(messages.filter((e) => e.data.content[0]?.text === 'active')).toHaveLength(1);
      expect(restored.adapter.requests).toHaveLength(2);
    },
  );

  it('keeps an existing Goal attributed to its creator when an independent task edits it', async () => {
    const f = await boot({
      script: [
        () => {
          f.ctx.goals.create(f.ctx.agents.get('native-test')!, { objective: 'original' });
          return textResponse('A');
        },
        () => {
          const agent = f.ctx.agents.get('native-test')!,
            goal = f.ctx.goals.get(agent)!;
          f.ctx.goals.edit(
            agent,
            { id: goal.id, revision: goal.revision },
            { objective: 'updated' },
          );
          return textResponse('B');
        },
        () => {
          const agent = f.ctx.agents.get('native-test')!,
            goal = f.ctx.goals.get(agent)!;
          f.ctx.goals.complete(agent, { id: goal.id, revision: goal.revision });
          return textResponse('done');
        },
      ],
    });
    const { default: Goals } = await import('@deepseek-ai/dsh-goal');
    await f.ctx.plugin(Goals);
    await f.ctx.plugin(await import('@deepseek-ai/dsh-goal-round-driver'));
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    f.ctx.on('agent/request', async (detail, next) => {
      if (detail.turn === 1) await gate;
      return next();
    });
    const owners: string[] = [];
    f.ctx.on('a2a/before-step', (detail) => {
      owners.push(detail.taskId);
    });
    const a = await f.send('A');
    const b = await f.send('B');
    release();
    await f.completed(a.id);
    await f.completed(b.id);
    expect(owners).toEqual([a.id, b.id, a.id]);
    expect(f.adapter.requests).toHaveLength(3);
  });

  it('leaves forged Goal rounds subject to the official reservation validation', async () => {
    let forgedId = '';
    const f = await boot({
      script: [
        () => {
          const agent = f.ctx.agents.get('native-test')!;
          const goal = f.ctx.goals.create(agent, { objective: 'original' });
          const forged = createUserMessage({
            content: [{ type: 'text', text: 'forged round' }],
            source: { kind: 'goal', goalId: goal.id, revision: goal.revision, round: 1 },
          });
          forgedId = forged.id;
          agent.followup(forged);
          return textResponse('A');
        },
        () => {
          const agent = f.ctx.agents.get('native-test')!,
            goal = f.ctx.goals.get(agent)!;
          f.ctx.goals.complete(agent, { id: goal.id, revision: goal.revision });
          return textResponse('done');
        },
      ],
    });
    const { default: Goals } = await import('@deepseek-ai/dsh-goal');
    await f.ctx.plugin(Goals);
    await f.ctx.plugin(await import('@deepseek-ai/dsh-goal-round-driver'));
    const task = await f.send('A');
    await expect
      .poll(async () => (await f.rpc('GetTask', { id: task.id })).result.status.state)
      .toBe('TASK_STATE_FAILED');
    const agent = await f.inbox.resolve('native-test');
    expect(
      agent.session
        .snapshotEvents()
        .filter((e) => e.type === 'user/message')
        .some((e) => e.data.id === forgedId),
    ).toBe(false);
    expect(f.adapter.requests).toHaveLength(1);
  });

  it('keeps an independent queued task executable after the active task fails', async () => {
    const f = await boot();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    f.ctx.on('a2a/before-step', async (detail) => {
      if (detail.a2aMessage.messageId === 'A') {
        await gate;
        throw new Error('fail A');
      }
    });
    const a = await f.send('A');
    const b = await f.send('B', { wakeup: false });
    release();
    await expect
      .poll(async () => (await f.rpc('GetTask', { id: a.id })).result.status.state)
      .toBe('TASK_STATE_FAILED');
    expect((await f.rpc('GetTask', { id: b.id })).result.status.state).toBe('TASK_STATE_SUBMITTED');
    const waking = await f.send('wake');
    await f.completed(b.id);
    await f.completed(waking.id);
    const agent = await f.inbox.resolve('native-test');
    expect(
      agent.session
        .snapshotEvents()
        .filter((e) => e.type === 'user/message')
        .map((e) => e.data.content[0].text),
    ).toEqual(['B', 'wake']);
  });

  it('retains independent ownership across permanent session checkpoint failure and restart', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-failed-transfer-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await boot({ root: join(root, 'live'), script: ['hang'] });
    const a = await f.send('A');
    await expect.poll(() => f.adapter.requests.length).toBe(1);
    const b = await f.send('B', { wakeup: false });
    const agent = await f.inbox.resolve('native-test');
    const id = agent.inbox.nextTurn[0].id;
    await f.ctx.parallel('session/flush', agent.session);
    await cp(join(root, 'live'), join(root, 'last-checkpoint'), { recursive: true });
    const remove = f.ctx.on('session/flush', () => {
      throw new Error('session storage unavailable');
    });
    try {
      await expect(f.inbox.promote('native-test', id, a.id)).rejects.toThrow();
    } finally {
      remove();
    }
    expect((await f.rpc('GetTask', { id: b.id })).result.status.state).toBe('TASK_STATE_SUBMITTED');
    expect(agent.inbox.nextTurn.map((m) => m.id)).toEqual([id]);
    const backend = new MemoryTaskStore(),
      call = new ServerCallContext();
    for (const task of [a, b]) await backend.save(await f.store.load(task.id, call), call);
    const restored = await boot({ root: join(root, 'last-checkpoint'), backend });
    const waking = await restored.send('wake');
    await restored.completed(b.id);
    await restored.completed(waking.id);
    expect(restored.adapter.requests).toHaveLength(2);
  });

  it('reports Goal continuation, promotion and local recovery to Langfuse', async () => {
    const live = process.env.DSH_NATIVE_OWNERSHIP_LANGFUSE_LIVE === 'true';
    const captured: unknown[] = [];
    const collector = live ? undefined : await startFakeIngestion(captured);
    if (collector)
      cleanups.push(
        () =>
          new Promise<void>((resolve, reject) =>
            collector.close((error) => (error ? reject(error) : resolve())),
          ),
      );
    const {
      LANGFUSE_PUBLIC_KEY: publicKey,
      LANGFUSE_SECRET_KEY: secretKey,
      LANGFUSE_BASE_URL: baseUrl,
    } = process.env;
    if (live)
      expect(
        publicKey && secretKey && baseUrl,
        'Native ownership live E2E requires LANGFUSE_*',
      ).toBeTruthy();
    const marker = `ci-native-ownership-${process.env.GITHUB_RUN_ID ?? Date.now()}-${randomUUID()}`;
    const fromStartTime = new Date(Date.now() - 60_000).toISOString();
    const telemetry = {
      enabled: true,
      publicKey: live ? publicKey : 'test',
      secretKey: live ? secretKey : 'test',
      baseUrl: live ? baseUrl : `http://127.0.0.1:${collector!.address().port}`,
      captureContent: true,
      traceName: 'dsh-inbox-native-ownership',
      environment: 'ci',
      release: integrationRevision(),
      tags: ['ci', 'scenario:native-ownership', marker],
    };
    const f = await boot({
      contextId: marker,
      langfuse: telemetry,
      script: [
        () => {
          f.ctx.goals.create(f.ctx.agents.get(marker)!, { objective: marker });
          return textResponse('working');
        },
        textResponse('steered'),
        () => {
          const agent = f.ctx.agents.get(marker)!,
            goal = f.ctx.goals.get(agent)!;
          f.ctx.goals.complete(agent, { id: goal.id, revision: goal.revision });
          return textResponse('goal complete');
        },
      ],
    });
    const { default: Goals } = await import('@deepseek-ai/dsh-goal');
    await f.ctx.plugin(Goals);
    await f.ctx.plugin(await import('@deepseek-ai/dsh-goal-round-driver'));
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    f.ctx.on('agent/request', async (detail, next) => {
      if (detail.turn === 1 && detail.step === 1) await gate;
      return next();
    });
    const a = await f.send(`${marker}-A`);
    const b = await f.send(`${marker}-promote`, { wakeup: false });
    const agent = await f.inbox.resolve(marker);
    const nativeId = agent.inbox.nextTurn[0].id;
    try {
      await f.inbox.promote(marker, nativeId, a.id);
    } finally {
      release();
    }
    await f.completed(a.id);
    expect(f.adapter.requests).toHaveLength(3);
    expect(
      agent.session
        .snapshotEvents()
        .filter((e) => e.type === 'user/message' && e.data.id === nativeId),
    ).toHaveLength(1);
    await f.ctx.parallel('session/flush', agent.session);

    const root = await mkdtemp(join(tmpdir(), 'a2a-langfuse-crash-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    crashWorker(root, 'crash fixture persists');
    const admitted = JSON.parse(await readFile(join(root, 'admitted.json'), 'utf8'));
    const restored = await boot({
      root: join(root, 'sessions'),
      store: new SanitizedTaskStore(new FilesystemTaskStore({ root: join(root, 'tasks') })),
      langfuse: telemetry,
    });
    const waking = await restored.send(`${marker}-wake`);
    for (const task of [...admitted.tasks, waking]) await restored.completed(task.id);
    const recovered = await restored.inbox.resolve('native-test');
    await restored.ctx.parallel('session/flush', recovered.session);
    expect(restored.adapter.requests).toHaveLength(3);

    function evaluate(observations, id, state, turns, generations) {
      const root = observations.find(
        (o) => o.name === 'dsh-inbox-native-ownership' && o.metadata?.taskId === id,
      );
      const children = observations.filter(
        (o) => o.name === 'agent:turn' && o.parentObservationId === root?.id,
      );
      const calls = observations.filter(
        (o) =>
          o.type === 'GENERATION' && children.some((turn) => turn.id === o.parentObservationId),
      );
      const problems = [];
      if (!root?.endTime || root.metadata?.taskState !== state)
        problems.push('missing ended task root or final state');
      if (children.length !== turns || children.some((o) => !o.endTime))
        problems.push('wrong task turn ownership');
      if (calls.length !== generations || calls.some((o) => !o.endTime))
        problems.push('wrong model call ownership');
      if (
        id === a.id &&
        !observations.some((o) => o.name === 'inbox:promoted' && o.parentObservationId === root?.id)
      )
        problems.push('missing promotion event');
      return problems;
    }
    for (const [id, state, turns, generations] of [
      [a.id, 'completed', 2, 3],
      [b.id, 'canceled', 0, 0],
      [admitted.tasks[0].id, 'completed', 1, 1],
    ] as const) {
      if (!live)
        expect(evaluate(capturedToObservations(captured), id, state, turns, generations)).toEqual(
          [],
        );
      else {
        const result = await runVerification({
          baseUrl,
          publicKey,
          secretKey,
          fromStartTime,
          toStartTime: new Date(Date.now() + 60_000).toISOString(),
          codeword: id,
          observationName: `inbox:${state}`,
          model: 'mock',
          evaluate: (observations) => evaluate(observations, id, state, turns, generations),
        });
        expect(result.ok, result.state).toBe(true);
        console.log(`Langfuse native ownership ${id}: ${result.state}`);
      }
    }
  }, 900_000);

  it('executes a successful promotion retry once after an earlier checkpoint rollback', async () => {
    const f = await boot();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    f.ctx.on('agent/request', async (detail, next) => {
      if (detail.turn === 1 && detail.step === 1) await gate;
      return next();
    });
    const a = await f.send('A');
    const b = await f.send('B', { wakeup: false });
    const agent = await f.inbox.resolve('native-test');
    const id = agent.inbox.nextTurn[0].id;
    let fail = true;
    const remove = f.ctx.on('session/flush', () => {
      if (fail && agent.inbox.nextStep.length) {
        fail = false;
        throw new Error('first transfer checkpoint failed');
      }
    });
    try {
      await expect(f.inbox.promote('native-test', id, a.id)).rejects.toThrow();
    } finally {
      remove();
    }
    expect(agent.inbox.nextTurn[0].id).toBe(id);
    await f.inbox.promote('native-test', id, a.id);
    release();
    await f.completed(a.id);
    expect((await f.rpc('GetTask', { id: b.id })).result.status.state).toBe('TASK_STATE_CANCELED');
    expect(
      agent.session.snapshotEvents().filter((e) => e.type === 'user/message' && e.data.id === id),
    ).toHaveLength(1);
  });

  it.each(['cancel', 'clear'])(
    'does not restore input when %s wins a failed promotion checkpoint',
    async (action) => {
      const f = await boot({ script: ['hang'] });
      const a = await f.send('A');
      await expect.poll(() => f.adapter.requests.length).toBe(1);
      const b = await f.send('B', { wakeup: false });
      const agent = await f.inbox.resolve('native-test');
      const id = agent.inbox.nextTurn[0].id;
      let reached!: () => void, fail!: () => void;
      const entered = new Promise<void>((resolve) => {
        reached = resolve;
      });
      const failed = new Promise<void>((resolve) => {
        fail = resolve;
      });
      let block = true;
      f.ctx.on('session/flush', async () => {
        if (block && agent.inbox.nextStep.some((m) => m.id === id)) {
          block = false;
          reached();
          await failed;
          throw new Error('promotion checkpoint failed');
        }
      });
      const promotion = f.inbox.promote('native-test', id, a.id).then(
        () => undefined,
        (error) => error,
      );
      await entered;
      if (action === 'cancel') await f.inbox.cancel(b.id);
      else await f.inbox.clear('native-test');
      fail();
      expect(await promotion).toBeInstanceOf(Error);
      expect([...agent.inbox.nextTurn, ...agent.inbox.nextStep].map((m) => m.id)).not.toContain(id);
    },
  );

  it('cancels the active driver while a claimed promotion is waiting for storage', async () => {
    const f = await boot();
    let start!: () => void, finish!: () => void, reached!: () => void;
    const modelGate = new Promise<void>((resolve) => {
      start = resolve;
    });
    const storageGate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const entered = new Promise<void>((resolve) => {
      reached = resolve;
    });
    f.ctx.on('agent/request', async (detail, next) => {
      if (detail.turn === 1 && detail.step === 1) await modelGate;
      return next();
    });
    const a = await f.send('A');
    await f.send('B', { wakeup: false });
    const agent = await f.inbox.resolve('native-test');
    const id = agent.inbox.nextTurn[0].id;
    let once = true;
    f.ctx.on('session/flush', async () => {
      if (once && agent.inbox.nextStep.some((m) => m.id === id)) {
        once = false;
        reached();
        await storageGate;
      }
    });
    const promotion = f.inbox.promote('native-test', id, a.id).catch(() => {});
    await entered;
    start();
    await expect.poll(() => agent.inbox.nextStep.length).toBe(0);
    try {
      await f.inbox.cancel(a.id);
      await expect.poll(() => agent.status, { timeout: 500 }).toBe('idle');
    } finally {
      finish();
      await promotion;
    }
  });
});

describe('graceful retention', () => {
  async function host(
    root: string,
    script: Array<StreamChunk[] | 'hang'> = ['hang'],
    shutdown?: 'cancel',
    telemetry?: Langfuse.LangfusePluginConfig,
  ) {
    const ctx = new Context();
    cleanups.push(() => ctx.fiber.dispose());
    for (const plugin of [
      LlmRuntime,
      SessionStore,
      PersistedSessionDataService,
      SessionProjectionRegistry,
      SystemPrompt,
      ToolRuntime,
      NativeToolRegistry,
      AgentRegistry,
    ])
      await ctx.plugin(plugin);
    await ctx.plugin(JsonlSessionPersistence, {
      root: join(root, 'sessions'),
      compression: 'none',
    });
    await ctx.plugin(AgentLoop);
    if (telemetry) await ctx.plugin(Langfuse, telemetry);
    const adapter = new MockAdapter(script);
    ctx.llm.registerAdapter(['mock'], adapter);
    const port = await freePort();
    const plugin = ctx.plugin(
      A2aPlugin,
      A2aPlugin.Config({
        enabled: true,
        port,
        inbox: { enabled: true, shutdown: shutdown ?? 'retain-pending' },
        taskStore: 'filesystem',
        filesystem: { root: join(root, 'tasks') },
        agent: { provider: 'mock', model: 'mock' },
      }),
    );
    await plugin;
    const rpc = async (method: string, params: unknown) =>
      (
        await fetch(`http://127.0.0.1:${port}/a2a/`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            'A2A-Version': '1.0',
            'A2A-Extensions': INBOX_EXTENSION,
          },
          body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
        })
      ).json();
    const send = async (id: string, controls: Record<string, unknown> = {}, taskId?: string) => {
      const result = await rpc('SendMessage', {
        message: {
          messageId: id,
          role: 'ROLE_USER',
          contextId: 'graceful',
          taskId,
          parts: [{ text: id }],
          metadata: { [INBOX_EXTENSION]: controls },
        },
        configuration: { returnImmediately: true },
      });
      expect(result.error).toBeUndefined();
      return result.result.task;
    };
    return { ctx, adapter, rpc, send, inbox: ctx.a2aInbox, plugin };
  }

  it.each(['execute', 'pause'] as const)(
    'restores the unmodified published JSONL runtime after inbox %s',
    async (operation) => {
      const root = await mkdtemp(join(tmpdir(), 'a2a-pause-restart-'));
      cleanups.push(() => rm(root, { recursive: true, force: true }));
      const first = await host(root, [textResponse('done')]);
      const task = await first.send('first', { wakeup: false });
      if (operation === 'execute') {
        await first.inbox.executePending('graceful');
        await expect
          .poll(async () => (await first.rpc('GetTask', { id: task.id })).result.status.state)
          .toBe('TASK_STATE_COMPLETED');
        await first.send('future', { wakeup: false });
      } else await first.inbox.pause('graceful');
      const agent = await first.inbox.resolve('graceful');
      const expected = structuredClone(agent.inbox.nextTurn);
      await first.ctx.sessions.flush(agent.session);
      await first.ctx.fiber.dispose();
      const second = await host(root);
      const restored = await second.inbox.resolve('graceful');
      expect(restored.inbox.nextTurn).toEqual(expected);
      expect(
        restored.session
          .snapshotEvents()
          .some((event) => String(event.type) === 'agent/inbox/paused'),
      ).toBe(false);
    },
  );

  it.each([false, true])(
    'migrates legacy retained snapshots across two restarts (both keys=%s)',
    async (bothKeys) => {
      const root = await mkdtemp(join(tmpdir(), 'a2a-legacy-retained-'));
      cleanups.push(() => rm(root, { recursive: true, force: true }));
      const canonical = `${INBOX_EXTENSION}#retained-inputs`;
      const legacy =
        'https://github.com/TGYD-helige/dsh-plugins/blob/main/docs/protocol/inbox-v1.md#retained-inputs';
      const first = await host(root);
      const active = await first.send('committed');
      await expect.poll(() => first.adapter.requests.length).toBe(1);
      await first.send('steering', { target: 'next-step' }, active.id);
      const a = await first.send('first', { wakeup: false });
      const b = await first.send('second', { wakeup: false });
      const agent = await first.inbox.resolve('graceful');
      const page = await first.inbox.get('graceful');
      const edited = await first.rpc('inbox/update', {
        contextId: 'graceful',
        id: page.nextTurn[0].id,
        message: { ...page.nextTurn[0].message, parts: [{ text: 'edited first' }] },
      });
      expect(edited.error).toBeUndefined();
      await first.inbox.move('graceful', page.nextTurn[1].id, 0);
      const expected = structuredClone({ step: agent.inbox.nextStep, turn: agent.inbox.nextTurn });
      const committed = agent.session
        .snapshotEvents()
        .find((event) => event.type === 'user/message')!.data;
      await first.inbox.shutdown();
      // Old graceful snapshots can outlive the native queue's teardown splice.
      agent.inbox.clear();
      await first.ctx.sessions.flush(agent.session);
      await first.ctx.fiber.dispose();
      const disk = new FilesystemTaskStore({ root: join(root, 'tasks') });
      const call = new ServerCallContext();
      for (const taskId of [active.id, a.id, b.id]) {
        const task = (await disk.load(taskId, call))!;
        const inputs = JSON.parse(task.metadata![canonical] as string);
        if (taskId === active.id)
          inputs.unshift({ position: -1, target: 'next-turn', message: committed });
        task.metadata![legacy] = JSON.stringify(inputs);
        if (!bothKeys) delete task.metadata![canonical];
        await disk.save(task, call);
      }
      const second = await host(root);
      const restored = await second.inbox.resolve('graceful');
      expect({ step: restored.inbox.nextStep, turn: restored.inbox.nextTurn }).toEqual(expected);
      for (const taskId of [active.id, a.id, b.id]) {
        const saved = await disk.load(taskId, call);
        expect(saved!.metadata).not.toHaveProperty(legacy);
        expect(saved!.metadata).not.toHaveProperty(canonical);
      }
      await second.ctx.fiber.dispose();
      const third = await host(root);
      const again = await third.inbox.resolve('graceful');
      expect({ step: again.inbox.nextStep, turn: again.inbox.nextTurn }).toEqual(expected);
      expect(
        again.session.snapshotEvents().filter((event) => event.type === 'user/message'),
      ).toHaveLength(1);
    },
  );

  it.each([false, true])(
    'resumes a terminal legacy retained snapshot once (cleanup failure=%s)',
    async (failCleanup) => {
      const root = await mkdtemp(join(tmpdir(), 'a2a-legacy-resume-'));
      cleanups.push(() => rm(root, { recursive: true, force: true }));
      const canonical = `${INBOX_EXTENSION}#retained-inputs`;
      const legacy =
        'https://github.com/TGYD-helige/dsh-plugins/blob/main/docs/protocol/inbox-v1.md#retained-inputs';
      const first = await host(root);
      const task = await first.send('resume input', { wakeup: false });
      const agent = await first.inbox.resolve('graceful');
      const nativeId = agent.inbox.nextTurn[0].id;
      await first.inbox.shutdown();
      agent.inbox.clear();
      await first.ctx.sessions.flush(agent.session);
      await first.ctx.fiber.dispose();
      const disk = new FilesystemTaskStore({ root: join(root, 'tasks') });
      const call = new ServerCallContext();
      const previous = (await disk.load(task.id, call))!;
      previous.metadata![legacy] = previous.metadata![canonical];
      delete previous.metadata![canonical];
      previous.status!.state = TaskState.TASK_STATE_CANCELED;
      await disk.save(previous, call);
      let second = await host(root, [textResponse('resumed')]);
      let resumed: string;
      if (failCleanup) {
        const save = FilesystemTaskStore.prototype.save;
        const failure = vi
          .spyOn(FilesystemTaskStore.prototype, 'save')
          .mockImplementation(async function (snapshot, context) {
            if (snapshot.id === task.id && !snapshot.metadata?.[legacy])
              throw new Error('source cleanup failed');
            await save.call(this, snapshot, context);
          });
        try {
          await expect(second.inbox.resume('graceful', task.id)).rejects.toThrow(
            'source cleanup failed',
          );
        } finally {
          failure.mockRestore();
        }
        await second.ctx.fiber.dispose();
        second = await host(root, [textResponse('resumed')]);
        const recovered = await second.inbox.resolve('graceful');
        const source = recovered.inbox.nextTurn[0].source;
        expect(source.kind).toBe('a2a');
        resumed = source.kind === 'a2a' ? source.taskId : '';
        await second.inbox.executePending('graceful');
        await expect
          .poll(async () => (await second.rpc('GetTask', { id: resumed })).result.status.state)
          .toBe('TASK_STATE_COMPLETED');
        expect(await second.inbox.resume('graceful', task.id)).toBe(resumed);
      } else resumed = await second.inbox.resume('graceful', task.id);
      expect(resumed).not.toBe(task.id);
      await expect
        .poll(async () => (await second.rpc('GetTask', { id: resumed })).result.status.state)
        .toBe('TASK_STATE_COMPLETED');
      const restored = await second.inbox.resolve('graceful');
      const messages = restored.session
        .snapshotEvents()
        .filter((event) => event.type === 'user/message');
      expect(messages.map((event) => event.data.id)).toEqual([nativeId]);
      expect(messages[0].data.source).toMatchObject({ kind: 'a2a', taskId: resumed });
      const replacement = await disk.load(resumed, call);
      expect(replacement!.history[0].referenceTaskIds).toContain(task.id);
      for (const id of [task.id, resumed]) {
        const saved = await disk.load(id, call);
        expect(saved!.metadata).not.toHaveProperty(legacy);
        expect(saved!.metadata).not.toHaveProperty(canonical);
      }
      await second.ctx.fiber.dispose();
      const third = await host(root);
      const again = await third.inbox.resolve('graceful');
      expect(again.inbox.hasPending).toBe(false);
      expect(
        again.session.snapshotEvents().filter((event) => event.type === 'user/message'),
      ).toHaveLength(1);
      await expect(third.inbox.resume('graceful', task.id)).rejects.toThrow('no retained input');
    },
  );

  it('drains a completed cancel-mode host without flushing detached session writers', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-cancel-host-stop-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await host(root, [textResponse('done')], 'cancel');
    const task = await first.send('complete');
    await expect
      .poll(async () => (await first.rpc('GetTask', { id: task.id })).result.status.state)
      .toBe('TASK_STATE_COMPLETED');
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      await first.ctx.fiber.dispose();
      expect(
        errors.mock.calls.filter(([message]) => String(message).includes('[dsh-a2a]')),
      ).toEqual([]);
    } finally {
      errors.mockRestore();
    }
  });

  it('retains unclaimed steering and independent turns through public plugin disposal', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-graceful-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await host(root);
    const active = await first.send('active');
    await expect.poll(() => first.adapter.requests.length).toBe(1);
    await first.send('steer', { target: 'next-step' }, active.id);
    const future = await first.send('future', { wakeup: false });
    const original = await first.inbox.resolve('graceful');
    await expect.poll(() => original.inbox.nextTurn.length).toBe(1);
    await first.ctx.parallel('session/flush', original.session);
    const ids = [...original.inbox.nextStep, ...original.inbox.nextTurn].map((m) => m.id);
    await first.ctx.fiber.dispose();
    const second = await host(
      root,
      Array.from({ length: 4 }, () => textResponse('done')),
    );
    const agent = await second.inbox.resolve('graceful');
    expect([...agent.inbox.nextStep, ...agent.inbox.nextTurn].map((m) => m.id)).toEqual(ids);
    expect((await second.rpc('GetTask', { id: active.id })).result.status.state).not.toBe(
      'TASK_STATE_CANCELED',
    );
    expect((await second.rpc('GetTask', { id: future.id })).result.status.state).not.toBe(
      'TASK_STATE_CANCELED',
    );
    await second.send('wake');
    await expect
      .poll(() => agent.session.snapshotEvents().filter((e) => e.type === 'user/message').length)
      .toBe(4);
    const messages = agent.session.snapshotEvents().filter((e) => e.type === 'user/message');
    expect(messages.map((e) => e.data.content[0].text)).toEqual([
      'active',
      'steer',
      'future',
      'wake',
    ]);
    expect(messages.slice(1, 3).map((e) => e.data.id)).toEqual(ids);
    expect(messages.slice(1, 3).map((e) => JSON.parse(e.data.source.message).messageId)).toEqual([
      'steer',
      'future',
    ]);
  });

  it.each(['replace', 'splice', 'remove', 'move', 'promoted-move', 'promoted-remove'] as const)(
    'preserves public inbox %s changes across graceful restart',
    async (action) => {
      const root = await mkdtemp(join(tmpdir(), 'a2a-public-edit-'));
      cleanups.push(() => rm(root, { recursive: true, force: true }));
      const first = await host(root);
      const active = await first.send('active');
      await expect.poll(() => first.adapter.requests.length).toBe(1);
      await first.send('steer', { target: 'next-step' }, active.id);
      await first.send('first', { wakeup: false });
      await first.send('second', { wakeup: false });
      const agent = await first.inbox.resolve('graceful');
      await expect.poll(() => agent.inbox.nextTurn.length).toBe(2);
      if (action === 'promoted-move' || action === 'promoted-remove') {
        const original = agent.inbox.nextTurn[0];
        await first.inbox.promote('graceful', original.id, active.id);
        const index = agent.inbox.nextStep.findIndex((m) => m.id === original.id);
        const [message] = agent.inbox.splice('next-step', index, 1, []);
        agent.inbox.append('next-turn', message);
        if (action === 'promoted-remove') agent.inbox.remove(message.id);
      } else if (action === 'replace') {
        const original = agent.inbox.nextTurn[0];
        agent.inbox.replace(original.id, {
          ...original,
          content: [{ type: 'text', text: 'edited' }],
          source: {
            ...original.source,
            applicationIdentity: { tenant: 'test-tenant', billing: 'edited-owner' },
          },
        });
      } else if (action === 'splice') {
        agent.inbox.splice('next-turn', 0, 2, [...agent.inbox.nextTurn].reverse());
      } else if (action === 'move') {
        const [message] = agent.inbox.splice('next-turn', 0, 1, []);
        agent.inbox.append('next-step', message);
      } else agent.inbox.remove(agent.inbox.nextStep[0].id);
      await first.ctx.parallel('session/flush', agent.session);
      const expected = structuredClone({ step: agent.inbox.nextStep, turn: agent.inbox.nextTurn });
      await first.ctx.fiber.dispose();
      const second = await host(root);
      const restored = await second.inbox.resolve('graceful');
      expect({ step: restored.inbox.nextStep, turn: restored.inbox.nextTurn }).toEqual(expected);
    },
  );

  it('freezes edited input before shutdown checkpoints await storage', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-retention-freeze-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await host(root);
    await first.send('parked', { wakeup: false });
    const agent = await first.inbox.resolve('graceful');
    await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);
    const original = agent.inbox.nextTurn[0];
    agent.inbox.replace(original.id, {
      ...original,
      content: [{ type: 'text', text: 'final edit' }],
    });
    await first.ctx.parallel('session/flush', agent.session);
    let release!: () => void;
    let blocked = false;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const flush = first.ctx.sessionPersistence.flush.bind(first.ctx.sessionPersistence);
    const barrier = vi
      .spyOn(first.ctx.sessionPersistence, 'flush')
      .mockImplementationOnce(async () => {
        blocked = true;
        await gate;
        await flush();
      });
    const stopping = first.plugin.dispose();
    try {
      await expect.poll(() => blocked).toBe(true);
      agent.inbox.replace(original.id, {
        ...original,
        content: [{ type: 'text', text: 'late cleanup edit' }],
      });
    } finally {
      release();
    }
    try {
      await stopping;
    } finally {
      barrier.mockRestore();
    }
    const second = await host(root);
    const restored = await second.inbox.resolve('graceful');
    expect(restored.inbox.nextTurn.map((m) => m.content[0].text)).toEqual(['final edit']);
  });

  it.each(['cancel', 'clear'] as const)(
    'does not resurrect input after explicit %s',
    async (action) => {
      const root = await mkdtemp(join(tmpdir(), 'a2a-graceful-terminal-'));
      cleanups.push(() => rm(root, { recursive: true, force: true }));
      const first = await host(root);
      const active = await first.send('active');
      await expect.poll(() => first.adapter.requests.length).toBe(1);
      await first.send('steer', { target: 'next-step' }, active.id);
      const future = await first.send('future', { wakeup: false });
      const agent = await first.inbox.resolve('graceful');
      await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);
      if (action === 'cancel') {
        await first.rpc('CancelTask', { id: active.id });
        await first.rpc('CancelTask', { id: future.id });
      } else await first.ctx.a2aTasks.clearContext('graceful');
      await first.ctx.fiber.dispose();
      const second = await host(root);
      const restored = await second.inbox.resolve('graceful');
      expect([...restored.inbox.nextStep, ...restored.inbox.nextTurn]).toEqual([]);
      if (action === 'cancel')
        for (const task of [active, future])
          expect((await second.rpc('GetTask', { id: task.id })).result.status.state).toBe(
            'TASK_STATE_CANCELED',
          );
      expect(second.adapter.requests).toHaveLength(0);
    },
  );

  it('uses the persistence barrier when event listeners unload before the inbox', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-graceful-barrier-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await host(root);
    await first.send('parked', { wakeup: false });
    const agent = await first.inbox.resolve('graceful');
    await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);
    await first.ctx.parallel('session/flush', agent.session);
    // This listener models a late durability hook whose owner has already unloaded.
    first.ctx.on('session/flush', () => {
      throw new Error('session event owner already unloaded');
    });
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      await first.ctx.fiber.dispose();
      expect(errors.mock.calls.filter((args) => String(args[0]).includes('[dsh-a2a]'))).toEqual([]);
    } finally {
      errors.mockRestore();
    }
    const second = await host(root);
    const restored = await second.inbox.resolve('graceful');
    expect(restored.inbox.nextTurn.map((m) => m.content[0].text)).toEqual(['parked']);
  });

  it('keeps default shutdown terminal and never replays a consumed active call', async () => {
    for (const shutdown of ['cancel', undefined] as const) {
      const root = await mkdtemp(join(tmpdir(), 'a2a-graceful-active-'));
      cleanups.push(() => rm(root, { recursive: true, force: true }));
      const first = await host(root, ['hang'], shutdown);
      const active = await first.send('active');
      await expect.poll(() => first.adapter.requests.length).toBe(1);
      const agent = await first.inbox.resolve('graceful');
      await first.ctx.parallel('session/flush', agent.session);
      if (shutdown === 'cancel') {
        await first.send('future', { wakeup: false });
        await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);
      }
      await first.ctx.fiber.dispose();
      const second = await host(root);
      const restored = await second.inbox.resolve('graceful');
      expect([...restored.inbox.nextStep, ...restored.inbox.nextTurn]).toEqual([]);
      expect((await second.rpc('GetTask', { id: active.id })).result.status.state).toBe(
        shutdown === 'cancel' ? 'TASK_STATE_CANCELED' : 'TASK_STATE_FAILED',
      );
      expect(second.adapter.requests).toHaveLength(0);
    }
  });

  it('retains an independent input deferred from a mixed recovered batch', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-graceful-deferred-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await host(root);
    const active = await first.send('active');
    await expect.poll(() => first.adapter.requests.length).toBe(1);
    await first.send('steer', { target: 'next-step' }, active.id);
    const future = await first.send('future', { wakeup: false });
    await expect
      .poll(async () => (await first.inbox.resolve('graceful')).inbox.nextTurn.length)
      .toBe(1);
    await first.ctx.fiber.dispose();
    const second = await host(root);
    const before = await second.inbox.resolve('graceful');
    expect(before.inbox.nextStep.map((m) => m.content[0].text)).toEqual(['steer']);
    expect(before.inbox.nextTurn.map((m) => m.content[0].text)).toEqual(['future']);
    await second.send('wake-2');
    await expect.poll(() => second.adapter.requests.length).toBe(1);
    const selected = await second.inbox.resolve('graceful');
    expect(selected.inbox.nextTurn.map((m) => m.content[0].text)).toContain('future');
    await second.ctx.fiber.dispose();
    const third = await host(
      root,
      Array.from({ length: 4 }, () => textResponse('done')),
    );
    const recovered = await third.inbox.resolve('graceful');
    expect(recovered.inbox.nextTurn.map((m) => m.content[0].text)).toContain('future');
    await third.send('wake-3');
    await expect
      .poll(async () => (await third.rpc('GetTask', { id: future.id })).result.status.state)
      .toBe('TASK_STATE_COMPLETED');
    expect(
      recovered.session
        .snapshotEvents()
        .filter((e) => e.type === 'user/message' && e.data.content[0].text === 'future'),
    ).toHaveLength(1);
  });

  it('retains transferred ownership when shutdown interrupts a promotion checkpoint', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-graceful-promotion-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await host(root);
    const active = await first.send('active');
    await expect.poll(() => first.adapter.requests.length).toBe(1);
    const former = await first.send('promote', { wakeup: false });
    const agent = await first.inbox.resolve('graceful');
    await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let blocked = false;
    first.ctx.on('session/flush', async (session) => {
      if (session === agent.session && agent.inbox.nextStep.length && !blocked) {
        blocked = true;
        await gate;
      }
    });
    const promoting = first.inbox.promote('graceful', agent.inbox.nextTurn[0].id, active.id);
    const result = promoting.catch((error) => error);
    await expect.poll(() => blocked).toBe(true);
    const stopping = first.ctx.fiber.dispose();
    release();
    await result;
    await stopping;
    const second = await host(
      root,
      Array.from({ length: 3 }, () => textResponse('done')),
    );
    const restored = await second.inbox.resolve('graceful');
    expect(restored.inbox.nextStep.map((m) => m.source.taskId)).toEqual([active.id]);
    await second.send('wake');
    await expect
      .poll(async () => (await second.rpc('GetTask', { id: active.id })).result.status.state)
      .toBe('TASK_STATE_COMPLETED');
    expect((await second.rpc('GetTask', { id: former.id })).result.status.state).toMatch(
      /CANCELED|FAILED/,
    );
    expect(
      restored.session
        .snapshotEvents()
        .filter((e) => e.type === 'user/message' && e.data.content[0].text === 'promote'),
    ).toHaveLength(1);
  });

  it('reports gracefully recovered work to Langfuse', async () => {
    const live = process.env.DSH_GRACEFUL_RETENTION_LANGFUSE_LIVE === 'true';
    const captured: unknown[] = [];
    const collector = live ? undefined : await startFakeIngestion(captured);
    if (collector)
      cleanups.push(
        () =>
          new Promise<void>((resolve, reject) =>
            collector.close((error) => (error ? reject(error) : resolve())),
          ),
      );
    const {
      LANGFUSE_PUBLIC_KEY: publicKey,
      LANGFUSE_SECRET_KEY: secretKey,
      LANGFUSE_BASE_URL: baseUrl,
    } = process.env;
    if (live)
      expect(
        publicKey && secretKey && baseUrl,
        'Graceful retention live E2E requires LANGFUSE_*',
      ).toBeTruthy();
    const fromStartTime = new Date(Date.now() - 60_000).toISOString();
    const telemetry = {
      enabled: true,
      publicKey: live ? publicKey : 'test',
      secretKey: live ? secretKey : 'test',
      baseUrl: live ? baseUrl : `http://127.0.0.1:${collector!.address().port}`,
      captureContent: true,
      traceName: 'dsh-inbox-graceful-retention',
      environment: 'ci',
      release: integrationRevision(),
      tags: ['ci', 'scenario:graceful-retention'],
    };
    const root = await mkdtemp(join(tmpdir(), 'a2a-graceful-langfuse-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await host(root);
    const active = await first.send('active');
    await expect.poll(() => first.adapter.requests.length).toBe(1);
    await first.send('steer', { target: 'next-step' }, active.id);
    const future = await first.send('future', { wakeup: false });
    await expect
      .poll(async () => (await first.inbox.resolve('graceful')).inbox.nextTurn.length)
      .toBe(1);
    await first.ctx.fiber.dispose();
    const second = await host(
      root,
      Array.from({ length: 4 }, () => textResponse('done')),
      undefined,
      telemetry,
    );
    const agent = await second.inbox.resolve('graceful');
    await second.send('wake');
    for (const task of [active, future])
      await expect
        .poll(async () => (await second.rpc('GetTask', { id: task.id })).result.status.state, {
          timeout: live ? 15_000 : 1_000,
        })
        .toBe('TASK_STATE_COMPLETED');
    await second.ctx.parallel('session/flush', agent.session);
    for (const task of [active, future]) {
      const evaluate = (observations) => {
        const root = observations.find(
          (o) => o.name === 'dsh-inbox-graceful-retention' && o.metadata?.taskId === task.id,
        );
        const turns = observations.filter(
          (o) => o.name === 'agent:turn' && o.parentObservationId === root?.id,
        );
        const calls = observations.filter(
          (o) => o.type === 'GENERATION' && turns.some((t) => t.id === o.parentObservationId),
        );
        return root?.endTime &&
          root.metadata?.taskState === 'completed' &&
          turns.length === 1 &&
          calls.length === 1 &&
          calls[0].endTime
          ? []
          : ['missing ended recovery task/turn/generation'];
      };
      if (!live) expect(evaluate(capturedToObservations(captured))).toEqual([]);
      else {
        const result = await runVerification({
          baseUrl,
          publicKey,
          secretKey,
          fromStartTime,
          toStartTime: new Date(Date.now() + 60_000).toISOString(),
          codeword: task.id,
          observationName: 'inbox:completed',
          model: 'mock',
          evaluate,
        });
        expect(result.ok, result.state).toBe(true);
        console.log(`Langfuse graceful retention ${task.id}: ${result.state}`);
      }
    }
  }, 900_000);

  it.skipIf(!process.env.A2A_GRACEFUL_ROOT)(
    'graceful child fixture checkpoints SIGTERM',
    async () => {
      const root = process.env.A2A_GRACEFUL_ROOT!;
      const first = await host(root);
      const active = await first.send('active');
      await expect.poll(() => first.adapter.requests.length).toBe(1);
      const promoted = await first.send('promoted', { wakeup: false });
      const agent = await first.inbox.resolve('graceful');
      await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);
      await first.inbox.promote('graceful', agent.inbox.nextTurn[0].id, active.id);
      const future = await first.send('future', { wakeup: false });
      await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);
      await first.ctx.parallel('session/flush', agent.session);
      const ids = [...agent.inbox.nextStep, ...agent.inbox.nextTurn].map((m) => m.id);
      await writeFile(
        join(root, 'graceful-admitted.json'),
        JSON.stringify({ active, promoted, future, ids }),
      );
      const stopped = new Promise<void>((resolve, reject) => {
        process.once('SIGTERM', () => {
          void first.ctx.fiber.dispose().then(resolve, reject);
        });
      });
      process.kill(process.pid, 'SIGTERM');
      await stopped;
    },
  );

  it('recovers promoted and future input after SIGTERM and a second graceful restart', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-graceful-child-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const child = spawnSync(
      process.execPath,
      [
        fileURLToPath(new URL('../check-inbox.mjs', import.meta.url)),
        '-t',
        'graceful child fixture',
      ],
      {
        env: { ...process.env, A2A_GRACEFUL_ROOT: root },
        encoding: 'utf8',
        timeout: 10000,
      },
    );
    expect(child.error, child.stdout + child.stderr).toBeUndefined();
    expect(child.status, child.stdout + child.stderr).toBe(0);
    const admitted = JSON.parse(await readFile(join(root, 'graceful-admitted.json'), 'utf8'));
    const second = await host(root);
    expect(await second.inbox.recoveryCandidates()).toEqual(['graceful']);
    expect(second.adapter.requests).toHaveLength(0);
    const restored = await second.inbox.resolve('graceful');
    expect([...restored.inbox.nextStep, ...restored.inbox.nextTurn].map((m) => m.id)).toEqual(
      admitted.ids,
    );
    await second.ctx.fiber.dispose();
    const third = await host(
      root,
      Array.from({ length: 4 }, () => textResponse('done')),
    );
    expect(await third.inbox.recoveryCandidates()).toEqual(['graceful']);
    expect(third.adapter.requests).toHaveLength(0);
    const agent = await third.inbox.resolve('graceful');
    expect([...agent.inbox.nextStep, ...agent.inbox.nextTurn].map((m) => m.id)).toEqual(
      admitted.ids,
    );
    await third.send('wake');
    await expect
      .poll(
        async () => (await third.rpc('GetTask', { id: admitted.future.id })).result.status.state,
      )
      .toBe('TASK_STATE_COMPLETED');
    expect((await third.rpc('GetTask', { id: admitted.active.id })).result.status.state).toBe(
      'TASK_STATE_COMPLETED',
    );
    expect((await third.rpc('GetTask', { id: admitted.promoted.id })).result.status.state).toBe(
      'TASK_STATE_CANCELED',
    );
    const messages = agent.session.snapshotEvents().filter((e) => e.type === 'user/message');
    expect(messages.map((e) => e.data.content[0].text)).toEqual([
      'active',
      'promoted',
      'future',
      'wake',
    ]);
    expect(await third.inbox.recoveryCandidates()).toEqual([]);
    expect(messages.slice(1, 3).map((e) => e.data.id)).toEqual(admitted.ids);
    expect(messages.slice(1, 3).map((e) => JSON.parse(e.data.source.message).messageId)).toEqual([
      'promoted',
      'future',
    ]);
    await third.ctx.fiber.dispose();
    const fourth = await host(root);
    const empty = await fourth.inbox.resolve('graceful');
    expect([...empty.inbox.nextStep, ...empty.inbox.nextTurn]).toEqual([]);
    expect(fourth.adapter.requests).toHaveLength(0);
  });

  it.each(['active', 'deferred'] as const)(
    'canceling either task in a mixed claim during systemPrompt.assemble completes the surviving task once (%s)',
    async (cancelTarget) => {
      const root = await mkdtemp(join(tmpdir(), `a2a-mixed-cancel-${cancelTarget}-`));
      cleanups.push(() => rm(root, { recursive: true, force: true }));
      const f = await host(root, [textResponse('done')], 'cancel');
      const taskA = await f.send('steer-A', { wakeup: false });
      const taskB = await f.send('turn-B', { wakeup: false });
      const agent = await f.inbox.resolve('graceful');
      await expect.poll(() => agent.inbox.nextTurn.length).toBe(2);

      // Move A to next-step so DSH claims both A (next-step) and B (next-turn) in one batch.
      const [msgA] = agent.inbox.nextTurn;
      agent.inbox.remove(msgA.id);
      agent.inbox.append('next-step', msgA);

      let releaseAssemble!: () => void;
      const assemble = f.ctx.systemPrompt.assemble.bind(f.ctx.systemPrompt);
      let gated = true;
      f.ctx.systemPrompt.assemble = async (...args) => {
        if (gated) {
          gated = false;
          await new Promise<void>((resolve) => {
            releaseAssemble = resolve;
          });
        }
        return assemble(...args);
      };

      await f.inbox.wake('graceful');
      await expect.poll(() => typeof releaseAssemble).toBe('function');

      const cancelId = cancelTarget === 'active' ? taskA.id : taskB.id;
      const survivorId = cancelTarget === 'active' ? taskB.id : taskA.id;
      try {
        expect((await f.rpc('CancelTask', { id: cancelId })).result.status.state).toBe(
          'TASK_STATE_CANCELED',
        );
      } finally {
        releaseAssemble();
      }

      if (cancelTarget === 'active') {
        await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);
        await f.inbox.wake('graceful');
      }

      await expect
        .poll(async () => (await f.rpc('GetTask', { id: survivorId })).result.status.state)
        .toBe('TASK_STATE_COMPLETED');
      expect((await f.rpc('GetTask', { id: cancelId })).result.status.state).toBe(
        'TASK_STATE_CANCELED',
      );
      expect(f.adapter.requests).toHaveLength(1);
      const userMessages = agent.session
        .snapshotEvents()
        .filter((event) => event.type === 'user/message');
      expect(userMessages).toHaveLength(1);
      expect(userMessages[0].data.content[0].text).toBe(
        cancelTarget === 'active' ? 'turn-B' : 'steer-A',
      );
    },
  );

  it('honors a single wake requested during a canceled mixed-claim turn while preserving expectedIds', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-mixed-cancel-early-wake-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await host(root, [textResponse('done')], 'cancel');
    const taskA = await f.send('steer-A', { wakeup: false });
    const taskB = await f.send('turn-B', { wakeup: false });
    const agent = await f.inbox.resolve('graceful');
    await expect.poll(() => agent.inbox.nextTurn.length).toBe(2);

    const [msgA, msgB] = agent.inbox.nextTurn;
    agent.inbox.remove(msgA.id);
    agent.inbox.append('next-step', msgA);

    let releaseAssemble!: () => void;
    const assemble = f.ctx.systemPrompt.assemble.bind(f.ctx.systemPrompt);
    let gated = true;
    f.ctx.systemPrompt.assemble = async (...args) => {
      if (gated) {
        gated = false;
        await new Promise<void>((resolve) => {
          releaseAssemble = resolve;
        });
      }
      return assemble(...args);
    };

    await f.inbox.wake('graceful');
    await expect.poll(() => typeof releaseAssemble).toBe('function');

    // Await CancelTask(A) while assembly is still gated, then wake BEFORE releasing assembly.
    expect((await f.rpc('CancelTask', { id: taskA.id })).result.status.state).toBe(
      'TASK_STATE_CANCELED',
    );
    // An unrelated expectedIds filter must be ignored and not latch a deferred wake.
    expect(await f.inbox.wake('graceful', new Set(['unrelated-id']))).toEqual([]);
    // Matching expectedIds (or unfiltered wake) latches a single wake for B once turn/end restores it.
    expect(await f.inbox.wake('graceful', new Set([msgB.id]))).toEqual([]);
    releaseAssemble();

    await expect
      .poll(async () => (await f.rpc('GetTask', { id: taskB.id })).result.status.state)
      .toBe('TASK_STATE_COMPLETED');
    expect((await f.rpc('GetTask', { id: taskA.id })).result.status.state).toBe(
      'TASK_STATE_CANCELED',
    );
    expect(f.adapter.requests).toHaveLength(1);
    const userMessages = agent.session
      .snapshotEvents()
      .filter((event) => event.type === 'user/message');
    expect(userMessages).toHaveLength(1);
    expect(userMessages[0].data.content[0].text).toBe('turn-B');
  });

  it('preserves and retries the deferred owner when mixed-owner split prepend fails once', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-mixed-split-prepend-fail-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await host(root, [textResponse('done-B')], 'cancel');
    const taskA = await f.send('steer-A', { wakeup: false });
    const taskB = await f.send('turn-B', { wakeup: false });
    const agent = await f.inbox.resolve('graceful');
    await expect.poll(() => agent.inbox.nextTurn.length).toBe(2);

    const [msgA] = agent.inbox.nextTurn;
    agent.inbox.remove(msgA.id);
    agent.inbox.append('next-step', msgA);

    let failOnce = true;
    const realPrepend = agent.inbox.prepend.bind(agent.inbox);
    agent.inbox.prepend = ((target, message) => {
      if (failOnce) {
        failOnce = false;
        throw new Error('transient split prepend failure');
      }
      return realPrepend(target, message);
    }) as typeof agent.inbox.prepend;

    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      await f.inbox.wake('graceful');
      await expect
        .poll(async () => (await f.rpc('GetTask', { id: taskA.id })).result.status.state)
        .toBe('TASK_STATE_FAILED');
      await agent.whenIdle();

      expect((await f.rpc('GetTask', { id: taskB.id })).result.status.state).toBe(
        'TASK_STATE_SUBMITTED',
      );
      await f.inbox.wake('graceful');
      await expect
        .poll(async () => (await f.rpc('GetTask', { id: taskB.id })).result.status.state)
        .toBe('TASK_STATE_COMPLETED');
      expect(f.adapter.requests).toHaveLength(1);
      const userMessages = agent.session
        .snapshotEvents()
        .filter((event) => event.type === 'user/message');
      expect(userMessages).toHaveLength(1);
      expect(userMessages[0].data.content[0].text).toBe('turn-B');
    } finally {
      errors.mockRestore();
    }
  });

  it('does not leak a deferred wake from a failed requeue into a later mixed-claim batch', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-mixed-cancel-two-batch-wake-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await host(root, [textResponse('done-B'), textResponse('done-D')], 'cancel');
    const agent = await f.inbox.resolve('graceful');

    let releaseAssemble: (() => void) | undefined;
    const assemble = f.ctx.systemPrompt.assemble.bind(f.ctx.systemPrompt);
    let gateNext = false;
    f.ctx.systemPrompt.assemble = async (...args) => {
      if (gateNext) {
        gateNext = false;
        await new Promise<void>((resolve) => {
          releaseAssemble = resolve;
        });
      }
      return assemble(...args);
    };

    // Batch 1: A (next-step) + B (next-turn), cancel A, request unfiltered wake, fail B's first prepend once.
    const taskA = await f.send('steer-A', { wakeup: false });
    const taskB = await f.send('turn-B', { wakeup: false });
    await expect.poll(() => agent.inbox.nextTurn.length).toBe(2);
    const [msgA] = agent.inbox.nextTurn;
    agent.inbox.remove(msgA.id);
    agent.inbox.append('next-step', msgA);

    gateNext = true;
    await f.inbox.wake('graceful');
    await expect.poll(() => typeof releaseAssemble).toBe('function');

    expect((await f.rpc('CancelTask', { id: taskA.id })).result.status.state).toBe(
      'TASK_STATE_CANCELED',
    );
    expect(await f.inbox.wake('graceful')).toEqual([]);

    // Force returnClaims + first requeue prepend to fail once so deferred wake does not run on batch 1.
    let failPrepend = true;
    const realPrepend = agent.inbox.prepend.bind(agent.inbox);
    agent.inbox.prepend = ((target, message) => {
      if (failPrepend) {
        failPrepend = false;
        throw new Error('transient batch-1 prepend failure');
      }
      return realPrepend(target, message);
    }) as typeof agent.inbox.prepend;

    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      releaseAssemble!();
      releaseAssemble = undefined;
      await agent.whenIdle();

      // Explicitly wake B to completion if batch-1 deferred wake was interrupted.
      if ((await f.rpc('GetTask', { id: taskB.id })).result.status.state !== 'TASK_STATE_COMPLETED')
        await f.inbox.wake('graceful');
      await expect
        .poll(async () => (await f.rpc('GetTask', { id: taskB.id })).result.status.state)
        .toBe('TASK_STATE_COMPLETED');
      await agent.whenIdle();

      // Batch 2: C (next-step) + D (next-turn), cancel C during assembly with NO wake issued.
      const taskC = await f.send('steer-C', { wakeup: false });
      const taskD = await f.send('turn-D', { wakeup: false });
      await expect.poll(() => agent.inbox.nextTurn.length).toBe(2);
      const [msgC] = agent.inbox.nextTurn;
      agent.inbox.remove(msgC.id);
      agent.inbox.append('next-step', msgC);

      gateNext = true;
      await f.inbox.wake('graceful');
      await expect.poll(() => typeof releaseAssemble).toBe('function');
      expect((await f.rpc('CancelTask', { id: taskC.id })).result.status.state).toBe(
        'TASK_STATE_CANCELED',
      );
      releaseAssemble!();
      releaseAssemble = undefined;
      await agent.whenIdle();
      await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);

      // D must remain SUBMITTED (not auto-woken by batch 1's old deferred wake).
      expect((await f.rpc('GetTask', { id: taskD.id })).result.status.state).toBe(
        'TASK_STATE_SUBMITTED',
      );
      expect(f.adapter.requests).toHaveLength(1);
    } finally {
      errors.mockRestore();
    }
  });

  it('does not duplicate an in-flight claimed input when wake is called before unconfirmed admission flush settles', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-wake-inflight-unconfirmed-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await host(root, [textResponse('done-A'), textResponse('done-B')], 'cancel');
    const agent = await f.inbox.resolve('graceful');

    let releaseA!: () => void;
    let holdA = true;
    f.ctx.on('a2a/before-step', async () => {
      if (holdA) {
        holdA = false;
        await new Promise<void>((resolve) => {
          releaseA = resolve;
        });
      }
    });

    const taskA = await f.send('turn-A');
    await expect.poll(() => typeof releaseA).toBe('function');

    // Gate B's admission flush while A is held in before-step.
    let releaseFlushB!: () => void;
    let gateFlushB = true;
    const realFlush = f.ctx.sessions.flush.bind(f.ctx.sessions);
    const flushSpy = vi.spyOn(f.ctx.sessions, 'flush').mockImplementation(async (session) => {
      if (gateFlushB) {
        gateFlushB = false;
        await new Promise<void>((resolve) => {
          releaseFlushB = resolve;
        });
      }
      return realFlush(session);
    });

    let bClaimed = false;
    f.ctx.on('agent/inbox/claimed', ({ message }) => {
      if (message.content[0]?.type === 'text' && message.content[0].text === 'turn-B')
        bClaimed = true;
    });

    try {
      const sendingB = f.send('turn-B');
      await expect.poll(() => typeof releaseFlushB).toBe('function');

      // Release A so the driver finishes A and claims B while B's admission flush is still gated.
      releaseA();
      await expect.poll(() => bClaimed).toBe(true);
      expect(agent.status).toBe('running');

      // Calling wake while B is claimed and unconfirmed (run.active is still empty) must not duplicate B.
      await f.inbox.wake('graceful');
      releaseFlushB();
      const taskB = await sendingB;

      await expect
        .poll(async () => (await f.rpc('GetTask', { id: taskB.id })).result.status.state)
        .toBe('TASK_STATE_COMPLETED');
      expect((await f.rpc('GetTask', { id: taskA.id })).result.status.state).toBe(
        'TASK_STATE_COMPLETED',
      );
      expect(f.adapter.requests).toHaveLength(2);
      const userMessages = agent.session
        .snapshotEvents()
        .filter((event) => event.type === 'user/message')
        .map((event) => event.data.content[0].text);
      expect(userMessages).toEqual(['turn-A', 'turn-B']);
    } finally {
      flushSpy.mockRestore();
    }
  });

  it('restores a waking message interrupted during systemPrompt.assemble without duplicate claim error', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-interrupted-wake-src-'));
    const copyRoot = await mkdtemp(join(tmpdir(), 'a2a-interrupted-wake-copy-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    cleanups.push(() => rm(copyRoot, { recursive: true, force: true }));
    const first = await host(root, [textResponse('done')], 'cancel');
    const agent = await first.inbox.resolve('graceful');

    let releaseAssemble!: () => void;
    const assemble = first.ctx.systemPrompt.assemble.bind(first.ctx.systemPrompt);
    let gated = true;
    first.ctx.systemPrompt.assemble = async (...args) => {
      if (gated) {
        gated = false;
        await new Promise<void>((resolve) => {
          releaseAssemble = resolve;
        });
      }
      return assemble(...args);
    };

    let taskId!: string;
    try {
      const task = await first.send('wake-me');
      taskId = task.id;
      await expect.poll(() => typeof releaseAssemble).toBe('function');
      await first.ctx.parallel('session/flush', agent.session);
      await cp(root, copyRoot, { recursive: true, filter: (src) => !src.endsWith('.tmp') });
    } finally {
      releaseAssemble?.();
    }

    // Fresh host opens the copied interrupted store; restoreInterrupted must not throw
    // "message ... is already pending" and must restore exactly one pending item.
    const second = await host(copyRoot, [textResponse('recovered')], 'cancel');
    const restored = await second.inbox.resolve('graceful');
    expect(restored.inbox.nextTurn).toHaveLength(1);
    expect(restored.inbox.nextStep).toEqual([]);
    expect(restored.inbox.nextTurn[0].content[0].text).toBe('wake-me');
    expect((await second.rpc('GetTask', { id: taskId })).result.id).toBe(taskId);
  });

  it('wakes a mixed A2A and native queue without emitting agent/inbox/discarded for the native message', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-mixed-source-wake-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await host(root, [textResponse('done-A'), textResponse('done-B')], 'cancel');
    const taskA = await f.send('a2a-A', { wakeup: false });
    const agent = await f.inbox.resolve('graceful');
    await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);
    const [msgA] = agent.inbox.nextTurn;

    const nativeB = createUserMessage({
      content: [{ type: 'text', text: 'native-B' }],
      source: { kind: 'user' },
    });
    agent.inbox.append('next-turn', nativeB);
    expect(agent.inbox.nextTurn.map((m) => m.id)).toEqual([msgA.id, nativeB.id]);

    const discardedIds: string[] = [];
    f.ctx.on('agent/inbox/discarded', ({ message }) => {
      discardedIds.push(message.id);
    });

    await f.inbox.wake('graceful', new Set([msgA.id]));
    await expect
      .poll(async () => (await f.rpc('GetTask', { id: taskA.id })).result.status.state)
      .toBe('TASK_STATE_COMPLETED');
    await agent.whenIdle();

    expect(discardedIds).not.toContain(nativeB.id);
    expect(f.adapter.requests).toHaveLength(2);
    const userMessages = agent.session
      .snapshotEvents()
      .filter((event) => event.type === 'user/message')
      .map((event) => event.data.content[0].text);
    expect(userMessages).toEqual(['a2a-A', 'native-B']);
  });

  it('preserves the mixed queue on a failed send with a pre-0.4 agent', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-mixed-source-send-fail-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await host(root, [textResponse('done-A'), textResponse('done-B')], 'cancel');
    const taskA = await f.send('a2a-A', { wakeup: false });
    const agent = await f.inbox.resolve('graceful');
    await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);
    const [msgA] = agent.inbox.nextTurn;

    const nativeB = createUserMessage({
      content: [{ type: 'text', text: 'native-B' }],
      source: { kind: 'user' },
    });
    agent.inbox.append('next-turn', nativeB);
    expect(agent.inbox.nextTurn.map((m) => m.id)).toEqual([msgA.id, nativeB.id]);

    Object.defineProperty(agent, 'wake', { value: undefined });
    vi.spyOn(agent, 'send').mockImplementationOnce(() => {
      throw new Error('transient send failure before reinsertion');
    });

    await expect(f.inbox.wake('graceful', new Set([msgA.id]))).rejects.toThrow(
      'transient send failure before reinsertion',
    );
    expect(agent.inbox.nextTurn.map((m) => m.id)).toEqual([msgA.id, nativeB.id]);

    await f.inbox.wake('graceful', new Set([msgA.id]));
    await expect
      .poll(async () => (await f.rpc('GetTask', { id: taskA.id })).result.status.state)
      .toBe('TASK_STATE_COMPLETED');
    await agent.whenIdle();

    expect(f.adapter.requests).toHaveLength(2);
    const userMessages = agent.session
      .snapshotEvents()
      .filter((event) => event.type === 'user/message')
      .map((event) => event.data.content[0].text);
    expect(userMessages).toEqual(['a2a-A', 'native-B']);
  });

  const injectWakeFailures = (agent: Agent, count: number) => {
    const wake = vi.spyOn(agent, 'wake');
    for (let i = 0; i < count; i++) {
      wake.mockImplementationOnce(() => {
        throw new Error('transient wake failure');
      });
    }
    return () => wake.mock.calls.length;
  };

  it('retries a failed native wake on a follow-up and consumes each input once', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-wakeup-followup-retry-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const f = await host(root, [textResponse('done-1'), textResponse('done-2')], 'cancel');
    const taskA = await f.send('parked-A', { wakeup: false });
    const agent = await f.inbox.resolve('graceful');
    await expect.poll(() => agent.inbox.nextTurn.length).toBe(1);

    const wakeCalls = injectWakeFailures(agent, 1);

    // Retry with the same messageId must wake and consume both once.
    const followupMessage = {
      messageId: 'wake-retry-followup',
      contextId: 'graceful',
      taskId: taskA.id,
      role: 'ROLE_USER',
      metadata: { [INBOX_EXTENSION]: { wakeup: true } },
      parts: [{ text: 'followup-B' }],
    };
    const firstRes = await f.rpc('SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: followupMessage,
    });
    expect(firstRes.error?.code).toBe(-32602);
    expect(wakeCalls()).toBe(1);

    const retryRes = await f.rpc('SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: followupMessage,
    });
    expect(retryRes.error).toBeUndefined();
    expect(retryRes.result.task.id).toBe(taskA.id);
    expect(wakeCalls()).toBe(2);

    await expect
      .poll(async () => (await f.rpc('GetTask', { id: taskA.id })).result.status.state)
      .toBe('TASK_STATE_COMPLETED');
    await agent.whenIdle();
    const userMessages = agent.session
      .snapshotEvents()
      .filter((event) => event.type === 'user/message')
      .map((event) => event.data.content[0].text);
    expect(userMessages).toEqual(['parked-A', 'followup-B']);
  });

  it('recovers a blocking initial send after a one-shot wake failure without manual resend and preserves retry on exhaustion', async () => {
    // 1. Single blocking caller (returnImmediately=false), 1 transient wake failure:
    //    bounded recovery wakes and completes once with no manual resend.
    const root1 = await mkdtemp(join(tmpdir(), 'a2a-wakeup-initial-blocking-'));
    cleanups.push(() => rm(root1, { recursive: true, force: true }));
    const f1 = await host(root1, [textResponse('done-blocking')], 'cancel');
    const agent1 = await f1.inbox.resolve('graceful');
    const wakeCalls1 = injectWakeFailures(agent1, 1);

    const blockingRes = await f1.rpc('SendMessage', {
      tenant: '',
      configuration: { returnImmediately: false },
      message: {
        messageId: 'wake-blocking-single',
        contextId: 'graceful',
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: true } },
        parts: [{ text: 'blocking-A' }],
      },
    });
    expect(blockingRes.error).toBeUndefined();
    expect(blockingRes.result.task.status.state).toBe('TASK_STATE_COMPLETED');
    expect(wakeCalls1()).toBe(2);
    expect(f1.adapter.requests).toHaveLength(1);
    expect(
      agent1.session
        .snapshotEvents()
        .filter((event) => event.type === 'user/message')
        .map((event) => event.data.content[0].text),
    ).toEqual(['blocking-A']);

    // 2. Exhausted bounded recovery (2 consecutive wake failures):
    //    blocking caller unblocks as SUBMITTED with durable input preserved, and a retry completes it once.
    const root2 = await mkdtemp(join(tmpdir(), 'a2a-wakeup-initial-exhausted-'));
    cleanups.push(() => rm(root2, { recursive: true, force: true }));
    const f2 = await host(root2, [textResponse('done-retry')], 'cancel');
    const agent2 = await f2.inbox.resolve('graceful');
    const wakeCalls2 = injectWakeFailures(agent2, 2);

    const initialMessage = {
      messageId: 'wake-retry-initial',
      contextId: 'graceful',
      role: 'ROLE_USER',
      metadata: { [INBOX_EXTENSION]: { wakeup: true } },
      parts: [{ text: 'initial-A' }],
    };
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      const firstRes = await f2.rpc('SendMessage', {
        tenant: '',
        configuration: { returnImmediately: false },
        message: initialMessage,
      });
      expect(firstRes.error).toBeUndefined();
      const taskId = firstRes.result.task.id;
      expect(firstRes.result.task.status.state).toBe('TASK_STATE_SUBMITTED');
      expect(wakeCalls2()).toBe(2);
      expect(agent2.inbox.nextTurn).toHaveLength(1);

      // Blocking retry (returnImmediately=false) must follow the restored bus directly to COMPLETED.
      const retryRes = await f2.rpc('SendMessage', {
        tenant: '',
        configuration: { returnImmediately: false },
        message: initialMessage,
      });
      expect(retryRes.error).toBeUndefined();
      expect(retryRes.result.task.id).toBe(taskId);
      expect(retryRes.result.task.status.state).toBe('TASK_STATE_COMPLETED');
      expect(wakeCalls2()).toBe(3);

      await agent2.whenIdle();
      expect(f2.adapter.requests).toHaveLength(1);

      // 3. After exhausted wake recovery, retrying into a hanging model call keeps task ownership
      //    intact so CancelTask cancels cleanly while WORKING instead of returning -32004.
      const root3 = await mkdtemp(join(tmpdir(), 'a2a-wakeup-initial-cancel-'));
      cleanups.push(() => rm(root3, { recursive: true, force: true }));
      const f3 = await host(root3, ['hang'], 'cancel');
      const agent3 = await f3.inbox.resolve('graceful');
      const wakeCalls3 = injectWakeFailures(agent3, 2);

      const cancelMsg = {
        messageId: 'wake-retry-cancel',
        contextId: 'graceful',
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: true } },
        parts: [{ text: 'initial-cancel' }],
      };
      const firstCancelRes = await f3.rpc('SendMessage', {
        tenant: '',
        configuration: { returnImmediately: false },
        message: cancelMsg,
      });
      expect(firstCancelRes.error).toBeUndefined();
      const cancelTaskId = firstCancelRes.result.task.id;
      expect(firstCancelRes.result.task.status.state).toBe('TASK_STATE_SUBMITTED');
      expect(wakeCalls3()).toBe(2);

      const workingRetry = f3.rpc('SendMessage', {
        tenant: '',
        configuration: { returnImmediately: false },
        message: cancelMsg,
      });
      await expect.poll(() => f3.adapter.requests.length).toBe(1);
      await expect
        .poll(async () => (await f3.rpc('GetTask', { id: cancelTaskId })).result.status.state)
        .toBe('TASK_STATE_WORKING');

      const cancelRes = await f3.rpc('CancelTask', { id: cancelTaskId });
      expect(cancelRes.error).toBeUndefined();
      expect(cancelRes.result.status.state).toBe('TASK_STATE_CANCELED');
      const workingRes = await workingRetry;
      expect(workingRes.error).toBeUndefined();
      expect(workingRes.result.task.status.state).toBe('TASK_STATE_CANCELED');
    } finally {
      errors.mockRestore();
    }
  });

  it('rejects retrying a committed message whose task was canceled both live and after restart', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-committed-cancel-retry-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await host(root, ['hang'], 'cancel');
    const message = {
      messageId: 'committed-cancel-msg',
      contextId: 'graceful',
      role: 'ROLE_USER',
      parts: [{ text: 'commit-then-cancel' }],
    };
    const created = await first.rpc('SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message,
    });
    const taskId = created.result.task.id;
    await expect.poll(() => first.adapter.requests.length).toBe(1);
    expect((await first.rpc('CancelTask', { id: taskId })).result.status.state).toBe(
      'TASK_STATE_CANCELED',
    );

    const liveRetry = await first.rpc('SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message,
    });
    expect(liveRetry.error?.code).toBe(-32602);

    await first.ctx.fiber.dispose();
    const second = await host(root, [textResponse('should-not-run')], 'cancel');
    const coldRetry = await second.rpc('SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message,
    });
    expect(coldRetry.error?.code).toBe(-32602);
    expect(second.adapter.requests).toHaveLength(0);
  });

  it('does not re-execute a completed message when cold retry hits a transient sessions.flush failure', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-cold-retry-flush-fault-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await host(root, [textResponse('done-once')], 'cancel');
    const message = {
      messageId: 'cold-completed-msg',
      contextId: 'graceful',
      role: 'ROLE_USER',
      parts: [{ text: 'complete-once' }],
    };
    const created = await first.rpc('SendMessage', {
      tenant: '',
      configuration: { returnImmediately: false },
      message,
    });
    expect(created.error).toBeUndefined();
    const originalTaskId = created.result.task.id;
    expect(created.result.task.status.state).toBe('TASK_STATE_COMPLETED');
    await first.ctx.fiber.dispose();

    const second = await host(root, [textResponse('should-never-run')], 'cancel');
    const flushSpy = vi
      .spyOn(second.ctx.sessions, 'flush')
      .mockRejectedValueOnce(new Error('transient cold flush failure'));
    try {
      const failedLookup = await second.rpc('SendMessage', {
        tenant: '',
        configuration: { returnImmediately: false },
        message,
      });
      expect(failedLookup.error).toBeDefined();
      expect(second.adapter.requests).toHaveLength(0);

      // Once flush recovers, retrying returns the original completed task with zero new model calls.
      const recoveredRetry = await second.rpc('SendMessage', {
        tenant: '',
        configuration: { returnImmediately: false },
        message,
      });
      expect(recoveredRetry.error).toBeUndefined();
      expect(recoveredRetry.result.task.id).toBe(originalTaskId);
      expect(recoveredRetry.result.task.status.state).toBe('TASK_STATE_COMPLETED');
      expect(second.adapter.requests).toHaveLength(0);
    } finally {
      flushSpy.mockRestore();
    }
  });

  it('preserves recovered pending inputs when retrying cold resolve after a mid-init flush failure', async () => {
    const root = await mkdtemp(join(tmpdir(), 'a2a-cold-resolve-retry-'));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const first = await host(root, [textResponse('unused')], 'retain-pending');
    const taskA = await first.send('parked-A', { wakeup: false });
    const taskB = await first.send('parked-B', { wakeup: false });
    const agent1 = await first.inbox.resolve('graceful');
    await expect.poll(() => agent1.inbox.nextTurn.length).toBe(2);
    await first.ctx.fiber.dispose();

    const second = await host(
      root,
      [textResponse('done-A'), textResponse('done-B')],
      'retain-pending',
    );
    const realFlush = second.ctx.sessions.flush.bind(second.ctx.sessions);
    const flushSpy = vi
      .spyOn(second.ctx.sessions, 'flush')
      .mockImplementationOnce(realFlush)
      .mockRejectedValueOnce(new Error('transient second flush failure'));
    try {
      const originalScope = new ServerCallContext({ tenant: '' });
      const otherScope = new ServerCallContext({ tenant: 'other-tenant' });
      await expect(second.inbox.resolve('graceful', originalScope)).rejects.toThrow(
        'transient second flush failure',
      );
      // A different tenant/owner scope must not hijack the partially initialized binding.
      await expect(second.inbox.resolve('graceful', otherScope)).rejects.toThrow(
        /different tenant or owner scope/i,
      );
      const restored = await second.inbox.resolve('graceful', originalScope);
      expect(restored.inbox.nextTurn.map((m) => m.content[0].text)).toEqual([
        'parked-A',
        'parked-B',
      ]);
      await second.inbox.wake('graceful');
      await expect
        .poll(async () => (await second.rpc('GetTask', { id: taskA.id })).result.status.state)
        .toBe('TASK_STATE_COMPLETED');
      await expect
        .poll(async () => (await second.rpc('GetTask', { id: taskB.id })).result.status.state)
        .toBe('TASK_STATE_COMPLETED');
      expect(second.adapter.requests).toHaveLength(2);
    } finally {
      flushSpy.mockRestore();
    }
  });
});
