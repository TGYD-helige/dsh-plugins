import { once } from 'node:events';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { Context } from '@deepseek-ai/cordis';
import express from 'express';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

// The plugin's bridge imports installModelSelection from the dsh-agent root
// module, which pulls workspace-internal packages absent here (dsh-scope).
vi.mock('@deepseek-ai/dsh-agent', () => ({ installModelSelection: vi.fn() }));

import { type A2aPluginConfig, apply, Config, inject, mount, name } from './index.js';

const config = (overrides: Partial<A2aPluginConfig> = {}): A2aPluginConfig => ({
  enabled: true,
  host: '127.0.0.1',
  port: 0,
  basePath: '/a2a',
  cwd: process.cwd(),
  uploadsDir: '',
  subagentTools: { enabled: false },
  agent: { provider: '', model: '', preset: '' },
  card: { name: 'test-agent', description: 'd', version: '0.0.0', publicUrl: '' },
  taskStore: 'memory',
  redis: { url: '', keyPrefix: 'a2a', ttlSeconds: 1 },
  gcs: { bucket: '', prefix: 'tasks', keyFilename: '' },
  ...overrides,
});

describe('dsh-a2a plugin', () => {
  let ctx: Context;

  beforeEach(() => {
    ctx = new Context();
    vi.spyOn(console, 'log').mockImplementation(() => {});
  });

  afterEach(async () => {
    vi.restoreAllMocks();
    await ctx.fiber.dispose().catch(() => {});
  });

  it('exposes the plugin name and the agents dependency', () => {
    expect(name).toBe('dsh-a2a');
    expect(inject).toEqual(['agents']);
  });

  it('defaults heartbeats off at 15 seconds and validates configured intervals', () => {
    expect(Config({}).heartbeat).toEqual({ enabled: false, intervalMs: 15_000 });
    expect(Config({ heartbeat: { enabled: true, intervalMs: 25_000 } }).heartbeat).toEqual({
      enabled: true,
      intervalMs: 25_000,
    });
    for (const intervalMs of [0, -1, 1.5, Infinity, 2_147_483_648]) {
      expect(() => Config({ heartbeat: { enabled: true, intervalMs } })).toThrow();
    }
  });

  it('defaults stream update coalescing off and validates the configured interval', () => {
    expect(Config({}).streamUpdateIntervalMs).toBe(0);
    expect(Config({ streamUpdateIntervalMs: 3000 }).streamUpdateIntervalMs).toBe(3000);
    for (const intervalMs of [-1, 1.5, Infinity, 2_147_483_648]) {
      expect(() => Config({ streamUpdateIntervalMs: intervalMs })).toThrow();
    }
  });

  it('requires explicit pending retention on host shutdown', () => {
    expect(Config({}).inbox).toEqual({ enabled: false, notifications: false, shutdown: 'cancel' });
    expect(Config({ inbox: { enabled: true, shutdown: 'retain-pending' } }).inbox.shutdown).toBe(
      'retain-pending',
    );
    expect(() => Config({ inbox: { shutdown: 'replay' as never } })).toThrow();
  });

  it('enables standard push notifications only by explicit configuration', () => {
    expect(Config({}).pushNotifications).toBe(false);
    expect(Config({ pushNotifications: true }).pushNotifications).toBe(true);
  });

  it('defaults optional bindings off and validates the gRPC port', () => {
    expect(Config({}).rest).toBe(false);
    expect(Config({}).grpc).toEqual({ enabled: false, port: 41242, publicUrl: '' });
    expect(Config({ grpc: { enabled: true, port: 0 } }).grpc.port).toBe(0);
    expect(() => Config({ grpc: { port: 65536 } })).toThrow();
  });

  it('wires optional bindings and the host extended card provider into discovery', async () => {
    const extendedAgentCard = vi.fn(async () => {
      throw new Error('Unauthorized');
    });
    ctx.provide('a2aExtendedCard', extendedAgentCard);
    const skill = { id: 'review', name: 'Code review', description: 'Reviews diffs' };
    const started = await apply(
      ctx,
      config({
        rest: true,
        grpc: { enabled: true, port: 0 },
        card: { ...config().card, skills: [skill] },
      }),
    );
    const card = (await (
      await fetch(`http://127.0.0.1:${started!.port}/.well-known/agent-card.json`, {
        headers: { 'A2A-Version': '1.0' },
      })
    ).json()) as {
      supportedInterfaces: { protocolBinding: string; url: string }[];
      capabilities: { extendedAgentCard: boolean };
      defaultInputModes: string[];
      skills: { id: string; name: string; description: string }[];
    };
    expect(card.capabilities.extendedAgentCard).toBe(true);
    expect(card.skills).toEqual([expect.objectContaining(skill)]);
    expect(card.defaultInputModes).toContain('text/plain');
    expect(started!.grpcPort).toBeGreaterThan(0);
    expect(card.supportedInterfaces).toContainEqual(
      expect.objectContaining({ protocolBinding: 'GRPC', url: `127.0.0.1:${started!.grpcPort}` }),
    );
    const denied = await fetch(`http://127.0.0.1:${started!.port}/a2a/rest/extendedAgentCard`, {
      headers: { 'A2A-Version': '1.0' },
    });
    expect(denied.status).toBe(500);
    expect(extendedAgentCard).toHaveBeenCalledOnce();
    await ctx.fiber.dispose();
  });

  it('does nothing when disabled', () => {
    const result = apply(ctx, config({ enabled: false }));
    expect(result).toBeUndefined();
    expect(console.log).not.toHaveBeenCalled();
  });

  it('requires an explicit opt-in for subagent tool streaming', () => {
    expect(Config({}).subagentTools).toEqual({ enabled: false });
    expect(Config({ subagentTools: { enabled: true } }).subagentTools).toEqual({ enabled: true });
    expect(() => Config({ subagentTools: { enabled: 'yes' as never } })).toThrow();
  });

  it('enables private downloads only through explicit opt-ins', () => {
    expect(Config({}).urlDownloads).toEqual({ allowPrivate: false, allowedHosts: [] });
    expect(Config({ urlDownloads: { allowPrivate: true } }).urlDownloads).toMatchObject({
      allowPrivate: true,
    });
    expect(
      Config({ urlDownloads: { allowedHosts: ['127.0.0.1', 'files.internal'] } }).urlDownloads,
    ).toMatchObject({ allowedHosts: ['127.0.0.1', 'files.internal'] });
  });

  it.each([false, true])(
    'serves the agent card and unloads the server (push=%s)',
    async (pushNotifications) => {
      const started = await apply(ctx, config({ pushNotifications }));
      expect(console.log).toHaveBeenCalledWith(expect.stringContaining('[dsh-a2a] A2A endpoint:'));

      const port = started!.port;
      const res = await fetch(`http://127.0.0.1:${port}/.well-known/agent-card.json`);
      expect(res.status).toBe(200);
      expect(await res.json()).toMatchObject({
        name: 'test-agent',
        capabilities: { pushNotifications },
      });

      await ctx.fiber.dispose();
      await expect(fetch(`http://127.0.0.1:${port}/.well-known/agent-card.json`)).rejects.toThrow();
    },
  );

  it("fails startup when taskStore is 'gcs' without a bucket", async () => {
    await expect(apply(ctx, config({ taskStore: 'gcs' }))).rejects.toThrow(
      "taskStore 'gcs' requires gcs.bucket",
    );
  });

  it('requires an advertised URL only when embedded HTTP is enabled', async () => {
    expect(mount(ctx, config({ enabled: false }), express.Router())).toBeUndefined();
    expect(() => mount(ctx, config(), express.Router())).toThrow('card.publicUrl');
  });

  it('mounts discovery and RPC on an existing port without binding it again', async () => {
    const router = express.Router();
    const host = createServer();
    const app = express().use(router);
    host.listen(0, '127.0.0.1');
    await once(host, 'listening');
    const { port } = host.address() as AddressInfo;
    const base = `http://127.0.0.1:${port}`;
    try {
      const options = config({ port });
      options.card.publicUrl = base;
      expect(await mount(ctx, options, router)).toMatchObject({ port: 0 });
      host.on('request', app);
      const card = await fetch(`${base}/.well-known/agent-card.json`);
      expect(await card.json()).toMatchObject({ name: 'test-agent' });
      const rpc = await fetch(`${base}/a2a/`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 1,
          method: 'ListTasks',
          params: { tenant: '' },
        }),
      });
      expect(await rpc.json()).toMatchObject({ id: 1, result: { tasks: [] } });
      host.off('request', app);
      await ctx.fiber.dispose();
      expect(host.listening).toBe(true);
    } finally {
      host.closeAllConnections();
      await new Promise<void>((resolve) => host.close(() => resolve()));
    }
  });

  it('clears a stored context after its live bridge binding is gone', async () => {
    let session: { id: string };
    ctx.provide('agents', {
      create: async ({ sessionId }: { sessionId: string }) => {
        session = { id: sessionId };
        return {
          agent: {
            session,
            followup: () => {
              ctx.emit(
                'session/event',
                session as never,
                { type: 'turn/start', seq: 0, time: Date.now(), data: { turn: 1 } } as never,
              );
              ctx.emit(
                'session/event',
                session as never,
                {
                  type: 'turn/end',
                  seq: 1,
                  time: Date.now(),
                  data: { turn: 1, reason: { kind: 'completed' } },
                } as never,
              );
            },
            cancel: () => {},
            whenIdle: async () => {},
          },
          dispose: async () => {},
        };
      },
    } as never);
    const { port } = (await apply(ctx, config()))!;
    const base = `http://127.0.0.1:${port}/a2a/`;
    const sent = (await (
      await fetch(base, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'A2A-Version': '1.0',
        },
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 1,
          method: 'SendMessage',
          params: {
            tenant: '',
            message: { messageId: 'm1', role: 'ROLE_USER', parts: [{ text: 'hi' }] },
          },
        }),
      })
    ).json()) as any;
    const task = sent.result.task;
    ctx.emit('session/disposed', session! as never);
    const service = ctx.a2aTasks;
    expect(await service.getContextId(task.id)).toBe(task.contextId);
    expect(await service.getContextId(task.id, 'other')).toBeUndefined();
    expect(await service.clearContext(task.contextId)).toEqual([task.id]);
    expect(await service.getContextId(task.id)).toBeUndefined();
    const got = (await (
      await fetch(base, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 2,
          method: 'GetTask',
          params: { tenant: '', id: task.id },
        }),
      })
    ).json()) as any;
    expect(got.error).toBeDefined();
  });

  it('uses an injected a2aTaskStore service across plugin restarts and invokes init/close', async () => {
    const backing = new Map<string, any>();
    const init = vi.fn(async () => {});
    const close = vi.fn(async () => {});
    const customStore = {
      init,
      close,
      save: vi.fn(async (task: any, call: any) => {
        backing.set(`${call.tenant ?? ''}:${task.id}`, structuredClone(task));
      }),
      load: vi.fn(async (taskId: string, call: any) => {
        const hit = backing.get(`${call.tenant ?? ''}:${taskId}`);
        return hit ? structuredClone(hit) : undefined;
      }),
      list: vi.fn(async (params: any, call: any) => {
        const prefix = `${call.tenant ?? ''}:`;
        const tasks = [...backing.entries()]
          .filter(([k]) => k.startsWith(prefix))
          .map(([, v]) => structuredClone(v))
          .filter((t) => !params.contextId || t.contextId === params.contextId);
        return { tasks, nextPageToken: '', pageSize: tasks.length, totalSize: tasks.length };
      }),
      delete: vi.fn(async (taskId: string, call: any) => {
        backing.delete(`${call.tenant ?? ''}:${taskId}`);
      }),
    };

    ctx.provide('a2aTaskStore', customStore);
    ctx.provide('agents', {
      create: async ({ sessionId }: { sessionId: string }) => {
        const session = { id: sessionId };
        return {
          agent: {
            session,
            followup: () => {
              ctx.emit(
                'session/event',
                session as never,
                { type: 'turn/start', seq: 0, time: Date.now(), data: { turn: 1 } } as never,
              );
              ctx.emit(
                'session/event',
                session as never,
                {
                  type: 'turn/end',
                  seq: 1,
                  time: Date.now(),
                  data: { turn: 1, reason: { kind: 'completed' } },
                } as never,
              );
            },
            cancel: () => {},
            whenIdle: async () => {},
          },
          dispose: async () => {},
        };
      },
    } as never);

    const { port } = (await apply(ctx, config()))!;
    expect(init).toHaveBeenCalledTimes(1);
    const sent = (await (
      await fetch(`http://127.0.0.1:${port}/a2a/`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 1,
          method: 'SendMessage',
          params: {
            tenant: '',
            message: { messageId: 'm-injected', role: 'ROLE_USER', parts: [{ text: 'hello' }] },
          },
        }),
      })
    ).json()) as any;
    const taskId = sent.result.task.id;
    const contextId = sent.result.task.contextId;
    await ctx.fiber.dispose();
    expect(close).toHaveBeenCalledTimes(1);

    // Cold replacement instance backed by the same injected KV store.
    const ctx2 = new Context();
    ctx2.provide('a2aTaskStore', customStore);
    try {
      const started2 = (await apply(ctx2, config()))!;
      expect(init).toHaveBeenCalledTimes(2);
      expect(await ctx2.a2aTasks.getContextId(taskId)).toBe(contextId);
      const got = (await (
        await fetch(`http://127.0.0.1:${started2.port}/a2a/`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
          body: JSON.stringify({
            jsonrpc: '2.0',
            id: 2,
            method: 'GetTask',
            params: { tenant: '', id: taskId },
          }),
        })
      ).json()) as any;
      expect(got.result.id).toBe(taskId);
      expect(got.result.contextId).toBe(contextId);
    } finally {
      await ctx2.fiber.dispose();
    }
    expect(close).toHaveBeenCalledTimes(2);

    // Rejecting init() on an injected store still invokes close() and preserves the original error.
    const ctx3 = new Context();
    const failingClose = vi.fn(async () => {});
    const initError = new Error('injected store init boom');
    ctx3.provide('a2aTaskStore', {
      init: vi.fn(async () => {
        throw initError;
      }),
      close: failingClose,
      save: vi.fn(async () => {}),
      load: vi.fn(async () => undefined),
      list: vi.fn(async () => ({ tasks: [], nextPageToken: '', pageSize: 0, totalSize: 0 })),
      delete: vi.fn(async () => {}),
    });
    await expect(apply(ctx3, config())).rejects.toBe(initError);
    expect(failingClose).toHaveBeenCalledTimes(1);
    await ctx3.fiber.dispose().catch(() => {});
  });
});
