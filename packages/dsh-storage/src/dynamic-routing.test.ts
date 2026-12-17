import { Context } from '@deepseek-ai/cordis';
import { beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest';
import { apply, type DshStorageResolverService, type StorageBackendLease } from './index.js';
import type { MessageRow, SessionRow, StorageBackend } from './types.js';

const fixedBackends = vi.hoisted(() => ({
  instances: [] as any[],
}));

vi.mock('./backends/database.js', () => ({
  DatabaseBackend: class {
    readonly name = 'database';
    init = vi.fn(async () => {});
    readSession = vi.fn(async () => null);
    readMessages = vi.fn(async () => [] as any[]);
    readToolCallMessages = vi.fn(async () => [] as any[]);
    upsertMessage = vi.fn(async () => {});
    upsertSession = vi.fn(async () => {});
    upsertEvent = vi.fn(async () => {});
    archiveSession = vi.fn(async (): Promise<string | null> => 'fixed-history');
    close = vi.fn(async () => {});
    constructor(public config: unknown) {
      fixedBackends.instances.push(this);
    }
  },
}));

function createMockBackend(label: string) {
  const messages = new Map<string, MessageRow>();
  const sessions = new Map<string, SessionRow>();
  const keyOf = (sessionId: string, id: string) => `${sessionId}\0${id}`;
  const backend = {
    name: `mock-${label}`,
    messages,
    sessions,
    init: vi.fn(async () => {}),
    readSession: vi.fn(async (sessionId: string) => sessions.get(sessionId) ?? null),
    readMessages: vi.fn(async (sessionId: string, messageId: string) => {
      const row = messages.get(keyOf(sessionId, messageId));
      return row ? [structuredClone(row)] : [];
    }),
    readToolCallMessages: vi.fn(async (sessionId: string, callId: string) => {
      for (const row of messages.values()) {
        if (
          row.sessionId === sessionId &&
          row.type === 'model' &&
          Array.isArray(row.toolCalls) &&
          row.toolCalls.some((c: any) => c?.id === callId)
        ) {
          return [structuredClone(row)];
        }
      }
      return [];
    }),
    upsertMessage: vi.fn(async (row: MessageRow) => {
      messages.set(keyOf(row.sessionId, row.id), structuredClone(row));
    }),
    upsertSession: vi.fn(async (row: SessionRow) => {
      sessions.set(row.sessionId, structuredClone(row));
    }),
    upsertEvent: vi.fn(async (message: MessageRow | null, session: SessionRow) => {
      if (message) messages.set(keyOf(message.sessionId, message.id), structuredClone(message));
      sessions.set(session.sessionId, structuredClone(session));
    }),
    archiveSession: vi.fn(async (sessionId: string): Promise<string | null> => {
      return `${label}-history-${sessionId}`;
    }),
    close: vi.fn(async () => {}),
  } satisfies StorageBackend & {
    messages: Map<string, MessageRow>;
    sessions: Map<string, SessionRow>;
  };
  return backend;
}

let seq = 0;
function ev(type: string, data: unknown, time = 1700000000000) {
  return { type, seq: ++seq, time, data };
}

const userEvent = (text: string, id = 'm1') =>
  ev('user/message', {
    id,
    role: 'user',
    content: [{ type: 'text', text }],
    source: { kind: 'user' },
  });

const assistantToolCallEvent = (id: string, callId: string, name = 'search') =>
  ev('assistant/message', {
    turn: 0,
    step: 0,
    message: {
      id,
      role: 'assistant',
      content: [{ type: 'tool-call', id: callId, name, arguments: '{}' }],
      source: { kind: 'model', provider: 'deepseek', model: 'deepseek-chat' },
    },
    usage: { inputTokens: 10, outputTokens: 5 },
  });

const toolResultEvent = (callId: string, output: string) =>
  ev('tool/result', {
    message: {
      role: 'tool',
      toolCallId: callId,
      content: [{ type: 'text', text: output }],
    },
  });

const dynamicOnlyConfig = {
  enabled: true,
  database: { enabled: false, provider: 'sqlite' as const, url: '' },
};

describe('dsh-storage dynamic database resolution', () => {
  let ctx: Context;

  beforeEach(() => {
    fixedBackends.instances.length = 0;
    seq = 0;
    ctx = new Context();
    onTestFinished(() => ctx.fiber.dispose());
    vi.restoreAllMocks();
  });

  it('starts in dynamic mode without a static database URL and never instantiates DatabaseBackend', async () => {
    const backend = createMockBackend('tenant-a');
    const release = vi.fn(async () => {});
    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async () => ({ backend, targetId: 'db-a', release })),
    };
    ctx.provide('dshStorageResolver', resolver);

    apply(ctx, dynamicOnlyConfig);

    expect(fixedBackends.instances).toHaveLength(0);
    const service = ctx.get('dshStorage');
    expect(service).toBeDefined();

    const session = { id: 'sess-1', header: { createdAt: 100 } };
    service!.bindSession(session, 'tenant-a');
    ctx.emit('session/event', session as any, userEvent('hello') as any);
    await ctx.parallel('session/flush', session as any);

    expect(resolver.leaseBackend).toHaveBeenCalledWith('tenant-a');
    expect(backend.init).not.toHaveBeenCalled();
    expect(backend.upsertEvent).toHaveBeenCalledTimes(1);
    expect(release).toHaveBeenCalledTimes(1);
  });

  it('isolates overlapping session IDs and tool call IDs across different scopes', async () => {
    const backendA = createMockBackend('tenant-a');
    const backendB = createMockBackend('tenant-b');
    const releaseA = vi.fn(async () => {});
    const releaseB = vi.fn(async () => {});
    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async (scope) => {
        if (scope === 'scope-a') return { backend: backendA, targetId: 'db-a', release: releaseA };
        if (scope === 'scope-b') return { backend: backendB, targetId: 'db-b', release: releaseB };
        return null;
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const sessionA = { id: 'shared-session', header: { createdAt: 100 } };
    const sessionB = { id: 'shared-session', header: { createdAt: 200 } };
    service.bindSession(sessionA, 'scope-a');
    service.bindSession(sessionB, 'scope-b');

    ctx.emit('session/event', sessionA as any, assistantToolCallEvent('msg-1', 'call-1') as any);
    ctx.emit('session/event', sessionB as any, assistantToolCallEvent('msg-1', 'call-1') as any);
    ctx.emit('session/event', sessionA as any, toolResultEvent('call-1', 'result-from-A') as any);
    ctx.emit('session/event', sessionB as any, toolResultEvent('call-1', 'result-from-B') as any);

    await Promise.all([
      ctx.parallel('session/flush', sessionA as any),
      ctx.parallel('session/flush', sessionB as any),
    ]);

    const rowA = backendA.messages.get('shared-session\0msg-1');
    const rowB = backendB.messages.get('shared-session\0msg-1');
    expect((rowA?.toolCalls as any)?.[0]?.result?.content?.[0]?.text).toBe('result-from-A');
    expect((rowB?.toolCalls as any)?.[0]?.result?.content?.[0]?.text).toBe('result-from-B');
    expect(backendA.sessions.get('shared-session')?.messageCount).toBe(1);
    expect(backendB.sessions.get('shared-session')?.messageCount).toBe(1);
    expect(releaseA).toHaveBeenCalled();
    expect(releaseB).toHaveBeenCalled();
  });

  it('fails closed on unresolved scope and never falls back to a configured static database', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async () => null),
    };
    ctx.provide('dshStorageResolver', resolver);

    // Even if a static URL is present in config, dynamic resolver mode must not fall back to it.
    apply(ctx, {
      enabled: true,
      database: { enabled: true, provider: 'mysql', url: 'mysql://u:p@localhost/default' },
    });

    expect(fixedBackends.instances).toHaveLength(0);

    const unboundSession = { id: 'sess-unbound' };
    ctx.emit('session/event', unboundSession as any, userEvent('secret') as any);
    await ctx.parallel('session/flush', unboundSession as any);

    expect(resolver.leaseBackend).not.toHaveBeenCalled();
    expect(errorSpy).toHaveBeenCalledWith(
      expect.stringContaining('[dsh-storage]'),
      expect.anything(),
    );

    await expect(ctx.get('dshStorage')!.archiveSession('sess-unbound')).rejects.toThrow(/scope/i);
  });

  it('fails closed when leaseBackend throws or returns null without breaking the event loop', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async (scope) => {
        if (scope === 'broken') throw new Error('tenant offline');
        return null;
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const s1 = { id: 's1' };
    const s2 = { id: 's2' };
    service.bindSession(s1, 'broken');
    service.bindSession(s2, 'missing');

    ctx.emit('session/event', s1 as any, userEvent('a') as any);
    ctx.emit('session/event', s2 as any, userEvent('b') as any);
    await ctx.parallel('session/flush', s1 as any);
    await ctx.parallel('session/flush', s2 as any);

    expect(resolver.leaseBackend).toHaveBeenCalledWith('broken');
    expect(resolver.leaseBackend).toHaveBeenCalledWith('missing');
    expect(errorSpy).toHaveBeenCalled();
  });

  it('routes child sessions through their authorized parent and rejects cross-scope or ambiguous parentage', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const backendA = createMockBackend('tenant-a');
    const backendB = createMockBackend('tenant-b');
    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async (scope) => {
        if (scope === 'scope-a') return { backend: backendA, release: vi.fn() };
        if (scope === 'scope-b') return { backend: backendB, release: vi.fn() };
        return null;
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const parentA = { id: 'parent-1', header: { createdAt: 100 } };
    service.bindSession(parentA, 'scope-a');

    // Unbound child inherits unique authorized parent's scope.
    const childA = { id: 'child-1', header: { parentSession: 'parent-1', createdAt: 101 } };
    ctx.emit('session/event', childA as any, userEvent('child msg') as any);
    await ctx.parallel('session/flush', childA as any);

    expect(backendA.messages.has('child-1\0m1')).toBe(true);
    expect(backendA.sessions.get('child-1')?.metadata?.['dsh-storage:parentSessionId']).toBe(
      'parent-1',
    );
    expect(backendB.messages.size).toBe(0);

    // Child explicitly bound to a conflicting scope than its unique parent must fail closed,
    // and must never authorize grandchildren into the conflicting scope.
    const rogueChild = { id: 'child-rogue', header: { parentSession: 'parent-1' } };
    service.bindSession(rogueChild, 'scope-b');
    ctx.emit('session/event', rogueChild as any, userEvent('rogue') as any);
    const grandchild = { id: 'grandchild-1', header: { parentSession: 'child-rogue' } };
    ctx.emit('session/event', grandchild as any, userEvent('grandchild') as any);
    await Promise.all([
      ctx.parallel('session/flush', rogueChild as any),
      ctx.parallel('session/flush', grandchild as any),
    ]);
    expect(backendB.messages.has('child-rogue\0m1')).toBe(false);
    expect(backendB.messages.has('grandchild-1\0m1')).toBe(false);
    expect(errorSpy).toHaveBeenCalled();

    // When two scopes have the same parent ID, an unbound child is ambiguous and must fail closed,
    // and a child bound to a third unrelated scope must also fail closed.
    const parentB = { id: 'parent-1', header: { createdAt: 200 } };
    service.bindSession(parentB, 'scope-b');
    const ambiguousChild = { id: 'child-ambig', header: { parentSession: 'parent-1' } };
    ctx.emit('session/event', ambiguousChild as any, userEvent('ambig') as any);
    const thirdTenantChild = { id: 'child-c', header: { parentSession: 'parent-1' } };
    service.bindSession(thirdTenantChild, 'scope-c');
    ctx.emit('session/event', thirdTenantChild as any, userEvent('third') as any);
    await Promise.all([
      ctx.parallel('session/flush', ambiguousChild as any),
      ctx.parallel('session/flush', thirdTenantChild as any),
    ]);
    expect(backendA.messages.has('child-ambig\0m1')).toBe(false);
    expect(backendB.messages.has('child-ambig\0m1')).toBe(false);
    expect(resolver.leaseBackend).not.toHaveBeenCalledWith('scope-c');
  });

  it('coalesces concurrent lease acquisition per scope and supports rotation after release', async () => {
    const backendV1 = createMockBackend('v1');
    const backendV2 = createMockBackend('v2');
    const releaseV1 = vi.fn(async () => {});
    const releaseV2 = vi.fn(async () => {});
    let leaseCount = 0;

    let resolveFirstLease!: (lease: StorageBackendLease) => void;
    const firstLeasePromise = new Promise<StorageBackendLease>((resolve) => {
      resolveFirstLease = resolve;
    });

    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async () => {
        leaseCount++;
        if (leaseCount === 1) return firstLeasePromise;
        return { backend: backendV2, targetId: 'db-v2', release: releaseV2 };
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const s1 = { id: 's1' };
    const s2 = { id: 's2' };
    service.bindSession(s1, 'scope-rot');
    service.bindSession(s2, 'scope-rot');

    // Emit concurrently on two sessions in the same scope before the first lease resolves.
    ctx.emit('session/event', s1 as any, userEvent('first', 'm1') as any);
    ctx.emit('session/event', s2 as any, userEvent('second', 'm2') as any);

    await Promise.resolve();
    expect(resolver.leaseBackend).toHaveBeenCalledTimes(1);

    resolveFirstLease({ backend: backendV1, targetId: 'db-v1', release: releaseV1 });
    await Promise.all([
      ctx.parallel('session/flush', s1 as any),
      ctx.parallel('session/flush', s2 as any),
    ]);

    expect(backendV1.upsertEvent).toHaveBeenCalledTimes(2);
    expect(releaseV1).toHaveBeenCalledTimes(1);

    // After release, a new event acquires a fresh lease (credential rotation / new pool).
    ctx.emit('session/event', s1 as any, userEvent('after-rotation', 'm3') as any);
    await ctx.parallel('session/flush', s1 as any);

    expect(resolver.leaseBackend).toHaveBeenCalledTimes(2);
    expect(backendV2.upsertEvent).toHaveBeenCalledTimes(1);
    expect(releaseV2).toHaveBeenCalledTimes(1);
  });

  it('rejects archiveSession if resolved logical targetId differs from expectedTargetId and still releases the lease', async () => {
    const backend = createMockBackend('tenant-a');
    const release = vi.fn(async () => {});
    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async () => ({ backend, targetId: 'db-new', release })),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    await expect(
      service.archiveSession('sess-1', { scope: 'tenant-a', expectedTargetId: 'db-old' }),
    ).rejects.toThrow(/target/i);

    expect(backend.archiveSession).not.toHaveBeenCalled();
    expect(release).toHaveBeenCalledTimes(1);

    // Matching expectedTargetId succeeds and releases the lease.
    const historyId = await service.archiveSession('sess-1', {
      scope: 'tenant-a',
      expectedTargetId: 'db-new',
    });
    expect(historyId).toBe('tenant-a-history-sess-1');
    expect(backend.archiveSession).toHaveBeenCalledWith('sess-1');
    expect(release).toHaveBeenCalledTimes(2);
  });

  it('releases leases on session disposal and plugin unload without calling backend.close on leased backends', async () => {
    const backend = createMockBackend('tenant-a');
    const release = vi.fn(async () => {});
    const resolver: DshStorageResolverService = {
      resolveSessionScope: (session: any) => session?.metaScope,
      leaseBackend: vi.fn(async () => ({ backend, release })),
    };
    ctx.provide('dshStorageResolver', resolver);

    apply(ctx, dynamicOnlyConfig);
    const session = { id: 'sess-dispose', metaScope: 'tenant-a' };

    ctx.emit('session/event', session as any, userEvent('bye') as any);
    ctx.emit('session/disposed', session as any);
    await ctx.parallel('session/flush', session as any);

    expect(release).toHaveBeenCalledTimes(1);
    expect(backend.close).not.toHaveBeenCalled();

    await ctx.fiber.dispose();
    expect(backend.close).not.toHaveBeenCalled();
  });

  it('waits for an in-flight lease release before re-leasing and swallows release errors safely', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const backend1 = createMockBackend('b1');
    const backend2 = createMockBackend('b2');
    let markReleaseEntered!: () => void;
    const releaseEntered = new Promise<void>((resolve) => {
      markReleaseEntered = resolve;
    });
    let finishRelease!: () => void;
    const release1 = vi.fn(
      () =>
        new Promise<void>((_resolve, reject) => {
          markReleaseEntered();
          finishRelease = () => reject(new Error('release hiccup'));
        }),
    );
    const release2 = vi.fn(async () => {});
    let count = 0;

    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async () => {
        count++;
        if (count === 1) return { backend: backend1, release: release1 };
        return { backend: backend2, release: release2 };
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const s1 = { id: 's-evict' };
    service.bindSession(s1, 'scope-evict');

    ctx.emit('session/event', s1 as any, userEvent('one', 'm1') as any);
    await releaseEntered;
    expect(release1).toHaveBeenCalledTimes(1);

    // Emit event 2 while release1 is still in flight; leaseBackend must wait for release1 to finish.
    ctx.emit('session/event', s1 as any, userEvent('two', 'm2') as any);
    await Promise.resolve();
    await Promise.resolve();
    expect(resolver.leaseBackend).toHaveBeenCalledTimes(1);

    // Rejecting release1 is logged & contained, and unblocks the second lease.
    finishRelease();
    await ctx.parallel('session/flush', s1 as any);

    expect(resolver.leaseBackend).toHaveBeenCalledTimes(2);
    expect(backend2.upsertEvent).toHaveBeenCalledTimes(1);
    expect(release2).toHaveBeenCalledTimes(1);
    expect(errorSpy).toHaveBeenCalledWith(
      expect.stringContaining('[dsh-storage] lease release error:'),
      expect.any(Error),
    );
  });

  it('drains queued writes and cleans up even if unbind is called before flush and disposal', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const backend = createMockBackend('tenant-a');
    let releaseWrite!: () => void;
    const writeBlocked = new Promise<void>((resolve) => {
      releaseWrite = resolve;
    });
    const originalUpsert = backend.upsertEvent.getMockImplementation()!;
    backend.upsertEvent.mockImplementationOnce(async (msg, sess) => {
      await writeBlocked;
      await originalUpsert(msg, sess);
    });
    const release = vi.fn(async () => {});
    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async () => ({ backend, release })),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const session = { id: 's-unbind-drain' };
    const unbind = service.bindSession(session, 'scope-a');

    ctx.emit('session/event', session as any, userEvent('in-flight', 'm1') as any);
    // Unbind immediately before flush/dispose.
    unbind();

    // New events after unbind must fail closed.
    ctx.emit('session/event', session as any, userEvent('rejected', 'm2') as any);

    let flushSettled = false;
    const flushPromise = ctx.parallel('session/flush', session as any).then(() => {
      flushSettled = true;
    });
    await Promise.resolve();
    expect(flushSettled).toBe(false);

    releaseWrite();
    await flushPromise;
    expect(flushSettled).toBe(true);
    expect(backend.messages.has('s-unbind-drain\0m1')).toBe(true);
    expect(backend.messages.has('s-unbind-drain\0m2')).toBe(false);
    expect(release).toHaveBeenCalledTimes(1);
    expect(errorSpy).toHaveBeenCalled();

    // Disposal still cleans up without throwing.
    ctx.emit('session/disposed', session as any);
    await ctx.parallel('session/flush', session as any);
  });

  it('pins transient resolveSessionScope results and fails closed when resolveSessionScope throws', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const backend = createMockBackend('tenant-a');
    const release = vi.fn(async () => {});
    let ambientScope: string | undefined = 'scope-a';
    const resolver: DshStorageResolverService = {
      resolveSessionScope: (session: any) => {
        if (session?.id === 's-throw') throw new Error('resolver boom');
        return ambientScope;
      },
      leaseBackend: vi.fn(async () => ({ backend, release })),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const okSession = { id: 's-transient' };
    ctx.emit('session/event', okSession as any, userEvent('first', 'm1') as any);
    // Ambient context disappears before flush and disposal.
    ambientScope = undefined;
    await ctx.parallel('session/flush', okSession as any);
    expect(backend.messages.has('s-transient\0m1')).toBe(true);
    expect(release).toHaveBeenCalledTimes(1);

    ctx.emit('session/disposed', okSession as any);
    await ctx.parallel('session/flush', okSession as any);

    const throwingSession = { id: 's-throw' };
    ctx.emit('session/event', throwingSession as any, userEvent('nope', 'm2') as any);
    await ctx.parallel('session/flush', throwingSession as any);
    expect(backend.messages.has('s-throw\0m2')).toBe(false);
    expect(errorSpy).toHaveBeenCalledWith(
      expect.stringContaining('[dsh-storage] scope resolver error:'),
      expect.any(Error),
    );
  });

  it('evicts a failed coalesced lease slot so a subsequent event for the same scope succeeds', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const backend = createMockBackend('recovered');
    const release = vi.fn(async () => {});
    let rejectFirst!: (err: Error) => void;
    let attempt = 0;

    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async () => {
        attempt++;
        if (attempt === 1) {
          return new Promise<StorageBackendLease>((_resolve, reject) => {
            rejectFirst = reject;
          });
        }
        return { backend, release };
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const s1 = { id: 's1' };
    const s2 = { id: 's2' };
    service.bindSession(s1, 'scope-flaky');
    service.bindSession(s2, 'scope-flaky');

    ctx.emit('session/event', s1 as any, userEvent('fail-1', 'm1') as any);
    ctx.emit('session/event', s2 as any, userEvent('fail-2', 'm2') as any);
    await Promise.resolve();
    expect(resolver.leaseBackend).toHaveBeenCalledTimes(1);

    rejectFirst(new Error('transient pool failure'));
    await Promise.all([
      ctx.parallel('session/flush', s1 as any),
      ctx.parallel('session/flush', s2 as any),
    ]);

    // Subsequent event acquires a fresh lease and succeeds.
    ctx.emit('session/event', s1 as any, userEvent('recovered-msg', 'm3') as any);
    await ctx.parallel('session/flush', s1 as any);
    expect(resolver.leaseBackend).toHaveBeenCalledTimes(2);
    expect(backend.messages.has('s1\0m3')).toBe(true);
    expect(release).toHaveBeenCalledTimes(1);
  });

  it('archives one scope without affecting an overlapping session ID in another scope', async () => {
    const backendA = createMockBackend('tenant-a');
    const backendB = createMockBackend('tenant-b');
    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async (scope) => {
        if (scope === 'scope-a') return { backend: backendA, release: vi.fn() };
        if (scope === 'scope-b') return { backend: backendB, release: vi.fn() };
        return null;
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const sA = { id: 'same-id' };
    const sB = { id: 'same-id' };
    service.bindSession(sA, 'scope-a');
    service.bindSession(sB, 'scope-b');

    ctx.emit('session/event', sA as any, userEvent('a1', 'm1') as any);
    ctx.emit('session/event', sB as any, userEvent('b1', 'm1') as any);
    await Promise.all([
      ctx.parallel('session/flush', sA as any),
      ctx.parallel('session/flush', sB as any),
    ]);

    const historyId = await service.archiveSession('same-id', { scope: 'scope-a' });
    expect(historyId).toBe('tenant-a-history-same-id');
    expect(backendA.archiveSession).toHaveBeenCalledWith('same-id');
    expect(backendB.archiveSession).not.toHaveBeenCalled();

    // Next event in scope-b keeps accumulating from its preserved in-memory rollup (count 2).
    ctx.emit('session/event', sB as any, userEvent('b2', 'm2') as any);
    await ctx.parallel('session/flush', sB as any);
    expect(backendB.sessions.get('same-id')?.messageCount).toBe(2);
  });

  it('rejects invalid or conflicting bindSession calls and honors unbind', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const backend = createMockBackend('tenant-a');
    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async () => ({ backend, release: vi.fn() })),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const session = { id: 's-bind' };

    expect(() => service.bindSession(session, '')).toThrow(/scope/i);
    expect(() => service.bindSession(session, '   ')).toThrow(/scope/i);

    const unbind = service.bindSession(session, 'scope-a');
    expect(service.getSessionScope(session)).toBe('scope-a');
    // Idempotent re-binding to the same scope is allowed.
    service.bindSession(session, 'scope-a');
    // Re-binding to a different scope is rejected.
    expect(() => service.bindSession(session, 'scope-b')).toThrow(/different/i);

    unbind();
    expect(service.getSessionScope(session)).toBeUndefined();

    ctx.emit('session/event', session as any, userEvent('after-unbind') as any);
    await ctx.parallel('session/flush', session as any);
    expect(resolver.leaseBackend).not.toHaveBeenCalled();
    expect(errorSpy).toHaveBeenCalled();
  });

  it('does not pin rejected resolveSessionScope results or let rejected disposal evict live state', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const backendA = createMockBackend('tenant-a');
    const backendB = createMockBackend('tenant-b');
    let resolverReturns: string | undefined = 'scope-b';
    const resolver: DshStorageResolverService = {
      resolveSessionScope: () => resolverReturns,
      leaseBackend: vi.fn(async (scope) => {
        if (scope === 'scope-a') return { backend: backendA, release: vi.fn() };
        if (scope === 'scope-b') return { backend: backendB, release: vi.fn() };
        return null;
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const parentA = { id: 'p-1' };
    service.bindSession(parentA, 'scope-a');

    // Legitimate live session in scope-b with id 'shared-live'.
    const liveB = { id: 'shared-live' };
    service.bindSession(liveB, 'scope-b');
    ctx.emit('session/event', liveB as any, userEvent('live-1', 'm1') as any);
    await ctx.parallel('session/flush', liveB as any);
    expect(backendB.sessions.get('shared-live')?.messageCount).toBe(1);

    // Unbound conflicting child resolved to scope-b via resolveSessionScope must not be pinned.
    const rejectedChild = { id: 'child-rejected', header: { parentSession: 'p-1' } };
    ctx.emit('session/event', rejectedChild as any, userEvent('blocked', 'm-blocked') as any);
    expect(service.getSessionScope(rejectedChild)).toBeUndefined();

    // Even after parentA disposes and ambient resolver clears, rejectedChild stays unpinned.
    ctx.emit('session/disposed', parentA as any);
    await ctx.parallel('session/flush', parentA as any);
    resolverReturns = undefined;
    ctx.emit(
      'session/event',
      rejectedChild as any,
      userEvent('still-blocked', 'm-blocked-2') as any,
    );
    await ctx.parallel('session/flush', rejectedChild as any);
    expect(backendB.messages.has('child-rejected\0m-blocked-2')).toBe(false);

    // Bound-but-rejected session with same id as liveB must not evict liveB's state on disposal.
    const parentA2 = { id: 'p-2' };
    service.bindSession(parentA2, 'scope-a');
    const conflictingTwin = { id: 'shared-live', header: { parentSession: 'p-2' } };
    service.bindSession(conflictingTwin, 'scope-b');
    ctx.emit('session/event', conflictingTwin as any, userEvent('nope', 'm-nope') as any);
    ctx.emit('session/disposed', conflictingTwin as any);

    // liveB continues accumulating without re-seeding or losing its live accumulator.
    ctx.emit('session/event', liveB as any, userEvent('live-2', 'm2') as any);
    await ctx.parallel('session/flush', liveB as any);
    expect(backendB.sessions.get('shared-live')?.messageCount).toBe(2);
    expect(backendB.readSession).toHaveBeenCalledTimes(1);
  });
});
