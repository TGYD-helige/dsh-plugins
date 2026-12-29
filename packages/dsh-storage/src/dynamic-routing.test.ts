import { Context } from '@deepseek-ai/cordis';
import { beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest';
import { apply, type DshStorageResolverService, type StorageBackendLease } from './index.js';
import type { MessageRow, SessionRow, StorageBackend } from './types.js';

const fixedBackends = vi.hoisted(() => ({
  instances: [] as any[],
}));

vi.mock('./backends/database.js', () => {
  class MockDatabaseBackend {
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
  }
  return {
    DatabaseBackend: MockDatabaseBackend,
    createDatabaseBackend: (options: unknown) => new MockDatabaseBackend(options),
  };
});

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

  it('isolates failed rollover metadata across database targets', async () => {
    const a = createMockBackend('A'),
      b = createMockBackend('B');
    let targetId = 'A';
    ctx.provide('dshStorageResolver', {
      leaseBackend: async () => ({
        backend: targetId === 'A' ? a : b,
        targetId,
        release: async () => {},
      }),
    });
    apply(ctx, dynamicOnlyConfig);
    const service = ctx.get('dshStorage')!,
      session = { id: 's1' };
    service.bindSession(session, 'tenant');
    async function add(id: string) {
      ctx.emit('session/event', session as any, userEvent(id, id) as any);
      await ctx.parallel('session/flush', session as any);
    }
    await add('m1');
    targetId = 'B';
    b.archiveSession.mockRejectedValueOnce(new Error('archive failed'));
    await expect(
      service.archiveSession('s1', { scope: 'tenant', expectedTargetId: 'B' }),
    ).rejects.toThrow('archive failed');
    targetId = 'A';
    await add('m2');
    expect(a.sessions.get('s1')?.messageCount).toBe(2);
    expect(a.sessions.get('s1')?.metadata?.['dsh-storage:archive-in-progress']).toBeUndefined();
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
    // This legacy resolver only finds tool owners through its separate call index.
    backendA.readMessages.mockResolvedValue([]);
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

    expect(backendA.readToolCallMessages).toHaveBeenCalledExactlyOnceWith(
      'shared-session',
      'call-1',
    );
    expect(backendB.readToolCallMessages).not.toHaveBeenCalled();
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

  it('requires host confirmation for child sessions and fails closed for delayed children with overlapping parent IDs', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const backendA = createMockBackend('tenant-a');
    const backendB = createMockBackend('tenant-b');
    const resolver: DshStorageResolverService = {
      resolveSessionScope: (session: any) => session?.confirmedScope,
      leaseBackend: vi.fn(async (scope) => {
        if (scope === 'scope-a') return { backend: backendA, release: vi.fn() };
        if (scope === 'scope-b') return { backend: backendB, release: vi.fn() };
        return null;
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const parentA = { id: 'p', header: { createdAt: 100 } };
    const parentB = { id: 'p', header: { createdAt: 200 } };
    service.bindSession(parentA, 'scope-a');
    service.bindSession(parentB, 'scope-b');

    // Dispose parent B so only parent A remains active with ID 'p'.
    ctx.emit('session/disposed', parentB as any);
    await ctx.parallel('session/flush', parentB as any);

    // Delayed unseen child of B arrives with no binding and undefined resolver result:
    // must fail closed and NEVER be inferred into A's database.
    const delayedUnboundChildB = { id: 'child-b-delayed', header: { parentSession: 'p' } };
    ctx.emit('session/event', delayedUnboundChildB as any, userEvent('from-b') as any);
    await ctx.parallel('session/flush', delayedUnboundChildB as any);
    expect(backendA.messages.has('child-b-delayed\0m1')).toBe(false);
    expect(backendB.messages.has('child-b-delayed\0m1')).toBe(false);
    expect(service.getSessionScope(delayedUnboundChildB)).toBeUndefined();
    expect(errorSpy).toHaveBeenCalled();

    // Once the host confirms child B's scope via bindSession or resolveSessionScope, it routes to B.
    const confirmedChildB = {
      id: 'child-b-confirmed',
      header: { parentSession: 'p', createdAt: 201 },
      confirmedScope: 'scope-b',
    };
    ctx.emit('session/event', confirmedChildB as any, userEvent('confirmed-b') as any);
    await ctx.parallel('session/flush', confirmedChildB as any);
    expect(backendB.messages.has('child-b-confirmed\0m1')).toBe(true);
    expect(
      backendB.sessions.get('child-b-confirmed')?.metadata?.['dsh-storage:parentSessionId'],
    ).toBe('p');
    expect(backendA.messages.has('child-b-confirmed\0m1')).toBe(false);
  });

  it('revokes live authorization synchronously on disposal while earlier blocked writes still drain and clean up', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const backendA = createMockBackend('tenant-a');
    const backendB = createMockBackend('tenant-b');
    let unblockWriteA!: () => void;
    const writeBlockedA = new Promise<void>((resolve) => {
      unblockWriteA = resolve;
    });
    let markWriteStartedA!: () => void;
    const writeStartedA = new Promise<void>((resolve) => {
      markWriteStartedA = resolve;
    });
    const originalUpsertA = backendA.upsertEvent.getMockImplementation()!;
    backendA.upsertEvent.mockImplementationOnce(async (msg, sess) => {
      markWriteStartedA();
      await writeBlockedA;
      await originalUpsertA(msg, sess);
    });

    const releaseA = vi.fn(async () => {});
    const releaseB = vi.fn(async () => {});
    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async (scope) => {
        if (scope === 'scope-a') return { backend: backendA, release: releaseA };
        if (scope === 'scope-b') return { backend: backendB, release: releaseB };
        return null;
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const parentA = { id: 'p-shared' };
    service.bindSession(parentA, 'scope-a');
    ctx.emit('session/event', parentA as any, userEvent('a-blocked', 'm1') as any);
    await writeStartedA;

    // Dispose parentA while its write is still blocked.
    ctx.emit('session/disposed', parentA as any);

    // Before releasing the blocked write: live binding is already gone synchronously.
    expect(service.getSessionScope(parentA)).toBeUndefined();
    ctx.emit('session/event', parentA as any, userEvent('after-dispose', 'm2') as any);
    expect(errorSpy).toHaveBeenCalled();

    // Binding a new parent with the same ID in scope B works cleanly while A drains.
    const parentB = { id: 'p-shared' };
    service.bindSession(parentB, 'scope-b');
    ctx.emit('session/event', parentB as any, userEvent('b-live', 'm3') as any);
    await ctx.parallel('session/flush', parentB as any);
    expect(backendB.messages.has('p-shared\0m3')).toBe(true);
    expect(releaseB).toHaveBeenCalledTimes(1);

    // Release the blocked write for A; flush drains it and ordered disposal clears caches.
    unblockWriteA();
    await ctx.parallel('session/flush', parentA as any);
    expect(backendA.messages.has('p-shared\0m1')).toBe(true);
    expect(backendA.messages.has('p-shared\0m2')).toBe(false);
    expect(releaseA).toHaveBeenCalledTimes(1);
  });

  it('coalesces concurrent lease acquisition, preserves totals on credential rotation, and re-seeds on logical target switch', async () => {
    const backendV1 = createMockBackend('v1');
    const backendV1Rotated = createMockBackend('v1-rotated');
    const backendV2 = createMockBackend('v2');
    // Seed db-v2 with existing session totals & metadata to prove cache does not clobber it.
    backendV2.sessions.set('s1', {
      sessionId: 's1',
      title: 'existing-in-v2',
      messageCount: 10,
      totalTokens: 500,
      firstMessageAt: new Date(1600000000000),
      lastMessageAt: new Date(1600000001000),
      metadata: { existingV2: true },
    });

    const releaseV1 = vi.fn(async () => {});
    const releaseV1Rotated = vi.fn(async () => {});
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
        if (leaseCount === 2) {
          // Same logical database targetId ('db-v1') with rotated backend/credentials.
          return { backend: backendV1Rotated, targetId: 'db-v1', release: releaseV1Rotated };
        }
        // Different logical database targetId ('db-v2').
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

    // Same logical targetId after credential rotation keeps accumulating from cached state.
    ctx.emit('session/event', s1 as any, userEvent('after-rotation', 'm3') as any);
    await ctx.parallel('session/flush', s1 as any);
    expect(resolver.leaseBackend).toHaveBeenCalledTimes(2);
    expect(backendV1Rotated.sessions.get('s1')?.messageCount).toBe(2);
    expect(releaseV1Rotated).toHaveBeenCalledTimes(1);

    // Switching to a different logical targetId ('db-v2') discards db-v1 cache and re-seeds from db-v2.
    ctx.emit('session/event', s1 as any, userEvent('on-v2', 'm4') as any);
    await ctx.parallel('session/flush', s1 as any);
    expect(resolver.leaseBackend).toHaveBeenCalledTimes(3);
    expect(backendV2.readSession).toHaveBeenCalledWith('s1');
    expect(backendV2.sessions.get('s1')?.messageCount).toBe(11);
    expect(backendV2.sessions.get('s1')?.totalTokens).toBe(500);
    expect(backendV2.sessions.get('s1')?.metadata?.existingV2).toBe(true);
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

  it('blocks resolver fallback after unbind and rejects moving a session with queued writes to another scope', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const backendA = createMockBackend('tenant-a');
    const backendB = createMockBackend('tenant-b');
    let releaseWriteA!: () => void;
    const writeBlockedA = new Promise<void>((resolve) => {
      releaseWriteA = resolve;
    });
    const originalUpsertA = backendA.upsertEvent.getMockImplementation()!;
    backendA.upsertEvent.mockImplementationOnce(async (msg, sess) => {
      await writeBlockedA;
      await originalUpsertA(msg, sess);
    });

    const resolver: DshStorageResolverService = {
      // Resolver always returns scope-a, even after host calls unbind().
      resolveSessionScope: () => 'scope-a',
      leaseBackend: vi.fn(async (scope) => {
        if (scope === 'scope-a') return { backend: backendA, release: vi.fn() };
        if (scope === 'scope-b') return { backend: backendB, release: vi.fn() };
        return null;
      }),
    };
    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);

    const service = ctx.get('dshStorage')!;
    const session = { id: 's-revoked' };
    const unbind = service.bindSession(session, 'scope-a');

    ctx.emit('session/event', session as any, userEvent('queued-a', 'm1') as any);
    unbind();

    // Even though resolveSessionScope() still returns 'scope-a', revoked session must not write.
    ctx.emit('session/event', session as any, userEvent('blocked-after-unbind', 'm2') as any);
    expect(errorSpy).toHaveBeenCalled();

    // Moving the same session object to scope-b while scope-a owns its queued writes must throw.
    expect(() => service.bindSession(session, 'scope-b')).toThrow(/different/i);

    // Flush still awaits scope-a's blocked write.
    let flushed = false;
    const flushPromise = ctx.parallel('session/flush', session as any).then(() => {
      flushed = true;
    });
    await Promise.resolve();
    expect(flushed).toBe(false);

    releaseWriteA();
    await flushPromise;
    expect(flushed).toBe(true);
    expect(backendA.messages.has('s-revoked\0m1')).toBe(true);
    expect(backendA.messages.has('s-revoked\0m2')).toBe(false);
    expect(backendB.messages.size).toBe(0);

    // Re-binding explicitly to the same scope restores permission, and repeated cleanup
    // from a stale disposer must not revoke the fresh binding.
    service.bindSession(session, 'scope-a');
    unbind();
    expect(service.getSessionScope(session)).toBe('scope-a');
    ctx.emit('session/event', session as any, userEvent('reauthorized', 'm3') as any);
    await ctx.parallel('session/flush', session as any);
    expect(backendA.messages.has('s-revoked\0m3')).toBe(true);
  });

  it('bounds host connections under concurrent leases, handles credential rotation mid-transaction, and closes after drain', async () => {
    // Simulate a host pool with a strict active-lease budget across scopes and credential rotation.
    const backendOld = createMockBackend('cred-v1');
    const backendNew = createMockBackend('cred-v2');
    let activeTarget = {
      id: 'db-cred-v1',
      backend: backendOld,
      refs: 0,
      retired: false,
      closed: false,
    };
    const nextTarget = {
      id: 'db-cred-v2',
      backend: backendNew,
      refs: 0,
      retired: false,
      closed: false,
    };
    const maxConcurrentLeases = 1;
    let activeLeases = 0;
    let peakLeases = 0;
    let signalQueued!: () => void;
    const queued = new Promise<void>((resolve) => {
      signalQueued = resolve;
    });
    const waiters: Array<() => void> = [];

    let releaseInFlight!: () => void;
    const inFlightGate = new Promise<void>((resolve) => {
      releaseInFlight = resolve;
    });
    const origUpsertOld = backendOld.upsertEvent.getMockImplementation()!;
    let startedInFlight!: () => void;
    const inFlightStarted = new Promise<void>((resolve) => {
      startedInFlight = resolve;
    });
    backendOld.upsertEvent.mockImplementationOnce(async (msg, sess) => {
      startedInFlight();
      await inFlightGate;
      await origUpsertOld(msg, sess);
    });

    const resolver: DshStorageResolverService = {
      leaseBackend: vi.fn(async () => {
        while (activeLeases >= maxConcurrentLeases) {
          signalQueued();
          await new Promise<void>((resolve) => waiters.push(resolve));
        }
        activeLeases++;
        peakLeases = Math.max(peakLeases, activeLeases);
        const leasedTarget = activeTarget;
        leasedTarget.refs++;
        let released = false;
        return {
          backend: leasedTarget.backend,
          targetId: leasedTarget.id,
          release: async () => {
            if (released) return;
            released = true;
            leasedTarget.refs--;
            activeLeases--;
            waiters.shift()?.();
            if (leasedTarget.retired && leasedTarget.refs === 0 && !leasedTarget.closed) {
              leasedTarget.closed = true;
              await leasedTarget.backend.close();
            }
          },
        } satisfies StorageBackendLease;
      }),
    };

    ctx.provide('dshStorageResolver', resolver);
    apply(ctx, dynamicOnlyConfig);
    const service = ctx.get('dshStorage')!;

    const s1 = { id: 's-1' };
    const s2 = { id: 's-2' };
    service.bindSession(s1, 'tenant-rot-a');
    service.bindSession(s2, 'tenant-rot-b');

    // Start an in-flight write on cred-v1.
    ctx.emit('session/event', s1 as any, userEvent('before-rotation', 'm1') as any);
    await inFlightStarted;

    try {
      // Rotate credentials AND start a concurrent second-scope write while s1 holds the sole budget slot.
      activeTarget.retired = true;
      const retiredRef = activeTarget;
      activeTarget = nextTarget;
      ctx.emit('session/event', s2 as any, userEvent('after-rotation', 'm2') as any);
      await queued;
      // s2 is queued waiting on the connection budget; retired backend stays open until s1 finishes.
      expect(retiredRef.closed).toBe(false);
      expect(backendOld.close).not.toHaveBeenCalled();

      // Release s1's transaction and flush both: old backend closes after s1 releases, s2 lands on cred-v2.
      releaseInFlight();
      await Promise.all([
        ctx.parallel('session/flush', s1 as any),
        ctx.parallel('session/flush', s2 as any),
      ]);
      expect(retiredRef.closed).toBe(true);
      expect(backendOld.close).toHaveBeenCalledTimes(1);
      expect(backendOld.messages.has('s-1\0m1')).toBe(true);
      expect(backendNew.messages.has('s-2\0m2')).toBe(true);
      expect(peakLeases).toBe(maxConcurrentLeases);

      // Dispose drains cleanly without calling close() on host-owned backendNew.
      await ctx.fiber.dispose();
      expect(activeLeases).toBe(0);
      expect(backendNew.close).not.toHaveBeenCalled();
      await backendNew.close();
      expect(backendNew.close).toHaveBeenCalledTimes(1);
    } finally {
      releaseInFlight();
    }
  });
});
