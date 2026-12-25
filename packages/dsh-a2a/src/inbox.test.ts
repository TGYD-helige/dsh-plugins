import { Message, Role, Task, TaskState } from '@a2a-js/sdk';
import { DefaultExecutionEventBus, RequestContext, ServerCallContext } from '@a2a-js/sdk/server';
import { Context } from '@deepseek-ai/cordis';
import type { Agent } from '@deepseek-ai/dsh-agent';
import type { UserMessage } from '@deepseek-ai/dsh-llm/types';
import type { Session, SessionEvent } from '@deepseek-ai/dsh-session';
import { afterEach, describe, expect, it, vi } from 'vitest';

vi.mock('@deepseek-ai/dsh-agent', () => ({ installModelSelection: vi.fn() }));

import { A2aBridge } from './bridge.js';
import { DshAgentExecutor } from './executor.js';
import { INBOX_EXTENSION, NativeInbox } from './inbox.js';
import { startA2aServer } from './server.js';
import { type ManagedTaskStore, MemoryTaskStore, SanitizedTaskStore } from './task-store.js';

const contexts: Context[] = [];
const cleanups: Array<() => Promise<void>> = [];

it('discovers scoped recovery candidates without resolving or waking agents', async () => {
  const store = new MemoryTaskStore();
  const user = { userName: 'owner', isAuthenticated: true };
  const call = new ServerCallContext({ tenant: 'Tenant', user });
  for (const [id, contextId, state] of [
    ['pending', 'Context', TaskState.TASK_STATE_SUBMITTED],
    ['paused', 'Context', TaskState.TASK_STATE_INPUT_REQUIRED],
    ['interrupted', 'context', TaskState.TASK_STATE_WORKING],
    ['done', 'completed', TaskState.TASK_STATE_COMPLETED],
    ['stopped', 'canceled', TaskState.TASK_STATE_CANCELED],
    ['failed', 'failed', TaskState.TASK_STATE_FAILED],
    ['rejected', 'rejected', TaskState.TASK_STATE_REJECTED],
    ['unknown', 'unknown', TaskState.TASK_STATE_UNSPECIFIED],
  ] as const)
    await store.save(Task.fromJSON({ id, contextId, status: { state } }), call);
  const f = harness([], store);
  const resolve = vi.spyOn(f.native, 'resolve');
  const create = vi.spyOn(f.ctx.get('agents')!, 'create');
  expect(await f.native.recoveryCandidates(call)).toEqual(['Context', 'context', 'unknown']);
  expect(
    await f.native.recoveryCandidates(new ServerCallContext({ tenant: 'tenant', user })),
  ).toEqual([]);
  expect(await f.native.recoveryCandidates(new ServerCallContext({ tenant: 'Tenant' }))).toEqual(
    [],
  );
  expect(await f.native.recoveryCandidates()).toEqual([]);
  expect(resolve).not.toHaveBeenCalled();
  expect(create).not.toHaveBeenCalled();
  expect(f.agent.send).not.toHaveBeenCalled();
  expect(f.agent.drive).not.toHaveBeenCalled();
});

it('resolves discovered retained input in its original tenant and owner scope', async () => {
  const first = harness([], new MemoryTaskStore(), true);
  first.send('one', { parked: true });
  await vi.waitFor(() => expect(first.agent.inbox.nextTurn).toHaveLength(1));
  await first.native.shutdown();
  const anonymous = new ServerCallContext();
  const call = new ServerCallContext({
    tenant: 'Tenant',
    user: { userName: 'owner', isAuthenticated: true },
  });
  const snapshot = await first.store.load('task-one', anonymous);
  await first.store.save(snapshot!, call);
  await first.store.delete('task-one', anonymous);
  const restored = harness([], first.store, true);
  await restored.start();
  expect(await restored.native.recoveryCandidates(call)).toEqual(['context']);
  const resolving = restored.native.resolve('context', call);
  await expect(restored.native.resolve('context', anonymous)).rejects.toThrow('scope');
  const agent = await resolving;
  expect(agent.inbox.nextTurn).toHaveLength(1);
  expect(restored.consumed).toEqual([]);
  expect(restored.agent.drive).not.toHaveBeenCalled();
  await expect(restored.native.resolve('context', anonymous)).rejects.toThrow('scope');
  expect(await restored.native.resolve('context', call)).toBe(agent);
});
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  await Promise.all(contexts.splice(0).map((ctx) => ctx.fiber.dispose()));
  vi.restoreAllMocks();
});

function harness(
  seed: SessionEvent[] = [],
  store: ManagedTaskStore = new MemoryTaskStore(),
  retainPending = false,
  streamUpdateIntervalMs = 0,
  holdTurn?: Promise<void>,
) {
  const ctx = new Context();
  contexts.push(ctx);
  const log = structuredClone(seed);
  const nextTurn: UserMessage[] = [];
  const nextStep: UserMessage[] = [];
  const session = {
    id: 'context',
    get seq() {
      return log.length;
    },
    snapshotEvents: () => log.slice(),
    append(type: string, data: unknown) {
      const event = {
        type,
        data: JSON.parse(JSON.stringify(data)),
        seq: log.length,
        time: Date.now(),
      };
      log.push(event as SessionEvent);
      if (event.type === 'agent/inbox/spliced') {
        const splice = event.data as any;
        const items = splice.target === 'next-turn' ? nextTurn : nextStep;
        items.splice(splice.start, splice.removedCount ?? 0, ...splice.inserted);
      }
      ctx.emit('session/event', session as never, event as never);
      return event;
    },
  } as unknown as Session;
  const append = (target: string, message: UserMessage) => {
    const items = target === 'next-turn' ? nextTurn : nextStep;
    session.append('agent/inbox/spliced', {
      target,
      start: items.length,
      inserted: [message],
    } as never);
    ctx.emit('agent/inbox/inserted', { agent, message });
  };
  let activity: Promise<void> | undefined;
  let aborted = false;
  const consumed: string[] = [];
  const agent = {
    id: 'context',
    session,
    status: 'idle',
    options: {},
    inbox: {
      nextTurn,
      nextStep,
      clear: () => {
        for (const target of ['next-step', 'next-turn']) {
          const items = target === 'next-turn' ? nextTurn : nextStep;
          session.append('agent/inbox/spliced', {
            target,
            start: 0,
            removedCount: items.length,
            inserted: [],
            outcome: 'canceled',
          } as never);
        }
      },
      append,
      prepend(target: string, message: UserMessage) {
        session.append('agent/inbox/spliced', { target, start: 0, inserted: [message] } as never);
      },
      splice(target: string, start: number, removedCount: number, inserted: UserMessage[]) {
        session.append('agent/inbox/spliced', { target, start, removedCount, inserted } as never);
      },
      replace(id: string, message: UserMessage) {
        const items = nextTurn.some((m) => m.id === id) ? nextTurn : nextStep;
        const index = items.findIndex((m) => m.id === id);
        if (index < 0) return false;
        session.append('agent/inbox/spliced', {
          target: items === nextTurn ? 'next-turn' : 'next-step',
          start: index,
          removedCount: 1,
          inserted: [message],
          outcome: 'canceled',
        });
        return true;
      },
      remove(id: string) {
        for (const items of [nextTurn, nextStep]) {
          const index = items.findIndex((m) => m.id === id);
          if (index >= 0) {
            session.append('agent/inbox/spliced', {
              target: items === nextTurn ? 'next-turn' : 'next-step',
              start: index,
              removedCount: 1,
              inserted: [],
              outcome: 'canceled',
            } as never);
            return true;
          }
        }
        return false;
      },
    },
    send: vi.fn((message: UserMessage, target: string, wake: boolean) => {
      append(target, message);
      if (wake) drive();
    }),
    drive: vi.fn(() => {
      if (activity || (!nextTurn.length && !nextStep.length)) return;
      aborted = false;
      agent.status = 'running';
      activity = Promise.resolve()
        .then(async () => {
          let turn = 0;
          while (!aborted && (nextTurn.length || nextStep.length)) {
            turn++;
            session.append('turn/start', { turn });
            const messages: UserMessage[] = [];
            for (const [target, items, count] of [
              ['next-step', nextStep, nextStep.length],
              ['next-turn', nextTurn, Math.min(1, nextTurn.length)],
            ] as const) {
              const removed = items.slice(0, count);
              session.append('agent/inbox/spliced', {
                target,
                start: 0,
                removedCount: count,
                inserted: [],
              });
              messages.push(...removed);
              for (const message of removed)
                ctx.emit('agent/inbox/claimed', { agent, message, turn });
            }
            try {
              await ctx.waterfall(
                'agent/pre-step',
                {
                  agent,
                  messages,
                  turn,
                  step: 1,
                  modelSelection: { provider: 'mock', model: 'mock' },
                  signal: new AbortController().signal,
                },
                async () => ({ kind: 'enter' as const, messages }),
              );
              if (aborted) break;
              for (const message of messages) {
                consumed.push(message.id);
                session.append(
                  'user/message',
                  message as never,
                  { surfaceOp: { kind: 'append' } } as never,
                );
              }
              if (holdTurn) await holdTurn;
              session.append('turn/end', { turn, reason: { kind: 'completed' } });
            } catch {
              session.append('turn/end', {
                turn,
                reason: { kind: 'error', error: 'prepare failed' },
              } as never);
            }
          }
        })
        .finally(() => {
          activity = undefined;
          agent.status = 'idle';
        });
    }),
    cancel: vi.fn(() => {
      aborted = true;
    }),
    whenIdle: async () => {
      await activity;
    },
  } as unknown as Agent & { drive(): void; status: string };
  const drive = () => agent.drive();
  for (const event of seed) {
    if (event.type !== 'agent/inbox/spliced') continue;
    const items = event.data.target === 'next-turn' ? nextTurn : nextStep;
    items.splice(event.data.start, event.data.removedCount ?? 0, ...event.data.inserted);
  }
  const handle = {
    agent,
    dispose: vi.fn(async () => {
      await agent.whenIdle();
    }),
  };
  ctx.provide('agents', {
    create: async () => handle,
    resume: async () => handle,
  } as never);
  const bridge = new A2aBridge(ctx, { cwd: '/tmp' });
  const native = new NativeInbox(ctx, bridge, store, retainPending, false, streamUpdateIntervalMs);
  const executor = new DshAgentExecutor(bridge, undefined, streamUpdateIntervalMs);
  const send = (
    id: string,
    options: { parked?: boolean; taskId?: string; target?: string } = {},
  ) => {
    const context = new ServerCallContext({ requestedExtensions: [INBOX_EXTENSION] } as never);
    const message = Message.fromJSON({
      messageId: id,
      contextId: 'context',
      taskId: options.taskId ?? '',
      role: Role.ROLE_USER,
      parts: [{ text: id }],
      extensions: [INBOX_EXTENSION],
      metadata: {
        [INBOX_EXTENSION]: { wakeup: !options.parked, target: options.target ?? 'next-turn' },
      },
    });
    const bus = new DefaultExecutionEventBus();
    const events: any[] = [];
    bus.on('event', (event) => events.push(event));
    const execution = executor.execute(
      new RequestContext(
        { tenant: '', message, configuration: undefined, metadata: undefined },
        options.taskId ?? `task-${id}`,
        'context',
        context,
      ),
      bus,
    );
    return { execution, events };
  };
  const start = async () => {
    const server = await startA2aServer({
      host: '127.0.0.1',
      port: 0,
      basePath: '/a2a',
      card: { name: 'native', description: '', version: '1' },
      executor,
      taskStore: store,
      extensions: [{ uri: INBOX_EXTENSION, description: '', required: false, params: undefined }],
      beforeMessage: (message, context) => native.beforeMessage(message, context),
    });
    native.server = server;
    cleanups.push(() => server.close());
    cleanups.push(() => bridge.dispose());
    return server;
  };
  return { ctx, native, bridge, store, agent, log, consumed, send, handle, start };
}

describe('native A2A inbox', () => {
  it('cancels file preparation and admits the next message without waiting for the backend', async () => {
    const f = harness();
    let supplied: AbortSignal | undefined;
    let release!: (value: { readablePath: string }) => void;
    const materializeFile = vi.fn(({ signal }: { signal?: AbortSignal }) => {
      supplied = signal;
      return new Promise<{ readablePath: string }>((resolve) => {
        release = resolve;
      });
    });
    f.ctx.provide('a2aFileMaterializer', { materializeFile });
    const message = Message.fromJSON({
      messageId: 'file',
      contextId: 'context',
      role: 'ROLE_USER',
      parts: [{ text: 'placeholder' }],
    });
    message.parts = [
      {
        content: { $case: 'raw', value: Buffer.from('file') },
        mediaType: 'text/plain',
        filename: 'a.txt',
        metadata: undefined,
      },
    ];
    const context = new ServerCallContext();
    const bus = new DefaultExecutionEventBus();
    const executing = f.native.execute(
      new RequestContext(
        { tenant: '', message, configuration: undefined, metadata: undefined },
        'file-task',
        'context',
        context,
      ),
      bus,
    );
    await vi.waitFor(() => expect(materializeFile).toHaveBeenCalledOnce());
    try {
      await f.native.cancel('file-task');
      await executing;
      expect(supplied?.aborted).toBe(true);
      expect(f.agent.inbox.nextTurn).toHaveLength(0);
      await f.send('after').execution;
      expect(f.consumed).toHaveLength(1);
    } finally {
      release({ readablePath: '/remote/a.txt' });
      await executing;
      await f.bridge.dispose();
    }
  });

  it('bounds parallel task checkpoints and drains all bulk-clear writes before reporting failure', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store);
    const queued = Array.from({ length: 12 }, (_, index) =>
      f.send(`bulk-${index}`, { parked: true }),
    );
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(12));
    const save = store.save.bind(store);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let active = 0,
      peak = 0,
      writes = 0;
    let failedId = '';
    vi.spyOn(store, 'save').mockImplementation(async (task, context) => {
      writes++;
      active++;
      peak = Math.max(peak, active);
      const fail = !failedId;
      if (fail) failedId = task.id;
      try {
        await gate;
        if (fail) throw new Error('one checkpoint failed');
        await save(task, context);
      } finally {
        active--;
      }
    });
    const clearing = f.native.clearPending('context').then(
      () => undefined,
      (error) => error,
    );
    try {
      await vi.waitFor(() => expect(active).toBeGreaterThan(1));
      expect(peak).toBeLessThanOrEqual(4);
      release();
      expect(await clearing).toMatchObject({ message: 'one checkpoint failed' });
      expect(writes).toBe(12);
      expect(active).toBe(0);
      expect(peak).toBeLessThanOrEqual(4);
      await f.native.cancel(failedId);
      expect((await store.load(failedId, new ServerCallContext()))?.status?.state).toBe(
        TaskState.TASK_STATE_CANCELED,
      );
      await Promise.all(queued.map((request) => request.execution));
    } finally {
      release();
      await clearing;
      await f.native.shutdown();
    }
  });

  it('records only the moved interval and skips a redundant head reorder during execute', async () => {
    const f = harness();
    const queued = ['one', 'two', 'three', 'four'].map((id) => f.send(id, { parked: true }));
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(4));
    const original = f.agent.inbox.nextTurn.map((message) => message.id);
    const offset = f.log.length;
    await f.native.move('context', original[2], 1);
    const events = f.log.slice(offset).filter((event) => event.type === 'agent/inbox/spliced');
    expect(events).toHaveLength(1);
    expect(events[0].data).toMatchObject({ start: 1, removedCount: 2 });
    expect(events[0].data.inserted.map((message) => message.id)).toEqual([
      original[2],
      original[1],
    ]);
    expect(f.agent.inbox.nextTurn.map((message) => message.id)).toEqual([
      original[0],
      original[2],
      original[1],
      original[3],
    ]);
    const executing = f.log.length;
    await f.native.executePending('context', original[0]);
    await Promise.all(queued.map((request) => request.execution));
    expect(
      f.log
        .slice(executing)
        .filter((event) => event.type === 'agent/inbox/spliced')
        .some((event) => event.data.inserted.length > 1),
    ).toBe(false);
  });

  it('clears a batch without a durability flush per queued task', async () => {
    const f = harness();
    const flush = vi.fn(async () => true);
    f.ctx.provide('sessions', { flush } as never);
    const queued = Array.from({ length: 20 }, (_, index) =>
      f.send(`queued-${index}`, { parked: true }),
    );
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(20));
    flush.mockClear();
    const snapshot = await f.native.clearPending('context');
    expect(snapshot.nextTurn).toEqual([]);
    await Promise.all(queued.map((request) => request.execution));
    expect(flush.mock.calls.length).toBeGreaterThan(0);
    expect(flush.mock.calls.length).toBeLessThan(5);
  });

  async function abortAtCheckpoint(
    action: 'cancel' | 'clear' | 'dispose' | 'shutdown',
    settleOperationFirst = false,
  ) {
    const store = new MemoryTaskStore();
    let checkpointed!: () => void;
    let releaseCheckpoint!: () => void;
    const checkpointStarted = new Promise<void>((resolve) => (checkpointed = resolve));
    const checkpointGate = new Promise<void>((resolve) => (releaseCheckpoint = resolve));
    const save = store.save.bind(store);
    Object.assign(store, {
      checkpoint: async (
        task: Parameters<MemoryTaskStore['save']>[0],
        context: ServerCallContext,
      ) => {
        await save(task, context);
        checkpointed();
        await checkpointGate;
      },
    });
    const f = harness([], store, action === 'shutdown');
    const pending = f.send('one', { parked: true });
    await checkpointStarted;
    let operation: Promise<unknown>;
    if (action === 'cancel') operation = f.native.cancel('task-one');
    else if (action === 'clear') operation = f.native.clear('context');
    else if (action === 'shutdown') operation = f.native.shutdown();
    else {
      f.ctx.emit('session/disposed', f.agent.session);
      operation = Promise.resolve();
    }
    if (settleOperationFirst) {
      await operation;
      releaseCheckpoint();
      await pending.execution;
    } else {
      releaseCheckpoint();
      await Promise.all([pending.execution, operation]);
    }
    return { f, store };
  }

  it('discards a checkpoint commit when ordinary cancel wins the admission race', async () => {
    const { f, store } = await abortAtCheckpoint('cancel');
    const snapshot = await store.load('task-one', new ServerCallContext());
    expect(snapshot?.status?.state).toBe(TaskState.TASK_STATE_CANCELED);
    expect(f.agent.send).toHaveBeenCalledOnce();
    expect(f.agent.inbox.nextTurn).toHaveLength(0);
  });

  it('discards a late checkpoint commit after clear has completed', async () => {
    const { f } = await abortAtCheckpoint('clear', true);
    expect(f.agent.send).toHaveBeenCalledOnce();
    expect(f.agent.inbox.nextTurn).toHaveLength(0);
  });

  it('retains a checkpoint commit through disposal', async () => {
    const { f } = await abortAtCheckpoint('dispose');
    expect(f.agent.send).toHaveBeenCalledOnce();
    expect(f.agent.inbox.nextTurn.map((message) => message.id)).toHaveLength(1);
  });

  it('scans the session log once for a batch of restored tasks and preserves queue order', async () => {
    const store = new MemoryTaskStore();
    const first = harness([], store, true);
    const requests = Array.from({ length: 12 }, (_, i) =>
      first.send(`queued-${i}`, { parked: true }),
    );
    await vi.waitFor(() => expect(first.agent.inbox.nextTurn).toHaveLength(12));
    const ids = first.agent.inbox.nextTurn.map((message) => message.id);
    await first.native.shutdown();
    await Promise.all(requests.map((request) => request.execution));
    const restored = harness(structuredClone(first.log), store, true);
    const snapshots = vi.spyOn(restored.agent.session, 'snapshotEvents');
    await restored.start();
    await restored.native.resolve('context');
    expect(restored.agent.inbox.nextTurn.map((message) => message.id)).toEqual(ids);
    expect(snapshots.mock.calls.length).toBeLessThanOrEqual(3);
  });

  it('recovers checkpoint-committed input after retain-pending shutdown', async () => {
    const { f, store } = await abortAtCheckpoint('shutdown');
    expect(f.agent.inbox.nextTurn.map((message) => message.id)).toHaveLength(1);
    const snapshot = await store.load('task-one', new ServerCallContext());
    expect(snapshot?.status?.state).toBe(TaskState.TASK_STATE_SUBMITTED);
    expect(snapshot?.metadata).toHaveProperty(
      'https://github.com/TGYD-helige/dsh-plugins/blob/main/packages/dsh-a2a/README.md#retained-inputs',
    );

    const restored = harness(structuredClone(f.log), store, true);
    await restored.start();
    await restored.native.resolve('context');
    expect(restored.agent.inbox.nextTurn.map((message) => message.id)).toHaveLength(1);
    restored.agent.drive();
    await restored.agent.whenIdle();
    expect(restored.consumed).toHaveLength(1);
  });

  it('coalesces streamed deltas for a task restored into the native inbox', async () => {
    const store = new MemoryTaskStore();
    const first = harness([], store, true);
    const request = first.send('one', { parked: true });
    await vi.waitFor(() => expect(first.agent.inbox.nextTurn).toHaveLength(1));
    await first.native.shutdown();
    await request.execution;

    const restored = harness(structuredClone(first.log), store, true, 20);
    await restored.start();
    await restored.native.resolve('context');

    const internals = restored.native as unknown as {
      contexts: Map<
        string,
        {
          tasks: Map<
            string,
            { bus: { on(name: 'event', listener: (event: Record<string, any>) => void): void } }
          >;
        }
      >;
    };
    const task = internals.contexts.get('context')!.tasks.get('task-one')!;
    const seen: Record<string, any>[] = [];
    task.bus.on('event', (event) => seen.push(event));
    // Restored work becomes active when its retained input is claimed.
    restored.ctx.emit('agent/inbox/claimed', {
      agent: restored.agent,
      message: restored.agent.inbox.nextTurn[0]!,
      turn: 1,
    } as never);
    for (const text of ['hel', 'lo ', 'there'])
      restored.ctx.emit('agent/assistant-stream', {
        agent: restored.agent,
        frame: { type: 'chunk', chunk: { type: 'text-delta', index: 0, text } },
      } as never);

    const streamedTexts = () =>
      seen
        .filter((event) => event.kind === 'statusUpdate')
        .map((event) => event.data.status?.message?.parts?.[0]?.content?.value);
    expect(streamedTexts()).toEqual([]);
    await vi.waitFor(() => expect(streamedTexts()).toEqual(['hello there']));
  });

  it('resumes terminal retained input under a fresh task', async () => {
    const f = harness([], new MemoryTaskStore(), true);
    f.send('one', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    await f.native.shutdown();
    const context = new ServerCallContext();
    const previous = await f.store.load('task-one', context);
    await f.store.save(
      {
        ...previous!,
        status: { ...previous!.status!, state: TaskState.TASK_STATE_CANCELED },
      },
      context,
    );

    const restored = harness(structuredClone(f.log), f.store, true);
    await restored.start();
    await restored.native.resolve('context');
    const taskId = await restored.native.resume('context', 'task-one');
    await restored.agent.whenIdle();
    expect(taskId).not.toBe('task-one');
    expect(restored.consumed).toHaveLength(1);
    await vi.waitFor(async () => {
      expect((await restored.store.load(taskId, context))?.status?.state).toBe(
        TaskState.TASK_STATE_COMPLETED,
      );
    });
    const replacement = await restored.store.load(taskId, context);
    expect(replacement?.history[0].referenceTaskIds).toContain('task-one');
  });

  it.each([
    { restart: false, consumed: false, claimed: false },
    { restart: false, consumed: true, claimed: false },
    { restart: true, consumed: false, claimed: false },
    { restart: true, consumed: true, claimed: false },
    { restart: false, consumed: false, claimed: true },
  ])(
    'reuses resumed input after cleanup failure (restart=$restart, consumed=$consumed, claimed=$claimed)',
    async ({ restart, consumed, claimed }) => {
      const store = new MemoryTaskStore();
      const first = harness([], store, true);
      first.send('one', { parked: true });
      await vi.waitFor(() => expect(first.agent.inbox.nextTurn).toHaveLength(1));
      await first.native.shutdown();
      const call = new ServerCallContext();
      const previous = (await store.load('task-one', call))!;
      previous.status!.state = TaskState.TASK_STATE_CANCELED;
      await store.save(previous, call);
      const second = harness([], store, true);
      await second.start();
      const save = store.save.bind(store);
      const canonical = `${INBOX_EXTENSION}#retained-inputs`;
      const failure = vi.spyOn(store, 'save').mockImplementation(async (task, context) => {
        if (task.id === 'task-one' && !task.metadata?.[canonical])
          throw new Error('source cleanup failed');
        await save(task, context);
      });
      await expect(second.native.resume('context', 'task-one')).rejects.toThrow(
        'source cleanup failed',
      );
      failure.mockRestore();
      const third = restart ? harness(structuredClone(second.log), store, true) : second;
      if (restart) await third.start();
      await third.native.resolve('context');
      const resumed = third.agent.inbox.nextTurn[0].source;
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let preparing = false;
      if (claimed) {
        third.ctx.on('a2a/before-step', async () => {
          preparing = true;
          await gate;
        });
        third.agent.drive();
        await vi.waitFor(() => expect(preparing).toBe(true));
      } else if (consumed) {
        third.agent.drive();
        await third.agent.whenIdle();
      }
      expect(third.consumed).toHaveLength(consumed ? 1 : 0);
      expect(resumed.kind).toBe('a2a');
      let id: string;
      try {
        id = await third.native.resume('context', 'task-one');
      } finally {
        release();
      }
      await third.agent.whenIdle();
      expect(id).toBe(resumed.kind === 'a2a' ? resumed.taskId : undefined);
      expect(third.consumed).toHaveLength(1);
      expect((await store.load('task-one', call))?.metadata).not.toHaveProperty(canonical);
      expect((await store.load(id, call))?.metadata).not.toHaveProperty(canonical);
      await vi.waitFor(async () =>
        expect((await store.load(id, call))?.status?.state).toBe(TaskState.TASK_STATE_COMPLETED),
      );
      await expect(third.native.resume('context', id)).rejects.toThrow('no retained input');
    },
  );

  it('does not transfer the same retained input twice concurrently', async () => {
    const store = new MemoryTaskStore();
    const first = harness([], store, true);
    first.send('one', { parked: true });
    await vi.waitFor(() => expect(first.agent.inbox.nextTurn).toHaveLength(1));
    await first.native.shutdown();
    const call = new ServerCallContext();
    const previous = (await store.load('task-one', call))!;
    previous.status!.state = TaskState.TASK_STATE_CANCELED;
    await store.save(previous, call);
    const restored = harness([], store, true);
    await restored.start();
    const results = await Promise.allSettled([
      restored.native.resume('context', 'task-one'),
      restored.native.resume('context', 'task-one'),
    ]);
    expect(results.filter((result) => result.status === 'fulfilled')).toHaveLength(1);
    expect(results.filter((result) => result.status === 'rejected')).toHaveLength(1);
    await restored.agent.whenIdle();
    expect(restored.consumed).toHaveLength(1);
  });

  it('keeps moved existing inputs in retained insertion indexes', async () => {
    const store = new MemoryTaskStore();
    const first = harness([], store, true);
    first.send('one', { parked: true });
    await vi.waitFor(() => expect(first.agent.inbox.nextTurn).toHaveLength(1));
    const existing = first.agent.inbox.nextTurn[0];
    const moved = { ...existing, source: { ...existing.source, queuedAt: 2 } };
    first.agent.inbox.append('next-step', moved);
    first.agent.inbox.splice('next-turn', 0, 1, []);
    const original = Message.fromJSON(JSON.parse((moved.source as any).message));
    original.messageId = 'missing';
    const missing = {
      ...existing,
      id: 'missing',
      content: [{ type: 'text' as const, text: 'missing' }],
      source: {
        ...moved.source,
        queuedAt: 1,
        message: JSON.stringify(Message.toJSON(original)),
      },
    };
    const context = new ServerCallContext();
    const snapshot = await store.load('task-one', context);
    snapshot!.metadata = {
      ...snapshot!.metadata,
      'https://github.com/TGYD-helige/dsh-plugins/blob/main/packages/dsh-a2a/README.md#retained-inputs':
        JSON.stringify([
          { position: 0, target: 'next-turn', message: missing },
          { position: 1, target: 'next-turn', message: moved },
        ]),
    };
    await store.save(snapshot!, context);

    const restored = harness(structuredClone(first.log), store, true);
    await restored.start();
    await restored.native.resolve('context');
    expect(restored.agent.inbox.nextTurn.map((message) => message.id)).toEqual([
      'missing',
      existing.id,
    ]);
  });

  it('publishes only committed protocol inputs and keeps internal user messages private', async () => {
    const f = harness();
    const original = f.send('one', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    const userEvents = () =>
      original.events.filter(
        (event) =>
          event.kind === 'statusUpdate' && event.data.status.message?.role === Role.ROLE_USER,
      );
    expect(userEvents()).toEqual([]);
    f.ctx.on('a2a/before-step', () => {
      for (const kind of ['hook', 'goal', 'runtime-context', 'subagent'])
        f.agent.session.append(
          'user/message',
          {
            id: kind,
            role: 'user',
            source: { kind },
            content: [{ type: 'text', text: 'private model context' }],
          } as never,
          { surfaceOp: 'append' } as never,
        );
    });
    f.agent.drive();
    await original.execution;
    expect(userEvents()).toHaveLength(1);
    expect(userEvents()[0].data.status).toMatchObject({
      state: TaskState.TASK_STATE_WORKING,
      message: { messageId: 'one', taskId: 'task-one', role: Role.ROLE_USER },
    });
    expect(JSON.stringify(original.events)).not.toContain('private model context');
  });

  it('removes owned input when the admission flush fails after send', async () => {
    const f = harness();
    f.ctx.on('session/flush', () => {
      if (f.agent.inbox.nextTurn.length) throw new Error('admission checkpoint failed');
    });
    const request = f.send('one', { parked: true });
    await request.execution;
    expect(request.events.at(-1).data.status.state).toBe(TaskState.TASK_STATE_FAILED);
    expect(f.agent.inbox.nextTurn).toHaveLength(0);
    expect(f.consumed).toHaveLength(0);
  });

  it('releases a follow-up reservation on shutdown while a prior write is stalled', async () => {
    const backend = new MemoryTaskStore();
    const store = new SanitizedTaskStore(backend);
    const f = harness([], store);
    const first = f.send('one', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    const release = vi.fn(async () => {});
    f.ctx.provide('a2aAdmission', { reserve: async () => true, release });
    const context = new ServerCallContext();
    const task = await store.load('task-one', context);
    let resume!: () => void;
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    vi.spyOn(backend, 'save').mockReturnValueOnce(gate);
    const write = store.checkpoint(task!, context);
    const drain = vi.spyOn(store, 'drainWrites');
    const second = f.send('two', { taskId: 'task-one', parked: true });
    await vi.waitFor(() => expect(drain).toHaveBeenCalled());
    const shutdown = f.native.shutdown();
    try {
      await vi.waitFor(() => expect(release).toHaveBeenCalledOnce());
      expect(f.agent.send).toHaveBeenCalledOnce();
    } finally {
      resume();
      await Promise.all([write, shutdown, first.execution, second.execution]);
    }
  });

  it('preserves buffered text in the HTTP follow-up snapshot and managed history', async () => {
    let resume!: () => void;
    const hold = new Promise<void>((resolve) => {
      resume = resolve;
    });
    const backend = new MemoryTaskStore();
    const store = new SanitizedTaskStore(backend);
    const f = harness([], store, false, 3000, hold);
    const server = await f.start();
    const send = async (messageId: string, taskId?: string) => {
      const response = await fetch(`http://127.0.0.1:${server.port}/a2a/`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 1,
          method: 'SendMessage',
          params: {
            message: {
              messageId,
              taskId,
              contextId: 'context',
              role: 'user',
              parts: [{ text: messageId }],
            },
            configuration: { returnImmediately: true },
          },
        }),
      });
      return Task.fromJSON(((await response.json()) as { result: { task: unknown } }).result.task);
    };
    try {
      const { id } = await send('one');
      await vi.waitFor(() => expect(f.consumed).toHaveLength(1));
      f.ctx.emit('agent/assistant-stream', {
        agent: f.agent,
        frame: { type: 'chunk', chunk: { type: 'text-delta', index: 0, text: 'earlier' } },
      } as never);
      const snapshot = await send('two', id);
      const context = new ServerCallContext();
      for (const task of [snapshot, await store.load(id, context), await backend.load(id, context)])
        expect(task?.history.map((m) => m.parts[0].content?.value)).toEqual([
          'one',
          'earlier',
          'two',
        ]);
    } finally {
      resume();
      await f.agent.whenIdle();
    }
  });

  it('flushes pending text before a same-task follow-up publishes its snapshot', async () => {
    const f = harness([], new MemoryTaskStore(), false, 3000);
    const first = f.send('one', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    f.ctx.emit('agent/inbox/claimed', {
      agent: f.agent,
      message: f.agent.inbox.nextTurn[0]!,
      turn: 1,
    } as never);
    f.ctx.emit('agent/assistant-stream', {
      agent: f.agent,
      frame: { type: 'chunk', chunk: { type: 'text-delta', index: 0, text: 'earlier' } },
    } as never);
    const second = f.send('two', { taskId: 'task-one', parked: true });
    try {
      await vi.waitFor(() => expect(second.events[0]?.kind).toBe('task'));
      expect(first.events.at(-1).data.status.message?.parts[0].content.value).toBe('earlier');
    } finally {
      await f.native.cancel('task-one');
      await Promise.all([first.execution, second.execution]);
    }
  });

  it('rejects duplicate follow-up admission without terminating the accepted task', async () => {
    const f = harness();
    const original = f.send('one', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    const duplicate = Message.fromJSON({
      messageId: 'one',
      taskId: 'task-one',
      contextId: 'context',
      role: 'ROLE_USER',
      parts: [{ text: 'one' }],
    });
    await expect(f.native.beforeMessage(duplicate, new ServerCallContext())).rejects.toThrow(
      'already queued',
    );
    expect(f.agent.inbox.nextTurn).toHaveLength(1);
    const trigger = f.send('trigger');
    await trigger.execution;
    await original.execution;
    expect(original.events.at(-1).data.status.state).toBe(TaskState.TASK_STATE_COMPLETED);
    expect(f.consumed).toHaveLength(2);
  });

  it('releases admission and execution waiters when clearing a stalled admission', async () => {
    const f = harness();
    const hook = vi.fn(
      ({ signal }: { signal: AbortSignal }) =>
        new Promise<void>((resolve) =>
          signal.addEventListener('abort', () => resolve(), { once: true }),
        ),
    );
    f.ctx.on('a2a/before-followup', hook);
    const pending = f.send('one');
    await vi.waitFor(() => expect(hook).toHaveBeenCalledOnce());
    await f.bridge.clearContext('context');
    await pending.execution;
    expect(f.consumed).toEqual([]);
  });

  it('admits new input after aborting a hook that never cooperates', async () => {
    const f = harness();
    const hook = vi.fn(({ a2aMessage }: { a2aMessage: Message }) =>
      a2aMessage.messageId === 'one' ? new Promise<void>(() => {}) : undefined,
    );
    f.ctx.on('a2a/before-followup', hook);
    const first = f.send('one');
    await vi.waitFor(() => expect(hook).toHaveBeenCalledOnce());
    await f.bridge.clearContext('context');
    await first.execution;
    const second = f.send('two');
    await second.execution;
    expect(f.consumed).toHaveLength(1);
  });

  it('does not complete a task while a later turn waits at preparation', async () => {
    const f = harness();
    let settle!: () => void;
    let prepare!: () => void;
    const settlement = new Promise<void>((resolve) => {
      settle = resolve;
    });
    const preparation = new Promise<void>((resolve) => {
      prepare = resolve;
    });
    f.ctx.on('a2a/task-settlement', () => settlement);
    const hook = vi.fn(async ({ a2aMessage }: { a2aMessage: Message }) => {
      if (a2aMessage.messageId === 'two') await preparation;
    });
    f.ctx.on('a2a/before-step', hook);
    const first = f.send('one');
    await vi.waitFor(() => expect(f.consumed).toHaveLength(1));
    await f.agent.whenIdle();
    const second = f.send('two', { taskId: 'task-one' });
    await vi.waitFor(() => expect(hook).toHaveBeenCalledTimes(2));
    settle();
    await Promise.resolve();
    expect(
      first.events.some(
        (event) =>
          event.kind === 'statusUpdate' &&
          event.data.status.state === TaskState.TASK_STATE_COMPLETED,
      ),
    ).toBe(false);
    prepare();
    await Promise.all([first.execution, second.execution]);
    expect(f.consumed).toHaveLength(2);
  });

  it('releases a parked execution on external session disposal', async () => {
    const f = harness();
    const pending = f.send('one', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    f.ctx.emit('session/disposed', f.agent.session);
    await pending.execution;
    expect(pending.events.at(-1).data.status.state).toBe(TaskState.TASK_STATE_CANCELED);
  });

  it('finishes waiters and agent cleanup even when shutdown flush fails', async () => {
    const f = harness();
    const pending = f.send('one', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    f.ctx.on('session/flush', () => {
      throw new Error('disk unavailable');
    });
    vi.spyOn(console, 'error').mockImplementation(() => {});
    await expect(f.native.shutdown()).rejects.toThrow('shutdown failed');
    await pending.execution;
    await f.bridge.dispose();
    expect(f.handle.dispose).toHaveBeenCalled();
  });

  it('reports admission commit failures during shutdown', async () => {
    const store = new MemoryTaskStore();
    Object.assign(store, {
      checkpoint: async () => {
        throw new Error('commit failed');
      },
    });
    const f = harness([], store, true);
    const pending = f.send('one', { parked: true });
    const shutdown = f.native.shutdown();
    await expect(shutdown).rejects.toMatchObject({
      errors: expect.arrayContaining([expect.objectContaining({ message: 'commit failed' })]),
    });
    await pending.execution;
  });

  it('parks standard messages until a real waking send drains the official queue', async () => {
    const f = harness();
    const first = f.send('one', { parked: true });
    const second = f.send('two', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(2));
    expect(f.consumed).toEqual([]);
    const trigger = f.send('trigger');
    await trigger.execution;
    await Promise.all([first.execution, second.execution]);
    expect(f.consumed).toHaveLength(3);
    expect(new Set(f.consumed).size).toBe(3);
    for (const [taskId, request] of [
      ['task-one', first],
      ['task-two', second],
    ] as const) {
      expect(
        request.events.filter((event) => event.kind === 'statusUpdate').at(-1).data.status.state,
      ).toBe(TaskState.TASK_STATE_COMPLETED);
      expect(
        request.events.every(
          (event) => (event.kind === 'task' ? event.data.id : event.data.taskId) === taskId,
        ),
      ).toBe(true);
    }
  });

  it('prepares each selected input after earlier work and isolates admission observer failures', async () => {
    const f = harness();
    const prepared: string[] = [];
    f.ctx.on('a2a/before-step', ({ a2aMessage }) => {
      prepared.push(a2aMessage.messageId);
    });
    f.ctx.on('a2a/message-admitted', () => {
      throw new Error('observer unavailable');
    });
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    const first = f.send('one', { parked: true });
    const second = f.send('two', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(2));
    expect(prepared).toEqual([]);
    const trigger = f.send('trigger');
    await trigger.execution;
    await Promise.all([first.execution, second.execution]);
    expect(prepared).toEqual(['one', 'two', 'trigger']);
    expect(error).toHaveBeenCalledWith(expect.stringContaining('[dsh-a2a]'), expect.any(Error));
  });

  it('pauses without consuming and wakes pending work in order', async () => {
    const f = harness();
    const first = f.send('one', { parked: true });
    const second = f.send('two', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(2));
    await f.native.pause('context');
    expect(f.consumed).toEqual([]);
    expect(f.agent.inbox.nextTurn).toHaveLength(2);
    expect(f.agent.inbox.nextStep).toHaveLength(0);
    await f.native.wake('context');
    await Promise.all([first.execution, second.execution]);
    const consumed = f.log
      .filter((event) => event.type === 'user/message')
      .map((event) => JSON.parse((event.data.source as any).message).messageId);
    expect(consumed).toEqual(['one', 'two']);
  });

  it('requeues an uncommitted claimed batch when pausing the active driver', async () => {
    const f = harness();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const hook = vi.fn(() => gate);
    f.ctx.on('a2a/before-step', hook);
    const pending = f.send('one');
    await vi.waitFor(() => expect(hook).toHaveBeenCalledOnce());
    const idle = f.agent.whenIdle;
    f.agent.whenIdle = async () => {
      f.agent.session.append('turn/end', {
        turn: 1,
        reason: { kind: 'aborted', reason: { kind: 'user' } },
      });
      await idle();
    };
    const pausing = f.native.pause('context');
    release();
    await pausing;
    expect(f.agent.inbox.nextTurn).toHaveLength(1);
    await f.native.wake('context');
    await pending.execution;
    const consumed = f.log
      .filter((event) => event.type === 'user/message')
      .map((event) => JSON.parse((event.data.source as any).message).messageId);
    expect(consumed).toEqual(['one']);
  });

  it('restores pause intent and consumes only after an explicit wake', async () => {
    const store = new MemoryTaskStore();
    const first = harness([], store, true);
    first.send('one', { parked: true });
    await vi.waitFor(() => expect(first.agent.inbox.nextTurn).toHaveLength(1));
    await first.native.pause('context');
    await first.native.shutdown();

    const restored = harness(structuredClone(first.log), store, true);
    await restored.start();
    await restored.native.resolve('context');
    expect(restored.consumed).toEqual([]);
    expect(restored.agent.inbox.nextTurn).toHaveLength(1);
    await restored.native.wake('context');
    await restored.agent.whenIdle();
    expect(restored.consumed).toHaveLength(1);
  });

  it('clears pending input even when the agent is idle', async () => {
    const f = harness();
    const queued = f.send('one', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    await f.native.clear('context');
    await queued.execution;
    expect(f.agent.inbox.nextTurn).toHaveLength(0);
  });

  it('serializes admission and rejects cross-protocol duplicates before TaskStore or inbox writes', async () => {
    const store = new MemoryTaskStore();
    const save = vi.spyOn(store, 'save');
    const f = harness([], store);
    let releaseExternal!: () => void;
    const externalBusy = new Promise<void>((resolve) => {
      releaseExternal = resolve;
    });
    const order: string[] = [];
    const seen = new Set<string>(['dup-msg']);
    const coordinate = vi.fn(
      async (
        request: {
          sessionId: string;
          protocol: 'a2a';
          messageId: string;
          taskId: string;
          signal: AbortSignal;
        },
        run: () => Promise<unknown>,
      ) => {
        order.push(`enter:${request.messageId}`);
        await externalBusy;
        if (seen.has(request.messageId)) {
          order.push(`reject:${request.messageId}`);
          throw new Error('Duplicate message across protocols.');
        }
        seen.add(request.messageId);
        try {
          return await run();
        } finally {
          order.push(`exit:${request.messageId}`);
        }
      },
    );
    f.ctx.provide('a2aAdmission', { coordinate });

    const duplicate = f.send('dup-msg', { parked: true });
    await vi.waitFor(() => expect(coordinate).toHaveBeenCalledTimes(1));
    expect(save).not.toHaveBeenCalled();
    expect(f.agent.send).not.toHaveBeenCalled();

    releaseExternal();
    await duplicate.execution;
    expect(save).not.toHaveBeenCalled();
    expect(f.agent.send).not.toHaveBeenCalled();
    expect(duplicate.events.at(-1)?.data.status.state).toBe(TaskState.TASK_STATE_FAILED);
    expect(duplicate.events.at(-1)?.data.status.message.parts[0].content.value).toContain(
      'Duplicate message across protocols.',
    );

    const fresh = f.send('fresh-msg', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    expect(order).toEqual(['enter:dup-msg', 'reject:dup-msg', 'enter:fresh-msg', 'exit:fresh-msg']);
    expect(save).toHaveBeenCalledTimes(1);
    expect(f.agent.send).toHaveBeenCalledTimes(1);

    const followupDup = Message.fromJSON({
      messageId: 'dup-msg',
      taskId: 'task-fresh-msg',
      contextId: 'context',
      role: 'ROLE_USER',
      parts: [{ text: 'dup-msg' }],
    });
    await expect(f.native.beforeMessage(followupDup, new ServerCallContext())).rejects.toThrow(
      'Duplicate message across protocols.',
    );
    expect(save).toHaveBeenCalledTimes(1);
    expect(f.agent.send).toHaveBeenCalledTimes(1);

    await f.native.clear('context');
    await fresh.execution;
  });

  it('releases a fresh pre-TaskStore reservation on confirmed pre-checkpoint cancellation without writing TaskStore or inbox', async () => {
    const store = new MemoryTaskStore();
    const save = vi.spyOn(store, 'save');
    const f = harness([], store);
    let finishReserve!: (reserved: boolean) => void;
    const release = vi.fn(async (_reservation: unknown) => {});
    const reserveStarted = new Promise<void>((resolve) => {
      const reserve = vi.fn(
        () =>
          new Promise<boolean>((done) => {
            finishReserve = done;
            resolve();
          }),
      );
      f.ctx.provide('a2aAdmission', { reserve, release });
    });

    const pending = f.send('one', { parked: true });
    await reserveStarted;
    await f.native.pause('context');
    finishReserve(true);
    await pending.execution;

    await vi.waitFor(() => expect(release).toHaveBeenCalledTimes(1));
    expect(release).toHaveBeenCalledWith(
      expect.objectContaining({
        session: f.agent.session,
        sessionId: 'context',
        taskId: 'task-one',
        messageId: 'one',
        dshMessageId: expect.any(String),
      }),
    );
    expect(release.mock.calls[0]?.[0]).not.toHaveProperty('signal');
    expect(save).not.toHaveBeenCalled();
    expect(f.agent.send).not.toHaveBeenCalled();
    expect(f.agent.inbox.nextTurn).toHaveLength(0);
  });

  it('skips release on pre-checkpoint cancellation when reserve did not create a fresh reservation', async () => {
    const store = new MemoryTaskStore();
    const save = vi.spyOn(store, 'save');
    const f = harness([], store);
    let finishReserve!: (reserved: boolean) => void;
    const release = vi.fn(async (_reservation: unknown) => {});
    const reserveStarted = new Promise<void>((resolve) => {
      f.ctx.provide('a2aAdmission', {
        reserve: vi.fn(
          () =>
            new Promise<boolean>((done) => {
              finishReserve = done;
              resolve();
            }),
        ),
        release,
      });
    });

    const pending = f.send('one', { parked: true });
    await reserveStarted;
    await f.native.pause('context');
    finishReserve(false);
    await pending.execution;

    expect(release).not.toHaveBeenCalled();
    expect(save).not.toHaveBeenCalled();
    expect(f.agent.send).not.toHaveBeenCalled();
  });

  it('completes inbox commit without releasing reservation when canceled after TaskStore checkpoint begins', async () => {
    const store = new MemoryTaskStore();
    let finishCheckpoint!: () => void;
    let checkpointStarted!: () => void;
    const checkpointEntered = new Promise<void>((resolve) => {
      checkpointStarted = resolve;
    });
    const originalSave = store.save.bind(store);
    vi.spyOn(store, 'save').mockImplementation(async (task, context) => {
      checkpointStarted();
      await new Promise<void>((resolve) => {
        finishCheckpoint = resolve;
      });
      await originalSave(task, context);
    });
    const f = harness([], store);
    const reserve = vi.fn(async () => true);
    const release = vi.fn(async (_reservation: unknown) => {});
    f.ctx.provide('a2aAdmission', { reserve, release });

    const pending = f.send('one', { parked: true });
    await checkpointEntered;
    await f.native.pause('context');
    finishCheckpoint();
    await pending.execution;
    await vi.waitFor(() => expect(f.agent.send).toHaveBeenCalledTimes(1));

    expect(reserve).toHaveBeenCalledTimes(1);
    expect(release).not.toHaveBeenCalled();
    expect(f.agent.inbox.nextTurn).toHaveLength(1);
    await f.native.clear('context');
  });

  it('propagates reservation flush failure without invoking TaskStore save, release, or inbox send', async () => {
    const store = new MemoryTaskStore();
    const save = vi.spyOn(store, 'save');
    const f = harness([], store);
    const release = vi.fn(async (_reservation: unknown) => {});
    f.ctx.provide('a2aAdmission', {
      reserve: vi.fn(async () => {
        throw new Error('reservation flush failed');
      }),
      release,
    });

    const pending = f.send('one', { parked: true });
    await pending.execution;

    expect(save).not.toHaveBeenCalled();
    expect(release).not.toHaveBeenCalled();
    expect(f.agent.send).not.toHaveBeenCalled();
    expect(pending.events.at(-1)?.data.status.state).toBe(TaskState.TASK_STATE_FAILED);
    expect(pending.events.at(-1)?.data.status.message.parts[0].content.value).toContain(
      'reservation flush failed',
    );
  });

  it('aborts an admission queued in coordinate without writing TaskStore or inbox and allows later admissions', async () => {
    const store = new MemoryTaskStore();
    const save = vi.spyOn(store, 'save');
    const f = harness([], store);
    let queuedSignal: AbortSignal | undefined;
    let entered!: () => void;
    const coordinateEntered = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const reserve = vi.fn(async () => true);
    const coordinate = vi.fn(
      async (request: { messageId: string; signal: AbortSignal }, run: () => Promise<unknown>) => {
        if (request.messageId === 'queued') {
          queuedSignal = request.signal;
          entered();
          await new Promise<never>((_resolve, reject) => {
            request.signal.addEventListener('abort', () => reject(request.signal.reason), {
              once: true,
            });
          });
        }
        return run();
      },
    );
    f.ctx.provide('a2aAdmission', { coordinate, reserve });

    const queued = f.send('queued', { parked: true });
    await coordinateEntered;
    await f.native.pause('context');
    await queued.execution;

    expect(queuedSignal?.aborted).toBe(true);
    expect(reserve).not.toHaveBeenCalled();
    expect(save).not.toHaveBeenCalled();
    expect(f.agent.send).not.toHaveBeenCalled();

    await f.native.wake('context');
    const next = f.send('after-abort', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    expect(reserve).toHaveBeenCalledTimes(1);
    expect(save).toHaveBeenCalledTimes(1);
    await f.native.clear('context');
    await next.execution;
  });

  it('completes graceful shutdown cleanly when aborting an in-flight reservation after release', async () => {
    const store = new MemoryTaskStore();
    const save = vi.spyOn(store, 'save');
    const f = harness([], store);
    let finishReserve!: (reserved: boolean) => void;
    let released = false;
    const reserveStarted = new Promise<void>((resolve) => {
      f.ctx.provide('a2aAdmission', {
        reserve: vi.fn(
          () =>
            new Promise<boolean>((done) => {
              finishReserve = done;
              resolve();
            }),
        ),
        release: vi.fn(async () => {
          released = true;
        }),
      });
    });

    const pending = f.send('one', { parked: true });
    await reserveStarted;
    const shutdown = f.native.shutdown();
    finishReserve(true);
    await expect(shutdown).resolves.toBeUndefined();
    await pending.execution;

    expect(released).toBe(true);
    expect(save).not.toHaveBeenCalled();
    expect(f.agent.send).not.toHaveBeenCalled();
  });

  it('completes graceful shutdown cleanly when reserve resolves false before admission abort runs', async () => {
    const store = new MemoryTaskStore();
    const save = vi.spyOn(store, 'save');
    const f = harness([], store);
    let finishReserve!: (reserved: boolean) => void;
    const release = vi.fn(async (_reservation: unknown) => {});
    const reserveStarted = new Promise<void>((resolve) => {
      f.ctx.provide('a2aAdmission', {
        reserve: vi.fn(
          () =>
            new Promise<boolean>((done) => {
              finishReserve = done;
              resolve();
            }),
        ),
        release,
      });
    });

    const pending = f.send('one', { parked: true });
    await reserveStarted;
    const shutdown = f.native.shutdown();
    finishReserve(false);
    await expect(shutdown).resolves.toBeUndefined();
    await pending.execution;

    expect(release).not.toHaveBeenCalled();
    expect(save).not.toHaveBeenCalled();
    expect(f.agent.send).not.toHaveBeenCalled();
  });

  it('logs release failures after a non-shutdown abort without writing TaskStore or inbox', async () => {
    const store = new MemoryTaskStore();
    const save = vi.spyOn(store, 'save');
    const f = harness([], store);
    let finishReserve!: (reserved: boolean) => void;
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    const reserveStarted = new Promise<void>((resolve) => {
      f.ctx.provide('a2aAdmission', {
        reserve: vi.fn(
          () =>
            new Promise<boolean>((done) => {
              finishReserve = done;
              resolve();
            }),
        ),
        release: vi.fn(async () => {
          throw new Error('release store unavailable');
        }),
      });
    });

    const pending = f.send('one', { parked: true });
    await reserveStarted;
    await f.native.pause('context');
    finishReserve(true);
    await pending.execution;

    await vi.waitFor(() =>
      expect(error).toHaveBeenCalledWith(
        '[dsh-a2a] admission reservation release failed:',
        expect.objectContaining({ message: 'release store unavailable' }),
      ),
    );
    expect(save).not.toHaveBeenCalled();
    expect(f.agent.send).not.toHaveBeenCalled();
  });

  it('waits for in-flight reservation release during shutdown even after clear removes the context', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store);
    let finishReserve!: (reserved: boolean) => void;
    let finishRelease!: () => void;
    let releaseFinished = false;
    let releaseEntered!: () => void;
    const releaseStarted = new Promise<void>((resolve) => {
      releaseEntered = resolve;
    });
    const reserveStarted = new Promise<void>((resolve) => {
      f.ctx.provide('a2aAdmission', {
        reserve: vi.fn(
          () =>
            new Promise<boolean>((done) => {
              finishReserve = done;
              resolve();
            }),
        ),
        release: vi.fn(
          () =>
            new Promise<void>((done) => {
              releaseEntered();
              finishRelease = () => {
                releaseFinished = true;
                done();
              };
            }),
        ),
      });
    });

    const pending = f.send('one', { parked: true });
    await reserveStarted;
    await f.native.clear('context');
    await pending.execution;

    let shutdownSettled = false;
    const shutdown = f.native.shutdown().then(() => {
      shutdownSettled = true;
    });
    await Promise.resolve();
    expect(shutdownSettled).toBe(false);

    finishReserve(true);
    await releaseStarted;
    expect(shutdownSettled).toBe(false);

    finishRelease();
    await shutdown;
    expect(releaseFinished).toBe(true);
    expect(shutdownSettled).toBe(true);
  });

  it('preserves task history appended while reserve is pending and releases reservation if store load fails', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store);
    const first = f.send('one', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));

    let finishReserve!: (reserved: boolean) => void;
    const release = vi.fn(async (_reservation: unknown) => {});
    let reserveEntered!: () => void;
    const reserveStarted = new Promise<void>((resolve) => {
      reserveEntered = resolve;
    });
    const reserve = vi
      .fn(async () => true)
      .mockImplementationOnce(
        () =>
          new Promise<boolean>((done) => {
            finishReserve = done;
            reserveEntered();
          }),
      );
    f.ctx.provide('a2aAdmission', { reserve, release });

    const followup = Message.fromJSON({
      messageId: 'two',
      taskId: 'task-one',
      contextId: 'context',
      role: 'ROLE_USER',
      parts: [{ text: 'two' }],
    });
    const admitting = f.native.beforeMessage(followup, new ServerCallContext());
    await reserveStarted;

    // Simulate a tool-call status message appended to task history while reserve() is pending.
    const existing = (await store.load('task-one', new ServerCallContext()))!;
    const toolStatus = Message.fromJSON({
      messageId: 'tool-call-1',
      taskId: 'task-one',
      contextId: 'context',
      role: 'ROLE_AGENT',
      parts: [{ text: 'calling tool' }],
    });
    await store.save(
      { ...existing, history: [...existing.history, toolStatus] },
      new ServerCallContext(),
    );

    finishReserve(true);
    await admitting;

    const after = (await store.load('task-one', new ServerCallContext()))!;
    expect(after.history.map((m) => m.messageId)).toEqual(['one', 'tool-call-1', 'two']);
    expect(release).not.toHaveBeenCalled();

    // If post-reservation store.load fails, the fresh reservation must be released before rethrowing.
    const loadSpy = vi.spyOn(store, 'load');
    loadSpy
      .mockResolvedValueOnce(after) // beforeMessage initial task lookup
      .mockRejectedValueOnce(new Error('store load failed')); // post-reserve reload inside admit
    const third = Message.fromJSON({
      messageId: 'three',
      taskId: 'task-one',
      contextId: 'context',
      role: 'ROLE_USER',
      parts: [{ text: 'three' }],
    });
    await expect(f.native.beforeMessage(third, new ServerCallContext())).rejects.toThrow(
      'store load failed',
    );
    expect(release).toHaveBeenCalledTimes(1);
    expect(release).toHaveBeenCalledWith(expect.objectContaining({ messageId: 'three' }));

    await f.native.clear('context');
    await first.execution;
  });

  it('retains shutdown release failures even when they reject before shutdown snapshots that context', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store);
    let finishReserve!: (reserved: boolean) => void;
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    const reserveStarted = new Promise<void>((resolve) => {
      f.ctx.provide('a2aAdmission', {
        reserve: vi.fn(
          () =>
            new Promise<boolean>((done) => {
              finishReserve = done;
              resolve();
            }),
        ),
        release: vi.fn(async () => {
          throw new Error('early shutdown release failed');
        }),
      });
    });

    const pending = f.send('one', { parked: true });
    await reserveStarted;
    // Start shutdown (sets this.stopping = true and yields at Promise.allSettled before snapshotting run.commits).
    const shutdown = f.native.shutdown();
    // Resolve reserve immediately so release fails before shutdown reaches the run.commits snapshot loop.
    finishReserve(true);

    await expect(shutdown).rejects.toMatchObject({
      errors: expect.arrayContaining([
        expect.objectContaining({ message: 'early shutdown release failed' }),
      ]),
    });
    await pending.execution;
    expect(error).toHaveBeenCalledWith(
      '[dsh-a2a] admission reservation release failed:',
      expect.objectContaining({ message: 'early shutdown release failed' }),
    );
  });

  it('wakeRecovered keeps parked input quiet when all expected recovery IDs are removed before waking', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store);
    const first = f.send('recovered', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    const recoveredId = f.agent.inbox.nextTurn[0].id;
    const second = f.send('parked', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(2));

    const sendSpy = vi.spyOn(f.agent, 'send');
    sendSpy.mockClear();
    await f.native.remove('context', recoveredId);
    const snapshot = await f.native.wakeRecovered('context', new Set([recoveredId]));

    expect(sendSpy).not.toHaveBeenCalled();
    expect(f.consumed).toEqual([]);
    expect(snapshot.nextTurn.map((item) => item.id)).toEqual([f.agent.inbox.nextTurn[0].id]);

    await f.native.clear('context');
    await Promise.all([first.execution, second.execution]);
  });

  it('wakeRecovered wakes queued input in FIFO order when an expected recovery ID is still pending', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store);
    const first = f.send('recovered', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(1));
    const recoveredId = f.agent.inbox.nextTurn[0].id;
    const second = f.send('later', { parked: true });
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(2));
    const laterId = f.agent.inbox.nextTurn[1].id;

    const sendSpy = vi.spyOn(f.agent, 'send');
    sendSpy.mockClear();
    await f.native.wakeRecovered('context', new Set([recoveredId]));
    await Promise.all([first.execution, second.execution]);

    expect(sendSpy).toHaveBeenCalledTimes(1);
    expect(sendSpy.mock.calls[0]?.[0].id).toBe(laterId);
    expect(sendSpy.mock.calls[0]?.[2]).toBe(true);
    expect(f.consumed).toEqual([recoveredId, laterId]);
  });
});
