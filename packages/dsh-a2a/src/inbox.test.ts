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
  let publishing = false;
  const session = {
    id: 'context',
    get seq() {
      return log.length;
    },
    snapshotEvents: () => log.slice(),
    append(type: string, data: unknown) {
      if (publishing)
        throw new Error('session append cannot reenter while another append is being published');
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
      publishing = true;
      try {
        ctx.emit('session/event', session as never, event as never);
      } finally {
        publishing = false;
      }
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
  const hooks: { beforePreStep?: (messages: UserMessage[]) => Promise<void> | void } = {};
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
              await hooks.beforePreStep?.(messages);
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
      inbox: native,
      host: '127.0.0.1',
      port: 0,
      basePath: '/a2a',
      card: { name: 'native', description: '', version: '1' },
      executor,
      taskStore: store,
      extensions: [{ uri: INBOX_EXTENSION, description: '', required: false, params: undefined }],
      beforeMessage: (message, context) => native.beforeMessage(message, context),
      beforeTask: (taskId, context) => native.beforeTask(taskId, context),
    });
    native.server = server;
    cleanups.push(() => server.close());
    cleanups.push(() => bridge.dispose());
    return server;
  };
  return { ctx, native, bridge, store, agent, log, consumed, send, handle, start, hooks };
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

  const postRpc = async (
    port: number,
    id: number,
    method: string,
    params: Record<string, unknown>,
  ) =>
    (await (
      await fetch(`http://127.0.0.1:${port}/a2a/`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'A2A-Version': '1.0' },
        body: JSON.stringify({ jsonrpc: '2.0', id, method, params }),
      })
    ).json()) as any;

  const flushMicrotasks = async () => {
    for (let i = 0; i < 6; i++) await Promise.resolve();
  };

  it('delays positive ACK and agent wakeup until session flush completes across non-blocking JSON and SSE', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store);
    let releaseFlush!: () => void;
    let flushCalls = 0;
    f.ctx.provide('sessions', {
      flush: vi.fn(async () => {
        flushCalls++;
        if (flushCalls === 2) {
          // 1st flush is during context() initial resolve; 2nd is during admit().
          await new Promise<void>((resolve) => {
            releaseFlush = resolve;
          });
        }
        return true;
      }),
    } as never);
    const { port } = await f.start();
    const base = `http://127.0.0.1:${port}/a2a/`;

    // Non-blocking JSON SendMessage (returnImmediately: true)
    let acked = false;
    const req = postRpc(port, 1, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'm-delayed-json',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'hello' }],
      },
    }).then((body) => {
      acked = true;
      return body;
    });

    await vi.waitFor(() => expect(flushCalls).toBe(2));
    await flushMicrotasks();
    expect(acked).toBe(false);
    expect(f.agent.drive).not.toHaveBeenCalled();

    releaseFlush();
    const body = await req;
    expect(body.result.task.status.state).toBe('TASK_STATE_SUBMITTED');
    await vi.waitFor(() => expect(f.consumed).toHaveLength(1));

    // SSE SendStreamingMessage with delayed flush
    let releaseSseFlush!: () => void;
    const prevCalls = flushCalls;
    (f.ctx.get('sessions') as any).flush = vi.fn(async () => {
      flushCalls++;
      if (flushCalls === prevCalls + 1) {
        await new Promise<void>((resolve) => {
          releaseSseFlush = resolve;
        });
      }
      return true;
    });
    let sseResolved = false;
    const ssePromise = fetch(base, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        accept: 'text/event-stream',
        'A2A-Version': '1.0',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 2,
        method: 'SendStreamingMessage',
        params: {
          tenant: '',
          message: {
            messageId: 'm-delayed-sse',
            contextId: 'context',
            role: 'ROLE_USER',
            parts: [{ text: 'stream-hello' }],
          },
        },
      }),
    }).then((res) => {
      sseResolved = true;
      return res;
    });
    await vi.waitFor(() => expect(releaseSseFlush).toBeTypeOf('function'));
    await flushMicrotasks();
    expect(sseResolved).toBe(false);
    expect(f.consumed).toHaveLength(1);
    releaseSseFlush();
    const sseRes = await ssePromise;
    expect(sseRes.status).toBe(200);
    const sseText = await sseRes.text();
    expect(sseText).toContain('TASK_STATE_SUBMITTED');
    expect(sseText).toContain('TASK_STATE_COMPLETED');
    await vi.waitFor(() => expect(f.consumed).toHaveLength(2));
  });

  it('surfaces flush failures across JSON, SSE, concurrent in-flight retries, active-driver prepare, and late retries', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store);
    let failFlush = false;
    let releaseGate: (() => void) | undefined;
    let blockNextFlush = false;
    let flushAttempts = 0;
    const admittedEvents: unknown[] = [];
    f.ctx.on('a2a/message-admitted', (detail) => {
      admittedEvents.push(detail);
    });
    f.ctx.provide('sessions', {
      flush: vi.fn(async () => {
        flushAttempts++;
        if (blockNextFlush) {
          blockNextFlush = false;
          await new Promise<void>((resolve) => {
            releaseGate = resolve;
          });
        }
        if (failFlush) throw new Error('archive flush failed');
        return true;
      }),
    } as never);
    const { port } = await f.start();
    const base = `http://127.0.0.1:${port}/a2a/`;
    const sendRpc = (id: number, message: Record<string, unknown>, returnImmediately = true) =>
      postRpc(port, id, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately },
        message,
      });

    // 1. Failing flush on a new task (non-blocking JSON & SSE): never returns submitted/working/completed.
    await f.native.resolve('context');
    failFlush = true;

    const failedJson = await sendRpc(1, {
      messageId: 'm-fail-json',
      contextId: 'context',
      role: 'ROLE_USER',
      parts: [{ text: 'first' }],
    });
    expect(failedJson.result.task.status.state).toBe('TASK_STATE_FAILED');
    expect(f.consumed).toHaveLength(0);

    const failedSseRes = await fetch(base, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        accept: 'text/event-stream',
        'A2A-Version': '1.0',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 2,
        method: 'SendStreamingMessage',
        params: {
          tenant: '',
          message: {
            messageId: 'm-fail-sse',
            contextId: 'context',
            role: 'ROLE_USER',
            parts: [{ text: 'sse-fail' }],
          },
        },
      }),
    });
    const failedSseText = await failedSseRes.text();
    expect(failedSseText).toContain('TASK_STATE_FAILED');
    expect(failedSseText).not.toContain('TASK_STATE_SUBMITTED');
    expect(failedSseText).not.toContain('TASK_STATE_COMPLETED');

    // After flush recovers, late retry for the failed/discarded task returns TASK_STATE_FAILED
    // and does NOT emit a spurious a2a/message-admitted event — both live and after restart.
    failFlush = false;
    const lateFailedTask = await sendRpc(3, {
      messageId: 'm-fail-json',
      contextId: 'context',
      role: 'ROLE_USER',
      parts: [{ text: 'first' }],
    });
    expect(lateFailedTask.result.task.status.state).toBe('TASK_STATE_FAILED');
    expect(admittedEvents).toHaveLength(0);

    // Cold restart with the failure-cleanup log and same TaskStore must preserve TASK_STATE_FAILED
    // rather than replaying failure cleanup as an explicit user cancellation (-32602).
    const coldAfterFail = harness(structuredClone(f.log), store, false);
    const { port: coldFailPort } = await coldAfterFail.start();
    const coldFailedRetry = await postRpc(coldFailPort, 30, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'm-fail-json',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'first' }],
      },
    });
    expect(coldFailedRetry.error).toBeUndefined();
    expect(coldFailedRetry.result.task.status.state).toBe('TASK_STATE_FAILED');

    // Also cover split state where the archive was truncated immediately before the failure
    // cleanup splice (so recovery itself calls inbox.remove for the FAILED snapshot):
    // retrying m-fail-json must still return TASK_STATE_FAILED, not -32602.
    const truncatedBeforeCleanup = structuredClone(
      f.log.slice(
        0,
        f.log.findIndex(
          (e) =>
            e.type === 'agent/inbox/spliced' &&
            (e.data as any).outcome === 'canceled' &&
            (e.data as any).removedCount === 1,
        ),
      ),
    );
    expect(truncatedBeforeCleanup.length).toBeGreaterThan(0);
    const coldTruncated = harness(truncatedBeforeCleanup, store, false);
    const { port: coldTruncPort } = await coldTruncated.start();
    const coldTruncRetry = await postRpc(coldTruncPort, 31, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'm-fail-json',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'first' }],
      },
    });
    expect(coldTruncRetry.error).toBeUndefined();
    expect(coldTruncRetry.result.task.status.state).toBe('TASK_STATE_FAILED');

    // Also cover an empty session log (first flush failed before persisting even the insertion):
    // retrying with the original taskId still resolves the durable FAILED snapshot.
    const coldEmpty = harness([], store, false);
    const { port: coldEmptyPort } = await coldEmpty.start();
    const coldEmptyRetry = await postRpc(coldEmptyPort, 32, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'm-fail-json',
        contextId: 'context',
        taskId: failedJson.result.task.id,
        role: 'ROLE_USER',
        parts: [{ text: 'first' }],
      },
    });
    expect(coldEmptyRetry.error).toBeUndefined();
    expect(coldEmptyRetry.result.task.status.state).toBe('TASK_STATE_FAILED');

    // 2. Concurrent retry genuinely overlapping entry.inFlight (different AdmissionGate keys:
    //    follow-up with taskId vs retry with contextId only) + late retry recovery.
    const baseTask = await sendRpc(4, {
      messageId: 'm-base',
      contextId: 'context',
      role: 'ROLE_USER',
      metadata: { [INBOX_EXTENSION]: { wakeup: false } },
      parts: [{ text: 'base' }],
    });
    const baseTaskId = baseTask.result.task.id;
    expect(baseTask.result.task.status.state).toBe('TASK_STATE_SUBMITTED');

    failFlush = true;
    blockNextFlush = true;
    releaseGate = undefined;
    const flushesBeforeConcurrent = flushAttempts;
    const followupReq = sendRpc(5, {
      messageId: 'm-followup-fail',
      contextId: 'context',
      taskId: baseTaskId,
      role: 'ROLE_USER',
      parts: [{ text: 'followup' }],
    });
    await vi.waitFor(() => expect(releaseGate).toBeTypeOf('function'));
    expect(flushAttempts).toBe(flushesBeforeConcurrent + 1);

    const retriedSpy = vi.spyOn(f.native, 'retriedTask');
    const concurrentRetry = sendRpc(6, {
      messageId: 'm-followup-fail',
      contextId: 'context',
      role: 'ROLE_USER',
      parts: [{ text: 'followup' }],
    });
    // Wait deterministically until concurrentRetry enters retriedTask and attaches to entry.inFlight.
    await vi.waitFor(() => expect(retriedSpy).toHaveBeenCalledTimes(1));
    await flushMicrotasks();
    // Coalesced onto entry.inFlight: no second flush started yet.
    expect(flushAttempts).toBe(flushesBeforeConcurrent + 1);

    releaseGate!();
    const [followupBody, concurrentBody] = await Promise.all([followupReq, concurrentRetry]);
    expect(followupBody.error).toBeDefined();
    expect(concurrentBody.error).toBeDefined();
    expect(f.consumed).toHaveLength(0);

    // Late retry while flush is STILL failing: must reject.
    const followupLateFail = await sendRpc(7, {
      messageId: 'm-followup-fail',
      contextId: 'context',
      taskId: baseTaskId,
      role: 'ROLE_USER',
      parts: [{ text: 'followup' }],
    });
    expect(followupLateFail.error).toBeDefined();
    expect(f.consumed).toHaveLength(0);

    // Once flush recovers, late retry confirms durability, wakes the agent, and completes.
    failFlush = false;
    const followupRecovered = await sendRpc(
      8,
      {
        messageId: 'm-followup-fail',
        contextId: 'context',
        taskId: baseTaskId,
        role: 'ROLE_USER',
        parts: [{ text: 'followup' }],
      },
      false,
    );
    expect(followupRecovered.error).toBeUndefined();
    expect(followupRecovered.result.task.id).toBe(baseTaskId);
    expect(followupRecovered.result.task.status.state).toBe('TASK_STATE_COMPLETED');
    expect(f.consumed).toHaveLength(2);

    // 3. Active driver claiming an unconfirmed queued message at pre-step must wait on
    //    confirmAdmission and fail if flush fails (completed cannot race ahead of failing flush).
    let releaseFirstStep!: () => void;
    let firstStepCount = 0;
    const stepOff = f.ctx.on('a2a/before-step', async () => {
      firstStepCount++;
      if (firstStepCount === 1) {
        await new Promise<void>((resolve) => {
          releaseFirstStep = resolve;
        });
      }
    });
    try {
      const runningReq = sendRpc(
        9,
        {
          messageId: 'm-running',
          contextId: 'context',
          role: 'ROLE_USER',
          parts: [{ text: 'hold-driver' }],
        },
        false,
      );
      await vi.waitFor(() => expect(releaseFirstStep).toBeTypeOf('function'));

      failFlush = true;
      blockNextFlush = true;
      releaseGate = undefined;
      const queuedDuringRun = sendRpc(10, {
        messageId: 'm-during-run',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'queued-while-running' }],
      });
      await vi.waitFor(() => expect(releaseGate).toBeTypeOf('function'));

      // Release the running turn so the active driver advances to claim m-during-run
      // and hits prepare() while m-during-run's flush is still pending.
      releaseFirstStep();
      const runningBody = await runningReq;
      expect(runningBody.result.task.status.state).toBe('TASK_STATE_COMPLETED');
      await flushMicrotasks();
      expect(f.consumed).toHaveLength(3); // Only m-running consumed, NOT m-during-run.

      releaseGate!();
      const queuedBody = await queuedDuringRun;
      expect(queuedBody.result.task.status.state).toBe('TASK_STATE_FAILED');
      expect(f.consumed).toHaveLength(3);
    } finally {
      stepOff();
    }
  });

  it('recovers cold taskId operations and inbox state across no-PVC abrupt crash (SIGKILL) without resurrecting canceled tasks', async () => {
    const durableStore = new MemoryTaskStore();
    const pod1 = harness([], durableStore, false);
    const { port: port1 } = await pod1.start();

    const t1 = (
      await postRpc(port1, 1, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'sigkill-1',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'keep-me' }],
        },
      })
    ).result.task;
    const t2 = (
      await postRpc(port1, 2, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'sigkill-2',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'cancel-before-crash' }],
        },
      })
    ).result.task;
    const t3 = (
      await postRpc(port1, 3, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'sigkill-3',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'cancel-after-crash' }],
        },
      })
    ).result.task;
    const t4 = (
      await postRpc(port1, 4, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'sigkill-4',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'cold-followup-target' }],
        },
      })
    ).result.task;

    // Explicit cancel of t2 before crash.
    const cancelT2 = await postRpc(port1, 5, 'CancelTask', { tenant: '', id: t2.id });
    expect(cancelT2.result.status.state).toBe('TASK_STATE_CANCELED');

    // Simulate SIGKILL: capture durable session log snapshot (as archived to object storage),
    // do NOT call pod1.native.shutdown(), and start pod2 completely cold with durableStore.
    const archivedLog = structuredClone(pod1.log);
    const pod2 = harness(archivedLog, durableStore, false);
    const { port: port2 } = await pod2.start();

    // Cold tasks/cancel on t3 MUST NOT wake the agent.
    const cancelT3 = await postRpc(port2, 6, 'CancelTask', { tenant: '', id: t3.id });
    expect(cancelT3.result.status.state).toBe('TASK_STATE_CANCELED');
    expect(pod2.agent.drive).not.toHaveBeenCalled();

    // Cold inbox/get sees ONLY t1 and t4 (t2 and t3 are not resurrected).
    const snap = await pod2.native.get('context');
    expect(snap.nextTurn).toHaveLength(2);
    expect(snap.nextTurn.map((item) => (item.message as any).messageId)).toEqual([
      'sigkill-1',
      'sigkill-4',
    ]);

    // Cold tasks/resubscribe on t1 + wake consumes t1 & t4 and settles t1 completed.
    const resubRes = await fetch(`http://127.0.0.1:${port2}/a2a/`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        accept: 'text/event-stream',
        'A2A-Version': '1.0',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 7,
        method: 'SubscribeToTask',
        params: { tenant: '', id: t1.id },
      }),
    });
    expect(resubRes.status).toBe(200);
    // Cold taskId-first follow-up on t4 resolves task ownership against durableStore and wakes queue.
    const coldFollowup = await postRpc(port2, 8, 'SendMessage', {
      tenant: '',
      message: {
        messageId: 'sigkill-4-followup',
        taskId: t4.id,
        role: 'ROLE_USER',
        parts: [{ text: 'followup-after-sigkill' }],
      },
    });
    expect(coldFollowup.result.task.id).toBe(t4.id);
    expect(coldFollowup.result.task.status.state).toBe('TASK_STATE_COMPLETED');
    const resubBody = await resubRes.text();
    expect(resubBody).toContain('TASK_STATE_COMPLETED');
    expect(pod2.consumed).toHaveLength(3);

    // Subsequent send on pod2 works cleanly.
    const afterSend = await postRpc(port2, 9, 'SendMessage', {
      tenant: '',
      message: {
        messageId: 'sigkill-after',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'after-recovery' }],
      },
    });
    expect(afterSend.result.task.status.state).toBe('TASK_STATE_COMPLETED');
    expect(pod2.consumed).toHaveLength(4);
  });

  it('recovers retain-pending inputs across graceful shutdown + wiped local state without resurrecting explicit cancellations', async () => {
    const durableStore = new MemoryTaskStore();
    const pod1 = harness([], durableStore, true);
    const { port: port1 } = await pod1.start();

    const t1 = (
      await postRpc(port1, 1, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'retain-1',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'retained-one' }],
        },
      })
    ).result.task;
    const t2 = (
      await postRpc(port1, 2, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'retain-2',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'canceled-one' }],
        },
      })
    ).result.task;
    const t3 = (
      await postRpc(port1, 3, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'retain-3',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'cancel-on-pod2' }],
        },
      })
    ).result.task;

    // Cancel t2 before graceful shutdown.
    const cancelT2 = await postRpc(port1, 4, 'CancelTask', { tenant: '', id: t2.id });
    expect(cancelT2.result.status.state).toBe('TASK_STATE_CANCELED');

    // Graceful shutdown with retain-pending: simulate borrowed-session queue clear captured
    // in the final session archive.
    await pod1.native.shutdown();
    const archivedLogAfterShutdown = structuredClone(pod1.log);
    archivedLogAfterShutdown.push({
      type: 'agent/inbox/spliced',
      seq: archivedLogAfterShutdown.length,
      time: Date.now(),
      data: { target: 'next-turn', start: 0, removedCount: 2, inserted: [] },
    } as any);

    // Pod 2 starts cold with wiped local state, empty-queue archived session log, and durableStore.
    const pod2 = harness(archivedLogAfterShutdown, durableStore, true);
    const { port: port2 } = await pod2.start();

    // Cold CancelTask on t3 cancels without waking the agent.
    const cancelT3 = await postRpc(port2, 5, 'CancelTask', { tenant: '', id: t3.id });
    expect(cancelT3.result.status.state).toBe('TASK_STATE_CANCELED');
    expect(pod2.agent.drive).not.toHaveBeenCalled();

    // Cold inbox/get sees ONLY t1 (t2 and t3 are NOT resurrected).
    const snap2 = await pod2.native.get('context');
    expect(snap2.nextTurn).toHaveLength(1);
    expect((snap2.nextTurn[0].message as any).messageId).toBe('retain-1');

    // Another graceful shutdown + Pod 3 recycle confirms t3 cancellation is NOT resurrected.
    await pod2.native.shutdown();
    const pod3 = harness(structuredClone(pod2.log), durableStore, true);
    await pod3.start();
    const snap3 = await pod3.native.get('context');
    expect(snap3.nextTurn).toHaveLength(1);
    expect((snap3.nextTurn[0].message as any).messageId).toBe('retain-1');

    // Wake on Pod 3 consumes t1 and settles it.
    await pod3.native.wake('context');
    await vi.waitFor(() => expect(pod3.consumed).toHaveLength(1));
    const finalT1 = await durableStore.load(t1.id, new ServerCallContext());
    expect(finalT1?.status?.state).toBe(TaskState.TASK_STATE_COMPLETED);
  });

  it('reconciles orphaned inboxPending history after restart between checkpoint and flush while preserving explicit cancellations', async () => {
    // Part 1: Split state — A is durably queued, follow-up B reaches TaskStore checkpoint,
    // then Pod 1 dies before session/flush persists B.
    const durableStore = new MemoryTaskStore();
    const pod1 = harness([], durableStore, false);
    const { port: port1 } = await pod1.start();

    const taskA = (
      await postRpc(port1, 1, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'split-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'msg-A' }],
        },
      })
    ).result.task;
    // Capture archive snapshot containing ONLY A before follow-up B is flushed.
    const archivedLogOnlyA = structuredClone(pod1.log);

    // Block B's flush after TaskStore checkpoint has written B to durableStore.
    pod1.ctx.provide('sessions', {
      flush: vi.fn(async () => {
        throw new Error('pod1 crashed before session flush');
      }),
    } as never);
    const failB = await postRpc(port1, 2, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'split-B',
        contextId: 'context',
        taskId: taskA.id,
        role: 'ROLE_USER',
        parts: [{ text: 'msg-B' }],
      },
    });
    expect(failB.error).toBeDefined();
    // Confirm durableStore has both A and B (split state vs archivedLogOnlyA).
    const splitSnapshot = await durableStore.load(taskA.id, new ServerCallContext());
    expect(splitSnapshot?.history.map((m) => m.messageId)).toEqual(['split-A', 'split-B']);

    // Pod 2 starts cold with archivedLogOnlyA and durableStore.
    const pod2 = harness(archivedLogOnlyA, durableStore, false);
    const { port: port2 } = await pod2.start();
    await pod2.native.resolve('context');

    const retryMsgB = Message.fromJSON({
      messageId: 'split-B',
      contextId: 'context',
      taskId: taskA.id,
      role: 'ROLE_USER',
      parts: [{ text: 'msg-B' }],
    });
    // retriedTask(B) must NOT return taskA.id (which would falsely follow A without running B).
    expect(await pod2.native.retriedTask(retryMsgB, new ServerCallContext())).toBeUndefined();

    // Retrying SendMessage(B) safely re-admits B onto taskA and executes BOTH A and B.
    const retriedB = await postRpc(port2, 3, 'SendMessage', {
      tenant: '',
      message: {
        messageId: 'split-B',
        contextId: 'context',
        taskId: taskA.id,
        role: 'ROLE_USER',
        parts: [{ text: 'msg-B' }],
      },
    });
    expect(retriedB.error).toBeUndefined();
    expect(retriedB.result.task.id).toBe(taskA.id);
    expect(retriedB.result.task.status.state).toBe('TASK_STATE_COMPLETED');
    expect(pod2.consumed).toHaveLength(2);

    // Part 2: Explicit cancellation — A and B are both flushed, B is explicitly removed in
    // the session log (outcome: 'canceled'), then Pod 1 crashes before TaskStore checkpoint
    // strips B from task.history. Pod 2 must fail closed and NOT resurrect B.
    const cancelStore = new MemoryTaskStore();
    const podC1 = harness([], cancelStore, false);
    const { port: portC1 } = await podC1.start();
    const taskC = (
      await postRpc(portC1, 10, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'cancel-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'keep-A' }],
        },
      })
    ).result.task;
    await postRpc(portC1, 11, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'cancel-B',
        contextId: 'context',
        taskId: taskC.id,
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'remove-B' }],
      },
    });
    // Snapshot TaskStore while B is still in task.history, then remove B from the session log.
    const staleTaskSnapshot = await cancelStore.load(taskC.id, new ServerCallContext());
    const nativeBId = podC1.agent.inbox.nextTurn[1]!.id;
    podC1.agent.inbox.remove(nativeBId);
    const canceledLog = structuredClone(podC1.log);
    await cancelStore.save(staleTaskSnapshot!, new ServerCallContext());

    const podC2 = harness(canceledLog, cancelStore, false);
    const { port: portC2 } = await podC2.start();
    await podC2.native.resolve('context');

    const retryCanceledB = Message.fromJSON({
      messageId: 'cancel-B',
      contextId: 'context',
      taskId: taskC.id,
      role: 'ROLE_USER',
      parts: [{ text: 'remove-B' }],
    });
    await expect(podC2.native.retriedTask(retryCanceledB, new ServerCallContext())).rejects.toThrow(
      /canceled/i,
    );
    const retryCanceledRpc = await postRpc(portC2, 12, 'SendMessage', {
      tenant: '',
      message: {
        messageId: 'cancel-B',
        contextId: 'context',
        taskId: taskC.id,
        role: 'ROLE_USER',
        parts: [{ text: 'remove-B' }],
      },
    });
    expect(retryCanceledRpc.error).toBeDefined();
    expect(podC2.agent.inbox.nextTurn).toHaveLength(1);

    // Second cold recovery (podC3) using the same canceledLog and the TaskStore already
    // checkpointed by podC2 (so cancel-B is no longer an orphan in task.history):
    // explicit cancellation must still survive and reject retries.
    const podC3 = harness(canceledLog, cancelStore, false);
    const { port: portC3 } = await podC3.start();
    await podC3.native.resolve('context');
    await expect(podC3.native.retriedTask(retryCanceledB, new ServerCallContext())).rejects.toThrow(
      /canceled/i,
    );
    const retryCanceledRpc3 = await postRpc(portC3, 13, 'SendMessage', {
      tenant: '',
      message: {
        messageId: 'cancel-B',
        contextId: 'context',
        taskId: taskC.id,
        role: 'ROLE_USER',
        parts: [{ text: 'remove-B' }],
      },
    });
    expect(retryCanceledRpc3.error).toBeDefined();
    expect(podC3.agent.inbox.nextTurn).toHaveLength(1);

    // Part 3: Interrupted claim (spliced out WITHOUT outcome: 'canceled' and without
    // committing user/message) is NOT treated as an explicit cancellation: podI2 prunes
    // the orphaned pending entry and allows a retry to safely re-admit and execute it.
    const claimStore = new MemoryTaskStore();
    const podI1 = harness([], claimStore, false);
    const { port: portI1 } = await podI1.start();
    const taskI = (
      await postRpc(portI1, 20, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'claim-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'keep-claim-A' }],
        },
      })
    ).result.task;
    await postRpc(portI1, 21, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'claim-B',
        contextId: 'context',
        taskId: taskI.id,
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'interrupted-claim-B' }],
      },
    });
    // Simulate driver claiming claim-B (splice without outcome: 'canceled') and crashing before user/message.
    podI1.agent.session.append('agent/inbox/spliced', {
      target: 'next-turn',
      start: 1,
      removedCount: 1,
      inserted: [],
    } as never);
    const interruptedClaimLog = structuredClone(podI1.log);

    const podI2 = harness(interruptedClaimLog, claimStore, false);
    const { port: portI2 } = await podI2.start();
    await podI2.native.resolve('context');
    const retryClaimB = Message.fromJSON({
      messageId: 'claim-B',
      contextId: 'context',
      taskId: taskI.id,
      role: 'ROLE_USER',
      parts: [{ text: 'interrupted-claim-B' }],
    });
    expect(await podI2.native.retriedTask(retryClaimB, new ServerCallContext())).toBeUndefined();
    const retriedClaimB = await postRpc(portI2, 22, 'SendMessage', {
      tenant: '',
      message: {
        messageId: 'claim-B',
        contextId: 'context',
        taskId: taskI.id,
        role: 'ROLE_USER',
        parts: [{ text: 'interrupted-claim-B' }],
      },
    });
    expect(retriedClaimB.error).toBeUndefined();
    expect(retriedClaimB.result.task.id).toBe(taskI.id);
    expect(retriedClaimB.result.task.status.state).toBe('TASK_STATE_COMPLETED');
    expect(podI2.consumed).toHaveLength(2);
  });

  it('delegates SanitizedTaskStore.checkpoint to injected inner.checkpoint and gates ACK on delayed or rejected checkpoints', async () => {
    const inner = new MemoryTaskStore();
    let releaseCheckpoint: (() => void) | undefined;
    let rejectCheckpoint = false;
    let checkpointCalls = 0;
    const customInner: ManagedTaskStore = {
      save: (task, ctx) => inner.save(task, ctx),
      load: (id, ctx) => inner.load(id, ctx),
      list: (params, ctx) => inner.list(params, ctx),
      delete: (id, ctx) => inner.delete(id, ctx),
      checkpoint: vi.fn(async (task, ctx) => {
        checkpointCalls++;
        if (rejectCheckpoint) throw new Error('injected checkpoint rejected');
        if (checkpointCalls === 1) {
          await new Promise<void>((resolve) => {
            releaseCheckpoint = resolve;
          });
        }
        await inner.save(task, ctx);
      }),
    };
    const wrapped = new SanitizedTaskStore(customInner);
    const f = harness([], wrapped, false);
    const { port } = await f.start();

    // 1. Delayed injected checkpoint holds non-blocking ACK until inner.checkpoint resolves.
    let acked = false;
    const delayedReq = postRpc(port, 1, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'cp-delayed',
        contextId: 'context',
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'hello' }],
      },
    }).then((body) => {
      acked = true;
      return body;
    });
    await vi.waitFor(() => expect(releaseCheckpoint).toBeTypeOf('function'));
    await flushMicrotasks();
    expect(acked).toBe(false);
    expect(customInner.checkpoint).toHaveBeenCalledTimes(1);

    releaseCheckpoint!();
    const delayedBody = await delayedReq;
    expect(delayedBody.result.task.status.state).toBe('TASK_STATE_SUBMITTED');

    // 2. Rejected injected checkpoint fails admission without emitting submitted ACK.
    rejectCheckpoint = true;
    const rejectedBody = await postRpc(port, 2, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'cp-rejected',
        contextId: 'context',
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'fail-me' }],
      },
    });
    expect(rejectedBody.result.task.status.state).toBe('TASK_STATE_FAILED');
    expect(customInner.checkpoint).toHaveBeenCalledTimes(2);
  });

  it('rejects retries after live remove and clearPending without restarting while keeping reordered inputs retryable', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store, false);
    const { port } = await f.start();

    const task = (
      await postRpc(port, 1, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'live-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'keep-A' }],
        },
      })
    ).result.task;
    await postRpc(port, 2, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'live-B',
        contextId: 'context',
        taskId: task.id,
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'remove-B' }],
      },
    });
    await postRpc(port, 3, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'live-C',
        contextId: 'context',
        taskId: task.id,
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'clear-C' }],
      },
    });

    // Reorder live-C ahead of live-B: reordered input remains retryable.
    const nativeCId = f.agent.inbox.nextTurn[2]!.id;
    await f.native.move('context', nativeCId, 1);
    const retryMovedC = await postRpc(port, 4, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'live-C',
        contextId: 'context',
        taskId: task.id,
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'clear-C' }],
      },
    });
    expect(retryMovedC.error).toBeUndefined();
    expect(retryMovedC.result.task.id).toBe(task.id);
    expect(f.agent.inbox.nextTurn).toHaveLength(3);

    // Live remove of live-B immediately rejects retry on the same process.
    const nativeBId = f.agent.inbox.nextTurn[2]!.id;
    await f.native.remove('context', nativeBId);
    const retryRemovedB = await postRpc(port, 5, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'live-B',
        contextId: 'context',
        taskId: task.id,
        role: 'ROLE_USER',
        parts: [{ text: 'remove-B' }],
      },
    });
    expect(retryRemovedB.error).toBeDefined();
    expect(f.agent.inbox.nextTurn).toHaveLength(2);

    // Live clearPending immediately rejects retries of all cleared inputs on the same process.
    await f.native.clearPending('context');
    const retryClearedC = await postRpc(port, 6, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'live-C',
        contextId: 'context',
        taskId: task.id,
        role: 'ROLE_USER',
        parts: [{ text: 'clear-C' }],
      },
    });
    expect(retryClearedC.error).toBeDefined();
    expect(f.agent.inbox.nextTurn).toHaveLength(0);
  });

  it('rejects a gated retry and emits zero admissions when the queued follow-up is removed mid-flush', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store, false);
    let mode: 'ok' | 'fail' | 'gate' = 'ok';
    let releaseRetryFlush: (() => void) | undefined;
    const admittedForB: unknown[] = [];
    f.ctx.on('a2a/message-admitted', (detail) => {
      if (detail.a2aMessageId === 'gated-B') admittedForB.push(detail);
    });
    f.ctx.provide('sessions', {
      flush: vi.fn(async () => {
        if (mode === 'fail') throw new Error('flush B failed');
        if (mode === 'gate') {
          mode = 'ok';
          await new Promise<void>((resolve) => {
            releaseRetryFlush = resolve;
          });
        }
        return true;
      }),
    } as never);
    const { port } = await f.start();

    const task = (
      await postRpc(port, 1, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'gated-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'keep-A' }],
        },
      })
    ).result.task;

    mode = 'fail';
    const failB = await postRpc(port, 2, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'gated-B',
        contextId: 'context',
        taskId: task.id,
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'remove-mid-retry' }],
      },
    });
    expect(failB.error).toBeDefined();
    const nativeBId = f.agent.inbox.nextTurn[1]!.id;

    // Gate the retry flush for B, remove B while the flush is in flight, then release the gate.
    mode = 'gate';
    const retryBPromise = postRpc(port, 3, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'gated-B',
        contextId: 'context',
        taskId: task.id,
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'remove-mid-retry' }],
      },
    });
    await vi.waitFor(() => expect(releaseRetryFlush).toBeTypeOf('function'));
    await f.native.remove('context', nativeBId);
    releaseRetryFlush!();

    const retryB = await retryBPromise;
    expect(retryB.error?.code).toBe(-32602);
    expect(admittedForB).toHaveLength(0);
    expect(f.agent.inbox.nextTurn).toHaveLength(1);
  });

  it('returns identical retry rejection before and after restart for explicitly canceled tasks', async () => {
    const store = new MemoryTaskStore();
    const pod1 = harness([], store, false);
    const { port: port1 } = await pod1.start();

    const task = (
      await postRpc(port1, 1, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'explicit-cancel-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'cancel-me' }],
        },
      })
    ).result.task;
    await pod1.native.cancel(task.id);

    const liveRetry = await postRpc(port1, 2, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'explicit-cancel-A',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'cancel-me' }],
      },
    });

    const pod2 = harness(structuredClone(pod1.log), store, false);
    const { port: port2 } = await pod2.start();
    const coldRetry = await postRpc(port2, 3, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'explicit-cancel-A',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'cancel-me' }],
      },
    });

    expect(liveRetry.error?.code).toBe(-32602);
    expect(coldRetry.error?.code).toBe(-32602);
    expect(liveRetry.error?.message).toBe(coldRetry.error?.message);

    // Also cover a follow-up waiting on TaskStore.checkpoint when the task is canceled:
    // releasing B after cancel must record B as explicitly canceled so live & cold retries match.
    const inner = new MemoryTaskStore();
    let releaseCpB: (() => void) | undefined;
    let gateNextCp = false;
    const gatedInner: ManagedTaskStore = {
      save: (t, c) => inner.save(t, c),
      load: (id, c) => inner.load(id, c),
      list: (p, c) => inner.list(p, c),
      delete: (id, c) => inner.delete(id, c),
      checkpoint: async (t, c) => {
        if (gateNextCp) {
          gateNextCp = false;
          await new Promise<void>((resolve) => {
            releaseCpB = resolve;
          });
        }
        await inner.save(t, c);
      },
    };
    const wrappedStore = new SanitizedTaskStore(gatedInner);
    const podG1 = harness([], wrappedStore, false);
    const { port: portG1 } = await podG1.start();

    const taskG = (
      await postRpc(portG1, 10, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'cp-cancel-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'park-A' }],
        },
      })
    ).result.task;

    gateNextCp = true;
    const sendB = postRpc(portG1, 11, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'cp-cancel-B',
        contextId: 'context',
        taskId: taskG.id,
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'gated-B' }],
      },
    });
    await vi.waitFor(() => expect(releaseCpB).toBeTypeOf('function'));
    const cancelTaskG = podG1.native.cancel(taskG.id);
    releaseCpB!();
    await Promise.all([sendB, cancelTaskG]);

    const liveRetryB = await postRpc(portG1, 12, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'cp-cancel-B',
        contextId: 'context',
        taskId: taskG.id,
        role: 'ROLE_USER',
        parts: [{ text: 'gated-B' }],
      },
    });
    const podG2 = harness(structuredClone(podG1.log), inner, false);
    const { port: portG2 } = await podG2.start();
    const coldRetryB = await postRpc(portG2, 13, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'cp-cancel-B',
        contextId: 'context',
        taskId: taskG.id,
        role: 'ROLE_USER',
        parts: [{ text: 'gated-B' }],
      },
    });
    expect(liveRetryB.error?.code).toBe(-32602);
    expect(coldRetryB.error?.code).toBe(-32602);
  });

  it('rejects prepare when an unconfirmed claimed task is canceled while waiting for admission confirmation', async () => {
    const inner = new MemoryTaskStore();
    const store = new SanitizedTaskStore(inner);
    const f = harness([], store, false);
    let releaseFirstStep!: () => void;
    let releaseSecondFlush: (() => void) | undefined;
    let releaseCancelFlush: (() => void) | undefined;
    let gateSecondFlush = false;
    let gateCancelFlush = false;
    const beforeStepMessageIds: string[] = [];
    f.ctx.on('a2a/before-step', async (detail) => {
      beforeStepMessageIds.push(detail.a2aMessage.messageId);
      if (detail.a2aMessage.messageId === 'prep-run-1') {
        await new Promise<void>((resolve) => {
          releaseFirstStep = resolve;
        });
      }
    });
    f.ctx.provide('sessions', {
      flush: vi.fn(async () => {
        if (gateSecondFlush) {
          gateSecondFlush = false;
          await new Promise<void>((resolve) => {
            releaseSecondFlush = resolve;
          });
        } else if (gateCancelFlush) {
          gateCancelFlush = false;
          await new Promise<void>((resolve) => {
            releaseCancelFlush = resolve;
          });
        }
        return true;
      }),
    } as never);
    const { port } = await f.start();

    const firstReq = postRpc(port, 1, 'SendMessage', {
      tenant: '',
      message: {
        messageId: 'prep-run-1',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'first' }],
      },
    });
    await vi.waitFor(() => expect(releaseFirstStep).toBeTypeOf('function'));

    gateSecondFlush = true;
    const secondReq = postRpc(port, 2, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'prep-cancel-2',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'second' }],
      },
    });
    await vi.waitFor(() => expect(releaseSecondFlush).toBeTypeOf('function'));

    // Find the second task's ID from the pending inbox before releasing the first step.
    const secondTaskId = (f.agent.inbox.nextTurn[0]!.source as any).taskId as string;

    // Release first turn so the active driver claims prep-cancel-2 and waits in prepare().
    releaseFirstStep();
    await firstReq;
    await vi.waitFor(() => expect(f.agent.inbox.nextTurn).toHaveLength(0));

    // Gate cancel's flush separately from admission flush, cancel second task, then release both.
    gateCancelFlush = true;
    const cancelSecond = f.native.cancel(secondTaskId);
    await vi.waitFor(() => expect(releaseCancelFlush).toBeTypeOf('function'));
    // While cancel flush is still pending, execute()'s catch must NOT persist FAILED to inner store.
    await flushMicrotasks();
    const midCancelSnapshot = await inner.load(secondTaskId, new ServerCallContext());
    expect(midCancelSnapshot?.status?.state).not.toBe(TaskState.TASK_STATE_FAILED);

    releaseCancelFlush!();
    releaseSecondFlush!();
    const [secondBody] = await Promise.all([secondReq, cancelSecond]);
    await f.agent.whenIdle();

    expect(secondBody.result?.task?.status?.state).toBe('TASK_STATE_CANCELED');
    const finalSnapshot = await inner.load(secondTaskId, new ServerCallContext());
    expect(finalSnapshot?.status?.state).toBe(TaskState.TASK_STATE_CANCELED);
    expect(beforeStepMessageIds).toEqual(['prep-run-1']);
    expect(f.consumed).toHaveLength(1);

    // Also cover a successful gated flush on an unconfirmed claimed input where admission
    // confirmation finishes in the async gap between inbox.claim and agent/pre-step:
    // original claim timestamp is preserved and selected is emitted once on preparation.
    const observed: Array<{ phase: string; messageId?: string; selectedAt?: number }> = [];
    const obsOff = f.ctx.on('a2a/inbox', (event) => {
      if (event.messageId === 'prep-ok-2') {
        observed.push({
          phase: event.phase,
          messageId: event.messageId,
          selectedAt: event.selectedAt,
        });
      }
    });
    let releaseOkFirstStep!: () => void;
    let releaseOkSecondFlush: (() => void) | undefined;
    let releaseOkPreStep: (() => void) | undefined;
    const okStepOff = f.ctx.on('a2a/before-step', async (detail) => {
      if (detail.a2aMessage.messageId === 'prep-ok-1') {
        await new Promise<void>((resolve) => {
          releaseOkFirstStep = resolve;
        });
      }
    });
    f.hooks.beforePreStep = async (messages) => {
      if (
        messages.some(
          (m) =>
            m.source.kind === 'a2a' &&
            Message.fromJSON(JSON.parse(m.source.message)).messageId === 'prep-ok-2',
        )
      ) {
        await new Promise<void>((resolve) => {
          releaseOkPreStep = resolve;
        });
      }
    };
    try {
      const okFirst = postRpc(port, 3, 'SendMessage', {
        tenant: '',
        message: {
          messageId: 'prep-ok-1',
          contextId: 'context',
          role: 'ROLE_USER',
          parts: [{ text: 'first-ok' }],
        },
      });
      await vi.waitFor(() => expect(releaseOkFirstStep).toBeTypeOf('function'));

      gateSecondFlush = true;
      releaseSecondFlush = undefined;
      const okSecond = postRpc(port, 4, 'SendMessage', {
        tenant: '',
        message: {
          messageId: 'prep-ok-2',
          contextId: 'context',
          role: 'ROLE_USER',
          parts: [{ text: 'second-ok' }],
        },
      });
      await vi.waitFor(() => expect(releaseSecondFlush).toBeTypeOf('function'));
      releaseOkSecondFlush = releaseSecondFlush;

      releaseOkFirstStep();
      await okFirst;
      await vi.waitFor(() => expect(releaseOkPreStep).toBeTypeOf('function'));
      // Admission flush completes AFTER claim but BEFORE prepare() runs.
      expect(observed.filter((e) => e.phase === 'selected')).toHaveLength(0);
      releaseOkSecondFlush!();
      await flushMicrotasks();

      releaseOkPreStep!();
      const okSecondBody = await okSecond;
      expect(okSecondBody.result.task.status.state).toBe('TASK_STATE_COMPLETED');
      const selectedEvents = observed.filter((e) => e.phase === 'selected');
      const preparedEvents = observed.filter((e) => e.phase === 'prepared');
      expect(selectedEvents).toHaveLength(1);
      expect(preparedEvents).toHaveLength(1);
      expect(selectedEvents[0]!.selectedAt).toBe(preparedEvents[0]!.selectedAt);
    } finally {
      f.hooks.beforePreStep = undefined;
      obsOff();
      okStepOff();
    }
  });

  it('rejects retrying a claimed input whose task was canceled before user/message both live and across restart', async () => {
    const inner = new MemoryTaskStore();
    const store1 = new SanitizedTaskStore(inner);
    const pod1 = harness([], store1, false);
    let releasePreStepGap!: () => void;
    let claimedTaskId!: string;
    let releaseCancelFlush: (() => void) | undefined;
    let gateCancelFlush = false;
    pod1.ctx.provide('sessions', {
      flush: vi.fn(async () => {
        if (gateCancelFlush) {
          gateCancelFlush = false;
          await new Promise<void>((resolve) => {
            releaseCancelFlush = resolve;
          });
        }
        return true;
      }),
    } as never);
    // Gate in the async gap between inbox.claim and agent/pre-step (modeling systemPrompt.assemble).
    pod1.hooks.beforePreStep = async (messages) => {
      const a2a = messages.find((m) => m.source.kind === 'a2a');
      if (a2a && a2a.source.kind === 'a2a') claimedTaskId = a2a.source.taskId;
      await new Promise<void>((resolve) => {
        releasePreStepGap = resolve;
      });
    };
    const { port: port1 } = await pod1.start();

    const firstReq = postRpc(port1, 1, 'SendMessage', {
      tenant: '',
      message: {
        messageId: 'claimed-cancel-1',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'cancel-while-claimed' }],
      },
    });
    await vi.waitFor(() => expect(releasePreStepGap).toBeTypeOf('function'));

    // Gate cancel's flush and retry live while cancel is in flight, then again after cancel settles.
    gateCancelFlush = true;
    const canceling = pod1.native.cancel(claimedTaskId);
    await vi.waitFor(() => expect(releaseCancelFlush).toBeTypeOf('function'));
    const liveRetryDuringCancel = await postRpc(port1, 2, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'claimed-cancel-1',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'cancel-while-claimed' }],
      },
    });
    expect(liveRetryDuringCancel.error?.code).toBe(-32602);

    releaseCancelFlush!();
    releasePreStepGap();
    await Promise.all([firstReq, canceling]);
    await pod1.agent.whenIdle();

    const liveRetryAfterCancel = await postRpc(port1, 3, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'claimed-cancel-1',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'cancel-while-claimed' }],
      },
    });
    expect(liveRetryAfterCancel.error?.code).toBe(-32602);

    const saved = await inner.load(claimedTaskId, new ServerCallContext());
    expect(saved?.status?.state).toBe(TaskState.TASK_STATE_CANCELED);
    expect(pod1.consumed).toHaveLength(0);

    // Restart with the same log and store, then resend same contextId + messageId WITHOUT taskId.
    const store2 = new SanitizedTaskStore(inner);
    const pod2 = harness(structuredClone(pod1.log), store2, false);
    const { port: port2 } = await pod2.start();
    const retryAfterRestart = await postRpc(port2, 4, 'SendMessage', {
      tenant: '',
      message: {
        messageId: 'claimed-cancel-1',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'cancel-while-claimed' }],
      },
    });
    expect(retryAfterRestart.error?.code).toBe(-32602);
    expect(pod2.consumed).toHaveLength(0);
    const listed = await inner.list(
      {
        tenant: '',
        contextId: 'context',
        pageSize: 10,
        pageToken: '',
        status: TaskState.TASK_STATE_UNSPECIFIED,
        statusTimestampAfter: undefined,
      },
      new ServerCallContext(),
    );
    expect(listed.tasks.map((t) => t.id)).toEqual([claimedTaskId]);
  });

  it('does not prepend a canceled deferred task back into next-turn when claimed alongside another task', async () => {
    const store = new MemoryTaskStore();
    const f = harness([], store, false);
    let releasePreStep!: () => void;
    f.hooks.beforePreStep = async (messages) => {
      if (messages.length === 2) {
        await new Promise<void>((resolve) => {
          releasePreStep = resolve;
        });
      }
    };
    const { port } = await f.start();

    // Queue A (will be moved into next-step) and B (next-turn) as two separate parked tasks.
    const taskA = (
      await postRpc(port, 1, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'defer-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'task-A' }],
        },
      })
    ).result.task;
    const taskB = (
      await postRpc(port, 2, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'defer-B',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'task-B' }],
        },
      })
    ).result.task;
    const taskBId = taskB.id;

    // Move A into next-step so the driver claims both A (next-step) and B (next-turn) in one batch.
    const msgA = f.agent.inbox.nextTurn[0]!;
    f.agent.session.append('agent/inbox/spliced', {
      target: 'next-turn',
      start: 0,
      removedCount: 1,
      inserted: [],
    } as never);
    f.agent.inbox.append('next-step', msgA);

    await f.native.wake('context');
    await vi.waitFor(() => expect(releasePreStep).toBeTypeOf('function'));

    // Cancel B while both A and B are in the pre-step gap, then release prepare().
    await f.native.cancel(taskBId);
    releasePreStep();
    await f.agent.whenIdle();

    const turnEnds = f.log.filter((e) => e.type === 'turn/end');
    expect(turnEnds).toHaveLength(1);
    expect((turnEnds[0]!.data as any).reason.kind).toBe('completed');
    expect(f.consumed).toEqual([msgA.id]);
    expect(f.agent.inbox.nextTurn).toHaveLength(0);
    await vi.waitFor(async () => {
      expect((await store.load(taskA.id, new ServerCallContext()))?.status?.state).toBe(
        TaskState.TASK_STATE_COMPLETED,
      );
    });
    expect((await store.load(taskBId, new ServerCallContext()))?.status?.state).toBe(
      TaskState.TASK_STATE_CANCELED,
    );

    // Conversely, canceling the active owner (A) while B was claimed in the same batch must
    // preserve and requeue B so B can complete once on wake instead of failing.
    const inner2 = new MemoryTaskStore();
    const store2 = new SanitizedTaskStore(inner2);
    const f2 = harness([], store2, false);
    let releaseGap2!: () => void;
    f2.hooks.beforePreStep = async (messages) => {
      if (messages.length === 2) {
        await new Promise<void>((resolve) => {
          releaseGap2 = resolve;
        });
        throw new Error('aborted during systemPrompt.assemble');
      }
    };
    const { port: port2 } = await f2.start();
    const taskA2 = (
      await postRpc(port2, 10, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'cancel-active-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'active-A' }],
        },
      })
    ).result.task;
    const taskB2 = (
      await postRpc(port2, 11, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'keep-other-B',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'other-B' }],
        },
      })
    ).result.task;

    const msgA2 = f2.agent.inbox.nextTurn[0]!;
    const msgB2 = f2.agent.inbox.nextTurn[1]!;
    f2.agent.session.append('agent/inbox/spliced', {
      target: 'next-turn',
      start: 0,
      removedCount: 1,
      inserted: [],
    } as never);
    f2.agent.inbox.append('next-step', msgA2);

    await f2.native.wake('context');
    await vi.waitFor(() => expect(releaseGap2).toBeTypeOf('function'));

    // Cancel active owner A, emit aborted turn/end as native DSH does on cancel, and release gap.
    const cancelA2 = f2.native.cancel(taskA2.id);
    f2.agent.session.append('turn/end', { turn: 1, reason: { kind: 'aborted' } } as never);
    releaseGap2();
    await cancelA2;
    await f2.agent.whenIdle();

    expect((await inner2.load(taskA2.id, new ServerCallContext()))?.status?.state).toBe(
      TaskState.TASK_STATE_CANCELED,
    );
    expect((await inner2.load(taskB2.id, new ServerCallContext()))?.status?.state).toBe(
      TaskState.TASK_STATE_SUBMITTED,
    );
    expect(f2.agent.inbox.nextTurn.map((m) => m.id)).toEqual([msgB2.id]);
    expect(f2.consumed).toEqual([]);

    // Waking the context consumes and completes B exactly once.
    f2.hooks.beforePreStep = undefined;
    await f2.native.wake('context');
    await f2.agent.whenIdle();
    expect(f2.consumed).toEqual([msgB2.id]);
    await vi.waitFor(async () => {
      expect((await inner2.load(taskB2.id, new ServerCallContext()))?.status?.state).toBe(
        TaskState.TASK_STATE_COMPLETED,
      );
    });
  });

  it('retains uncommitted survivor claims after a failed prepend and retries on wake', async () => {
    const inner = new MemoryTaskStore();
    const store = new SanitizedTaskStore(inner);
    const f = harness([], store, false);
    let releaseGap!: () => void;
    f.hooks.beforePreStep = async (messages) => {
      if (messages.length === 2) {
        await new Promise<void>((resolve) => {
          releaseGap = resolve;
        });
        throw new Error('aborted during systemPrompt.assemble');
      }
    };
    const { port } = await f.start();
    const taskA = (
      await postRpc(port, 20, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'retry-prepend-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'active-A' }],
        },
      })
    ).result.task;
    const taskB = (
      await postRpc(port, 21, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'retry-prepend-B',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'survivor-B' }],
        },
      })
    ).result.task;

    const msgA = f.agent.inbox.nextTurn[0]!;
    const msgB = f.agent.inbox.nextTurn[1]!;
    f.agent.session.append('agent/inbox/spliced', {
      target: 'next-turn',
      start: 0,
      removedCount: 1,
      inserted: [],
    } as never);
    f.agent.inbox.append('next-step', msgA);

    await f.native.wake('context');
    await vi.waitFor(() => expect(releaseGap).toBeTypeOf('function'));

    let failPrepend = true;
    const realPrepend = f.agent.inbox.prepend.bind(f.agent.inbox);
    f.agent.inbox.prepend = ((target, message) => {
      if (failPrepend) throw new Error('transient prepend failure');
      return realPrepend(target, message);
    }) as typeof f.agent.inbox.prepend;

    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      const cancelA = f.native.cancel(taskA.id);
      f.agent.session.append('turn/end', { turn: 1, reason: { kind: 'aborted' } } as never);
      releaseGap();
      await cancelA;
      await f.agent.whenIdle();

      expect(
        errors.mock.calls.some((args) => String(args[0]).includes('failed to requeue claimed')),
      ).toBe(true);
      expect(f.agent.inbox.nextTurn).toEqual([]);
      expect(f.consumed).toEqual([]);

      // Repeat prepend failure surfaces to the caller and still preserves B's uncommitted claim.
      f.hooks.beforePreStep = undefined;
      await expect(f.native.wake('context')).rejects.toThrow('transient prepend failure');
      expect(f.agent.inbox.nextTurn).toEqual([]);

      // Next wake succeeds once prepend recovers and completes B once.
      failPrepend = false;
      await f.native.wake('context');
      await f.agent.whenIdle();
      expect(f.consumed).toEqual([msgB.id]);
      await vi.waitFor(async () => {
        expect((await inner.load(taskB.id, new ServerCallContext()))?.status?.state).toBe(
          TaskState.TASK_STATE_COMPLETED,
        );
      });
    } finally {
      errors.mockRestore();
    }
  });

  it('shares the in-flight admission result for retries arriving during TaskStore checkpoint while rejecting changed parts', async () => {
    const inner = new MemoryTaskStore();
    let releaseCheckpoint!: () => void;
    let gateCheckpoint = false;
    const store = new SanitizedTaskStore({
      load: (id, ctx) => inner.load(id, ctx),
      save: (task, ctx) => inner.save(task, ctx),
      delete: (id, ctx) => inner.delete(id, ctx),
      list: (params, ctx) => inner.list(params, ctx),
      checkpoint: async (task, ctx) => {
        if (gateCheckpoint) {
          gateCheckpoint = false;
          await new Promise<void>((resolve) => {
            releaseCheckpoint = resolve;
          });
        }
        await inner.save(task, ctx);
      },
    });
    const f = harness([], store, false);
    const { port } = await f.start();

    // Park task A first, then gate the checkpoint of a follow-up on task A.
    const taskA = (
      await postRpc(port, 30, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'cp-retry-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'first' }],
        },
      })
    ).result.task;

    gateCheckpoint = true;
    const originalReq = postRpc(port, 31, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'cp-retry-B',
        contextId: 'context',
        taskId: taskA.id,
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'follow-up' }],
      },
    });
    await vi.waitFor(() => expect(releaseCheckpoint).toBeTypeOf('function'));

    // Retry with changed parts during checkpoint must be rejected immediately.
    const mutatedRetry = await postRpc(port, 32, 'SendMessage', {
      tenant: '',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'cp-retry-B',
        contextId: 'context',
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text: 'mutated-follow-up' }],
      },
    });
    expect(mutatedRetry.error?.code).toBe(-32602);

    // Retry with same contextId, messageId and parts WITHOUT taskId during checkpoint must share task A.
    let retryEntered = false;
    const realRetriedTask = f.native.retriedTask.bind(f.native);
    const retriedSpy = vi.spyOn(f.native, 'retriedTask').mockImplementation((...args) => {
      if (args[0].messageId === 'cp-retry-B' || args[0].messageId === 'cp-cancel-B')
        retryEntered = true;
      return realRetriedTask(...args);
    });
    try {
      let sameRetrySettled = false;
      const sameRetryReq = postRpc(port, 33, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'cp-retry-B',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'follow-up' }],
        },
      }).finally(() => {
        sameRetrySettled = true;
      });
      await vi.waitFor(() => expect(retryEntered).toBe(true));
      expect(sameRetrySettled).toBe(false);
      releaseCheckpoint();

      const [originalRes, retryRes] = await Promise.all([originalReq, sameRetryReq]);
      expect(originalRes.result.task.id).toBe(taskA.id);
      expect(originalRes.result.task.status.state).toBe('TASK_STATE_SUBMITTED');
      expect(retryRes.result.task.id).toBe(taskA.id);
      expect(retryRes.result.task.status.state).toBe('TASK_STATE_SUBMITTED');

      // Canceling task A during a gated follow-up checkpoint must keep the in-flight reservation
      // until commit finishes and reject concurrent retries with -32602 without creating a new task.
      releaseCheckpoint = undefined as never;
      gateCheckpoint = true;
      retryEntered = false;
      const cancelFollowupReq = postRpc(port, 34, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'cp-cancel-B',
          contextId: 'context',
          taskId: taskA.id,
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'cancel-follow-up' }],
        },
      });
      await vi.waitFor(() => expect(releaseCheckpoint).toBeTypeOf('function'));

      const canceling = f.native.cancel(taskA.id);
      let canceledRetrySettled = false;
      const canceledRetryReq = postRpc(port, 35, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'cp-cancel-B',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'cancel-follow-up' }],
        },
      }).finally(() => {
        canceledRetrySettled = true;
      });
      await vi.waitFor(() => expect(retryEntered).toBe(true));
      expect(canceledRetrySettled).toBe(false);
      releaseCheckpoint();

      const [, , canceledRetryRes] = await Promise.all([
        cancelFollowupReq,
        canceling,
        canceledRetryReq,
      ]);
      expect(canceledRetryRes.error?.code).toBe(-32602);
      expect(f.agent.inbox.nextTurn).toEqual([]);

      const listed = await inner.list(
        {
          tenant: '',
          contextId: 'context',
          pageSize: 10,
          pageToken: '',
          status: TaskState.TASK_STATE_UNSPECIFIED,
          statusTimestampAfter: undefined,
        },
        new ServerCallContext(),
      );
      expect(listed.tasks.map((t) => t.id)).toEqual([taskA.id]);
    } finally {
      retriedSpy.mockRestore();
    }
  });

  it('coalesces two concurrent requests for the same messageId with and without taskId before either enters admit', async () => {
    const inner = new MemoryTaskStore();
    const store = new SanitizedTaskStore(inner);
    const f = harness([], store, false);
    const { port } = await f.start();

    const taskA = (
      await postRpc(port, 40, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'race-base-A',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'base' }],
        },
      })
    ).result.task;

    // Gate both concurrent requests inside beforeMessage (after retriedTask returned) or
    // right as both enter retriedTask together with and without taskId.
    let entered = 0;
    let releaseBoth!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseBoth = resolve;
    });
    const realRetried = f.native.retriedTask.bind(f.native);
    const spy = vi.spyOn(f.native, 'retriedTask').mockImplementation(async (...args) => {
      if (args[0].messageId === 'race-dup-B') {
        entered++;
        if (entered === 2) releaseBoth();
        await gate;
      }
      return realRetried(...args);
    });
    try {
      const withTaskId = postRpc(port, 41, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'race-dup-B',
          contextId: 'context',
          taskId: taskA.id,
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'same-payload' }],
        },
      });
      const withoutTaskId = postRpc(port, 42, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'race-dup-B',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'same-payload' }],
        },
      });
      const [res1, res2] = await Promise.all([withTaskId, withoutTaskId]);
      expect(res1.error).toBeUndefined();
      expect(res2.error).toBeUndefined();
      expect(res1.result.task.id).toBe(res2.result.task.id);
      expect(res1.result.task.status.state).toBe('TASK_STATE_SUBMITTED');
      expect(res2.result.task.status.state).toBe('TASK_STATE_SUBMITTED');

      const listed = await inner.list(
        {
          tenant: '',
          contextId: 'context',
          pageSize: 10,
          pageToken: '',
          status: TaskState.TASK_STATE_UNSPECIFIED,
          statusTimestampAfter: undefined,
        },
        new ServerCallContext(),
      );
      expect(listed.tasks.every((t) => t.status?.state === TaskState.TASK_STATE_SUBMITTED)).toBe(
        true,
      );
      expect(listed.tasks.map((t) => t.id)).toContain(res1.result.task.id);
      expect(listed.tasks.length).toBe(res1.result.task.id === taskA.id ? 1 : 2);
    } finally {
      spy.mockRestore();
    }

    // Delayed store.load(A) in taskId-bearing retriedTask while context-only request finishes:
    // recheck live ownership after the yielded read so both return the same ID and queue B once.
    let releaseLoad!: () => void;
    let gateLoad = true;
    const realLoad = store.load.bind(store);
    const loadSpy = vi.spyOn(store, 'load').mockImplementation(async (id, ctx) => {
      if (gateLoad && id === taskA.id) {
        gateLoad = false;
        await new Promise<void>((resolve) => {
          releaseLoad = resolve;
        });
      }
      return realLoad(id, ctx);
    });
    try {
      const delayedTaskIdReq = postRpc(port, 43, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'race-delayed-load-B',
          contextId: 'context',
          taskId: taskA.id,
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'delayed-payload' }],
        },
      });
      await vi.waitFor(() => expect(releaseLoad).toBeTypeOf('function'));

      const contextOnlyRes = await postRpc(port, 44, 'SendMessage', {
        tenant: '',
        configuration: { returnImmediately: true },
        message: {
          messageId: 'race-delayed-load-B',
          contextId: 'context',
          role: 'ROLE_USER',
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
          parts: [{ text: 'delayed-payload' }],
        },
      });
      expect(contextOnlyRes.error).toBeUndefined();
      expect(contextOnlyRes.result.task.status.state).toBe('TASK_STATE_SUBMITTED');

      releaseLoad();
      const delayedRes = await delayedTaskIdReq;
      expect(delayedRes.error).toBeUndefined();
      expect(delayedRes.result.task.id).toBe(contextOnlyRes.result.task.id);
      expect(
        f.agent.inbox.nextTurn.filter(
          (m) =>
            m.source.kind === 'a2a' &&
            JSON.parse(m.source.message).messageId === 'race-delayed-load-B',
        ),
      ).toHaveLength(1);
    } finally {
      loadSpy.mockRestore();
    }
  });

  const parkScopedRetained = async (rpcId: number, messageId: string, text: string) => {
    const inner = new MemoryTaskStore();
    const scoped = new ServerCallContext({ tenant: 'tenant-a' });
    const f = harness([], new SanitizedTaskStore(inner), true);
    const { port } = await f.start();
    const created = await postRpc(port, rpcId, 'SendMessage', {
      tenant: 'tenant-a',
      configuration: { returnImmediately: true },
      message: {
        messageId,
        contextId: 'context',
        role: 'ROLE_USER',
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        parts: [{ text }],
      },
    });
    expect(created.error).toBeUndefined();
    await f.native.shutdown();
    return { inner, scoped, taskId: created.result.task.id as string };
  };

  it('rejects unscoped retry after failed scoped init while keeping same-scope recovery working', async () => {
    const { inner, scoped } = await parkScopedRetained(50, 'scoped-parked-1', 'scoped-work');
    const store = new SanitizedTaskStore(inner);
    const f = harness([], store, true);
    await f.start();
    const listSpy = vi.spyOn(store, 'list').mockRejectedValueOnce(new Error('transient list'));
    try {
      await expect(f.native.resolve('context', scoped)).rejects.toThrow('transient list');
      await expect(f.native.get('context')).rejects.toThrow(/different tenant or owner scope/i);
      const agent = await f.native.resolve('context', scoped);
      expect(agent.inbox.nextTurn).toHaveLength(1);
      // Once loaded, unscoped controls work normally on the loaded run.
      expect((await f.native.get('context')).nextTurn).toHaveLength(1);
    } finally {
      listSpy.mockRestore();
    }
  });

  it('prevents disposed binding resurrection and retained consumption during store.list', async () => {
    const { inner, scoped } = await parkScopedRetained(
      51,
      'scoped-disposed-1',
      'preserve-across-dispose',
    );
    const store1 = new SanitizedTaskStore(inner);
    const f1 = harness([], store1, true);
    await f1.start();
    let releaseList!: () => void;
    const realList = store1.list.bind(store1);
    const gateSpy = vi.spyOn(store1, 'list').mockImplementationOnce(async (params, ctx) => {
      await new Promise<void>((resolve) => {
        releaseList = resolve;
      });
      return realList(params, ctx);
    });
    try {
      const resolving = f1.native.resolve('context', scoped);
      await vi.waitFor(() => expect(releaseList).toBeTypeOf('function'));
      f1.ctx.emit('session/disposed', f1.agent.session);
      releaseList();
      await expect(resolving).rejects.toThrow(/disposed/i);
      expect(f1.agent.inbox.nextTurn).toHaveLength(0);
    } finally {
      gateSpy.mockRestore();
    }

    const f2 = harness([], new SanitizedTaskStore(inner), true);
    await f2.start();
    const recovered = await f2.native.resolve('context', scoped);
    expect(recovered.inbox.nextTurn).toHaveLength(1);
    expect(recovered.inbox.nextTurn[0]?.content[0]).toEqual({
      type: 'text',
      text: 'preserve-across-dispose',
    });
  });

  it('prevents stale snapshot publication when disposed during post-recovery flush or retained checkpoint loop', async () => {
    const {
      inner: inner1,
      scoped: scoped1,
      taskId: taskId1,
    } = await parkScopedRetained(52, 'scoped-disposed-flush', 'preserve-canceled');
    const store1 = new SanitizedTaskStore(inner1);
    const f1 = harness([], store1, true);
    await f1.start();
    let flushCalls = 0;
    let releaseSecondFlush!: () => void;
    f1.ctx.on('session/flush', async () => {
      flushCalls++;
      if (flushCalls === 2) {
        await new Promise<void>((resolve) => {
          releaseSecondFlush = resolve;
        });
      }
    });
    const restoreSpy = vi.spyOn(f1.native.server!, 'restoreTask');
    try {
      const resolving = f1.native.resolve('context', scoped1);
      await vi.waitFor(() => expect(releaseSecondFlush).toBeTypeOf('function'));
      f1.ctx.emit('session/disposed', f1.agent.session);
      const current = await store1.load(taskId1, scoped1);
      expect(current).toBeDefined();
      await store1.save(
        {
          ...current!,
          status: {
            state: TaskState.TASK_STATE_CANCELED,
            message: undefined,
            timestamp: new Date().toISOString(),
          },
        },
        scoped1,
      );
      releaseSecondFlush();
      await expect(resolving).rejects.toThrow(/disposed/i);
      expect(restoreSpy).not.toHaveBeenCalled();
      expect((await store1.load(taskId1, scoped1))?.status?.state).toBe(
        TaskState.TASK_STATE_CANCELED,
      );
    } finally {
      restoreSpy.mockRestore();
    }

    // Disposing between retained snapshot checkpoints must not overwrite the second task's CANCELED state.
    const inner2 = new MemoryTaskStore();
    const scoped2 = new ServerCallContext({ tenant: 'tenant-a' });
    const setup = harness([], new SanitizedTaskStore(inner2), true);
    const { port: setupPort } = await setup.start();
    const r1 = await postRpc(setupPort, 53, 'SendMessage', {
      tenant: 'tenant-a',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'retained-loop-1',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'first-retained' }],
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
      },
    });
    const r2 = await postRpc(setupPort, 54, 'SendMessage', {
      tenant: 'tenant-a',
      configuration: { returnImmediately: true },
      message: {
        messageId: 'retained-loop-2',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'second-retained' }],
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
      },
    });
    const firstTaskId = r1.result.task.id as string;
    const secondTaskId = r2.result.task.id as string;
    expect(firstTaskId).not.toBe(secondTaskId);
    await setup.native.shutdown();

    const store2 = new SanitizedTaskStore(inner2);
    const f2 = harness([], store2, true);
    await f2.start();
    let pausedTaskId = '';
    let releaseFirstCheckpoint!: () => void;
    const realCheckpoint = store2.checkpoint.bind(store2);
    const cpSpy = vi.spyOn(store2, 'checkpoint').mockImplementationOnce(async (task, ctx) => {
      pausedTaskId = task.id;
      await new Promise<void>((resolve) => {
        releaseFirstCheckpoint = resolve;
      });
      return realCheckpoint(task, ctx);
    });
    try {
      const resolving = f2.native.resolve('context', scoped2);
      await vi.waitFor(() => expect(releaseFirstCheckpoint).toBeTypeOf('function'));
      const otherTaskId = pausedTaskId === firstTaskId ? secondTaskId : firstTaskId;
      f2.ctx.emit('session/disposed', f2.agent.session);
      const otherStore = new SanitizedTaskStore(inner2);
      const other = await otherStore.load(otherTaskId, scoped2);
      expect(other).toBeDefined();
      await otherStore.save(
        {
          ...other!,
          status: {
            state: TaskState.TASK_STATE_CANCELED,
            message: undefined,
            timestamp: new Date().toISOString(),
          },
        },
        scoped2,
      );
      releaseFirstCheckpoint();
      await expect(resolving).rejects.toThrow(/disposed/i);
      expect((await otherStore.load(otherTaskId, scoped2))?.status?.state).toBe(
        TaskState.TASK_STATE_CANCELED,
      );
    } finally {
      cpSpy.mockRestore();
    }
  });

  it('prevents host enqueue from hijacking an in-flight HTTP reservation', async () => {
    const store = new SanitizedTaskStore(new MemoryTaskStore());
    const f = harness([], store);
    const { port } = await f.start();
    const parked = await postRpc(port, 55, 'SendMessage', {
      configuration: { returnImmediately: true },
      message: {
        messageId: 'seed-host-task',
        contextId: 'context',
        role: 'ROLE_USER',
        parts: [{ text: 'seed' }],
        metadata: { [INBOX_EXTENSION]: { wakeup: false } },
      },
    });
    const hostTaskId = parked.result.task.id as string;

    let releaseBeforeMessage!: () => void;
    const realBeforeMessage = f.native.beforeMessage.bind(f.native);
    const bmSpy = vi.spyOn(f.native, 'beforeMessage').mockImplementationOnce(async (msg, ctx) => {
      await new Promise<void>((resolve) => {
        releaseBeforeMessage = resolve;
      });
      return realBeforeMessage(msg, ctx);
    });
    try {
      const firstHttp = postRpc(port, 56, 'SendMessage', {
        configuration: { returnImmediately: true },
        message: {
          messageId: 'shared-reserved-id',
          contextId: 'context',
          role: 'ROLE_USER',
          parts: [{ text: 'payload-a' }],
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        },
      });
      await vi.waitFor(() => expect(releaseBeforeMessage).toBeTypeOf('function'));

      const retryHttp = postRpc(port, 57, 'SendMessage', {
        configuration: { returnImmediately: true },
        message: {
          messageId: 'shared-reserved-id',
          contextId: 'context',
          role: 'ROLE_USER',
          parts: [{ text: 'payload-a' }],
          metadata: { [INBOX_EXTENSION]: { wakeup: false } },
        },
      });

      await expect(
        f.native.enqueue(
          hostTaskId,
          Message.fromJSON({
            messageId: 'shared-reserved-id',
            role: 'ROLE_USER',
            parts: [{ text: 'payload-b' }],
          }),
          { wakeup: false },
        ),
      ).rejects.toThrow(/already used by a different message/i);

      await expect(
        f.native.enqueue(
          hostTaskId,
          Message.fromJSON({
            messageId: 'shared-reserved-id',
            role: 'ROLE_USER',
            parts: [{ text: 'payload-a' }],
          }),
          { wakeup: false },
        ),
      ).rejects.toThrow(/already queued/i);

      releaseBeforeMessage();
      const [r1, r2] = await Promise.all([firstHttp, retryHttp]);
      expect(r1.error).toBeUndefined();
      expect(r2.error).toBeUndefined();
      expect(r2.result.task.id).toBe(r1.result.task.id);
      expect(r1.result.task.id).not.toBe(hostTaskId);
    } finally {
      bmSpy.mockRestore();
    }
  });
});
