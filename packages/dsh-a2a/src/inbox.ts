/** Native DSH input ownership with standard A2A task delivery. */
import { randomUUID } from 'node:crypto';
import { Message, Part, Role, type Task, TaskState } from '@a2a-js/sdk';
import { RequestMalformedError } from '@a2a-js/sdk/errors';
import {
  AgentEvent,
  type AgentExecutionEvent,
  type ExecutionEventBus,
  type RequestContext,
  ServerCallContext,
  STATE_HEADERS_KEY,
} from '@a2a-js/sdk/server';
import type { Context, FiberState } from '@deepseek-ai/cordis';
import type { Agent, AssistantStreamFrame, InboxTarget } from '@deepseek-ai/dsh-agent';
import type { GoalMessageSource } from '@deepseek-ai/dsh-goal';
import { createUserMessage } from '@deepseek-ai/dsh-llm/message';
import type { ContentBlock, UserMessage } from '@deepseek-ai/dsh-llm/types';
import type { Session, SessionEvent } from '@deepseek-ai/dsh-session';
import type { SessionPersistence } from '@deepseek-ai/dsh-session-persistence';
import type { A2aBridge, TaskEntry } from './bridge.js';
import { InboxChanges } from './inbox-changes.js';
import type { A2aInboxEvent } from './inbox-event.js';
import { InboxHistory } from './inbox-history.js';
import type { A2aTurnContext } from './index.js';
import type { A2aServer } from './server.js';
import { coalesceStreamUpdates, flushStreamUpdates } from './stream-update-coalescer.js';
import {
  commitInboxInput,
  commitReply,
  discardAttempt,
  findRecoveryCandidates,
  type InboxTaskStore,
  isInboxInputPending,
  isTerminalTask,
  markInboxInputPending,
  sanitizeTask,
  taskScopeKey,
} from './task-store.js';
import { agentTextMessage, SessionTranslator, terminalStatusUpdate } from './translator.js';

export const INBOX_EXTENSION =
  'https://github.com/TGYD-helige/dsh-plugins/blob/main/packages/dsh-a2a/README.md';

export type { A2aInboxEvent } from './inbox-event.js';

const RETAINED_INPUTS = `${INBOX_EXTENSION}#retained-inputs`;
const LEGACY_RETAINED_INPUTS =
  'https://github.com/TGYD-helige/dsh-plugins/blob/main/docs/protocol/inbox-v1.md#retained-inputs';

function retainedSnapshot(task: Task) {
  return task.metadata?.[RETAINED_INPUTS] ?? task.metadata?.[LEGACY_RETAINED_INPUTS];
}

function clearRetainedSnapshot(task: Task): void {
  if (!task.metadata) return;
  delete task.metadata[RETAINED_INPUTS];
  delete task.metadata[LEGACY_RETAINED_INPUTS];
}

interface InboxSource {
  kind: 'a2a';
  taskId: string;
  /** JSON encoding removes protobuf optional undefined fields before durable admission. */
  message: string;
  target: InboxTarget;
  queuedAt?: number;
  promotedFrom?: string;
  promotionId?: string;
}

declare module '@deepseek-ai/dsh-llm/types' {
  interface MessageSourceMap {
    a2a: InboxSource;
    goal: GoalMessageSource;
  }
}
declare module '@deepseek-ai/cordis' {
  interface Events {
    /** Native inbox lifecycle; content consumers must honor their capture settings. */
    'a2a/inbox'(detail: A2aInboxEvent): void;

    /** Selected input at the official pre-step boundary, after system-prompt assembly. */
    'a2a/before-step'(detail: A2aTurnContext): void | Promise<void>;
  }
}

/** Host-coordinated admission request for serializing A2A with other session protocols. */
export interface A2aAdmissionRequest {
  sessionId: string;
  protocol: 'a2a';
  messageId: string;
  taskId: string;
  signal: AbortSignal;
}

/** Pre-TaskStore durable reservation context for an admitted A2A message. */
export interface A2aAdmissionReservation {
  session: Session;
  sessionId: string;
  taskId: string;
  messageId: string;
  dshMessageId: string;
}

/** Optional host service (`ctx.provide('a2aAdmission', ...)`) for cross-protocol admission. */
export interface A2aAdmissionCoordinator {
  coordinate?<T>(request: A2aAdmissionRequest, run: () => Promise<T>): Promise<T>;
  reserve?(
    reservation: A2aAdmissionReservation & { signal: AbortSignal },
  ): Promise<boolean> | boolean;
  release?(reservation: A2aAdmissionReservation): Promise<void> | void;
}

/** Same-process queue control; wire messages and task subscriptions remain standard A2A. */
export interface A2aInbox {
  /** Scoped, conservative candidates; discovery never resolves or wakes an agent. */
  recoveryCandidates(context?: ServerCallContext): Promise<string[]>;
  get(contextId: string, page?: InboxPageOptions): Promise<InboxSnapshot>;
  update(
    contextId: string,
    id: string,
    message: Message,
    page?: InboxPageOptions,
  ): Promise<InboxSnapshot>;
  move(
    contextId: string,
    id: string,
    index: number,
    page?: InboxPageOptions,
  ): Promise<InboxSnapshot>;
  remove(contextId: string, id: string, page?: InboxPageOptions): Promise<InboxSnapshot>;
  clearPending(contextId: string, page?: InboxPageOptions): Promise<InboxSnapshot>;
  /** Wake recovered pending input only if at least one expected message ID is still queued. */
  wakeRecovered(
    contextId: string,
    expectedIds: ReadonlySet<string>,
    page?: InboxPageOptions,
  ): Promise<InboxSnapshot>;
  executePending(contextId: string, id?: string, page?: InboxPageOptions): Promise<InboxSnapshot>;
  resolve(contextId: string, context?: ServerCallContext): Promise<Agent>;
  content(message: Message, contextId: string, signal?: AbortSignal): Promise<ContentBlock[]>;
  /** Admit a same-process host follow-up under an existing task's durable identity. */
  enqueue(
    taskId: string,
    message: Message,
    options?: { target?: InboxTarget; wakeup?: boolean },
  ): Promise<void>;
  /** Transfer one unclaimed independent input into the active task. */
  promote(contextId: string, messageId: string, taskId: string): Promise<void>;
  /** Explicitly resume terminal retained input under a fresh task identity. */
  resume(contextId: string, taskId: string): Promise<string>;
  /** Pause admission and the current driver while retaining pending input. */
  pause(contextId: string): Promise<void>;
  /** Wake retained work in queue order without creating a replacement task. */
  wake(contextId: string): Promise<string[]>;
  /** Standard cancellation is terminal and removes only this task's pending input. */
  cancel(taskId: string): Promise<string | undefined>;
}

export interface InboxSnapshot {
  contextId: string;
  version: number;
  nextTurn: Array<{ id: string; message: unknown; editable: boolean }>;
  nextStep: Array<{ id: string; message: unknown; editable: boolean }>;
  totalSize: number;
  nextPageToken: string;
}

export interface InboxPageOptions {
  pageSize?: number;
  pageToken?: string;
}

export function validateInboxPage(page?: InboxPageOptions): void {
  if (page === undefined) return;
  if (
    !page ||
    typeof page !== 'object' ||
    Array.isArray(page) ||
    (page.pageSize !== undefined &&
      (!Number.isInteger(page.pageSize) || page.pageSize < 1 || page.pageSize > 100)) ||
    (page.pageToken !== undefined && typeof page.pageToken !== 'string')
  )
    throw new RequestMalformedError(
      'pageSize must be an integer from 1 to 100 and pageToken must be a string.',
    );
}

interface TaskRun {
  task: Task;
  admittingHistory?: Message[];
  lastDiscardSeq?: SessionEvent['seq'];
  translator: SessionTranslator;
  bus: ExecutionEventBus;
  done: Promise<void>;
  finish(): void;
  settled: boolean;
  delivered?: TaskState;
  headers: Map<string, unknown>;
  selectedAt: Map<string, number>;
  deferredSelected: Map<string, { selectedAt: number; turn?: number }>;
  /** Claimed input not yet committed as user/message, restored when paused or split fails. */
  claimedInputs: Map<string, UserMessage>;
  final?: AgentExecutionEvent;
  controller: AbortController;
  settlementStarted?: boolean;
  settlementReady?: boolean;
  pendingRequests: number;
  context: ServerCallContext;
  cancellation?: Promise<void>;
  /** Non-retaining cancellation discards even a commit that finishes later. */
  discardInput?: boolean;
}
interface UnconfirmedAdmission {
  taskId: string;
  a2aMessageId: string;
  dshMessageId: string;
  target: InboxTarget;
  wakeup: boolean;
  headers: unknown;
  inFlight?: Promise<void>;
}
interface InFlightAdmission {
  taskId?: string;
  context?: ServerCallContext;
  message: Message;
  done: Promise<string | undefined>;
  attach?: (taskId: string, commit: Promise<void>) => void;
  abort?: () => void;
}
interface ContextRun {
  entry: TaskEntry;
  scope: string;
  /** Pause blocks new admissions and pre-step claims without clearing retained input. */
  paused: boolean;
  /** Context clear discards late commits after the clearing flag itself resets. */
  discardInput?: boolean;
  /** Full admission commits, drained before shutdown disposal. */
  commits: Set<Promise<void>>;
  history: InboxHistory;
  tasks: Map<string, TaskRun>;
  restoring: Map<string, Promise<TaskRun>>;
  active?: TaskRun;
  goalOwner?: { goalId: string; task: TaskRun };
  claimed: Set<TaskRun>;
  turnStart?: SessionEvent;
  admissions: Set<AbortController>;
  admissionTail: Promise<void>;
  promotions: Map<string, Promise<void>>;
  rolledBack: Set<string>;
  unconfirmedAdmissions: Map<string, UnconfirmedAdmission>;
  inFlightAdmissions: Map<string, InFlightAdmission>;
  canceledMessages: Set<string>;
  pendingRequeue?: Promise<void>;
  pendingWakeIds?: Set<string>;
  requeueOnTurnEnd?: boolean;
  retained: Record<InboxTarget, UserMessage[]>;
}

export class NativeInbox implements A2aInbox {
  readonly changes: InboxChanges;
  private readonly contexts = new Map<string, ContextRun>();
  private readonly resolving = new Map<string, Promise<ContextRun>>();
  private stopping = false;
  private shutdownPromise?: Promise<void>;
  private readonly pendingReservations = new Set<Promise<void>>();
  private readonly releaseFailures: unknown[] = [];
  private readonly preadmitted = new WeakMap<ServerCallContext, Set<string>>();
  server?: A2aServer;
  private readonly persistence?: SessionPersistence;

  constructor(
    private readonly ctx: Context,
    private readonly bridge: A2aBridge,
    private readonly store: InboxTaskStore,
    private readonly retainPending = false,
    notifications = false,
    private readonly streamUpdateIntervalMs = 0,
  ) {
    this.changes = new InboxChanges(
      ctx,
      (contextId) => this.contexts.has(contextId),
      notifications,
    );
    bridge.inbox = this;
    const onTerminalSaved = store.onTerminalSaved?.bind(store);
    if (onTerminalSaved)
      ctx.effect(() =>
        onTerminalSaved((snapshot, context) => {
          const run = this.contexts.get(snapshot.contextId);
          const task = run?.tasks.get(snapshot.id);
          if (!run || !task || run.scope !== taskScopeKey(context)) return;
          const state = snapshot.status?.state;
          void task.done.then(() => {
            if (task.task.status?.state !== state) return;
            task.delivered = state;
            this.retire(run, task);
          });
        }),
      );
    this.persistence = ctx.get('sessionPersistence');
    if (retainPending)
      ctx.on('session/event', (session, event) => {
        const run = this.contexts.get(session.id);
        // Shutdown drains in-flight commits before disposal; those splices must
        // still update retained input or recovery would see history without a task.
        if (!run || event.type !== 'agent/inbox/spliced' || this.unloading()) return;
        try {
          const splice = event.data;
          run.retained[splice.target].splice(
            splice.start,
            splice.removedCount ?? 0,
            ...structuredClone(splice.inserted),
          );
        } catch (error) {
          console.error('[dsh-a2a] failed to track pending inbox:', error);
        }
      });
    ctx.on('agent/pre-step', async (detail, next) => {
      await this.prepare(detail);
      return next();
    });
    ctx.on('goal/changed', ({ agent, change }) => {
      const run = this.contexts.get(agent.session.id);
      if (!run) return;
      const previous = run.goalOwner;
      if (change.goal?.phase === 'active' && change.goal.activation === 'armed') {
        const task = previous?.goalId === change.ref.id ? previous.task : run.active;
        if (task && !task.settled) run.goalOwner = { goalId: change.ref.id, task };
      } else run.goalOwner = undefined;
      if (previous) this.settle(run, previous.task);
    });
    ctx.on('agent/status', ({ agent, status }) => {
      const run = this.contexts.get(agent.session.id);
      if (status !== 'idle' || !run?.goalOwner) return;
      const { task } = run.goalOwner;
      try {
        const goal = ctx.get('goals')?.get(agent);
        if (goal?.phase === 'active' && goal.activation === 'armed') return;
        run.goalOwner = undefined;
        this.settle(run, task);
      } catch (error) {
        run.goalOwner = undefined;
        this.fail(task, agent.session.id, error);
      }
    });
    ctx.on('agent/inbox/claimed', ({ agent, message, turn }) => {
      const run = this.contexts.get(agent.session.id);
      if (!run) return;
      const task = this.owner(run, message);
      if (task && !task.settled) {
        run.claimed.add(task);
        task.claimedInputs.set(message.id, message);
        const selectedAt = Date.now();
        if (
          run.unconfirmedAdmissions.size &&
          message.source.kind === 'a2a' &&
          run.unconfirmedAdmissions.has(this.protocolMessage(run, task, message).messageId)
        ) {
          task.deferredSelected.set(message.id, { selectedAt, turn });
          return;
        }
        if (!run.active) this.select(run, task);
        if (run.active === task) {
          task.selectedAt.set(message.id, selectedAt);
          this.observeInput('selected', run, message, { selectedAt, turn });
        }
      }
    });
  }

  private unloading(): boolean {
    // Cordis publishes FiberState as a const enum, without a runtime export.
    const unloading: FiberState = 5;
    for (let fiber = this.ctx.fiber; ; ) {
      if (fiber.uid === null || fiber.state === unloading) return true;
      const parent = fiber.parent.fiber;
      if (parent === fiber) return false;
      fiber = parent;
    }
  }

  content(message: Message, contextId: string, signal?: AbortSignal) {
    return this.bridge.buildContent(message, contextId, signal);
  }
  async resolve(contextId: string, context?: ServerCallContext): Promise<Agent> {
    return (await this.context(contextId, context)).entry.handle.agent;
  }

  recoveryCandidates(context = new ServerCallContext()): Promise<string[]> {
    return findRecoveryCandidates(this.store, context);
  }

  async get(contextId: string, page?: InboxPageOptions): Promise<InboxSnapshot> {
    validateInboxPage(page);
    let offset = 0;
    let cursorVersion: number | undefined;
    if (page?.pageToken) {
      try {
        const cursor = JSON.parse(Buffer.from(page.pageToken, 'base64url').toString('utf8'));
        if (
          !Array.isArray(cursor) ||
          cursor.length !== 3 ||
          cursor[0] !== contextId ||
          !Number.isSafeInteger(cursor[1]) ||
          !Number.isSafeInteger(cursor[2]) ||
          cursor[2] < 0
        )
          throw new Error();
        [, cursorVersion, offset] = cursor;
      } catch {
        throw new RequestMalformedError('Invalid inbox page token.');
      }
    }
    const run = await this.context(contextId);
    const agent = run.entry.handle.agent;
    const version = agent.session.seq - 1;
    const steps = agent.inbox.nextStep;
    const turns = agent.inbox.nextTurn;
    const totalSize = steps.length + turns.length;
    if ((cursorVersion !== undefined && cursorVersion !== version) || offset > totalSize)
      throw new RequestMalformedError('Inbox page is stale; read again without pageToken.');
    const limit = page === undefined ? totalSize : (page.pageSize ?? 50);
    const entry = (message: UserMessage) => {
      const task = this.owner(run, message);
      const protocol = task
        ? this.protocolMessage(run, task, message)
        : Message.fromJSON({
            messageId: message.id,
            contextId,
            role: 'ROLE_USER',
            parts: message.content
              .filter((block) => block.type === 'text')
              .map((block) => ({ text: block.text })),
          });
      return {
        id: message.id,
        message: Message.toJSON(protocol),
        editable: message.source.kind === 'a2a',
      };
    };
    const nextStep: InboxSnapshot['nextStep'] = [];
    const nextTurn: InboxSnapshot['nextTurn'] = [];
    let count = 0;
    let bytes = 2;
    for (let index = offset; index < totalSize && count < limit; index++) {
      if (page !== undefined && count && bytes >= 1024 * 1024) break;
      const step = index < steps.length;
      const item = entry(step ? steps[index]! : turns[index - steps.length]!);
      if (page !== undefined) {
        const size = Buffer.byteLength(JSON.stringify(item)) + (count ? 1 : 0);
        // Keep each A2A Message intact, allowing one oversized item to make progress.
        if (count && bytes + size > 1024 * 1024) break;
        bytes += size;
      }
      (step ? nextStep : nextTurn).push(item);
      count++;
    }
    return {
      contextId,
      version,
      nextTurn,
      nextStep,
      totalSize,
      nextPageToken:
        offset + count < totalSize
          ? Buffer.from(JSON.stringify([contextId, version, offset + count])).toString('base64url')
          : '',
    };
  }

  private async editQueue(
    contextId: string,
    edit: (run: ContextRun) => Promise<void> | void,
    page?: InboxPageOptions,
  ): Promise<InboxSnapshot> {
    validateInboxPage(page);
    if (page?.pageToken)
      throw new RequestMalformedError('pageToken is only supported by inbox get.');
    const run = await this.context(contextId);
    const operation = run.admissionTail.then(async () => {
      if (this.stopping || this.bridge.isClearing(contextId))
        throw new RequestMalformedError('Inbox is unloading or clearing.');
      await edit(run);
      await this.flush(run.entry.handle.agent.session);
    });
    run.admissionTail = operation.catch(() => {});
    await operation;
    return this.get(contextId, page);
  }

  private queued(run: ContextRun, id: string) {
    const agent = run.entry.handle.agent;
    const target = agent.inbox.nextTurn.some((message) => message.id === id)
      ? 'next-turn'
      : 'next-step';
    const items = target === 'next-turn' ? agent.inbox.nextTurn : agent.inbox.nextStep;
    const index = items.findIndex((message) => message.id === id);
    const message = items[index];
    if (!message) throw new RequestMalformedError('Input is no longer pending.');
    return { agent, target, items, index, message } as const;
  }

  async update(
    contextId: string,
    id: string,
    message: Message,
    page?: InboxPageOptions,
  ): Promise<InboxSnapshot> {
    return this.editQueue(
      contextId,
      async (run) => {
        const queued = this.queued(run, id);
        const task = this.owner(run, queued.message);
        if (queued.message.source.kind !== 'a2a' || !task)
          throw new RequestMalformedError('Only task-attributed A2A input can be edited.');
        const original = this.protocolMessage(run, task, queued.message);
        if (
          message.messageId !== original.messageId ||
          message.taskId !== original.taskId ||
          message.contextId !== contextId ||
          message.role !== Role.ROLE_USER ||
          !message.parts.length ||
          message.parts.some((part) => !part.content)
        )
          throw new RequestMalformedError(
            'A user Message with unchanged messageId, taskId and contextId is required.',
          );
        const content = await this.content(message, contextId, task.controller.signal);
        if (
          this.stopping ||
          this.bridge.isClearing(contextId) ||
          this.queued(run, id).message !== queued.message
        )
          throw new RequestMalformedError('Input changed while editing.');
        await this.ctx.serial('a2a/before-followup', {
          agent: queued.agent,
          contextId,
          taskId: task.task.id,
          a2aMessage: message,
          dshMessageId: id,
          requestHeaders: task.headers.get(id),
          signal: task.controller.signal,
        });
        if (
          this.stopping ||
          this.bridge.isClearing(contextId) ||
          this.queued(run, id).message !== queued.message
        )
          throw new RequestMalformedError('Input changed while editing.');
        const replacement = {
          ...queued.message,
          content,
          source: {
            ...queued.message.source,
            message: JSON.stringify(Message.toJSON(message)),
          },
        };
        if (!queued.agent.inbox.replace(queued.message.id, replacement))
          throw new RequestMalformedError('Input has already been claimed.');
        task.task.history = task.task.history.map((item) =>
          item.messageId === original.messageId
            ? markInboxInputPending(structuredClone(message))
            : item,
        );
        await this.checkpointRun(task);
      },
      page,
    );
  }

  async move(
    contextId: string,
    id: string,
    index: number,
    page?: InboxPageOptions,
  ): Promise<InboxSnapshot> {
    return this.editQueue(contextId, (run) => this.reorder(this.queued(run, id), index), page);
  }

  private reorder(queued: ReturnType<NativeInbox['queued']>, index: number): void {
    if (!Number.isInteger(index) || index < 0 || index >= queued.items.length)
      throw new RequestMalformedError('index must address the same pending list.');
    if (index === queued.index) return;
    const start = Math.min(queued.index, index);
    const items = queued.items.slice(start, Math.max(queued.index, index) + 1);
    items.splice(queued.index - start, 1);
    items.splice(index - start, 0, queued.message);
    // One atomic native splice records only the affected interval.
    queued.agent.inbox.splice(queued.target, start, items.length, items);
  }

  private recordCanceledMessage(run: ContextRun, source: InboxSource): string {
    const messageId = Message.fromJSON(JSON.parse(source.message)).messageId;
    run.canceledMessages.add(messageId);
    return messageId;
  }

  private async removed(run: ContextRun, messages: UserMessage[]): Promise<void> {
    const removedIds = new Set<string>(messages.map((message) => message.id));
    for (const [messageId, entry] of run.unconfirmedAdmissions) {
      if (removedIds.has(entry.dshMessageId)) run.unconfirmedAdmissions.delete(messageId);
    }
    const removed = new Map<TaskRun, Set<string>>();
    for (const message of messages) {
      if (message.source.kind !== 'a2a') continue;
      const a2aMessageId = this.recordCanceledMessage(run, message.source);
      const task = this.owner(run, message);
      if (!task) continue;
      let ids = removed.get(task);
      if (!ids) {
        ids = new Set();
        removed.set(task, ids);
      }
      ids.add(a2aMessageId);
    }
    // One queue durability barrier precedes all terminal task publications.
    await this.flush(run.entry.handle.agent.session);
    const pending = new Set(this.pending(run).map((message) => this.owner(run, message)));
    const entries = removed.entries();
    const errors: unknown[] = [];
    await Promise.all(
      Array.from({ length: Math.min(4, removed.size) }, async () => {
        for (const [task, ids] of entries) {
          if (task.settled) continue;
          try {
            task.task.history = task.task.history.filter((message) => !ids.has(message.messageId));
            if (run.active !== task && !run.claimed.has(task) && !pending.has(task))
              await this.cancelTask(run, task, false);
            else await this.checkpointRun(task);
          } catch (error) {
            if (!errors.length) errors.push(error);
          }
        }
      }),
    );
    if (errors.length) throw errors[0];
  }

  async remove(contextId: string, id: string, page?: InboxPageOptions): Promise<InboxSnapshot> {
    return this.editQueue(
      contextId,
      async (run) => {
        const { agent, message } = this.queued(run, id);
        agent.inbox.remove(message.id);
        await this.removed(run, [message]);
      },
      page,
    );
  }

  async clearPending(contextId: string, page?: InboxPageOptions): Promise<InboxSnapshot> {
    return this.editQueue(
      contextId,
      async (run) => {
        const messages = this.pending(run);
        run.entry.handle.agent.inbox.clear();
        await this.removed(run, messages);
      },
      page,
    );
  }

  async wakeRecovered(
    contextId: string,
    expectedIds: ReadonlySet<string>,
    page?: InboxPageOptions,
  ): Promise<InboxSnapshot> {
    return this.editQueue(
      contextId,
      async () => {
        await this.wake(contextId, expectedIds);
      },
      page,
    );
  }

  async executePending(
    contextId: string,
    id?: string,
    page?: InboxPageOptions,
  ): Promise<InboxSnapshot> {
    return this.editQueue(
      contextId,
      async (run) => {
        if (id !== undefined) {
          const queued = this.queued(run, id);
          if (queued.target !== 'next-turn')
            throw new RequestMalformedError(
              'Execute selects next-turn input; use steer for next-step input.',
            );
          this.reorder(queued, 0);
        }
        await this.wake(contextId);
      },
      page,
    );
  }

  async enqueue(
    taskId: string,
    message: Message,
    options: { target?: InboxTarget; wakeup?: boolean } = {},
  ): Promise<void> {
    if (this.stopping) throw new Error('Native inbox is unloading.');
    if (!message.messageId) throw new Error('message.messageId is required.');
    for (const run of this.contexts.values()) {
      const task = run.tasks.get(taskId);
      if (!task || task.settled) continue;
      const admitted = { ...message, taskId, contextId: run.entry.sessionId };
      task.pendingRequests++;
      try {
        await this.admit(
          run,
          task,
          admitted,
          task.context,
          options.target ?? 'next-turn',
          options.wakeup !== false,
        );
      } finally {
        task.pendingRequests--;
        this.settle(run, task);
      }
      return;
    }
    throw new Error('Host input must address a live A2A task.');
  }

  // A non-canceled removal keeps an interrupted move distinguishable from explicit cancellation.
  private moveInput(agent: Agent, message: UserMessage, target: InboxTarget): void {
    const from = target === 'next-step' ? 'next-turn' : 'next-step';
    const items = from === 'next-turn' ? agent.inbox.nextTurn : agent.inbox.nextStep;
    const index = items.findIndex((item) => item.id === message.id);
    if (index < 0) throw new RequestMalformedError('Queued input has already been claimed.');
    agent.session.append('agent/inbox/spliced', {
      target: from,
      start: index,
      removedCount: 1,
      inserted: [],
    });
    agent.inbox.append(target, message);
  }

  async promote(contextId: string, messageId: string, taskId: string): Promise<void> {
    const run = await this.context(contextId);
    const operation = run.admissionTail.then(() => this.promoteInput(run, messageId, taskId));
    run.admissionTail = operation.catch(() => {});
    run.promotions.set(messageId, operation);
    const clear = () => {
      if (run.promotions.get(messageId) === operation) run.promotions.delete(messageId);
    };
    void operation.then(clear, clear);
    return operation;
  }

  private async promoteInput(run: ContextRun, messageId: string, taskId: string): Promise<void> {
    const agent = run.entry.handle.agent;
    const target = run.tasks.get(taskId);
    const message = agent.inbox.nextTurn.find((item) => item.id === messageId);
    if (message?.source.kind !== 'a2a')
      throw new RequestMalformedError('Queued input has already been claimed.');
    const source = run.tasks.get(message.source.taskId);
    if (!target || !source)
      throw new RequestMalformedError('Promotion requires live source and target tasks.');
    const valid = () =>
      !this.stopping &&
      !this.bridge.isClearing(run.entry.sessionId) &&
      !target.settled &&
      !target.controller.signal.aborted &&
      run.active === target &&
      source !== target &&
      !source.settled &&
      !source.controller.signal.aborted &&
      source.task.history.length === 1 &&
      !source.pendingRequests &&
      !run.claimed.has(source) &&
      agent.inbox.nextTurn.some((item) => item === message);
    if (!valid())
      throw new RequestMalformedError(
        'Promotion requires an unclaimed independent input and an active target.',
      );
    const original = Message.fromJSON(JSON.parse(message.source.message));
    original.taskId = taskId;
    original.referenceTaskIds = [...new Set([...original.referenceTaskIds, source.task.id])];
    const promotionId = randomUUID();
    const promoted: UserMessage = {
      ...message,
      source: {
        ...message.source,
        taskId,
        target: 'next-step',
        promotedFrom: source.task.id,
        promotionId,
        message: JSON.stringify(Message.toJSON(original)),
      },
    };
    target.pendingRequests++;
    try {
      await this.checkpointRun(target);
      if (!valid())
        throw new RequestMalformedError('Promotion raced input consumption or task settlement.');
      target.task.history = [...target.task.history, markInboxInputPending(original)];
      target.headers.set(message.id, source.headers.get(message.id));
      if (!agent.inbox.replace(message.id, promoted))
        throw new RequestMalformedError('Queued input has already been claimed.');
      this.moveInput(agent, promoted, 'next-step');
      try {
        await this.flush(agent.session);
      } catch (error) {
        // Until the session checkpoint succeeds, the independent task still owns this input.
        const rollback = {
          ...message,
          source: { ...message.source, promotedFrom: source.task.id },
        };
        run.rolledBack.add(promotionId);
        const live =
          this.contexts.get(run.entry.sessionId) === run &&
          !this.stopping &&
          !this.bridge.isClearing(run.entry.sessionId);
        if (live && !source.settled && !source.controller.signal.aborted) {
          if (this.pending(run).some((item) => item.id === message.id)) {
            agent.inbox.replace(message.id, rollback);
            this.moveInput(agent, rollback, 'next-turn');
          } else agent.inbox.append('next-turn', rollback);
        } else if (live) agent.inbox.remove(message.id);
        target.task.history = target.task.history.filter(
          (item) => item.messageId !== original.messageId,
        );
        target.headers.delete(message.id);
        try {
          if (live) await this.flush(agent.session);
        } catch (rollbackError) {
          console.error('[dsh-a2a] promotion rollback checkpoint failed:', rollbackError);
        }
        throw error;
      }
      if (
        this.stopping ||
        this.contexts.get(run.entry.sessionId) !== run ||
        this.bridge.isClearing(run.entry.sessionId)
      )
        throw new RequestMalformedError('Promotion was interrupted by context disposal.');
      source.controller.abort();
      try {
        await this.checkpointRun(target);
      } finally {
        await this.cancel(source.task.id);
      }
      this.observeInput('promoted', run, promoted);
    } finally {
      target.pendingRequests--;
      this.settle(run, target);
    }
  }

  async resume(contextId: string, taskId: string): Promise<string> {
    const context = new ServerCallContext();
    const run = await this.context(contextId, context);
    const operation = run.admissionTail.then(async () => {
      if (this.stopping || this.bridge.isClearing(contextId))
        throw new Error('Context is unavailable.');
      const previous = await this.store.load(taskId, context);
      if (!previous || previous.contextId !== contextId || !isTerminalTask(previous))
        throw new Error('Resume requires a terminal retained task.');
      const retained = retainedSnapshot(previous);
      if (typeof retained !== 'string') throw new Error('Task has no retained input to resume.');
      const inputs = JSON.parse(retained) as Array<{
        position: number;
        target: InboxTarget;
        message: UserMessage;
      }>;
      if (!inputs.length) throw new Error('Task has no retained input to resume.');
      const nativeIds = new Set(inputs.map((input) => input.message.id));
      const resumed = new Map<string, string>();
      const messages = [
        ...run.entry.handle.agent.session
          .snapshotEvents()
          .flatMap((event) => (event.type === 'user/message' ? [event.data] : [])),
        ...this.pending(run),
        ...[...run.tasks.values()].flatMap((task) => [...task.claimedInputs.values()]),
      ];
      for (const message of messages) {
        if (!nativeIds.has(message.id) || message.source.kind !== 'a2a') continue;
        const original = Message.fromJSON(JSON.parse(message.source.message));
        if (message.source.taskId !== taskId && original.referenceTaskIds.includes(taskId))
          resumed.set(message.id, message.source.taskId);
      }
      if (resumed.size) {
        const replacements = new Set(resumed.values());
        if (resumed.size !== nativeIds.size || replacements.size !== 1)
          throw new Error('Retained input has already been partially resumed.');
        const id = resumed.values().next().value!;
        await this.flush(run.entry.handle.agent.session);
        const owner = run.tasks.get(id);
        const replacement = owner?.task ?? (await this.store.load(id, context));
        if (!replacement) throw new Error('Resumed task is unavailable.');
        clearRetainedSnapshot(replacement);
        await this.checkpoint(replacement, context, owner);
        clearRetainedSnapshot(previous);
        await this.checkpoint(previous, context);
        for (const message of replacement.history) run.canceledMessages.delete(message.messageId);
        if (
          this.pending(run).some(
            (message) => message.source.kind === 'a2a' && message.source.taskId === id,
          )
        )
          await this.wake(contextId);
        return id;
      }
      const id = randomUUID();
      const replacement: Task = {
        ...previous,
        id,
        status: {
          state: TaskState.TASK_STATE_SUBMITTED,
          timestamp: new Date().toISOString(),
          message: undefined,
        },
        history: [],
        metadata: { ...previous.metadata },
      };
      clearRetainedSnapshot(replacement);
      const retainedInputs = inputs.map((input) => {
        if (input.message.source.kind !== 'a2a')
          throw new Error('Retained input has invalid task ownership.');
        const original = Message.fromJSON(JSON.parse(input.message.source.message));
        original.taskId = id;
        original.referenceTaskIds = [...new Set([...original.referenceTaskIds, taskId])];
        replacement.history.push(markInboxInputPending(original));
        return {
          ...input,
          message: {
            ...input.message,
            source: {
              ...input.message.source,
              taskId: id,
              message: JSON.stringify(Message.toJSON(original)),
            },
          },
        };
      });
      replacement.metadata![RETAINED_INPUTS] = JSON.stringify(retainedInputs);
      await this.checkpoint(replacement, context);
      for (const input of retainedInputs) {
        if (this.pending(run).some((pending) => pending.id === input.message.id))
          run.entry.handle.agent.inbox.remove(input.message.id);
        run.entry.handle.agent.send(input.message, input.target, false);
      }
      await this.restoreTask(run, replacement, context);
      // Consume the old snapshot only after its replacement input is durable.
      await this.flush(run.entry.handle.agent.session);
      clearRetainedSnapshot(replacement);
      await this.checkpoint(replacement, context);
      clearRetainedSnapshot(previous);
      await this.checkpoint(previous, context);
      for (const message of replacement.history) run.canceledMessages.delete(message.messageId);
      await this.wake(contextId);
      return id;
    });
    run.admissionTail = operation.then(
      () => {},
      () => {},
    );
    return operation;
  }

  /** Repair only an incomplete ownership move, never an ordinary DSH claim. */
  private async recoverPromotions(run: ContextRun, context: ServerCallContext): Promise<void> {
    const agent = run.entry.handle.agent;
    const transfers = new Map<
      string,
      { message: UserMessage & { source: InboxSource }; placed: boolean }
    >();
    for (const event of agent.session.snapshotEvents()) {
      if (event.type !== 'agent/inbox/spliced') continue;
      for (const message of event.data.inserted) {
        if (message.source.kind !== 'a2a' || !message.source.promotedFrom) continue;
        const previous = transfers.get(message.id);
        transfers.set(message.id, {
          message: message as UserMessage & { source: InboxSource },
          // A completed transfer stays complete after later public queue edits.
          placed:
            event.data.target === message.source.target ||
            !!(
              previous?.placed &&
              previous.message.source.taskId === message.source.taskId &&
              previous.message.source.promotionId === message.source.promotionId
            ),
        });
      }
    }
    for (const { message, placed } of transfers.values()) {
      if (!placed) {
        const queued = this.pending(run).find((item) => item.id === message.id);
        if (queued) this.moveInput(agent, message, message.source.target);
        else agent.inbox.append(message.source.target, message);
      }
      if (this.pending(run).some((item) => item.id === message.id)) {
        const recipient = await this.store.load(message.source.taskId, context);
        if (!recipient || recipient.contextId !== agent.session.id)
          throw new Error('Promoted A2A task is not accessible.');
        const original = Message.fromJSON(JSON.parse(message.source.message));
        if (!recipient.history.some((item) => item.messageId === original.messageId)) {
          recipient.history.push(markInboxInputPending(original));
          await this.checkpoint(recipient, context);
        }
      }
      if (message.source.promotedFrom === message.source.taskId) continue;
      const former = await this.store.load(message.source.promotedFrom!, context);
      if (!former || isTerminalTask(former)) continue;
      former.status = {
        state: TaskState.TASK_STATE_CANCELED,
        message: undefined,
        timestamp: new Date().toISOString(),
      };
      await this.flush(agent.session);
      await this.checkpoint(former, context);
    }
  }

  private async recoverRetained(run: ContextRun, context: ServerCallContext): Promise<void> {
    if (!this.retainPending) return;
    const agent = run.entry.handle.agent;
    const committed = this.committedMessageIds(run);
    const snapshots: Task[] = [];
    const inputs: Array<{ position: number; target: InboxTarget; message: UserMessage }> = [];
    let pageToken = '';
    do {
      const page = await this.store.list(
        {
          tenant: '',
          contextId: agent.session.id,
          pageSize: 100,
          pageToken,
          status: TaskState.TASK_STATE_UNSPECIFIED,
          statusTimestampAfter: undefined,
        },
        context,
      );
      for (const task of page.tasks) {
        const retained = retainedSnapshot(task);
        if (typeof retained !== 'string') continue;
        // Terminal snapshots belong to explicit resume(); do not consume their
        // retained metadata during ordinary context recovery.
        if (isTerminalTask(task)) continue;
        snapshots.push(task);
        for (const input of JSON.parse(retained) as typeof inputs) {
          const { message } = input;
          if (message.source.kind !== 'a2a' || message.source.taskId !== task.id)
            throw new Error('Retained input has invalid task ownership.');
          if (!committed.has(message.id)) inputs.push(input);
        }
      }
      pageToken = page.nextPageToken;
    } while (pageToken);
    const queuedAtOf = (input: (typeof inputs)[number]) =>
      input.message.source.kind === 'a2a' ? (input.message.source.queuedAt ?? 0) : 0;
    // Equal per-task positions must not inherit the store's timestamp ordering.
    const ordered = inputs.sort((a, b) => a.position - b.position || queuedAtOf(a) - queuedAtOf(b));
    const destinationIds: Record<InboxTarget, Set<UserMessage['id']>> = {
      'next-step': new Set(agent.inbox.nextStep.map((message) => message.id)),
      'next-turn': new Set(agent.inbox.nextTurn.map((message) => message.id)),
    };
    const existingIds = new Set([...destinationIds['next-step'], ...destinationIds['next-turn']]);
    type Candidate = (typeof inputs)[number];
    const byPosition = new Map<InboxTarget, Map<number, Candidate[]>>();
    for (const input of ordered) {
      const positions = byPosition.get(input.target) ?? new Map<number, Candidate[]>();
      const group = positions.get(input.position) ?? [];
      group.push(input);
      positions.set(input.position, group);
      byPosition.set(input.target, positions);
    }
    const nextInGroup = new Map<InboxTarget, Map<UserMessage['id'], Candidate | undefined>>();
    const nextPosition = new Map<InboxTarget, Map<number, number | undefined>>();
    for (const [target, positions] of byPosition) {
      nextInGroup.set(target, new Map());
      nextPosition.set(target, new Map());
      const orderedPositions = [...positions.keys()].sort((a, b) => a - b);
      for (const position of orderedPositions) {
        const group = positions.get(position)!;
        const stack: number[] = [];
        for (let index = 0; index < group.length; index++) {
          while (stack.length && queuedAtOf(group[stack.at(-1)!]) <= queuedAtOf(group[index]))
            stack.pop();
          if (stack.length)
            nextInGroup.get(target)!.set(group[index].message.id, group[stack.at(-1)!]);
          stack.push(index);
        }
      }
      for (let index = orderedPositions.length - 1; index >= 0; index--) {
        const position = orderedPositions[index];
        const next = orderedPositions[index + 1];
        nextPosition.get(target)!.set(position, next);
      }
    }
    const laterFor = (input: Candidate) => {
      let candidate = nextInGroup.get(input.target)?.get(input.message.id);
      while (candidate && !destinationIds[input.target].has(candidate.message.id))
        candidate = nextInGroup.get(input.target)?.get(candidate.message.id);
      if (candidate) return candidate;
      let position = nextPosition.get(input.target)?.get(input.position);
      const queuedAt = queuedAtOf(input);
      while (position !== undefined) {
        const candidate = byPosition
          .get(input.target)
          ?.get(position)
          ?.find(
            (item) =>
              queuedAtOf(item) > queuedAt && destinationIds[input.target].has(item.message.id),
          );
        if (candidate) return candidate;
        position = nextPosition.get(input.target)?.get(position);
      }
      return undefined;
    };
    this.assertLiveEntry(run);
    for (const input of ordered) {
      const { message, target } = input;
      if (message.source.kind !== 'a2a') continue;
      const destination = target === 'next-step' ? agent.inbox.nextStep : agent.inbox.nextTurn;
      if (existingIds.has(message.id)) {
        if (!destinationIds[target].has(message.id)) {
          this.moveInput(agent, message, target);
          const from = target === 'next-step' ? 'next-turn' : 'next-step';
          destinationIds[from].delete(message.id);
          destinationIds[target].add(message.id);
        }
        continue;
      }
      // Keep the recovered public order; only an interrupted earlier input is
      // inserted before the first retained message queued after it.
      const later = laterFor(input);
      const insertAt = later
        ? destination.findIndex((pending) => pending.id === later.message.id)
        : destination.length;
      agent.inbox.splice(target, Math.min(insertAt, destination.length), 0, [message]);
      existingIds.add(message.id);
      destinationIds[target].add(message.id);
    }
    if (!snapshots.length) return;
    await this.flush(agent.session);
    for (const task of snapshots) {
      this.assertLiveEntry(run);
      clearRetainedSnapshot(task);
      await this.checkpoint(task, context);
    }
  }

  private assertLiveEntry(run: ContextRun): void {
    if (!this.bridge.isInboxEntryLive(run.entry.sessionId, run.entry))
      throw new Error('Context was disposed during initialization.');
  }

  private context(contextId: string, context?: ServerCallContext): Promise<ContextRun> {
    if (this.stopping) return Promise.reject(new Error('Native inbox is unloading.'));
    const checkScope = (run: ContextRun) => {
      if (context && run.scope !== taskScopeKey(context))
        throw new Error('Context is already loaded in a different tenant or owner scope.');
      return run;
    };
    const existing = this.contexts.get(contextId);
    if (existing) return Promise.resolve(existing).then(checkScope);
    let creating = this.resolving.get(contextId);
    if (!creating) {
      creating = (async () => {
        const call = context ?? new ServerCallContext();
        const scope = taskScopeKey(call);
        const entry = await this.bridge.ensureInboxContext(contextId, scope);
        const run: ContextRun = {
          entry,
          scope,
          paused: false,
          history: new InboxHistory(),
          tasks: new Map(),
          restoring: new Map(),
          claimed: new Set(),
          admissions: new Set(),
          commits: new Set(),
          admissionTail: Promise.resolve(),
          promotions: new Map(),
          rolledBack: new Set(),
          unconfirmedAdmissions: new Map(),
          inFlightAdmissions: new Map(),
          canceledMessages: new Set(),
          retained: { 'next-step': [], 'next-turn': [] },
        };
        try {
          await this.recoverRetained(run, call);
          await this.recoverPromotions(run, call);
          const pendingByTask = new Map<string, { messages: UserMessage[]; ids: Set<string> }>();
          for (const message of this.pending(run)) {
            if (message.source.kind !== 'a2a') continue;
            let group = pendingByTask.get(message.source.taskId);
            if (!group) {
              group = { messages: [], ids: new Set() };
              pendingByTask.set(message.source.taskId, group);
            }
            group.messages.push(message);
            group.ids.add(Message.fromJSON(JSON.parse(message.source.message)).messageId);
          }
          const snapshots = new Map<string, Task>();
          for (const [taskId, group] of pendingByTask) {
            const snapshot = await this.store.load(taskId, call);
            if (!snapshot || snapshot.contextId !== contextId)
              throw new Error('Queued A2A task is not accessible.');
            if (isTerminalTask(snapshot)) {
              for (const message of group.messages) entry.handle.agent.inbox.remove(message.id);
            } else {
              snapshots.set(snapshot.id, snapshot);
            }
          }
          await this.flush(entry.handle.agent.session);
          this.assertLiveEntry(run);
          const events = entry.handle.agent.session.snapshotEvents();
          const committed = snapshots.size
            ? this.committedInputs(run, new Set(snapshots.keys()), events)
            : new Map<string, Message[]>();
          for (const event of events) run.history.record(event);
          run.canceledMessages = this.canceledMessageIds(events);
          for (const snapshot of snapshots.values()) {
            this.assertLiveEntry(run);
            await this.restoreTask(
              run,
              snapshot,
              call,
              committed.get(snapshot.id) ?? [],
              pendingByTask.get(snapshot.id)?.ids ?? new Set(),
            );
          }
          this.assertLiveEntry(run);
          run.retained = structuredClone({
            'next-step': [...entry.handle.agent.inbox.nextStep],
            'next-turn': [...entry.handle.agent.inbox.nextTurn],
          });
          this.contexts.set(contextId, run);
          this.observe('resolved', run);
          for (const message of this.pending(run)) this.observeInput('restored', run, message);
          return run;
        } catch (error) {
          for (const task of run.tasks.values()) {
            task.controller.abort();
            task.finish();
          }
          throw error;
        }
      })().finally(() => this.resolving.delete(contextId));
      this.resolving.set(contextId, creating);
    }
    return creating.then(checkScope);
  }

  private observe(
    phase: A2aInboxEvent['phase'],
    run: ContextRun,
    fields: Partial<A2aInboxEvent> = {},
  ): void {
    try {
      const pending =
        this.stopping && this.retainPending
          ? [...run.retained['next-step'], ...run.retained['next-turn']]
          : this.pending(run);
      void this.ctx
        .parallel('a2a/inbox', {
          phase,
          contextId: run.entry.sessionId,
          at: Date.now(),
          pending: pending.length,
          agentStatus: run.entry.handle.agent.status,
          taskIds: [
            ...new Set(
              [...run.tasks.values()]
                .filter((task) => !task.settled)
                .map((task) => task.task.id)
                .concat(
                  pending.flatMap((message) =>
                    message.source.kind === 'a2a' ? [message.source.taskId] : [],
                  ),
                ),
            ),
          ],
          ...fields,
        })
        .catch((error: unknown) => console.error('[dsh-a2a] inbox observer failed:', error));
    } catch (error) {
      console.error('[dsh-a2a] inbox observer failed:', error);
    }
  }

  private observeInput(
    phase: A2aInboxEvent['phase'],
    run: ContextRun,
    message: UserMessage,
    fields: Partial<A2aInboxEvent> = {},
  ): void {
    try {
      const task = this.owner(run, message);
      if (!task) return;
      const original = this.protocolMessage(run, task, message);
      const position = this.pending(run).findIndex((input) => input.id === message.id);
      this.observe(phase, run, {
        target: message.source.kind === 'a2a' ? message.source.target : 'next-turn',
        input: original.parts
          .flatMap((part) => (part.content?.$case === 'text' ? [part.content.value] : []))
          .join('\n'),
        position: position < 0 ? undefined : position + 1,
        taskId: task.task.id,
        messageId: original.messageId,
        referenceTaskIds: original.referenceTaskIds,
        nativeMessageId: message.id,
        queuedAt: message.source.kind === 'a2a' ? message.source.queuedAt : undefined,
        ...fields,
      });
    } catch (error) {
      console.error('[dsh-a2a] inbox observer failed:', error);
    }
  }

  private async flush(session: Session): Promise<void> {
    const run = this.contexts.get(session.id);
    if (run?.pendingRequeue) await run.pendingRequeue;
    // Core teardown closes handles concurrently; the service-wide barrier drains only live writers.
    if (this.stopping && this.persistence) return this.persistence.flush();
    const sessions = this.ctx.get('sessions');
    if (sessions) await sessions.flush(session);
    else await this.ctx.parallel('session/flush', session);
  }

  private checkpointRun(owner: TaskRun, task = owner.task) {
    return this.checkpoint(task, owner.context, owner);
  }

  private checkpoint(task: Task, context: ServerCallContext, owner?: TaskRun) {
    const prefixes = owner?.translator.committedPrefixes();
    return this.store.checkpoint
      ? this.store.checkpoint(task, context, prefixes)
      : this.store.save(prefixes ? sanitizeTask(task, prefixes) : task, context);
  }

  private pending(run: ContextRun) {
    return [...run.entry.handle.agent.inbox.nextStep, ...run.entry.handle.agent.inbox.nextTurn];
  }

  private wakeAgent(agent: Agent, preferred?: InboxTarget): void {
    if (typeof agent.wake === 'function') {
      agent.wake();
      return;
    }

    const candidates: InboxTarget[] =
      preferred === 'next-step' ? ['next-step', 'next-turn'] : ['next-turn', 'next-step'];
    const queueOf = (target: InboxTarget) =>
      target === 'next-turn' ? agent.inbox.nextTurn : agent.inbox.nextStep;
    // Prefer a queue whose tail is owned by A2A so we never touch another producer's input
    // when an A2A wake token is available.
    const target =
      candidates.find((candidate) => queueOf(candidate).at(-1)?.source.kind === 'a2a') ??
      candidates.find((candidate) => queueOf(candidate).length > 0);
    if (!target) return;
    const items = queueOf(target);
    const index = items.length - 1;
    const input = items[index];
    if (!input) return;
    // Agent.send is the public wake seam on DSH 0.3.x; record outcome:'canceled' directly
    // on the session splice so DSH neither records a synthetic claim in state.claim.pending
    // nor emits agent/inbox/discarded for an unrelated tail before reinserting it.
    agent.session.append('agent/inbox/spliced', {
      target,
      start: index,
      removedCount: 1,
      inserted: [],
      outcome: 'canceled',
    });
    try {
      agent.send(input, target, true);
    } catch (error) {
      const stillPending =
        agent.inbox.nextStep.some((item) => item.id === input.id) ||
        agent.inbox.nextTurn.some((item) => item.id === input.id);
      if (!stillPending) {
        agent.session.append('agent/inbox/spliced', {
          target,
          start: Math.min(index, queueOf(target).length),
          removedCount: 0,
          inserted: [input],
        });
      }
      throw error;
    }
  }

  private emitMessageAdmitted(
    run: ContextRun,
    taskId: string,
    a2aMessageId: string,
    dshMessageId: string,
    requestHeaders: unknown,
  ): void {
    void this.ctx
      .parallel('a2a/message-admitted', {
        contextId: run.entry.sessionId,
        taskId,
        a2aMessageId,
        dshMessageId,
        requestHeaders,
      })
      .catch((error: unknown) =>
        console.error('[dsh-a2a] message-admitted listener failed:', error),
      );
  }

  private async raceAbort<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
    let onAbort!: () => void;
    try {
      const value = await Promise.race([
        promise,
        new Promise<never>((_resolve, reject) => {
          onAbort = () => reject(signal.reason);
          signal.addEventListener('abort', onAbort, { once: true });
          if (signal.aborted) onAbort();
        }),
      ]);
      signal.throwIfAborted();
      return value;
    } finally {
      signal.removeEventListener('abort', onAbort);
    }
  }

  private async confirmAdmission(
    run: ContextRun,
    entry: UnconfirmedAdmission,
    accepted?: () => void,
  ): Promise<void> {
    if (entry.inFlight) {
      await entry.inFlight;
      return;
    }
    const verify = this.flush(run.entry.handle.agent.session).then(() => {
      run.unconfirmedAdmissions.delete(entry.a2aMessageId);
      if (run.canceledMessages.has(entry.a2aMessageId))
        throw new RequestMalformedError('Message was canceled and cannot be retried.');
      const task = run.tasks.get(entry.taskId);
      if (!task || task.settled || task.discardInput || run.discardInput) return;
      accepted?.();
      if (
        entry.wakeup &&
        !run.paused &&
        !this.stopping &&
        this.pending(run).some((pending) => pending.id === entry.dshMessageId)
      ) {
        try {
          this.wakeAgent(run.entry.handle.agent, entry.target);
        } catch (error) {
          run.unconfirmedAdmissions.set(entry.a2aMessageId, entry);
          throw error;
        }
      }
      this.emitMessageAdmitted(
        run,
        entry.taskId,
        entry.a2aMessageId,
        entry.dshMessageId,
        entry.headers,
      );
    });
    entry.inFlight = verify;
    try {
      await verify;
    } catch (error) {
      if (entry.inFlight === verify) entry.inFlight = undefined;
      throw error;
    }
  }

  /**
   * The task that already owns this client message ID in its context, so a
   * retry follows that task instead of creating a duplicate failed task.
   */
  async retriedTask(
    message: Message,
    context: ServerCallContext,
    onReserve?: (release: () => void) => void,
  ): Promise<string | undefined> {
    const initialTask =
      !message.contextId && message.taskId
        ? await this.store.load(message.taskId, context)
        : undefined;
    const contextId = message.contextId || initialTask?.contextId;
    if (!message.messageId || !contextId) return undefined;
    const run = await this.context(contextId, context);
    const isCanceledOwner = (taskId: string | undefined) => {
      const owned = taskId ? run.tasks.get(taskId) : undefined;
      return (
        run.canceledMessages.has(message.messageId) ||
        Boolean(owned?.discardInput) ||
        (!!taskId && run.history.retired.get(taskId) === TaskState.TASK_STATE_CANCELED) ||
        owned?.task.status?.state === TaskState.TASK_STATE_CANCELED
      );
    };
    const awaitInFlight = async (entry: InFlightAdmission): Promise<string | undefined> => {
      this.assertMatchingParts(entry.message, message);
      let resolvedTaskId: string | undefined;
      try {
        resolvedTaskId = await entry.done;
      } catch (error) {
        if (isCanceledOwner(entry.taskId))
          throw new RequestMalformedError('Message was canceled and cannot be retried.');
        throw error;
      }
      if (isCanceledOwner(resolvedTaskId ?? entry.taskId))
        throw new RequestMalformedError('Message was canceled and cannot be retried.');
      return resolvedTaskId;
    };
    let yielded = false;
    const inFlight = run.inFlightAdmissions.get(message.messageId);
    if (inFlight) {
      yielded = true;
      const resolved = await awaitInFlight(inFlight);
      if (resolved) return resolved;
    }
    const resolveTerminalOwner = async (taskId: string) => {
      yielded = true;
      const snapshot =
        initialTask && initialTask.id === taskId && isTerminalTask(initialTask)
          ? initialTask
          : await this.store.load(taskId, context);
      if (!snapshot || snapshot.contextId !== contextId) return undefined;
      const entry = snapshot.history.find((item) => item.messageId === message.messageId);
      if (!entry) return undefined;
      if (snapshot.status?.state === TaskState.TASK_STATE_CANCELED)
        throw new RequestMalformedError('Message was canceled and cannot be retried.');
      if (snapshot.status?.state === TaskState.TASK_STATE_FAILED)
        return { taskId: snapshot.id, message: entry };
      return undefined;
    };
    let owner = this.messageOwner(run, message.messageId);
    let resolvedFailed = false;
    const checkedSpliceTaskId = owner?.fromSplice ? owner.taskId : undefined;
    if (owner?.fromSplice) {
      owner = await resolveTerminalOwner(owner.taskId);
      resolvedFailed = Boolean(owner);
    }
    if (!owner && message.taskId && message.taskId !== checkedSpliceTaskId) {
      const skipFreshNonterminal =
        !checkedSpliceTaskId &&
        initialTask?.id === message.taskId &&
        !isTerminalTask(initialTask) &&
        !initialTask.history.some((item) => item.messageId === message.messageId);
      if (!skipFreshNonterminal) {
        owner = await resolveTerminalOwner(message.taskId);
        resolvedFailed = Boolean(owner);
      }
    }
    if (!owner) {
      const raced = run.inFlightAdmissions.get(message.messageId);
      if (raced) return awaitInFlight(raced);
      if (yielded) owner = this.localMessageOwner(run, message.messageId);
    }
    if (!resolvedFailed && isCanceledOwner(owner?.taskId))
      throw new RequestMalformedError('Message was canceled and cannot be retried.');
    if (!owner) {
      if (onReserve) {
        let resolveDone!: (value: Promise<string | undefined> | string | undefined) => void;
        let finalized = false;
        const entry: InFlightAdmission = {
          context,
          message,
          done: new Promise<string | undefined>((resolve) => {
            resolveDone = resolve;
          }),
          attach: (taskId, commit) => {
            if (finalized) return;
            finalized = true;
            entry.taskId = taskId;
            resolveDone(commit.then(() => taskId));
          },
          abort: () => {
            if (finalized) return;
            finalized = true;
            if (run.inFlightAdmissions.get(message.messageId) === entry)
              run.inFlightAdmissions.delete(message.messageId);
            resolveDone(undefined);
          },
        };
        run.inFlightAdmissions.set(message.messageId, entry);
        entry.done.catch(() => {});
        onReserve(() => entry.abort?.());
      }
      return undefined;
    }
    this.assertMatchingParts(owner.message, message);
    const unconfirmed = run.unconfirmedAdmissions.get(message.messageId);
    if (unconfirmed) await this.confirmAdmission(run, unconfirmed);
    return owner.taskId;
  }

  private assertMatchingParts(existing: Message, incoming: Message): void {
    const key = (item: Message) => JSON.stringify(item.parts.map((part) => Part.toJSON(part)));
    if (key(existing) !== key(incoming))
      throw new RequestMalformedError(
        'messageId is already used by a different message in this context.',
      );
  }

  private localMessageOwner(
    run: ContextRun,
    messageId: string,
  ): { taskId: string; message: Message } | undefined {
    for (const owned of run.tasks.values()) {
      const message = owned.task.history.find((item) => item.messageId === messageId);
      if (message) return { taskId: owned.task.id, message };
    }
    // A local task can retire while the retry is awaiting an earlier store read.
    const historical = run.history.owner(messageId);
    return historical && !historical.fromSplice && run.history.retired.has(historical.taskId)
      ? { taskId: historical.taskId, message: historical.message }
      : undefined;
  }

  private messageOwner(
    run: ContextRun,
    messageId: string,
  ): { taskId: string; message: Message; fromSplice?: boolean } | undefined {
    const live = this.localMessageOwner(run, messageId);
    if (live) return live;
    const encoded = JSON.stringify(messageId);
    for (const item of this.pending(run)) {
      const source = item.source;
      if (source.kind !== 'a2a' || !source.message.includes(encoded)) continue;
      const message = Message.fromJSON(JSON.parse(source.message));
      if (message.messageId === messageId) return { taskId: source.taskId, message };
    }
    return run.history.owner(messageId);
  }

  private retire(run: ContextRun, task: TaskRun) {
    if (
      !task.settled ||
      !task.delivered ||
      task.pendingRequests ||
      run.tasks.get(task.task.id) !== task
    )
      return;
    // Request handlers retain their own bus until completion. Only release our lookup
    // after terminal persistence, local publication and all preadmitted sends.
    run.history.retire(task.task, task.delivered);
    run.tasks.delete(task.task.id);
    if (run.goalOwner?.task === task) run.goalOwner = undefined;
  }

  private task(task: Task, bus: ExecutionEventBus, context: ServerCallContext): TaskRun {
    let complete!: () => void;
    let finished = false;
    const selectedAt = new Map<string, number>();
    const deferredSelected = new Map<string, { selectedAt: number; turn?: number }>();
    const done = new Promise<void>((resolve) => {
      complete = resolve;
    });
    const finish = () => {
      if (finished) return;
      finished = true;
      const phase = this.outcome(task);
      const run = this.contexts.get(task.contextId);
      if (phase && run) this.observe(phase, run, { taskId: task.id });
      selectedAt.clear();
      deferredSelected.clear();
      complete();
    };
    return {
      task,
      translator: new SessionTranslator(task.id, task.contextId),
      bus,
      done,
      finish,
      settled: false,
      headers: new Map(),
      selectedAt,
      deferredSelected,
      claimedInputs: new Map(),
      controller: new AbortController(),
      pendingRequests: 0,
      context: new ServerCallContext({ tenant: context.tenant, user: context.user }),
    };
  }

  private controls(message: Message): { target: InboxTarget; wakeup: boolean } {
    const value = message.metadata?.[INBOX_EXTENSION];
    if (value === undefined) return { target: 'next-turn', wakeup: true };
    if (
      !value ||
      typeof value !== 'object' ||
      Array.isArray(value) ||
      Object.keys(value).some((key) => key !== 'target' && key !== 'wakeup')
    )
      throw new Error('Invalid inbox controls.');
    if (value.target !== undefined && value.target !== 'next-step' && value.target !== 'next-turn')
      throw new Error('Invalid inbox target.');
    if (value.wakeup !== undefined && typeof value.wakeup !== 'boolean')
      throw new Error('Invalid inbox wakeup.');
    return {
      target: value.target === 'next-step' ? 'next-step' : 'next-turn',
      wakeup: value.wakeup !== false,
    };
  }

  /** Reject follow-up admission at the request boundary, without terminating accepted work. */
  async beforeMessage(
    message: Message,
    context: ServerCallContext,
  ): Promise<undefined | (() => void)> {
    if (!message.messageId) throw new Error('message.messageId is required.');
    const controls = this.controls(message);
    if (!message.taskId) {
      if (controls.target === 'next-step') throw new Error('Steering must address an active task.');
      return;
    }
    const snapshot = await this.store.load(message.taskId, context);
    if (
      !snapshot ||
      (message.contextId && snapshot.contextId !== message.contextId) ||
      isTerminalTask(snapshot)
    )
      return;
    const run = await this.context(snapshot.contextId, context);
    if (run.history.retired.has(snapshot.id)) return;
    let task = run.tasks.get(snapshot.id);
    if (!task) task = await this.restoreTask(run, snapshot, context);
    task.pendingRequests++;
    try {
      await this.admit(run, task, message, context, controls.target, controls.wakeup);
    } catch (error) {
      task.pendingRequests--;
      this.settle(run, task);
      throw error;
    }
    let admitted = this.preadmitted.get(context);
    if (!admitted) {
      admitted = new Set();
      this.preadmitted.set(context, admitted);
    }
    admitted.add(message.messageId);
    return () => {
      if (!admitted.delete(message.messageId)) return;
      task.pendingRequests--;
      this.settle(run, task);
    };
  }

  /** Reattach a cold task before the SDK decides whether cancellation has a live executor. */
  async beforeTask(taskId: string, context: ServerCallContext): Promise<void> {
    const snapshot = await this.store.load(taskId, context);
    if (!snapshot || isTerminalTask(snapshot)) return;
    const run = await this.context(snapshot.contextId, context);
    if (run.history.retired.has(taskId)) return;
    const task = run.tasks.get(taskId) ?? (await this.restoreTask(run, snapshot, context));
    if (task.settled) {
      await task.done;
      await this.checkpointRun(task, structuredClone(task.task));
    }
  }

  private outcome(task: Task): 'completed' | 'failed' | 'canceled' | undefined {
    if (task.status?.state === TaskState.TASK_STATE_COMPLETED) return 'completed';
    if (task.status?.state === TaskState.TASK_STATE_CANCELED) return 'canceled';
    if (
      task.status?.state === TaskState.TASK_STATE_FAILED ||
      task.status?.state === TaskState.TASK_STATE_REJECTED
    )
      return 'failed';
  }

  private async admit(
    run: ContextRun,
    task: TaskRun,
    a2aMessage: Message,
    context: ServerCallContext,
    target: InboxTarget,
    wakeup: boolean,
    accepted?: () => void,
  ) {
    if (run.paused) throw new Error('Inbox is paused.');
    if (run.canceledMessages.has(a2aMessage.messageId))
      throw new Error('Message was canceled and cannot be retried.');
    if (target === 'next-step' && run.active !== task)
      throw new Error('Steering must address an active task.');
    const duplicate = () => Boolean(this.localMessageOwner(run, a2aMessage.messageId));
    const existingInFlight = run.inFlightAdmissions.get(a2aMessage.messageId);
    const ownedReservation =
      existingInFlight?.attach && existingInFlight.context === context
        ? existingInFlight
        : undefined;
    const conflict =
      this.localMessageOwner(run, a2aMessage.messageId) ??
      (ownedReservation ? undefined : existingInFlight);
    if (conflict) {
      this.assertMatchingParts(conflict.message, a2aMessage);
      throw new Error('This message is already queued.');
    }
    const abort = new AbortController();
    run.admissions.add(abort);
    const onTaskAbort = () => abort.abort();
    task.controller.signal.addEventListener('abort', onTaskAbort, { once: true });
    if (task.controller.signal.aborted) abort.abort();
    const headers = context.state.get(STATE_HEADERS_KEY);
    const coordinator = this.ctx.get('a2aAdmission') as A2aAdmissionCoordinator | undefined;
    const unavailable = () =>
      abort.signal.aborted ||
      this.stopping ||
      this.bridge.isClearing(run.entry.sessionId) ||
      task.settled;
    const unavailableError = new Error('Context or task is unavailable.');
    const assertAvailable = () => {
      if (!unavailable()) return;
      abort.signal.throwIfAborted();
      throw unavailableError;
    };
    let committed = false;
    let releaseFailed = false;
    const work = run.admissionTail.then(async () => {
      assertAvailable();
      const execute = async () => {
        assertAvailable();
        const content = await this.content(a2aMessage, run.entry.sessionId, abort.signal);
        abort.signal.throwIfAborted();
        const message = createUserMessage({
          content,
          source: {
            kind: 'a2a',
            taskId: task.task.id,
            message: JSON.stringify(Message.toJSON(a2aMessage)),
            target,
            queuedAt: Date.now(),
          },
        });
        await this.ctx.serial('a2a/before-followup', {
          agent: run.entry.handle.agent,
          contextId: run.entry.sessionId,
          taskId: task.task.id,
          a2aMessage,
          dshMessageId: message.id,
          requestHeaders: headers,
          signal: abort.signal,
        });
        assertAvailable();
        if (duplicate()) throw new Error('This message is already queued.');
        let reservation: A2aAdmissionReservation | undefined;
        let reserved = false;
        let released = false;
        const releaseReservation = async () => {
          if (!reserved || released || !reservation || !coordinator?.release) return;
          released = true;
          try {
            await coordinator.release(reservation);
          } catch (error) {
            releaseFailed = true;
            if (this.stopping) this.releaseFailures.push(error);
            console.error('[dsh-a2a] admission reservation release failed:', error);
            throw error;
          }
        };
        let finishReservation: (() => void) | undefined;
        if (coordinator?.reserve) {
          reservation = {
            session: run.entry.handle.agent.session,
            sessionId: run.entry.sessionId,
            taskId: task.task.id,
            messageId: a2aMessage.messageId,
            dshMessageId: message.id,
          };
          const lifecycle = new Promise<void>((resolve) => {
            finishReservation = resolve;
          });
          this.pendingReservations.add(lifecycle);
          void lifecycle.finally(() => this.pendingReservations.delete(lifecycle));
          try {
            reserved =
              (await coordinator.reserve({ ...reservation, signal: abort.signal })) === true;
            if (unavailable()) {
              await releaseReservation();
              assertAvailable();
            }
          } catch (error) {
            finishReservation?.();
            throw error;
          }
        }
        const refreshHistory = async () => {
          // The model can finish a retry before the SDK has applied its retraction.
          // Never pair the new reply's committed lengths with the old draft.
          for (;;) {
            const seq = task.lastDiscardSeq;
            if (task.task.history.length) {
              flushStreamUpdates(task.bus);
              if (seq !== undefined)
                await this.server?.drainCorrections(task.task.id, abort.signal);
              await this.store.drainWrites?.(task.task.id, abort.signal);
            }
            const saved = await this.store.load(task.task.id, context);
            if (seq !== task.lastDiscardSeq) continue;
            // Install the history synchronously so a retry in the next microtask can correct it.
            if (saved && !unavailable()) task.task.history = saved.history;
            return seq;
          }
        };
        let lastDiscardSeq: TaskRun['lastDiscardSeq'];
        let acceptedHistory: Message[];
        try {
          lastDiscardSeq = await refreshHistory();
          if (unavailable()) {
            await releaseReservation();
            assertAvailable();
          }
          const history = task.task.history;
          acceptedHistory = history.some((item) => item.messageId === a2aMessage.messageId)
            ? history
            : [...history, markInboxInputPending(a2aMessage)];
        } catch (error) {
          await releaseReservation();
          throw error;
        } finally {
          finishReservation?.();
        }
        committed = true;
        task.admittingHistory = acceptedHistory;
        try {
          await this.checkpoint({ ...task.task, history: acceptedHistory }, context, task);
        } finally {
          task.admittingHistory = undefined;
        }
        // The durable checkpoint is the admission commit point. A later abort may
        // reject the caller, but must not strand history without its native input.
        task.task.history = acceptedHistory;
        task.headers.set(message.id, headers);
        if (this.stopping && run.entry.borrowed) {
          if (this.retainPending && !task.discardInput && !run.discardInput)
            run.retained[target].push(structuredClone(message));
          return;
        }
        // Enqueue without waking an idle driver before durability completes so
        // fast turn completion cannot mask a failing flush or precede submitted ACK.
        // Even if send throws before its first splice, retries must still find the saved admission.
        run.history.remember(message.source, false, a2aMessage.messageId);
        run.entry.handle.agent.send(message, target, false);
        // Explicit discard markers survive cancel/clear state resets. Disposal
        // and retain-pending shutdown deliberately leave them unset.
        if (task.discardInput || run.discardInput) {
          if (task.discardInput) run.canceledMessages.add(a2aMessage.messageId);
          run.entry.handle.agent.inbox.remove(message.id);
          await this.flush(run.entry.handle.agent.session);
          return;
        }
        this.observeInput('admitted', run, message);
        const unconfirmed: UnconfirmedAdmission = {
          taskId: task.task.id,
          a2aMessageId: a2aMessage.messageId,
          dshMessageId: message.id,
          target,
          wakeup,
          headers,
        };
        run.unconfirmedAdmissions.set(a2aMessage.messageId, unconfirmed);
        await this.confirmAdmission(run, unconfirmed, accepted);
        // A retry can finish while either store is flushing. Don't publish
        // the pre-retry history over the SDK's replacement answer.
        if (lastDiscardSeq !== task.lastDiscardSeq && !task.settled) await refreshHistory();
      };
      if (coordinator?.coordinate) {
        return coordinator.coordinate(
          {
            sessionId: run.entry.sessionId,
            protocol: 'a2a',
            messageId: a2aMessage.messageId,
            taskId: task.task.id,
            signal: abort.signal,
          },
          execute,
        );
      }
      return execute();
    });
    let onAbort!: () => void;
    const admitted = Promise.race([
      work,
      new Promise<never>((_resolve, reject) => {
        onAbort = () => reject(new Error('Inbox admission interrupted.'));
        abort.signal.addEventListener('abort', onAbort, { once: true });
        if (abort.signal.aborted) onAbort();
      }),
    ]);
    // Admission order follows the abortable wait, but shutdown separately drains
    // every full commit so an interrupted caller cannot strand durable input.
    // Clean pre-checkpoint aborts initiated by shutdown are expected, not failures.
    const commit = work.catch((error: unknown) => {
      if (
        !committed &&
        !releaseFailed &&
        this.stopping &&
        (error === unavailableError || (abort.signal.aborted && error === abort.signal.reason))
      )
        return;
      throw error;
    });
    run.commits.add(commit);
    let inFlight: InFlightAdmission | undefined;
    if (ownedReservation?.attach) {
      inFlight = ownedReservation;
      ownedReservation.attach(task.task.id, commit);
      ownedReservation.attach = undefined;
    } else if (!run.inFlightAdmissions.has(a2aMessage.messageId)) {
      inFlight = {
        taskId: task.task.id,
        context,
        message: a2aMessage,
        done: commit.then(() => task.task.id),
      };
      inFlight.done.catch(() => {});
      run.inFlightAdmissions.set(a2aMessage.messageId, inFlight);
    }
    void commit
      .finally(() => {
        run.commits.delete(commit);
        if (inFlight && run.inFlightAdmissions.get(a2aMessage.messageId) === inFlight)
          run.inFlightAdmissions.delete(a2aMessage.messageId);
      })
      .catch(() => {});
    run.admissionTail = admitted.catch(() => {});
    try {
      await admitted;
    } finally {
      abort.signal.removeEventListener('abort', onAbort);
      run.admissions.delete(abort);
      task.controller.signal.removeEventListener('abort', onTaskAbort);
    }
  }

  async execute(request: RequestContext, bus: ExecutionEventBus): Promise<void> {
    const { userMessage, taskId, contextId, context } = request;
    let run: ContextRun | undefined;
    let task: TaskRun | undefined;
    let ownsTask = false;
    let durablyAdmitted = false;
    const snapshotTask = () => {
      if (!task) return;
      if (task.bus !== bus) flushStreamUpdates(task.bus);
      bus.publish(AgentEvent.task(structuredClone(task.task)));
    };
    try {
      const controls = this.controls(userMessage);
      run = await this.context(contextId, context);
      task = run.tasks.get(taskId);
      if (!task) {
        task = this.task(
          {
            id: taskId,
            contextId,
            status: {
              state: TaskState.TASK_STATE_SUBMITTED,
              timestamp: new Date().toISOString(),
              message: undefined,
            },
            history: [],
            artifacts: [],
            metadata: undefined,
          },
          bus,
          context,
        );
        run.tasks.set(taskId, task);
        ownsTask = true;
      }
      const preadmitted = this.preadmitted.get(context)?.delete(userMessage.messageId);
      durablyAdmitted = Boolean(preadmitted);
      if (!preadmitted)
        await this.admit(run, task, userMessage, context, controls.target, controls.wakeup, () => {
          durablyAdmitted = true;
          snapshotTask();
        });
      else {
        task.pendingRequests--;
        snapshotTask();
      }
      this.settle(run, task);
      await task.done;
      if (task.bus !== bus && task.final) bus.publish(task.final);
    } catch (error) {
      if (this.stopping && this.retainPending) return;
      if (task?.cancellation) {
        await task.done;
        if (task.bus !== bus && task.final) bus.publish(task.final);
        return;
      }
      if (task?.settled && task.task.status?.state === TaskState.TASK_STATE_CANCELED) {
        if (task.bus !== bus && task.final) bus.publish(task.final);
        return;
      }
      if (durablyAdmitted && task?.settled) return;
      if (durablyAdmitted && task && !ownsTask) {
        snapshotTask();
        return;
      }
      const pending = run?.unconfirmedAdmissions.get(userMessage.messageId);
      if (durablyAdmitted && task && run && pending) {
        try {
          await this.confirmAdmission(run, pending);
          this.settle(run, task);
          await task.done;
        } catch (retryError) {
          console.error('[dsh-a2a] bounded wake recovery failed:', retryError);
          if (this.server && task.bus === bus) {
            const detachedBus = coalesceStreamUpdates(
              this.server.restoreTask(structuredClone(task.task), task.context),
              this.streamUpdateIntervalMs,
            );
            task.bus = detachedBus;
            void task.done.finally(() => detachedBus.finished());
          }
        }
        return;
      }
      const text = error instanceof Error ? error.message : String(error);
      const snapshot: Task = {
        id: taskId,
        contextId,
        status: {
          state: TaskState.TASK_STATE_FAILED,
          message: agentTextMessage(taskId, contextId, text),
          timestamp: new Date().toISOString(),
        },
        history: task?.task.history ?? [],
        artifacts: [],
        metadata: undefined,
      };
      bus.publish(AgentEvent.task(snapshot));
      if (task && !task.settled) {
        this.fail(task, contextId, error);
        await task.done;
      } else bus.publish(terminalStatusUpdate(taskId, contextId, 'failed', text));
    } finally {
      bus.finished();
    }
  }

  private committedInputs(
    run: ContextRun,
    taskIds: ReadonlySet<string>,
    events = run.entry.handle.agent.session.snapshotEvents(),
  ): Map<string, Message[]> {
    const inputs = new Map<string, Message[]>();
    for (const event of events) {
      if (event.type !== 'user/message' || event.data.source.kind !== 'a2a') continue;
      const source = event.data.source;
      if (!taskIds.has(source.taskId)) continue;
      const messages = inputs.get(source.taskId) ?? [];
      messages.push(Message.fromJSON(JSON.parse(source.message)));
      inputs.set(source.taskId, messages);
    }
    return inputs;
  }

  private canceledMessageIds(events: readonly SessionEvent[]): Set<string> {
    const lists: Record<InboxTarget, UserMessage[]> = { 'next-step': [], 'next-turn': [] };
    const canceled = new Set<string>();
    for (const event of events) {
      if (event.type !== 'agent/inbox/spliced') continue;
      const { target, start, removedCount = 0, inserted, outcome } = event.data;
      const removed = lists[target].splice(start, removedCount, ...inserted);
      if (outcome === 'canceled') {
        for (const item of removed) {
          if (item.source.kind !== 'a2a') continue;
          canceled.add(Message.fromJSON(JSON.parse(item.source.message)).messageId);
        }
      }
      if (!canceled.size) continue;
      for (const item of inserted) {
        if (item.source.kind !== 'a2a') continue;
        canceled.delete(Message.fromJSON(JSON.parse(item.source.message)).messageId);
      }
    }
    return canceled;
  }

  private restoreTask(
    run: ContextRun,
    snapshot: Task,
    context: ServerCallContext,
    committed?: Message[],
    pendingIds?: ReadonlySet<string>,
  ): Promise<TaskRun> {
    const existing = run.tasks.get(snapshot.id);
    if (existing) return Promise.resolve(existing);
    const inFlight = run.restoring.get(snapshot.id);
    if (inFlight) return inFlight;
    const restoring = (async () => {
      const committedMessages =
        committed ?? this.committedInputs(run, new Set([snapshot.id])).get(snapshot.id) ?? [];
      for (const message of committedMessages) commitInboxInput(snapshot.history, message);
      let taskPendingIds = pendingIds;
      if (!taskPendingIds) {
        const localPending = new Set<string>();
        for (const item of this.pending(run)) {
          if (item.source.kind === 'a2a' && item.source.taskId === snapshot.id) {
            localPending.add(Message.fromJSON(JSON.parse(item.source.message)).messageId);
          }
        }
        taskPendingIds = localPending;
      }
      const before = snapshot.history.length;
      snapshot.history = snapshot.history.filter(
        (item) => !isInboxInputPending(item) || taskPendingIds.has(item.messageId),
      );
      if (snapshot.history.length !== before) {
        await this.checkpoint(structuredClone(snapshot), context);
      }
      this.assertLiveEntry(run);

      const raced = run.tasks.get(snapshot.id);
      if (raced) return raced;
      if (!this.server) throw new Error('A2A task recovery requires the running server.');
      const bus = coalesceStreamUpdates(
        this.server.restoreTask(snapshot, context),
        this.streamUpdateIntervalMs,
      );
      const restored = this.task(snapshot, bus, context);
      run.tasks.set(snapshot.id, restored);
      void restored.done.finally(() => bus.finished());
      bus.publish(AgentEvent.task(snapshot));
      if (snapshot.status?.state !== TaskState.TASK_STATE_INPUT_REQUIRED && !taskPendingIds.size)
        this.fail(
          restored,
          snapshot.contextId,
          new Error('Task execution was interrupted; DSH has no pending input to resume.'),
        );
      return restored;
    })().finally(() => {
      if (run.restoring.get(snapshot.id) === restoring) run.restoring.delete(snapshot.id);
    });
    run.restoring.set(snapshot.id, restoring);
    return restoring;
  }

  private select(run: ContextRun, task: TaskRun) {
    run.active = task;
    this.bridge.bindInboxTask(
      run.entry,
      task.task.id,
      task.translator,
      task.bus,
      task.done,
      task.controller,
    );
    if (run.turnStart) {
      this.publish(task, run.turnStart);
      run.turnStart = undefined;
    }
  }

  private protocolMessage(run: ContextRun, task: TaskRun, message: UserMessage): Message {
    if (message.source.kind === 'a2a') return Message.fromJSON(JSON.parse(message.source.message));
    return Message.fromJSON({
      messageId: message.id,
      taskId: task.task.id,
      contextId: run.entry.sessionId,
      role: 'ROLE_USER',
      parts: message.content
        .filter((block) => block.type === 'text')
        .map((block) => ({ text: block.text })),
    });
  }

  private owner(run: ContextRun, message: UserMessage): TaskRun | undefined {
    if (message.source.kind === 'a2a') return run.tasks.get(message.source.taskId);
    if (message.source.kind !== 'goal' || message.source.round <= 0) return;
    const goal = this.ctx.get('goals')?.get(run.entry.handle.agent);
    if (
      run.goalOwner &&
      goal &&
      run.goalOwner.goalId === message.source.goalId &&
      goal.id === message.source.goalId &&
      goal.revision === message.source.revision &&
      goal.phase === 'active' &&
      goal.activation === 'armed'
    )
      return run.goalOwner.task;
  }

  private async prepare(detail: {
    agent: Agent;
    messages: UserMessage[];
    signal: AbortSignal;
    turn?: number;
    step?: number;
  }) {
    const run = this.contexts.get(detail.agent.session.id);
    if (!run) return;
    if (run.paused) throw new Error('Inbox is paused.');
    if (this.stopping) throw new Error('Inbox is unloading.');
    for (let index = detail.messages.length - 1; index >= 0; index--) {
      const message = detail.messages[index]!;
      if (message.source.kind !== 'a2a' || !message.source.promotionId) continue;
      const promotion = run.promotions.get(message.id);
      if (promotion)
        await this.raceAbort(
          promotion.catch(() => {}),
          detail.signal,
        );
      if (run.rolledBack.delete(message.source.promotionId)) detail.messages.splice(index, 1);
    }
    // Restarted steering and an ordinary queued turn may be claimed together by the core.
    // Requeue other owners before committing any user message, keeping task lifecycles separate.
    const owner = detail.messages.find((message) => message.source.kind === 'a2a');
    if (owner?.source.kind === 'a2a') {
      const taskId = owner.source.taskId;
      for (let index = detail.messages.length - 1; index >= 0; index--) {
        const message = detail.messages[index]!;
        if (message.source.kind !== 'a2a' || message.source.taskId === taskId) continue;
        detail.messages.splice(index, 1);
        const task = run.tasks.get(message.source.taskId);
        if (task) {
          run.claimed.delete(task);
          task.deferredSelected.delete(message.id);
        }
        if (task && !task.settled && !task.discardInput && !run.discardInput) {
          // Keep the claimed record until prepend succeeds so a failed split stays recoverable.
          task.claimedInputs.set(message.id, message);
          try {
            detail.agent.inbox.prepend('next-turn', message);
          } catch (error) {
            run.requeueOnTurnEnd = true;
            throw error;
          }
        }
        task?.claimedInputs.delete(message.id);
      }
    }
    for (const message of detail.messages) {
      const task = this.owner(run, message);
      if (task) task.claimedInputs.set(message.id, message);
    }
    for (const message of detail.messages) {
      const task = this.owner(run, message);
      if (!task && message.source.kind !== 'a2a') continue;
      if (!task || task.settled)
        throw new Error('Queued input has no live A2A task; restore it before waking.');
      if (run.active && run.active !== task)
        throw new Error('A model step cannot consume inputs from different A2A tasks.');
      const a2aMessage = this.protocolMessage(run, task, message);
      if (message.source.kind === 'a2a' && run.unconfirmedAdmissions.size) {
        const unconfirmed = run.unconfirmedAdmissions.get(a2aMessage.messageId);
        if (unconfirmed) {
          await this.raceAbort(this.confirmAdmission(run, unconfirmed), detail.signal);
          if (
            task.settled ||
            task.discardInput ||
            run.discardInput ||
            run.canceledMessages.has(a2aMessage.messageId)
          )
            throw new Error('Queued input was canceled before preparation.');
        }
      }
      this.select(run, task);
      const deferred = task.deferredSelected.get(message.id);
      if (deferred) {
        task.deferredSelected.delete(message.id);
        this.observeInput('selected', run, message, deferred);
      }
      const selectedAt = deferred?.selectedAt ?? task.selectedAt.get(message.id) ?? Date.now();
      const timing = { selectedAt, turn: detail.turn, step: detail.step };
      try {
        await this.flush(detail.agent.session);
        await this.ctx.serial('a2a/before-step', {
          agent: detail.agent,
          contextId: detail.agent.session.id,
          taskId: task.task.id,
          a2aMessage,
          dshMessageId: message.id,
          requestHeaders: task.headers.get(message.id),
          signal: detail.signal,
        });
        detail.signal.throwIfAborted();
      } catch (error) {
        this.observeInput(
          detail.signal.aborted ? 'prepare-aborted' : 'prepare-failed',
          run,
          message,
          timing,
        );
        throw error;
      }
      this.observeInput('prepared', run, message, timing);
    }
  }

  private publish(task: TaskRun, event: SessionEvent) {
    for (const output of task.translator.handle(event)) {
      if (output.kind === 'statusUpdate' && output.data.status) {
        const { status } = output.data;
        if (event.type === 'assistant/attempt' && status.message) {
          // Cancellation and shutdown reuse these snapshots. Never replay a
          // correction as the current status after the retry starts streaming.
          task.lastDiscardSeq = event.seq;
          discardAttempt(task.task.history, status.message);
          if (task.admittingHistory) discardAttempt(task.admittingHistory, status.message);
        } else task.task.status = status;
      }
      task.bus.publish(output);
    }
  }

  onSessionEvent(session: Session, event: SessionEvent): boolean {
    const run = this.contexts.get(session.id);
    if (!run) return false;
    run.history.record(event);
    if (event.type === 'turn/start') {
      run.claimed.clear();
      run.pendingWakeIds = undefined;
      run.turnStart = event;
      return true;
    }
    const task = run.active;
    if (event.type === 'turn/end' && run.paused) {
      // Paused turns must never discard retained input, including a driver
      // started accidentally before wake(). Defer requeue until publication exits.
      this.scheduleRequeue(run);
      return true;
    }
    if (event.type === 'turn/end') {
      const canceledOwner =
        event.data.reason.kind === 'aborted' &&
        Boolean(task?.discardInput || task?.task.status?.state === TaskState.TASK_STATE_CANCELED);
      for (const owner of run.claimed) {
        if (canceledOwner && owner !== task && !owner.settled) continue;
        owner.claimedInputs.clear();
        if (
          !canceledOwner &&
          !this.stopping &&
          ['error', 'blocked', 'aborted'].includes(event.data.reason.kind) &&
          owner !== task &&
          !owner.settled
        )
          this.fail(
            owner,
            session.id,
            new Error('Selected input was interrupted before its task step.'),
          );
      }
      run.claimed.clear();
      const needsRequeue = canceledOwner || Boolean(run.requeueOnTurnEnd);
      run.requeueOnTurnEnd = false;
      if (needsRequeue) this.scheduleRequeue(run);
    }
    if (!task) return true;
    if (event.type === 'turn/end') task.claimedInputs.clear();
    if (task.settled) {
      if (event.type === 'turn/end') run.active = undefined;
      return true;
    }
    try {
      if (event.type === 'user/message' && event.data.source.kind === 'a2a') {
        task.claimedInputs.delete(event.data.id);
        // Commit on the task bus before subsequent assistant deltas, not on admission.
        const status = {
          state: TaskState.TASK_STATE_WORKING,
          message: { ...this.protocolMessage(run, task, event.data), taskId: task.task.id },
          timestamp: new Date().toISOString(),
        };
        task.translator.handle(event);
        commitInboxInput(task.task.history, status.message);
        task.task.status = status;
        task.bus.publish(
          AgentEvent.statusUpdate({
            taskId: task.task.id,
            contextId: session.id,
            status,
            metadata: { dshAgent: { kind: 'user-message' } },
          }),
        );
        return true;
      }
      if (event.type !== 'turn/end') {
        this.publish(task, event);
        return true;
      }
      run.active = undefined;
      if (this.stopping) return true;
      const outputs = task.translator.handle(event);
      task.final = outputs.at(-1);
      // An inbox task can span multiple turns. A later cancellation must keep
      // this turn's accepted reply even if a follow-up captured an earlier attempt.
      const status = task.final?.kind === 'statusUpdate' ? task.final.data.status : undefined;
      if (status?.state === TaskState.TASK_STATE_INPUT_REQUIRED && status.message) {
        commitReply(task.task.history, status.message);
        if (task.admittingHistory) commitReply(task.admittingHistory, status.message);
      }
      if (
        status &&
        [TaskState.TASK_STATE_FAILED, TaskState.TASK_STATE_CANCELED].includes(status.state)
      ) {
        // Official inbox edits append session events; wait until turn/end publication exits.
        void Promise.resolve()
          .then(() => this.settle(run, task))
          .catch((error) => this.fail(task, session.id, error));
        return true;
      }
      if (!task.settlementStarted) {
        task.settlementStarted = true;
        void Promise.resolve(
          this.ctx.waterfall(
            'a2a/task-settlement',
            {
              agent: run.entry.handle.agent,
              contextId: session.id,
              taskId: task.task.id,
              reason: event.data.reason,
              signal: task.controller.signal,
            },
            () => {},
          ),
        )
          .then(() => {
            task.settlementReady = true;
            this.settle(run, task);
          })
          .catch((error: unknown) => this.fail(task, session.id, error));
      } else this.settle(run, task);
    } catch (error) {
      this.fail(task, session.id, error);
    }
    return true;
  }

  private settle(run: ContextRun, task: TaskRun) {
    const terminal =
      task.final?.kind === 'statusUpdate' &&
      [TaskState.TASK_STATE_FAILED, TaskState.TASK_STATE_CANCELED].includes(
        task.final.data.status!.state,
      );
    if (task.settled) {
      this.retire(run, task);
      return;
    }
    if (this.stopping) return;
    if (terminal) {
      this.discard(
        run,
        task.task.id,
        task.final?.kind === 'statusUpdate' &&
          task.final.data.status?.state === TaskState.TASK_STATE_CANCELED,
      );
    } else if (
      !task.settlementReady ||
      task.pendingRequests ||
      run.goalOwner?.task === task ||
      run.active === task ||
      this.pending(run).some(
        (message) => message.source.kind === 'a2a' && message.source.taskId === task.task.id,
      )
    )
      return;
    const output = task.final;
    if (
      output?.kind === 'statusUpdate' &&
      output.data.status?.state === TaskState.TASK_STATE_INPUT_REQUIRED
    )
      output.data.status.state = TaskState.TASK_STATE_COMPLETED;
    if (output?.kind === 'statusUpdate') task.task.status = output.data.status;
    if (output) task.bus.publish(output);
    task.settled = true;
    task.controller.abort();
    task.headers.clear();
    task.finish();
  }

  onAssistantStream(agent: Agent, frame: AssistantStreamFrame): boolean {
    const run = this.contexts.get(agent.session.id);
    if (!run) return false;
    const task = run.active;
    if (task && !task.settled) {
      try {
        for (const output of task.translator.handleStreamFrame(frame)) task.bus.publish(output);
      } catch (error) {
        console.error('[dsh-a2a] failed to translate inbox stream:', error);
      }
    }
    return true;
  }

  private fail(task: TaskRun, contextId: string, error: unknown) {
    console.error('[dsh-a2a] native inbox failed:', error);
    if (task.settled) return;
    task.settled = true;
    task.controller.abort();
    task.final = terminalStatusUpdate(
      task.task.id,
      contextId,
      'failed',
      error instanceof Error ? error.message : String(error),
    );
    if (task.final.kind === 'statusUpdate') task.task.status = task.final.data.status;
    // Cleanup may append inbox events, so it must run outside session publication.
    queueMicrotask(() => {
      try {
        const run = this.contexts.get(contextId);
        if (run) {
          this.discard(run, task.task.id);
          if (run.active === task)
            run.entry.handle.agent.cancel({ kind: 'user' }, { keepInbox: true });
        }
      } catch (cleanupError) {
        console.error('[dsh-a2a] failed task cleanup failed:', cleanupError);
      } finally {
        task.headers.clear();
        task.bus.publish(task.final!);
        task.finish();
      }
    });
  }

  private discard(run: ContextRun, taskId: string, recordCanceled = false): void {
    for (const [messageId, entry] of run.unconfirmedAdmissions) {
      if (entry.taskId === taskId) run.unconfirmedAdmissions.delete(messageId);
    }
    for (const message of this.pending(run)) {
      if (message.source.kind !== 'a2a' || message.source.taskId !== taskId) continue;
      if (recordCanceled) this.recordCanceledMessage(run, message.source);
      run.entry.handle.agent.inbox.remove(message.id);
    }
  }

  async cancel(taskId: string): Promise<string | undefined> {
    if (this.stopping) throw new Error('Native inbox is unloading.');
    for (const [contextId, run] of this.contexts) {
      if (!run.tasks.has(taskId)) continue;
      const task = run.tasks.get(taskId);
      if (!task) continue;
      if (this.stopping && !task.cancellation) throw new Error('Native inbox is unloading.');
      if (task.settled && task.task.status?.state !== TaskState.TASK_STATE_CANCELED)
        return contextId;
      let operation = task.cancellation;
      if (!operation) {
        operation = this.cancelTask(run, task);
        task.cancellation = operation;
        void operation.catch(() => {
          if (task.cancellation === operation) task.cancellation = undefined;
        });
      }
      await operation;
      return contextId;
    }
    return undefined;
  }

  private async cancelTask(run: ContextRun, task: TaskRun, flush = true): Promise<void> {
    const contextId = run.entry.sessionId;
    const taskId = task.task.id;
    task.discardInput = true;
    this.discard(run, taskId, true);
    if (task.claimedInputs.size) {
      const committed = this.committedMessageIds(run);
      for (const message of task.claimedInputs.values()) {
        if (message.source.kind === 'a2a' && !committed.has(message.id))
          this.recordCanceledMessage(run, message.source);
      }
    }
    task.controller.abort();
    task.settled = true;
    task.final = terminalStatusUpdate(taskId, contextId, 'canceled', 'Task canceled by request.');
    if (task.final.kind === 'statusUpdate') task.task.status = task.final.data.status;
    if (run.active === task) {
      run.entry.handle.agent.cancel({ kind: 'user' }, { keepInbox: true });
    }
    try {
      try {
        if (flush) await this.flush(run.entry.handle.agent.session);
      } finally {
        await this.checkpointRun(task, structuredClone(task.task));
      }
    } finally {
      task.bus.publish(task.final);
      task.finish();
    }
  }

  private committedMessageIds(run: ContextRun): Set<string> {
    const committed = new Set<string>();
    for (const event of run.entry.handle.agent.session.snapshotEvents()) {
      if (event.type === 'user/message') committed.add(event.data.id);
    }
    return committed;
  }

  private finishWake(run: ContextRun, pending: readonly UserMessage[]): string[] {
    run.paused = false;
    run.pendingWakeIds = undefined;
    this.wakeAgent(run.entry.handle.agent);
    const taskIds = [
      ...new Set(
        pending.flatMap((input) => (input.source.kind === 'a2a' ? [input.source.taskId] : [])),
      ),
    ];
    this.observe('woken', run, { taskIds });
    return taskIds;
  }

  private scheduleRequeue(run: ContextRun): void {
    if (run.pendingRequeue) return;
    const scheduled = Promise.resolve()
      .then(() => {
        if (this.contexts.get(run.entry.sessionId) !== run || this.stopping || run.discardInput)
          return;
        this.requeueClaimed(run);
        const wakeIds = run.pendingWakeIds;
        run.pendingWakeIds = undefined;
        if (!wakeIds?.size || run.paused) return;
        const pending = this.pending(run);
        if (!pending.some(({ id }) => wakeIds.has(id))) return;
        this.finishWake(run, pending);
      })
      .finally(() => {
        if (run.pendingRequeue === scheduled) run.pendingRequeue = undefined;
      });
    scheduled.catch((error) => {
      console.error('[dsh-a2a] failed to requeue claimed inputs:', error);
    });
    run.pendingRequeue = scheduled;
  }

  private requeueClaimed(run: ContextRun): void {
    const claimedTasks: TaskRun[] = [];
    const discardedIds = new Set<string>();
    const canceledIds = new Set<string>();
    for (const task of run.tasks.values()) {
      if (task.claimedInputs.size) claimedTasks.push(task);
      if (task.discardInput) {
        discardedIds.add(task.task.id);
        if (task.task.status?.state === TaskState.TASK_STATE_CANCELED)
          canceledIds.add(task.task.id);
      }
    }

    if (discardedIds.size) {
      for (const [messageId, entry] of run.unconfirmedAdmissions) {
        if (discardedIds.has(entry.taskId)) run.unconfirmedAdmissions.delete(messageId);
      }
    }
    const queuedIds = new Set<string>();
    for (const message of this.pending(run)) {
      if (message.source.kind === 'a2a') {
        // The driver may return a mixed claim after cancellation has already been persisted.
        const id = message.source.taskId;
        const canceled =
          canceledIds.has(id) || run.history.retired.get(id) === TaskState.TASK_STATE_CANCELED;
        if (canceled || discardedIds.has(id)) {
          if (canceled) this.recordCanceledMessage(run, message.source);
          run.entry.handle.agent.inbox.remove(message.id);
          continue;
        }
      }
      queuedIds.add(message.id);
    }
    if (!claimedTasks.length) return;
    const committed = this.committedMessageIds(run);
    for (const task of claimedTasks) {
      if (task.settled || task.discardInput || run.discardInput) {
        task.claimedInputs.clear();
        continue;
      }
      for (const message of [...task.claimedInputs.values()].reverse()) {
        if (
          message.source.kind === 'a2a' &&
          !committed.has(message.id) &&
          !queuedIds.has(message.id)
        ) {
          run.entry.handle.agent.inbox.prepend(message.source.target, message);
          queuedIds.add(message.id);
        }
        task.claimedInputs.delete(message.id);
      }
    }
  }

  async pause(contextId: string): Promise<void> {
    const run = await this.context(contextId);
    if (run.paused) return;
    run.paused = true;
    run.pendingWakeIds = undefined;
    for (const admission of run.admissions) admission.abort();
    run.entry.handle.agent.cancel({ kind: 'user' }, { keepInbox: true });
    await run.entry.handle.agent.whenIdle();
    if (run.pendingRequeue) await run.pendingRequeue;
    this.requeueClaimed(run);
  }

  async wake(contextId: string, expectedIds?: ReadonlySet<string>): Promise<string[]> {
    const run = await this.context(contextId);
    if (run.pendingRequeue) await run.pendingRequeue;
    if (
      run.entry.handle.agent.status === 'idle' &&
      !run.active &&
      !run.discardInput &&
      !this.stopping
    )
      this.requeueClaimed(run);
    const pending = this.pending(run);
    const cancelingActive = Boolean(
      run.active &&
        (run.active.discardInput ||
          run.active.task.status?.state === TaskState.TASK_STATE_CANCELED),
    );
    if (
      cancelingActive &&
      (!pending.length || (expectedIds && !pending.some(({ id }) => expectedIds.has(id))))
    ) {
      const matchedIds: string[] = [];
      for (const task of run.tasks.values()) {
        if (task.settled || task.discardInput || !task.claimedInputs.size) continue;
        for (const id of task.claimedInputs.keys()) {
          if (!expectedIds || expectedIds.has(id)) matchedIds.push(id);
        }
      }
      if (matchedIds.length) {
        run.paused = false;
        const wakeIds = run.pendingWakeIds ?? new Set<string>();
        for (const id of matchedIds) wakeIds.add(id);
        run.pendingWakeIds = wakeIds;
      }
      return [];
    }
    if (expectedIds && !pending.some(({ id }) => expectedIds.has(id))) return [];
    return this.finishWake(run, pending);
  }

  async clear(contextId: string) {
    await this.resolving.get(contextId);
    const run = this.contexts.get(contextId);
    if (!run) return;
    run.discardInput = true;
    run.pendingWakeIds = undefined;
    const taskIds = [
      ...new Set(
        [...run.tasks.values()]
          .filter((task) => !task.settled)
          .map((task) => task.task.id)
          .concat(
            this.pending(run).flatMap((message) =>
              message.source.kind === 'a2a' ? [message.source.taskId] : [],
            ),
          ),
      ),
    ];
    for (const admission of run.admissions) admission.abort();
    run.unconfirmedAdmissions.clear();
    run.inFlightAdmissions.clear();
    run.canceledMessages.clear();
    run.retained = { 'next-step': [], 'next-turn': [] };
    run.entry.handle.agent.inbox.clear();
    run.entry.handle.agent.cancel({ kind: 'user' });
    await run.entry.handle.agent.whenIdle();
    this.observe('cleared', run, { taskIds });
    for (const task of run.tasks.values()) {
      if (!task.settled)
        task.bus.publish(
          terminalStatusUpdate(task.task.id, contextId, 'canceled', 'Context cleared.'),
        );
      task.settled = true;
      task.controller.abort();
      task.finish();
    }
    await this.flush(run.entry.handle.agent.session);
    this.contexts.delete(contextId);
  }

  onDisposed(session: Session): void {
    const run = this.contexts.get(session.id);
    if (!run || (this.retainPending && this.stopping)) return;
    for (const admission of run.admissions) admission.abort();
    for (const task of run.tasks.values()) {
      if (!task.settled) {
        const final = terminalStatusUpdate(task.task.id, session.id, 'canceled', 'Agent disposed.');
        task.final = final;
        if (final.kind === 'statusUpdate') task.task.status = final.data.status;
        task.bus.publish(final);
      }
      task.settled = true;
      task.controller.abort();
      task.finish();
    }
    this.observe('disposed', run);
    this.contexts.delete(session.id);
  }

  shutdown(): Promise<void> {
    this.changes.close();
    if (this.shutdownPromise) return this.shutdownPromise;
    this.stopping = true;
    const failures: unknown[] = [];
    const borrowed = new Set<ContextRun>();
    const detachBorrowed = () => {
      for (const run of this.contexts.values()) {
        if (!run.entry.borrowed) continue;
        borrowed.add(run);
        this.contexts.delete(run.entry.sessionId);
        // Freeze retention before detaching owned input from a still-live native driver.
        try {
          const agent = run.entry.handle.agent;
          if (run.active) {
            agent.cancel({ kind: 'disposed' }, { keepInbox: true });
            run.active = undefined;
          }
          for (const target of ['next-step', 'next-turn'] as const) {
            const items = target === 'next-step' ? agent.inbox.nextStep : agent.inbox.nextTurn;
            if (!items.some((message) => message.source.kind === 'a2a')) continue;
            agent.session.append('agent/inbox/spliced', {
              target,
              start: 0,
              removedCount: items.length,
              inserted: items.filter((message) => message.source.kind !== 'a2a'),
            });
          }
        } catch (error) {
          failures.push(error);
        }
      }
    };
    detachBorrowed();
    this.shutdownPromise = (async () => {
      await Promise.allSettled([...this.resolving.values()]);
      detachBorrowed();
      const runs = [...borrowed, ...this.contexts.values()];
      const cancellations = runs.flatMap((run) =>
        [...run.tasks.values()].flatMap((task) => (task.cancellation ? [task.cancellation] : [])),
      );
      for (const outcome of await Promise.allSettled(cancellations))
        if (outcome.status === 'rejected') failures.push(outcome.reason);
      for (const run of runs) {
        for (const admission of run.admissions) admission.abort();
        // An aborted caller may already have settled, but its durable commit can
        // still be in flight. Finish that work before agent/session disposal.
        for (const outcome of await Promise.allSettled([...run.commits]))
          if (outcome.status === 'rejected') failures.push(outcome.reason);
        try {
          if (!run.entry.borrowed)
            run.entry.handle.agent.cancel({ kind: 'disposed' }, { keepInbox: this.retainPending });
        } catch (error) {
          failures.push(error);
        }
        try {
          if (!run.entry.borrowed) await run.entry.handle.agent.whenIdle();
        } catch (error) {
          failures.push(error);
        }
        try {
          // The persistence barrier tolerates writers already closed by parallel core teardown.
          if (this.retainPending && this.persistence) await this.persistence.flush();
          else await this.flush(run.entry.handle.agent.session);
        } catch (error) {
          failures.push(error);
        } finally {
          const targets: InboxTarget[] = ['next-step', 'next-turn'];
          const committed = this.retainPending ? this.committedMessageIds(run) : new Set<string>();
          const retainedByTask = new Map<
            string,
            Array<{ message: UserMessage; target: InboxTarget; position: number }>
          >();
          let position = 0;
          for (const target of targets) {
            for (const message of run.retained[target]) {
              const input = { message, target, position: position++ };
              if (message.source.kind !== 'a2a' || committed.has(message.id)) continue;
              const group = retainedByTask.get(message.source.taskId) ?? [];
              group.push(input);
              retainedByTask.set(message.source.taskId, group);
            }
          }
          for (const task of run.tasks.values()) {
            try {
              if (!task.settled) {
                if (this.retainPending) {
                  const pending = retainedByTask.get(task.task.id) ?? [];
                  if (pending.length) {
                    clearRetainedSnapshot(task.task);
                    task.task.metadata = {
                      ...task.task.metadata,
                      [RETAINED_INPUTS]: JSON.stringify(pending),
                    };
                    await this.checkpointRun(task, structuredClone(task.task));
                  } else {
                    task.final = terminalStatusUpdate(
                      task.task.id,
                      run.entry.sessionId,
                      'failed',
                      'Host stopped; active input will not be replayed.',
                    );
                    if (task.final.kind === 'statusUpdate')
                      task.task.status = task.final.data.status;
                    await this.checkpointRun(task, structuredClone(task.task));
                    task.bus.publish(task.final);
                  }
                  task.settled = true;
                  task.controller.abort();
                } else await this.cancelTask(run, task);
              }
            } catch (error) {
              failures.push(error);
            }
            task.finish();
          }
          this.observe('disposed', run);
        }
      }
      while (this.pendingReservations.size) await Promise.allSettled([...this.pendingReservations]);
      for (const error of this.releaseFailures.splice(0))
        if (!failures.includes(error)) failures.push(error);
      if (failures.length) throw new AggregateError(failures, 'Native inbox shutdown failed.');
    })();
    return this.shutdownPromise;
  }
}
