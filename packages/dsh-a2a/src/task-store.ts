/**
 * TaskStore boundary for the SDK's DefaultRequestHandler.
 *
 * The SDK's ResultManager calls `taskStore.save()` on EVERY task/statusUpdate
 * event — including each streamed text delta — and folds status messages into
 * `task.history`. Two constraints follow from this plugin's design:
 *
 * 1. A2A task history is a protocol snapshot, separate from dsh-storage's
 *    conversation log. Persist it at state changes so tasks survive restart.
 * 2. Token-rate saves would hammer Redis and put a GCS upload in the hot path
 *    of the SSE stream (ResultManager awaits every save). {@link
 *    SanitizedTaskStore} collapses saves to task-state CHANGES, which are the
 *    durable checkpoints; active deltas remain available from this process.
 *
 * A2A 1.0 added `list()` to the TaskStore contract; {@link listShells} holds
 * the shared filter/sort/paginate logic so the backends only enumerate shells.
 */

import { createHash } from 'node:crypto';
import {
  type ListTasksRequest,
  type ListTasksResponse,
  type Message,
  Role,
  type Task,
  TaskState,
} from '@a2a-js/sdk';
import { resolveUserScope, type ServerCallContext, type TaskStore } from '@a2a-js/sdk/server';
import { abortable } from './content.js';

function inboxMetadata(message: Message): Record<string, unknown> {
  const value = message.metadata?.dshAgent;
  return value && typeof value === 'object' && !Array.isArray(value) ? value : {};
}

export function isInboxInputPending(message: Message): boolean {
  return inboxMetadata(message).inboxPending === true;
}

export function markInboxInputPending(message: Message): Message {
  return {
    ...message,
    metadata: { ...message.metadata, dshAgent: { ...inboxMetadata(message), inboxPending: true } },
  };
}

/** SDK status updates do not replace admitted history entries with the same ID. */
export function commitInboxInput(history: Message[], message: Message): void {
  const index = history.findIndex(
    (item) => item.messageId === message.messageId && inboxMetadata(item).inboxPending === true,
  );
  if (index < 0) return;
  const previous = history[index]!;
  const dshAgent = { ...inboxMetadata(previous), ...inboxMetadata(message) };
  delete dshAgent.inboxPending;
  history.splice(index, 1);
  history.push({
    ...previous,
    ...structuredClone(message),
    metadata: { ...previous.metadata, ...message.metadata, dshAgent },
  });
}

/** A settled reply replaces any partial text published under the same message ID. */
export function commitReply(history: Message[], reply: Message): void {
  const index = history.findIndex((message) => message.messageId === reply.messageId);
  if (index >= 0) history[index] = reply;
  else history.push(reply);
}

/** Zero retracts the whole message. Other updates have no truncation length. */
function attemptTruncateTo(update: Message): number | undefined {
  const part = update.parts[0]?.content;
  if (
    update.role === Role.ROLE_AGENT &&
    part?.$case === 'data' &&
    part.value?.kind === 'attempt-discarded' &&
    typeof part.value.truncateTo === 'number'
  )
    return part.value.truncateTo;
}

export function retryCorrection(status: Task['status']): Message | undefined {
  if (status?.state !== TaskState.TASK_STATE_WORKING || !status.message) return;
  if (attemptTruncateTo(status.message) !== undefined) return status.message;
}

/** The live history and the restart snapshot may share the original message. */
function replyPrefix(message: Message, length: number): Message | undefined {
  const part = message.parts[0];
  const content = part?.content;
  // The SDK may have appended the correction itself when no delta was stored.
  if (length <= 0 || content?.$case !== 'text') return;
  if (content.value.length <= length) return message;
  const prefix = { ...part, content: { ...content, value: content.value.slice(0, length) } };
  return { ...message, parts: [prefix, ...message.parts.slice(1)] };
}

/** Apply the same retry correction to a live history or an earlier admission snapshot. */
export function discardAttempt(history: Message[], update: Message): boolean {
  const truncateTo = attemptTruncateTo(update);
  if (truncateTo === undefined) return false;
  const index = history.findIndex(
    (item) => item.role === Role.ROLE_AGENT && item.messageId === update.messageId,
  );
  if (index < 0) return false;
  const prefix = replyPrefix(history[index], truncateTo);
  if (prefix === history[index]) return false;
  if (prefix) history[index] = prefix;
  else history.splice(index, 1);
  return true;
}

type ReplyPrefixes = ReadonlyMap<string, number>;

/** Keep live deltas visible to the SDK without including them in restart snapshots. */
export function sanitizeTask(task: Task, prefixes?: ReplyPrefixes): Task {
  const current =
    task.status?.state === TaskState.TASK_STATE_WORKING &&
    task.status.message?.role === Role.ROLE_AGENT &&
    task.status.message.messageId;
  if (!current && !prefixes?.size) return task;
  const history: Message[] = [];
  for (const message of task.history) {
    const length = message.role === Role.ROLE_AGENT ? prefixes?.get(message.messageId) : undefined;
    if (length === undefined) {
      if (message.messageId !== current) history.push(message);
      continue;
    }
    const prefix = replyPrefix(message, length);
    if (prefix) history.push(prefix);
  }
  const status =
    current && prefixes?.has(current) ? { ...task.status!, message: undefined } : task.status;
  return { ...task, history, status };
}

/** TaskStore with the optional lifecycle our backends add. */
export interface ManagedTaskStore extends TaskStore {
  /** Conservative discovery only; does not establish that input is safe to execute. */
  recoveryCandidates?(context: ServerCallContext): Promise<string[]>;
  drainWrites?(taskId: string, signal: AbortSignal): Promise<void>;
  /** Durable admission checkpoint even when task state has not changed. */
  checkpoint?(task: Task, context: ServerCallContext): Promise<void>;
  init?(): Promise<void>;
  delete(taskId: string, context: ServerCallContext): Promise<void>;
  close?(): Promise<void>;
}

type TerminalListener = (task: Task, context: ServerCallContext) => void;

/** Only the in-process store needs to distinguish live replies from committed prefixes. */
export interface InboxTaskStore extends ManagedTaskStore {
  onTerminalSaved?(listener: TerminalListener): () => void;
  checkpoint?(task: Task, context: ServerCallContext, prefixes?: ReplyPrefixes): Promise<void>;
}

export function isTerminalTask(task: Task): boolean {
  return [
    TaskState.TASK_STATE_COMPLETED,
    TaskState.TASK_STATE_CANCELED,
    TaskState.TASK_STATE_FAILED,
    TaskState.TASK_STATE_REJECTED,
  ].includes(task.status?.state ?? TaskState.TASK_STATE_UNSPECIFIED);
}

export function recoveryContextIds(tasks: Task[]): string[] {
  return [
    ...new Set(tasks.filter((task) => !isTerminalTask(task)).map((task) => task.contextId)),
  ].sort();
}

/** Custom stores retain a complete, if more expensive, discovery path. */
export async function findRecoveryCandidates(
  store: ManagedTaskStore,
  context: ServerCallContext,
): Promise<string[]> {
  if (store.recoveryCandidates) return store.recoveryCandidates(context);
  const ids = new Set<string>();
  let pageToken = '';
  do {
    const page = await store.list(
      {
        tenant: '',
        contextId: '',
        pageSize: 100,
        pageToken,
        status: TaskState.TASK_STATE_UNSPECIFIED,
        statusTimestampAfter: undefined,
      },
      context,
    );
    for (const id of recoveryContextIds(page.tasks)) ids.add(id);
    pageToken = page.nextPageToken;
  } while (pageToken);
  return [...ids].sort();
}

function scopeOf(context: ServerCallContext | undefined): string {
  return JSON.stringify([context?.tenant ?? '', context ? resolveUserScope(context) : 'unknown']);
}

/** A safe path/key segment for the SDK's tenant and owner scope. */
export function taskScopeKey(context: ServerCallContext): string {
  return createHash('sha256').update(scopeOf(context)).digest('hex');
}

/** The SDK memory store has no delete operation; keep the same shell contract. */
export class MemoryTaskStore implements ManagedTaskStore {
  private readonly scopes = new Map<string, Map<string, Task>>();

  private bucket(context: ServerCallContext): Map<string, Task> {
    const scope = JSON.stringify([context.tenant ?? '', resolveUserScope(context)]);
    let tasks = this.scopes.get(scope);
    if (!tasks) {
      tasks = new Map();
      this.scopes.set(scope, tasks);
    }
    return tasks;
  }

  async save(task: Task, context: ServerCallContext): Promise<void> {
    this.bucket(context).set(task.id, structuredClone(task));
  }

  async load(taskId: string, context: ServerCallContext): Promise<Task | undefined> {
    const task = this.bucket(context).get(taskId);
    return task && structuredClone(task);
  }

  async list(params: ListTasksRequest, context: ServerCallContext): Promise<ListTasksResponse> {
    return listShells([...this.bucket(context).values()], params);
  }

  async recoveryCandidates(context: ServerCallContext): Promise<string[]> {
    return recoveryContextIds([...this.bucket(context).values()]);
  }

  async delete(taskId: string, context: ServerCallContext): Promise<void> {
    this.bucket(context).delete(taskId);
  }
}

const TERMINAL_REOPEN_GUARD_MS = 24 * 60 * 60 * 1000;

/** Saves task snapshots on state transitions while keeping active deltas in process. */
export class SanitizedTaskStore implements InboxTaskStore {
  private readonly terminalListeners = new Set<TerminalListener>();
  onTerminalSaved(listener: TerminalListener) {
    this.terminalListeners.add(listener);
    return () => {
      this.terminalListeners.delete(listener);
    };
  }
  private readonly lastState = new Map<string, TaskState>();
  private readonly writes = new Map<
    string,
    { terminal?: TaskState; committed: Promise<void>; settled: Promise<void> }
  >();
  private readonly terminalStates = new Map<string, { state: TaskState; expiresAt: number }>();
  // `committed` is the last snapshot this process wrote, so SDK per-event loads skip the backend.
  private readonly liveHistory = new Map<
    string,
    { scope: string; history: Task['history']; committed?: Task }
  >();
  // ponytail: deleted ids stay tombstoned until plugin unload; use expiring ids if clear volume grows.
  private readonly deleted = new Set<string>();

  constructor(private readonly inner: ManagedTaskStore) {}

  async init(): Promise<void> {
    await this.inner.init?.();
  }

  async close(): Promise<void> {
    let pending: Promise<void>[];
    do {
      pending = [...this.writes.values()].map((write) => write.settled);
      await Promise.all(pending);
    } while ([...this.writes.values()].some((write) => !pending.includes(write.settled)));
    this.liveHistory.clear();
    this.terminalStates.clear();
    await this.inner.close?.();
  }

  /** Drop SDK saves that may arrive after a clear rejects an in-flight request. */
  suppress(taskId: string): void {
    this.deleted.add(taskId);
    this.liveHistory.delete(taskId);
  }

  async delete(taskId: string, context: ServerCallContext): Promise<void> {
    this.suppress(taskId);
    await this.writes.get(taskId)?.settled;
    await this.inner.delete(taskId, context);
    this.lastState.delete(taskId);
    this.writes.delete(taskId);
    this.terminalStates.delete(taskId);
  }

  async drainWrites(taskId: string, signal: AbortSignal): Promise<void> {
    let pending: Promise<void> | undefined;
    do {
      pending = this.writes.get(taskId)?.settled;
      if (pending) await abortable(pending, signal);
      // SDK event processing resumes after save and can queue another write.
      await new Promise<void>((resolve) => setImmediate(resolve));
      signal.throwIfAborted();
    } while (this.writes.get(taskId)?.settled !== pending);
  }

  checkpoint(task: Task, context: ServerCallContext, prefixes?: ReplyPrefixes): Promise<void> {
    return this.save(task, context, { prefixes });
  }

  private rememberTerminal(taskId: string, state: TaskState): void {
    const now = Date.now();
    // Reinsert refreshed guards so expiry only needs to scan the oldest entries.
    for (const [id, guard] of this.terminalStates) {
      if (guard.expiresAt > now) break;
      this.terminalStates.delete(id);
    }
    this.terminalStates.delete(taskId);
    this.terminalStates.set(taskId, { state, expiresAt: now + TERMINAL_REOPEN_GUARD_MS });
  }

  async save(
    task: Task,
    context: ServerCallContext,
    checkpoint?: { prefixes?: ReplyPrefixes },
  ): Promise<void> {
    if (this.deleted.has(task.id)) return;
    const state = task.status?.state;
    const pending = this.writes.get(task.id);
    // A conflicting save can be ignored only if the terminal write succeeds.
    if (pending?.terminal !== undefined && state !== pending.terminal) return pending.committed;
    const guard = this.terminalStates.get(task.id);
    if (guard && guard.expiresAt <= Date.now()) this.terminalStates.delete(task.id);
    else if (guard && state !== guard.state) return;
    // shortcut: WORKING deltas clone and concatenate per event; use chunk accumulators if long streams make this hot path measurable.
    const history = structuredClone(task.history ?? []);
    const current = task.status?.message;
    if (current?.role === Role.ROLE_USER) commitInboxInput(history, current);
    const discarded =
      state === TaskState.TASK_STATE_WORKING && current && discardAttempt(history, current);
    if (!discarded && state === TaskState.TASK_STATE_WORKING && current?.role === Role.ROLE_AGENT) {
      const previous = this.liveHistory
        .get(task.id)
        ?.history.find((message) => message.messageId === current.messageId);
      const index = history.findIndex((message) => message.messageId === current.messageId);
      const before = previous?.parts[0]?.content;
      const delta = current.parts[0]?.content;
      if (index >= 0 && before?.$case === 'text' && delta?.$case === 'text') {
        history[index] = {
          ...history[index],
          parts: [
            {
              ...history[index].parts[0],
              content: { $case: 'text', value: before.value + delta.value },
            },
          ],
        };
      }
    }
    if (
      (state === TaskState.TASK_STATE_INPUT_REQUIRED || state === TaskState.TASK_STATE_COMPLETED) &&
      current
    ) {
      commitReply(history, structuredClone(current));
    }
    const previousHistory = this.liveHistory.get(task.id);
    const scope = scopeOf(context);
    const live = {
      scope,
      history,
      committed: previousHistory?.scope === scope ? previousHistory.committed : undefined,
    };
    const terminalState = isTerminalTask(task) ? state : undefined;
    // A failed terminal retry must never restore another uncommitted snapshot.
    if (terminalState === undefined) this.liveHistory.set(task.id, live);
    const unchanged = !checkpoint && state !== undefined && this.lastState.get(task.id) === state;
    if (unchanged && !discarded) return;
    let snapshot = { ...task, history };
    if (!unchanged) snapshot = sanitizeTask(snapshot, checkpoint?.prefixes);
    const write = (pending?.settled ?? Promise.resolve()).then(async () => {
      if (unchanged && discarded) {
        // A follow-up may have saved the now-discarded deltas. Correct only that
        // checkpoint, after its write finishes, without persisting later live output.
        const latest = this.liveHistory.get(task.id);
        if (latest?.scope !== scope || !latest.committed) return;
        const corrected = latest.committed.history.slice();
        if (!discardAttempt(corrected, current)) return;
        snapshot = structuredClone({ ...latest.committed, history: corrected });
      }
      await ((checkpoint || discarded) && this.inner.checkpoint
        ? this.inner.checkpoint(snapshot, context)
        : this.inner.save(snapshot, context));
      if (terminalState !== undefined) return;
      // A concurrent load must see committed state, not this save's pending one.
      const active = this.liveHistory.get(task.id);
      if (active?.scope === scope) active.committed = structuredClone(snapshot);
    });
    const tail = {
      terminal: terminalState,
      committed: write,
      settled: write.catch(() => {}),
    };
    this.writes.set(task.id, tail);
    try {
      await write;
    } catch (error) {
      if (this.writes.get(task.id) === tail) this.writes.delete(task.id);
      if (this.liveHistory.get(task.id) === live) {
        if (previousHistory) this.liveHistory.set(task.id, previousHistory);
        else this.liveHistory.delete(task.id);
      }
      throw error;
    }
    if (state === TaskState.TASK_STATE_WORKING || state === TaskState.TASK_STATE_SUBMITTED) {
      this.lastState.set(task.id, state);
      return;
    }
    this.lastState.delete(task.id);
    const latest = this.writes.get(task.id) === tail;
    if (latest) this.writes.delete(task.id);
    if (terminalState !== undefined) this.rememberTerminal(task.id, terminalState);
    if (latest || terminalState !== undefined) this.liveHistory.delete(task.id);
    if (terminalState !== undefined)
      for (const listener of this.terminalListeners) {
        try {
          listener(snapshot, context);
        } catch (error) {
          console.error('[dsh-a2a] terminal task observer failed:', error);
        }
      }
  }

  async load(taskId: string, context: ServerCallContext): Promise<Task | undefined> {
    const live = this.liveHistory.get(taskId);
    if (live?.scope !== scopeOf(context)) return this.inner.load(taskId, context);
    const task = live.committed
      ? structuredClone(live.committed)
      : await this.inner.load(taskId, context);
    if (!task) return task;
    const history = structuredClone(live.history);
    const current = task.status?.message;
    const message = current && history.find((entry) => entry.messageId === current.messageId);
    return {
      ...task,
      history,
      status: message && task.status ? { ...task.status, message } : task.status,
    };
  }

  list(params: ListTasksRequest, context: ServerCallContext): Promise<ListTasksResponse> {
    return this.inner.list(params, context);
  }

  recoveryCandidates(context: ServerCallContext): Promise<string[]> {
    return findRecoveryCandidates(this.inner, context);
  }
}

/**
 * Shared `listTasks` semantics for the backends: filter by contextId / status /
 * statusTimestampAfter (strictly greater), newest status first, cursor-paginated
 * (base64 "timestamp|id"; a well-formed but unknown cursor yields an empty page,
 * a malformed token throws). Follows the SDK's InMemoryTaskStore.
 */
export function listShells(shells: Task[], params: ListTasksRequest): ListTasksResponse {
  const filtered = shells.filter((task) => {
    if (params.contextId && task.contextId !== params.contextId) return false;
    if (params.status && task.status?.state !== params.status) return false;
    if (params.statusTimestampAfter) {
      const timestamp = task.status?.timestamp;
      // Strictly-greater mirrors the SDK's InMemoryTaskStore.
      if (!timestamp || Date.parse(timestamp) <= Date.parse(params.statusTimestampAfter)) {
        return false;
      }
    }
    return true;
  });
  filtered.sort((a, b) => {
    const at = a.status?.timestamp ?? '';
    const bt = b.status?.timestamp ?? '';
    return bt.localeCompare(at) || b.id.localeCompare(a.id);
  });

  const pageSize = Math.min(Math.max(params.pageSize ?? 50, 1), 100);
  let start = 0;
  if (params.pageToken) {
    const decoded = Buffer.from(params.pageToken, 'base64').toString('utf8');
    const sep = decoded.indexOf('|');
    if (sep < 0) throw new Error('invalid page token');
    const timestamp = decoded.slice(0, sep);
    const id = decoded.slice(sep + 1);
    // A well-formed cursor pointing at nothing (expired/rotated) is an empty page.
    const index = filtered.findIndex(
      (task) => (task.status?.timestamp ?? '') === timestamp && task.id === id,
    );
    if (index >= 0) start = index + 1;
    else return { tasks: [], nextPageToken: '', pageSize, totalSize: filtered.length };
  }
  const page = filtered.slice(start, start + pageSize);
  const last = page.at(-1);
  const hasMore = start + pageSize < filtered.length;
  return {
    tasks: page.map((task) => (params.includeArtifacts ? task : { ...task, artifacts: [] })),
    nextPageToken:
      hasMore && last
        ? Buffer.from(`${last.status?.timestamp ?? ''}|${last.id}`).toString('base64')
        : '',
    pageSize,
    totalSize: filtered.length,
  };
}
