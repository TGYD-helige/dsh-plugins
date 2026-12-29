import type { Context } from '@deepseek-ai/cordis';
import type {} from '@deepseek-ai/dsh-compaction';
// Augmentation-only imports: pull the dsh packages' Events declarations into
// the compilation (the listeners are contextually typed).
import type {} from '@deepseek-ai/dsh-session';
import type {} from '@deepseek-ai/dsh-subagent';
import type {} from '@deepseek-ai/dsh-tools';
import { isHookInvoked, isHookResult } from './hooks.js';
import { boundPayload, newPayloadBudget } from './payload.js';
import type { InstrumentationReporter, ObservationLevel, TraceContext } from './types.js';

export { appendHookEvent, type HookInvoked, type HookResult } from './hooks.js';

import type { A2aInboxEvent } from './inbox-event.js';
import { trackInbox } from './inbox-tracker.js';
import { trackModelCalls } from './llm-tracker.js';
import { createMediaTracker, messageText } from './media-tracker.js';
import { contentMessage, type LifecycleEnd } from './observation.js';
import { trackTools } from './tool-tracker.js';

declare module '@deepseek-ai/cordis' {
  interface Events {
    'a2a/inbox'(detail: A2aInboxEvent): void;
    /** Bind standard labels/parent context before a session's next trace starts. */
    'langfuse/context': (sessionId: string, context: TraceContext) => void;
    'telemetry/context': (sessionId: string, context: TraceContext) => void;
  }
}

export interface CollectorConfig {
  traceName: string;
  captureContent: boolean;
  maxPayloadBytes?: number;
  captureMedia?: boolean;
  maxMediaBytes?: number;
  mediaTimeoutMs?: number;
  mediaEnabled?: boolean;
}

/** Any observation handle the plugin tracks (v5: trace roots and spans are the same type). */
export type ObservationHandle = ReturnType<InstrumentationReporter['startSpan']>;

interface HookObservation {
  span: ObservationHandle;
  root?: ObservationHandle;
  turn: number;
  point: string;
  handlerId: string;
  persistent: boolean;
  callId?: string;
  turnTrace?: ObservationHandle;
}

/** Per-session open turn trace. */
export interface SessionTrace {
  taskKey?: string;
  trace: NonNullable<ObservationHandle>;
  /** Whether the trace input was set — the turn's first `user/message` wins. */
  hasInput: boolean;
  /** The turn's latest assistant text — becomes the trace's output at `turn/end`. */
  lastAssistantText?: string;
  hadErrors?: boolean;
  turn?: number;
}

/**
 * A subagent child session (header.parentSession set at session/created):
 * rides the parent session's trace under one `subagent` span instead of
 * opening own turn traces.
 */
interface ChildSession {
  parentSessionId: string;
  turnTrace?: ObservationHandle;
  turn?: number;
  /** The open `subagent` span for this child (null when creation failed). */
  span: ObservationHandle;
  /** Whether the activation published subagent/start (rollback has no end event). */
  started: boolean;
  /** Whether the span input was set — the child's first `user/message` wins. */
  hasInput: boolean;
}

/** Validate and copy together: JSON.stringify silently rewrites non-JSON values. */
function snapshotMetadata(metadata: Record<string, unknown>): Record<string, unknown> {
  const ancestors = new Set<object>();
  function snapshot(value: unknown): unknown {
    if (
      value === null ||
      typeof value === 'string' ||
      typeof value === 'boolean' ||
      (typeof value === 'number' && Number.isFinite(value))
    )
      return value;
    if (typeof value !== 'object' || ancestors.has(value)) throw new TypeError('Invalid metadata');
    const array = Array.isArray(value);
    const prototype = Object.getPrototypeOf(value);
    if (prototype !== null && prototype !== (array ? Array.prototype : Object.prototype))
      throw new TypeError('Invalid metadata');
    ancestors.add(value);
    let copy: unknown;
    if (array) {
      // Reject holes and extra properties instead of turning them into null or dropping them.
      if (Reflect.ownKeys(value).length !== value.length + 1)
        throw new TypeError('Invalid metadata');
      copy = Array.from({ length: value.length }, (_, index) => {
        if (!Object.hasOwn(value, index)) throw new TypeError('Invalid metadata');
        return snapshot(value[index]);
      });
    } else {
      copy = Object.fromEntries(
        Reflect.ownKeys(value).map((key) => {
          if (typeof key !== 'string' || !Object.prototype.propertyIsEnumerable.call(value, key))
            throw new TypeError('Invalid metadata');
          return [key, snapshot((value as Record<string, unknown>)[key])];
        }),
      );
    }
    ancestors.delete(value);
    return copy;
  }
  if (metadata === null || typeof metadata !== 'object' || Array.isArray(metadata))
    throw new TypeError('Invalid metadata');
  return snapshot(metadata) as Record<string, unknown>;
}

export function collect(
  ctx: Context,
  config: CollectorConfig,
  reporter: InstrumentationReporter,
  contextEvent: 'langfuse/context' | 'telemetry/context' = 'langfuse/context',
): Promise<void> {
  const diagnostic = contextEvent === 'langfuse/context' ? 'dsh-langfuse' : 'dsh-telemetry';
  const sessions = new Map<string, SessionTrace>();
  const pendingTurns = new Map<string, { turn: number; startTime: Date; context?: TraceContext }>();
  const children = new Map<string, ChildSession>();
  const completedTurns = new Map<
    string,
    { sessionId: string; parent: NonNullable<ObservationHandle>; turnTrace: ObservationHandle }
  >();

  function rememberTurn(
    sessionId: string,
    turn: number,
    parent: ObservationHandle,
    turnTrace: ObservationHandle,
  ): void {
    if (!parent) return;
    const key = JSON.stringify([sessionId, turn]);
    completedTurns.delete(key);
    completedTurns.set(key, { sessionId, parent, turnTrace });
    // Bound retained SDK handles across all sessions; older hooks use the standalone fallback.
    if (completedTurns.size > 128) completedTurns.delete(completedTurns.keys().next().value!);
  }
  const openHooks = new Map<string, Map<string, HookObservation>>();
  const compactions = new Map<
    string,
    {
      id: string;
      span: ObservationHandle;
      startTime: Date;
      finish: (update?: Parameters<InstrumentationReporter['endSpan']>[1], at?: Date) => void;
    }
  >();
  const operationSessions = new Map<(reason?: LifecycleEnd) => void, string | undefined>();
  const traceContexts = new Map<string, TraceContext>();

  const media = createMediaTracker(
    ctx,
    config,
    reporter,
    diagnostic,
    (id) => children.get(id)?.parentSessionId,
  );
  const { mediaOptions, afterMedia, setMessageInput, drainMedia } = media;
  ctx.on(contextEvent, (sessionId, context) => {
    traceContexts.delete(sessionId);
    try {
      // Snapshot at submission, not trace creation: the host may reuse or
      // mutate its request object before the next event opens the trace.
      const { userId, tags, traceparent, metadata } = context;
      const snapshot = {
        userId,
        tags,
        traceparent,
        metadata: metadata === undefined ? undefined : snapshotMetadata(metadata),
      };
      traceContexts.set(sessionId, reporter.mask(JSON.parse(JSON.stringify(snapshot))));
    } catch {
      // Never include caller data or serialization errors in diagnostics.
      console.error(`[${diagnostic}] invalid request context; ignoring context`);
    }
  });

  function openTrace(
    sessionId: string | undefined,
    metadata?: Record<string, unknown>,
    startTime?: Date,
  ) {
    const pending = sessionId ? pendingTurns.get(sessionId) : undefined;
    const context = pending
      ? pending.context
      : sessionId
        ? traceContexts.get(sessionId)
        : undefined;
    if (sessionId && !pending) traceContexts.delete(sessionId);
    return reporter.openTrace({ name: config.traceName, sessionId, metadata, context, startTime });
  }

  function rootSessionId(sessionId: string | undefined): string | undefined {
    while (sessionId && children.has(sessionId))
      sessionId = children.get(sessionId)?.parentSessionId;
    return sessionId;
  }

  function noteError(sessionId: string | undefined): void {
    const id = rootSessionId(sessionId);
    const state = id ? sessions.get(id) : undefined;
    if (state) state.hadErrors = true;
  }

  function closeHooks(sessionId: string, legacyOnly = false): void {
    const pending = openHooks.get(sessionId);
    for (const [key, hook] of pending ?? []) {
      // Per-execution IDs allow results after turn closure without colliding with the next turn.
      if (legacyOnly && hook.persistent) continue;
      const update = { level: 'WARNING' as const, statusMessage: 'hook result not observed' };
      reporter.endSpan(hook.span, update);
      reporter.endSpan(hook.root ?? null, update);
      pending?.delete(key);
    }
    if (pending?.size === 0) openHooks.delete(sessionId);
  }

  /**
   * The trace an observation for `sessionId` belongs to: the session's open
   * turn trace, else a per-session one-off trace shared by that session's
   * out-of-turn calls (between-turn maintenance like compaction, sessions
   * that started before the plugin loaded) so those observations stay in one
   * trace instead of fragmenting per call. The next `turn/start` replaces it.
   * Session-less hand-built calls get one trace each — there is no key to
   * cache under. Subagent child sessions resolve through their parent chain
   * (a tree by construction) to the root trace.
   */
  function traceFor(sessionId: string | undefined): ObservationHandle {
    const id = rootSessionId(sessionId);
    const existing = id ? sessions.get(id) : undefined;
    if (existing) return existing.trace;
    const pending = id ? pendingTurns.get(id) : undefined;
    const turn = pending?.turn;

    if (id && inbox.has(id)) {
      const trace = inbox.startTurn(id, turn, pending?.startTime);
      if (trace) pendingTurns.delete(id);
      return trace;
    }
    const trace = openTrace(id, turn === undefined ? undefined : { turn }, pending?.startTime);
    if (id) pendingTurns.delete(id);
    // hasInput starts true: one-offs never take a turn's first-message input.
    if (trace && id) sessions.set(id, { trace, hasInput: turn === undefined, turn });
    return trace;
  }

  /**
   * The observation a generation/span for `sessionId` parents under: the
   * child's own `subagent` span when there is one, else the turn trace.
   */
  function parentFor(sessionId: string | undefined): ObservationHandle {
    const child = sessionId ? children.get(sessionId) : undefined;
    return child?.span ?? traceFor(sessionId);
  }

  const inbox = trackInbox(
    ctx,
    config,
    reporter,
    diagnostic,
    afterMedia,
    traceContexts,
    sessions,
    parentFor,
  );
  const { endTurn, suspendTasks } = inbox;
  // ------------------------------------------------------------------
  // Subagent child sessions: session/created precedes both subagent/start
  // and the child's first generation, and the durable header already links
  // child → parent (verified against dsh-subagent@0.1.6-alpha.2).
  // ------------------------------------------------------------------
  ctx.on('session/created', (session) => {
    const parentSessionId: string | undefined = session.header.parentSession;
    if (!parentSessionId) return;
    const childId: string = session.id;
    // Parent under the enclosing delegation tool span only when it is unique;
    // concurrent tools have no reliable stack-top ordering, so use the known
    // parent subagent/root instead of attributing the child to an arbitrary tool.
    const openTools = tools.openSpans(parentSessionId) ?? [];
    const parentObservation =
      (openTools.length === 1 ? openTools[0] : undefined) ??
      children.get(parentSessionId)?.span ??
      traceFor(parentSessionId);
    const span = reporter.startSpan(parentObservation, {
      name: 'subagent',
      asType: 'agent',
      metadata: {
        childSessionId: childId,
        delegationDepth: session.header.delegationDepth,
      },
    });
    children.set(childId, {
      parentSessionId,
      span,
      started: false,
      hasInput: false,
      turnTrace:
        children.get(parentSessionId)?.turnTrace ??
        sessions.get(rootSessionId(parentSessionId) ?? '')?.trace,
    });
  });

  ctx.on('subagent/start', (info) => {
    const child = children.get(info.id);
    if (!child) return; // remote (ACP) runs have no local session — nothing to nest
    child.started = true;
    reporter.updateSpan(child.span, {
      metadata: { provider: info.provider, local: info.local, runId: info.runId },
    });
  });

  ctx.on('subagent/end', (info) => {
    const child = children.get(info.id);
    if (!child) return;
    // A background child can finish after the parent moved to another turn.
    // Only mark the root that was active when this child was created.
    if (
      info.stopReason === 'error' &&
      sessions.get(rootSessionId(info.id) ?? '')?.trace === child.turnTrace
    )
      noteError(info.id);
    children.delete(info.id);
    afterMedia(child.span, (endedAt) =>
      reporter.endSpan(
        child.span,
        {
          output: {
            stopReason: info.stopReason,
            ...(config.captureContent ? { lastAssistantMessage: info.lastAssistantMessage } : {}),
          },
          level:
            info.stopReason === 'error'
              ? 'ERROR'
              : info.stopReason === 'aborted'
                ? 'WARNING'
                : 'DEFAULT',
        },
        endedAt,
      ),
    );
  });

  // ------------------------------------------------------------------
  // Turn lifecycle: native tasks keep their root across turns; other sessions
  // open one trace per turn. Subagents stay under their parent's trace.
  // ------------------------------------------------------------------
  ctx.on('session/event', (session, event) => {
    const sessionId: string = session.id;
    const hookEvent: { type: string; data: unknown } = event;
    if (hookEvent.type === 'hook/invoked') {
      const data = hookEvent.data;
      if (!isHookInvoked(data)) return;
      const pending = openHooks.get(sessionId) ?? new Map<string, HookObservation>();
      const key = data.invocationId ? `run:${data.invocationId}` : `handler:${data.handlerId}`;
      if (pending.has(key)) {
        reporter.endSpan(pending.get(key)?.span ?? null, {
          level: 'WARNING',
          statusMessage: 'hook result not observed',
        });
      }
      const previous = pending.get(key);
      if (previous?.root) reporter.endSpan(previous.root, { level: 'WARNING' });
      const child = children.get(sessionId);
      const inTurn = child
        ? child.turn === data.turn
        : (sessions.get(sessionId)?.turn ?? pendingTurns.get(sessionId)?.turn) === data.turn;
      const completed =
        data.invocationId && !inTurn
          ? completedTurns.get(JSON.stringify([sessionId, data.turn]))
          : undefined;
      const root =
        data.invocationId && !inTurn && !completed
          ? // A late hook must not consume context queued for the next turn.
            reporter.openTrace({
              name: config.traceName,
              sessionId,
              metadata: { turn: data.turn, detachedHook: true },
            })
          : undefined;
      const tool = data.callId ? tools.call(sessionId, data.callId) : undefined;
      const hookName = config.captureContent ? reporter.mask({ name: data.name }).name : undefined;
      const span = reporter.startSpan(
        completed?.parent ??
          (root === undefined
            ? tool?.turn === data.turn
              ? tool.span
              : parentFor(sessionId)
            : root),
        {
          name: `hook:${data.point}${hookName ? `:${hookName}` : ''}`,
          input: config.captureContent ? data.input : undefined,
          metadata: {
            turn: data.turn,
            point: data.point,
            dialect: data.dialect,
            matcher: data.matcher,
            handlerId: data.handlerId,
            ...(data.invocationId ? { invocationId: data.invocationId } : {}),
            ...(data.callId ? { callId: data.callId } : {}),
            ...(config.captureContent && data.name ? { name: data.name } : {}),
          },
        },
      );
      pending.set(key, {
        span,
        root,
        turn: data.turn,
        point: data.point,
        handlerId: data.handlerId,
        persistent: !!data.invocationId,
        callId: data.callId,
        turnTrace: completed
          ? completed.turnTrace
          : root === undefined
            ? (child?.turnTrace ?? sessions.get(sessionId)?.trace)
            : undefined,
      });
      openHooks.set(sessionId, pending);
      return;
    }
    if (hookEvent.type === 'hook/result') {
      const data = hookEvent.data;
      if (!isHookResult(data)) return;
      const pending = openHooks.get(sessionId);
      const key = data.invocationId ? `run:${data.invocationId}` : `handler:${data.handlerId}`;
      const hook = pending?.get(key);
      if (
        !hook ||
        hook.handlerId !== data.handlerId ||
        hook.turn !== data.turn ||
        hook.point !== data.point ||
        (data.callId !== undefined && hook.callId !== data.callId)
      )
        return;
      const span = hook.span;
      const failed = data.outcome
        ? data.outcome === 'failed' || data.outcome === 'timed-out'
        : data.exitCode === undefined || (data.exitCode !== 0 && data.exitCode !== 2);
      const level: ObservationLevel = failed
        ? 'ERROR'
        : data.outcome === 'cancelled' || ['block', 'deny', 'stop'].includes(data.decision)
          ? 'WARNING'
          : 'DEFAULT';
      if (span) {
        const processOutput: Record<string, string> = {};
        const truncation: Record<string, boolean> = {};
        if (config.captureContent) {
          const masked = reporter.mask({
            stdout: data.stdout,
            stderr: data.stderr,
            stderrSummary: data.stderrSummary,
          });
          for (const [field, text] of Object.entries(masked)) {
            if (text === undefined) continue;
            processOutput[field] = text.slice(0, 4096);
            truncation[`${field}Truncated`] = text.length > 4096;
          }
        }
        if (failed && sessions.get(rootSessionId(sessionId) ?? '')?.trace === hook.turnTrace)
          noteError(sessionId);
        reporter.endSpan(span, {
          output: {
            decision: data.decision,
            ...(data.outcome ? { outcome: data.outcome } : {}),
            ...(data.signal ? { signal: data.signal } : {}),
            exitCode: data.exitCode,
            ...(config.captureContent ? { result: data.result, ...processOutput } : {}),
          },
          level,
          metadata: { durationMs: data.durationMs, ...truncation },
        });
      }
      reporter.endSpan(hook.root ?? null, { level });
      pending?.delete(key);
      if (pending?.size === 0) openHooks.delete(sessionId);
      return;
    }
    if (event.type === 'turn/end' || event.type === 'turn/start') tools.endTurn(sessionId);
    if (event.type === 'turn/end') closeHooks(sessionId, true);
    // The parent's catalog fact names a direct child; the name is how send_message addresses it.
    if (event.type === 'subagent/catalog') {
      if (config.captureContent && 'name' in event.data)
        reporter.updateSpan(children.get(event.data.childId)?.span ?? null, {
          metadata: { subagentName: event.data.name },
        });
      return;
    }
    const child = children.get(sessionId);
    if (child && !event.type.startsWith('compaction/')) {
      if (event.type === 'turn/start') child.turn = event.data.turn;
      if (event.type === 'turn/end') {
        rememberTurn(sessionId, event.data.turn, child.span, child.turnTrace ?? null);
        child.turn = undefined;
      }
      // The delegated prompt (the child's first user/message) is the
      // subagent span's input; the descriptor enriches the span name.
      if (event.type === 'user/message' && !child.hasInput && config.captureContent) {
        setMessageInput(child.span, event.data.content, sessionId);
        child.hasInput = true;
      } else if (event.type === 'subagent/descriptor') {
        // The label is the delegation's model-authored description — content.
        reporter.updateSpan(child.span, {
          name:
            config.captureContent && event.data.label
              ? `subagent: ${event.data.label}`
              : 'subagent',
          metadata: { mode: event.data.mode, provider: event.data.provider },
        });
      }
      return;
    }
    switch (event.type) {
      case 'compaction/start': {
        compactions.get(sessionId)?.finish();
        const standalone =
          event.data.turn === null && !sessions.has(sessionId) && !children.has(sessionId);
        const parent = parentFor(sessionId);
        const root = standalone ? sessions.get(sessionId) : undefined;
        const startTime = new Date(event.time);
        const span = reporter.startSpan(parent, {
          name: 'compaction',
          startTime,
          metadata: {
            compactionId: event.data.compactionId,
            sourceCommandId: event.data.sourceCommandId,
          },
        });
        const close = (terminatedBy: LifecycleEnd = 'plugin_unloaded') =>
          finish({ level: 'WARNING', metadata: { terminatedBy } });
        const finish = (
          update: Parameters<InstrumentationReporter['endSpan']>[1] = {
            level: 'WARNING',
            metadata: { terminatedBy: 'superseded' },
          },
          at = new Date(),
        ) => {
          compactions.delete(sessionId);

          operationSessions.delete(close);
          reporter.endSpan(span, update, at);
          if (root && sessions.get(sessionId) === root) {
            sessions.delete(sessionId);
            endTurn(root, update, at);
          }
        };
        compactions.set(sessionId, { id: event.data.compactionId, span, startTime, finish });

        operationSessions.set(close, sessionId);
        break;
      }
      case 'compaction/summary': {
        const entry = compactions.get(sessionId);
        if (!entry || entry.id !== event.data.compactionId) break;
        const output = config.captureContent
          ? boundPayload(
              event.data.summary,
              newPayloadBudget(config.maxPayloadBytes ?? 4 * 1024 * 1024),
              reporter,
            )
          : undefined;
        reporter.updateSpan(entry.span, {
          output,
          metadata: {
            model: event.data.model,
            provider: event.data.provider,
            shadowedRange: event.data.shadowedRange,
            shadowedTokenCount: event.data.shadowedTokenCount,
          },
        });
        // The producer identifies calls already captured by llm/stream; count only external calls here.
        if (!event.data.llmStreamCall) {
          const generation = reporter.startGeneration(entry.span, {
            name: 'llm-call [compaction]',
            model: event.data.model,
            provider: event.data.provider,
            startTime: entry.startTime,
            metadata: { purpose: 'compaction', source: 'compaction/summary' },
          });
          reporter.endGeneration(
            generation,
            {
              output:
                config.captureContent && event.data.rawOutput
                  ? boundPayload(
                      event.data.rawOutput,
                      newPayloadBudget(config.maxPayloadBytes ?? 4 * 1024 * 1024),
                      reporter,
                    )
                  : output,
              usage: event.data.usage,
            },
            new Date(event.time),
          );
        }
        break;
      }
      case 'compaction/end': {
        const entry = compactions.get(sessionId);
        if (entry?.id === event.data.compactionId) {
          if (event.data.error) noteError(sessionId);
          entry.finish(
            {
              level: event.data.error ? 'ERROR' : 'DEFAULT',
              statusMessage: event.data.error
                ? contentMessage(config, event.data.error)
                : undefined,
              metadata: { endReason: event.data.error ? 'error' : 'completed' },
            },
            new Date(event.time),
          );
        }
        break;
      }
      case 'turn/start': {
        // A leftover entry is either a between-turns one-off trace or a turn
        // whose `turn/end` was never seen (crash-orphaned): end and replace
        // it — v5 spans only export on end, so the stale root must close to
        // keep what it already recorded.
        closeHooks(sessionId, true);
        const stale = sessions.get(sessionId);
        if (stale)
          endTurn(stale, {
            output: stale.lastAssistantText,
            level: 'WARNING',
            metadata: { terminatedBy: 'superseded' },
          });
        inbox.clearInputs(sessionId);
        sessions.delete(sessionId);
        pendingTurns.set(sessionId, {
          turn: event.data.turn,
          startTime: new Date(event.time),
          context: inbox.has(sessionId) ? undefined : traceContexts.get(sessionId),
        });
        // Ordinary turns consume request context at start, even if they remain empty.
        if (!inbox.has(sessionId)) traceContexts.delete(sessionId);
        break;
      }
      case 'user/message': {
        if (pendingTurns.has(sessionId)) traceFor(sessionId);
        const state = sessions.get(sessionId);
        if (state && !state.hasInput && config.captureContent) {
          setMessageInput(state.trace, event.data.content, sessionId);
          state.hasInput = true;
        }
        break;
      }
      case 'assistant/message': {
        if (pendingTurns.has(sessionId)) traceFor(sessionId);
        const state = sessions.get(sessionId);
        if (state && config.captureContent) {
          state.lastAssistantText = messageText(event.data.message) ?? state.lastAssistantText;
        }
        break;
      }
      case 'turn/end': {
        if (
          pendingTurns.has(sessionId) &&
          (inbox.has(sessionId) || event.data.reason.kind !== 'completed')
        )
          traceFor(sessionId);
        pendingTurns.delete(sessionId);
        const state = sessions.get(sessionId);
        if (state) {
          sessions.delete(sessionId);
          rememberTurn(sessionId, event.data.turn, state.trace, state.trace);
          // Native task roots stay open until the A2A terminal signal.
          endTurn(state, {
            output: state.lastAssistantText,
            level:
              event.data.reason.kind === 'error'
                ? 'ERROR'
                : ['aborted', 'blocked', 'max-tokens', 'interrupted'].includes(
                      event.data.reason.kind,
                    )
                  ? 'WARNING'
                  : 'DEFAULT',
            statusMessage:
              event.data.reason.kind === 'error'
                ? contentMessage(config, event.data.reason.error.message)
                : undefined,
            metadata: {
              turn: event.data.turn,
              endReason: event.data.reason.kind,
              ...(state.hadErrors ? { hadErrors: true } : {}),
              ...(event.data.reason.kind === 'error'
                ? { errorCode: event.data.reason.error.code }
                : {}),
            },
          });
        }
        break;
      }
    }
  });

  ctx.on('session/disposed', (session) => {
    const sessionId: string = session.id;
    for (const close of [...operationSessions.keys()]) {
      if (operationSessions.get(close) === sessionId) close('session_disposed');
    }
    const child = children.get(sessionId);
    if (child && !child.started) {
      // Activation rollback disposes the session without subagent/start/end.
      children.delete(sessionId);
      afterMedia(child.span, (endedAt) =>
        reporter.endSpan(
          child.span,
          { level: 'WARNING', statusMessage: 'subagent activation rolled back' },
          endedAt,
        ),
      );
    }
    closeHooks(sessionId);
    const state = sessions.get(sessionId);
    sessions.delete(sessionId);
    traceContexts.delete(sessionId);
    pendingTurns.delete(sessionId);
    inbox.dispose(sessionId);
    for (const [key, completed] of completedTurns) {
      if (completed.sessionId === sessionId) completedTurns.delete(key);
    }
    tools.dispose(sessionId);
    // End an abandoned root (crash-orphaned turn or between-turns one-off
    // trace) — v5 spans only export on end, so dropping it open would lose
    // everything it recorded.
    if (state)
      endTurn(state, {
        output: state.lastAssistantText,
        level: 'WARNING',
        metadata: { terminatedBy: 'session_disposed' },
      });
    suspendTasks(sessionId);
    // Children: keep the entry — background/continuable subagents dispose
    // their session BEFORE subagent/end fires, and the span's close must ride
    // subagent/end (disposing first would either leak the span or close it
    // with a bogus WARNING, the latter seen on a healthy run in a real
    // trace). A crashed run leaves the span open — it never exports.
  });

  const operations = { operationSessions, media, parentFor, noteError };
  trackModelCalls(ctx, config, reporter, operations, (id) => compactions.get(id)?.span);
  const tools = trackTools(
    ctx,
    config,
    reporter,
    operations,
    diagnostic,
    (id) => children.get(id)?.turn ?? sessions.get(id)?.turn,
  );
  if (contextEvent === 'langfuse/context' || mediaOptions.enabled) {
    ctx.on('session/flush', async (session) => {
      await drainMedia(session.id);
      if (contextEvent === 'langfuse/context') await reporter.flush();
    });
  }

  // Lifecycle: this cordis fork has no ready/dispose events — cleanup rides
  // the fiber unload via ctx.effect() (shutdown() chains behind the lazy
  // import, so a still-importing SDK is never shut down mid-construction).
  ctx.effect(() => {
    return async () => {
      const endedAt = new Date();
      for (const close of operationSessions.keys()) close('plugin_unloaded');
      for (const sessionId of openHooks.keys()) closeHooks(sessionId);
      await drainMedia();
      // End every tracked observation still open before shutting the exporter
      // down — v5 spans only export on end, so unloading mid-turn (profile
      // reload) would otherwise silently drop them.
      for (const state of sessions.values())
        endTurn(
          state,
          {
            output: state.lastAssistantText,
            level: 'WARNING',
            metadata: { terminatedBy: 'plugin_unloaded' },
          },
          endedAt,
        );
      suspendTasks();
      await drainMedia();
      for (const child of children.values())
        reporter.endSpan(
          child.span,
          { level: 'WARNING', metadata: { terminatedBy: 'plugin_unloaded' } },
          endedAt,
        );
      sessions.clear();
      pendingTurns.clear();
      inbox.clear();
      completedTurns.clear();
      traceContexts.clear();
      children.clear();
      tools.clear();
      await reporter.shutdown();
    };
  });

  // Returning the init promise folds the lazy SDK import into this fiber's
  // load transition: cordis awaits a plugin callback's thenable, so a boot
  // that awaits plugin readiness can never observe the import window.
  return reporter.ready;
}
