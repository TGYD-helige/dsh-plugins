import type { Context, Events } from '@deepseek-ai/cordis';
import type { CollectorConfig, ObservationHandle } from './collector.js';
import { displayBlocks } from './media.js';
import { contentMessage, type LifecycleEnd, type OperationTracker } from './observation.js';
import { boundPayload, newPayloadBudget } from './payload.js';
import type { InstrumentationReporter, ObservationLevel } from './types.js';

/** Cancelled or declined tool calls (dsh-tools codes plus dsh-policy denials): WARNING, not a run error. */
const DECLINED_TOOL_CODES = new Set([
  'ABORTED',
  'ABORTED_BEFORE_DISPATCH',
  'APPROVAL_REJECTED',
  'APPROVAL_CANCELLED',
  'POLICY_DENIED',
]);

/** Tool argument keys worth surfacing in a span name, in priority order. */
const ARG_SUMMARY_KEYS = [
  'path',
  'file_path',
  'filePath',
  'command',
  'description',
  'query',
  'name',
  'url',
  'instruction',
];

/** A short argument summary for span names: the first matching key's first line, trimmed and capped. */
function toolCallSummary(args: unknown): string | undefined {
  if (args === null || typeof args !== 'object' || Array.isArray(args)) return undefined;
  for (const key of ARG_SUMMARY_KEYS) {
    const value = (args as Record<string, unknown>)[key];
    if (typeof value !== 'string') continue;
    const first = value.split('\n', 1)[0].trim();
    if (first.length > 0) return first.slice(0, 80);
  }
  return undefined;
}

export function trackTools(
  ctx: Context,
  config: CollectorConfig,
  reporter: InstrumentationReporter,
  { operationSessions, parentFor, noteError, media }: OperationTracker,
  diagnostic: string,
  turnFor: (id: string) => number | undefined,
) {
  const { mediaOptions, mediaSessions, trackMedia } = media;
  /** Per-session stack of currently open tool pipeline spans (for subagent parenting). */
  const openToolSpans = new Map<string, ObservationHandle[]>();
  const toolCalls = new Map<string, Map<string, { span: ObservationHandle; turn?: number }>>();
  const toolResults = new WeakMap<
    object,
    (result: Parameters<Events['tools/result']>[1]) => void
  >();
  // ------------------------------------------------------------------
  // Span per tool pipeline, including pre/post hooks and denied calls.
  // Open spans are tracked per session
  // so a subagent span opened mid-dispatch (foreground delegation) parents
  // under the enclosing tool span.
  // ------------------------------------------------------------------
  ctx.on(
    'tools/pre-execute',
    (exec, next) => {
      const sessionId = exec.agent?.id;
      const parent = parentFor(sessionId);
      // An agent-less dispatch's trace root has no session lifecycle to close
      // it — it rides this dispatch's (same one-off rule as llm/stream).
      const oneOffRoot = sessionId ? null : parent;
      // Argument summaries are argument content — they ride captureContent.
      const maxPayloadBytes = config.maxPayloadBytes ?? 4 * 1024 * 1024;
      const inputBudget = newPayloadBudget(maxPayloadBytes);
      const args = config.captureContent
        ? boundPayload(exec.arguments, inputBudget, reporter)
        : undefined;
      const argSummary = config.captureContent ? toolCallSummary(args) : undefined;
      const span = reporter.startSpan(parent, {
        name: `tool:${exec.name}${argSummary ? ` [${argSummary}]` : ''}`,
        asType: 'tool',
        input: args,
        metadata: { callId: exec.callId, toolName: exec.name },
      });
      if (sessionId && span) {
        openToolSpans.set(sessionId, [...(openToolSpans.get(sessionId) ?? []), span]);
        const calls = toolCalls.get(sessionId) ?? new Map();
        calls.set(exec.callId, {
          span,
          turn: turnFor(sessionId),
        });
        toolCalls.set(sessionId, calls);
      }
      let closed = false;
      const closeTool = (terminatedBy: LifecycleEnd = 'plugin_unloaded') =>
        finishTool({
          level: 'WARNING',
          statusMessage:
            terminatedBy === 'session_disposed'
              ? 'session disposed during tool call'
              : 'plugin unloaded during tool call',
          metadata: { terminatedBy },
        });
      function finishTool(
        update: NonNullable<Parameters<InstrumentationReporter['endSpan']>[1]>,
        display?: Promise<unknown>,
      ): void {
        if (closed) return;
        closed = true;
        const endedAt = new Date();

        operationSessions.delete(closeTool);
        toolResults.delete(exec);
        if (sessionId && toolCalls.get(sessionId)?.get(exec.callId)?.span === span) {
          const calls = toolCalls.get(sessionId)!;
          calls.delete(exec.callId);
          if (!calls.size) toolCalls.delete(sessionId);
        }
        if (sessionId && span) {
          const remaining = (openToolSpans.get(sessionId) ?? []).filter((s) => s !== span);
          if (remaining.length) openToolSpans.set(sessionId, remaining);
          else openToolSpans.delete(sessionId);
        }
        const end = (output = update.output) => {
          const outputBudget = newPayloadBudget(maxPayloadBytes);
          const bounded =
            output === undefined ? undefined : boundPayload(output, outputBudget, reporter);
          const statusBudget = newPayloadBudget(maxPayloadBytes);
          const status =
            update.statusMessage === undefined
              ? undefined
              : boundPayload(update.statusMessage, statusBudget, reporter);
          reporter.endSpan(
            span,
            {
              ...update,
              output: bounded,
              statusMessage: typeof status === 'string' ? status : undefined,
              metadata: {
                ...update.metadata,
                truncated:
                  inputBudget.truncated ||
                  outputBudget.truncated ||
                  statusBudget.truncated ||
                  undefined,
              },
            },
            endedAt,
          );
          reporter.endSpan(oneOffRoot, {}, endedAt);
        };
        if (display)
          trackMedia(
            display.then(end).catch((error) => {
              console.error(`[${diagnostic}] media projection failed:`, error);
              end();
            }),
            mediaSessions(sessionId),
          );
        else end();
      }

      operationSessions.set(closeTool, sessionId);
      toolResults.set(exec, (result) => {
        if (closed) return;
        const info = result.isError ? result.error.info : undefined;
        const declined = info !== undefined && DECLINED_TOOL_CODES.has(info.code);
        if (result.isError && !declined) noteError(sessionId);
        const update = {
          output: config.captureContent ? result.content : undefined,
          level: (!result.isError ? 'DEFAULT' : declined ? 'WARNING' : 'ERROR') as ObservationLevel,
          statusMessage: result.isError ? contentMessage(config, result.error.message) : undefined,
          metadata: { errorCode: info?.code, errorName: info?.name },
        };
        if (
          span &&
          config.captureContent &&
          result.content.some((block) => block.type === 'image')
        ) {
          finishTool(
            update,
            displayBlocks(result.content, ctx.get('attachments'), mediaOptions, exec.signal),
          );
        } else finishTool(update);
      });
      return next();
    },
    { prepend: true },
  );

  ctx.on('tools/result', (exec, result) => {
    toolResults.get(exec)?.(result);
  });

  return {
    openSpans: (id: string) => openToolSpans.get(id),
    call: (id: string, callId: string) => toolCalls.get(id)?.get(callId),
    endTurn: (id: string) => toolCalls.delete(id),
    dispose(id: string) {
      openToolSpans.delete(id);
      toolCalls.delete(id);
    },
    clear() {
      openToolSpans.clear();
      toolCalls.clear();
    },
  };
}
