import type { Context } from '@deepseek-ai/cordis';
import type { FinishReason, GenerateOptions, StreamChunk, TokenUsage } from '@deepseek-ai/dsh-llm';
import type { CollectorConfig, ObservationHandle } from './collector.js';
import { displayBlocks } from './media.js';
import { contentMessage, type LifecycleEnd, type OperationTracker } from './observation.js';
import { boundPayload, newPayloadBudget, type PayloadBudget, takePayloadText } from './payload.js';
import type { InstrumentationReporter, ObservationLevel } from './types.js';

const messageOf = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

// dsh-llm ≤0.1.0 exported this shared predicate from './message'; 0.1.2
// removed it without a replacement (0.1.3 keeps per-package private copies),
// so the TTFT rule lives here: the first real token is a non-empty
// text/reasoning delta or a tool-call delta with content — block boundaries,
// usage frames and empty heartbeat deltas are not completions.
const isTokenDelta = (chunk: StreamChunk): boolean =>
  ((chunk.type === 'text-delta' || chunk.type === 'reasoning-delta') && chunk.text !== '') ||
  (chunk.type === 'tool-call-delta' && (chunk.argumentsDelta !== '' || chunk.name !== undefined));

/**
 * Langfuse model parameters: only the request fields actually set, coerced to
 * the v5 value type (`string | number` — the stop list serializes). Stop
 * sequences are arbitrary request strings — content, not metadata — so under
 * `captureContent: false` they collapse to a count.
 */
function modelParametersOf(
  options: GenerateOptions,
  captureContent: boolean,
): Record<string, string | number> | undefined {
  const params = Object.fromEntries(
    Object.entries({
      temperature: options.temperature,
      maxTokens: options.maxTokens,
      stop: captureContent && options.stop ? JSON.stringify(options.stop) : undefined,
      stopCount: captureContent ? undefined : options.stop?.length,
      reasoningEffort: options.reasoningEffort,
      // Narrowing predicate: drops the undefined-valued keys for the type
      // checker too (dsh-llm ≥0.1.2 resolves its branded ids for real —
      // dsh-brand became a runtime dependency — so the unfiltered union no
      // longer collapses to any).
    }).filter((entry): entry is [string, string | number] => entry[1] !== undefined),
  );
  return Object.keys(params).length > 0 ? params : undefined;
}

/**
 * The loop-built request as Langfuse input: every current/future option except
 * the non-JSON-safe AbortSignal when content capture is on, counts otherwise.
 */
function requestBodyOf(options: GenerateOptions, captureContent: boolean): Record<string, unknown> {
  if (!captureContent) {
    return {
      messageCount: options.messages.length,
      hasSystem: options.system !== undefined,
      toolCount: options.tools?.length,
    };
  }
  const { signal: _, ...body } = options;
  return body;
}

/** Keep only whole chunks that fit; stream accounting still processes every original chunk. */
function capturePayloadChunk(
  chunk: StreamChunk,
  chunks: StreamChunk[],
  budget: PayloadBudget,
): void {
  if (budget.remaining <= 0) {
    budget.truncated = true;
    return;
  }
  let serialized: string;
  try {
    serialized = JSON.stringify(chunk) ?? '';
  } catch {
    chunks.length = 0;
    budget.truncated = true;
    budget.remaining = 0;
    return;
  }
  // Account for the final raw array too: [] around the first chunk and one
  // comma per additional retained chunk, after redaction has changed lengths.
  const bytes = Buffer.byteLength(serialized) + (chunks.length === 0 ? 2 : 1);
  if (bytes > budget.remaining) {
    // Partial groups are unsafe: a retained prefix may be a secret fragment.
    chunks.length = 0;
    budget.truncated = true;
    budget.remaining = 0;
    return;
  }
  chunks.push(chunk);
  budget.remaining -= bytes;
}

/** Append only while the full assembled text fits; otherwise drop the whole channel. */
function appendAssembledText(current: string, delta: string, budget: PayloadBudget): string {
  const bytes = Buffer.byteLength(delta);
  if (bytes > budget.remaining) {
    budget.truncated = true;
    budget.remaining = 0;
    return '';
  }
  budget.remaining -= bytes;
  return current + delta;
}

interface CapturedToolCall {
  id: string;
  type: 'function';
  function: { name: string; arguments: string };
}

/** Charge the whole tool-call envelope, not only its argument text. */
function captureToolCall(
  call: CapturedToolCall,
  calls: CapturedToolCall[],
  budget: PayloadBudget,
): void {
  if (budget.remaining <= 0) {
    budget.truncated = true;
    return;
  }
  const envelope = {
    ...call,
    function: { ...call.function, arguments: '' },
  };
  const bytes = Buffer.byteLength(JSON.stringify(envelope));
  if (bytes > budget.remaining) {
    budget.truncated = true;
    budget.remaining = 0;
    return;
  }
  budget.remaining -= bytes;
  calls.push({
    ...call,
    function: {
      ...call.function,
      arguments: takePayloadText(call.function.arguments, budget),
    },
  });
}

/** Generation names carry the reply's first non-empty line (capped) for list readability. */
function enhanceWithFirstLine(base: string, text: string): string | undefined {
  const firstLine = text
    .split('\n')
    .map((line) => line.trim())
    .find((line) => line.length > 0);
  if (!firstLine) return undefined;
  return `${base} [${firstLine.length > 80 ? `${firstLine.slice(0, 79)}…` : firstLine}]`;
}

/** Redact each complete block before exporting fragments that could reconstruct a secret. */
function redactChunks(chunks: StreamChunk[], reporter: InstrumentationReporter): StreamChunk[] {
  const groups = new Map<string, { text: string; positions: number[] }>();
  for (const [position, chunk] of chunks.entries()) {
    if (
      chunk.type !== 'text-delta' &&
      chunk.type !== 'reasoning-delta' &&
      chunk.type !== 'tool-call-delta'
    )
      continue;
    const key = `${chunk.type}:${chunk.index}`;
    const group = groups.get(key) ?? { text: '', positions: [] };
    group.text += chunk.type === 'tool-call-delta' ? chunk.argumentsDelta : chunk.text;
    group.positions.push(position);
    groups.set(key, group);
  }
  const output = [...chunks];
  for (const group of groups.values()) {
    const masked = reporter.mask(group.text);
    if (masked === group.text) continue;
    // Sensitive content changes, but the record count/type/index remain.
    for (const [index, position] of group.positions.entries()) {
      const chunk = chunks[position];
      const text = index === 0 ? masked : '';
      if (chunk.type === 'text-delta' || chunk.type === 'reasoning-delta')
        output[position] = { ...chunk, text };
      else if (chunk.type === 'tool-call-delta')
        output[position] = { ...chunk, argumentsDelta: text };
    }
  }
  return output;
}

export function trackModelCalls(
  ctx: Context,
  config: CollectorConfig,
  reporter: InstrumentationReporter,
  { operationSessions, parentFor, noteError, media }: OperationTracker,
  compactionSpan: (id: string) => ObservationHandle | undefined,
) {
  const { mediaOptions, enrichInput, afterMedia } = media;
  // ------------------------------------------------------------------
  // Generation per LLM call. The waterfall is SYNCHRONOUS (cordis returns
  // the outermost listener's return value as the stream), so the listener
  // must not be async — it returns an async-generator tee instead.
  // ------------------------------------------------------------------
  ctx.on('llm/stream', (options, next) => {
    const parent =
      (options.purpose === 'compaction' && options.sessionId
        ? compactionSpan(options.sessionId)
        : undefined) ?? parentFor(options.sessionId);
    // A session-less call's trace root has no session lifecycle to close it
    // (it is never cached in `sessions`), so it rides this call's: un-ended
    // spans never export in v5 — end it when the call settles.
    const oneOffRoot = options.sessionId ? null : parent;
    const generationName = options.purpose ? `llm-call [${options.purpose}]` : 'llm-call';
    const modelParameters = modelParametersOf(options, config.captureContent);
    const maxPayloadBytes = config.maxPayloadBytes ?? 4 * 1024 * 1024;
    const requestBudget = newPayloadBudget(maxPayloadBytes);
    const rawBudget = newPayloadBudget(maxPayloadBytes);
    const outputBudget = newPayloadBudget(maxPayloadBytes);
    const requestBody = requestBodyOf(options, config.captureContent);
    const input = boundPayload(requestBody, requestBudget, reporter);
    const generation = reporter.startGeneration(parent, {
      name: generationName,
      model: options.model,
      provider: options.provider,
      input,
      modelParameters,
      metadata: {
        purpose: options.purpose,
        requestedModel: options.model,
        requestedProvider: options.provider,
      },
    });
    if (
      generation &&
      config.captureContent &&
      options.messages.some((message) => message.content.some((block) => block.type === 'image'))
    ) {
      const budget = { remaining: mediaOptions.maxBytes };
      enrichInput(
        generation,
        Promise.all(
          options.messages.map(async (message) => ({
            ...message,
            content: await displayBlocks(
              message.content,
              ctx.get('attachments'),
              mediaOptions,
              options.signal,
              budget,
            ),
          })),
        ).then((messages) => {
          const enrichmentBudget = newPayloadBudget(maxPayloadBytes);
          const enriched = boundPayload({ ...requestBody, messages }, enrichmentBudget, reporter);
          requestBudget.truncated ||= enrichmentBudget.truncated;
          return enriched;
        }),
        options.sessionId,
      );
    }

    // The rawest request a plugin can observe: the loop-built GenerateOptions
    // verbatim, pre-adapter (the provider HTTP body is assembled inside the
    // adapter — dsh exposes no seam for it). Nested under the generation,
    // closed alongside it with the same outcome; its output is the collected
    // chunk stream (the raw response at this seam).
    const requestSpan = reporter.startSpan(generation, {
      name: 'llm-request',
      input,
      metadata: { provider: options.provider },
    });
    const rawChunks: StreamChunk[] = [];
    let chunkCount = 0;
    let toolCallCount = 0;

    let text = '';
    let reasoning = '';
    const toolCalls: Array<{
      id: string;
      type: 'function';
      function: { name: string; arguments: string };
    }> = [];
    let usage: TokenUsage | undefined;
    let finish: FinishReason | undefined;
    let providerResponse: unknown;
    let completionStartTime: Date | undefined;
    let thrownMessage: string | undefined;
    const outputBody = () =>
      config.captureContent
        ? toolCalls.length > 0 || reasoning
          ? {
              role: 'assistant',
              ...(text ? { content: text } : {}),
              ...(reasoning ? { thinking: [{ type: 'thinking', content: reasoning }] } : {}),
              ...(toolCalls.length ? { tool_calls: toolCalls } : {}),
            }
          : text || undefined
        : undefined;
    let closed = false;
    const closeCall = (terminatedBy?: LifecycleEnd) => {
      if (closed) return;
      closed = true;
      const endedAt = new Date();

      operationSessions.delete(closeCall);
      const failure =
        finish && (finish.kind === 'error' || finish.kind === 'aborted') ? finish : undefined;
      // No terminal finish chunk (the consumer abandoned the stream or
      // the adapter cut it short): the call's outcome is unknown — mark
      // it instead of posing as a normal completion.
      let level: ObservationLevel = 'DEFAULT';
      let statusMessage: string | undefined;
      if (thrownMessage !== undefined) {
        level = 'ERROR';
        statusMessage = contentMessage(config, thrownMessage);
      } else if (failure) {
        level = failure.kind === 'aborted' ? 'WARNING' : 'ERROR';
        // `failure` is contractually required on error/aborted finishes,
        // but a non-conformant adapter must never turn observability into
        // a generator-level TypeError escaping into the agent loop.
        statusMessage = contentMessage(config, failure.failure?.message ?? 'unknown failure');
      } else if (!finish) {
        level = 'WARNING';
        statusMessage = 'stream closed before the terminal finish chunk';
      }
      // Redact complete grouped deltas before the final serialized bound;
      // streaming capture has already bounded memory and dropped overflow whole.
      const finalRawBudget = newPayloadBudget(maxPayloadBytes);
      const rawOutput = boundPayload(
        reporter.mask(redactChunks(rawChunks, reporter)),
        finalRawBudget,
      );
      rawBudget.truncated ||= finalRawBudget.truncated;
      reporter.endSpan(
        requestSpan,
        {
          output: config.captureContent ? rawOutput : undefined,
          level,
          statusMessage,
          metadata: {
            chunkCount,
            truncated: requestBudget.truncated || rawBudget.truncated || undefined,
          },
        },
        endedAt,
      );
      if (level === 'ERROR') noteError(options.sessionId);
      // A final independent safety bound covers the complete output envelope;
      // an exhausted streaming budget must not erase an otherwise valid prefix.
      const finalOutputBudget = newPayloadBudget(maxPayloadBytes);
      const output = boundPayload(outputBody(), finalOutputBudget, reporter);
      outputBudget.truncated ||= finalOutputBudget.truncated;
      // Partial progress counts on every path: whatever streamed is kept.
      afterMedia(
        generation,
        (endedAt) =>
          reporter.endGeneration(
            generation,
            {
              name: config.captureContent
                ? enhanceWithFirstLine(generationName, reporter.mask(text))
                : undefined,
              output,
              usage,
              completionStartTime,
              level,
              statusMessage,
              metadata: {
                finishReason: finish?.kind,
                providerResponse,
                errorCode: failure?.failure?.code,
                errorStatus: failure?.failure?.status,
                providerRequestId: failure?.failure?.requestId,
                providerRetryAfterMs: failure?.failure?.providerRetryAfterMs,
                incomplete: finish ? undefined : true,
                terminatedBy,
                toolCallCount: toolCallCount > 0 ? toolCallCount : undefined,
                truncated:
                  requestBudget.truncated ||
                  rawBudget.truncated ||
                  outputBudget.truncated ||
                  undefined,
              },
            },
            endedAt,
          ),
        endedAt,
      );
      reporter.endSpan(oneOffRoot, {}, endedAt);
    };

    operationSessions.set(closeCall, options.sessionId);
    let stream: AsyncIterable<StreamChunk>;
    try {
      stream = next();
    } catch (error) {
      thrownMessage = messageOf(error);
      closeCall();
      throw error;
    }

    // Replay unchanged; unload can finish the observation before this iterator settles.
    return (async function* () {
      try {
        for await (const chunk of stream) {
          if (closed) {
            yield chunk;
            continue;
          }
          chunkCount += 1;
          if (config.captureContent) capturePayloadChunk(chunk, rawChunks, rawBudget);
          // TTFT is the first real token — block boundaries, usage frames and
          // empty heartbeat deltas are not completions (the predicate above).
          if (completionStartTime === undefined && isTokenDelta(chunk)) {
            completionStartTime = new Date();
          }
          switch (chunk.type) {
            case 'text-delta':
              if (config.captureContent) text = appendAssembledText(text, chunk.text, outputBudget);
              break;
            case 'reasoning-delta':
              if (config.captureContent)
                reasoning = appendAssembledText(reasoning, chunk.text, outputBudget);
              break;
            case 'block-end':
              if (chunk.block.type === 'tool-call') {
                toolCallCount += 1;
                if (config.captureContent) {
                  if (outputBudget.remaining <= 0) {
                    outputBudget.truncated = true;
                    break;
                  }
                  const envelopeBytes = Buffer.byteLength(
                    JSON.stringify({
                      id: chunk.block.id,
                      type: 'function',
                      function: { name: chunk.block.name, arguments: '' },
                    }),
                  );
                  if (envelopeBytes > outputBudget.remaining) {
                    outputBudget.truncated = true;
                    outputBudget.remaining = 0;
                    break;
                  }
                  captureToolCall(
                    {
                      id: chunk.block.id,
                      type: 'function',
                      function: {
                        name: chunk.block.name,
                        arguments: reporter.mask(chunk.block.arguments),
                      },
                    },
                    toolCalls,
                    outputBudget,
                  );
                }
              }
              break;
            case 'usage':
              usage = chunk.usage;
              break;
            case 'finish':
              finish = chunk.reason;
              // Adapter-owned response facts stay opaque; never guess a served model from a route.
              if (config.captureContent && chunk.replayState)
                providerResponse = boundPayload(
                  chunk.replayState.response,
                  newPayloadBudget(maxPayloadBytes),
                  reporter,
                );
              break;
          }
          yield chunk;
        }
      } catch (error) {
        // The raw message stays local — redaction gates what crosses to
        // Langfuse, and `undefined` (not an empty string) is the no-throw
        // discriminator.
        thrownMessage = messageOf(error);
        throw error;
      } finally {
        closeCall();
      }
    })();
  });
}
