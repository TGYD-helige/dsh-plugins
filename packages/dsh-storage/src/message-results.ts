import { isDeepStrictEqual } from 'node:util';
import type { TypedAttachmentRef } from './archive/attachments.js';
import type { MessageRow } from './types.js';

const attachmentKey = (item: TypedAttachmentRef) => `${item.kind}:${item.ref.attachmentId}`;

export function mergeAttachments(
  current: unknown,
  added: readonly TypedAttachmentRef[],
  baseline?: unknown,
) {
  const combined: TypedAttachmentRef[] = Array.isArray(current) ? [...current] : [];
  const seen = new Set(combined.map(attachmentKey));
  // On retry, a reference carried over from the initial snapshot is not an addition.
  if (Array.isArray(baseline)) for (const item of baseline) seen.add(attachmentKey(item));
  for (const item of added) {
    const key = attachmentKey(item);
    if (!seen.has(key)) {
      seen.add(key);
      combined.push(item);
    }
  }
  return combined;
}

// A replay may revise pending calls but must preserve each completed call exactly once.
export function replayCalls(stored: unknown, incoming: unknown) {
  if (!Array.isArray(stored)) return incoming;
  const completed = new Map<string, Record<string, unknown> | null>();
  for (const call of stored) {
    if (call?.result === undefined && call?.error === undefined) continue;
    if (typeof call.id !== 'string' || completed.has(call.id))
      throw new Error('dsh-storage: ambiguous completed tool call');
    completed.set(call.id, call);
  }
  // Prisma skips undefined fields. Explicitly clear removed pending calls.
  if (!completed.size) return stored.length && incoming === undefined ? [] : incoming;
  let remaining = completed.size;
  const calls = (Array.isArray(incoming) ? incoming : []).map((call) => {
    if (!completed.has(call?.id)) return call;
    const previous = completed.get(call.id);
    if (
      !previous ||
      (previous.name !== undefined && previous.name !== call.name) ||
      (previous.arguments !== undefined && !isDeepStrictEqual(previous.arguments, call.arguments))
    )
      throw new Error('dsh-storage: replay changed a completed tool call');
    completed.set(call.id, null);
    remaining--;
    return {
      ...call,
      ...(previous.result !== undefined ? { result: previous.result } : {}),
      ...(previous.error !== undefined ? { error: previous.error } : {}),
    };
  });
  if (remaining) throw new Error('dsh-storage: replay omitted a completed tool call');
  return calls;
}

export function replayAssistant(row: MessageRow, stored: MessageRow): MessageRow {
  const attachments = stored.metadata?.attachments;
  return {
    ...row,
    toolCalls: replayCalls(stored.toolCalls, row.toolCalls),
    ...(Array.isArray(attachments) && attachments.length
      ? {
          metadata: {
            ...row.metadata,
            attachments: mergeAttachments(row.metadata?.attachments, attachments),
          },
        }
      : {}),
  };
}

// Replay may race a tool completion, never another projection or an archive.
export function canReplayAssistant(previous: MessageRow, fresh: MessageRow) {
  const projection = (row: MessageRow) => {
    const { attachments, ...metadata } = row.metadata ?? {};
    return [row.content, row.createdAt, row.model, row.agentId, row.tokens, row.thoughts, metadata];
  };
  const before = previous.toolCalls ?? [];
  const after = fresh.toolCalls ?? [];
  if (
    !Array.isArray(before) ||
    !Array.isArray(after) ||
    before.length !== after.length ||
    !isDeepStrictEqual(projection(previous), projection(fresh))
  )
    return false;
  let completed = false;
  for (const [index, call] of before.entries()) {
    const current = after[index];
    if (typeof call?.id !== 'string' || !current) return false;
    if (isDeepStrictEqual(call, current)) continue;
    const { result, error, ...identity } = current;
    if ((result === undefined && error === undefined) || !isDeepStrictEqual(call, identity))
      return false;
    completed = true;
  }
  // A concurrent completion may append references, never replace or remove
  // an existing one. Reject attachment-only edits from another projection.
  const original = previous.metadata?.attachments ?? [];
  const current = fresh.metadata?.attachments ?? [];
  if (!completed) return isDeepStrictEqual(original, current);
  return (
    Array.isArray(original) &&
    Array.isArray(current) &&
    original.length <= current.length &&
    original.every((item, i) => isDeepStrictEqual(item, current[i]))
  );
}

// Only independent result changes commute. A replay that replaces a call,
// changes its arguments or edits the same result needs explicit reconciliation.
export function rebaseResults(
  before: unknown,
  original: Record<string, unknown>,
  pending: MessageRow,
  fresh: MessageRow,
): MessageRow | Set<string> | undefined {
  const next = pending.toolCalls;
  const current = fresh.toolCalls;
  if (
    !Array.isArray(before) ||
    !Array.isArray(next) ||
    !Array.isArray(current) ||
    before.length !== next.length
  )
    return;
  // A concurrent replay may reorder calls or remove an unrelated pending one.
  // Match changed calls by unique ID while retaining the fresh array order.
  const positions = new Map<string, number>();
  for (const [i, call] of current.entries()) {
    if (typeof call?.id !== 'string' || positions.has(call.id)) return;
    positions.set(call.id, i);
  }
  const merged = [...current];
  const conflicts = new Set<string>();
  const seen = new Set<string>();
  let hasOutcome = false;
  for (const [i, call] of before.entries()) {
    if (typeof call?.id !== 'string' || seen.has(call.id) || !next[i]) return;
    seen.add(call.id);
    if (isDeepStrictEqual(call, next[i])) continue;
    const { result: _result, error: _error, ...identity } = call;
    const { result, error, ...proposed } = next[i];
    if (!isDeepStrictEqual(identity, proposed)) return;
    hasOutcome = true;
    const position = positions.get(call.id);
    if (position === undefined) {
      conflicts.add(call.id);
      continue;
    }
    const { result: storedResult, error: storedError, ...stored } = current[position];
    if (!isDeepStrictEqual(identity, stored)) conflicts.add(call.id);
    else if (isDeepStrictEqual(call, current[position])) merged[position] = next[i];
    else if (!isDeepStrictEqual(result, storedResult) || !isDeepStrictEqual(error, storedError))
      conflicts.add(call.id);
  }
  if (!hasOutcome) return;
  if (conflicts.size) return conflicts;
  // The backend verified the physical owner. Keep the latest projection
  // and apply only attachment additions from these results.
  const added = pending.metadata?.attachments;
  const row = { ...fresh, toolCalls: merged };
  if (Array.isArray(added) && !isDeepStrictEqual(original.attachments, added)) {
    const current = fresh.metadata?.attachments;
    if (current != null && !Array.isArray(current)) return;
    const attachments = mergeAttachments(current, added, original.attachments);
    if (attachments.length !== (current?.length ?? 0))
      row.metadata = { ...fresh.metadata, attachments };
  }
  return row;
}

// Offline handoff never picks a winner between divergent results.
export function reconcileCalls(raw: unknown, hashed: unknown) {
  if (!Array.isArray(raw) || !Array.isArray(hashed)) throw new Error('Invalid tool calls');
  const legacy = new Map(raw.map((call) => [call?.id, call]));
  const seen = new Set<string>();
  if (raw.length !== hashed.length || legacy.size !== raw.length)
    throw new Error('Different or duplicate tool calls');
  return hashed.map((call) => {
    const old = legacy.get(call?.id);
    if (!old || typeof call?.id !== 'string' || seen.has(call.id))
      throw new Error('Unmatched tool call');
    seen.add(call.id);
    const { result, error, ...identity } = old;
    const { result: other, error: otherError, ...current } = call;
    const legacyOutcome = result !== undefined || error !== undefined;
    const hashedOutcome = other !== undefined || otherError !== undefined;
    if (
      !isDeepStrictEqual(identity, current) ||
      (legacyOutcome && hashedOutcome && !isDeepStrictEqual([result, error], [other, otherError]))
    )
      throw new Error('Conflicting tool call during rollback');
    return legacyOutcome ? old : call;
  });
}
