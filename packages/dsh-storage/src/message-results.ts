import { isDeepStrictEqual } from 'node:util';
import type { TypedAttachmentRef } from './archive/attachments.js';
import type { MessageRow } from './types.js';

export function mergeAttachments(current: unknown, added: readonly TypedAttachmentRef[]) {
  const combined: TypedAttachmentRef[] = Array.isArray(current) ? [...current] : [];
  const seen = new Set(combined.map((a) => `${a.kind}:${a.ref.attachmentId}`));
  for (const item of added) {
    const key = `${item.kind}:${item.ref.attachmentId}`;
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
    before.length !== next.length ||
    current.length !== next.length
  )
    return;
  const merged = [...current];
  const conflicts = new Set<string>();
  let hasOutcome = false;
  for (const [i, call] of before.entries()) {
    if (typeof call?.id !== 'string' || !current[i] || !next[i]) return;
    const { result: _result, error: _error, ...identity } = call;
    const { result: _current, error: _currentError, ...stored } = current[i];
    if (!isDeepStrictEqual(identity, stored)) return;
    if (isDeepStrictEqual(call, next[i])) continue;
    const { result: _next, error: _nextError, ...proposed } = next[i];
    if (!isDeepStrictEqual(identity, proposed)) return;
    hasOutcome = true;
    if (isDeepStrictEqual(_next, _current) && isDeepStrictEqual(_nextError, _currentError))
      continue;
    if (isDeepStrictEqual(call, current[i])) merged[i] = next[i];
    else conflicts.add(call.id);
  }
  if (!hasOutcome) return;
  const { attachments: previous, ...prior } = original;
  const { attachments, ...latest } = fresh.metadata ?? {};
  if (!isDeepStrictEqual(prior, latest)) return;
  if (conflicts.size) return conflicts;
  const added = pending.metadata?.attachments;
  const row = { ...fresh, toolCalls: merged };
  if (Array.isArray(added) && !isDeepStrictEqual(previous, added))
    row.metadata = { ...latest, attachments: mergeAttachments(attachments, added) };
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
