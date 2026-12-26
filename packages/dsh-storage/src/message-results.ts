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

// Only independent result changes commute. A replay that replaces a call,
// changes its arguments or edits the same result needs explicit reconciliation.
export function rebaseResults(
  before: unknown,
  original: Record<string, unknown>,
  pending: MessageRow,
  fresh: MessageRow,
): MessageRow | undefined {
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
  let changed = false;
  for (const [i, call] of before.entries()) {
    if (typeof call?.id !== 'string' || !current[i] || !next[i]) return;
    const { result: _result, error: _error, ...identity } = call;
    const { result: _current, error: _currentError, ...stored } = current[i];
    if (!isDeepStrictEqual(identity, stored)) return;
    if (isDeepStrictEqual(call, next[i])) continue;
    const { result: _next, error: _nextError, ...proposed } = next[i];
    if (!isDeepStrictEqual(identity, proposed) || !isDeepStrictEqual(call, current[i])) return;
    merged[i] = next[i];
    changed = true;
  }
  if (!changed) return;
  const { attachments: previous, ...prior } = original;
  const { attachments, ...latest } = fresh.metadata ?? {};
  if (!isDeepStrictEqual(prior, latest)) return;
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
