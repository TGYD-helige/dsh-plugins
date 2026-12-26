import { expect, it } from 'vitest';
import { rebaseResults, reconcileCalls, replayCalls } from './message-results.js';
import type { MessageRow } from './types.js';

const a = { id: 'a' };
const b = { id: 'b' };
const done = { ...a, result: 1 };
const other = { ...b, result: 2 };

function model(toolCalls: unknown[], attachmentId: string): MessageRow {
  return {
    id: 'm',
    sessionId: 's',
    historyId: null,
    type: 'model',
    content: '',
    createdAt: new Date(0),
    toolCalls,
    metadata: { attachments: [{ kind: 'file', ref: { attachmentId } }] },
  };
}

it('replays completed outcomes by ID and rejects partial snapshots', () => {
  expect(replayCalls([a], undefined)).toEqual([]);
  expect(replayCalls([done, b], [b, a])).toEqual([b, done]);
  expect(() => replayCalls([done, b], [b])).toThrow(/omitted/);
  expect(() => replayCalls([done, done], [a])).toThrow(/ambiguous/);
});

it('combines independent outcomes and attachments without replacing a competing result', () => {
  const fresh = model([a, other], 'B');
  const pending = model([done, b], 'A');
  const merged = rebaseResults([a, b], {}, pending, fresh);
  if (!merged || merged instanceof Set) throw new Error('Expected merged row');
  expect(merged.toolCalls).toEqual([done, other]);
  expect(merged?.metadata?.attachments).toMatchObject([
    { ref: { attachmentId: 'B' } },
    { ref: { attachmentId: 'A' } },
  ]);
  expect(
    rebaseResults([a, b], {}, model([done, { ...other, error: undefined }], 'A'), fresh),
  ).toEqual(merged);
  expect(rebaseResults([a, b], {}, model([done, { ...b, result: 3 }], 'A'), fresh)).toEqual(
    new Set(['b']),
  );
});

it('reconciles compatible rollback rows and rejects duplicate, unmatched or divergent calls', () => {
  expect(reconcileCalls([done, b], [other, a])).toEqual([other, done]);
  expect(() => reconcileCalls([a, a], [a, b])).toThrow(/duplicate/);
  expect(() => reconcileCalls([a, b], [b, b])).toThrow(/Unmatched/);
  expect(() => reconcileCalls([a], [b])).toThrow(/Unmatched/);
  expect(() => reconcileCalls([done], [{ ...a, result: 2 }])).toThrow(/Conflicting/);
});
