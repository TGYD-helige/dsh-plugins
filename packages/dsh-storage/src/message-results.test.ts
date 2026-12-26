import { expect, it } from 'vitest';
import {
  canReplayAssistant,
  rebaseResults,
  reconcileCalls,
  replayAssistant,
  replayCalls,
} from './message-results.js';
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

it('recovers results for surviving calls without reviving a removed call', () => {
  const before = [a, b, { id: 'c' }];
  const fresh = model([b, a], 'B');
  fresh.metadata = { ...fresh.metadata, id: 'm', seq: 2 };
  expect(
    rebaseResults(before, { seq: 1 }, model([done, other, { id: 'c' }], 'A'), fresh),
  ).toMatchObject({
    toolCalls: [other, done],
  });
  expect(
    rebaseResults(before, {}, model([done, other, { id: 'c' }], 'A'), model([b], 'B')),
  ).toEqual(new Set(['a']));
});

it('allows only completion on the same assistant projection', () => {
  const initial = model([a, b], 'A');
  const first = { kind: 'file', ref: { attachmentId: 'A' } };
  const second = { kind: 'file', ref: { attachmentId: 'B' } };
  const fresh = { ...initial, toolCalls: [done, b], metadata: { attachments: [first, second] } };
  const renamed = { kind: 'file', ref: { attachmentId: 'A', name: 'updated' } };
  expect(canReplayAssistant(initial, { ...initial, metadata: { attachments: [renamed] } })).toBe(
    false,
  );
  expect(
    canReplayAssistant(initial, { ...fresh, metadata: { attachments: [renamed, second] } }),
  ).toBe(false);
  expect(canReplayAssistant(initial, { ...fresh, metadata: { attachments: [second] } })).toBe(
    false,
  );
  expect(canReplayAssistant(initial, { ...initial, metadata: fresh.metadata })).toBe(false);
  expect(canReplayAssistant(initial, fresh)).toBe(true);
  expect(replayAssistant({ ...initial, content: 'new' }, fresh)).toMatchObject({
    content: 'new',
    toolCalls: [done, b],
    metadata: { attachments: [{ ref: { attachmentId: 'A' } }, { ref: { attachmentId: 'B' } }] },
  });
  expect(canReplayAssistant(initial, { ...fresh, content: 'competing' })).toBe(false);
  expect(
    canReplayAssistant(initial, { ...fresh, toolCalls: [{ ...done, name: 'different' }, b] }),
  ).toBe(false);
  expect(canReplayAssistant(fresh, { ...fresh, toolCalls: [{ ...done, result: 3 }, b] })).toBe(
    false,
  );
});

it('rebases only new attachment references onto the latest projection', () => {
  const removed = { kind: 'file', ref: { attachmentId: 'old' } };
  const kept = { kind: 'file', ref: { attachmentId: 'kept', name: 'current' } };
  const added = { kind: 'image', ref: { attachmentId: 'kept' } };
  const original = { source: 'old', interrupted: true, attachments: [removed] };
  const pending = {
    ...model([done, b], 'unused'),
    metadata: {
      ...original,
      attachments: [
        removed,
        { ...kept, ref: { attachmentId: 'kept', name: 'stale' } },
        added,
        added,
      ],
    },
  };
  const fresh = {
    ...model([a, other], 'unused'),
    content: 'fresh',
    metadata: { source: 'new', seq: 12, attachments: [kept] },
  };
  expect(rebaseResults([a, b], original, pending, fresh)).toEqual({
    ...fresh,
    toolCalls: [done, other],
    metadata: { ...fresh.metadata, attachments: [kept, added] },
  });
  expect(
    rebaseResults([a, b], original, pending, {
      ...fresh,
      toolCalls: [{ ...a, result: 'winner' }, other],
    }),
  ).toEqual(new Set(['a']));
});
