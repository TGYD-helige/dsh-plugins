import { TaskState } from '@a2a-js/sdk';
import { AgentEvent } from '@a2a-js/sdk/server';
import { expect, it } from 'vitest';
import { StreamReplay } from './stream-replay.js';
import { agentTextMessage } from './translator.js';

it('isolates replay snapshots and preserves reasoning boundaries and terminal updates', () => {
  const replay = new StreamReplay();
  const send = (id: string, text: string, state = TaskState.TASK_STATE_WORKING) =>
    replay.push(
      AgentEvent.statusUpdate({
        taskId: 't',
        contextId: 'c',
        status: { state, message: agentTextMessage('t', 'c', text, id), timestamp: '' },
        metadata: undefined,
      }),
    );
  send('reply', 'a');
  send('reply', 'b');
  const first = replay.snapshot();
  send('reply', 'c');
  send('thought', 'why');
  send('reply', 'd');
  const texts = (events: ReturnType<StreamReplay['snapshot']>) =>
    events.map((e) => e.kind === 'statusUpdate' && e.data.status?.message?.parts[0].content?.value);
  expect(texts(first)).toEqual(['ab']);
  expect(texts(replay.snapshot())).toEqual(['abc', 'why', 'd']);
  send('reply', 'abcd', TaskState.TASK_STATE_COMPLETED);
  expect(texts(replay.snapshot())).toEqual(['abcd']);
});
