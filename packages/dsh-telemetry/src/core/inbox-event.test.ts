import { expectTypeOf, it } from 'vitest';
import type { A2aInboxEvent as PublishedEvent } from '../../../dsh-a2a/src/inbox-event.js';
import type { A2aInboxEvent } from './inbox-event.js';

it('tracks the complete event contract of the optional A2A plugin', () => {
  expectTypeOf<A2aInboxEvent>().toEqualTypeOf<PublishedEvent>();
});
