import type { CollectorConfig, ObservationHandle } from './collector.js';
import type { MediaTracker } from './media-tracker.js';
/**
 * Provider/tool error text can embed prompt fragments, paths, or credentials —
 * it crosses to Langfuse only when `captureContent` allows content. Structural
 * facts (levels, kinds, error codes) always do.
 */
export const contentMessage = (config: CollectorConfig, text: string): string | undefined =>
  config.captureContent ? text : undefined;

export type LifecycleEnd = 'session_disposed' | 'plugin_unloaded';

export interface OperationTracker {
  operationSessions: Map<(reason?: LifecycleEnd) => void, string | undefined>;
  media: MediaTracker;
  parentFor: (sessionId: string | undefined) => ObservationHandle;
  noteError: (sessionId: string | undefined) => void;
}
