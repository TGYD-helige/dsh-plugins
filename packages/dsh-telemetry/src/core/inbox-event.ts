/** Optional protocol telemetry; no dependency on the A2A plugin. */
export interface A2aInboxEvent {
  phase:
    | 'resolved'
    | 'restored'
    | 'admitted'
    | 'selected'
    | 'promoted'
    | 'prepared'
    | 'prepare-aborted'
    | 'prepare-failed'
    | 'woken'
    | 'completed'
    | 'failed'
    | 'canceled'
    | 'cleared'
    | 'disposed';
  contextId: string;
  at: number;
  pending: number;
  target?: 'next-turn' | 'next-step';
  input?: string;
  position?: number;
  agentStatus?: string;
  taskId?: string;
  taskIds?: string[];
  messageId?: string;
  referenceTaskIds?: string[];
  nativeMessageId?: string;
  queuedAt?: number;
  selectedAt?: number;
  turn?: number;
  step?: number;
}
