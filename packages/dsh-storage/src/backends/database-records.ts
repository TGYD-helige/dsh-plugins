import { createHash } from 'node:crypto';
import type { DatabaseBackendBaseOptions } from './database.js';

/**
 * Deterministic primary key for a row: one logical id maps to one row, so
 * redelivery (plugin reload, resume edge cases) updates in place instead of
 * duplicating. A PK upsert works on every Prisma connector — the source
 * project's `metadata.id` JSON-path lookup does not (advanced JSON filtering
 * is PostgreSQL/MySQL only). `metadata.id` is still written for
 * source-compatible read paths.
 */
export function messageKey(sessionId: string, messageId: string): string {
  return createHash('sha256')
    .update(`message ${sessionId}\0${messageId}`)
    .digest('hex')
    .slice(0, 36);
}

export const ARCHIVE_IN_PROGRESS = 'dsh-storage:archive-in-progress';
export function metadataOf(value: unknown): Record<string, unknown> {
  const parsed = typeof value === 'string' ? JSON.parse(value) : value;
  return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
    ? (parsed as Record<string, unknown>)
    : {};
}

// No calls is valid. An unreadable list cannot be trusted for lookup or pruning.
export function parseToolCalls(value: unknown): any[] | undefined {
  if (value == null) return [];
  try {
    const parsed = typeof value === 'string' ? JSON.parse(value) : value;
    return Array.isArray(parsed) ? parsed : undefined;
  } catch {
    return undefined;
  }
}

export function storedLogicalIdOf(metadata: Record<string, unknown>): string | undefined {
  const id = metadata.id;
  return typeof id === 'string' && id.length > 0 ? id : undefined;
}

export class DatabaseRecords {
  constructor(private readonly config: DatabaseBackendBaseOptions) {}
  private get fixedCharPk(): boolean {
    return this.config.provider === 'postgresql' || this.config.provider === 'sqlserver';
  }

  canMatchLegacyId(messageId: string, toolLookup = false): boolean {
    return (
      (toolLookup || Boolean(this.config.legacyMessageIds)) &&
      (this.config.provider === 'sqlite' ||
        messageId.length <= 36 ||
        (messageId.length <= 72 && Array.from(messageId).length <= 36))
    );
  }

  matchesPhysicalId(storedId: unknown, expectedId: string): boolean {
    if (typeof storedId !== 'string') return false;
    if (storedId === expectedId) return true;
    return (
      this.fixedCharPk &&
      storedId === expectedId + ' '.repeat(Math.max(0, 36 - Array.from(expectedId).length))
    );
  }

  // A raw legacy PK can itself equal another message's hash. Only raw keys
  // may fall back to the physical ID when metadata.id is absent.
  matchesRawMessage(id: string, metaId: string | null | undefined, logicalId: string): boolean {
    return this.matchesPhysicalId(id, logicalId) && this.decodeLogicalId(metaId, id) === logicalId;
  }

  decodeLogicalId(stored: string | null | undefined, physicalId: string): string {
    return stored ?? (this.fixedCharPk ? physicalId.replace(/ +$/, '') : physicalId);
  }

  /** JSON column value, text-serialized on SQL Server (no Prisma Json type). */
  jsonField(value: unknown): unknown {
    return value == null
      ? undefined
      : this.config.provider === 'sqlserver'
        ? JSON.stringify(value)
        : value;
  }
}

export const TOKEN_BASELINE_KEY = 'dsh-storage:token-baseline';
export const MESSAGE_COUNT_BASELINE_KEY = 'dsh-storage:message-count-baseline';
export const ARCHIVED_HISTORY_KEY = 'dsh-storage:archived-history';

export function isArchivedHistory(metadata: unknown): boolean {
  return metadataOf(metadata)[ARCHIVED_HISTORY_KEY] === true;
}

export function matchesSessionId(rowSessionId: unknown, expected: string): boolean {
  return rowSessionId === undefined || rowSessionId === expected;
}

export function toDate(value: unknown): Date | null {
  if (value == null) return null;
  if (value instanceof Date) return value;
  const parsed = new Date(String(value));
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}
