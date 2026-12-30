import type {
  ArchivedAttachmentEntry,
  CommitArchiveInput,
  CommitArchiveResult,
  SessionArchiveRecord,
} from '../types.js';
import { matchesSessionId } from './database-records.js';
import type { SqlAccess } from './session-repository.js';
export class ArchiveRepository {
  constructor(private db: SqlAccess) {}
  checkArchiveKey(scope: string, sessionId: string): void {
    // Both VARCHAR unique keys can ignore trailing spaces even under binary collations.
    if (this.db.caseInsensitiveSessionCollation && (scope.endsWith(' ') || sessionId.endsWith(' ')))
      throw new Error(
        'dsh-storage: archive scope and session ID cannot end in a space on MySQL or SQL Server',
      );
  }

  async readArchive(scope: string, sessionId: string): Promise<SessionArchiveRecord | null> {
    this.checkArchiveKey(scope, sessionId);
    const row = await this.db.client().dshSessionArchive.findUnique({
      where: { scope_sessionId: { scope, sessionId } },
    });
    if (!row || !matchesSessionId(row.sessionId, sessionId) || row.scope !== scope) return null;
    const rawAttachments =
      typeof row.attachments === 'string' ? JSON.parse(row.attachments) : row.attachments;
    const attachments: ArchivedAttachmentEntry[] = Array.isArray(rawAttachments)
      ? rawAttachments
      : [];
    return {
      id: row.id,
      scope: row.scope,
      sessionId: row.sessionId,
      revision: row.revision,
      destinationId: row.destinationId,
      objectKey: row.objectKey,
      objectVersion: row.objectVersion ?? null,
      relativePath: row.relativePath,
      sha256: row.sha256,
      sizeBytes: Number(row.sizeBytes),
      coveredSeq: row.coveredSeq,
      formatGeneration: row.formatGeneration ?? null,
      attachments,
      provenance: row.provenance === 'sql-seed' ? 'sql-seed' : 'native',
      status: row.status === 'blocked' ? 'blocked' : 'committed',
      blockedReason: row.blockedReason ?? null,
      cleanupWatermark: row.cleanupWatermark ?? null,
      createdAt: row.createdAt,
      updatedAt: row.updatedAt,
    };
  }

  async commitArchiveRevision(input: CommitArchiveInput): Promise<CommitArchiveResult> {
    const client = this.db.client();
    const nextRevision = input.expectedRevision + 1;
    const data = {
      revision: nextRevision,
      destinationId: input.destinationId,
      objectKey: input.objectKey,
      objectVersion: input.objectVersion ?? null,
      relativePath: input.relativePath,
      sha256: input.sha256,
      sizeBytes: BigInt(input.sizeBytes),
      coveredSeq: input.coveredSeq,
      formatGeneration: input.formatGeneration ?? null,
      attachments: this.db.records.jsonField(input.attachments),
      provenance: input.provenance,
      status: 'committed',
      blockedReason: null,
    };

    const key = { scope: input.scope, sessionId: input.sessionId };
    const result = await this.updateOwnedArchive(client, key, data, input.expectedRevision);
    if (result === 'updated') return { committed: true, revision: nextRevision };
    if (result === 'conflict' || input.expectedRevision !== 0)
      return { committed: false, reason: 'conflict' };
    try {
      await this.db.createOwned(client, 'dshSessionArchive', { data: { ...key, ...data } });
      return { committed: true, revision: nextRevision };
    } catch (error: any) {
      if (error?.code === 'P2002') return { committed: false, reason: 'conflict' };
      throw error;
    }
  }

  private async updateOwnedArchive(
    client: any,
    key: { scope: string; sessionId: string },
    data: Record<string, unknown>,
    revision?: number,
  ): Promise<'updated' | 'conflict' | 'missing'> {
    this.checkArchiveKey(key.scope, key.sessionId);
    let where: typeof key | { id: string } = key;
    if (this.db.caseInsensitiveSessionCollation) {
      const existing = await client.dshSessionArchive.findUnique({
        where: { scope_sessionId: key },
        select: { id: true, scope: true, sessionId: true },
      });
      if (!existing) return 'missing';
      if (existing.scope !== key.scope || existing.sessionId !== key.sessionId) return 'conflict';
      where = { id: existing.id };
    }
    const updated = await client.dshSessionArchive.updateMany({
      where: revision === undefined ? where : { ...where, revision },
      data,
    });
    if (updated.count === 1) return 'updated';
    return this.db.caseInsensitiveSessionCollation ? 'conflict' : 'missing';
  }

  async recordArchiveBlocked(scope: string, sessionId: string, reason: string): Promise<void> {
    const client = this.db.client();
    const key = { scope, sessionId };
    const data = { blockedReason: reason };
    if ((await this.updateOwnedArchive(client, key, data)) !== 'missing') return;

    // First-sync block before any committed revision exists.
    try {
      await this.db.createOwned(client, 'dshSessionArchive', {
        data: {
          scope,
          sessionId,
          revision: 0,
          destinationId: '',
          objectKey: '',
          relativePath: '',
          sha256: '0'.repeat(64),
          sizeBytes: 0n,
          coveredSeq: -1,
          provenance: 'native',
          status: 'blocked',
          blockedReason: reason,
        },
      });
    } catch (error: any) {
      if (error?.code === 'P2002') {
        await this.updateOwnedArchive(client, key, data);
        return;
      }
      throw error;
    }
  }
}
