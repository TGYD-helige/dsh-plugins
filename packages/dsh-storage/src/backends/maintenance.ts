import { mergeAttachments, reconcileCalls } from '../message-results.js';
import {
  ARCHIVE_IN_PROGRESS,
  type DatabaseRecords,
  messageKey,
  metadataOf,
  parseToolCalls,
  storedLogicalIdOf,
} from './database-records.js';

/** Offline only. Keep all evidence and links intact when the prior owner is unknown. */
export async function quarantineInterruptedArchive(
  client: any,
  records: DatabaseRecords,
  sessionId: string,
  historyId: string,
  expectedCount: number,
  foreignMessageId: string,
): Promise<void> {
  if (!Number.isSafeInteger(expectedCount) || expectedCount < 1)
    throw new Error('Invalid linked row count');
  await client.$transaction(
    async (tx: any) => {
      const history = await tx.aiChatHistory.findUnique({ where: { id: historyId } });
      if (
        !history ||
        !records.matchesPhysicalId(history.id, historyId) ||
        history.sessionId !== sessionId ||
        history.deletedAt ||
        metadataOf(history.metadata)[ARCHIVE_IN_PROGRESS] !== true
      )
        throw new Error('Unexpected interrupted history owner or state');
      const foreign = await tx.aiMessage.findUnique({
        where: { id: foreignMessageId },
        select: { id: true, sessionId: true, historyId: true, deletedAt: true },
      });
      if (
        !foreign ||
        !records.matchesPhysicalId(foreign.id, foreignMessageId) ||
        foreign.deletedAt ||
        foreign.historyId !== history.id ||
        foreign.sessionId === sessionId
      )
        throw new Error('Expected a foreign message linked to this history');
      const deletedAt = new Date();
      const held = await tx.aiMessage.updateMany({
        where: { historyId: history.id, deletedAt: null },
        data: { deletedAt },
      });
      if (held.count !== expectedCount) throw new Error('Unexpected linked row count');
      await tx.aiChatHistory.update({ where: { id: history.id }, data: { deletedAt } });
    },
    { isolationLevel: 'Serializable' },
  );
}

/** Offline only. Make one legacy model visible to a hash-only writer. */
export async function prepareMessageRollback(
  client: any,
  records: DatabaseRecords,
  sessionId: string,
  messageId: string,
): Promise<void> {
  if (!records.canMatchLegacyId(messageId, true) || !messageId)
    throw new Error('Invalid original message ID');
  const hash = messageKey(sessionId, messageId);
  await client.$transaction(
    async (tx: any) => {
      const rows = await tx.aiMessage.findMany({
        where: { id: { in: [hash, messageId] }, deletedAt: null },
        select: {
          id: true,
          sessionId: true,
          historyId: true,
          type: true,
          deletedAt: true,
          metadata: true,
          toolCalls: true,
        },
      });
      let raw: (typeof rows)[number];
      let canonical: (typeof rows)[number];
      for (const row of rows) {
        const metaId = storedLogicalIdOf(metadataOf(row.metadata));
        if (row.sessionId !== sessionId || row.type !== 'model' || row.deletedAt)
          throw new Error('Unexpected rollback message owner or state');
        if (row.id === hash && metaId === messageId) canonical = row;
        else if (records.matchesRawMessage(row.id, metaId, messageId)) raw = row;
        else throw new Error('Ambiguous rollback message key');
      }
      if (!raw && !canonical) throw new Error('Missing rollback message');
      const historyId = (raw ?? canonical).historyId;
      if (historyId != null) {
        const history = await tx.aiChatHistory.findUnique({ where: { id: historyId } });
        if (
          !history ||
          history.sessionId !== sessionId ||
          history.deletedAt ||
          metadataOf(history.metadata)[ARCHIVE_IN_PROGRESS]
        )
          throw new Error('Unverified rollback history');
      }
      if (!raw) return;
      const original = metadataOf(raw.metadata);
      if (!canonical) {
        await tx.aiMessage.update({
          where: { id: raw.id },
          data: { id: hash, metadata: records.jsonField({ ...original, id: messageId }) },
        });
        return;
      }
      if (canonical.historyId !== historyId) throw new Error('Conflicting rollback history links');
      const metadata = metadataOf(canonical.metadata);
      const calls = reconcileCalls(
        parseToolCalls(raw.toolCalls),
        parseToolCalls(canonical.toolCalls),
      );
      if (Array.isArray(original.attachments))
        metadata.attachments = mergeAttachments(metadata.attachments, original.attachments);
      await tx.aiMessage.update({
        where: { id: hash },
        data: { toolCalls: records.jsonField(calls), metadata: records.jsonField(metadata) },
      });
      // The old cold scanner would otherwise choose the newer original again.
      await tx.aiMessage.update({ where: { id: raw.id }, data: { deletedAt: new Date() } });
    },
    { isolationLevel: 'Serializable' },
  );
}
