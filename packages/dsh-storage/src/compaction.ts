import {
  extractAttachmentRefsFromContent,
  type TypedAttachmentRef,
} from './archive/attachments.js';
import { agentIdOf } from './projector.js';
import type { MessageRow } from './types.js';

function recordedData(block: any): { text: string } {
  return { text: `[Recorded DSH ${block.type} data]\n${JSON.stringify(block)}` };
}

/** Legacy Content[] checkpoints remain readable by databaseChatStorage. */
export function compressionSnapshot(session: any, event: any): MessageRow | null {
  if (event?.type !== 'compaction/end' || event.data?.error !== undefined) return null;
  const calls = new Map<string, string>();
  const attachmentRefs: TypedAttachmentRef[] = [];
  const seenAttachments = new Set<string>();
  const collectAttachments = (blocks: unknown) => {
    for (const item of extractAttachmentRefsFromContent(blocks)) {
      const key = `${item.kind}:${item.ref.attachmentId}`;
      if (!seenAttachments.has(key)) {
        seenAttachments.add(key);
        attachmentRefs.push(item);
      }
    }
  };
  const messages = session.deriveMessages().flatMap((message: any) => {
    if (message.role === 'system') return [];
    collectAttachments(message.content);
    if (message.role === 'tool') {
      const id = message.toolCallId ?? message.source?.callId;
      const name = calls.get(id);
      if (!name)
        return [
          {
            role: 'user',
            parts: [
              recordedData({
                type: 'tool-result',
                toolCallId: id,
                content: message.content,
                isError: Boolean(message.isError),
              }),
            ],
          },
        ];
      return [
        {
          role: 'user',
          parts: [
            {
              functionResponse: {
                id,
                name,
                response: { output: message.content, isError: Boolean(message.isError) },
              },
            },
          ],
        },
      ];
    }
    const parts = message.content.map((block: any, index: number) => {
      if (message.role === 'developer') return recordedData(block);
      switch (block.type) {
        case 'text':
          return { text: block.text };
        case 'reasoning': {
          const replay = message.source?.replayState?.blocks?.[index];
          const signature = replay?.signature ?? replay?.thoughtSignature;
          return {
            text: block.text,
            thought: true,
            ...(signature ? { thoughtSignature: signature } : {}),
          };
        }
        case 'tool-call': {
          calls.delete(block.id);
          let args: unknown;
          try {
            args = block.arguments ? JSON.parse(block.arguments) : {};
          } catch {
            return recordedData(block);
          }
          if (!args || typeof args !== 'object' || Array.isArray(args)) return recordedData(block);
          calls.set(block.id, block.name);
          return {
            functionCall: { id: block.id, name: block.name, args },
          };
        }
        default:
          return recordedData(block);
      }
    });
    return [{ role: message.role === 'assistant' ? 'model' : 'user', parts }];
  });
  const content: Array<{ role: string; parts: any[] }> = [];
  for (const message of messages) {
    const previous = content.at(-1);
    // Legacy recovery discards adjacent equal roles instead of merging them.
    if (previous && previous.role === message.role) previous.parts.push(...message.parts);
    else content.push(message);
  }
  return {
    id: event.data.compactionId,
    sessionId: session.id,
    historyId: null,
    agentId: agentIdOf(session, session.id),
    type: 'utility_compressor',
    content: JSON.stringify(content),
    model: 'agent-history-provider-summarizer',
    createdAt: new Date(event.time),
    metadata: {
      id: event.data.compactionId,
      event: event.type,
      seq: event.seq,
      sessionCreatedAt: session.header?.createdAt,
      sessionId: session.id,
      newHistoryLength: content.length,
      ...(attachmentRefs.length > 0 ? { attachments: attachmentRefs } : {}),
    },
  };
}
