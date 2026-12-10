import type { Redis } from 'ioredis';
import type { FastifyBaseLogger } from 'fastify';

export interface EmitMessageCreatedParams {
  redis: Redis;
  eventsStream: string;
  messageId: string;
  conversationId: string;
  conversationName?: string | null;
  senderId: string;
  recipientIds: string[];
  bodyPreview?: string | null;
  encrypted?: boolean;
  spaceId?: string | null;
  channelId?: string | null;
  createdAt: Date;
  log?: FastifyBaseLogger;
}

/**
 * Emit `chat.message.created` to the shared Redis stream (`nebron.events`)
 * for downstream notification/analytics consumers.
 */
export async function emitMessageCreatedEvent(params: EmitMessageCreatedParams): Promise<void> {
  const recipients = Array.from(new Set(params.recipientIds.filter((id) => id && id !== params.senderId)));
  if (recipients.length === 0 && !params.spaceId) return;

  try {
    await params.redis.xadd(
      params.eventsStream,
      '*',
      'type',
      'chat.message.created',
      'payload',
      JSON.stringify({
        messageId: params.messageId,
        conversationId: params.conversationId,
        conversationName: params.conversationName ?? null,
        senderId: params.senderId,
        recipientIds: recipients,
        encrypted: Boolean(params.encrypted),
        bodyPreview: params.encrypted ? null : (params.bodyPreview ?? ''),
        spaceId: params.spaceId ?? null,
        channelId: params.channelId ?? null,
        at: params.createdAt.toISOString(),
      })
    );
  } catch (err: unknown) {
    params.log?.warn({ err: (err as Error).message }, 'Failed publishing chat.message.created to nebron.events');
  }
}
