import type { Redis } from 'ioredis';
import type { FastifyBaseLogger } from 'fastify';
import { isPeerBlocked } from './block-check.js';

export interface EmitMentionEventsParams {
  redis: Redis;
  eventsStream: string;
  coreUrl: string;
  internalToken: string;
  messageId: string;
  conversationId: string;
  conversationName: string | null;
  senderId: string;
  mentionUserIds: string[];
  permittedRecipients?: string[];
  createdAt: Date;
  log?: FastifyBaseLogger;
}

/**
 * Emit `chat.message.mentioned` to Redis Streams and per-user WS channels,
 * respecting membership and block filters.
 */
export async function emitMentionEvents(params: EmitMentionEventsParams): Promise<void> {
  const {
    redis,
    eventsStream,
    coreUrl,
    internalToken,
    messageId,
    conversationId,
    conversationName,
    senderId,
    mentionUserIds,
    permittedRecipients,
    createdAt,
    log,
  } = params;

  if (mentionUserIds.length === 0) return;
  const at = createdAt.toISOString();

  for (const mentionedUserId of mentionUserIds) {
    if (mentionedUserId === senderId) continue;

    if (permittedRecipients && !permittedRecipients.includes(mentionedUserId)) {
      continue;
    }

    const blocked = await isPeerBlocked(
      redis,
      coreUrl,
      internalToken,
      senderId,
      mentionedUserId,
      log
    );
    if (blocked) continue;

    try {
      await redis.xadd(
        eventsStream,
        '*',
        'event',
        JSON.stringify({
          type: 'chat.message.mentioned',
          payload: {
            messageId,
            conversationId,
            mentionedUserId,
            senderId,
            at,
          },
        })
      );
    } catch (err) {
      log?.warn({ err: (err as Error).message, mentionedUserId }, 'Failed xadd chat.message.mentioned');
    }

    try {
      await redis.publish(
        `ws:user:${mentionedUserId}`,
        JSON.stringify({
          type: 'chat.message.mentioned',
          payload: {
            messageId,
            conversationId,
            conversationName,
            mentionedUserId,
            senderId,
            at,
          },
        })
      );
    } catch (err) {
      log?.warn({ err: (err as Error).message, mentionedUserId }, 'Failed ws:user publish chat.message.mentioned');
    }
  }
}
