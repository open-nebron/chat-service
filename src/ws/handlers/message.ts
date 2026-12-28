import type { FastifyInstance } from 'fastify';
import type { ExtendedWebSocket } from '../subscriptions.js';
import { isPeerBlocked, filterGroupRecipients, checkBlockStatus } from '../../lib/block-check.js';
import { isValidUuid } from '../../lib/conversation-id.js';
import { getUserPrivacy } from '../../lib/privacy.js';
import {
  ChannelChecks,
  checkAndEnforceSlowMode,
  checkChannelAccess,
  isSpaceConversationKind,
} from '../../lib/space-permissions.js';
import { capture } from '../../lib/analytics.js';
import { recordMessageLiveStats } from '../../lib/analytics-stats.js';
import { parseMentions, parseChannelMentions } from '../../lib/mention-parser.js';
import { emitMentionEvents } from '../../lib/mention-events.js';
import { emitMessageCreatedEvent } from '../../lib/message-events.js';
import { evaluateDefaultOnE2E, type EvaluatedE2EResult } from '../../lib/e2e-enforcement.js';
import { ForbiddenError } from '../../lib/errors.js';

export interface MessageSendIn {
  type: 'message.send';
  payload: {
    conversationId: string;
    body?: string | null;
    encrypted?: boolean;
    group_encrypted?: boolean;
    envelope?: {
      type: number | string;
      ciphertext: string;
      senderDeviceId?: string;
      iv?: string;
    };
    envelopes?: Array<{
      deviceId: string;
      recipientUserId?: string;
      envelope: {
        type: number | string;
        ciphertext: string;
        senderDeviceId?: string;
        iv?: string;
      };
    }>;
    recipientEncryption?: Array<{
      userId: string;
      encrypted: boolean;
    }>;
    encryptionFallback?: 'encrypt_error';
    clientId?: string;
    replyToId?: string;
    forwardOf?: {
      messageId: string;
      conversationId: string;
      senderId?: string;
    };
  };
  id?: string;
}

export interface MessageReadIn {
  type: 'message.read';
  payload: {
    conversationId: string;
    messageId: string;
  };
  id?: string;
}

export async function handleMessageSend(
  fastify: FastifyInstance,
  socket: ExtendedWebSocket,
  message: MessageSendIn
): Promise<void> {
  const ackId = message.id;

  // Rate limiting check
  if (!socket.rateLimiter.allowSend()) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'rate_limited', message: 'Rate limit exceeded' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  const {
    conversationId,
    body,
    encrypted,
    group_encrypted,
    envelope,
    envelopes,
    recipientEncryption,
    encryptionFallback,
    clientId,
    replyToId,
    forwardOf,
  } = message.payload || {};
  const isGroupEncrypted = Boolean(group_encrypted);
  const isEncrypted = Boolean(encrypted || isGroupEncrypted);

  if (!conversationId || !isValidUuid(conversationId)) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'not_a_member', message: 'Invalid conversation id' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  const conv = await fastify.repos.conversations.getById(conversationId);
  if (!conv) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'not_a_member', message: 'User is not a member of this conversation' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  let channelPerms = 0n;
  let threadParentConvId: string | null = null;
  if (isSpaceConversationKind(conv.kind)) {
    try {
      channelPerms = await checkChannelAccess(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        socket.userId,
        ChannelChecks.send,
        fastify.log
      );
    } catch (err: any) {
      socket.send(
        JSON.stringify({
          type: 'error',
          payload: { code: err?.code || 'missing_permission', message: err?.message || 'Missing channel send permission' },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
    if (conv.kind === 'thread') {
      const threadMeta = await fastify.repos.threads.getByThreadId(conversationId);
      if (!threadMeta) {
        socket.send(
          JSON.stringify({
            type: 'error',
            payload: { code: 'thread_not_found', message: 'Thread not found' },
            ...(ackId !== undefined ? { ackId } : {}),
          })
        );
        return;
      }
      if (threadMeta.archivedAt !== null) {
        socket.send(
          JSON.stringify({
            type: 'error',
            payload: { code: 'thread_archived', message: 'Thread is archived' },
            ...(ackId !== undefined ? { ackId } : {}),
          })
        );
        return;
      }
      threadParentConvId = threadMeta.parentConversationId;
    }
  } else if (!conv.memberIds.includes(socket.userId)) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'not_a_member', message: 'User is not a member of this conversation' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  if (replyToId) {
    if (!isValidUuid(replyToId)) {
      socket.send(
        JSON.stringify({
          type: 'error',
          payload: { code: 'invalid_uuid', message: 'Invalid replyToId' },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
    const replyTarget = await fastify.repos.messages.getById(conversationId, replyToId);
    if (!replyTarget) {
      socket.send(
        JSON.stringify({
          type: 'error',
          payload: { code: 'reply_to_not_found', message: 'Reply target message not found in conversation' },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
    if (replyTarget.deleted) {
      socket.send(
        JSON.stringify({
          type: 'error',
          payload: { code: 'reply_to_deleted', message: 'Cannot reply to a deleted message' },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
  }

  let forwardSenderId: string | null = null;
  if (forwardOf) {
    if (!isValidUuid(forwardOf.conversationId) || !isValidUuid(forwardOf.messageId)) {
      socket.send(
        JSON.stringify({
          type: 'error',
          payload: { code: 'invalid_uuid', message: 'Invalid forwardOf conversationId or messageId' },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
    const srcConv = await fastify.repos.conversations.getById(forwardOf.conversationId);
    if (!srcConv) {
      socket.send(
        JSON.stringify({
          type: 'error',
          payload: { code: 'conversation_not_found', message: 'Source conversation not found' },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
    if (isSpaceConversationKind(srcConv.kind)) {
      try {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          srcConv,
          socket.userId,
          ChannelChecks.viewAndHistory,
          fastify.log
        );
      } catch {
        socket.send(
          JSON.stringify({
            type: 'error',
            payload: { code: 'forward_source_inaccessible', message: 'Cannot forward message from inaccessible conversation' },
            ...(ackId !== undefined ? { ackId } : {}),
          })
        );
        return;
      }
    } else if (!srcConv.memberIds.includes(socket.userId)) {
      socket.send(
        JSON.stringify({
          type: 'error',
          payload: { code: 'forward_source_inaccessible', message: 'Cannot forward message from inaccessible conversation' },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
    const srcMsg = await fastify.repos.messages.getById(forwardOf.conversationId, forwardOf.messageId);
    if (!srcMsg) {
      socket.send(
        JSON.stringify({
          type: 'error',
          payload: { code: 'message_not_found', message: 'Source message to forward not found' },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
    if (srcMsg.deleted) {
      socket.send(
        JSON.stringify({
          type: 'error',
          payload: { code: 'forward_deleted_message', message: 'Cannot forward a deleted message' },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
    forwardSenderId = forwardOf.senderId || srcMsg.senderId;
  }

  const hasSingleEnvelope =
    Boolean(
      envelope &&
        typeof envelope === 'object' &&
        typeof envelope.ciphertext === 'string' &&
        envelope.ciphertext.length > 0 &&
        envelope.type !== undefined
    );
  const validEnvelopes = Array.isArray(envelopes)
    ? envelopes.filter(
        (item) =>
          item &&
          typeof item.deviceId === 'string' &&
          item.deviceId.length > 0 &&
          item.envelope &&
          typeof item.envelope.ciphertext === 'string' &&
          item.envelope.ciphertext.length > 0 &&
          item.envelope.type !== undefined
      )
    : [];

  if (isEncrypted && !hasSingleEnvelope && validEnvelopes.length === 0) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: {
          code: 'invalid_payload',
          message: 'Encrypted message must include valid envelope or envelopes',
        },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  const rawBody = typeof body === 'string' ? body : '';
  if ((!isEncrypted || rawBody.length > 0) && rawBody.includes('\u0000')) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'invalid_payload', message: 'Message cannot contain null bytes' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  // Strip control characters except newline and tab
  const sanitized = rawBody
    // eslint-disable-next-line no-control-regex
    .replace(/[\u0001-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, '')
    .trim();

  if (!isEncrypted && !forwardOf && sanitized.length === 0) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'empty_message', message: 'Message body cannot be empty' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  if ((!isEncrypted || sanitized.length > 0) && sanitized.length > 4000) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'message_too_long', message: 'Message cannot exceed 4000 characters' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  let e2eDecision: EvaluatedE2EResult;
  try {
    e2eDecision = await evaluateDefaultOnE2E({
      conv,
      senderId: socket.userId,
      isEncrypted,
      sanitizedBody: sanitized,
      envelope: hasSingleEnvelope ? envelope! : null,
      envelopes: validEnvelopes.length > 0 ? validEnvelopes : null,
      recipientEncryption: Array.isArray(recipientEncryption) ? recipientEncryption : null,
      encryptionFallback: encryptionFallback ?? null,
      redis: fastify.redis,
      coreUrl: fastify.config.CORE_URL,
      spacesUrl: fastify.config.SPACES_URL,
      internalToken: fastify.config.INTERNAL_TOKEN,
      logger: fastify.log,
    });
  } catch (err: unknown) {
    const code = err instanceof ForbiddenError ? err.code : 'encryption_required';
    const errMsg =
      err instanceof Error
        ? err.message
        : 'This conversation is end-to-end encrypted. Plaintext messages are not allowed.';
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code, message: errMsg },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  // Determine recipients and check block state
  let permittedRecipients: string[] = [];

  if (isSpaceConversationKind(conv.kind)) {
    permittedRecipients = [];
  } else if (conv.kind === 'group') {
    const filterRes = await filterGroupRecipients(
      fastify.redis,
      fastify.config.CORE_URL,
      fastify.config.INTERNAL_TOKEN,
      socket.userId,
      conv.memberIds,
      fastify.log
    );
    permittedRecipients = filterRes.permitted;

    if (permittedRecipients.length === 0) {
      // If NO members permit (all blocked or no other members) → ack delivered: false without storing
      socket.send(
        JSON.stringify({
          type: 'message.sent',
          payload: {
            conversationId,
            ...(clientId ? { clientId } : {}),
            delivered: false,
          },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
  } else {
    // 1:1 direct conversation
    const peerId = conv.memberIds.find((m) => m !== socket.userId) || socket.userId;
    if (peerId !== socket.userId) {
      let peerBlockState = socket.blockedPeers.get(peerId);
      if (!peerBlockState) {
        // Lazy invalidation on cache miss
        const isBlocked = await isPeerBlocked(
          fastify.redis,
          fastify.config.CORE_URL,
          fastify.config.INTERNAL_TOKEN,
          socket.userId,
          peerId,
          fastify.log
        );
        peerBlockState = { blocked: isBlocked };
        socket.blockedPeers.set(peerId, peerBlockState);
      }

      if (peerBlockState.blocked) {
        // Drop silently and ack sender with delivered: false
        socket.send(
          JSON.stringify({
            type: 'message.sent',
            payload: {
              conversationId,
              ...(clientId ? { clientId } : {}),
              delivered: false,
            },
            ...(ackId !== undefined ? { ackId } : {}),
          })
        );
        return;
      }
      permittedRecipients = [peerId];
    }
  }

  // Check request_state
  const idemKey = clientId ? `ws:msgidem:${socket.userId}:${clientId}` : null;

  if (conv.requestState === 'rejected') {
    // Ack sender with delivered: false, do NOT store
    socket.send(
      JSON.stringify({
        type: 'message.sent',
        payload: {
          conversationId,
          ...(clientId ? { clientId } : {}),
          delivered: false,
        },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  if (conv.requestState === 'pending') {
    if (isEncrypted && !conv.encryptionLocked) {
      await fastify.repos.conversations.setEncryptionLocked(conversationId, true);
      conv.encryptionLocked = true;
      await fastify.redis
        .publish(
          `ws:conv:${conversationId}`,
          JSON.stringify({
            type: 'conversation.encryption_locked',
            payload: { conversationId, encryption_locked: true, encryptionLocked: true },
          })
        )
        .catch(() => undefined);
    }

    const { userIds: mentionUserIds } = isEncrypted
      ? { userIds: [] }
      : await parseMentions(sanitized, {
          redis: fastify.redis,
          coreUrl: fastify.config.CORE_URL,
          internalToken: fastify.config.INTERNAL_TOKEN,
          log: fastify.log,
        });

    const storedPlainBody = e2eDecision.storePlaintextBody ? sanitized : null;
    const messageRecord = await fastify.repos.messages.insert({
      conversationId,
      senderId: socket.userId,
      body: storedPlainBody,
      encrypted: e2eDecision.storeEncrypted,
      encryptionStatus: e2eDecision.encryptionStatus,
      recipientEncryption: e2eDecision.recipientEncryption,
      envelope: e2eDecision.storeEncrypted ? (hasSingleEnvelope ? envelope : validEnvelopes[0]?.envelope ?? null) : null,
      envelopes: e2eDecision.storeEncrypted && validEnvelopes.length > 0 ? validEnvelopes : null,
      replyToId: replyToId || null,
      forwardedFromId: forwardOf ? forwardOf.messageId : null,
      forwardedFromSenderId: forwardOf ? forwardSenderId : null,
      forwardedFromConversationId: forwardOf ? forwardOf.conversationId : null,
      mentions: mentionUserIds,
    });

    await recordMessageLiveStats(fastify.redis, conversationId, messageRecord.id);

    if (e2eDecision.encryptionStatus === 'plaintext') {
      try {
        await fastify.search.indexMessage({
          id: messageRecord.id,
          conversationId,
          senderId: socket.userId,
          body: sanitized,
          createdAt: messageRecord.createdAt,
        });
      } catch (err) {
        fastify.log.warn({ err: (err as Error).message }, 'Failed to index message in search');
      }
    }

    const recipientId = conv.memberIds.find((m) => m !== socket.userId) || null;

    await fastify.repos.userConversations.upsert({
      userId: socket.userId,
      conversationId,
      lastMessageId: messageRecord.id,
      lastMessageAt: messageRecord.createdAt,
      lastMessageBody: e2eDecision.encryptionStatus === 'encrypted' ? null : messageRecord.body,
      otherUserId: recipientId,
      unreadDelta: 0,
      isPending: true,
    });

    if (idemKey) {
      await fastify.redis.set(idemKey, messageRecord.id, 'EX', 300);
    }

    let replyToPreview:
      | { id: string; body: string; senderId: string; createdAt: string; deleted: boolean }
      | undefined;
    if (messageRecord.replyToId) {
      const r = await fastify.repos.messages.getById(conversationId, messageRecord.replyToId);
      if (r) {
        replyToPreview = {
          id: r.id,
          body: r.encrypted ? '[Encrypted message]' : (r.body ?? ''),
          senderId: r.senderId,
          createdAt: r.createdAt.toISOString(),
          deleted: r.deleted,
        };
      }
    }

    const formatted = {
      id: messageRecord.id,
      conversationId: messageRecord.conversationId,
      senderId: messageRecord.senderId,
      body: e2eDecision.encryptionStatus === 'encrypted' ? null : messageRecord.body,
      encrypted: e2eDecision.storeEncrypted,
      encryptionStatus: e2eDecision.encryptionStatus,
      ...(messageRecord.recipientEncryption?.length
        ? { recipientEncryption: messageRecord.recipientEncryption }
        : {}),
      ...(e2eDecision.storeEncrypted && messageRecord.envelope ? { envelope: messageRecord.envelope } : {}),
      ...(e2eDecision.storeEncrypted && messageRecord.envelopes?.length ? { envelopes: messageRecord.envelopes } : {}),
      createdAt: messageRecord.createdAt.toISOString(),
      editedAt: messageRecord.editedAt ? messageRecord.editedAt.toISOString() : null,
      deleted: messageRecord.deleted,
      replyToId: messageRecord.replyToId || undefined,
      replyTo: replyToPreview,
      forwardedFrom: messageRecord.forwardedFromSenderId
        ? {
            senderId: messageRecord.forwardedFromSenderId,
            messageId: messageRecord.forwardedFromId || undefined,
            conversationId: messageRecord.forwardedFromConversationId || undefined,
          }
        : undefined,
      reactions: [],
    };

    socket.send(
      JSON.stringify({
        type: 'message.sent',
        payload: {
          conversationId,
          ...(clientId ? { clientId } : {}),
          message: formatted,
          delivered: true,
        },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  // Check idempotency if clientId provided
  if (idemKey) {
    const existingMsgId = await fastify.redis.get(idemKey);
    if (existingMsgId) {
      const existing = await fastify.repos.messages.getById(conversationId, existingMsgId);
      if (existing) {
        let replyToPreview:
          | { id: string; body: string; senderId: string; createdAt: string; deleted: boolean }
          | undefined;
        if (existing.replyToId) {
          const r = await fastify.repos.messages.getById(conversationId, existing.replyToId);
          if (r) {
            replyToPreview = {
              id: r.id,
              body: r.encrypted ? '[Encrypted message]' : (r.body ?? ''),
              senderId: r.senderId,
              createdAt: r.createdAt.toISOString(),
              deleted: r.deleted,
            };
          }
        }

        socket.send(
          JSON.stringify({
            type: 'message.sent',
            payload: {
              conversationId,
              clientId,
              message: {
                id: existing.id,
                conversationId: existing.conversationId,
                senderId: existing.senderId,
                body: existing.encryptionStatus === 'encrypted' ? null : existing.body,
                encrypted: Boolean(existing.encrypted),
                encryptionStatus: existing.encryptionStatus ?? (existing.encrypted ? 'encrypted' : 'plaintext'),
                ...(existing.recipientEncryption?.length
                  ? { recipientEncryption: existing.recipientEncryption }
                  : {}),
                ...(existing.encrypted && existing.envelope ? { envelope: existing.envelope } : {}),
                ...(existing.encrypted && existing.envelopes?.length ? { envelopes: existing.envelopes } : {}),
                createdAt: existing.createdAt.toISOString(),
                editedAt: existing.editedAt ? existing.editedAt.toISOString() : null,
                deleted: existing.deleted,
                replyToId: existing.replyToId || undefined,
                replyTo: replyToPreview,
                forwardedFrom: existing.forwardedFromSenderId
                  ? {
                      senderId: existing.forwardedFromSenderId,
                      messageId: existing.forwardedFromId || undefined,
                      conversationId: existing.forwardedFromConversationId || undefined,
                    }
                  : undefined,
              },
              delivered: true,
            },
            ...(ackId !== undefined ? { ackId } : {}),
          })
        );
        return;
      }
    }
  }

  // Insert message into ScyllaDB
  let mentionUserIds: string[] = [];
  if (!isEncrypted) {
    if (isSpaceConversationKind(conv.kind) && conv.spaceId && conv.channelId) {
      const parsed = await parseChannelMentions(sanitized, {
        redis: fastify.redis,
        coreUrl: fastify.config.CORE_URL,
        internalToken: fastify.config.INTERNAL_TOKEN,
        spacesUrl: fastify.config.SPACES_URL,
        spaceId: conv.spaceId,
        channelId: conv.channelId,
        canMentionEveryone: ChannelChecks.mentionEveryone(channelPerms),
        log: fastify.log,
      });
      mentionUserIds = parsed.userIds;
    } else {
      const parsed = await parseMentions(sanitized, {
        redis: fastify.redis,
        coreUrl: fastify.config.CORE_URL,
        internalToken: fastify.config.INTERNAL_TOKEN,
        log: fastify.log,
      });
      mentionUserIds = parsed.userIds;
    }
  }

  // Respect block filters so blocked users do not receive stored mention flags
  if (isSpaceConversationKind(conv.kind) && mentionUserIds.length > 0 && fastify.config.INTERNAL_TOKEN) {
    const blockMap = await checkBlockStatus(
      fastify.redis,
      fastify.config.CORE_URL,
      fastify.config.INTERNAL_TOKEN,
      socket.userId,
      mentionUserIds,
      fastify.log
    );
    mentionUserIds = mentionUserIds.filter((uid) => !blockMap.get(uid)?.blocked);
  }

  const slowModeCheck = await checkAndEnforceSlowMode(
    fastify.redis,
    fastify.config.SPACES_URL,
    fastify.config.INTERNAL_TOKEN,
    conv,
    socket.userId
  );
  if (slowModeCheck.limited) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: {
          code: 'slow_mode',
          message: `Slow mode is active. Try again in ${slowModeCheck.retryAfterSeconds}s`,
          retryAfterSeconds: slowModeCheck.retryAfterSeconds,
        },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  if (isEncrypted && !conv.encryptionLocked) {
    await fastify.repos.conversations.setEncryptionLocked(conversationId, true);
    conv.encryptionLocked = true;
    await fastify.redis
      .publish(
        `ws:conv:${conversationId}`,
        JSON.stringify({
          type: 'conversation.encryption_locked',
          payload: { conversationId, encryption_locked: true, encryptionLocked: true },
        })
      )
      .catch(() => undefined);
  }

  const storedPlainBody = e2eDecision.storePlaintextBody ? sanitized : null;
  const messageRecord = await fastify.repos.messages.insert({
    conversationId,
    senderId: socket.userId,
    body: storedPlainBody,
    encrypted: e2eDecision.storeEncrypted,
    encryptionStatus: e2eDecision.encryptionStatus,
    recipientEncryption: e2eDecision.recipientEncryption,
    envelope: e2eDecision.storeEncrypted ? (hasSingleEnvelope ? envelope : validEnvelopes[0]?.envelope ?? null) : null,
    envelopes: e2eDecision.storeEncrypted && validEnvelopes.length > 0 ? validEnvelopes : null,
    replyToId: replyToId || null,
    forwardedFromId: forwardOf ? forwardOf.messageId : null,
    forwardedFromSenderId: forwardOf ? forwardSenderId : null,
    forwardedFromConversationId: forwardOf ? forwardOf.conversationId : null,
    mentions: mentionUserIds,
  });

  if (conv.kind === 'channel') {
    await fastify.repos.channelReadState.upsert(
      socket.userId,
      conversationId,
      messageRecord.id,
      messageRecord.createdAt
    );
  } else if (conv.kind === 'thread') {
    const updatedThread = await fastify.repos.threads.recordMessage(
      conversationId,
      socket.userId,
      messageRecord.createdAt
    );
    if (updatedThread && threadParentConvId) {
      await fastify.redis
        .publish(
          `ws:conv:${threadParentConvId}`,
          JSON.stringify({
            type: 'thread.reply',
            payload: {
              conversationId: threadParentConvId,
              threadConversationId: conversationId,
              parentMessageId: updatedThread.parentMessageId,
              messageCount: updatedThread.messageCount,
              lastMessageAt: updatedThread.lastMessageAt.toISOString(),
              senderId: socket.userId,
            },
          })
        )
        .catch(() => undefined);
    }
  }

  // Update user_conversations for sender & recipients (skip DM inbox updates for space channels/threads)
  if (!isSpaceConversationKind(conv.kind)) {
    await fastify.repos.userConversations.upsert({
      userId: socket.userId,
      conversationId,
      lastMessageId: messageRecord.id,
      lastMessageAt: messageRecord.createdAt,
      lastMessageBody: e2eDecision.encryptionStatus === 'encrypted' ? null : messageRecord.body,
      otherUserId: conv.kind === 'direct' ? (permittedRecipients[0] || null) : null,
      unreadDelta: 0,
    });

    // Update user_conversations for permitted recipients (unread +1)
    for (let offset = 0; offset < permittedRecipients.length; offset += 10) {
      const batch = permittedRecipients.slice(offset, offset + 10);
      await Promise.all(batch.map(recId => fastify.repos.userConversations.upsert({
        userId: recId,
        conversationId,
        lastMessageId: messageRecord.id,
        lastMessageAt: messageRecord.createdAt,
        lastMessageBody: e2eDecision.encryptionStatus === 'encrypted' ? null : messageRecord.body,
        otherUserId: conv.kind === 'direct' ? socket.userId : null,
        unreadDelta: 1,
      })));
    }
  }

  // Store idempotency key with TTL 5 min
  if (idemKey) {
    await fastify.redis.set(idemKey, messageRecord.id, 'EX', 300);
  }

  let replyToPreview:
    | { id: string; body: string; senderId: string; createdAt: string; deleted: boolean }
    | undefined;
  if (messageRecord.replyToId) {
    const r = await fastify.repos.messages.getById(conversationId, messageRecord.replyToId);
    if (r) {
      replyToPreview = {
        id: r.id,
        body: r.encrypted ? '[Encrypted message]' : (r.body ?? ''),
        senderId: r.senderId,
        createdAt: r.createdAt.toISOString(),
        deleted: r.deleted,
      };
    }
  }

  const formatted = {
    id: messageRecord.id,
    conversationId: messageRecord.conversationId,
    senderId: messageRecord.senderId,
    body: e2eDecision.encryptionStatus === 'encrypted' ? null : messageRecord.body,
    encrypted: e2eDecision.storeEncrypted,
    encryptionStatus: e2eDecision.encryptionStatus,
    ...(messageRecord.recipientEncryption?.length
      ? { recipientEncryption: messageRecord.recipientEncryption }
      : {}),
    ...(isGroupEncrypted ? { group_encrypted: true } : {}),
    ...(e2eDecision.storeEncrypted && messageRecord.envelope ? { envelope: messageRecord.envelope } : {}),
    ...(e2eDecision.storeEncrypted && messageRecord.envelopes?.length ? { envelopes: messageRecord.envelopes } : {}),
    createdAt: messageRecord.createdAt.toISOString(),
    editedAt: messageRecord.editedAt ? messageRecord.editedAt.toISOString() : null,
    deleted: messageRecord.deleted,
    replyToId: messageRecord.replyToId || undefined,
    replyTo: replyToPreview,
    forwardedFrom: messageRecord.forwardedFromSenderId
      ? {
          senderId: messageRecord.forwardedFromSenderId,
          messageId: messageRecord.forwardedFromId || undefined,
          conversationId: messageRecord.forwardedFromConversationId || undefined,
        }
      : undefined,
    reactions: [],
    mentions: messageRecord.mentions || [],
  };

  // Publish to Redis channel ws:conv:{conversationId}
  await fastify.redis.publish(
    `ws:conv:${conversationId}`,
    JSON.stringify({
      type: 'message.new',
      payload: {
        message: formatted,
        senderId: socket.userId,
      },
      originSocketId: socket.id,
    })
  );

  // Ack sender with delivered: true
  if (socket.readyState === 1) socket.send(
    JSON.stringify({
      type: 'message.sent',
      payload: {
        conversationId,
        ...(clientId ? { clientId } : {}),
        message: formatted,
        delivered: true,
      },
      ...(ackId !== undefined ? { ackId } : {}),
    })
  );

  await recordMessageLiveStats(fastify.redis, conversationId, messageRecord.id).catch((err) => {
    fastify.log.warn({ err }, 'Failed to record message stats');
  });

  if (e2eDecision.encryptionStatus === 'plaintext') {
    void fastify.search.indexMessage({
      id: messageRecord.id,
      conversationId,
      senderId: socket.userId,
      body: sanitized,
      createdAt: messageRecord.createdAt,
    }).catch((err) => {
      fastify.log.warn({ err: (err as Error).message }, 'Failed to index message in search');
    });
  }

  await emitMentionEvents({
    redis: fastify.redis,
    eventsStream: fastify.config.EVENTS_STREAM,
    coreUrl: fastify.config.CORE_URL,
    internalToken: fastify.config.INTERNAL_TOKEN,
    messageId: messageRecord.id,
    conversationId,
    conversationName: conv.name ?? null,
    senderId: socket.userId,
    mentionUserIds,
    permittedRecipients: isSpaceConversationKind(conv.kind) ? undefined : permittedRecipients,
    createdAt: messageRecord.createdAt,
    spaceId: isSpaceConversationKind(conv.kind) ? conv.spaceId ?? null : null,
    channelId: isSpaceConversationKind(conv.kind) ? conv.channelId ?? null : null,
    spacesUrl: fastify.config.SPACES_URL,
    bodyPreview: sanitized.slice(0, 120),
    log: fastify.log,
  });

  if (isSpaceConversationKind(conv.kind) || permittedRecipients.length > 0) {
    await emitMessageCreatedEvent({
      redis: fastify.redis,
      eventsStream: fastify.config.EVENTS_STREAM,
      messageId: messageRecord.id,
      conversationId,
      conversationName: conv.name ?? null,
      senderId: socket.userId,
      recipientIds: permittedRecipients,
      encrypted: e2eDecision.encryptionStatus === 'encrypted',
      bodyPreview: e2eDecision.encryptionStatus === 'encrypted' ? null : sanitized.slice(0, 120),
      spaceId: isSpaceConversationKind(conv.kind) ? conv.spaceId ?? null : null,
      channelId: isSpaceConversationKind(conv.kind) ? conv.channelId ?? null : null,
      createdAt: messageRecord.createdAt,
      log: fastify.log,
    });
  }

  // Focus (DND) Auto-Reply for Direct Messages
  if (
    conv.kind === 'direct' &&
    permittedRecipients.length === 1 &&
    fastify.config?.CORE_URL &&
    fastify.config?.INTERNAL_TOKEN
  ) {
    const peerId = permittedRecipients[0];
    if (peerId && peerId !== socket.userId) {
      try {
        const peerState = await fastify.redis.get(`presence:state:${peerId}`);
        if (peerState === 'focus') {
          const coreRes = await fetch(
            `${fastify.config.CORE_URL.replace(/\/+$/, '')}/users/${encodeURIComponent(peerId)}`,
            {
              method: 'GET',
              headers: { 'x-internal-token': fastify.config.INTERNAL_TOKEN },
              signal: AbortSignal.timeout(1500),
            }
          );
          if (coreRes.ok) {
            const peerDoc = (await coreRes.json()) as {
              focus_auto_reply?: string | null;
              focus_auto_reply_enabled?: boolean;
            };
            if (peerDoc.focus_auto_reply_enabled) {
              const rateKey = `presence:autoreply:${conversationId}:${peerId}`;
              const allowed = await fastify.redis.set(rateKey, '1', 'EX', 300, 'NX');
              if (allowed === 'OK') {
                const autoText =
                  (typeof peerDoc.focus_auto_reply === 'string' && peerDoc.focus_auto_reply.trim()) ||
                  'User is currently in Focus mode. They will reply later.';
                const autoRecord = await fastify.repos.messages.insert({
                  conversationId,
                  senderId: peerId,
                  body: autoText,
                  encrypted: false,
                  encryptionStatus: 'plaintext',
                  replyToId: messageRecord.id,
                });
                const autoFormatted = {
                  id: autoRecord.id,
                  conversationId: autoRecord.conversationId,
                  senderId: autoRecord.senderId,
                  body: autoRecord.body,
                  encrypted: false,
                  encryptionStatus: 'plaintext',
                  createdAt: autoRecord.createdAt.toISOString(),
                  editedAt: null,
                  deleted: false,
                  replyToId: messageRecord.id,
                  reactions: [],
                  mentions: [],
                };
                await fastify.redis.publish(
                  `ws:conv:${conversationId}`,
                  JSON.stringify({
                    type: 'message.new',
                    payload: { message: autoFormatted, senderId: peerId },
                  })
                );
              }
            }
          }
        }
      } catch {
        // Non-fatal auto-reply lookup failure
      }
    }
  }

  capture(socket.userId, 'message_sent', {
    conversationId,
    messageId: messageRecord.id,
    type: messageRecord.kind || 'text',
  });
}

export async function handleMessageRead(
  fastify: FastifyInstance,
  socket: ExtendedWebSocket,
  message: MessageReadIn
): Promise<void> {
  const ackId = message.id;

  // Rate limiting check
  if (!socket.rateLimiter.allowRead()) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'rate_limited', message: 'Rate limit exceeded' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  const { conversationId, messageId } = message.payload || {};

  if (!conversationId || !isValidUuid(conversationId) || !messageId || !isValidUuid(messageId)) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'invalid_payload', message: 'Invalid conversation or message id' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  const conv = await fastify.repos.conversations.getById(conversationId);
  if (!conv) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'not_a_member', message: 'User is not a member of this conversation' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  if (isSpaceConversationKind(conv.kind)) {
    try {
      await checkChannelAccess(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        socket.userId,
        ChannelChecks.view,
        fastify.log
      );
    } catch (err: any) {
      socket.send(
        JSON.stringify({
          type: 'error',
          payload: { code: err?.code || 'missing_permission', message: err?.message || 'Cannot access channel' },
          ...(ackId !== undefined ? { ackId } : {}),
        })
      );
      return;
    }
  } else if (!conv.memberIds.includes(socket.userId)) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: { code: 'not_a_member', message: 'User is not a member of this conversation' },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  const msg = await fastify.repos.messages.getById(conversationId, messageId);
  if (!msg) {
    socket.send(
      JSON.stringify({
        type: 'error',
        payload: {
          code: 'message_not_in_conversation',
          message: 'Message not found in this conversation',
        },
        ...(ackId !== undefined ? { ackId } : {}),
      })
    );
    return;
  }

  const readAt = new Date().toISOString();

  // Check reader's privacy setting for sendReadReceipts
  const privacy = await getUserPrivacy(
    fastify.redis,
    fastify.config.CORE_URL,
    fastify.config.INTERNAL_TOKEN,
    socket.userId
  );

  if (privacy.sendReadReceipts !== false) {
    await fastify.repos.receipts.upsert(conversationId, socket.userId, messageId);
    // Publish read event to conversation channel
    await fastify.redis.publish(
      `ws:conv:${conversationId}`,
      JSON.stringify({
        type: 'message.read',
        payload: {
          conversationId,
          userId: socket.userId,
          messageId,
          readAt,
        },
        originSocketId: socket.id,
      })
    );
  }

  if (conv.kind === 'channel') {
    // Private read progress is independent of public read receipt preferences.
    await fastify.repos.channelReadState.upsert(socket.userId, conversationId, messageId, msg.createdAt);
  } else if (!isSpaceConversationKind(conv.kind)) {
    await fastify.repos.userConversations.clearUnread(socket.userId, conversationId);
  }

  // Ack sender
  socket.send(
    JSON.stringify({
      type: 'message.read.ack',
      payload: {
        conversationId,
        messageId,
      },
      ...(ackId !== undefined ? { ackId } : {}),
    })
  );
}
