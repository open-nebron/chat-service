import { insertOnce } from '../lib/delivery-receipt.js';
import { registerSchedules } from '../jobs/scheduled-messages.js';
import type { FastifyPluginAsync, FastifyBaseLogger } from 'fastify';
import crypto from 'node:crypto';
import { z } from 'zod';
import cassandra from 'cassandra-driver';
import { compareTimeUuids } from '../db/repositories/receipts.js';
import { isValidUuid } from '../lib/conversation-id.js';
import { AppError, ForbiddenError, NotFoundError, SlowModeError } from '../lib/errors.js';
import { isPeerBlocked, filterGroupRecipients, checkBlockStatus } from '../lib/block-check.js';
import { getUserPrivacy } from '../lib/privacy.js';
import {
  ChannelChecks,
  checkAndEnforceSlowMode,
  checkChannelAccess,
  isSpaceConversationKind,
} from '../lib/space-permissions.js';
import { canManageMessages } from '@nebron/permissions';
import { capture } from '../lib/analytics.js';
import { getPlatformConfig } from '../lib/platform-config.js';
import { recordMessageLiveStats } from '../lib/analytics-stats.js';
import { parseMentions, parseChannelMentions } from '../lib/mention-parser.js';
import { emitMentionEvents } from '../lib/mention-events.js';
import { emitMessageCreatedEvent } from '../lib/message-events.js';
import { getCachedUserProfile, getUserPreferredLanguage } from '../lib/profile-cache.js';
import {
  fetchSpaceEmojisMap,
  resolveCustomEmojiTokens,
  type SpaceCustomEmojiItem,
} from '../lib/space-emojis.js';
import {
  fetchAuthorizedSticker,
  hydrateReactionSummaries,
  STICKER_REACTION_PREFIX,
} from '../lib/stickers.js';
import { evaluateDefaultOnE2E } from '../lib/e2e-enforcement.js';

const getMessagesParamsSchema = z
  .object({
    id: z.string(),
  })
  .strict();

const getMessagesQuerySchema = z
  .object({
    limit: z.coerce.number().int().min(1).max(100).default(30),
    before: z.string().optional(),
  })
  .strict();

const messageEnvelopeSchema = z
  .object({
    type: z.union([z.number().int(), z.string()]),
    ciphertext: z.string().min(1),
    senderDeviceId: z.string().optional(),
    iv: z.string().optional(),
  })
  .passthrough();

const multiDeviceEnvelopeItemSchema = z
  .object({
    deviceId: z.string().min(1),
    recipientUserId: z.string().optional(),
    envelope: messageEnvelopeSchema,
  })
  .strict();

const postMessageBodySchema = z
  .object({
    body: z.string().nullable().optional().default(''),
    silent: z.boolean().optional(),
    clientId: z.string().max(128).optional(),
    encrypted: z.boolean().optional().default(false),
    group_encrypted: z.boolean().optional().default(false),
    envelope: messageEnvelopeSchema.optional(),
    envelopes: z.array(multiDeviceEnvelopeItemSchema).min(1).max(64).optional(),
    recipientEncryption: z
      .array(
        z.object({
          userId: z.string().min(1),
          encrypted: z.boolean(),
        })
      )
      .max(200)
      .optional(),
    encryptionFallback: z.enum(['encrypt_error']).optional(),
    replyToId: z.string().optional(),
    forwardOf: z
      .object({
        messageId: z.string(),
        conversationId: z.string(),
        senderId: z.string().optional(),
      })
      .optional(),
  })
  .strict();

const getSingleMessageParamsSchema = z
  .object({
    id: z.string(),
    messageId: z.string(),
  })
  .strict();

const postReadBodySchema = z
  .object({
    messageId: z.string(),
  })
  .strict();

const deleteMessageParamsSchema = z
  .object({
    id: z.string(),
    messageId: z.string(),
  })
  .strict();

const patchMessageBodySchema = z
  .object({
    body: z.string(),
  })
  .strict();

const patchMessageParamsSchema = z
  .object({
    id: z.string(),
    messageId: z.string(),
  })
  .strict();

const starMessageParamsSchema = z
  .object({
    id: z.string(),
    messageId: z.string(),
  })
  .strict();

const getStarredQuerySchema = z
  .object({
    limit: z.coerce.number().int().min(1).max(100).default(30),
    before: z.string().optional(),
  })
  .strict();

const reactionParamsSchema = z
  .object({
    id: z.string(),
    messageId: z.string(),
    emoji: z.string(),
  })
  .strict();

const stickerReactionParamsSchema = z
  .object({
    id: z.string(),
    messageId: z.string(),
    stickerId: z.string(),
  })
  .strict();

const postStickerMessageBodySchema = z
  .object({
    stickerId: z.string().trim().min(1).max(128),
    replyToId: z.string().optional(),
  })
  .strict();

const getReactionsParamsSchema = z
  .object({
    id: z.string(),
    messageId: z.string(),
  })
  .strict();

export const messagesRoutes: FastifyPluginAsync = async (fastify) => {
  // GET /conversations/:id/messages?limit=30&before=<messageId> (300/min)
  fastify.get(
    '/conversations/:id/messages',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 300,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = getMessagesParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }

      const { id } = paramsResult.data;
      if (!isValidUuid(id)) {
        throw new AppError('invalid_uuid', 'Invalid conversation id', 400);
      }

      const queryResult = getMessagesQuerySchema.safeParse(request.query);
      if (!queryResult.success) {
        throw new AppError('invalid_payload', queryResult.error.message, 400);
      }

      const { limit, before } = queryResult.data;
      if (before && !isValidUuid(before)) {
        throw new AppError('invalid_uuid', 'Invalid before message id', 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      const currentUserId = request.user!.userId;
      if (isSpaceConversationKind(conv.kind)) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.viewAndHistory,
          request.log
        );
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      }

      const messages = await fastify.repos.messages.listBefore(id, before, limit);
      // NOTE: Filter must be applied AFTER pagination (fetch page, then filter) — otherwise hasMore math breaks.
      const hasMore = messages.length === limit;

      // Older clients rely on fetch-to-read. Web sends explicit receipts when visible.
      if (conv.kind === 'channel' && request.headers['x-explicit-read'] !== '1' && !before && messages.length > 0) {
        const latest = messages[0];
        if (latest) {
          void fastify.repos.channelReadState
            .upsert(currentUserId, id, latest.id, latest.createdAt)
            .catch(() => undefined);
        }
      }

      const otherSenderIds = Array.from(
        new Set(
          messages
            .filter((m) => m.kind !== 'system' && m.senderId && m.senderId !== currentUserId)
            .map((m) => m.senderId)
        )
      );

      // Run block-status check, reactions batch, and reply previews batch in parallel!
      const msgIdsAll = messages.map((m) => m.id);
      const replyToIds = Array.from(
        new Set(
          messages
            .map((m) => m.replyToId)
            .filter((rid): rid is string => Boolean(rid))
        )
      );

      const [blockMap, reactionsMap, replyPreviewsMap] = await Promise.all([
        otherSenderIds.length > 0 && fastify.config?.INTERNAL_TOKEN
          ? checkBlockStatus(
              fastify.redis,
              fastify.config.CORE_URL,
              fastify.config.INTERNAL_TOKEN,
              currentUserId,
              otherSenderIds,
              request.log
            )
          : Promise.resolve(new Map()),
        fastify.repos.reactions.batchLoadForMessages(id, msgIdsAll),
        fastify.repos.messages.batchLoadPreviews(id, replyToIds),
      ]);

      const filteredMessages = messages.filter(
        (m) =>
          m.kind === 'system' ||
          !m.senderId ||
          m.senderId === currentUserId ||
          !blockMap.get(m.senderId)?.blocked
      );

      const threadSummaryMap = new Map<
        string,
        {
          threadConversationId: string;
          messageCount: number;
          lastMessageAt: string;
          archivedAt: string | null;
          participantIds: string[];
        }
      >();
      if (conv.kind === 'channel') {
        try {
          const channelThreads = await fastify.repos.threads.listByParent(id);
          for (const t of channelThreads) {
            if (t.parentMessageId) {
              threadSummaryMap.set(t.parentMessageId, {
                threadConversationId: t.threadConversationId,
                messageCount: t.messageCount,
                lastMessageAt: t.lastMessageAt.toISOString(),
                archivedAt: t.archivedAt ? t.archivedAt.toISOString() : null,
                participantIds: t.participantIds,
              });
            }
          }
        } catch {
          // Non-fatal
        }
      }

      let spaceEmojiMap = new Map<string, SpaceCustomEmojiItem>();
      if ((conv.kind === 'channel' || conv.kind === 'thread') && conv.spaceId) {
        spaceEmojiMap = await fetchSpaceEmojisMap(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv.spaceId
        );
      }

      const formatted = await Promise.all(
        filteredMessages.map(async (m) => {
          const replyPreview = m.replyToId ? replyPreviewsMap.get(m.replyToId) : undefined;
          const threadSummary = threadSummaryMap.get(m.id);
          const resolvedEmojis =
            !m.encrypted &&
            typeof m.body === 'string' &&
            m.kind !== 'system' &&
            m.kind !== 'sticker' &&
            m.kind !== 'location_static' &&
            m.kind !== 'location_live'
              ? resolveCustomEmojiTokens(m.body, spaceEmojiMap)
              : [];
          const rawReactions = reactionsMap.get(m.id) || [];
          const reactions = rawReactions.some((r) => r.emoji.startsWith(STICKER_REACTION_PREFIX))
            ? await hydrateReactionSummaries(
                rawReactions,
                fastify.redis,
                fastify.config.CORE_URL,
                fastify.config.INTERNAL_TOKEN
              )
            : rawReactions;
          const msgEncStatus =
            m.encryptionStatus ?? (m.encrypted ? 'encrypted' : 'plaintext');
          return {
            id: m.id,
            conversationId: m.conversationId,
            senderId: m.kind === 'system' ? null : m.senderId,
            body: msgEncStatus === 'encrypted' ? null : m.body,
            encrypted: Boolean(m.encrypted),
            encryptionStatus: msgEncStatus,
            ...(m.recipientEncryption?.length
              ? { recipientEncryption: m.recipientEncryption }
              : {}),
            ...(m.encrypted && m.envelope ? { envelope: m.envelope } : {}),
            ...(m.encrypted && m.envelopes?.length ? { envelopes: m.envelopes } : {}),
            createdAt: m.createdAt.toISOString(),
            editedAt: m.editedAt ? m.editedAt.toISOString() : null,
            deleted: m.deleted,
            pinnedAt: m.pinnedAt ? m.pinnedAt.toISOString() : null,
            pinnedBy: m.pinnedBy || null,
            mentions: m.mentions || [],
            replyToId: m.replyToId || undefined,
            replyTo: replyPreview
              ? {
                  id: replyPreview.id,
                  body: replyPreview.body,
                  senderId: replyPreview.senderId,
                  createdAt: replyPreview.createdAt.toISOString(),
                  deleted: replyPreview.deleted,
                }
              : undefined,
            forwardedFrom: m.forwardedFromSenderId
              ? {
                  senderId: m.forwardedFromSenderId,
                  messageId: m.forwardedFromId || undefined,
                  conversationId: m.forwardedFromConversationId || undefined,
                }
              : undefined,
            reactions,
            kind: m.kind || undefined,
            ...(m.kind === 'bot' ? { isBot: true } : {}),
            ...(m.components && m.components.length > 0 ? { components: m.components } : {}),
            ...(m.interactionId ? { interactionId: m.interactionId } : {}),
            ...(m.fileKey ? { fileKey: m.fileKey } : {}),
            ...(m.fileSize !== null && m.fileSize !== undefined ? { fileSize: m.fileSize } : {}),
            ...(m.mimeType ? { mimeType: m.mimeType } : {}),
            ...(m.isEncrypted !== undefined ? { isEncrypted: m.isEncrypted } : {}),
            ...(resolvedEmojis.length > 0 ? { resolvedEmojis } : {}),
            ...(threadSummary ? { threadSummary } : {}),
          };
        })
      );

      return reply.status(200).send({
        data: formatted,
        hasMore,
      });
    }
  );

  // POST /conversations/:id/messages (30/min)
  fastify.post(
    '/conversations/:id/messages',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 30,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const result = await sendText(request.params, request.body, request.user!.userId, request.log);
      return result ? reply.status(201).send(result) : reply.status(204).send();
    }
  );

  registerSchedules(fastify, async job => {
    await sendText({ id: job.conversationId }, { body: job.body, silent: job.silent }, job.userId, fastify.log, true);
  });

  async function sendText(params: unknown, input: unknown, currentUserId: string, log: FastifyBaseLogger, scheduled = false) {
      const request = { params, body: input, log };
      const paramsResult = getMessagesParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }

      const { id } = paramsResult.data;
      if (!isValidUuid(id)) {
        throw new AppError('invalid_uuid', 'Invalid conversation id', 400);
      }

      const bodyResult = postMessageBodySchema.safeParse(request.body);
      if (!bodyResult.success) {
        throw new AppError('invalid_payload', bodyResult.error.message, 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      if ((scheduled || bodyResult.data.silent) && (conv.encryptionLocked ||
          !['direct','group'].includes(conv.kind) || (conv.requestState && conv.requestState !== 'active'))) {
        throw new ForbiddenError('unavailable', 'This conversation does not support this delivery option');
      }
      const pcfg = await getPlatformConfig(fastify.redis);
      if (pcfg.platform.maintenanceMode) {
        throw new AppError(
          'maintenance_mode',
          pcfg.platform.maintenanceMessage || 'Nebron is currently under maintenance',
          503
        );
      }
      const msgBodyText = bodyResult.data.body;
      if (typeof msgBodyText === 'string' && msgBodyText.length > pcfg.chat.maxMessageLength) {
        throw new AppError(
          'message_too_long',
          `Message exceeds maximum length of ${pcfg.chat.maxMessageLength} characters`,
          400
        );
      }
      // Dynamic per-user message rate limit (admin-configurable)
      if (fastify.redis && pcfg.rateLimits.messagesPerMinute > 0) {
        const bucket = Math.floor(Date.now() / 60_000);
        const rlKey = `rl:msg:${currentUserId}:${bucket}`;
        const count = await fastify.redis.incr(rlKey).catch(() => 0);
        if (count === 1) {
          await fastify.redis.expire(rlKey, 65).catch(() => undefined);
        }
        if (count > pcfg.rateLimits.messagesPerMinute) {
          throw new AppError(
            'rate_limit_exceeded',
            `Rate limit exceeded (${pcfg.rateLimits.messagesPerMinute} messages/min)`,
            429
          );
        }
      }
      let channelPerms = 0n;
      let threadParentConvId: string | null = null;
      if (isSpaceConversationKind(conv.kind)) {
        channelPerms = await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.send,
          request.log
        );
        if (conv.kind === 'thread') {
          const threadMeta = await fastify.repos.threads.getByThreadId(id);
          if (!threadMeta) {
            throw new NotFoundError('thread_not_found', 'Thread not found');
          }
          if (threadMeta.archivedAt !== null) {
            throw new ForbiddenError('thread_archived', 'Thread is archived');
          }
          threadParentConvId = threadMeta.parentConversationId;
        }
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      }

      const isGroupEncrypted = Boolean(bodyResult.data.group_encrypted);
      const isEncrypted = Boolean(bodyResult.data.encrypted || isGroupEncrypted);
      const envelope = bodyResult.data.envelope;
      const envelopes = bodyResult.data.envelopes;
      const rawBody = typeof bodyResult.data.body === 'string' ? bodyResult.data.body : '';
      const { replyToId, forwardOf, recipientEncryption, encryptionFallback } = bodyResult.data;

      if (isEncrypted && !envelope && (!envelopes || envelopes.length === 0)) {
        throw new AppError('invalid_payload', 'Encrypted message must provide envelope or envelopes', 400);
      }

      if (replyToId) {
        if (!isValidUuid(replyToId)) {
          throw new AppError('invalid_uuid', 'Invalid replyToId', 400);
        }
        const replyTarget = await fastify.repos.messages.getById(id, replyToId);
        if (!replyTarget) {
          throw new AppError('reply_to_not_found', 'Reply target message not found in conversation', 400);
        }
        if (replyTarget.deleted) {
          throw new AppError('reply_to_deleted', 'Cannot reply to a deleted message', 400);
        }
      }

      let forwardSenderId: string | null = null;
      if (forwardOf) {
        if (!isValidUuid(forwardOf.conversationId) || !isValidUuid(forwardOf.messageId)) {
          throw new AppError('invalid_uuid', 'Invalid forwardOf conversationId or messageId', 400);
        }
        const srcConv = await fastify.repos.conversations.getById(forwardOf.conversationId);
        if (!srcConv) {
          throw new NotFoundError('conversation_not_found', 'Source conversation not found');
        }
        if (isSpaceConversationKind(srcConv.kind)) {
          try {
            await checkChannelAccess(
              fastify.redis,
              fastify.config.SPACES_URL,
              fastify.config.INTERNAL_TOKEN,
              srcConv,
              currentUserId,
              ChannelChecks.viewAndHistory,
              request.log
            );
          } catch {
            throw new ForbiddenError('forward_source_inaccessible', 'Cannot forward message from inaccessible conversation');
          }
        } else if (!srcConv.memberIds.includes(currentUserId)) {
          throw new ForbiddenError('forward_source_inaccessible', 'Cannot forward message from inaccessible conversation');
        }
        const srcMsg = await fastify.repos.messages.getById(forwardOf.conversationId, forwardOf.messageId);
        if (!srcMsg) {
          throw new NotFoundError('message_not_found', 'Source message to forward not found');
        }
        if (srcMsg.deleted) {
          throw new AppError('forward_deleted_message', 'Cannot forward a deleted message', 400);
        }
        forwardSenderId = forwardOf.senderId || srcMsg.senderId;
      }

      if ((!isEncrypted || rawBody.length > 0) && rawBody.includes('\u0000')) {
        throw new AppError('invalid_payload', 'Message cannot contain null bytes', 400);
      }

      // Strip control characters except newline and tab
      const sanitized = rawBody
        // eslint-disable-next-line no-control-regex
        .replace(/[\u0001-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, '')
        .trim();

      if (!isEncrypted && !forwardOf && sanitized.length === 0) {
        throw new AppError('empty_message', 'Message body cannot be empty', 400);
      }

      if ((!isEncrypted || sanitized.length > 0) && sanitized.length > 4000) {
        throw new AppError('message_too_long', 'Message cannot exceed 4000 characters', 400);
      }

      const e2eDecision = await evaluateDefaultOnE2E({
        conv,
        senderId: currentUserId,
        isEncrypted,
        sanitizedBody: sanitized,
        envelope: envelope ?? null,
        envelopes: envelopes ?? null,
        recipientEncryption: recipientEncryption ?? null,
        encryptionFallback: encryptionFallback ?? null,
        redis: fastify.redis,
        coreUrl: fastify.config?.CORE_URL,
        spacesUrl: fastify.config?.SPACES_URL,
        internalToken: fastify.config?.INTERNAL_TOKEN,
        logger: request.log,
      });

      // Check request_state
      if (conv.requestState === 'rejected') {
        // do NOT store message, return 204 silent
        return null;
      }

      if (conv.requestState === 'pending') {
        if (isEncrypted && !conv.encryptionLocked) {
          await fastify.repos.conversations.setEncryptionLocked(id, true);
          conv.encryptionLocked = true;
          try {
            await fastify.redis.publish(
              `ws:conv:${id}`,
              JSON.stringify({
                type: 'conversation.encryption_locked',
                payload: { conversationId: id, encryption_locked: true, encryptionLocked: true },
              })
            );
          } catch {
            // Non-fatal
          }
        }

        const storedPlainBody = e2eDecision.storePlaintextBody ? sanitized : null;
        const delivery = await insertOnce(fastify.redis, currentUserId, id, bodyResult.data.clientId, () => fastify.repos.messages.insert({
          conversationId: id,
          senderId: currentUserId,
          body: storedPlainBody,
          encrypted: e2eDecision.storeEncrypted,
          encryptionStatus: e2eDecision.encryptionStatus,
          recipientEncryption: e2eDecision.recipientEncryption,
          envelope: e2eDecision.storeEncrypted ? (envelope ?? envelopes?.[0]?.envelope ?? null) : null,
          envelopes: e2eDecision.storeEncrypted ? (envelopes ?? null) : null,
          replyToId: replyToId || null,
          forwardedFromId: forwardOf ? forwardOf.messageId : null,
          forwardedFromSenderId: forwardOf ? forwardSenderId : null,
          forwardedFromConversationId: forwardOf ? forwardOf.conversationId : null,
        }));
        if (delivery.receipt) return { data: delivery.receipt };
        const message = delivery.message;

        await recordMessageLiveStats(fastify.redis, id, message.id);

        if (e2eDecision.encryptionStatus === 'plaintext') {
          try {
            await fastify.search.indexMessage({
              id: message.id,
              conversationId: id,
              senderId: currentUserId,
              body: sanitized,
              createdAt: message.createdAt,
            });
          } catch (err) {
            request.log.warn({ err: (err as Error).message }, 'Failed to index message in search');
          }
        }

        const recipientId =
          conv.memberIds.find((m) => m !== currentUserId) || null;

        // Update sender's user_conversations normally (lastMessage etc.)
        await fastify.repos.userConversations.upsert({
          userId: currentUserId,
          conversationId: id,
          lastMessageId: message.id,
          lastMessageAt: message.createdAt,
          lastMessageBody: e2eDecision.encryptionStatus === 'encrypted' ? null : message.body,
          otherUserId: recipientId,
          unreadDelta: 0,
          isPending: true,
        });

        // do NOT fan out to recipient's WS
        // do NOT update recipient's user_conversations

        let replyToPreview:
          | { id: string; body: string; senderId: string; createdAt: string; deleted: boolean }
          | undefined;
        if (message.replyToId) {
          const r = await fastify.repos.messages.getById(id, message.replyToId);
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
          id: message.id,
          conversationId: message.conversationId,
          senderId: message.senderId,
          body: e2eDecision.encryptionStatus === 'encrypted' ? null : message.body,
          encrypted: e2eDecision.storeEncrypted,
          encryptionStatus: e2eDecision.encryptionStatus,
          ...(message.recipientEncryption?.length
            ? { recipientEncryption: message.recipientEncryption }
            : {}),
          ...(e2eDecision.storeEncrypted && message.envelope ? { envelope: message.envelope } : {}),
          ...(e2eDecision.storeEncrypted && message.envelopes?.length ? { envelopes: message.envelopes } : {}),
          createdAt: message.createdAt.toISOString(),
          editedAt: message.editedAt ? message.editedAt.toISOString() : null,
          deleted: message.deleted,
          replyToId: message.replyToId || undefined,
          replyTo: replyToPreview,
          forwardedFrom: message.forwardedFromSenderId
            ? {
                senderId: message.forwardedFromSenderId,
                messageId: message.forwardedFromId || undefined,
                conversationId: message.forwardedFromConversationId || undefined,
              }
            : undefined,
          reactions: [],
          kind: message.kind || undefined,
        };

        capture(currentUserId, 'message_sent', { conversationId: id, messageId: message.id, type: message.kind || 'text' });

        return { data: formatted };
      }

      let permittedRecipients: string[] = [];

      if (isSpaceConversationKind(conv.kind)) {
        permittedRecipients = [];
      } else if (conv.kind === 'group') {
        const filterRes = await filterGroupRecipients(
          fastify.redis,
          fastify.config.CORE_URL,
          fastify.config.INTERNAL_TOKEN,
          currentUserId,
          conv.memberIds,
          request.log
        );
        permittedRecipients = filterRes.permitted;

        if (permittedRecipients.length === 0) {
          // If NO members permit (all blocked or no other members) → 204 silent drop
          return null;
        }
      } else {
        const recipientId =
          conv.memberIds.find((m) => m !== currentUserId) || currentUserId;

        // Check block state: if recipient has blocked sender, return 204 No Content silently
        if (recipientId !== currentUserId && fastify.config?.INTERNAL_TOKEN) {
          const isBlocked = await isPeerBlocked(
            fastify.redis,
            fastify.config.CORE_URL,
            fastify.config.INTERNAL_TOKEN,
            currentUserId,
            recipientId,
            request.log
          );
          if (isBlocked) {
            return null;
          }
          permittedRecipients = [recipientId];
        }
      }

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
            log: request.log,
          });
          mentionUserIds = parsed.userIds;
        } else {
          const parsed = await parseMentions(sanitized, {
            redis: fastify.redis,
            coreUrl: fastify.config.CORE_URL,
            internalToken: fastify.config.INTERNAL_TOKEN,
            log: request.log,
          });
          mentionUserIds = parsed.userIds;
        }
      }

      if (isSpaceConversationKind(conv.kind) && mentionUserIds.length > 0 && fastify.config?.INTERNAL_TOKEN) {
        const blockMap = await checkBlockStatus(
          fastify.redis,
          fastify.config.CORE_URL,
          fastify.config.INTERNAL_TOKEN,
          currentUserId,
          mentionUserIds,
          request.log
        );
        mentionUserIds = mentionUserIds.filter((uid) => !blockMap.get(uid)?.blocked);
      }

      const slowModeCheck = await checkAndEnforceSlowMode(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        currentUserId
      );
      if (slowModeCheck.limited) {
        throw new SlowModeError(slowModeCheck.retryAfterSeconds);
      }

      if (isEncrypted && !conv.encryptionLocked) {
        await fastify.repos.conversations.setEncryptionLocked(id, true);
        conv.encryptionLocked = true;
        try {
          await fastify.redis.publish(
            `ws:conv:${id}`,
            JSON.stringify({
              type: 'conversation.encryption_locked',
              payload: { conversationId: id, encryption_locked: true, encryptionLocked: true },
            })
          );
        } catch {
          // Non-fatal
        }
      }

      const storedPlainBody = e2eDecision.storePlaintextBody ? sanitized : null;
      const delivery = await insertOnce(fastify.redis, currentUserId, id, bodyResult.data.clientId, () => fastify.repos.messages.insert({
        conversationId: id,
        senderId: currentUserId,
        body: storedPlainBody,
        encrypted: e2eDecision.storeEncrypted,
        encryptionStatus: e2eDecision.encryptionStatus,
        recipientEncryption: e2eDecision.recipientEncryption,
        envelope: e2eDecision.storeEncrypted ? (envelope ?? envelopes?.[0]?.envelope ?? null) : null,
        envelopes: e2eDecision.storeEncrypted ? (envelopes ?? null) : null,
        replyToId: replyToId || null,
        forwardedFromId: forwardOf ? forwardOf.messageId : null,
        forwardedFromSenderId: forwardOf ? forwardSenderId : null,
        forwardedFromConversationId: forwardOf ? forwardOf.conversationId : null,
        mentions: mentionUserIds,
      }));
      if (delivery.receipt) return { data: delivery.receipt };
      const message = delivery.message;

      if (conv.kind === 'channel') {
        await fastify.repos.channelReadState.upsert(
          currentUserId,
          id,
          message.id,
          message.createdAt
        );
      } else if (conv.kind === 'thread') {
        const updatedThread = await fastify.repos.threads.recordMessage(
          id,
          currentUserId,
          message.createdAt
        );
        if (updatedThread && threadParentConvId) {
          await fastify.redis
            .publish(
              `ws:conv:${threadParentConvId}`,
              JSON.stringify({
                type: 'thread.reply',
                payload: {
                  conversationId: threadParentConvId,
                  threadConversationId: id,
                  parentMessageId: updatedThread.parentMessageId,
                  messageCount: updatedThread.messageCount,
                  lastMessageAt: updatedThread.lastMessageAt.toISOString(),
                  senderId: currentUserId,
                },
              })
            )
            .catch(() => undefined);
        }
      }

      await recordMessageLiveStats(fastify.redis, id, message.id);

      if (e2eDecision.encryptionStatus === 'plaintext') {
        void fastify.search.indexMessage({
          id: message.id,
          conversationId: id,
          senderId: currentUserId,
          body: sanitized,
          createdAt: message.createdAt,
        }).catch((err) => {
          request.log.warn({ err: (err as Error).message }, 'Failed to index message in search');
        });
      }

      // Update user_conversations for sender & recipients (skip DM inbox updates for space channels/threads)
      if (!isSpaceConversationKind(conv.kind)) {
        await fastify.repos.userConversations.upsert({
          userId: currentUserId,
          conversationId: id,
          lastMessageId: message.id,
          lastMessageAt: message.createdAt,
          lastMessageBody: e2eDecision.encryptionStatus === 'encrypted' ? null : message.body,
          otherUserId: conv.kind === 'direct' ? (permittedRecipients[0] || null) : null,
          unreadDelta: 0,
        });

        // Update user_conversations for permitted recipients (unread +1)
        for (let offset = 0; offset < permittedRecipients.length; offset += 10) {
          const batch = permittedRecipients.slice(offset, offset + 10);
          await Promise.all(batch.map(recId => fastify.repos.userConversations.upsert({
            userId: recId,
            conversationId: id,
            lastMessageId: message.id,
            lastMessageAt: message.createdAt,
            lastMessageBody: e2eDecision.encryptionStatus === 'encrypted' ? null : message.body,
            otherUserId: conv.kind === 'direct' ? currentUserId : null,
            unreadDelta: 1,
          })));
        }
      }

      let replyToPreview:
        | { id: string; body: string; senderId: string; createdAt: string; deleted: boolean }
        | undefined;
      if (message.replyToId) {
        const r = await fastify.repos.messages.getById(id, message.replyToId);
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

      let postResolvedEmojis: Array<{ token: string; name: string; imageUrl: string }> = [];
      if (!isEncrypted && typeof message.body === 'string' && isSpaceConversationKind(conv.kind) && conv.spaceId) {
        const emojiMap = await fetchSpaceEmojisMap(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv.spaceId
        );
        postResolvedEmojis = resolveCustomEmojiTokens(message.body, emojiMap);
      }

      const formatted = {
        id: message.id,
        conversationId: message.conversationId,
        senderId: message.senderId,
        body: e2eDecision.encryptionStatus === 'encrypted' ? null : message.body,
        encrypted: e2eDecision.storeEncrypted,
        encryptionStatus: e2eDecision.encryptionStatus,
        ...(message.recipientEncryption?.length
          ? { recipientEncryption: message.recipientEncryption }
          : {}),
        ...(isGroupEncrypted ? { group_encrypted: true } : {}),
        ...(e2eDecision.storeEncrypted && message.envelope ? { envelope: message.envelope } : {}),
        ...(e2eDecision.storeEncrypted && message.envelopes?.length ? { envelopes: message.envelopes } : {}),
        createdAt: message.createdAt.toISOString(),
        editedAt: message.editedAt ? message.editedAt.toISOString() : null,
        deleted: message.deleted,
        replyToId: message.replyToId || undefined,
        replyTo: replyToPreview,
        forwardedFrom: message.forwardedFromSenderId
          ? {
              senderId: message.forwardedFromSenderId,
              messageId: message.forwardedFromId || undefined,
              conversationId: message.forwardedFromConversationId || undefined,
            }
          : undefined,
        reactions: [],
        kind: message.kind || undefined,
        pinnedAt: null,
        pinnedBy: null,
        mentions: message.mentions || [],
        ...(postResolvedEmojis.length > 0 ? { resolvedEmojis: postResolvedEmojis } : {}),
      };

      try {
        await fastify.redis.publish(
          `ws:conv:${id}`,
          JSON.stringify({
            type: 'message.new',
            payload: {
              message: formatted,
              silent: bodyResult.data.silent,
              senderId: currentUserId,
            },
          })
        );
      } catch (err: unknown) {
        request.log.warn({ err: (err as Error).message }, 'Failed publishing new message to Redis');
      }

      if (!bodyResult.data.silent) await emitMentionEvents({
        redis: fastify.redis,
        eventsStream: fastify.config.EVENTS_STREAM,
        coreUrl: fastify.config.CORE_URL,
        internalToken: fastify.config.INTERNAL_TOKEN,
        messageId: message.id,
        conversationId: id,
        conversationName: conv.name ?? null,
        senderId: currentUserId,
        mentionUserIds,
        permittedRecipients: isSpaceConversationKind(conv.kind) ? undefined : permittedRecipients,
        createdAt: message.createdAt,
        spaceId: isSpaceConversationKind(conv.kind) ? conv.spaceId ?? null : null,
        channelId: isSpaceConversationKind(conv.kind) ? conv.channelId ?? null : null,
        spacesUrl: fastify.config.SPACES_URL,
        bodyPreview: sanitized.slice(0, 120),
        log: request.log,
      });

      if (!bodyResult.data.silent && (isSpaceConversationKind(conv.kind) || permittedRecipients.length > 0)) {
        await emitMessageCreatedEvent({
          redis: fastify.redis,
          eventsStream: fastify.config.EVENTS_STREAM,
          messageId: message.id,
          conversationId: id,
          conversationName: conv.name ?? null,
          senderId: currentUserId,
          recipientIds: permittedRecipients,
          encrypted: isEncrypted,
          bodyPreview: isEncrypted ? null : sanitized.slice(0, 120),
          spaceId: isSpaceConversationKind(conv.kind) ? conv.spaceId ?? null : null,
          channelId: isSpaceConversationKind(conv.kind) ? conv.channelId ?? null : null,
          createdAt: message.createdAt,
          log: request.log,
        });
      }

      capture(currentUserId, 'message_sent', { conversationId: id, messageId: message.id, type: message.kind || 'text' });

      return { data: formatted };
  }

  // POST /conversations/:id/messages/sticker (30/min)
  fastify.post(
    '/conversations/:id/messages/sticker',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 30,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = getMessagesParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }

      const { id } = paramsResult.data;
      if (!isValidUuid(id)) {
        throw new AppError('invalid_uuid', 'Invalid conversation id', 400);
      }

      const bodyResult = postStickerMessageBodySchema.safeParse(request.body);
      if (!bodyResult.success) {
        throw new AppError('invalid_payload', bodyResult.error.message, 400);
      }

      const { stickerId, replyToId } = bodyResult.data;

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      const currentUserId = request.user!.userId;
      let threadParentConvId: string | null = null;
      if (isSpaceConversationKind(conv.kind)) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.send,
          request.log
        );
        if (conv.kind === 'thread') {
          const threadMeta = await fastify.repos.threads.getByThreadId(id);
          if (!threadMeta) {
            throw new NotFoundError('thread_not_found', 'Thread not found');
          }
          if (threadMeta.archivedAt !== null) {
            throw new ForbiddenError('thread_archived', 'Thread is archived');
          }
          threadParentConvId = threadMeta.parentConversationId;
        }
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      }

      if (replyToId) {
        if (!isValidUuid(replyToId)) {
          throw new AppError('invalid_uuid', 'Invalid replyToId', 400);
        }
        const replyTarget = await fastify.repos.messages.getById(id, replyToId);
        if (!replyTarget) {
          throw new AppError('reply_to_not_found', 'Reply target message not found in conversation', 400);
        }
        if (replyTarget.deleted) {
          throw new AppError('reply_to_deleted', 'Cannot reply to a deleted message', 400);
        }
      }

      const sticker = await fetchAuthorizedSticker(
        fastify.config.CORE_URL,
        fastify.config.INTERNAL_TOKEN,
        stickerId,
        currentUserId,
        true
      );

      const stickerBody = JSON.stringify({
        stickerId: sticker.id,
        packId: sticker.packId,
        fileUrl: sticker.fileUrl,
        name: sticker.name,
        format: sticker.format,
        width: sticker.width,
        height: sticker.height,
      });

      if (conv.requestState === 'rejected') {
        return reply.status(204).send();
      }

      let permittedRecipients: string[] = [];
      if (conv.requestState !== 'pending') {
        if (isSpaceConversationKind(conv.kind)) {
          permittedRecipients = [];
        } else if (conv.kind === 'group') {
          const filterRes = await filterGroupRecipients(
            fastify.redis,
            fastify.config.CORE_URL,
            fastify.config.INTERNAL_TOKEN,
            currentUserId,
            conv.memberIds,
            request.log
          );
          permittedRecipients = filterRes.permitted;
          if (permittedRecipients.length === 0) {
            return reply.status(204).send();
          }
        } else {
          const recipientId = conv.memberIds.find((m) => m !== currentUserId) || currentUserId;
          if (recipientId !== currentUserId && fastify.config?.INTERNAL_TOKEN) {
            const isBlocked = await isPeerBlocked(
              fastify.redis,
              fastify.config.CORE_URL,
              fastify.config.INTERNAL_TOKEN,
              currentUserId,
              recipientId,
              request.log
            );
            if (isBlocked) {
              return reply.status(204).send();
            }
            permittedRecipients = [recipientId];
          }
        }
      }

      const slowModeCheck = await checkAndEnforceSlowMode(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        currentUserId
      );
      if (slowModeCheck.limited) {
        throw new SlowModeError(slowModeCheck.retryAfterSeconds);
      }

      const message = await fastify.repos.messages.insert({
        conversationId: id,
        senderId: currentUserId,
        body: stickerBody,
        kind: 'sticker',
        replyToId: replyToId || null,
      });

      await recordMessageLiveStats(fastify.redis, id, message.id);

      if (conv.kind === 'channel') {
        await fastify.repos.channelReadState.upsert(
          currentUserId,
          id,
          message.id,
          message.createdAt
        );
      } else if (conv.kind === 'thread') {
        const updatedThread = await fastify.repos.threads.recordMessage(
          id,
          currentUserId,
          message.createdAt
        );
        if (updatedThread && threadParentConvId) {
          await fastify.redis
            .publish(
              `ws:conv:${threadParentConvId}`,
              JSON.stringify({
                type: 'thread.reply',
                payload: {
                  conversationId: threadParentConvId,
                  threadConversationId: id,
                  parentMessageId: updatedThread.parentMessageId,
                  messageCount: updatedThread.messageCount,
                  lastMessageAt: updatedThread.lastMessageAt.toISOString(),
                  senderId: currentUserId,
                },
              })
            )
            .catch(() => undefined);
        }
      } else if (conv.requestState === 'pending') {
        const recipientId = conv.memberIds.find((m) => m !== currentUserId) || null;
        await fastify.repos.userConversations.upsert({
          userId: currentUserId,
          conversationId: id,
          lastMessageId: message.id,
          lastMessageAt: message.createdAt,
          lastMessageBody: '[Sticker]',
          otherUserId: recipientId,
          unreadDelta: 0,
          isPending: true,
        });
      } else {
        await fastify.repos.userConversations.upsert({
          userId: currentUserId,
          conversationId: id,
          lastMessageId: message.id,
          lastMessageAt: message.createdAt,
          lastMessageBody: '[Sticker]',
          otherUserId: conv.kind === 'direct' ? (permittedRecipients[0] || null) : null,
          unreadDelta: 0,
        });
        for (const recId of permittedRecipients) {
          await fastify.repos.userConversations.upsert({
            userId: recId,
            conversationId: id,
            lastMessageId: message.id,
            lastMessageAt: message.createdAt,
            lastMessageBody: '[Sticker]',
            otherUserId: conv.kind === 'direct' ? currentUserId : null,
            unreadDelta: 1,
          });
        }
      }

      let replyToPreview:
        | { id: string; body: string; senderId: string; createdAt: string; deleted: boolean }
        | undefined;
      if (message.replyToId) {
        const r = await fastify.repos.messages.getById(id, message.replyToId);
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
        id: message.id,
        conversationId: message.conversationId,
        senderId: message.senderId,
        body: message.body,
        createdAt: message.createdAt.toISOString(),
        editedAt: message.editedAt ? message.editedAt.toISOString() : null,
        deleted: message.deleted,
        replyToId: message.replyToId || undefined,
        replyTo: replyToPreview,
        reactions: [],
        kind: 'sticker',
        pinnedAt: null,
        pinnedBy: null,
        mentions: [],
      };

      if (conv.requestState !== 'pending') {
        try {
          await fastify.redis.publish(
            `ws:conv:${id}`,
            JSON.stringify({
              type: 'message.new',
              payload: {
                message: formatted,
                senderId: currentUserId,
              },
            })
          );
        } catch (err: unknown) {
          request.log.warn({ err: (err as Error).message }, 'Failed publishing sticker message to Redis');
        }

        if (!isSpaceConversationKind(conv.kind) && permittedRecipients.length > 0) {
          await emitMessageCreatedEvent({
            redis: fastify.redis,
            eventsStream: fastify.config.EVENTS_STREAM,
            messageId: message.id,
            conversationId: id,
            conversationName: conv.name ?? null,
            senderId: currentUserId,
            recipientIds: permittedRecipients,
            encrypted: false,
            bodyPreview: 'Sent a sticker',
            createdAt: message.createdAt,
            log: request.log,
          });
        }
      }

      capture(currentUserId, 'message_sent', {
        conversationId: id,
        messageId: message.id,
        type: 'sticker',
      });

      return reply.status(201).send({
        data: formatted,
      });
    }
  );

  // GET /conversations/:id/messages/pinned (60/min) — must precede :messageId route
  fastify.get(
    '/conversations/:id/messages/pinned',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 60,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = getMessagesParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }
      const { id } = paramsResult.data;
      if (!isValidUuid(id)) {
        throw new AppError('invalid_uuid', 'Invalid conversation id', 400);
      }

      const queryResult = getMessagesQuerySchema.safeParse(request.query);
      if (!queryResult.success) {
        throw new AppError('invalid_payload', queryResult.error.message, 400);
      }
      const { limit, before } = queryResult.data;

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      const currentUserId = request.user!.userId;
      if (isSpaceConversationKind(conv.kind)) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.viewAndHistory,
          request.log
        );
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      }

      const { messages, hasMore, nextCursor } = await fastify.repos.messages.listPinned(
        id,
        before,
        limit
      );

      let filtered = messages;
      const otherSenders = Array.from(
        new Set(
          messages
            .filter((m) => m.kind !== 'system' && m.senderId && m.senderId !== currentUserId)
            .map((m) => m.senderId)
        )
      );
      if (otherSenders.length > 0 && fastify.config?.INTERNAL_TOKEN) {
        const blockMap = await checkBlockStatus(
          fastify.redis,
          fastify.config.CORE_URL,
          fastify.config.INTERNAL_TOKEN,
          currentUserId,
          otherSenders,
          request.log
        );
        filtered = messages.filter(
          (m) =>
            m.kind === 'system' ||
            !m.senderId ||
            m.senderId === currentUserId ||
            !blockMap.get(m.senderId)?.blocked
        );
      }

      const data = filtered.map((m) => ({
        id: m.id,
        conversationId: m.conversationId,
        senderId: m.kind === 'system' ? null : m.senderId,
        body: m.body,
        createdAt: m.createdAt.toISOString(),
        editedAt: m.editedAt ? m.editedAt.toISOString() : null,
        deleted: m.deleted,
        pinnedAt: m.pinnedAt ? m.pinnedAt.toISOString() : null,
        pinnedBy: m.pinnedBy || null,
        kind: m.kind || undefined,
        mentions: m.mentions || [],
      }));

      return reply.status(200).send({
        data,
        hasMore,
        nextCursor,
      });
    }
  );

  // POST /conversations/:id/messages/:messageId/pin (30/min)
  fastify.post(
    '/conversations/:id/messages/:messageId/pin',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 30,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = getSingleMessageParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }
      const { id, messageId } = paramsResult.data;
      if (!isValidUuid(id) || !isValidUuid(messageId)) {
        throw new AppError('invalid_uuid', 'Invalid conversation or message id', 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      const currentUserId = request.user!.userId;
      if (isSpaceConversationKind(conv.kind)) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.manageMessages,
          request.log
        );
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      } else if (conv.kind === 'group' && conv.ownerId && conv.ownerId !== currentUserId) {
        throw new ForbiddenError('missing_permission', 'Only group admins can pin messages');
      }

      const { pinnedAt, newlyPinned } = await fastify.repos.messages.pinMessage(
        id,
        messageId,
        currentUserId
      );

      const at = pinnedAt.toISOString();
      try {
        await fastify.redis.publish(
          `ws:conv:${id}`,
          JSON.stringify({
            type: 'message.pinned',
            payload: {
              conversationId: id,
              messageId,
              pinnedBy: currentUserId,
              pinnedAt: at,
            },
          })
        );
      } catch {
        // Non-blocking WS publish
      }

      if (newlyPinned) {
        try {
          await fastify.redis.xadd(
            fastify.config.EVENTS_STREAM,
            '*',
            'event',
            JSON.stringify({
              type: 'chat.message.pinned',
              payload: {
                conversationId: id,
                messageId,
                pinnedBy: currentUserId,
                at,
              },
            })
          );
        } catch {
          // Non-blocking stream publish
        }

        if (conv.kind === 'channel') {
          let adminName = currentUserId.slice(0, 8);
          try {
            const prof = await getCachedUserProfile(
              fastify.redis,
              fastify.config.CORE_URL,
              fastify.config.INTERNAL_TOKEN,
              currentUserId,
              request.log
            );
            adminName = prof.name || prof.username || adminName;
          } catch {
            // Fallback to short id
          }

          const sysData = { messageId, adminId: currentUserId, adminName };
          const sysMsg = await fastify.repos.messages.insert({
            conversationId: id,
            senderId: null,
            body: JSON.stringify({ type: 'pin_added', data: sysData }),
            kind: 'system',
            mentions: [],
          });

          const sysFormatted = {
            id: sysMsg.id,
            conversationId: sysMsg.conversationId,
            senderId: null,
            body: sysMsg.body,
            createdAt: sysMsg.createdAt.toISOString(),
            editedAt: null,
            deleted: false,
            reactions: [],
            kind: 'system',
          };

          try {
            await fastify.redis.publish(
              `ws:conv:${id}`,
              JSON.stringify({
                type: 'message.new',
                payload: { message: sysFormatted, senderId: null },
              })
            );
            await fastify.redis.xadd(
              fastify.config.EVENTS_STREAM,
              '*',
              'event',
              JSON.stringify({
                type: 'chat.message.system',
                payload: {
                  conversationId: id,
                  messageId: sysMsg.id,
                  systemType: 'pin_added',
                  metadata: sysData,
                  at: sysMsg.createdAt.toISOString(),
                },
              })
            );
          } catch {
            // Non-blocking
          }
        }
      }

      return reply.status(204).send();
    }
  );

  // DELETE /conversations/:id/messages/:messageId/pin (30/min)
  fastify.delete(
    '/conversations/:id/messages/:messageId/pin',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 30,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = getSingleMessageParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }
      const { id, messageId } = paramsResult.data;
      if (!isValidUuid(id) || !isValidUuid(messageId)) {
        throw new AppError('invalid_uuid', 'Invalid conversation or message id', 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      const currentUserId = request.user!.userId;
      if (isSpaceConversationKind(conv.kind)) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.manageMessages,
          request.log
        );
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      } else if (conv.kind === 'group' && conv.ownerId && conv.ownerId !== currentUserId) {
        throw new ForbiddenError('missing_permission', 'Only group admins can unpin messages');
      }

      await fastify.repos.messages.unpinMessage(id, messageId);
      const at = new Date().toISOString();

      try {
        await fastify.redis.publish(
          `ws:conv:${id}`,
          JSON.stringify({
            type: 'message.unpinned',
            payload: { conversationId: id, messageId, by: currentUserId, at },
          })
        );
        await fastify.redis.xadd(
          fastify.config.EVENTS_STREAM,
          '*',
          'event',
          JSON.stringify({
            type: 'chat.message.unpinned',
            payload: { conversationId: id, messageId, by: currentUserId, at },
          })
        );
      } catch {
        // Non-blocking
      }

      return reply.status(204).send();
    }
  );

  // GET /conversations/:id/messages/:messageId (60/min)
  fastify.get(
    '/conversations/:id/messages/:messageId',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 60,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = getSingleMessageParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }

      const { id, messageId } = paramsResult.data;
      if (!isValidUuid(id) || !isValidUuid(messageId)) {
        throw new AppError('invalid_uuid', 'Invalid conversation or message id', 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      const currentUserId = request.user!.userId;
      if (!conv) {
        throw new NotFoundError('message_not_found', 'Message not found');
      }
      if (conv.kind === 'channel') {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.viewAndHistory,
          request.log
        );
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new NotFoundError('message_not_found', 'Message not found');
      }

      const m = await fastify.repos.messages.getById(id, messageId);
      if (!m) {
        throw new NotFoundError('message_not_found', 'Message not found');
      }

      if (m.kind !== 'system' && m.senderId && m.senderId !== currentUserId && fastify.config?.INTERNAL_TOKEN) {
        const blocked = await isPeerBlocked(
          fastify.redis,
          fastify.config.CORE_URL,
          fastify.config.INTERNAL_TOKEN,
          currentUserId,
          m.senderId,
          request.log
        );
        if (blocked) {
          throw new NotFoundError('message_not_found', 'Message not found');
        }
      }

      const reactions = await fastify.repos.reactions.listForMessage(id, messageId);
      let replyToPreview:
        | { id: string; body: string; senderId: string; createdAt: string; deleted: boolean }
        | undefined;
      if (m.replyToId) {
        const r = await fastify.repos.messages.getById(id, m.replyToId);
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
        id: m.id,
        conversationId: m.conversationId,
        senderId: m.kind === 'system' ? null : m.senderId,
        body: m.encrypted ? null : m.body,
        encrypted: Boolean(m.encrypted),
        ...(m.encrypted && m.envelope ? { envelope: m.envelope } : {}),
        createdAt: m.createdAt.toISOString(),
        editedAt: m.editedAt ? m.editedAt.toISOString() : null,
        deleted: m.deleted,
        pinnedAt: m.pinnedAt ? m.pinnedAt.toISOString() : null,
        pinnedBy: m.pinnedBy || null,
        replyToId: m.replyToId || undefined,
        replyTo: replyToPreview,
        forwardedFrom: m.forwardedFromSenderId
          ? {
              senderId: m.forwardedFromSenderId,
              messageId: m.forwardedFromId || undefined,
              conversationId: m.forwardedFromConversationId || undefined,
            }
          : undefined,
        reactions,
        kind: m.kind || undefined,
        ...(m.kind === 'bot' ? { isBot: true } : {}),
        ...(m.components && m.components.length > 0 ? { components: m.components } : {}),
        ...(m.interactionId ? { interactionId: m.interactionId } : {}),
      };

      return reply.status(200).send({
        data: formatted,
      });
    }
  );

  // POST /conversations/:id/read (120/min)
  fastify.post(
    '/conversations/:id/read',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 120,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = getMessagesParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }

      const { id } = paramsResult.data;
      if (!isValidUuid(id)) {
        throw new AppError('invalid_uuid', 'Invalid conversation id', 400);
      }

      const bodyResult = postReadBodySchema.safeParse(request.body);
      if (!bodyResult.success) {
        throw new AppError('invalid_payload', bodyResult.error.message, 400);
      }

      const { messageId } = bodyResult.data;
      if (!isValidUuid(messageId)) {
        throw new AppError('invalid_uuid', 'Invalid message id', 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      const currentUserId = request.user!.userId;
      if (isSpaceConversationKind(conv.kind)) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.view,
          request.log
        );
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      }

      const msg = await fastify.repos.messages.getById(id, messageId);
      if (!msg) {
        throw new AppError(
          'message_not_in_conversation',
          'Message not found in this conversation',
          400
        );
      }

      // Check reader's privacy setting for sendReadReceipts
      const privacy = await getUserPrivacy(
        fastify.redis,
        fastify.config.CORE_URL,
        fastify.config.INTERNAL_TOKEN,
        currentUserId
      );

      if (privacy.sendReadReceipts !== false) {
        await fastify.repos.receipts.upsert(id, currentUserId, messageId);
      }
      if (conv.kind === 'channel') {
        await fastify.repos.channelReadState.upsert(currentUserId, id, messageId, msg.createdAt);
      } else if (!isSpaceConversationKind(conv.kind)) {
        await fastify.repos.userConversations.clearUnread(currentUserId, id);
      }

      return reply.status(204).send();
    }
  );

  // DELETE /conversations/:id/messages/:messageId (10/min)
  fastify.delete(
    '/conversations/:id/messages/:messageId',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 10,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = deleteMessageParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }

      const { id, messageId } = paramsResult.data;
      if (!isValidUuid(id) || !isValidUuid(messageId)) {
        throw new AppError('invalid_uuid', 'Invalid conversation id or message id', 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      const currentUserId = request.user!.userId;
      let canDeleteAnyChannelMessage = false;
      if (isSpaceConversationKind(conv.kind)) {
        const perms = await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.view,
          request.log
        );
        canDeleteAnyChannelMessage = canManageMessages(perms);
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      }

      const msg = await fastify.repos.messages.getById(id, messageId);
      if (!msg) {
        throw new NotFoundError('message_not_found', 'Message not found');
      }

      if (msg.senderId !== currentUserId && !canDeleteAnyChannelMessage) {
        throw new ForbiddenError(
          'not_message_owner',
          'You can only delete your own messages'
        );
      }

      if (msg.senderId === currentUserId) {
        await fastify.repos.messages.softDelete(id, messageId, currentUserId);
      } else {
        await fastify.repos.messages.adminDelete(id, messageId);
      }

      if (msg.fileKey) {
        try {
          await fastify.mediaR2?.deleteObject(msg.fileKey);
        } catch (err) {
          request.log.warn({ err: (err as Error).message }, 'Failed to delete R2 object for deleted message');
        }
        if (msg.fileSize && msg.fileSize > 0) {
          const zenuxsUserId = request.user?.zenuxsUserId ?? null;
          try {
            await fastify.zenuxsQuota?.refundQuota(zenuxsUserId, msg.fileSize);
          } catch (err) {
            request.log.warn({ err: (err as Error).message }, 'Failed to refund quota for deleted message');
          }
        }
      }
      try {
        await fastify.search.deleteMessage(messageId);
      } catch (err) {
        request.log.warn({ err: (err as Error).message }, 'Failed to delete message in search');
      }

      // Broadcast message.deleted to ws:conv channel and direct user channels
      const deletePayload = {
        conversationId: id,
        messageId,
        deletedBy: currentUserId,
      };

      try {
        await fastify.redis.publish(
          `ws:conv:${id}`,
          JSON.stringify({
            type: 'message.deleted',
            payload: deletePayload,
          })
        );
      } catch (err: unknown) {
        request.log.warn({ err: (err as Error).message }, 'Failed publishing message.deleted to ws:conv');
      }

      for (const mId of conv.memberIds) {
        try {
          await fastify.redis.publish(
            `ws:user:${mId}`,
            JSON.stringify({
              type: 'message.deleted',
              payload: deletePayload,
            })
          );
        } catch {
          // Ignore
        }
      }

      try {
        await fastify.redis.xadd(
          fastify.config.EVENTS_STREAM,
          '*',
          'type',
          'chat.message.deleted',
          'payload',
          JSON.stringify({
            conversationId: id,
            messageId,
            deletedBy: currentUserId,
            spaceId: conv.spaceId ?? null,
            channelId: conv.channelId ?? null,
            recipientIds: conv.memberIds ?? [],
            encrypted: Boolean(conv.encryptionLocked),
            at: new Date().toISOString(),
          })
        );
      } catch (err: unknown) {
        request.log.warn({ err: (err as Error).message }, 'Failed publishing chat.message.deleted to nebron.events');
      }

      capture(currentUserId, 'message_deleted', { conversationId: id, messageId });

      return reply.status(204).send();
    }
  );

  // PATCH /conversations/:id/messages/:messageId (10/min)
  fastify.patch(
    '/conversations/:id/messages/:messageId',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 10,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = patchMessageParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }

      const { id, messageId } = paramsResult.data;
      if (!isValidUuid(id) || !isValidUuid(messageId)) {
        throw new AppError('invalid_uuid', 'Invalid conversation id or message id', 400);
      }

      const bodyResult = patchMessageBodySchema.safeParse(request.body);
      if (!bodyResult.success) {
        throw new AppError('invalid_payload', bodyResult.error.message, 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      const currentUserId = request.user!.userId;
      if (isSpaceConversationKind(conv.kind)) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.view,
          request.log
        );
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      }

      const msg = await fastify.repos.messages.getById(id, messageId);
      if (!msg) {
        throw new NotFoundError('message_not_found', 'Message not found');
      }

      if (msg.senderId !== currentUserId) {
        throw new ForbiddenError('not_message_owner', 'You can only edit your own messages');
      }

      if (msg.deleted) {
        throw new AppError('message_deleted', 'Cannot edit a deleted message', 400);
      }

      if ((msg.editCount ?? 0) >= 10) {
        throw new AppError('edit_limit_reached', 'Message cannot be edited more than 10 times', 400);
      }

      const rawBody = bodyResult.data.body;
      if (rawBody.includes('\u0000')) {
        throw new AppError('invalid_payload', 'Message cannot contain null bytes', 400);
      }

      const sanitized = rawBody
        // eslint-disable-next-line no-control-regex
        .replace(/[\u0001-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, '')
        .trim();

      if (sanitized.length === 0) {
        throw new AppError('empty_message', 'Message body cannot be empty', 400);
      }

      if (sanitized.length > 4000) {
        throw new AppError('message_too_long', 'Message cannot exceed 4000 characters', 400);
      }

      const newEditCount = (msg.editCount ?? 0) + 1;
      const updated = await fastify.repos.messages.updateBody(id, messageId, sanitized, newEditCount);
      try {
        await fastify.search.updateMessage(messageId, sanitized);
      } catch (err) {
        request.log.warn({ err: (err as Error).message }, 'Failed to update message in search');
      }

      const formatted = {
        id: updated.id,
        conversationId: updated.conversationId,
        senderId: updated.senderId,
        body: updated.body,
        createdAt: updated.createdAt.toISOString(),
        editedAt: updated.editedAt ? updated.editedAt.toISOString() : null,
        deleted: updated.deleted,
        kind: updated.kind || undefined,
      };

      const editPayload = {
        conversationId: id,
        messageId,
        senderId: currentUserId,
        body: updated.body,
        editedAt: updated.editedAt ? updated.editedAt.toISOString() : new Date().toISOString(),
        message: formatted,
      };

      try {
        await fastify.redis.publish(
          `ws:conv:${id}`,
          JSON.stringify({
            type: 'message.edited',
            payload: editPayload,
          })
        );
      } catch (err: unknown) {
        request.log.warn({ err: (err as Error).message }, 'Failed publishing message.edited to ws:conv');
      }

      for (const mId of conv.memberIds) {
        try {
          await fastify.redis.publish(
            `ws:user:${mId}`,
            JSON.stringify({
              type: 'message.edited',
              payload: editPayload,
            })
          );
        } catch {
          // Ignore
        }
      }

      try {
        await fastify.redis.xadd(
          fastify.config.EVENTS_STREAM,
          '*',
          'type',
          'chat.message.edited',
          'payload',
          JSON.stringify({
            conversationId: id,
            messageId,
            senderId: currentUserId,
            body: conv.encryptionLocked ? null : updated.body,
            encrypted: Boolean(conv.encryptionLocked),
            spaceId: conv.spaceId ?? null,
            channelId: conv.channelId ?? null,
            recipientIds: conv.memberIds ?? [],
            editedAt: updated.editedAt ? updated.editedAt.toISOString() : new Date().toISOString(),
          })
        );
      } catch (err: unknown) {
        request.log.warn({ err: (err as Error).message }, 'Failed publishing chat.message.edited to nebron.events');
      }

      capture(currentUserId, 'message_edited', { conversationId: id, messageId });

      return reply.status(200).send({ data: formatted });
    }
  );

  // POST /conversations/:id/messages/:messageId/star (60/min, idempotent)
  fastify.post(
    '/conversations/:id/messages/:messageId/star',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 60,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = starMessageParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }

      const { id, messageId } = paramsResult.data;
      if (!isValidUuid(id) || !isValidUuid(messageId)) {
        throw new AppError('invalid_uuid', 'Invalid conversation id or message id', 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      const currentUserId = request.user!.userId;
      if (isSpaceConversationKind(conv.kind)) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.view,
          request.log
        );
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      }

      const msg = await fastify.repos.messages.getById(id, messageId);
      if (!msg) {
        throw new NotFoundError('message_not_found', 'Message not found');
      }

      const starredAt = await fastify.repos.starredMessages.add(currentUserId, id, messageId);

      const starPayload = {
        userId: currentUserId,
        conversationId: id,
        messageId,
        starredAt: starredAt.toISOString(),
      };

      try {
        await fastify.redis.publish(
          `ws:user:${currentUserId}`,
          JSON.stringify({
            type: 'message.starred',
            payload: starPayload,
          })
        );
      } catch (err: unknown) {
        request.log.warn({ err: (err as Error).message }, 'Failed publishing message.starred to ws:user');
      }

      try {
        await fastify.redis.xadd(
          fastify.config.EVENTS_STREAM,
          '*',
          'type',
          'chat.message.starred',
          'payload',
          JSON.stringify(starPayload)
        );
      } catch (err: unknown) {
        request.log.warn({ err: (err as Error).message }, 'Failed publishing chat.message.starred to nebron.events');
      }

      return reply.status(204).send();
    }
  );

  // DELETE /conversations/:id/messages/:messageId/star (60/min, idempotent)
  fastify.delete(
    '/conversations/:id/messages/:messageId/star',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 60,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = starMessageParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }

      const { id, messageId } = paramsResult.data;
      if (!isValidUuid(id) || !isValidUuid(messageId)) {
        throw new AppError('invalid_uuid', 'Invalid conversation id or message id', 400);
      }

      const currentUserId = request.user!.userId;
      await fastify.repos.starredMessages.remove(currentUserId, id, messageId);

      const now = new Date();
      const unstarPayload = {
        userId: currentUserId,
        conversationId: id,
        messageId,
        at: now.toISOString(),
      };

      try {
        await fastify.redis.publish(
          `ws:user:${currentUserId}`,
          JSON.stringify({
            type: 'message.unstarred',
            payload: unstarPayload,
          })
        );
      } catch (err: unknown) {
        request.log.warn({ err: (err as Error).message }, 'Failed publishing message.unstarred to ws:user');
      }

      try {
        await fastify.redis.xadd(
          fastify.config.EVENTS_STREAM,
          '*',
          'type',
          'chat.message.unstarred',
          'payload',
          JSON.stringify(unstarPayload)
        );
      } catch (err: unknown) {
        request.log.warn({ err: (err as Error).message }, 'Failed publishing chat.message.unstarred to nebron.events');
      }

      return reply.status(204).send();
    }
  );

  const handleAddReaction = async (
    request: any,
    reply: any,
    id: string,
    messageId: string,
    emojiToken: string
  ) => {
    if (!isValidUuid(id) || !isValidUuid(messageId)) {
      throw new AppError('invalid_uuid', 'Invalid conversation id or message id', 400);
    }

    const emoji = emojiToken.trim();
    if (!emoji || emoji.length > 80) {
      throw new AppError('invalid_payload', 'Invalid emoji parameter', 400);
    }

    const conv = await fastify.repos.conversations.getById(id);
    if (!conv) {
      throw new NotFoundError('conversation_not_found', 'Conversation not found');
    }

    const currentUserId = request.user!.userId;
    if (isSpaceConversationKind(conv.kind)) {
      await checkChannelAccess(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        currentUserId,
        ChannelChecks.react,
        request.log
      );
    } else if (!conv.memberIds.includes(currentUserId)) {
      throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
    }

    const msg = await fastify.repos.messages.getById(id, messageId);
    if (!msg) {
      throw new NotFoundError('message_not_found', 'Message not found');
    }
    if (msg.deleted) {
      throw new AppError('message_deleted', 'Cannot react to a deleted message', 400);
    }

    let stickerMeta: { id: string; fileUrl: string; name: string } | undefined;
    if (emoji.startsWith(STICKER_REACTION_PREFIX)) {
      const sid = emoji.slice(STICKER_REACTION_PREFIX.length);
      if (!sid) {
        throw new AppError('invalid_payload', 'Invalid sticker reaction identifier', 400);
      }
      const st = await fetchAuthorizedSticker(
        fastify.config.CORE_URL,
        fastify.config.INTERNAL_TOKEN,
        sid,
        currentUserId,
        true
      );
      stickerMeta = { id: st.id, fileUrl: st.fileUrl, name: st.name };
    }

    const rawSummaries = await fastify.repos.reactions.add(id, messageId, emoji, currentUserId);
    const summaries = await hydrateReactionSummaries(
      rawSummaries,
      fastify.redis,
      fastify.config.CORE_URL,
      fastify.config.INTERNAL_TOKEN
    );

    const now = new Date();
    const reactionPayload = {
      conversationId: id,
      ...(conv.spaceId ? { spaceId: conv.spaceId } : {}),
      ...(conv.encryptionLocked ? { encrypted: true } : {}),
      messageId,
      emoji,
      userId: currentUserId,
      createdAt: now.toISOString(),
      ...(stickerMeta
        ? {
            stickerId: stickerMeta.id,
            stickerUrl: stickerMeta.fileUrl,
            stickerName: stickerMeta.name,
          }
        : {}),
    };

    try {
      await fastify.redis.publish(
        `ws:conv:${id}`,
        JSON.stringify({
          type: 'reaction.added',
          payload: reactionPayload,
        })
      );
    } catch (err: unknown) {
      request.log.warn({ err: (err as Error).message }, 'Failed publishing reaction.added to ws:conv');
    }

    for (const mId of conv.memberIds) {
      try {
        await fastify.redis.publish(
          `ws:user:${mId}`,
          JSON.stringify({
            type: 'reaction.added',
            payload: reactionPayload,
          })
        );
      } catch {
        // Ignore
      }
    }

    try {
      await fastify.redis.xadd(
        fastify.config.EVENTS_STREAM,
        '*',
        'type',
        'chat.message.reaction.added',
        'payload',
        JSON.stringify(reactionPayload)
      );
    } catch (err: unknown) {
      request.log.warn({ err: (err as Error).message }, 'Failed publishing chat.message.reaction.added to nebron.events');
    }

    return reply.status(200).send({ data: { reactions: summaries } });
  };

  const handleRemoveReaction = async (
    request: any,
    reply: any,
    id: string,
    messageId: string,
    emojiToken: string
  ) => {
    if (!isValidUuid(id) || !isValidUuid(messageId)) {
      throw new AppError('invalid_uuid', 'Invalid conversation id or message id', 400);
    }

    const emoji = emojiToken.trim();
    if (!emoji || emoji.length > 80) {
      throw new AppError('invalid_payload', 'Invalid emoji parameter', 400);
    }

    const conv = await fastify.repos.conversations.getById(id);
    if (!conv) {
      throw new NotFoundError('conversation_not_found', 'Conversation not found');
    }

    const currentUserId = request.user!.userId;
    if (isSpaceConversationKind(conv.kind)) {
      await checkChannelAccess(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        currentUserId,
        ChannelChecks.view,
        request.log
      );
    } else if (!conv.memberIds.includes(currentUserId)) {
      throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
    }

    const msg = await fastify.repos.messages.getById(id, messageId);
    if (!msg) {
      throw new NotFoundError('message_not_found', 'Message not found');
    }
    if (msg.deleted) {
      throw new AppError('message_deleted', 'Cannot delete reaction from a deleted message', 400);
    }

    const rawSummaries = await fastify.repos.reactions.remove(id, messageId, emoji, currentUserId);
    const summaries = await hydrateReactionSummaries(
      rawSummaries,
      fastify.redis,
      fastify.config.CORE_URL,
      fastify.config.INTERNAL_TOKEN
    );

    const reactionPayload = {
      conversationId: id,
      ...(conv.spaceId ? { spaceId: conv.spaceId } : {}),
      ...(conv.encryptionLocked ? { encrypted: true } : {}),
      messageId,
      emoji,
      userId: currentUserId,
    };

    try {
      await fastify.redis.publish(
        `ws:conv:${id}`,
        JSON.stringify({
          type: 'reaction.removed',
          payload: reactionPayload,
        })
      );
    } catch (err: unknown) {
      request.log.warn({ err: (err as Error).message }, 'Failed publishing reaction.removed to ws:conv');
    }

    for (const mId of conv.memberIds) {
      try {
        await fastify.redis.publish(
          `ws:user:${mId}`,
          JSON.stringify({
            type: 'reaction.removed',
            payload: reactionPayload,
          })
        );
      } catch {
        // Ignore
      }
    }

    try {
      await fastify.redis.xadd(
        fastify.config.EVENTS_STREAM,
        '*',
        'type',
        'chat.message.reaction.removed',
        'payload',
        JSON.stringify(reactionPayload)
      );
    } catch (err: unknown) {
      request.log.warn({ err: (err as Error).message }, 'Failed publishing chat.message.reaction.removed to nebron.events');
    }

    return reply.status(200).send({ data: { reactions: summaries } });
  };

  // PUT /conversations/:id/messages/:messageId/reactions/sticker/:stickerId (60/min)
  fastify.put(
    '/conversations/:id/messages/:messageId/reactions/sticker/:stickerId',
    {
      preHandler: fastify.authenticate,
      config: { rateLimit: { max: 60, timeWindow: 60000 } },
    },
    async (request, reply) => {
      const parsed = stickerReactionParamsSchema.safeParse(request.params);
      if (!parsed.success) {
        throw new AppError('invalid_payload', parsed.error.message, 400);
      }
      const { id, messageId, stickerId } = parsed.data;
      return handleAddReaction(
        request,
        reply,
        id,
        messageId,
        `${STICKER_REACTION_PREFIX}${decodeURIComponent(stickerId)}`
      );
    }
  );

  // DELETE /conversations/:id/messages/:messageId/reactions/sticker/:stickerId (60/min)
  fastify.delete(
    '/conversations/:id/messages/:messageId/reactions/sticker/:stickerId',
    {
      preHandler: fastify.authenticate,
      config: { rateLimit: { max: 60, timeWindow: 60000 } },
    },
    async (request, reply) => {
      const parsed = stickerReactionParamsSchema.safeParse(request.params);
      if (!parsed.success) {
        throw new AppError('invalid_payload', parsed.error.message, 400);
      }
      const { id, messageId, stickerId } = parsed.data;
      return handleRemoveReaction(
        request,
        reply,
        id,
        messageId,
        `${STICKER_REACTION_PREFIX}${decodeURIComponent(stickerId)}`
      );
    }
  );

  // PUT /conversations/:id/messages/:messageId/reactions/:emoji (60/min)
  fastify.put(
    '/conversations/:id/messages/:messageId/reactions/:emoji',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 60,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = reactionParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }
      const { id, messageId } = paramsResult.data;
      return handleAddReaction(request, reply, id, messageId, decodeURIComponent(paramsResult.data.emoji));
    }
  );

  // DELETE /conversations/:id/messages/:messageId/reactions/:emoji (60/min)
  fastify.delete(
    '/conversations/:id/messages/:messageId/reactions/:emoji',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 60,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = reactionParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }
      const { id, messageId } = paramsResult.data;
      return handleRemoveReaction(request, reply, id, messageId, decodeURIComponent(paramsResult.data.emoji));
    }
  );

  // GET /conversations/:id/messages/:messageId/reactions (120/min)
  fastify.get(
    '/conversations/:id/messages/:messageId/reactions',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 120,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const paramsResult = getReactionsParamsSchema.safeParse(request.params);
      if (!paramsResult.success) {
        throw new AppError('invalid_payload', paramsResult.error.message, 400);
      }

      const { id, messageId } = paramsResult.data;
      if (!isValidUuid(id) || !isValidUuid(messageId)) {
        throw new AppError('invalid_uuid', 'Invalid conversation id or message id', 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      const currentUserId = request.user!.userId;
      if (isSpaceConversationKind(conv.kind)) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.viewAndHistory,
          request.log
        );
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      }

      const msg = await fastify.repos.messages.getById(id, messageId);
      if (!msg) {
        throw new NotFoundError('message_not_found', 'Message not found');
      }

      const rawSummaries = await fastify.repos.reactions.listForMessage(id, messageId, 50);
      const summaries = await hydrateReactionSummaries(
        rawSummaries,
        fastify.redis,
        fastify.config.CORE_URL,
        fastify.config.INTERNAL_TOKEN
      );

      return reply.status(200).send({ data: { reactions: summaries } });
    }
  );

  // GET /starred?limit=30&before=<ISO> (60/min)
  fastify.get(
    '/starred',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 60,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const queryResult = getStarredQuerySchema.safeParse(request.query);
      if (!queryResult.success) {
        throw new AppError('invalid_payload', queryResult.error.message, 400);
      }

      const { limit, before } = queryResult.data;
      const currentUserId = request.user!.userId;

      const rows = await fastify.repos.starredMessages.listForUser(currentUserId, limit, before);
      const hasMore = rows.length === limit;

      const data = await Promise.all(
        rows.map(async (row) => {
          const msg = await fastify.repos.messages.getById(row.conversationId, row.messageId);
          return {
            userId: row.userId,
            starredAt: row.starredAt.toISOString(),
            conversationId: row.conversationId,
            messageId: row.messageId,
            message: msg
              ? {
                  id: msg.id,
                  conversationId: msg.conversationId,
                  senderId: msg.senderId,
                  body: msg.body,
                  createdAt: msg.createdAt.toISOString(),
                  editedAt: msg.editedAt ? msg.editedAt.toISOString() : null,
                  deleted: msg.deleted,
                }
              : null,
          };
        })
      );

      return reply.status(200).send({
        data,
        hasMore,
      });
    }
  );

  // GET /users/me/mentions?limit=20&before=<ISO> (60/min)
  fastify.get(
    '/users/me/mentions',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 60,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const querySchema = z
        .object({
          limit: z.coerce.number().int().min(1).max(50).default(20),
          before: z.string().optional(),
          scope: z.enum(['spaces', 'all']).default('spaces'),
        })
        .strict();
      const queryResult = querySchema.safeParse(request.query);
      if (!queryResult.success) {
        throw new AppError('invalid_payload', queryResult.error.message, 400);
      }

      const { limit, before, scope } = queryResult.data;
      const currentUserId = request.user!.userId;

      // Overfetch so skipping DMs, deleted messages, non-member channels, or blocked senders still fills the page.
      const [rawRows, readStateMap] = await Promise.all([
        fastify.repos.messages.listMentionsByUser(currentUserId, before, Math.min(limit + 40, 100)),
        fastify.repos.channelReadState.listForUser(currentUserId),
      ]);

      const items: Array<{
        conversationId: string;
        messageId: string;
        body: string;
        senderId: string;
        spaceId: string | null;
        channelId: string | null;
        isRead: boolean;
        sender: {
          userId: string;
          username: string;
          name: string | null;
          avatarUrl: string | null;
          verified: boolean;
        };
        conversationPreview: {
          kind: string;
          name: string | null;
          peerName: string | null;
          avatarUrl: string | null;
        };
        createdAt: string;
      }> = [];

      let hasMore = false;
      let unreadCount = 0;

      // Batch & deduplicate lookups in parallel (eliminates ~400 sequential calls -> ~4 parallel batches!)
      const uniqueConvIds = Array.from(new Set(rawRows.map((r) => r.conversationId)));
      const convEntries = await Promise.all(
        uniqueConvIds.map(async (cid) => [cid, await fastify.repos.conversations.getById(cid)] as const)
      );
      const convMap = new Map(convEntries);

      // Space badges stay scoped to channels. Only the unified inbox opts into chat mentions.
      const candidateRows = rawRows.filter((row) => {
        const conv = convMap.get(row.conversationId);
        if (!conv) return false;
        if (isSpaceConversationKind(conv.kind)) return true;
        return scope === 'all' && ['direct', 'group'].includes(conv.kind) &&
          conv.memberIds.includes(currentUserId) && (!conv.requestState || conv.requestState === 'active');
      });

      const candidateIds = Array.from(new Set(candidateRows.map((r) => r.conversationId)));
      const uniqueSenderIds = Array.from(new Set(candidateRows.map((r) => r.senderId).filter(Boolean)));

      // Check channel access once per unique channel + batch block status in parallel
      const chatReads = new Map<string, string>();
      const [accessEntries, blockMap] = await Promise.all([
        Promise.all(
          candidateIds.map(async (cid) => {
            const conv = convMap.get(cid);
            if (!conv) return [cid, false] as const;
            if (!isSpaceConversationKind(conv.kind)) {
              const receipts = await fastify.repos.receipts.list(cid);
              const own = receipts.find(receipt => receipt.userId === currentUserId);
              if (own) chatReads.set(cid, own.lastReadId);
              return [cid, true] as const;
            }
            try {
              await checkChannelAccess(
                fastify.redis,
                fastify.config.SPACES_URL,
                fastify.config.INTERNAL_TOKEN,
                conv,
                currentUserId,
                ChannelChecks.viewAndHistory,
                request.log
              );
              return [cid, true] as const;
            } catch {
              return [cid, false] as const;
            }
          })
        ),
        uniqueSenderIds.length > 0 && fastify.config?.INTERNAL_TOKEN
          ? checkBlockStatus(
              fastify.redis,
              fastify.config.CORE_URL,
              fastify.config.INTERNAL_TOKEN,
              currentUserId,
              uniqueSenderIds,
              request.log
            )
          : Promise.resolve(new Map()),
      ]);
      const accessMap = new Map(accessEntries);

      const eligibleRows = candidateRows.filter(
        (row) => accessMap.get(row.conversationId) && !blockMap.get(row.senderId)?.blocked
      );

      // Pre-compute read state and pick the page rows to hydrate
      const rowsToHydrate: typeof eligibleRows = [];
      const rowReadMap = new Map<string, boolean>();
      for (const row of eligibleRows) {
        let isRead = false;
        const lastReadId = chatReads.get(row.conversationId) ?? readStateMap.get(row.conversationId)?.lastReadId;
        if (lastReadId) {
          try {
            const msgUuid = cassandra.types.TimeUuid.fromString(row.messageId);
            const lastReadUuid = cassandra.types.TimeUuid.fromString(lastReadId);
            isRead = compareTimeUuids(msgUuid, lastReadUuid) <= 0;
          } catch {
            isRead = false;
          }
        }
        rowReadMap.set(`${row.conversationId}:${row.messageId}`, isRead);
        if (!isRead) unreadCount += 1;
        if (rowsToHydrate.length < limit) {
          rowsToHydrate.push(row);
        } else {
          hasMore = true;
        }
      }

      // Fetch message bodies & sender profiles in parallel
      const msgResults = await Promise.all(
        rowsToHydrate.map((row) => fastify.repos.messages.getById(row.conversationId, row.messageId))
      );
      const hydrateSenderIds = Array.from(
        new Set(msgResults.filter((m) => m && !m.deleted).map((m) => m!.senderId))
      );
      const senderEntries = await Promise.all(
        hydrateSenderIds.map(async (sid) => [
          sid,
          await getCachedUserProfile(
            fastify.redis,
            fastify.config.CORE_URL,
            fastify.config.INTERNAL_TOKEN,
            sid,
            request.log
          ),
        ] as const)
      );
      const senderMap = new Map(senderEntries);

      for (let i = 0; i < rowsToHydrate.length; i++) {
        const row = rowsToHydrate[i];
        const msg = msgResults[i];
        if (!row) continue;
        const isRead = rowReadMap.get(`${row.conversationId}:${row.messageId}`) ?? false;
        if (!msg || msg.deleted) {
          if (!isRead) unreadCount = Math.max(0, unreadCount - 1);
          continue;
        }
        const conv = convMap.get(row.conversationId)!;
        const sender = senderMap.get(msg.senderId)!;
        items.push({
          conversationId: row.conversationId,
          messageId: row.messageId,
          body: msg.encrypted ? '[Encrypted message]' : (msg.body ?? ''),
          senderId: msg.senderId,
          spaceId: conv.spaceId ?? null,
          channelId: conv.channelId ?? row.conversationId,
          isRead,
          sender,
          conversationPreview: {
            kind: conv.kind,
            name: isSpaceConversationKind(conv.kind) ? (conv.name ? `#${conv.name}` : 'Channel') : (conv.name || 'Direct message'),
            peerName: null,
            avatarUrl: null,
          },
          createdAt: msg.createdAt.toISOString(),
        });
      }

      return reply.status(200).send({
        data: items,
        hasMore,
        unreadCount,
      });
    }
  );

  // POST /users/me/mentions/read — mark one or all Space mentions read (syncs with channel_read_state)
  fastify.post(
    '/users/me/mentions/read',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 60,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const bodySchema = z
        .object({
          conversationId: z.string().optional(),
          messageId: z.string().optional(),
        })
        .strict();
      const parsed = bodySchema.safeParse(request.body ?? {});
      if (!parsed.success) {
        throw new AppError('invalid_payload', parsed.error.message, 400);
      }

      const currentUserId = request.user!.userId;
      const { conversationId, messageId } = parsed.data;

      if (conversationId && messageId) {
        if (!isValidUuid(conversationId) || !isValidUuid(messageId)) {
          throw new AppError('invalid_uuid', 'Invalid conversation or message id', 400);
        }
        const conv = await fastify.repos.conversations.getById(conversationId);
        if (!conv || !isSpaceConversationKind(conv.kind)) {
          throw new NotFoundError('conversation_not_found', 'Space channel not found');
        }
        const msg = await fastify.repos.messages.getById(conversationId, messageId);
        await fastify.repos.channelReadState.upsert(
          currentUserId,
          conversationId,
          messageId,
          msg?.createdAt ?? new Date()
        );
        return reply.status(200).send({ ok: true, markedCount: 1 });
      }

      // Mark all recent Space mentions read by advancing channel_read_state to the latest mention per channel.
      const rawRows = await fastify.repos.messages.listMentionsByUser(currentUserId, undefined, 100);
      const latestByConv = new Map<string, { messageId: string; createdAt: Date }>();
      for (const row of rawRows) {
        const existing = latestByConv.get(row.conversationId);
        if (!existing) {
          latestByConv.set(row.conversationId, {
            messageId: row.messageId,
            createdAt: row.createdAt instanceof Date ? row.createdAt : new Date(row.createdAt),
          });
          continue;
        }
        try {
          if (
            compareTimeUuids(
              cassandra.types.TimeUuid.fromString(row.messageId),
              cassandra.types.TimeUuid.fromString(existing.messageId)
            ) > 0
          ) {
            latestByConv.set(row.conversationId, {
              messageId: row.messageId,
              createdAt: row.createdAt instanceof Date ? row.createdAt : new Date(row.createdAt),
            });
          }
        } catch {
          // Ignore malformed TimeUuid
        }
      }

      let markedCount = 0;
      for (const [convId, entry] of latestByConv.entries()) {
        const conv = await fastify.repos.conversations.getById(convId);
        if (!conv || !isSpaceConversationKind(conv.kind)) continue;
        await fastify.repos.channelReadState.upsert(
          currentUserId,
          convId,
          entry.messageId,
          entry.createdAt
        );
        markedCount += 1;
      }

      return reply.status(200).send({ ok: true, markedCount });
    }
  );

  // POST /messages/:messageId/translate?lang=<targetLang> (30/min per user)
  fastify.post(
    '/messages/:messageId/translate',
    {
      preHandler: fastify.authenticate,
      config: {
        rateLimit: {
          max: 30,
          timeWindow: 60000,
        },
      },
    },
    async (request, reply) => {
      const { messageId } = request.params as { messageId?: string };
      const { lang } = (request.query as { lang?: string } | undefined) || {};
      const bodyLang = (request.body as { lang?: string } | undefined)?.lang;

      if (!messageId || !isValidUuid(messageId)) {
        throw new AppError('invalid_uuid', 'Invalid message id', 400);
      }

      const rawLang = (lang || bodyLang)?.trim();
      if (rawLang && !/^[a-zA-Z]{2,3}(-[a-zA-Z0-9]{2,8})*$/.test(rawLang)) {
        throw new AppError('invalid_payload', 'lang must be a valid BCP-47 language tag', 400);
      }

      const message = await fastify.repos.messages.getByMessageId(messageId);
      if (!message || message.deleted) {
        throw new NotFoundError('message_not_found', 'Message not found');
      }

      const conv = await fastify.repos.conversations.getById(message.conversationId);
      const currentUserId = request.user!.userId;
      if (!conv) {
        throw new NotFoundError('message_not_found', 'Message not found');
      }

      if (isSpaceConversationKind(conv.kind) && conv.spaceId && conv.channelId) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          currentUserId,
          ChannelChecks.viewAndHistory,
          request.log
        );
      } else if (conv.kind === 'thread') {
        const threadMeta = await fastify.repos.threads.getByThreadId(conv.id);
        const parentConv = threadMeta?.parentConversationId
          ? await fastify.repos.conversations.getById(threadMeta.parentConversationId)
          : null;
        if (parentConv && isSpaceConversationKind(parentConv.kind)) {
          await checkChannelAccess(
            fastify.redis,
            fastify.config.SPACES_URL,
            fastify.config.INTERNAL_TOKEN,
            parentConv,
            currentUserId,
            ChannelChecks.viewAndHistory,
            request.log
          );
        } else if (!parentConv?.memberIds.includes(currentUserId)) {
          throw new ForbiddenError('not_a_member', 'You are not a member of this conversation');
        }
      } else if (!conv.memberIds.includes(currentUserId)) {
        throw new ForbiddenError('not_a_member', 'You are not a member of this conversation');
      }

      if (
        message.kind !== 'system' &&
        message.senderId &&
        message.senderId !== currentUserId &&
        fastify.config?.INTERNAL_TOKEN
      ) {
        const blocked = await isPeerBlocked(
          fastify.redis,
          fastify.config.CORE_URL,
          fastify.config.INTERNAL_TOKEN,
          currentUserId,
          message.senderId,
          request.log
        );
        if (blocked) {
          throw new NotFoundError('message_not_found', 'Message not found');
        }
      }

      if (
        message.kind === 'sticker' ||
        message.kind === 'location_static' ||
        message.kind === 'location_live'
      ) {
        throw new AppError('invalid_payload', 'Message has no translatable text', 400);
      }

      const sourceText = message.body?.trim();
      if (!sourceText) {
        throw new AppError('invalid_payload', 'Message has no translatable text', 400);
      }

      const resolvedLang = (
        rawLang ||
        (await getUserPreferredLanguage(
          fastify.redis,
          fastify.config.CORE_URL,
          fastify.config.INTERNAL_TOKEN,
          currentUserId,
          request.log
        ))
      ).trim();

      const parts = resolvedLang.split('-');
      const primary = (parts[0] || 'en').toLowerCase();
      const targetLang =
        parts.length === 1
          ? primary
          : `${primary}-${parts.slice(1).join('-')}`;

      const textDigest = crypto.createHash('sha256').update(sourceText, 'utf8').digest('hex');
      const cacheKey = `translation:${textDigest}:${targetLang}`;

      try {
        const cached = await fastify.redis.get(cacheKey);
        if (cached) {
          const parsed = JSON.parse(cached) as {
            translatedText: string;
            detectedLang: string;
          };
          return reply.status(200).send({
            translatedText: parsed.translatedText,
            detectedLang: parsed.detectedLang,
            sourceLang: parsed.detectedLang,
            targetLang,
            fromCache: true,
          });
        }
      } catch {
        // Fail open on Redis read errors
      }

      const coreRes = await fetch(`${fastify.config.CORE_URL}/internal/translate`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'x-internal-token': fastify.config.INTERNAL_TOKEN,
        },
        body: JSON.stringify({
          text: sourceText,
          targetLang,
        }),
      });

      if (!coreRes.ok) {
        const errPayload = (await coreRes.json().catch(() => null)) as {
          error?: { code?: string; message?: string };
        } | null;
        throw new AppError(
          errPayload?.error?.code || 'translation_failed',
          errPayload?.error?.message || `Translation service failed (${coreRes.status})`,
          coreRes.status >= 400 && coreRes.status < 600 ? coreRes.status : 502
        );
      }

      const translated = (await coreRes.json()) as {
        translatedText: string;
        detectedLang: string;
        targetLang?: string;
        fromCache?: boolean;
      };

      const detectedLang = translated.detectedLang || 'und';
      try {
        await fastify.redis.set(
          cacheKey,
          JSON.stringify({
            translatedText: translated.translatedText,
            detectedLang,
          }),
          'EX',
          30 * 24 * 60 * 60
        );
      } catch {
        // Fail open on Redis write errors
      }

      return reply.status(200).send({
        translatedText: translated.translatedText,
        detectedLang,
        sourceLang: detectedLang,
        targetLang,
        fromCache: Boolean(translated.fromCache),
      });
    }
  );
};
