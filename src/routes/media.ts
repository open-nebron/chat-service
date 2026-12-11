import type { FastifyPluginAsync } from 'fastify';
import { z } from 'zod';
import { AppError, ForbiddenError, NotFoundError } from '../lib/errors.js';
import { isValidUuid } from '../lib/conversation-id.js';
import { checkChannelAccess, ChannelChecks, isSpaceConversationKind } from '../lib/space-permissions.js';
import {
  createPresignedGetUrl,
  createPresignedPutUrl,
  deleteR2Object,
  generateChatMediaKey,
  headR2Object,
} from '../lib/r2.js';
import { ZenuxsQuotaClient } from '../lib/zenuxs-quota.js';
import type { MediaLibraryRepository } from '../db/media-library.js';

export interface MediaR2Adapter {
  generateKey: (userId: string, mimeType: string, isEncrypted: boolean) => string;
  createPresignedPutUrl: (fileKey: string, mimeType: string, fileSize: number) => Promise<string>;
  createPresignedGetUrl: (fileKey: string) => Promise<string>;
  headObject: (fileKey: string) => Promise<{ contentLength?: number } | null>;
  deleteObject: (fileKey: string) => Promise<void>;
}

const reserveSchema = z.object({
  fileSize: z.coerce.number().int().positive().max(500 * 1024 * 1024),
  mimeType: z.string().min(1).max(200),
  isEncrypted: z.boolean().optional().default(false),
});

const confirmSchema = z.object({
  fileKey: z.string().min(1).max(500),
  fileSize: z.coerce.number().int().positive(),
  mimeType: z.string().min(1).max(200),
  isEncrypted: z.boolean().optional().default(false),
  conversationId: z.string().min(1),
  body: z.string().max(4000).nullable().optional(),
  replyToId: z.string().optional(),
  encrypted: z.boolean().optional(),
  envelope: z.record(z.unknown()).optional(),
  envelopes: z.array(z.record(z.unknown())).optional(),
});

const refundSchema = z.object({
  fileKey: z.string().min(1).max(500),
  fileSize: z.coerce.number().int().nonnegative(),
});

const urlQuerySchema = z.object({
  fileKey: z.string().min(1).max(500),
});

export interface MediaRoutesOptions {
  r2?: MediaR2Adapter;
  quotaClient?: ZenuxsQuotaClient;
  mediaLibrary?: MediaLibraryRepository;
}

export const mediaRoutes: FastifyPluginAsync<MediaRoutesOptions> = async (fastify, opts) => {
  const r2: MediaR2Adapter = opts.r2 ?? fastify.mediaR2 ?? {
    generateKey: generateChatMediaKey,
    createPresignedPutUrl: (fileKey, mimeType, fileSize) =>
      createPresignedPutUrl(fastify.config, fileKey, mimeType, fileSize, 300),
    createPresignedGetUrl: (fileKey) =>
      createPresignedGetUrl(fastify.config, fileKey, 3600),
    headObject: async (fileKey) => {
      const head = await headR2Object(fastify.config, fileKey);
      return head ? { contentLength: head.ContentLength } : null;
    },
    deleteObject: (fileKey) => deleteR2Object(fastify.config, fileKey),
  };

  const quotaClient = opts.quotaClient ?? fastify.zenuxsQuota ?? new ZenuxsQuotaClient(fastify.config);
  const mediaLibrary = opts.mediaLibrary ?? fastify.mediaLibrary;

  // POST /media/reserve
  fastify.post(
    '/media/reserve',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const parsed = reserveSchema.safeParse(request.body ?? {});
      if (!parsed.success) {
        throw new AppError('invalid_payload', parsed.error.message, 400);
      }

      const userId = request.user!.userId;
      const zenuxsUserId = request.user?.zenuxsUserId ?? null;
      const { fileSize, mimeType, isEncrypted } = parsed.data;

      await quotaClient.reserveQuota(zenuxsUserId, fileSize);

      const fileKey = r2.generateKey(userId, mimeType, isEncrypted);
      const uploadUrl = await r2.createPresignedPutUrl(fileKey, mimeType, fileSize);

      return reply.status(200).send({
        uploadUrl,
        fileKey,
        expiresIn: 300,
      });
    }
  );

  // POST /media/confirm
  fastify.post(
    '/media/confirm',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const parsed = confirmSchema.safeParse(request.body ?? {});
      if (!parsed.success) {
        throw new AppError('invalid_payload', parsed.error.message, 400);
      }

      const userId = request.user!.userId;
      const {
        fileKey,
        fileSize,
        mimeType,
        isEncrypted,
        conversationId,
        body,
        replyToId,
        encrypted,
        envelope,
        envelopes,
      } = parsed.data;

      if (!fileKey.startsWith(`chat-media/${userId}/`)) {
        throw new ForbiddenError('invalid_file_key', 'File key does not belong to user');
      }
      if (!isValidUuid(conversationId)) {
        throw new AppError('invalid_uuid', 'Invalid conversationId', 400);
      }

      const conv = await fastify.repos.conversations.getById(conversationId);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }

      if (isSpaceConversationKind(conv.kind)) {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          userId,
          ChannelChecks.send,
          request.log
        );
      } else if (!conv.memberIds.includes(userId)) {
        throw new ForbiddenError('not_a_member', 'User is not a member of this conversation');
      }

      const head = await r2.headObject(fileKey);
      if (!head) {
        throw new NotFoundError('media_not_found', 'Uploaded object not found in R2');
      }

      const msg = await fastify.repos.messages.insert({
        conversationId,
        senderId: userId,
        body: body ?? null,
        replyToId: replyToId ?? null,
        kind: isEncrypted ? 'encrypted_media' : 'media',
        encrypted: Boolean(encrypted ?? isEncrypted),
        encryptionStatus: Boolean(encrypted ?? isEncrypted) ? 'encrypted' : 'plaintext',
        envelope: (envelope as any) ?? null,
        envelopes: (envelopes as any) ?? null,
        fileKey,
        fileSize,
        mimeType,
        isEncrypted,
      });

      if (mediaLibrary) {
        const indexTargets = new Set<string>([userId, ...conv.memberIds]);
        await Promise.all(
          Array.from(indexTargets).map((targetUserId) =>
            mediaLibrary
              .upsertEntry({
                userId: targetUserId,
                fileKey,
                fileSize,
                mimeType,
                conversationId,
                messageId: msg.id,
                createdAt: msg.createdAt,
              })
              .catch((err) => {
                request.log.warn({ err, targetUserId, fileKey }, 'media_library_index_failed');
              })
          )
        );
      }

      const lastBody = isEncrypted ? '[Encrypted Media]' : `[Media: ${mimeType}]`;
      for (const memberId of conv.memberIds) {
        try {
          await fastify.repos.userConversations.upsert({
            userId: memberId,
            conversationId,
            lastMessageAt: msg.createdAt,
            lastMessageId: msg.id,
            lastMessageBody: lastBody,
            otherUserId:
              conv.kind === 'direct'
                ? conv.memberIds.find((m) => m !== memberId)
                : undefined,
            unreadDelta: memberId !== userId ? 1 : 0,
          });
        } catch {
          // Best-effort inbox update
        }
      }

      const serializedMessage = {
        ...msg,
        createdAt: msg.createdAt.toISOString(),
        editedAt: msg.editedAt ? msg.editedAt.toISOString() : null,
        pinnedAt: msg.pinnedAt ? msg.pinnedAt.toISOString() : null,
      };

      const wsPayload = {
        type: 'message.new',
        payload: {
          conversationId,
          senderId: userId,
          message: serializedMessage,
        },
      };

      try {
        await fastify.redis.publish(`ws:conv:${conversationId}`, JSON.stringify(wsPayload));
      } catch {
        // Ignore publish errors
      }
      for (const memberId of conv.memberIds) {
        try {
          await fastify.redis.publish(`ws:user:${memberId}`, JSON.stringify(wsPayload));
        } catch {
          // Ignore publish errors
        }
      }

      return reply.status(201).send({
        ok: true,
        message: serializedMessage,
      });
    }
  );

  // POST /media/refund
  fastify.post(
    '/media/refund',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const parsed = refundSchema.safeParse(request.body ?? {});
      if (!parsed.success) {
        throw new AppError('invalid_payload', parsed.error.message, 400);
      }

      const userId = request.user!.userId;
      const zenuxsUserId = request.user?.zenuxsUserId ?? null;
      const { fileKey, fileSize } = parsed.data;

      if (!fileKey.startsWith(`chat-media/${userId}/`)) {
        throw new ForbiddenError('invalid_file_key', 'File key does not belong to user');
      }

      await r2.deleteObject(fileKey);
      if (fileSize > 0) {
        await quotaClient.refundQuota(zenuxsUserId, fileSize);
      }

      return reply.status(200).send({ ok: true });
    }
  );

  // GET /media/url?fileKey=...
  fastify.get(
    '/media/url',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const parsed = urlQuerySchema.safeParse(request.query ?? {});
      if (!parsed.success) {
        throw new AppError('invalid_payload', parsed.error.message, 400);
      }

      const downloadUrl = await r2.createPresignedGetUrl(parsed.data.fileKey);
      return reply.status(200).send({ downloadUrl });
    }
  );

  // GET /media/quota
  fastify.get(
    '/media/quota',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const zenuxsUserId = request.user?.zenuxsUserId ?? null;
      const quota = await quotaClient.getSubscription(zenuxsUserId);
      return reply.status(200).send(quota);
    }
  );
};
