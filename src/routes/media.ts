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
import { getPlatformConfig } from '../lib/platform-config.js';
import type {
  MediaLibraryRepository,
  MediaSortOption,
  MediaType,
} from '../db/media-library.js';

export interface MediaR2Adapter {
  generateKey: (userId: string, mimeType: string, isEncrypted: boolean) => string;
  createPresignedPutUrl: (fileKey: string, mimeType: string, fileSize: number) => Promise<string>;
  createPresignedGetUrl: (fileKey: string) => Promise<string>;
  headObject: (fileKey: string) => Promise<{ contentLength?: number } | null>;
  deleteObject: (fileKey: string) => Promise<void>;
}

const reserveSchema = z.object({
  fileSize: z.coerce.number().int().positive().max(2048 * 1024 * 1024),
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

const libraryQuerySchema = z.object({
  type: z.enum(['all', 'image', 'video', 'audio', 'doc', 'document']).optional(),
  conversationId: z.string().optional(),
  search: z.string().max(200).optional(),
  sort: z.enum(['size', 'date', 'newest', 'oldest']).optional().default('newest'),
  limit: z.coerce.number().int().min(1).max(100).optional().default(30),
  offset: z.coerce.number().int().min(0).optional().default(0),
});

function normalizeTypeFilter(raw?: string): MediaType | undefined {
  if (!raw || raw === 'all') return undefined;
  if (raw === 'doc') return 'document';
  if (raw === 'image' || raw === 'video' || raw === 'audio' || raw === 'document') {
    return raw;
  }
  return undefined;
}

async function resolveConversationNames(
  fastify: Parameters<FastifyPluginAsync>[0],
  userId: string,
  conversationIds: string[]
): Promise<Map<string, string>> {
  const nameMap = new Map<string, string>();
  if (conversationIds.length === 0) return nameMap;

  const uniqueIds = Array.from(new Set(conversationIds));
  const convs = await Promise.all(
    uniqueIds.map((id) =>
      fastify.repos.conversations.getById(id).catch(() => null)
    )
  );

  const peerIdsToFetch = new Set<string>();
  const convById = new Map<string, Awaited<ReturnType<typeof fastify.repos.conversations.getById>>>();

  for (let i = 0; i < uniqueIds.length; i++) {
    const id = uniqueIds[i]!;
    const conv = convs[i] ?? null;
    convById.set(id, conv);
    if (conv?.name) {
      nameMap.set(id, conv.name);
    } else if (conv?.kind === 'direct') {
      const peerId = conv.memberIds.find((m) => m !== userId);
      if (peerId) peerIdsToFetch.add(peerId);
    }
  }

  const peerNames = new Map<string, string>();
  if (peerIdsToFetch.size > 0 && fastify.config.CORE_URL) {
    await Promise.all(
      Array.from(peerIdsToFetch).map(async (peerId) => {
        try {
          const res = await fetch(
            `${fastify.config.CORE_URL}/users/${encodeURIComponent(peerId)}`,
            {
              headers: {
                'x-internal-token': fastify.config.INTERNAL_TOKEN,
              },
              signal: AbortSignal.timeout(2000),
            }
          );
          if (res.ok) {
            const data = (await res.json()) as {
              displayName?: string;
              username?: string;
              name?: string;
            };
            const label = data.displayName || data.name || data.username;
            if (label) peerNames.set(peerId, label);
          }
        } catch {
          // Best-effort peer name lookup
        }
      })
    );
  }

  for (const id of uniqueIds) {
    if (nameMap.has(id)) continue;
    const conv = convById.get(id);
    if (conv?.kind === 'direct') {
      const peerId = conv.memberIds.find((m) => m !== userId);
      nameMap.set(id, (peerId && peerNames.get(peerId)) || 'Direct Message');
    } else if (conv?.kind) {
      nameMap.set(id, 'Space Channel');
    } else {
      nameMap.set(id, id);
    }
  }

  return nameMap;
}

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
      const cfg = await getPlatformConfig(fastify.redis);
      if (!cfg.uploads.uploadsEnabled) {
        throw new AppError('uploads_disabled', 'File uploads are temporarily disabled', 503);
      }
      const lowerMime = mimeType.toLowerCase();
      const maxMb = lowerMime.startsWith('video/')
        ? cfg.uploads.maxVideoUploadMb
        : lowerMime.startsWith('image/')
        ? cfg.uploads.maxImageUploadMb
        : lowerMime.startsWith('audio/')
        ? cfg.uploads.maxAudioUploadMb
        : cfg.uploads.maxFileUploadMb;
      const maxBytes = maxMb * 1024 * 1024;
      if (fileSize > maxBytes) {
        throw new AppError('file_too_large', `File exceeds maximum allowed size of ${maxMb} MB`, 413);
      }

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

  // GET /media/library
  fastify.get(
    '/media/library',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const parsed = libraryQuerySchema.safeParse(request.query ?? {});
      if (!parsed.success) {
        throw new AppError('invalid_payload', parsed.error.message, 400);
      }

      const userId = request.user!.userId;
      if (!mediaLibrary) {
        return reply.status(200).send({
          items: [],
          totalCount: 0,
          totalSize: 0,
          limit: parsed.data.limit,
          offset: parsed.data.offset,
          stats: { dailyUsage: [], topChats: [] },
        });
      }

      const { type, conversationId, search, sort, limit, offset } = parsed.data;
      if (conversationId && !isValidUuid(conversationId)) {
        throw new AppError('invalid_uuid', 'Invalid conversationId', 400);
      }

      const allUserEntries = await mediaLibrary.listByUser(userId);
      const nameMap = await resolveConversationNames(
        fastify,
        userId,
        allUserEntries.map((e) => e.conversationId)
      );

      let matchingConvIds: string[] | undefined;
      if (search && search.trim().length > 0) {
        const needle = search.trim().toLowerCase();
        matchingConvIds = Array.from(nameMap.entries())
          .filter(
            ([id, convName]) =>
              convName.toLowerCase().includes(needle) ||
              id.toLowerCase().includes(needle)
          )
          .map(([id]) => id);
      }

      const result = await mediaLibrary.queryByUser({
        userId,
        type: normalizeTypeFilter(type),
        conversationId,
        conversationIds: matchingConvIds,
        sort: sort as MediaSortOption,
        limit,
        offset,
      });

      const stats = await mediaLibrary.getStatsByUser(userId, 30);

      return reply.status(200).send({
        items: result.items.map((item) => ({
          fileKey: item.fileKey,
          fileSize: item.fileSize,
          mimeType: item.mimeType,
          mediaType: item.mediaType,
          conversationId: item.conversationId,
          conversationName: nameMap.get(item.conversationId) ?? item.conversationId,
          messageId: item.messageId,
          createdAt: item.createdAt.toISOString(),
        })),
        totalCount: result.totalCount,
        totalSize: result.totalSize,
        limit,
        offset,
        stats: {
          dailyUsage: stats.dailyUsage,
          topChats: stats.topChats.map((c) => ({
            ...c,
            conversationName: nameMap.get(c.conversationId) ?? c.conversationId,
          })),
        },
      });
    }
  );

  // DELETE /media/library/*
  fastify.delete(
    '/media/library/*',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const userId = request.user!.userId;
      const zenuxsUserId = request.user?.zenuxsUserId ?? null;
      const rawKey = String((request.params as { '*': string })['*'] || '');
      const fileKey = decodeURIComponent(rawKey).trim();

      if (!fileKey) {
        throw new AppError('invalid_payload', 'fileKey is required', 400);
      }
      if (!mediaLibrary) {
        throw new NotFoundError('media_not_found', 'Media library unavailable');
      }

      const entry = await mediaLibrary.findByUserAndKey(userId, fileKey);
      if (!entry) {
        throw new NotFoundError('media_not_found', 'Media item not found in your library');
      }

      await r2.deleteObject(fileKey);

      let refundedBytes = 0;
      if (zenuxsUserId && entry.fileSize > 0 && fileKey.startsWith(`chat-media/${userId}/`)) {
        await quotaClient.refundQuota(zenuxsUserId, entry.fileSize);
        refundedBytes = entry.fileSize;
      }

      await mediaLibrary.deleteByFileKey(fileKey);

      if (entry.conversationId && entry.messageId) {
        await fastify.repos.messages
          .markMediaDeleted(entry.conversationId, entry.messageId)
          .catch(() => null);

        const wsPayload = JSON.stringify({
          type: 'message.media_deleted',
          payload: {
            conversationId: entry.conversationId,
            messageId: entry.messageId,
            fileKey,
          },
        });

        await fastify.redis
          .publish(`ws:conv:${entry.conversationId}`, wsPayload)
          .catch(() => {});

        const conv = await fastify.repos.conversations
          .getById(entry.conversationId)
          .catch(() => null);
        if (conv) {
          await Promise.all(
            conv.memberIds.map((memberId) =>
              fastify.redis.publish(`ws:user:${memberId}`, wsPayload).catch(() => {})
            )
          );
        }
      }

      return reply.status(200).send({
        ok: true,
        fileKey,
        refundedBytes,
      });
    }
  );

  // GET /media/zenuxs-drive
  fastify.get(
    '/media/zenuxs-drive',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const zenuxsUserId = request.user?.zenuxsUserId ?? null;
      const result = await quotaClient.listZenuxsDriveFiles(zenuxsUserId);
      return reply.status(200).send(result);
    }
  );
};
