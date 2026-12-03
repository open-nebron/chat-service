import type { FastifyPluginAsync } from 'fastify';
import { z } from 'zod';
import { canManageMessages, canView } from '@nebron/permissions';
import { isValidUuid } from '../lib/conversation-id.js';
import { AppError, ForbiddenError, NotFoundError, SlowModeError } from '../lib/errors.js';
import {
  ChannelChecks,
  checkAndEnforceSlowMode,
  checkChannelAccess,
  getChannelConfig,
  getSpaceChannelPermissions,
} from '../lib/space-permissions.js';
import { getCachedUserProfile, type CachedUserProfile } from '../lib/profile-cache.js';
import type { ThreadMetadata } from '../db/repositories/threads.js';

const convIdParamsSchema = z
  .object({
    id: z.string(),
  })
  .strict();

const parentMessageParamsSchema = z
  .object({
    id: z.string(),
    messageId: z.string(),
  })
  .strict();

const threadIdParamsSchema = z
  .object({
    threadId: z.string(),
  })
  .strict();

const createThreadBodySchema = z
  .object({
    title: z.string().trim().min(1).max(100).optional(),
    autoArchiveMinutes: z.number().int().min(60).max(43200).optional(),
  })
  .strict()
  .optional()
  .default({});

const listThreadsQuerySchema = z
  .object({
    includeArchived: z.union([z.string(), z.boolean()]).optional(),
  })
  .strict();

const listForumThreadsQuerySchema = z
  .object({
    tag: z.string().trim().min(1).max(30).optional(),
    limit: z.coerce.number().int().min(1).max(50).default(20),
    offset: z.coerce.number().int().min(0).default(0),
    includeArchived: z.union([z.string(), z.boolean()]).optional(),
  })
  .strict();

const createForumThreadBodySchema = z
  .object({
    title: z.string().trim().min(1).max(100),
    body: z.string().trim().min(1).max(2000),
    tags: z.array(z.string().trim().min(1).max(30)).max(10).optional().default([]),
  })
  .strict();

async function loadProfilesMap(
  fastify: Parameters<FastifyPluginAsync>[0],
  userIds: string[],
  log: Parameters<FastifyPluginAsync>[0]['log']
): Promise<Map<string, CachedUserProfile>> {
  const uniqueIds = Array.from(new Set(userIds.filter(Boolean)));
  const entries = await Promise.all(
    uniqueIds.map(async (uid) => {
      const profile = await getCachedUserProfile(
        fastify.redis,
        fastify.config.CORE_URL || '',
        fastify.config.INTERNAL_TOKEN || '',
        uid,
        log
      );
      return [uid, profile] as const;
    })
  );
  return new Map(entries);
}

function serializeThread(
  meta: ThreadMetadata,
  profiles: Map<string, CachedUserProfile>,
  extra?: { starterMessage?: { id: string; body: string; createdAt: string; deleted?: boolean } | null }
) {
  const author = profiles.get(meta.createdBy);
  const participants = meta.participantIds
    .map((pid) => profiles.get(pid))
    .filter((p): p is CachedUserProfile => Boolean(p))
    .slice(0, 5)
    .map((p) => ({
      userId: p.userId,
      username: p.username,
      name: p.name,
      avatarUrl: p.avatarUrl,
      verified: p.verified,
    }));

  return {
    threadConversationId: meta.threadConversationId,
    parentConversationId: meta.parentConversationId,
    parentMessageId: meta.parentMessageId,
    createdBy: meta.createdBy,
    author: author
      ? {
          userId: author.userId,
          username: author.username,
          name: author.name,
          avatarUrl: author.avatarUrl,
          verified: author.verified,
        }
      : null,
    createdAt: meta.createdAt.toISOString(),
    lastMessageAt: meta.lastMessageAt.toISOString(),
    archivedAt: meta.archivedAt ? meta.archivedAt.toISOString() : null,
    autoArchiveMinutes: meta.autoArchiveMinutes,
    messageCount: meta.messageCount,
    participantIds: meta.participantIds,
    participants,
    title: meta.title ?? null,
    tags: meta.tags ?? [],
    ...(extra?.starterMessage !== undefined ? { starterMessage: extra.starterMessage } : {}),
  };
}

export const threadsRoutes: FastifyPluginAsync = async (fastify) => {
  // 1. POST /conversations/:id/messages/:messageId/thread
  fastify.post(
    '/conversations/:id/messages/:messageId/thread',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const currentUserId = request.user!.userId;
      const { id, messageId } = parentMessageParamsSchema.parse(request.params);
      if (!isValidUuid(id)) {
        throw new AppError('invalid_id', 'Invalid conversation ID', 400);
      }
      const body = createThreadBodySchema.parse(request.body ?? {});

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }
      if (conv.kind !== 'channel' || !conv.spaceId || !conv.channelId) {
        throw new ForbiddenError('not_supported', 'Threads are only supported in space channels');
      }

      await checkChannelAccess(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        currentUserId,
        ChannelChecks.send,
        request.log
      );

      const channelCfg = await getChannelConfig(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv.spaceId,
        conv.channelId
      );
      if (channelCfg.kind === 'announcement') {
        throw new ForbiddenError('threads_disabled', 'Threads are disabled in announcement channels');
      }

      const parentMsg = await fastify.repos.messages.getById(id, messageId);
      if (!parentMsg || parentMsg.deleted) {
        throw new NotFoundError('message_not_found', 'Parent message not found');
      }

      const existing = await fastify.repos.threads.getByParentMessage(id, messageId);
      if (existing) {
        const profiles = await loadProfilesMap(
          fastify,
          [existing.createdBy, ...existing.participantIds],
          request.log
        );
        return reply.status(200).send({
          thread: serializeThread(existing, profiles),
        });
      }

      const threadConv = await fastify.repos.conversations.createThreadConversation({
        spaceId: conv.spaceId,
        channelId: conv.channelId,
        createdBy: currentUserId,
        name: body.title ?? null,
      });

      const meta = await fastify.repos.threads.create({
        threadConversationId: threadConv.id,
        parentConversationId: id,
        parentMessageId: messageId,
        createdBy: currentUserId,
        autoArchiveMinutes: body.autoArchiveMinutes,
        title: body.title ?? null,
      });

      const profiles = await loadProfilesMap(
        fastify,
        [meta.createdBy, ...meta.participantIds],
        request.log
      );
      const serialized = serializeThread(meta, profiles);

      await fastify.redis
        .publish(
          `ws:conv:${id}`,
          JSON.stringify({
            type: 'thread.created',
            payload: { conversationId: id, thread: serialized },
          })
        )
        .catch(() => undefined);

      return reply.status(201).send({ thread: serialized });
    }
  );

  // 2. GET /conversations/:id/messages/:messageId/thread
  fastify.get(
    '/conversations/:id/messages/:messageId/thread',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const currentUserId = request.user!.userId;
      const { id, messageId } = parentMessageParamsSchema.parse(request.params);
      if (!isValidUuid(id)) {
        throw new AppError('invalid_id', 'Invalid conversation ID', 400);
      }

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }
      if (conv.kind !== 'channel') {
        throw new ForbiddenError('not_supported', 'Threads are only supported in space channels');
      }

      await checkChannelAccess(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        currentUserId,
        ChannelChecks.viewAndHistory,
        request.log
      );

      const meta = await fastify.repos.threads.getByParentMessage(id, messageId);
      if (!meta) {
        throw new NotFoundError('thread_not_found', 'Thread not found');
      }

      const parentMsg = await fastify.repos.messages.getById(id, messageId);
      const profiles = await loadProfilesMap(
        fastify,
        [meta.createdBy, ...meta.participantIds, parentMsg?.senderId || ''],
        request.log
      );

      const parentAuthor = parentMsg?.senderId ? profiles.get(parentMsg.senderId) : undefined;
      return reply.status(200).send({
        thread: serializeThread(meta, profiles),
        parentMessage: parentMsg && !parentMsg.deleted
          ? {
              id: parentMsg.id,
              conversationId: parentMsg.conversationId,
              senderId: parentMsg.senderId,
              body: parentMsg.body,
              createdAt: parentMsg.createdAt.toISOString(),
              deleted: false,
              author: parentAuthor || null,
            }
          : {
              id: messageId,
              conversationId: id,
              senderId: null,
              body: '[Message deleted]',
              createdAt: meta.createdAt.toISOString(),
              deleted: true,
              author: null,
            },
      });
    }
  );

  // 3. GET /conversations/:id/threads
  fastify.get(
    '/conversations/:id/threads',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const currentUserId = request.user!.userId;
      const { id } = convIdParamsSchema.parse(request.params);
      if (!isValidUuid(id)) {
        throw new AppError('invalid_id', 'Invalid conversation ID', 400);
      }
      const query = listThreadsQuerySchema.parse(request.query ?? {});
      const includeArchived =
        query.includeArchived === true || query.includeArchived === 'true';

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }
      if (conv.kind !== 'channel') {
        throw new ForbiddenError('not_supported', 'Threads are only supported in space channels');
      }

      await checkChannelAccess(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        currentUserId,
        ChannelChecks.viewAndHistory,
        request.log
      );

      const allThreads = await fastify.repos.threads.listByParent(id);
      const filtered = includeArchived
        ? allThreads
        : allThreads.filter((t) => t.archivedAt === null);

      const userIds: string[] = [];
      const parentMsgIds: string[] = [];
      for (const t of filtered) {
        userIds.push(t.createdBy, ...t.participantIds);
        if (t.parentMessageId) parentMsgIds.push(t.parentMessageId);
      }

      const [profiles, parentPreviews] = await Promise.all([
        loadProfilesMap(fastify, userIds, request.log),
        fastify.repos.messages.batchLoadPreviews(id, parentMsgIds),
      ]);

      return reply.status(200).send({
        threads: filtered.map((t) => {
          const preview = t.parentMessageId ? parentPreviews.get(t.parentMessageId) : undefined;
          return serializeThread(t, profiles, {
            starterMessage: preview
              ? {
                  id: preview.id,
                  body: preview.deleted ? '[Message deleted]' : preview.body,
                  createdAt: preview.createdAt.toISOString(),
                  deleted: preview.deleted,
                }
              : null,
          });
        }),
      });
    }
  );

  // 4. POST /threads/:threadId/archive & 5. POST /threads/:threadId/unarchive
  async function handleArchiveToggle(
    threadId: string,
    userId: string,
    archived: boolean,
    log: Parameters<FastifyPluginAsync>[0]['log']
  ) {
    if (!isValidUuid(threadId)) {
      throw new AppError('invalid_id', 'Invalid thread ID', 400);
    }
    const meta = await fastify.repos.threads.getByThreadId(threadId);
    if (!meta) {
      throw new NotFoundError('thread_not_found', 'Thread not found');
    }
    const threadConv = await fastify.repos.conversations.getById(threadId);
    const parentConv = threadConv || (await fastify.repos.conversations.getById(meta.parentConversationId));
    if (!parentConv || !parentConv.spaceId || !parentConv.channelId) {
      throw new NotFoundError('conversation_not_found', 'Channel metadata missing');
    }

    const { isMember, permissions } = await getSpaceChannelPermissions(
      fastify.redis,
      fastify.config.SPACES_URL,
      fastify.config.INTERNAL_TOKEN,
      parentConv.spaceId,
      parentConv.channelId,
      userId,
      log
    );
    if (!isMember || !canView(permissions)) {
      throw new ForbiddenError('not_a_member', 'User does not have access to this channel');
    }
    if (meta.createdBy !== userId && !canManageMessages(permissions)) {
      throw new ForbiddenError(
        'missing_permission',
        'Only the thread author or message moderators can archive or unarchive this thread'
      );
    }

    const nextArchivedAt = archived ? new Date() : null;
    await fastify.repos.threads.setArchived(threadId, nextArchivedAt);
    const updated: ThreadMetadata = { ...meta, archivedAt: nextArchivedAt };
    const profiles = await loadProfilesMap(
      fastify,
      [updated.createdBy, ...updated.participantIds],
      log
    );
    const serialized = serializeThread(updated, profiles);

    const eventPayload = JSON.stringify({
      type: 'thread.updated',
      payload: {
        conversationId: meta.parentConversationId,
        threadConversationId: threadId,
        thread: serialized,
      },
    });
    await Promise.all([
      fastify.redis.publish(`ws:conv:${meta.parentConversationId}`, eventPayload).catch(() => undefined),
      fastify.redis.publish(`ws:conv:${threadId}`, eventPayload).catch(() => undefined),
    ]);

    return serialized;
  }

  fastify.post(
    '/threads/:threadId/archive',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const { threadId } = threadIdParamsSchema.parse(request.params);
      const thread = await handleArchiveToggle(threadId, request.user!.userId, true, request.log);
      return reply.status(200).send({ thread });
    }
  );

  fastify.post(
    '/threads/:threadId/unarchive',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const { threadId } = threadIdParamsSchema.parse(request.params);
      const thread = await handleArchiveToggle(threadId, request.user!.userId, false, request.log);
      return reply.status(200).send({ thread });
    }
  );

  // 6. GET /conversations/:id/forum/threads
  fastify.get(
    '/conversations/:id/forum/threads',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const currentUserId = request.user!.userId;
      const { id } = convIdParamsSchema.parse(request.params);
      if (!isValidUuid(id)) {
        throw new AppError('invalid_id', 'Invalid conversation ID', 400);
      }
      const query = listForumThreadsQuerySchema.parse(request.query ?? {});
      const includeArchived =
        query.includeArchived === true || query.includeArchived === 'true';

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }
      if (conv.kind !== 'channel' || !conv.spaceId || !conv.channelId) {
        throw new ForbiddenError('not_supported', 'Forum endpoints require a space channel');
      }

      await checkChannelAccess(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        currentUserId,
        ChannelChecks.viewAndHistory,
        request.log
      );

      const channelCfg = await getChannelConfig(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv.spaceId,
        conv.channelId
      );
      if (channelCfg.kind !== 'forum') {
        throw new ForbiddenError('not_a_forum_channel', 'Channel is not a forum channel');
      }

      const allThreads = await fastify.repos.threads.listByParent(id);
      const availableTags = Array.from(
        new Set(allThreads.flatMap((t) => t.tags || []))
      ).sort();

      let filtered = includeArchived
        ? allThreads
        : allThreads.filter((t) => t.archivedAt === null);

      if (query.tag) {
        const needle = query.tag.toLowerCase();
        filtered = filtered.filter((t) =>
          (t.tags || []).some((tg) => tg.toLowerCase() === needle)
        );
      }

      const total = filtered.length;
      const page = filtered.slice(query.offset, query.offset + query.limit);

      const userIds: string[] = [];
      for (const t of page) {
        userIds.push(t.createdBy, ...t.participantIds);
      }

      const [profiles, starterMessages] = await Promise.all([
        loadProfilesMap(fastify, userIds, request.log),
        Promise.all(
          page.map(async (t) => {
            if (!t.parentMessageId) return [t.threadConversationId, null] as const;
            const msg = await fastify.repos.messages.getById(
              t.threadConversationId,
              t.parentMessageId
            );
            return [
              t.threadConversationId,
              msg
                ? {
                    id: msg.id,
                    body: msg.deleted
                      ? '[Message deleted]'
                      : msg.encrypted
                        ? '[Encrypted message]'
                        : (msg.body ?? ''),
                    createdAt: msg.createdAt.toISOString(),
                    deleted: msg.deleted,
                  }
                : null,
            ] as const;
          })
        ),
      ]);

      const starterMap = new Map(starterMessages);

      return reply.status(200).send({
        threads: page.map((t) =>
          serializeThread(t, profiles, {
            starterMessage: starterMap.get(t.threadConversationId) ?? null,
          })
        ),
        availableTags,
        total,
        limit: query.limit,
        offset: query.offset,
        hasMore: query.offset + page.length < total,
      });
    }
  );

  // 7. POST /conversations/:id/forum/threads
  fastify.post(
    '/conversations/:id/forum/threads',
    { preHandler: [fastify.authenticate] },
    async (request, reply) => {
      const currentUserId = request.user!.userId;
      const { id } = convIdParamsSchema.parse(request.params);
      if (!isValidUuid(id)) {
        throw new AppError('invalid_id', 'Invalid conversation ID', 400);
      }
      const body = createForumThreadBodySchema.parse(request.body ?? {});

      const conv = await fastify.repos.conversations.getById(id);
      if (!conv) {
        throw new NotFoundError('conversation_not_found', 'Conversation not found');
      }
      if (conv.kind !== 'channel' || !conv.spaceId || !conv.channelId) {
        throw new ForbiddenError('not_supported', 'Forum posts require a space channel');
      }

      await checkChannelAccess(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        currentUserId,
        ChannelChecks.send,
        request.log
      );

      const channelCfg = await getChannelConfig(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv.spaceId,
        conv.channelId
      );
      if (channelCfg.kind !== 'forum') {
        throw new ForbiddenError('not_a_forum_channel', 'Channel is not a forum channel');
      }

      const slow = await checkAndEnforceSlowMode(
        fastify.redis,
        fastify.config.SPACES_URL,
        fastify.config.INTERNAL_TOKEN,
        conv,
        currentUserId
      );
      if (slow.limited) {
        throw new SlowModeError(slow.retryAfterSeconds);
      }

      const sanitizedBody = body.body.replace(/\0/g, '').trim();
      const normalizedTags = Array.from(new Set(body.tags.map((t) => t.trim()).filter(Boolean)));

      const threadConv = await fastify.repos.conversations.createThreadConversation({
        spaceId: conv.spaceId,
        channelId: conv.channelId,
        createdBy: currentUserId,
        name: body.title,
      });

      const starterMsg = await fastify.repos.messages.insert({
        conversationId: threadConv.id,
        senderId: currentUserId,
        body: sanitizedBody,
      });

      const meta = await fastify.repos.threads.create({
        threadConversationId: threadConv.id,
        parentConversationId: id,
        parentMessageId: starterMsg.id,
        createdBy: currentUserId,
        title: body.title,
        tags: normalizedTags,
        initialMessageCount: 1,
        initialParticipantIds: [currentUserId],
      });

      const profiles = await loadProfilesMap(
        fastify,
        [meta.createdBy, ...meta.participantIds],
        request.log
      );

      const serialized = serializeThread(meta, profiles, {
        starterMessage: {
          id: starterMsg.id,
          body: starterMsg.body ?? '',
          createdAt: starterMsg.createdAt.toISOString(),
          deleted: false,
        },
      });

      await fastify.redis
        .publish(
          `ws:conv:${id}`,
          JSON.stringify({
            type: 'thread.created',
            payload: { conversationId: id, thread: serialized },
          })
        )
        .catch(() => undefined);

      return reply.status(201).send({
        thread: serialized,
        starterMessage: {
          id: starterMsg.id,
          conversationId: starterMsg.conversationId,
          senderId: starterMsg.senderId,
          body: starterMsg.body,
          createdAt: starterMsg.createdAt.toISOString(),
        },
      });
    }
  );
};
