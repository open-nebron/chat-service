import type { FastifyPluginAsync } from 'fastify';
import { z } from 'zod';
import { getDirectConversationId, isValidUuid } from '../lib/conversation-id.js';
import { isPeerBlocked, filterGroupRecipients } from '../lib/block-check.js';
import {
  ChannelChecks,
  checkChannelAccess,
  isSpaceConversationKind,
} from '../lib/space-permissions.js';
import { recordMessageLiveStats } from '../lib/analytics-stats.js';
import { getCachedUserProfile, type CachedUserProfile } from '../lib/profile-cache.js';

const createChannelBodySchema = z
  .object({
    spaceId: z.string().min(1),
    channelId: z.string().min(1),
    name: z.string().min(1).max(100),
    encryptionLocked: z.boolean().optional().default(false),
  })
  .strict();

function parseDateParam(raw: string | undefined, fallback: Date, endOfDayIfDateOnly = false): Date {
  if (!raw) return fallback;
  const trimmed = raw.trim();
  if (/^\d{4}-\d{2}-\d{2}$/.test(trimmed)) {
    const d = new Date(`${trimmed}T00:00:00.000Z`);
    return endOfDayIfDateOnly ? new Date(d.getTime() + 86_400_000) : d;
  }
  const parsed = new Date(trimmed);
  return Number.isNaN(parsed.getTime()) ? fallback : parsed;
}

export const internalRoutes: FastifyPluginAsync = async (fastify) => {
  // Middleware to check INTERNAL_TOKEN on all /internal/* routes in this plugin
  fastify.addHook('preHandler', async (request, reply) => {
    const token =
      (request.headers['x-internal-token'] as string) ||
      (request.headers.authorization?.replace(/^Bearer\s+/i, '') as string);

    if (!token || token !== fastify.config.INTERNAL_TOKEN) {
      return reply.status(403).send({ error: { code: 'forbidden', message: 'Forbidden' } });
    }
  });

  // GET /internal/stats
  fastify.get('/internal/stats', async (_request, reply) => {
    const today = new Date().toISOString().slice(0, 10);
    const key = `stats:messages:${today}`;
    const countStr = await fastify.redis.get(key);
    const todayCount = countStr ? parseInt(countStr, 10) : 0;

    return reply.status(200).send({
      messages: {
        today: todayCount,
      },
      today: todayCount,
    });
  });

  // GET /internal/conversations/:conversationId/messages/:messageId
  fastify.get(
    '/internal/conversations/:conversationId/messages/:messageId',
    async (request, reply) => {
      const { conversationId, messageId } = request.params as {
        conversationId: string;
        messageId: string;
      };

      const msg = await fastify.repos.messages.getById(conversationId, messageId);
      if (!msg) {
        return reply.status(404).send({
          error: { code: 'message_not_found', message: 'Message not found' },
        });
      }

      return reply.status(200).send({ message: msg });
    }
  );

  // DELETE /internal/conversations/:conversationId/messages/:messageId
  fastify.delete(
    '/internal/conversations/:conversationId/messages/:messageId',
    async (request, reply) => {
      const { conversationId, messageId } = request.params as {
        conversationId: string;
        messageId: string;
      };

      await fastify.repos.messages.adminDelete(conversationId, messageId);

      if (fastify.search) {
        try {
          await fastify.search.deleteMessage(messageId);
        } catch (err: any) {
          fastify.log.warn({ err: err.message }, 'Failed deleting message from search index');
        }
      }

      // Notify conversation members via websocket
      const wsPayload = JSON.stringify({
        type: 'message.deleted',
        payload: {
          conversationId,
          messageId,
        },
      });
      await fastify.redis.publish(`ws:conv:${conversationId}`, wsPayload);

      return reply.status(200).send({ success: true });
    }
  );

  // POST /internal/channels - create Scylla conversation for a Space text channel
  fastify.post('/internal/channels', async (request, reply) => {
    const parsed = createChannelBodySchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: parsed.error.message },
      });
    }

    const conv = await fastify.repos.conversations.createChannelConversation(parsed.data);
    return reply.status(201).send({
      conversationId: conv.id,
      data: conv,
    });
  });

  // POST /internal/spaces/:spaceId/encryption - toggle encryption lock across all text channels of a Space
  fastify.post('/internal/spaces/:spaceId/encryption', async (request, reply) => {
    const { spaceId } = request.params as { spaceId: string };
    const body = z.object({ enabled: z.boolean() }).safeParse(request.body);
    if (!body.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: body.error.message },
      });
    }

    const enabled = body.data.enabled;
    const convs = await fastify.repos.conversations.listBySpaceId(spaceId);
    const updatedIds: string[] = [];

    for (const c of convs) {
      await fastify.repos.conversations.setEncryptionLocked(c.id, enabled);
      await fastify.repos.senderKeys.deleteAllForConversation(c.id);
      updatedIds.push(c.id);
      await fastify.redis
        .publish(
          `ws:conv:${c.id}`,
          JSON.stringify({
            type: 'conversation.encryption_locked',
            payload: {
              conversationId: c.id,
              spaceId,
              encryption_locked: enabled,
              encryptionLocked: enabled,
            },
          })
        )
        .catch(() => undefined);
    }

    return reply.status(200).send({
      spaceId,
      enabled,
      updatedConversationIds: updatedIds,
    });
  });

  // POST /internal/spaces/:spaceId/rotation-required - notify Space channel members to rotate sender keys
  fastify.post('/internal/spaces/:spaceId/rotation-required', async (request, reply) => {
    const { spaceId } = request.params as { spaceId: string };
    const body = z
      .object({
        reason: z.enum(['member_added', 'member_removed', 'space_toggle']),
        userId: z.string().optional(),
      })
      .safeParse(request.body);
    if (!body.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: body.error.message },
      });
    }

    const convs = await fastify.repos.conversations.listBySpaceId(spaceId);
    const nowIso = new Date().toISOString();
    let notified = 0;

    for (const c of convs) {
      if (!c.encryptionLocked) continue;
      if (body.data.reason === 'member_removed' && body.data.userId) {
        await fastify.repos.senderKeys.deleteForSender(c.id, body.data.userId);
      }
      notified++;
      await fastify.redis
        .publish(
          `ws:conv:${c.id}`,
          JSON.stringify({
            type: 'conversation.sender_key_rotation_required',
            payload: {
              conversationId: c.id,
              spaceId,
              reason: body.data.reason,
              userId: body.data.userId,
              at: nowIso,
            },
          })
        )
        .catch(() => undefined);
    }

    return reply.status(200).send({ spaceId, notified });
  });

  // GET /internal/analytics/messages?since=&until=
  fastify.get('/internal/analytics/messages', async (request, reply) => {
    const query = (request.query as { since?: string; until?: string }) || {};
    const now = new Date();
    const defaultSince = new Date(Date.now() - 30 * 86_400_000);
    const since = parseDateParam(query.since, defaultSince, false);
    const until = parseDateParam(query.until, new Date(now.getTime() + 1000), true);

    const convRes = await fastify.scylla.execute('SELECT id, kind FROM conversations');
    const convs = convRes.rows.map((r) => ({
      id: r.id.toString(),
      kind: String(r.kind || 'direct'),
    }));

    const dailyMap = new Map<string, { messages: number; activeConvIds: Set<string> }>();
    const activeConvIds = new Set<string>();
    const activeGroupIds = new Set<string>();
    let totalMessages = 0;
    let totalGroups = 0;

    for (const c of convs) {
      if (c.kind === 'group') totalGroups++;
      const msgRes = await fastify.scylla.execute(
        'SELECT created_at, deleted FROM messages WHERE conversation_id = ?',
        [c.id],
        { prepare: true }
      );
      for (const row of msgRes.rows) {
        if (row.deleted) continue;
        const createdAt =
          row.created_at instanceof Date ? row.created_at : new Date(row.created_at);
        if (Number.isNaN(createdAt.getTime())) continue;
        if (createdAt < since || createdAt >= until) continue;

        totalMessages++;
        activeConvIds.add(c.id);
        if (c.kind === 'group') activeGroupIds.add(c.id);

        const dateKey = createdAt.toISOString().slice(0, 10);
        let bucket = dailyMap.get(dateKey);
        if (!bucket) {
          bucket = { messages: 0, activeConvIds: new Set() };
          dailyMap.set(dateKey, bucket);
        }
        bucket.messages++;
        bucket.activeConvIds.add(c.id);
      }
    }

    const daily = Array.from(dailyMap.entries())
      .map(([date, info]) => ({
        date,
        messages: info.messages,
        activeConversations: info.activeConvIds.size,
      }))
      .sort((a, b) => a.date.localeCompare(b.date));

    return reply.status(200).send({
      since: since.toISOString(),
      until: until.toISOString(),
      totalMessages,
      totalConversations: convs.length,
      activeConversations: activeConvIds.size,
      daily,
      groups: {
        totalGroups,
        activeGroups: activeGroupIds.size,
      },
    });
  });

  // GET /internal/analytics/active-conversations?since=
  fastify.get('/internal/analytics/active-conversations', async (request, reply) => {
    const query = (request.query as { since?: string }) || {};
    const defaultSince = new Date(Date.now() - 86_400_000);
    const since = parseDateParam(query.since, defaultSince, false);

    const convRes = await fastify.scylla.execute('SELECT id, kind FROM conversations');
    let activeConversations = 0;
    let groupsActive = 0;
    let directActive = 0;

    for (const r of convRes.rows) {
      const convId = r.id.toString();
      const kind = String(r.kind || 'direct');
      const latest = await fastify.scylla.execute(
        'SELECT created_at, deleted FROM messages WHERE conversation_id = ? LIMIT 1',
        [convId],
        { prepare: true }
      );
      const row = latest.rows[0];
      if (!row || row.deleted) continue;
      const createdAt = row.created_at instanceof Date ? row.created_at : new Date(row.created_at);
      if (createdAt >= since) {
        activeConversations++;
        if (kind === 'group') groupsActive++;
        else if (kind === 'direct') directActive++;
      }
    }

    return reply.status(200).send({
      since: since.toISOString(),
      activeConversations,
      groupsActive,
      directActive,
    });
  });

  // GET /internal/spaces/unread (also POST for callers passing JSON body)
  const unreadParamsSchema = z.object({
    userId: z.string().min(1),
    spaceId: z.string().min(1),
  });

  const handleSpacesUnread = async (request: any, reply: any) => {
    const rawInput =
      request.query && Object.keys(request.query).length > 0 ? request.query : request.body;
    const parsed = unreadParamsSchema.safeParse(rawInput ?? {});
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: 'userId and spaceId are required' },
      });
    }

    const { userId, spaceId } = parsed.data;
    const convRes = await fastify.scylla.execute(
      'SELECT id, kind, space_id, channel_id FROM conversations'
    );
    const channelConvs = convRes.rows.filter(
      (r) => String(r.kind) === 'channel' && String(r.space_id || '') === spaceId
    );

    const readStates = await fastify.repos.channelReadState.listForUser(userId);
    const channels = await Promise.all(
      channelConvs.map(async (row) => {
        const convId = row.id.toString();
        const spaceChannelId = row.channel_id ? String(row.channel_id) : null;
        const summary = await fastify.repos.channelReadState.computeUnreadForChannel(
          userId,
          convId,
          readStates.get(convId)
        );
        return {
          channelId: summary.channelId,
          spaceChannelId,
          conversationId: convId,
          unreadCount: summary.unreadCount,
          hasMention: summary.hasMention,
          mentionCount: summary.mentionCount,
          lastMessageAt: summary.lastMessageAt,
        };
      })
    );

    // Filter out blocked senders for unread accuracy when core-backend is configured
    const spaceHasMention = channels.some((c) => c.hasMention);
    return reply.status(200).send({
      channels,
      spaceHasMention,
    });
  };

  fastify.get('/internal/spaces/unread', handleSpacesUnread);
  fastify.post('/internal/spaces/unread', handleSpacesUnread);

  // POST /internal/channels/:conversationId/system-message
  const systemMessageBodySchema = z.object({
    systemType: z.string().min(1).max(64),
    data: z.record(z.string(), z.unknown()).optional().default({}),
    body: z.string().optional(),
  });

  fastify.post('/internal/channels/:conversationId/system-message', async (request, reply) => {
    const { conversationId } = request.params as { conversationId: string };
    if (!isValidUuid(conversationId)) {
      return reply.status(400).send({
        error: { code: 'invalid_uuid', message: 'Invalid conversationId' },
      });
    }
    const parsed = systemMessageBodySchema.safeParse(request.body ?? {});
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: parsed.error.message },
      });
    }

    const conv = await fastify.repos.conversations.getById(conversationId);
    if (!conv) {
      return reply.status(404).send({
        error: { code: 'conversation_not_found', message: 'Conversation not found' },
      });
    }

    const { systemType, data, body } = parsed.data;
    const storedBody = body || JSON.stringify({ type: systemType, data });
    const message = await fastify.repos.messages.insert({
      conversationId,
      senderId: null,
      body: storedBody,
      kind: 'system',
      mentions: [],
    });

    const formatted = {
      id: message.id,
      conversationId: message.conversationId,
      senderId: null,
      body: message.body,
      createdAt: message.createdAt.toISOString(),
      editedAt: null,
      deleted: false,
      reactions: [],
      kind: 'system',
    };

    try {
      await fastify.redis.publish(
        `ws:conv:${conversationId}`,
        JSON.stringify({
          type: 'message.new',
          payload: {
            message: formatted,
            senderId: null,
          },
        })
      );
    } catch {
      // Non-blocking WS broadcast
    }

    try {
      await fastify.redis.xadd(
        fastify.config.EVENTS_STREAM,
        '*',
        'event',
        JSON.stringify({
          type: 'chat.message.system',
          payload: {
            conversationId,
            messageId: message.id,
            systemType,
            metadata: data,
            at: message.createdAt.toISOString(),
          },
        })
      );
    } catch {
      // Non-blocking event publish
    }

    return reply.status(201).send({ data: formatted });
  });

  // GET /internal/analytics/spaces/:spaceId/messages?since=&until=
  fastify.get('/internal/analytics/spaces/:spaceId/messages', async (request, reply) => {
    const { spaceId } = request.params as { spaceId: string };
    const query = (request.query as { since?: string; until?: string }) || {};
    const now = new Date();
    const defaultSince = new Date(now.getTime() - 30 * 86_400_000);
    const since = parseDateParam(query.since, defaultSince, false);
    const until = parseDateParam(query.until, new Date(now.getTime() + 1000), true);

    const convRes = await fastify.scylla.execute(
      'SELECT id, kind, space_id, channel_id FROM conversations'
    );
    const spaceConvs = convRes.rows.filter(
      (r) =>
        (String(r.kind) === 'channel' || String(r.kind) === 'thread') &&
        String(r.space_id || '') === spaceId
    );

    let totalMessages = 0;
    let reactionsCount = 0;
    const hourlyCounts = new Array(24).fill(0);
    const perChannelMap = new Map<string, { count: number; authors: Set<string> }>();

    for (const c of spaceConvs) {
      const convId = c.id.toString();
      const chKey = c.channel_id ? String(c.channel_id) : convId;
      const msgRes = await fastify.scylla.execute(
        'SELECT message_id, sender_id, created_at, deleted, kind FROM messages WHERE conversation_id = ?',
        [convId],
        { prepare: true }
      );
      const bucket = perChannelMap.get(chKey) ?? { count: 0, authors: new Set<string>() };
      const msgIds: string[] = [];

      for (const row of msgRes.rows) {
        if (row.deleted || row.kind === 'system') continue;
        const createdAt =
          row.created_at instanceof Date ? row.created_at : new Date(row.created_at);
        if (Number.isNaN(createdAt.getTime())) continue;
        if (createdAt < since || createdAt >= until) continue;

        totalMessages++;
        bucket.count++;
        if (row.sender_id) bucket.authors.add(row.sender_id.toString());
        hourlyCounts[createdAt.getUTCHours()]++;
        if (row.message_id) msgIds.push(row.message_id.toString());
      }

      if (msgIds.length > 0) {
        const reactMap = await fastify.repos.reactions.batchLoadForMessages(convId, msgIds);
        for (const list of reactMap.values()) {
          reactionsCount += list.length;
        }
      }

      if (bucket.count > 0) {
        perChannelMap.set(chKey, bucket);
      }
    }

    const perChannel = Array.from(perChannelMap.entries()).map(([channelId, info]) => ({
      channelId,
      count: info.count,
      uniqueAuthors: info.authors.size,
    }));

    return reply.status(200).send({
      totalMessages,
      perChannel,
      reactionsCount,
      hourlyCounts,
    });
  });

  // POST /internal/conversations/:conversationId/check-member
  const checkMemberBodySchema = z.object({
    userId: z.string().min(1),
  });

  fastify.post('/internal/conversations/:conversationId/check-member', async (request, reply) => {
    const { conversationId } = request.params as { conversationId: string };
    if (!isValidUuid(conversationId)) {
      return reply.status(200).send({ isMember: false, canSend: false });
    }
    const parsed = checkMemberBodySchema.safeParse(request.body ?? {});
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: parsed.error.message },
      });
    }

    const { userId } = parsed.data;
    const conv = await fastify.repos.conversations.getById(conversationId);
    if (!conv) {
      return reply.status(200).send({ isMember: false, canSend: false });
    }

    if (isSpaceConversationKind(conv.kind)) {
      let canView = false;
      let canSend = false;
      try {
        await checkChannelAccess(
          fastify.redis,
          fastify.config.SPACES_URL,
          fastify.config.INTERNAL_TOKEN,
          conv,
          userId,
          ChannelChecks.view,
          request.log
        );
        canView = true;
      } catch {
        canView = false;
      }
      if (canView) {
        try {
          await checkChannelAccess(
            fastify.redis,
            fastify.config.SPACES_URL,
            fastify.config.INTERNAL_TOKEN,
            conv,
            userId,
            ChannelChecks.send,
            request.log
          );
          canSend = true;
        } catch {
          canSend = false;
        }
      }
      if (conv.kind === 'thread' && canSend) {
        const threadMeta = await fastify.repos.threads.getByThreadId(conversationId);
        if (!threadMeta || threadMeta.archivedAt !== null) {
          canSend = false;
        }
      }
      return reply.status(200).send({ isMember: canView, canSend });
    }

    const isMember = conv.memberIds.includes(userId);
    return reply.status(200).send({ isMember, canSend: isMember });
  });

  // POST /internal/conversations/:conversationId/location-message
  const locationMessageBodySchema = z.object({
    senderId: z.string().min(1),
    kind: z.enum(['location_static', 'location_live']),
    body: z.string().min(2).max(4000),
  });

  fastify.post(
    '/internal/conversations/:conversationId/location-message',
    async (request, reply) => {
      const { conversationId } = request.params as { conversationId: string };
      if (!isValidUuid(conversationId)) {
        return reply.status(400).send({
          error: { code: 'invalid_uuid', message: 'Invalid conversationId' },
        });
      }

      const parsed = locationMessageBodySchema.safeParse(request.body ?? {});
      if (!parsed.success) {
        return reply.status(400).send({
          error: { code: 'invalid_payload', message: parsed.error.message },
        });
      }

      const { senderId, kind, body } = parsed.data;
      const conv = await fastify.repos.conversations.getById(conversationId);
      if (!conv) {
        return reply.status(404).send({
          error: { code: 'conversation_not_found', message: 'Conversation not found' },
        });
      }

      let threadParentConvId: string | null = null;
      if (isSpaceConversationKind(conv.kind)) {
        try {
          await checkChannelAccess(
            fastify.redis,
            fastify.config.SPACES_URL,
            fastify.config.INTERNAL_TOKEN,
            conv,
            senderId,
            ChannelChecks.send,
            request.log
          );
        } catch (err: any) {
          const status = err?.statusCode || 403;
          return reply.status(status).send({
            error: {
              code: err?.code || 'forbidden',
              message: err?.message || 'Permission denied',
            },
          });
        }
        if (conv.kind === 'thread') {
          const threadMeta = await fastify.repos.threads.getByThreadId(conversationId);
          if (!threadMeta) {
            return reply.status(404).send({
              error: { code: 'thread_not_found', message: 'Thread not found' },
            });
          }
          if (threadMeta.archivedAt !== null) {
            return reply.status(403).send({
              error: { code: 'thread_archived', message: 'Thread is archived' },
            });
          }
          threadParentConvId = threadMeta.parentConversationId;
        }
      } else if (!conv.memberIds.includes(senderId)) {
        return reply.status(403).send({
          error: { code: 'not_a_member', message: 'User is not a member of this conversation' },
        });
      }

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
            senderId,
            conv.memberIds,
            request.log
          );
          permittedRecipients = filterRes.permitted;
          if (permittedRecipients.length === 0) {
            return reply.status(204).send();
          }
        } else {
          const recipientId = conv.memberIds.find((m) => m !== senderId) || senderId;
          if (recipientId !== senderId && fastify.config?.INTERNAL_TOKEN) {
            const isBlocked = await isPeerBlocked(
              fastify.redis,
              fastify.config.CORE_URL,
              fastify.config.INTERNAL_TOKEN,
              senderId,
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

      const previewLabel = kind === 'location_live' ? '[Live Location]' : '[Location]';
      const message = await fastify.repos.messages.insert({
        conversationId,
        senderId,
        body,
        kind,
        mentions: [],
      });

      await recordMessageLiveStats(fastify.redis, conversationId, message.id).catch(() => {});

      if (conv.kind === 'channel') {
        await fastify.repos.channelReadState.upsert(
          senderId,
          conversationId,
          message.id,
          message.createdAt
        );
      } else if (conv.kind === 'thread') {
        const updatedThread = await fastify.repos.threads.recordMessage(
          conversationId,
          senderId,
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
                  threadConversationId: conversationId,
                  parentMessageId: updatedThread.parentMessageId,
                  messageCount: updatedThread.messageCount,
                  lastMessageAt: updatedThread.lastMessageAt.toISOString(),
                  senderId,
                },
              })
            )
            .catch(() => undefined);
        }
      } else if (conv.requestState === 'pending') {
        const recipientId = conv.memberIds.find((m) => m !== senderId) || null;
        await fastify.repos.userConversations.upsert({
          userId: senderId,
          conversationId,
          lastMessageId: message.id,
          lastMessageAt: message.createdAt,
          lastMessageBody: previewLabel,
          otherUserId: recipientId,
          unreadDelta: 0,
          isPending: true,
        });
      } else {
        await fastify.repos.userConversations.upsert({
          userId: senderId,
          conversationId,
          lastMessageId: message.id,
          lastMessageAt: message.createdAt,
          lastMessageBody: previewLabel,
          otherUserId: conv.kind === 'direct' ? permittedRecipients[0] || null : null,
          unreadDelta: 0,
        });
        for (const recId of permittedRecipients) {
          await fastify.repos.userConversations.upsert({
            userId: recId,
            conversationId,
            lastMessageId: message.id,
            lastMessageAt: message.createdAt,
            lastMessageBody: previewLabel,
            otherUserId: conv.kind === 'direct' ? senderId : null,
            unreadDelta: 1,
          });
        }
      }

      const formatted = {
        id: message.id,
        conversationId: message.conversationId,
        senderId: message.senderId,
        body: message.body,
        createdAt: message.createdAt.toISOString(),
        editedAt: null,
        deleted: false,
        reactions: [],
        kind,
        pinnedAt: null,
        pinnedBy: null,
        mentions: [],
      };

      if (conv.requestState !== 'pending') {
        try {
          await fastify.redis.publish(
            `ws:conv:${conversationId}`,
            JSON.stringify({
              type: 'message.new',
              payload: {
                message: formatted,
                senderId,
              },
            })
          );
        } catch (err: unknown) {
          request.log.warn(
            { err: (err as Error).message },
            'Failed publishing location message to Redis'
          );
        }
      }

      return reply.status(201).send({ data: formatted });
    }
  );

  // GET /internal/conversations/:conversationId
  fastify.get('/internal/conversations/:conversationId', async (request, reply) => {
    const { conversationId } = request.params as { conversationId: string };
    if (!isValidUuid(conversationId)) {
      return reply.status(400).send({
        error: { code: 'invalid_uuid', message: 'Invalid conversationId' },
      });
    }
    const conv = await fastify.repos.conversations.getById(conversationId);
    if (!conv) {
      return reply.status(404).send({
        error: { code: 'conversation_not_found', message: 'Conversation not found' },
      });
    }
    return reply.status(200).send({
      conversation: {
        id: conv.id,
        kind: conv.kind,
        name: conv.name ?? null,
        spaceId: conv.spaceId ?? null,
        channelId: conv.channelId ?? null,
        memberIds: conv.memberIds ?? [],
        encryptionLocked: Boolean(conv.encryptionLocked),
      },
    });
  });

  // POST /internal/bot/channels/:conversationId/messages
  const botAttachmentSchema = z.object({
    fileKey: z.string().min(1),
    filename: z.string().min(1),
    contentType: z.string().optional(),
    size: z.number().optional(),
  });

  const botMessageCreateSchema = z.object({
    senderId: z.string().min(1),
    content: z.string().max(4000).optional().default(''),
    cards: z.array(z.record(z.string(), z.unknown())).max(10).optional(),
    panels: z.array(z.record(z.string(), z.unknown())).max(10).optional(),
    embeds: z.array(z.record(z.string(), z.unknown())).max(10).optional(),
    components: z.array(z.record(z.string(), z.unknown())).max(10).optional(),
    attachments: z.array(botAttachmentSchema).max(10).optional(),
    botName: z.string().optional(),
    botAvatarUrl: z.string().nullable().optional(),
    interactionId: z.string().optional(),
    replyToId: z.string().min(1).optional(),
    ephemeral: z.boolean().optional().default(false),
    targetUserId: z.string().optional(),
  });

  fastify.post('/internal/bot/channels/:conversationId/messages', async (request, reply) => {
    const { conversationId } = request.params as { conversationId: string };
    if (!isValidUuid(conversationId)) {
      return reply.status(400).send({
        error: { code: 'invalid_uuid', message: 'Invalid conversationId' },
      });
    }
    const parsed = botMessageCreateSchema.safeParse(request.body ?? {});
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: parsed.error.message },
      });
    }

    const {
      senderId,
      content,
      attachments,
      botName,
      botAvatarUrl,
      interactionId,
      replyToId,
      ephemeral,
      targetUserId,
    } = parsed.data;
    const cards = parsed.data.cards ?? parsed.data.embeds;
    const panels = parsed.data.panels ?? parsed.data.components;
    if (
      !content.trim() &&
      !(cards && cards.length > 0) &&
      !(panels && panels.length > 0) &&
      !(attachments && attachments.length > 0)
    ) {
      return reply.status(400).send({
        error: {
          code: 'empty_message',
          message: 'Message must include content, cards, panels, or attachments',
        },
      });
    }

    const conv = await fastify.repos.conversations.getById(conversationId);
    if (!conv) {
      return reply.status(404).send({
        error: { code: 'conversation_not_found', message: 'Conversation not found' },
      });
    }

    if (conv.encryptionLocked) {
      return reply.status(403).send({
        error: {
          code: 'channel_encrypted',
          message: 'Bots cannot send messages to E2E encrypted channels',
        },
      });
    }

    const hasRichPayload = Boolean(
      (cards && cards.length > 0) ||
        (panels && panels.length > 0) ||
        (attachments && attachments.length > 0)
    );
    const storedBody = hasRichPayload
      ? JSON.stringify({
          type: 'bot_message',
          text: content,
          cards: cards ?? [],
          panels: panels ?? [],
          ...(attachments && attachments.length > 0 ? { attachments } : {}),
          isBot: true,
          botName: botName ?? null,
          botAvatarUrl: botAvatarUrl ?? null,
          interactionId: interactionId ?? null,
        })
      : content;

    // Ephemeral replies are sent ONLY to ws:user:{targetUserId} and never saved publicly or broadcast to ws:conv
    if (ephemeral && targetUserId) {
      const ephemeralMessage = {
        id: `eph-${Date.now()}-${Math.random().toString(36).slice(2, 9)}`,
        conversationId,
        senderId,
        isBot: true,
        botName: botName ?? null,
        botAvatarUrl: botAvatarUrl ?? null,
        body: storedBody,
        content,
        ephemeral: true,
        targetUserId,
        ...(cards && cards.length > 0 ? { cards } : {}),
        ...(panels && panels.length > 0 ? { panels } : {}),
        ...(attachments && attachments.length > 0 ? { attachments } : {}),
        ...(interactionId ? { interactionId } : {}),
        ...(replyToId ? { replyToId, message_reference: { message_id: replyToId } } : {}),
        createdAt: new Date().toISOString(),
        editedAt: null,
        deleted: false,
        reactions: [],
        kind: 'bot',
        pinnedAt: null,
        pinnedBy: null,
        mentions: [],
      };

      await fastify.redis
        .publish(
          `ws:user:${targetUserId}`,
          JSON.stringify({
            type: 'message.new',
            payload: {
              message: ephemeralMessage,
              senderId,
              ephemeral: true,
            },
          })
        )
        .catch(() => {});

      return reply.status(201).send({ data: ephemeralMessage });
    }

    const message = await fastify.repos.messages.insert({
      conversationId,
      senderId,
      body: storedBody,
      kind: 'bot',
      mentions: [],
      replyToId: replyToId || null,
      components: panels ?? null,
      interactionId: interactionId ?? null,
    });

    await recordMessageLiveStats(fastify.redis, conversationId, message.id).catch(() => {});

    let replyToPreview:
      | { id: string; senderId: string | null; body: string | null; kind: string | null; deleted: boolean }
      | undefined;
    if (message.replyToId) {
      const target = await fastify.repos.messages.getById(conversationId, message.replyToId).catch(() => null);
      if (target) {
        replyToPreview = {
          id: target.id,
          senderId: target.senderId ?? null,
          body: target.deleted ? null : (target.body ?? null),
          kind: target.kind ?? null,
          deleted: Boolean(target.deleted),
        };
      }
    }

    const formatted = {
      id: message.id,
      conversationId: message.conversationId,
      senderId: message.senderId,
      isBot: true,
      body: message.body,
      content,
      ...(cards && cards.length > 0 ? { cards } : {}),
      ...(panels && panels.length > 0 ? { panels } : {}),
      ...(attachments && attachments.length > 0 ? { attachments } : {}),
      ...(interactionId ? { interactionId } : {}),
      ...(message.replyToId
        ? {
            replyToId: message.replyToId,
            message_reference: { message_id: message.replyToId },
            ...(replyToPreview ? { replyTo: replyToPreview } : {}),
          }
        : {}),
      createdAt: message.createdAt.toISOString(),
      editedAt: null,
      deleted: false,
      reactions: [],
      kind: 'bot',
      pinnedAt: null,
      pinnedBy: null,
      mentions: [],
    };

    try {
      await fastify.redis.publish(
        `ws:conv:${conversationId}`,
        JSON.stringify({
          type: 'message.new',
          payload: {
            message: formatted,
            senderId,
          },
        })
      );
    } catch {
      // Non-blocking WS publish
    }

    return reply.status(201).send({ data: formatted });
  });

  // POST /internal/bot/modals — delivers a form prompt ONLY to targetUserId via ws:user:{id}
  fastify.post('/internal/bot/modals', async (request, reply) => {
    const schema = z.object({
      targetUserId: z.string().min(1),
      interactionId: z.string().min(1),
      botId: z.string().min(1),
      botName: z.string().optional(),
      conversationId: z.string().min(1),
      id: z.string().min(1).optional(),
      customId: z.string().min(1).optional(),
      title: z.string().min(1),
      fields: z.array(z.record(z.string(), z.unknown())).min(1).max(5),
      form: z.record(z.string(), z.unknown()).optional(),
    });
    const parsed = schema.safeParse(request.body ?? {});
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: parsed.error.message },
      });
    }

    const formId = parsed.data.id ?? parsed.data.customId ?? `form_${parsed.data.interactionId}`;
    const payload = {
      ...parsed.data,
      id: formId,
      customId: formId,
      form: parsed.data.form ?? {
        type: 'form',
        id: formId,
        title: parsed.data.title,
        fields: parsed.data.fields,
      },
    };

    await fastify.redis
      .publish(
        `ws:user:${parsed.data.targetUserId}`,
        JSON.stringify({
          type: 'bot.modal.open',
          payload,
        })
      )
      .catch(() => {});

    return reply.status(202).send({ queued: true });
  });

  // PATCH /internal/bot/channels/:conversationId/messages/:messageId
  const botMessageEditSchema = z.object({
    senderId: z.string().min(1),
    content: z.string().max(4000).optional(),
    cards: z.array(z.record(z.string(), z.unknown())).max(10).optional(),
    panels: z.array(z.record(z.string(), z.unknown())).max(10).optional(),
    embeds: z.array(z.record(z.string(), z.unknown())).max(10).optional(),
    components: z.array(z.record(z.string(), z.unknown())).max(10).optional(),
  });

  fastify.patch('/internal/bot/channels/:conversationId/messages/:messageId', async (request, reply) => {
    const { conversationId, messageId } = request.params as {
      conversationId: string;
      messageId: string;
    };
    if (!isValidUuid(conversationId)) {
      return reply.status(400).send({
        error: { code: 'invalid_uuid', message: 'Invalid conversationId' },
      });
    }
    const parsed = botMessageEditSchema.safeParse(request.body ?? {});
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: parsed.error.message },
      });
    }

    const existing = await fastify.repos.messages.getById(conversationId, messageId);
    if (!existing || existing.deleted) {
      return reply.status(404).send({
        error: { code: 'message_not_found', message: 'Message not found' },
      });
    }
    if (existing.senderId !== parsed.data.senderId) {
      return reply.status(403).send({
        error: { code: 'not_message_owner', message: 'Bots can only edit their own messages' },
      });
    }

    const content = parsed.data.content ?? '';
    const cards = parsed.data.cards ?? parsed.data.embeds;
    const panels = parsed.data.panels ?? parsed.data.components;
    const hasRichPayload = Boolean((cards && cards.length > 0) || (panels && panels.length > 0));
    const storedBody = hasRichPayload
      ? JSON.stringify({
          type: 'bot_message',
          text: content,
          cards: cards ?? [],
          panels: panels ?? [],
          isBot: true,
        })
      : content;

    const updated = await fastify.repos.messages.updateBody(
      conversationId,
      messageId,
      storedBody,
      (existing.editCount ?? 0) + 1,
      panels ?? null
    );

    const formatted = {
      id: updated.id,
      conversationId: updated.conversationId,
      senderId: updated.senderId,
      isBot: true,
      body: updated.body,
      content,
      ...(cards && cards.length > 0 ? { cards } : {}),
      ...(panels && panels.length > 0 ? { panels } : {}),
      createdAt: updated.createdAt.toISOString(),
      editedAt: updated.editedAt ? updated.editedAt.toISOString() : new Date().toISOString(),
      editCount: updated.editCount ?? 1,
      deleted: updated.deleted,
    };

    await fastify.redis
      .publish(
        `ws:conv:${conversationId}`,
        JSON.stringify({
          type: 'message.edited',
          payload: {
            conversationId,
            message: formatted,
          },
        })
      )
      .catch(() => {});

    return reply.status(200).send({ data: formatted });
  });

  // POST /internal/bot/channels/:conversationId/typing
  fastify.post('/internal/bot/channels/:conversationId/typing', async (request, reply) => {
    const { conversationId } = request.params as { conversationId: string };
    if (!isValidUuid(conversationId)) {
      return reply.status(400).send({
        error: { code: 'invalid_uuid', message: 'Invalid conversationId' },
      });
    }
    const parsed = z.object({ senderId: z.string().min(1) }).safeParse(request.body ?? {});
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: parsed.error.message },
      });
    }

    await fastify.redis
      .publish(
        `ws:conv:${conversationId}`,
        JSON.stringify({
          type: 'typing.update',
          payload: {
            conversationId,
            userId: parsed.data.senderId,
            isBot: true,
            isTyping: true,
          },
        })
      )
      .catch(() => {});

    return reply.status(204).send();
  });

  // PUT /internal/bot/channels/:conversationId/messages/:messageId/reactions/:emoji
  fastify.put(
    '/internal/bot/channels/:conversationId/messages/:messageId/reactions/:emoji',
    async (request, reply) => {
      const { conversationId, messageId, emoji } = request.params as {
        conversationId: string;
        messageId: string;
        emoji: string;
      };
      if (!isValidUuid(conversationId)) {
        return reply.status(400).send({
          error: { code: 'invalid_uuid', message: 'Invalid conversationId' },
        });
      }
      const parsed = z.object({ senderId: z.string().min(1) }).safeParse(request.body ?? {});
      if (!parsed.success) {
        return reply.status(400).send({
          error: { code: 'invalid_payload', message: parsed.error.message },
        });
      }

      const conv = await fastify.repos.conversations.getById(conversationId);
      if (!conv) {
        return reply.status(404).send({
          error: { code: 'conversation_not_found', message: 'Conversation not found' },
        });
      }
      if (conv.encryptionLocked) {
        return reply.status(403).send({
          error: {
            code: 'channel_encrypted',
            message: 'Bots cannot react in E2E encrypted channels',
          },
        });
      }

      const existing = await fastify.repos.messages.getById(conversationId, messageId);
      if (!existing || existing.deleted) {
        return reply.status(404).send({
          error: { code: 'message_not_found', message: 'Message not found' },
        });
      }

      const decodedEmoji = decodeURIComponent(emoji).trim();
      if (!decodedEmoji) {
        return reply.status(400).send({
          error: { code: 'invalid_emoji', message: 'Reaction emoji required' },
        });
      }

      await fastify.repos.reactions.add(conversationId, messageId, decodedEmoji, parsed.data.senderId);
      await fastify.redis
        .publish(
          `ws:conv:${conversationId}`,
          JSON.stringify({
            type: 'reaction.added',
            payload: {
              conversationId,
              messageId,
              emoji: decodedEmoji,
              userId: parsed.data.senderId,
              isBot: true,
              createdAt: new Date().toISOString(),
            },
          })
        )
        .catch(() => {});

      return reply.status(204).send();
    }
  );

  // DELETE /internal/bot/channels/:conversationId/messages/:messageId/reactions/:emoji
  fastify.delete(
    '/internal/bot/channels/:conversationId/messages/:messageId/reactions/:emoji',
    async (request, reply) => {
      const { conversationId, messageId, emoji } = request.params as {
        conversationId: string;
        messageId: string;
        emoji: string;
      };
      if (!isValidUuid(conversationId)) {
        return reply.status(400).send({
          error: { code: 'invalid_uuid', message: 'Invalid conversationId' },
        });
      }
      const parsed = z.object({ senderId: z.string().min(1) }).safeParse(request.body ?? {});
      if (!parsed.success) {
        return reply.status(400).send({
          error: { code: 'invalid_payload', message: parsed.error.message },
        });
      }

      const conv = await fastify.repos.conversations.getById(conversationId);
      if (!conv) {
        return reply.status(404).send({
          error: { code: 'conversation_not_found', message: 'Conversation not found' },
        });
      }
      if (conv.encryptionLocked) {
        return reply.status(403).send({
          error: {
            code: 'channel_encrypted',
            message: 'Bots cannot remove reactions in E2E encrypted channels',
          },
        });
      }

      const existing = await fastify.repos.messages.getById(conversationId, messageId);
      if (!existing || existing.deleted) {
        return reply.status(404).send({
          error: { code: 'message_not_found', message: 'Message not found' },
        });
      }

      const decodedEmoji = decodeURIComponent(emoji).trim();
      if (!decodedEmoji) {
        return reply.status(400).send({
          error: { code: 'invalid_emoji', message: 'Reaction emoji required' },
        });
      }

      await fastify.repos.reactions.remove(conversationId, messageId, decodedEmoji, parsed.data.senderId);
      await fastify.redis
        .publish(
          `ws:conv:${conversationId}`,
          JSON.stringify({
            type: 'reaction.removed',
            payload: {
              conversationId,
              messageId,
              emoji: decodedEmoji,
              userId: parsed.data.senderId,
              isBot: true,
              removedAt: new Date().toISOString(),
            },
          })
        )
        .catch(() => {});

      return reply.status(204).send();
    }
  );

  // POST /internal/bot/users/:userId/messages — Send a DM from a bot to a user (non-E2E)
  fastify.post('/internal/bot/users/:userId/messages', async (request, reply) => {
    const { userId } = request.params as { userId: string };
    if (!isValidUuid(userId)) {
      return reply.status(400).send({
        error: { code: 'invalid_uuid', message: 'Invalid userId' },
      });
    }
    const parsed = botMessageCreateSchema.safeParse(request.body ?? {});
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: parsed.error.message },
      });
    }

    const {
      senderId,
      content,
      attachments,
      botName,
      botAvatarUrl,
      interactionId,
      replyToId,
    } = parsed.data;
    if (!isValidUuid(senderId)) {
      return reply.status(400).send({
        error: { code: 'invalid_uuid', message: 'Invalid bot senderId' },
      });
    }

    const cards = parsed.data.cards ?? parsed.data.embeds;
    const panels = parsed.data.panels ?? parsed.data.components;
    if (!content.trim() && !(cards && cards.length > 0) && !(panels && panels.length > 0)) {
      return reply.status(400).send({
        error: { code: 'empty_message', message: 'Message must include content, cards, or panels' },
      });
    }

    const directConvId = getDirectConversationId(senderId, userId);
    let conv = await fastify.repos.conversations.getById(directConvId);
    if (!conv) {
      conv = await fastify.repos.conversations.createDirect(userId, senderId, userId, 'active');
    }

    if (conv.encryptionLocked) {
      return reply.status(403).send({
        error: {
          code: 'channel_encrypted',
          message: 'Bots cannot send messages to E2E encrypted DMs',
        },
      });
    }

    const hasRichPayload = Boolean(
      (cards && cards.length > 0) ||
        (panels && panels.length > 0) ||
        (attachments && attachments.length > 0)
    );
    const storedBody = hasRichPayload
      ? JSON.stringify({
          type: 'bot_message',
          text: content,
          cards: cards ?? [],
          panels: panels ?? [],
          ...(attachments && attachments.length > 0 ? { attachments } : {}),
          isBot: true,
          botName: botName ?? null,
          botAvatarUrl: botAvatarUrl ?? null,
          interactionId: interactionId ?? null,
        })
      : content;

    const message = await fastify.repos.messages.insert({
      conversationId: conv.id,
      senderId,
      body: storedBody,
      kind: 'bot',
      mentions: [],
      replyToId: replyToId || null,
      components: panels ?? null,
      interactionId: interactionId ?? null,
    });

    await fastify.repos.userConversations
      .upsert({
        userId,
        conversationId: conv.id,
        lastMessageId: message.id,
        lastMessageAt: message.createdAt,
        lastMessageBody: content || 'Bot message',
        otherUserId: senderId,
        unreadDelta: 1,
        isPending: false,
      })
      .catch(() => {});

    await recordMessageLiveStats(fastify.redis, conv.id, message.id).catch(() => {});

    const formatted = {
      id: message.id,
      conversationId: message.conversationId,
      senderId: message.senderId,
      isBot: true,
      body: message.body,
      content,
      ...(cards && cards.length > 0 ? { cards } : {}),
      ...(panels && panels.length > 0 ? { panels } : {}),
      ...(attachments && attachments.length > 0 ? { attachments } : {}),
      ...(interactionId ? { interactionId } : {}),
      ...(message.replyToId
        ? { replyToId: message.replyToId, message_reference: { message_id: message.replyToId } }
        : {}),
      createdAt: message.createdAt.toISOString(),
      editedAt: null,
      deleted: false,
      reactions: [],
      kind: 'bot',
      pinnedAt: null,
      pinnedBy: null,
      mentions: [],
    };

    const eventPayload = JSON.stringify({
      type: 'message.new',
      payload: {
        message: formatted,
        senderId,
      },
    });
    await fastify.redis.publish(`ws:conv:${conv.id}`, eventPayload).catch(() => {});
    await fastify.redis.publish(`ws:user:${userId}`, eventPayload).catch(() => {});

    return reply.status(201).send({ data: formatted, conversationId: conv.id });
  });

  // POST /internal/bot/channels/:conversationId/messages/:messageId/threads
  fastify.post(
    '/internal/bot/channels/:conversationId/messages/:messageId/threads',
    async (request, reply) => {
      const { conversationId, messageId } = request.params as {
        conversationId: string;
        messageId: string;
      };
      if (!isValidUuid(conversationId)) {
        return reply.status(400).send({
          error: { code: 'invalid_uuid', message: 'Invalid conversationId' },
        });
      }
      const parsed = z
        .object({
          senderId: z.string().min(1),
          name: z.string().trim().min(1).max(100),
          autoArchive: z.number().int().min(60).max(10080).optional().default(1440),
        })
        .safeParse(request.body ?? {});
      if (!parsed.success) {
        return reply.status(400).send({
          error: { code: 'invalid_payload', message: parsed.error.message },
        });
      }

      const conv = await fastify.repos.conversations.getById(conversationId);
      if (!conv || !conv.spaceId || !conv.channelId) {
        return reply.status(404).send({
          error: { code: 'conversation_not_found', message: 'Space channel conversation not found' },
        });
      }
      if (conv.encryptionLocked) {
        return reply.status(403).send({
          error: {
            code: 'channel_encrypted',
            message: 'Bots cannot create threads in E2E encrypted channels',
          },
        });
      }

      const parentMsg = await fastify.repos.messages.getById(conversationId, messageId);
      if (!parentMsg || parentMsg.deleted) {
        return reply.status(404).send({
          error: { code: 'message_not_found', message: 'Parent message not found' },
        });
      }

      const existing = await fastify.repos.threads.getByParentMessage(conversationId, messageId);
      if (existing) {
        return reply.status(200).send({ thread: existing });
      }

      const threadConv = await fastify.repos.conversations.createThreadConversation({
        spaceId: conv.spaceId,
        channelId: conv.channelId,
        createdBy: parsed.data.senderId,
        name: parsed.data.name,
      });

      const meta = await fastify.repos.threads.create({
        threadConversationId: threadConv.id,
        parentConversationId: conversationId,
        parentMessageId: messageId,
        createdBy: parsed.data.senderId,
        autoArchiveMinutes: parsed.data.autoArchive,
        title: parsed.data.name,
      });

      await fastify.redis
        .publish(
          `ws:conv:${conversationId}`,
          JSON.stringify({
            type: 'thread.created',
            payload: { conversationId, thread: meta },
          })
        )
        .catch(() => {});

      await fastify.redis
        .xadd(
          'nebron.events',
          '*',
          'event',
          JSON.stringify({
            type: 'chat.thread.created',
            payload: {
              threadId: meta.threadConversationId,
              parentConversationId: meta.parentConversationId,
              parentMessageId: meta.parentMessageId,
              spaceId: conv.spaceId,
              channelId: conv.channelId,
              createdBy: meta.createdBy,
              title: meta.title,
              archived: Boolean(meta.archivedAt),
              locked: Boolean(meta.locked),
              autoArchiveMinutes: meta.autoArchiveMinutes,
              at: meta.createdAt.toISOString(),
            },
          })
        )
        .catch(() => {});

      return reply.status(201).send({ thread: meta });
    }
  );

  // PATCH /internal/bot/threads/:threadId — Archive, unarchive, lock, or unlock a thread
  fastify.patch('/internal/bot/threads/:threadId', async (request, reply) => {
    const { threadId } = request.params as { threadId: string };
    if (!isValidUuid(threadId)) {
      return reply.status(400).send({
        error: { code: 'invalid_uuid', message: 'Invalid threadId' },
      });
    }

    const parsed = z
      .object({
        senderId: z.string().min(1),
        archived: z.boolean().optional(),
        locked: z.boolean().optional(),
      })
      .safeParse(request.body ?? {});
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: parsed.error.message },
      });
    }

    const conv = await fastify.repos.conversations.getById(threadId);
    if (!conv) {
      return reply.status(404).send({
        error: { code: 'thread_not_found', message: 'Thread not found' },
      });
    }
    if (conv.encryptionLocked) {
      return reply.status(403).send({
        error: {
          code: 'channel_encrypted',
          message: 'Bots cannot manage threads in E2E encrypted channels',
        },
      });
    }

    const updated = await fastify.repos.threads.updateState(threadId, {
      archived: parsed.data.archived,
      locked: parsed.data.locked,
    });
    if (!updated) {
      return reply.status(404).send({
        error: { code: 'thread_not_found', message: 'Thread metadata not found' },
      });
    }

    await fastify.redis
      .publish(
        `ws:conv:${updated.parentConversationId}`,
        JSON.stringify({
          type: 'thread.updated',
          payload: { conversationId: updated.parentConversationId, thread: updated },
        })
      )
      .catch(() => {});

    await fastify.redis
      .xadd(
        'nebron.events',
        '*',
        'event',
        JSON.stringify({
          type: 'chat.thread.updated',
          payload: {
            threadId: updated.threadConversationId,
            parentConversationId: updated.parentConversationId,
            parentMessageId: updated.parentMessageId,
            spaceId: conv.spaceId ?? null,
            channelId: conv.channelId ?? null,
            actorId: parsed.data.senderId,
            title: updated.title,
            archived: Boolean(updated.archivedAt),
            archivedAt: updated.archivedAt ? updated.archivedAt.toISOString() : null,
            locked: Boolean(updated.locked),
            at: new Date().toISOString(),
          },
        })
      )
      .catch(() => {});

    return reply.send({
      thread: {
        ...updated,
        archived: Boolean(updated.archivedAt),
      },
    });
  });

  // POST /internal/user-app/channels/:conversationId/messages — Send message as user via delegated User App (blocked if E2E)
  fastify.post('/internal/user-app/channels/:conversationId/messages', async (request, reply) => {
    const { conversationId } = request.params as { conversationId: string };
    if (!isValidUuid(conversationId)) {
      return reply.status(400).send({
        error: { code: 'invalid_uuid', message: 'Invalid conversationId' },
      });
    }

    const parsed = botMessageCreateSchema
      .extend({
        viaBotId: z.string().min(1),
        viaBotName: z.string().nullable().optional(),
      })
      .safeParse(request.body ?? {});
    if (!parsed.success) {
      return reply.status(400).send({
        error: { code: 'invalid_payload', message: parsed.error.message },
      });
    }

    const { senderId, viaBotId, viaBotName, content, replyToId } = parsed.data;
    const cards = parsed.data.cards ?? parsed.data.embeds;
    const panels = parsed.data.panels ?? parsed.data.components;
    if (!content.trim() && !(cards && cards.length > 0) && !(panels && panels.length > 0)) {
      return reply.status(400).send({
        error: { code: 'empty_message', message: 'Message must include content, cards, or panels' },
      });
    }

    const conv = await fastify.repos.conversations.getById(conversationId);
    if (!conv) {
      return reply.status(404).send({
        error: { code: 'conversation_not_found', message: 'Conversation not found' },
      });
    }

    if (conv.encryptionLocked) {
      return reply.status(403).send({
        error: {
          code: 'channel_encrypted',
          message: 'User Apps cannot send messages to E2E encrypted channels or DMs',
        },
      });
    }

    const hasRichPayload = Boolean((cards && cards.length > 0) || (panels && panels.length > 0));
    const storedBody = hasRichPayload
      ? JSON.stringify({
          type: 'user_app_message',
          text: content,
          cards: cards ?? [],
          panels: panels ?? [],
          viaBotId,
          viaBotName: viaBotName ?? null,
        })
      : content;

    const message = await fastify.repos.messages.insert({
      conversationId,
      senderId,
      body: storedBody,
      kind: 'text',
      mentions: [],
      replyToId: replyToId || null,
      components: panels ?? null,
    });

    await recordMessageLiveStats(fastify.redis, conversationId, message.id).catch(() => {});

    const formatted = {
      id: message.id,
      conversationId: message.conversationId,
      senderId: message.senderId,
      viaBotId,
      viaBotName: viaBotName ?? null,
      body: message.body,
      content,
      ...(cards && cards.length > 0 ? { cards } : {}),
      ...(panels && panels.length > 0 ? { panels } : {}),
      ...(message.replyToId
        ? { replyToId: message.replyToId, message_reference: { message_id: message.replyToId } }
        : {}),
      createdAt: message.createdAt.toISOString(),
      editedAt: null,
      deleted: false,
      reactions: [],
      kind: 'text',
      pinnedAt: null,
      pinnedBy: null,
      mentions: [],
    };

    await fastify.redis
      .publish(
        `ws:conv:${conversationId}`,
        JSON.stringify({
          type: 'message.new',
          payload: {
            message: formatted,
            senderId,
          },
        })
      )
      .catch(() => {});

    return reply.status(201).send({ data: formatted });
  });

  // GET /internal/channels/:conversationId/messages?limit=50&before=<messageId>
  // Read-only message fetch for Open Community spaces (spaces-service verifies visibility === 'open').
  fastify.get(
    '/internal/channels/:conversationId/messages',
    async (request, reply) => {
      const { conversationId } = request.params as { conversationId: string };
      if (!isValidUuid(conversationId)) {
        return reply.status(400).send({
          error: { code: 'invalid_uuid', message: 'Invalid conversation id' },
        });
      }

      const conv = await fastify.repos.conversations.getById(conversationId);
      if (!conv || !isSpaceConversationKind(conv.kind)) {
        return reply.status(404).send({
          error: { code: 'channel_not_found', message: 'Channel conversation not found' },
        });
      }

      const rawQuery = (request.query ?? {}) as { limit?: string; before?: string };
      const limit = Math.min(Math.max(Number(rawQuery.limit) || 50, 1), 100);
      const before = rawQuery.before && isValidUuid(rawQuery.before) ? rawQuery.before : undefined;

      const messages = await fastify.repos.messages.listBefore(conversationId, before, limit);
      const hasMore = messages.length === limit;

      const msgIds = messages.map((m) => m.id);
      const reactionsMap = await fastify.repos.reactions.batchLoadForMessages(conversationId, msgIds);

      const replyToIds = Array.from(
        new Set(
          messages
            .map((m) => m.replyToId)
            .filter((rid): rid is string => Boolean(rid))
        )
      );
      const replyPreviewsMap = await fastify.repos.messages.batchLoadPreviews(conversationId, replyToIds);

      const senderIds = Array.from(
        new Set(
          messages
            .map((m) => m.senderId)
            .filter((sid): sid is string => Boolean(sid))
        )
      );
      const profileMap = new Map<string, CachedUserProfile>();
      await Promise.all(
        senderIds.map(async (sid) => {
          const p = await getCachedUserProfile(
            fastify.redis,
            fastify.config.CORE_URL,
            fastify.config.INTERNAL_TOKEN,
            sid,
            request.log
          );
          profileMap.set(sid, p);
        })
      );

      const data = messages.map((m) => {
        const sender = m.senderId ? profileMap.get(m.senderId) : undefined;
        const replyPreview = m.replyToId ? replyPreviewsMap.get(m.replyToId) : undefined;
        const rawReactions = reactionsMap.get(m.id) || [];
        return {
          id: m.id,
          conversationId: m.conversationId,
          senderId: m.senderId,
          sender: sender
            ? {
                userId: sender.userId,
                username: sender.username,
                name: sender.name,
                avatarUrl: sender.avatarUrl,
                verified: sender.verified,
              }
            : null,
          body: m.deleted ? '' : m.body,
          kind: m.kind,
          deleted: Boolean(m.deleted),
          createdAt: m.createdAt.toISOString(),
          editedAt: m.editedAt ? m.editedAt.toISOString() : null,
          replyToId: m.replyToId ?? null,
          replyPreview: replyPreview
            ? {
                id: replyPreview.id,
                senderId: replyPreview.senderId,
                body: replyPreview.deleted ? '' : replyPreview.body,
                deleted: Boolean(replyPreview.deleted),
              }
            : null,
          fileKey: m.fileKey ?? null,
          fileSize: m.fileSize ?? null,
          mimeType: m.mimeType ?? null,
          reactions: rawReactions,
          components: m.components ?? null,
        };
      });

      return reply.status(200).send({
        data,
        hasMore,
        nextCursor: hasMore && messages.length > 0 ? messages[messages.length - 1]?.id ?? null : null,
      });
    }
  );
};
