import crypto from 'node:crypto';
import fp from 'fastify-plugin';
import type { FastifyPluginAsync } from 'fastify';
import type { WebSocket } from 'ws';
import { SocketRateLimiter } from './rate-limit.js';
import { isValidDevicePresenceState, PresenceManager } from './presence.js';
import { SubscriptionManager, type ExtendedWebSocket } from './subscriptions.js';
import { checkBlockStatus } from '../lib/block-check.js';
import { checkUserBanned } from '../lib/ban-check.js';
import { handlePing } from './handlers/ping.js';
import { handleTyping } from './handlers/typing.js';
import { handleMessageSend, handleMessageRead } from './handlers/message.js';
import { isValidUuid } from '../lib/conversation-id.js';

declare module 'fastify' {
  interface FastifyInstance {
    subscriptionManager: SubscriptionManager;
    presenceManager: PresenceManager;
  }
}

const plugin: FastifyPluginAsync = async (fastify) => {
  const presenceManager = new PresenceManager(
    fastify.redis,
    fastify.config.PRESENCE_TTL_SECONDS || 3600,
    fastify.config.CORE_URL,
    fastify.config.INTERNAL_TOKEN
  );
  const subscriptionManager = new SubscriptionManager(fastify.redis, {
    coreUrl: fastify.config.CORE_URL,
    internalToken: fastify.config.INTERNAL_TOKEN,
    onMediaMessageDelivered: (entry) => {
      fastify.mediaLibrary?.upsertEntry(entry).catch(() => {});
    },
  });

  fastify.decorate('presenceManager', presenceManager);
  fastify.decorate('subscriptionManager', subscriptionManager);

  fastify.addHook('onClose', async () => {
    await subscriptionManager.close();
  });

  // Upgrade route: GET /ws?token=<access_token>
  fastify.get('/ws', { websocket: true }, async (rawSocket: WebSocket, request) => {
    const query = (request.query as Record<string, string>) || {};
    const token = query.token;

    // 1. Verify token
    if (!token) {
      rawSocket.close(4401, 'invalid_token');
      return;
    }

    let decoded: any;
    try {
      decoded = await fastify.verifyJwt(token);
    } catch {
      rawSocket.close(4401, 'invalid_token');
      return;
    }

    const userId = decoded.sub;
    const sessionId = (decoded.sessionId || decoded.sid || 'session-default') as string;

    // 2. Check Redis revoked sessions
    try {
      const isRevoked = await fastify.redis.get(`revoked_sessions:${sessionId}`);
      if (isRevoked) {
        rawSocket.close(4403, 'session_revoked');
        return;
      }
    } catch (err: any) {
      fastify.log.warn({ err: err.message }, 'Failed checking revoked_sessions in Redis');
    }

    // 2b. Check user ban status
    const banStatus = await checkUserBanned(
      fastify.redis,
      fastify.config.CORE_URL,
      fastify.config.INTERNAL_TOKEN,
      userId
    );
    if (banStatus.banned) {
      rawSocket.close(4403, 'banned');
      return;
    }

    // 3. Max concurrent connections check (close oldest if >= max)
    const maxConnections = fastify.config.WS_MAX_CONNECTIONS_PER_USER || 5;
    const existingSockets = subscriptionManager.getUserSockets(userId);
    if (existingSockets.size >= maxConnections) {
      // Find oldest socket (first in iterator)
      const oldest = existingSockets.values().next().value;
      if (oldest) {
        try {
          oldest.close(4408, 'too_many_connections');
        } catch {
          // Ignore
        }
      }
    }

    // 4. Wrap as ExtendedWebSocket
    const socket = rawSocket as ExtendedWebSocket;
    socket.id = crypto.randomUUID();
    socket.userId = userId;
    socket.sessionId = sessionId;
    socket.email = decoded.email;
    socket.blockedPeers = new Map();
    socket.rateLimiter = new SocketRateLimiter({
      messagesPerSec: fastify.config.WS_RATE_LIMIT_MESSAGES_PER_SEC || 10,
      typingPerSec: fastify.config.WS_RATE_LIMIT_MESSAGES_PER_SEC || 10,
      readPerSec: 20,
      maxFrameBytes: fastify.config.WS_MAX_FRAME_BYTES || 32768,
    });
    socket.typingTimers = new Map();
    socket.liveStreamIds = new Set<string>();

    if (sessionId && sessionId !== 'session-default') {
      try {
        await fastify.redis.set(`session:last_active:${sessionId}`, new Date().toISOString(), 'EX', 86400);
      } catch (err: any) {
        fastify.log.warn({ err: err.message }, 'Failed updating session:last_active in Redis');
      }
    }

    subscriptionManager.registerUserSocket(socket);
    const queryDevice = typeof query.deviceId === 'string' ? query.deviceId.trim() : '';
    socket.deviceId = queryDevice || socket.id;

    let convIds: string[] = [];
    let presenceConvIds: string[] = [];
    const allPeerIds = new Set<string>();

    // Frame handling
    socket.on('message', async (data: any) => {
      // Check frame size
      const byteLength = Buffer.isBuffer(data) ? data.length : Buffer.byteLength(data.toString());
      if (byteLength > (fastify.config.WS_MAX_FRAME_BYTES || 32768)) {
        socket.close(4409, 'frame_too_large');
        return;
      }

      let parsed: any;
      try {
        parsed = JSON.parse(data.toString());
      } catch {
        socket.send(
          JSON.stringify({
            type: 'error',
            payload: { code: 'invalid_payload', message: 'Malformed JSON frame' },
          })
        );
        return;
      }

      const { type } = parsed || {};

      try {
        switch (type) {
          case 'ping':
            handlePing(socket, parsed);
            break;

          case 'message.send':
            await handleMessageSend(fastify, socket, parsed);
            break;

          case 'message.read':
            await handleMessageRead(fastify, socket, parsed);
            break;

          case 'typing.start':
          case 'typing.stop':
            await handleTyping(fastify, socket, parsed);
            break;

          case 'channel.subscribe': {
            const channelConvId = parsed?.payload?.conversationId;
            if (typeof channelConvId === 'string' && isValidUuid(channelConvId)) {
              const conv = await fastify.repos.conversations.getById(channelConvId);
              if (conv && (conv.kind === 'channel' || conv.kind === 'thread') && conv.spaceId && conv.channelId) {
                const { ChannelChecks, getSpaceChannelPermissions } = await import('../lib/space-permissions.js');
                const { isMember, permissions } = await getSpaceChannelPermissions(
                  fastify.redis,
                  fastify.config.SPACES_URL,
                  fastify.config.INTERNAL_TOKEN,
                  conv.spaceId,
                  conv.channelId,
                  socket.userId,
                  fastify.log
                );
                if (isMember && ChannelChecks.view(permissions)) {
                  await subscriptionManager.refreshConversationSubscriptions(socket, channelConvId);
                  await subscriptionManager.subscribe(socket, `ws:space:${conv.spaceId}`);
                }
              } else if (conv && conv.memberIds.includes(socket.userId)) {
                await subscriptionManager.refreshConversationSubscriptions(socket, channelConvId);
                if ((conv.memberCount ?? conv.memberIds.length) <= 20 && !presenceConvIds.includes(conv.id)) {
                  presenceConvIds.push(conv.id);
                }
                const visibleCandidates = conv.memberIds.filter(
                  (id) => id === socket.userId || !socket.blockedPeers.get(id)?.blocked
                );
                const onlineUsers = await presenceManager.getOnlineUsersSnapshot(visibleCandidates);
                if (onlineUsers.length > 0 && socket.readyState === 1) {
                  socket.send(
                    JSON.stringify({
                      type: 'presence.snapshot',
                      payload: { users: onlineUsers },
                    })
                  );
                }
              }
            }
            break;
          }

          case 'live.subscribe': {
            const streamId = parsed?.payload?.streamId;
            if (typeof streamId !== 'string' || !streamId.trim()) {
              break;
            }
            const cleanStreamId = streamId.trim();
            if (fastify.config?.CORE_URL && fastify.config?.INTERNAL_TOKEN) {
              try {
                const chkRes = await fetch(
                  `${fastify.config.CORE_URL.replace(/\/+$/, '')}/internal/live/streams/${encodeURIComponent(cleanStreamId)}/viewer-check`,
                  {
                    method: 'POST',
                    headers: {
                      'Content-Type': 'application/json',
                      'x-internal-token': fastify.config.INTERNAL_TOKEN,
                    },
                    body: JSON.stringify({ userId: socket.userId }),
                    signal: AbortSignal.timeout(3000),
                  }
                );
                if (chkRes.ok) {
                  const chkJson = (await chkRes.json()) as { allowed?: boolean };
                  if (!chkJson.allowed) {
                    socket.send(
                      JSON.stringify({
                        type: 'error',
                        payload: { code: 'forbidden', message: 'Cannot join live stream' },
                        ...(parsed?.id !== undefined ? { ackId: parsed.id } : {}),
                      })
                    );
                    break;
                  }
                }
              } catch {
                // Allow open in test/isolated environments if core unreachable
              }
            }

            await subscriptionManager.subscribe(socket, `ws:live:${cleanStreamId}`);
            socket.liveStreamIds?.add(cleanStreamId);
            await fastify.redis
              .zadd(`live:viewers:${cleanStreamId}`, Date.now(), socket.userId)
              .catch(() => {});
            const count = await fastify.redis
              .zcard(`live:viewers:${cleanStreamId}`)
              .catch(() => 0);

            if (parsed?.id !== undefined && socket.readyState === 1) {
              socket.send(
                JSON.stringify({
                  type: 'ack',
                  ackId: parsed.id,
                  payload: { streamId: cleanStreamId, viewerCount: count },
                })
              );
            }
            break;
          }

          case 'live.unsubscribe': {
            const streamId = parsed?.payload?.streamId;
            if (typeof streamId === 'string' && streamId.trim()) {
              const cleanStreamId = streamId.trim();
              socket.liveStreamIds?.delete(cleanStreamId);
              await subscriptionManager.unsubscribe(socket, `ws:live:${cleanStreamId}`);
              if (
                !subscriptionManager.hasUserSubscriptionOnChannel(
                  socket.userId,
                  `ws:live:${cleanStreamId}`,
                  socket
                )
              ) {
                await fastify.redis
                  .zrem(`live:viewers:${cleanStreamId}`, socket.userId)
                  .catch(() => {});
              }
            }
            break;
          }

          case 'live.chat': {
            const streamId = parsed?.payload?.streamId;
            const body = parsed?.payload?.body;
            if (typeof streamId !== 'string' || typeof body !== 'string') {
              socket.send(
                JSON.stringify({
                  type: 'error',
                  payload: { code: 'invalid_payload', message: 'streamId and body are required' },
                  ...(parsed?.id !== undefined ? { ackId: parsed.id } : {}),
                })
              );
              break;
            }
            if (!fastify.config?.CORE_URL || !fastify.config?.INTERNAL_TOKEN) {
              socket.send(
                JSON.stringify({
                  type: 'error',
                  payload: { code: 'service_unavailable', message: 'Core URL not configured' },
                  ...(parsed?.id !== undefined ? { ackId: parsed.id } : {}),
                })
              );
              break;
            }
            const res = await fetch(
              `${fastify.config.CORE_URL.replace(/\/+$/, '')}/internal/live/streams/${encodeURIComponent(streamId.trim())}/chat`,
              {
                method: 'POST',
                headers: {
                  'Content-Type': 'application/json',
                  'x-internal-token': fastify.config.INTERNAL_TOKEN,
                },
                body: JSON.stringify({ userId: socket.userId, body }),
                signal: AbortSignal.timeout(4000),
              }
            );
            const resJson = (await res.json().catch(() => null)) as any;
            if (!res.ok) {
              socket.send(
                JSON.stringify({
                  type: 'error',
                  payload: {
                    code: resJson?.error?.code || 'chat_failed',
                    message: resJson?.error?.message || `Live chat failed (${res.status})`,
                  },
                  ...(parsed?.id !== undefined ? { ackId: parsed.id } : {}),
                })
              );
              break;
            }
            if (parsed?.id !== undefined && socket.readyState === 1) {
              socket.send(
                JSON.stringify({
                  type: 'ack',
                  ackId: parsed.id,
                  payload: resJson,
                })
              );
            }
            break;
          }

          case 'live.heart': {
            const streamId = parsed?.payload?.streamId;
            if (typeof streamId === 'string' && streamId.trim()) {
              const cleanId = streamId.trim();
              const count = Math.min(Math.max(Number(parsed?.payload?.count) || 1, 1), 20);
              const pipeline = fastify.redis.pipeline();
              pipeline.incrby(`live:hearts:${cleanId}`, count);
              pipeline.expire(`live:hearts:${cleanId}`, 86400);
              pipeline.zincrby(`live:heart_senders:${cleanId}`, count, socket.userId);
              pipeline.expire(`live:heart_senders:${cleanId}`, 86400);
              await pipeline.exec().catch(() => {});
              await fastify.redis
                .publish(
                  `ws:live:${cleanId}`,
                  JSON.stringify({
                    type: 'live.heart',
                    payload: {
                      streamId: cleanId,
                      userId: socket.userId,
                      count,
                      at: new Date().toISOString(),
                    },
                  })
                )
                .catch(() => {});
            }
            break;
          }

          case 'presence.update': {
            const rawState = parsed?.state ?? parsed?.payload?.state;
            const rawDevice = parsed?.deviceId ?? parsed?.payload?.deviceId;
            const deviceId =
              typeof rawDevice === 'string' && rawDevice.trim()
                ? rawDevice.trim()
                : socket.deviceId || socket.id;
            socket.deviceId = deviceId;

            if (isValidDevicePresenceState(rawState)) {
              const resolved = await presenceManager.setDeviceState(userId, deviceId, rawState);
              await presenceManager.publishPresenceUpdate(
                presenceConvIds,
                userId,
                resolved.publicState !== 'offline',
                undefined,
                resolved.publicState
              );
              if (parsed?.id !== undefined && socket.readyState === 1) {
                socket.send(
                  JSON.stringify({
                    type: 'ack',
                    ackId: parsed.id,
                    payload: { state: resolved.state, publicState: resolved.publicState },
                  })
                );
              }
            }
            break;
          }

          case 'presence.heartbeat': {
            await presenceManager.refreshPresence(userId);
            if (parsed?.id !== undefined && socket.readyState === 1) {
              socket.send(
                JSON.stringify({
                  type: 'ack',
                  ackId: parsed.id,
                  payload: { ok: true },
                })
              );
            }
            break;
          }

          default:
            break;
        }
      } catch (err: any) {
        fastify.log.error({ err, message: err?.message, stack: err?.stack }, 'Error handling WS frame');
        socket.send(
          JSON.stringify({
            type: 'error',
            payload: { code: 'internal_error', message: err?.message || 'Internal server error' },
            ...(parsed?.id !== undefined ? { ackId: parsed.id } : {}),
          })
        );
      }
    });

    // Disconnect handling
    socket.on('close', async () => {
      if (socket.presenceTimer) {
        clearInterval(socket.presenceTimer);
      }
      for (const timer of socket.typingTimers.values()) {
        clearTimeout(timer);
      }
      socket.typingTimers.clear();

      await subscriptionManager.unsubscribeAll(socket);

      if (socket.liveStreamIds && socket.liveStreamIds.size > 0) {
        for (const streamId of socket.liveStreamIds) {
          if (
            !subscriptionManager.hasUserSubscriptionOnChannel(
              userId,
              `ws:live:${streamId}`,
              socket
            )
          ) {
            await fastify.redis.zrem(`live:viewers:${streamId}`, userId).catch(() => {});
          }
        }
        socket.liveStreamIds.clear();
      }

      try {
        const remaining = await presenceManager.onDisconnect(userId, socket.deviceId);
        if (remaining <= 0) {
          await presenceManager.publishPresenceUpdate(
            presenceConvIds,
            userId,
            false,
            new Date().toISOString()
          );
        } else {
          const resolved = await presenceManager.resolveState(userId);
          await presenceManager.publishPresenceUpdate(
            presenceConvIds,
            userId,
            resolved.publicState !== 'offline',
            undefined,
            resolved.publicState
          );
        }
      } catch (err: any) {
        fastify.log.warn({ err: err.message }, 'Failed updating presence on disconnect');
      }
    });

    // Run onConnect tasks: conversations, block cache, subscriptions, presence
    try {
      const convs = await fastify.repos.userConversations.listForUser(userId, 100);
      convIds = convs.map((c) => c.conversationId);

      // Filter presence conversation IDs:
      // v1 rule: If conversation.memberCount <= 20, publish presence normally.
      // Cap presence fan-out to groups of <= 20, skip presence entirely for larger groups.
      // TODO: In v2, for groups > 20, publish presence to sockets subscribed AND active in last 30 minutes.
      const convObjects = await Promise.all(
        convIds.map((cid) => fastify.repos.conversations.getById(cid))
      );
      presenceConvIds = convObjects
        .filter((c) => c && ((c.memberCount ?? c.memberIds.length) <= 20))
        .map((c) => c!.id);

      // Collect all peers across all direct and group conversations
      for (const c of convObjects) {
        if (!c) continue;
        for (const m of c.memberIds) {
          if (m && m !== userId) {
            allPeerIds.add(m);
          }
        }
      }

      // Block state cache query
      if (fastify.config.INTERNAL_TOKEN && allPeerIds.size > 0) {
        const blockMap = await checkBlockStatus(
          fastify.redis,
          fastify.config.CORE_URL,
          fastify.config.INTERNAL_TOKEN,
          userId,
          Array.from(allPeerIds),
          fastify.log
        );
        for (const [peerId, status] of blockMap) {
          socket.blockedPeers.set(peerId, status);
        }
      }

      // Subscribe to conversation channels
      for (const convId of convIds) {
        await subscriptionManager.refreshConversationSubscriptions(socket, convId);
      }
    } catch (err: any) {
      fastify.log.warn({ err: err.message }, 'Error during WS onConnect conversation loading');
    }

    // Subscribe to personal channels
    await subscriptionManager.subscribe(socket, `ws:user:${userId}`);
    await subscriptionManager.subscribe(socket, `ws:signal:${userId}`);

    // Presence on connect
    try {
      const socketCount = await presenceManager.onConnect(userId, socket.deviceId);
      if (socketCount === 1) {
        await presenceManager.publishPresenceUpdate(presenceConvIds, userId, true);
      }
      // Refresh presence every 2 minutes (keeps 5m presence:state TTL alive)
      socket.presenceTimer = setInterval(() => {
        presenceManager.refreshPresence(userId).catch(() => {});
      }, 120000);
    } catch (err: any) {
      fastify.log.warn({ err: err.message }, 'Failed updating presence on connect');
    }

    // Send 'ready' message when onConnect completes
    const readyMessage = {
      type: 'ready',
      payload: {
        sessionId: socket.sessionId,
        userId: socket.userId,
        limits: {
          messagesPerSec: fastify.config.WS_RATE_LIMIT_MESSAGES_PER_SEC || 10,
          typingPerSec: fastify.config.WS_RATE_LIMIT_MESSAGES_PER_SEC || 10,
          readPerSec: 20,
          maxFrameBytes: fastify.config.WS_MAX_FRAME_BYTES || 32768,
        },
      },
    };
    socket.send(JSON.stringify(readyMessage));

    try {
      const snapshotCandidates = [
        userId,
        ...Array.from(allPeerIds).filter((peerId) => !socket.blockedPeers.get(peerId)?.blocked),
      ];
      const onlineUsers = await presenceManager.getOnlineUsersSnapshot(snapshotCandidates);
      if (onlineUsers.length > 0 && socket.readyState === 1) {
        socket.send(
          JSON.stringify({
            type: 'presence.snapshot',
            payload: { users: onlineUsers },
          })
        );
      }
    } catch (err: any) {
      fastify.log.warn({ err: err?.message }, 'Failed sending presence snapshot on connect');
    }
  });
};

export const wsPlugin = fp(plugin);
