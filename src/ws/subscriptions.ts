import type { Redis } from 'ioredis';
import type { WebSocket } from 'ws';
import type { SocketRateLimiter } from './rate-limit.js';
import { isPeerBlocked } from '../lib/block-check.js';
import type { UpsertMediaLibraryInput } from '../db/media-library.js';

export interface ExtendedWebSocket extends WebSocket {
  id: string;
  userId: string;
  sessionId: string;
  deviceId?: string;
  email?: string;
  blockedPeers: Map<string, { blocked: boolean }>;
  rateLimiter: SocketRateLimiter;
  typingTimers: Map<string, NodeJS.Timeout>;
  presenceTimer?: NodeJS.Timeout;
  liveStreamIds?: Set<string>;
}

export class SubscriptionManager {
  private readonly subscriberRedis: Redis;
  private readonly commandRedis: Redis;
  private readonly coreUrl?: string;
  private readonly internalToken?: string;
  private readonly onMediaMessageDelivered?: (entry: UpsertMediaLibraryInput) => void;
  private readonly channelSockets = new Map<string, Set<ExtendedWebSocket>>();
  private readonly socketChannels = new Map<ExtendedWebSocket, Set<string>>();
  private readonly userSockets = new Map<string, Set<ExtendedWebSocket>>();
  private isClosing = false;

  constructor(
    redis: Redis,
    opts?: {
      coreUrl?: string;
      internalToken?: string;
      onMediaMessageDelivered?: (entry: UpsertMediaLibraryInput) => void;
    }
  ) {
    this.commandRedis = redis;
    this.coreUrl = opts?.coreUrl;
    this.internalToken = opts?.internalToken;
    this.onMediaMessageDelivered = opts?.onMediaMessageDelivered;
    if (typeof (redis as any)?.duplicate === 'function') {
      this.subscriberRedis = redis.duplicate({ lazyConnect: false });
      if (this.subscriberRedis.status === 'wait') {
        this.subscriberRedis.connect().catch(() => {});
      }
      this.setupSubscriber();
    } else {
      this.subscriberRedis = redis;
      if (typeof (this.subscriberRedis as any)?.on === 'function') {
        this.setupSubscriber();
      }
    }
  }

  private setupSubscriber(): void {
    if (typeof (this.subscriberRedis as any)?.on === 'function') {
      this.subscriberRedis.on('message', (channel: string, messageStr: string) => {
        this.handleIncomingMessage(channel, messageStr);
      });
    }
  }

  public registerUserSocket(socket: ExtendedWebSocket): void {
    let sockets = this.userSockets.get(socket.userId);
    if (!sockets) {
      sockets = new Set();
      this.userSockets.set(socket.userId, sockets);
    }
    sockets.add(socket);
  }

  public unregisterUserSocket(socket: ExtendedWebSocket): void {
    const sockets = this.userSockets.get(socket.userId);
    if (sockets) {
      sockets.delete(socket);
      if (sockets.size === 0) {
        this.userSockets.delete(socket.userId);
      }
    }
  }

  public getUserSockets(userId: string): Set<ExtendedWebSocket> {
    return this.userSockets.get(userId) || new Set();
  }

  public getAllSockets(): ExtendedWebSocket[] {
    const all: ExtendedWebSocket[] = [];
    for (const sockets of this.userSockets.values()) {
      for (const s of sockets) {
        all.push(s);
      }
    }
    return all;
  }

  public async subscribe(socket: ExtendedWebSocket, channel: string): Promise<void> {
    let sockets = this.channelSockets.get(channel);
    const isFirst = !sockets || sockets.size === 0;

    if (!sockets) {
      sockets = new Set();
      this.channelSockets.set(channel, sockets);
    }
    sockets.add(socket);

    let channels = this.socketChannels.get(socket);
    if (!channels) {
      channels = new Set();
      this.socketChannels.set(socket, channels);
    }
    channels.add(channel);

    if (isFirst && !this.isClosing) {
      try {
        if (typeof (this.subscriberRedis as any)?.connect === 'function' && this.subscriberRedis.status === 'wait') {
          await this.subscriberRedis.connect();
        }
        if (typeof (this.subscriberRedis as any)?.subscribe === 'function') {
          await this.subscriberRedis.subscribe(channel);
        }
      } catch (err) {
        // Silently catch in case connection is closing
      }
    }
  }

  public async subscribeUserSockets(userId: string, channel: string): Promise<void> {
    const sockets = this.getUserSockets(userId);
    for (const s of sockets) {
      await this.subscribe(s, channel);
    }
  }

  public async unsubscribeUserSockets(userId: string, channel: string): Promise<void> {
    const sockets = this.getUserSockets(userId);
    for (const s of sockets) {
      await this.unsubscribe(s, channel);
    }
  }

  public async unsubscribe(socket: ExtendedWebSocket, channel: string): Promise<void> {
    const sockets = this.channelSockets.get(channel);
    if (sockets) {
      sockets.delete(socket);
      if (sockets.size === 0) {
        this.channelSockets.delete(channel);
        if (!this.isClosing) {
          try {
            await this.subscriberRedis.unsubscribe(channel);
          } catch (err) {
            // Ignore
          }
        }
      }
    }

    const channels = this.socketChannels.get(socket);
    if (channels) {
      channels.delete(channel);
      if (channels.size === 0) {
        this.socketChannels.delete(socket);
      }
    }
  }

  public async unsubscribeAll(socket: ExtendedWebSocket): Promise<void> {
    const channels = this.socketChannels.get(socket);
    if (channels) {
      const channelList = Array.from(channels);
      for (const ch of channelList) {
        await this.unsubscribe(socket, ch);
      }
    }
    this.unregisterUserSocket(socket);
  }

  /**
   * Subscribes the socket to ws:conv:{conversationId} if not already subscribed.
   * Call it on connect for all conversations.
   * TODO: Groups will call this when members are added.
   */
  public async refreshConversationSubscriptions(
    socket: ExtendedWebSocket,
    conversationId: string
  ): Promise<void> {
    const channel = `ws:conv:${conversationId}`;
    await this.subscribe(socket, channel);
  }

  private handleIncomingMessage(channel: string, messageStr: string): void {
    let msg: any;
    try {
      msg = JSON.parse(messageStr);
    } catch {
      return;
    }

    const sockets = this.channelSockets.get(channel);
    if (!sockets || sockets.size === 0) {
      return;
    }

    // Voice signaling forwarder: forward verbatim to connected sockets for this user
    if (channel.startsWith('ws:signal:')) {
      for (const socket of sockets) {
        if (socket.readyState === 1) {
          try {
            socket.send(JSON.stringify(msg));
          } catch {
            // Socket send error, ignore
          }
        }
      }
      return;
    }

    const { originSocketId, ...cleanPayload } = msg;

    for (const socket of sockets) {
      if (socket.readyState !== 1) {
        // 1 === WebSocket.OPEN
        continue;
      }

      // 1. Skip origin sending socket if originSocketId matches
      if (originSocketId && originSocketId === socket.id) {
        continue;
      }

      // Dynamic group subscription management per-user
      if (channel.startsWith('ws:user:')) {
        if (cleanPayload.type === 'user.banned') {
          try {
            socket.close(4403, 'banned');
          } catch {
            // Ignore
          }
          continue;
        }

        const convId = cleanPayload.payload?.conversationId;
        if (convId) {
          if (
            cleanPayload.type === 'conversation.created' ||
            cleanPayload.type === 'conversation.member_added' ||
            cleanPayload.type === 'conversation.request_accepted'
          ) {
            this.subscribe(socket, `ws:conv:${convId}`).catch(() => {});
          } else if (cleanPayload.type === 'conversation.member_removed') {
            this.unsubscribe(socket, `ws:conv:${convId}`).catch(() => {});
            try {
              socket.send(
                JSON.stringify({
                  type: 'conversation.removed',
                  payload: { conversationId: convId },
                })
              );
            } catch {
              // Ignore
            }
            continue;
          }
        }
      }

      // 2. Block checking for presence updates
      if (cleanPayload.type === 'presence.update') {
        const presenceUserId = cleanPayload.userId;
        if (socket.blockedPeers.get(presenceUserId)?.blocked === true) {
          continue;
        }
      }

      // 3. Block checking and self-suppression for typing updates
      if (cleanPayload.type === 'typing.update') {
        const typingUserId = cleanPayload.payload?.userId;
        if (typingUserId === socket.userId) {
          continue;
        }
        if (socket.blockedPeers.get(typingUserId)?.blocked === true) {
          continue;
        }
      }

      // 4. Block checking for new messages & live chat messages
      if (cleanPayload.type === 'message.new' || cleanPayload.type === 'live.chat') {
        const senderId =
          cleanPayload.type === 'live.chat'
            ? cleanPayload.payload?.userId
            : cleanPayload.payload?.senderId;
        const msgKind = cleanPayload.payload?.message?.kind;
        if (senderId && msgKind !== 'system' && senderId !== socket.userId) {
          const cached = socket.blockedPeers.get(senderId);
          if (cached?.blocked === true) {
            continue;
          }
          if (!cached && this.coreUrl && this.internalToken) {
            const coreUrl = this.coreUrl;
            const internalToken = this.internalToken;
            const serialized = JSON.stringify(cleanPayload);
            isPeerBlocked(this.commandRedis, coreUrl, internalToken, socket.userId, senderId)
              .then((blocked) => {
                socket.blockedPeers.set(senderId, { blocked });
                if (!blocked && socket.readyState === 1) {
                  try {
                    socket.send(serialized);
                  } catch {
                    // Socket send error, ignore
                  }
                }
              })
              .catch(() => {
                if (socket.readyState === 1) {
                  try {
                    socket.send(serialized);
                  } catch {
                    // Ignore
                  }
                }
              });
            continue;
          }
        }
      }

      if (cleanPayload.type === 'message.new') {
        const msg = cleanPayload.payload?.message;
        const senderId = cleanPayload.payload?.senderId;
        if (msg?.fileKey && socket.userId && socket.userId !== senderId) {
          this.onMediaMessageDelivered?.({
            userId: socket.userId,
            fileKey: String(msg.fileKey),
            fileSize: Number(msg.fileSize || 0),
            mimeType: String(msg.mimeType || 'application/octet-stream'),
            conversationId: String(cleanPayload.payload?.conversationId || msg.conversationId || ''),
            messageId: String(msg.id || ''),
            createdAt: msg.createdAt ? new Date(msg.createdAt) : new Date(),
          });
        }
      }

      try {
        socket.send(JSON.stringify(cleanPayload));
      } catch {
        // Socket send error, ignore
      }
    }
  }

  public hasUserSubscriptionOnChannel(
    userId: string,
    channel: string,
    excludeSocket?: ExtendedWebSocket
  ): boolean {
    const sockets = this.channelSockets.get(channel);
    if (!sockets) return false;
    for (const s of sockets) {
      if (s !== excludeSocket && s.userId === userId) {
        return true;
      }
    }
    return false;
  }

  public async close(): Promise<void> {
    this.isClosing = true;
    try {
      if (typeof (this.subscriberRedis as any)?.quit === 'function') {
        await this.subscriberRedis.quit();
      }
    } catch {
      // Ignore
    }
    this.channelSockets.clear();
    this.socketChannels.clear();
    this.userSockets.clear();
  }
}
