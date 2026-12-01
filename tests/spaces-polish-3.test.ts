import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import http from 'node:http';
import crypto from 'node:crypto';
import type { AddressInfo } from 'node:net';
import type { FastifyInstance } from 'fastify';
import { Redis } from 'ioredis';
import { DEFAULT_EVERYONE_PERMISSIONS } from '@nebron/permissions';
import { RedisStreamEventConsumer } from '../src/modules/events/consumer.js';
import { getWsUrl, openWebSocket, waitForMessage } from './ws/ws-helper.js';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';

describe('SPACES-3: Live Space Voice State WS Fanout & Cache Invalidation', () => {
  let ctx: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: Redis;
  let mockServer: http.Server;
  let baseHttpUrl: string;
  let baseWsUrl: string;
  let consumer: RedisStreamEventConsumer;
  let streamName: string;

  const userAlice = crypto.randomUUID();
  const userBob = crypto.randomUUID();
  const spaceId = new Array(24).fill('b').join('');

  let tokenAlice: string;

  beforeAll(async () => {
    mockServer = http.createServer((req, res) => {
      const urlPath = req.url || '';

      const cfgMatch = urlPath.match(/^\/internal\/spaces\/([^/]+)\/channels\/([^/?]+)$/);
      if (cfgMatch) {
        const chId = decodeURIComponent(cfgMatch[2]);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            id: chId,
            spaceId: decodeURIComponent(cfgMatch[1]),
            kind: 'text',
            slowModeSeconds: 0,
          })
        );
        return;
      }

      const permMatch = urlPath.match(/\/spaces\/([^/]+)\/channels\/([^/]+)\/permissions\/([^/?]+)/);
      if (permMatch) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            userId: decodeURIComponent(permMatch[3]),
            spaceId: permMatch[1],
            channelId: permMatch[2],
            isMember: true,
            permissions: DEFAULT_EVERYONE_PERMISSIONS.toString(),
          })
        );
        return;
      }

      if (urlPath.startsWith('/relationships/check')) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ data: {} }));
        return;
      }

      const userMatch = urlPath.match(/^\/users\/([^/?]+)$/);
      if (userMatch) {
        const uid = decodeURIComponent(userMatch[1]);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            userId: uid,
            username: `user_${uid.slice(0, 6)}`,
            name: `User ${uid.slice(0, 4)}`,
            avatarUrl: null,
            verified: false,
            privacy: { showOnlineStatus: 'everyone', showLastSeen: 'everyone', sendReadReceipts: true },
          })
        );
        return;
      }

      res.writeHead(404).end();
    });

    await new Promise<void>((resolve) => mockServer.listen(0, '127.0.0.1', resolve));
    const mockUrl = `http://127.0.0.1:${(mockServer.address() as AddressInfo).port}`;

    ctx = await setupTestKeyspace();
    const res = await createRealTestApp(ctx, {
      SPACES_URL: mockUrl,
      CORE_URL: mockUrl,
    });
    app = res.app;
    redis = res.redis;
    baseHttpUrl = await app.listen({ port: 0, host: '127.0.0.1' });
    baseWsUrl = baseHttpUrl.replace(/^http/, 'ws');

    tokenAlice = await createTestToken(userAlice);

    streamName = `test.voice.events.${crypto.randomUUID().slice(0, 8)}`;
    consumer = new RedisStreamEventConsumer({
      redisUrl: 'redis://127.0.0.1:6379',
      streamName,
      groupName: `chat-sp3-${crypto.randomUUID().slice(0, 6)}`,
      consumerName: 'test-consumer',
    });
    await consumer.start();
  });

  beforeEach(async () => {
    await redis.del(`space:voice_state:${spaceId}:ch-voice-1`);
  });

  afterAll(async () => {
    await consumer?.stop();
    await redis?.del(streamName).catch(() => undefined);
    await app?.close();
    await new Promise<void>((resolve) => mockServer.close(() => resolve()));
    await ctx?.drop();
  });

  it('consumes voice.spaces.participant_state_changed, invalidates cache, and fans out space.voice_state over WebSocket & signal channel', async () => {
    const chId = crypto.randomBytes(12).toString('hex');
    const provRes = await app.inject({
      method: 'POST',
      url: '/internal/channels',
      headers: { 'x-internal-token': 'test-internal-token' },
      payload: { spaceId, channelId: chId, name: 'general' },
    });
    expect(provRes.statusCode).toBe(201);
    const convId = provRes.json().conversationId as string;

    // Seed cached voice-state key that should be invalidated
    const voiceChannelId = 'ch-voice-1';
    const cacheKey = `space:voice_state:${spaceId}:${voiceChannelId}`;
    await redis.set(cacheKey, JSON.stringify({ count: 0, participants: [] }), 'EX', 30);

    // Subscribe separate Redis client to ws:signal:{userBob}
    const signalSub = new Redis('redis://127.0.0.1:6379');
    const signalMessages: any[] = [];
    signalSub.on('message', (_ch, raw) => {
      signalMessages.push(JSON.parse(raw));
    });
    await signalSub.subscribe(`ws:signal:${userBob}`);

    // Connect Alice WS & subscribe to a channel in spaceId (auto-subscribes ws:space:{spaceId})
    const ws = await openWebSocket(getWsUrl(app, tokenAlice));
    await waitForMessage(ws, (m) => m.type === 'ready', 4000);

    ws.send(
      JSON.stringify({
        type: 'channel.subscribe',
        payload: { conversationId: convId },
      })
    );
    await new Promise((r) => setTimeout(r, 150));

    // Publish valid voice.spaces.participant_state_changed event to stream
    const voicePayload = {
      spaceId,
      channelId: voiceChannelId,
      action: 'moved_afk',
      userId: userBob,
      muted: true,
      deafened: false,
      video: false,
      speaking: false,
      afkChannelId: 'ch-afk-99',
      at: new Date().toISOString(),
    };
    await redis.xadd(
      streamName,
      '*',
      'type',
      'voice.spaces.participant_state_changed',
      'payload',
      JSON.stringify(voicePayload)
    );

    const wsFrame = await waitForMessage(ws, (m) => m.type === 'space.voice_state', 5000);
    expect(wsFrame.payload).toMatchObject({
      spaceId,
      channelId: voiceChannelId,
      action: 'moved_afk',
      userId: userBob,
      muted: true,
      afkChannelId: 'ch-afk-99',
    });

    // Wait briefly for cache deletion and signal delivery
    await new Promise((r) => setTimeout(r, 100));
    expect(await redis.get(cacheKey)).toBeNull();
    expect(signalMessages.some((m) => m.type === 'space.voice_state' && m.payload.action === 'moved_afk')).toBe(
      true
    );

    await signalSub.quit();
    ws.close();
  });
});
