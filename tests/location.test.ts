import { describe, it, expect, beforeAll, afterAll, beforeEach, afterEach, vi } from 'vitest';
import type { FastifyInstance } from 'fastify';
import { Redis } from 'ioredis';
import { RedisStreamEventConsumer } from '../src/modules/events/consumer.js';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';

describe('Location Messages & Live WS Relay (V6-5)', () => {
  let context: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: Redis;
  let subRedis: Redis;

  const userA = '11111111-1111-4111-8111-111111111111';
  const userB = '22222222-2222-4222-8222-222222222222';
  const outsider = '33333333-3333-4333-8333-333333333333';

  beforeAll(async () => {
    context = await setupTestKeyspace();
    const res = await createRealTestApp(context);
    app = res.app;
    redis = res.redis;
    subRedis = new Redis('redis://127.0.0.1:6379');
  });

  afterAll(async () => {
    await subRedis.quit();
    await app.close();
    await context.drop();
  });

  beforeEach(async () => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    for (const pattern of ['rel:*', 'space:perm:*', 'fastify-rate-limit*']) {
      const keys = await redis.keys(pattern);
      if (keys.length > 0) await redis.del(...keys);
    }
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  function stubCoreAllowed() {
    vi.stubGlobal('fetch', async (input: string | URL) => {
      const urlStr = String(input);
      if (urlStr.includes('/relationships/check')) {
        const parsed = new URL(urlStr);
        const userIds = (parsed.searchParams.get('userIds') || '').split(',').filter(Boolean);
        const data: Record<string, { blocked: boolean }> = {};
        for (const uid of userIds) data[uid] = { blocked: false };
        return new Response(JSON.stringify({ data }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      return new Response('{}', { status: 404 });
    });
  }

  async function createDm(): Promise<string> {
    stubCoreAllowed();
    const conv = await app.repos.conversations.createDirect(userA, userB);
    return conv.id;
  }

  it('1. Checks conversation membership cleanly via /internal/conversations/:id/check-member', async () => {
    const convId = await createDm();
    const internalToken = app.config.INTERNAL_TOKEN;

    const okRes = await app.inject({
      method: 'POST',
      url: `/internal/conversations/${convId}/check-member`,
      headers: { 'x-internal-token': internalToken },
      payload: { userId: userB },
    });
    expect(okRes.statusCode).toBe(200);
    expect(okRes.json()).toEqual({ isMember: true, canSend: true });

    const outRes = await app.inject({
      method: 'POST',
      url: `/internal/conversations/${convId}/check-member`,
      headers: { 'x-internal-token': internalToken },
      payload: { userId: outsider },
    });
    expect(outRes.statusCode).toBe(200);
    expect(outRes.json()).toEqual({ isMember: false, canSend: false });
  });

  it('2. Inserts location_static and location_live messages, updates previews, and broadcasts message.new', async () => {
    const convId = await createDm();
    const internalToken = app.config.INTERNAL_TOKEN;
    const wsEvents: any[] = [];

    await subRedis.subscribe(`ws:conv:${convId}`);
    subRedis.on('message', (_ch, msg) => {
      wsEvents.push(JSON.parse(msg));
    });

    const staticRes = await app.inject({
      method: 'POST',
      url: `/internal/conversations/${convId}/location-message`,
      headers: { 'x-internal-token': internalToken },
      payload: {
        senderId: userA,
        kind: 'location_static',
        body: JSON.stringify({ shareId: 'share-static-1' }),
      },
    });
    expect(staticRes.statusCode).toBe(201);
    const msgStatic = staticRes.json().data;
    expect(msgStatic.kind).toBe('location_static');

    const liveRes = await app.inject({
      method: 'POST',
      url: `/internal/conversations/${convId}/location-message`,
      headers: { 'x-internal-token': internalToken },
      payload: {
        senderId: userA,
        kind: 'location_live',
        body: JSON.stringify({ shareId: 'share-live-1' }),
      },
    });
    expect(liveRes.statusCode).toBe(201);
    expect(liveRes.json().data.kind).toBe('location_live');

    await new Promise((r) => setTimeout(r, 80));
    expect(wsEvents.some((e) => e.type === 'message.new' && e.payload.message.kind === 'location_live')).toBe(
      true
    );

    // Location messages reject translation cleanly
    const tokenB = await createTestToken(userB);
    const trRes = await app.inject({
      method: 'POST',
      url: `/messages/${msgStatic.id}/translate`,
      headers: { Authorization: `Bearer ${tokenB}` },
    });
    expect(trRes.statusCode).toBe(400);

    await subRedis.unsubscribe(`ws:conv:${convId}`);
  });

  it('3. Relays core.location.live_updated and core.location.live_stopped stream events to ws:conv', async () => {
    const convId = '44444444-4444-4444-8444-444444444444';
    const received: any[] = [];
    await subRedis.subscribe(`ws:conv:${convId}`);
    subRedis.on('message', (_ch, msg) => {
      received.push(JSON.parse(msg));
    });

    const consumer = new RedisStreamEventConsumer({
      redisUrl: 'redis://127.0.0.1:6379',
      repos: app.repos,
    });
    (consumer as any).redis = redis;

    await (consumer as any).processMessage('1-0', [
      'type',
      'core.location.live_updated',
      'payload',
      JSON.stringify({
        shareId: 'live-123',
        conversationId: convId,
        ownerId: userA,
        lat: 37.775,
        lng: -122.419,
        accuracy: 15,
        updatedAt: '2026-12-02T15:00:00.000Z',
        liveUntil: '2026-12-02T15:15:00.000Z',
      }),
    ]);

    await (consumer as any).processMessage('2-0', [
      'type',
      'core.location.live_stopped',
      'payload',
      JSON.stringify({
        shareId: 'live-123',
        conversationId: convId,
        ownerId: userA,
        revokedAt: '2026-12-02T15:05:00.000Z',
      }),
    ]);

    await new Promise((r) => setTimeout(r, 80));
    expect(
      received.some(
        (e) =>
          e.type === 'location.live_update' &&
          e.payload.shareId === 'live-123' &&
          e.payload.lat === 37.775 &&
          e.payload.revoked === false
      )
    ).toBe(true);
    expect(
      received.some(
        (e) =>
          e.type === 'location.live_update' &&
          e.payload.shareId === 'live-123' &&
          e.payload.revoked === true
      )
    ).toBe(true);

    await subRedis.unsubscribe(`ws:conv:${convId}`);
  });
});
