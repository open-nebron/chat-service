import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import crypto from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';
import { RedisStreamEventConsumer } from '../src/modules/events/consumer.js';

describe('DM Restrictions for Private Accounts (B2-3)', () => {
  let ctx: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: Redis;

  const userMe = crypto.randomUUID();
  const userPublic = crypto.randomUUID();
  const userPrivateStranger = crypto.randomUUID();
  const userPrivateFollowsMe = crypto.randomUUID();
  const userPrivateExisting = crypto.randomUUID();

  let tokenMe: string;
  let tokenPrivateExisting: string;
  const originalFetch = globalThis.fetch;

  beforeAll(async () => {
    ctx = await setupTestKeyspace();
    const built = await createRealTestApp(ctx);
    app = built.app;
    redis = built.redis;

    tokenMe = await createTestToken(userMe);
    tokenPrivateExisting = await createTestToken(userPrivateExisting);
  });

  beforeEach(async () => {
    const keys = await redis.keys('chat-perm:*');
    if (keys.length > 0) await redis.del(...keys);

    globalThis.fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes('/chat-permission')) {
        const denied =
          url.includes(`/users/${userPrivateStranger}/chat-permission`) ||
          url.includes(`/users/${userPrivateExisting}/chat-permission`);
        return new Response(
          JSON.stringify(
            denied
              ? { allowed: false, reason: 'private_account_no_mutual_follow' }
              : { allowed: true, reason: null }
          ),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      if (url.includes('/message-request-policy')) {
        return new Response(JSON.stringify({ messageRequestPolicy: 'everyone' }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      if (url.includes('/relationships/check')) {
        return new Response(JSON.stringify({ data: {} }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      return originalFetch(input, init);
    }) as typeof fetch;
  });

  afterAll(async () => {
    globalThis.fetch = originalFetch;
    await app.close();
    await ctx.drop();
  });

  it('allows creating conversation with public user', async () => {
    const res = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenMe}` },
      payload: { peerUserId: userPublic },
    });
    expect(res.statusCode).toBe(200);
  });

  it('rejects creating conversation with private user (no mutual follow, no history) -> 403 dm_not_allowed', async () => {
    const res = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenMe}` },
      payload: { peerUserId: userPrivateStranger },
    });
    expect(res.statusCode).toBe(403);
    const body = res.json();
    expect(body.error.code).toBe('dm_not_allowed');
    expect(body.error.reason).toBe('private_account_no_mutual_follow');
  });

  it('allows creating conversation with private user who follows requester', async () => {
    const res = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenMe}` },
      payload: { peerUserId: userPrivateFollowsMe },
    });
    expect(res.statusCode).toBe(200);
  });

  it('allows conversation with private user when an existing conversation already exists', async () => {
    const first = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenPrivateExisting}` },
      payload: { peerUserId: userMe },
    });
    expect(first.statusCode).toBe(200);

    // Now userMe calls POST /conversations with userPrivateExisting (who is now private/denied)
    const res = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenMe}` },
      payload: { peerUserId: userPrivateExisting },
    });
    expect(res.statusCode).toBe(200);
  });

  it('rejects creating conversation with self -> 400', async () => {
    const res = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenMe}` },
      payload: { peerUserId: userMe },
    });
    expect(res.statusCode).toBe(400);
  });

  it('rejects second attempt within cache TTL without calling core-backend again', async () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch');
    const first = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenMe}` },
      payload: { peerUserId: userPrivateStranger },
    });
    expect(first.statusCode).toBe(403);
    const permCalls1 = fetchSpy.mock.calls.filter(([u]) => String(u).includes('/chat-permission'));
    expect(permCalls1).toHaveLength(1);

    fetchSpy.mockClear();
    const second = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenMe}` },
      payload: { peerUserId: userPrivateStranger },
    });
    expect(second.statusCode).toBe(403);
    const permCalls2 = fetchSpy.mock.calls.filter(([u]) => String(u).includes('/chat-permission'));
    expect(permCalls2).toHaveLength(0);
  });

  it('invalidates chat-perm cache on core.user.privacy_changed event', async () => {
    await redis.set(
      `chat-perm:${userMe}:${userPrivateStranger}`,
      JSON.stringify({ allowed: false, reason: 'private_account_no_mutual_follow' }),
      'EX',
      300
    );

    const consumer = new RedisStreamEventConsumer({
      redisUrl: 'redis://127.0.0.1:6379',
      streamName: `test.events.${ctx.keyspace}`,
      groupName: `test-group-${ctx.keyspace}`,
    });
    (consumer as unknown as { redis: Redis }).redis = redis;

    await (consumer as unknown as { processMessage: (id: string, fields: string[]) => Promise<void> }).processMessage(
      '1700000000000-1',
      [
        'type',
        'core.user.privacy_changed',
        'payload',
        JSON.stringify({
          userId: userPrivateStranger,
          isPrivate: false,
          at: new Date().toISOString(),
        }),
      ]
    );

    const cached = await redis.get(`chat-perm:${userMe}:${userPrivateStranger}`);
    expect(cached).toBeNull();
  });
});
