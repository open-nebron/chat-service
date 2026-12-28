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
import { parseMentions, extractMentionTokens } from '../src/lib/mention-parser.js';

describe('DM Mentions (B1-3)', () => {
  let ctx: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: Redis;

  const userAlice = crypto.randomUUID();
  const userBob = crypto.randomUUID();
  const userCharlie = crypto.randomUUID();
  const userBlocked = crypto.randomUUID();

  let tokenAlice: string;
  let tokenBob: string;
  let tokenCharlie: string;

  const usernameToId: Record<string, string> = {
    alice: userAlice,
    bob_dev: userBob,
    charlie: userCharlie,
    blocked_user: userBlocked,
  };

  const originalFetch = globalThis.fetch;

  beforeAll(async () => {
    ctx = await setupTestKeyspace();
    const built = await createRealTestApp(ctx);
    app = built.app;
    redis = built.redis;

    tokenAlice = await createTestToken(userAlice);
    tokenBob = await createTestToken(userBob);
    tokenCharlie = await createTestToken(userCharlie);

    // Seed profile caches so getCachedUserProfile resolves cleanly
    await redis.set(
      `profile:${userAlice}`,
      JSON.stringify({ userId: userAlice, username: 'alice', name: 'Alice', avatarUrl: null, verified: true }),
      'EX',
      3600
    );
    await redis.set(
      `profile:${userBob}`,
      JSON.stringify({ userId: userBob, username: 'bob_dev', name: 'Bob', avatarUrl: null, verified: false }),
      'EX',
      3600
    );
    await redis.set(
      `profile:${userCharlie}`,
      JSON.stringify({ userId: userCharlie, username: 'charlie', name: 'Charlie', avatarUrl: null, verified: false }),
      'EX',
      3600
    );
    await redis.set(
      `profile:${userBlocked}`,
      JSON.stringify({ userId: userBlocked, username: 'blocked_user', name: 'Blocked', avatarUrl: null, verified: false }),
      'EX',
      3600
    );
  });

  beforeEach(async () => {
    // Clear mention caches between tests
    const keys = await redis.keys('mention_cache:*');
    if (keys.length > 0) await redis.del(...keys);

    // Default fetch mock for core-backend calls
    globalThis.fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.endsWith('/users/resolve-usernames')) {
        const body = JSON.parse(String(init?.body || '{}')) as { usernames: string[] };
        const result: Record<string, string | null> = {};
        for (const u of body.usernames || []) {
          const lower = u.toLowerCase();
          result[lower] = usernameToId[lower] ?? null;
        }
        return new Response(JSON.stringify(result), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      if (url.includes('/relationships/check')) {
        const isBlocked = url.includes(userBlocked);
        return new Response(
          JSON.stringify({
            data: {
              [userBlocked]: { blocked: isBlocked },
            },
          }),
          {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          }
        );
      }
      if (url.includes('/message-request-policy')) {
        return new Response(JSON.stringify({ messageRequestPolicy: 'everyone' }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      if (url.includes('/ban-status')) {
        return new Response(JSON.stringify({ isBanned: false }), {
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

  describe('Parser', () => {
    it('parses simple @username correctly', async () => {
      const res = await parseMentions('Hey @alice how are you?', {
        redis,
        coreUrl: 'http://127.0.0.1:4002',
        internalToken: 'test-internal-token',
      });
      expect(res.userIds).toEqual([userAlice]);
      expect(res.cleanedBody).toBe('Hey @alice how are you?');
    });

    it('parses multiple mentions in one message', async () => {
      const res = await parseMentions('Hello @alice and @bob_dev!', {
        redis,
        coreUrl: 'http://127.0.0.1:4002',
        internalToken: 'test-internal-token',
      });
      expect(res.userIds).toEqual([userAlice, userBob]);
    });

    it('deduplicates repeated mentions', async () => {
      const res = await parseMentions('@alice @Alice @alice', {
        redis,
        coreUrl: 'http://127.0.0.1:4002',
        internalToken: 'test-internal-token',
      });
      expect(res.userIds).toEqual([userAlice]);
    });

    it('ignores invalid mentions (@123, @ab, @, @some-very-long-username-here)', () => {
      const tokens = extractMentionTokens(
        'Test @123 @ab @ @some-very-long-username-here @this_username_is_definitely_too_long @alice'
      );
      expect(tokens).toEqual(['alice']);
    });

    it('resolves mixed-case @Alice case-insensitively', async () => {
      const res = await parseMentions('Ping @AlIcE', {
        redis,
        coreUrl: 'http://127.0.0.1:4002',
        internalToken: 'test-internal-token',
      });
      expect(res.userIds).toEqual([userAlice]);
    });

    it('silently skips non-existent usernames', async () => {
      const res = await parseMentions('Hello @ghost_user and @alice', {
        redis,
        coreUrl: 'http://127.0.0.1:4002',
        internalToken: 'test-internal-token',
      });
      expect(res.userIds).toEqual([userAlice]);
    });

    it('uses Redis cache hit to avoid batch resolve call', async () => {
      await redis.set('mention_cache:alice', userAlice, 'EX', 300);
      const fetchSpy = vi.spyOn(globalThis, 'fetch');
      const res = await parseMentions('Cached @alice ping', {
        redis,
        coreUrl: 'http://127.0.0.1:4002',
        internalToken: 'test-internal-token',
      });
      expect(res.userIds).toEqual([userAlice]);
      expect(fetchSpy).not.toHaveBeenCalled();
    });

    it('batch resolves multiple unknown usernames in one call', async () => {
      const fetchSpy = vi.spyOn(globalThis, 'fetch');
      const res = await parseMentions('Hi @alice @bob_dev @charlie', {
        redis,
        coreUrl: 'http://127.0.0.1:4002',
        internalToken: 'test-internal-token',
      });
      expect(res.userIds).toEqual([userAlice, userBob, userCharlie]);
      expect(fetchSpy).toHaveBeenCalledTimes(1);
    });
  });

  describe('Storage & GET /users/me/mentions', () => {
    let groupConvId: string;

    beforeAll(async () => {
      // Create a group with Alice, Bob, Charlie, and Blocked
      const createRes = await app.inject({
        method: 'POST',
        url: '/conversations/group',
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: {
          name: 'Mention Squad',
          memberIds: [userBob, userCharlie, userBlocked],
        },
      });
      expect(createRes.statusCode).toBe(201);
      groupConvId = createRes.json().data.id;
    });

    it('stores mentions array and creates mentions_by_user rows; empty array when none', async () => {
      const withMention = await app.inject({
        method: 'POST',
        url: `/conversations/${groupConvId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: { body: 'Hey @alice check this out' },
      });
      expect(withMention.statusCode).toBe(201);
      expect(withMention.json().data.mentions).toEqual([userAlice]);

      const noMention = await app.inject({
        method: 'POST',
        url: `/conversations/${groupConvId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: { body: 'Plain message without mentions' },
      });
      expect(noMention.statusCode).toBe(201);
      expect(noMention.json().data.mentions).toEqual([]);
    });

    it('returns mentions in DESC order and paginates with limit & before', async () => {
      // Bob mentions Charlie twice
      const m1 = await app.inject({
        method: 'POST',
        url: `/conversations/${groupConvId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: { body: 'First @charlie' },
      });
      const m2 = await app.inject({
        method: 'POST',
        url: `/conversations/${groupConvId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: { body: 'Second @charlie' },
      });
      expect(m1.statusCode).toBe(201);
      expect(m2.statusCode).toBe(201);

      const spaces = await app.inject({
        method: 'GET',
        url: '/users/me/mentions?limit=1',
        headers: { authorization: `Bearer ${tokenCharlie}` },
      });
      expect(spaces.json().data).toEqual([]);
      const page1 = await app.inject({
        method: 'GET',
        url: '/users/me/mentions?scope=all&limit=1',
        headers: { authorization: `Bearer ${tokenCharlie}` },
      });
      expect(page1.statusCode).toBe(200);
      const p1Body = page1.json();
      expect(p1Body.data).toHaveLength(1);
      expect(p1Body.data[0].body).toBe('Second @charlie');
      expect(p1Body.data[0].sender.username).toBe('bob_dev');
      expect(p1Body.data[0].conversationPreview.name).toBe('Mention Squad');
      expect(p1Body.hasMore).toBe(true);

      const page2 = await app.inject({
        method: 'GET',
        url: `/users/me/mentions?scope=all&limit=1&before=${encodeURIComponent(p1Body.data[0].createdAt)}`,
        headers: { authorization: `Bearer ${tokenCharlie}` },
      });
      expect(page2.statusCode).toBe(200);
      const p2Body = page2.json();
      expect(p2Body.data).toHaveLength(1);
      expect(p2Body.data[0].body).toBe('First @charlie');
    });

    it('removes mention rows when message is soft-deleted', async () => {
      const sent = await app.inject({
        method: 'POST',
        url: `/conversations/${groupConvId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: { body: 'Temporary @alice mention' },
      });
      const msgId = sent.json().data.id;

      const del = await app.inject({
        method: 'DELETE',
        url: `/conversations/${groupConvId}/messages/${msgId}`,
        headers: { authorization: `Bearer ${tokenBob}` },
      });
      expect(del.statusCode).toBe(204);

      const mentionsRes = await app.inject({
        method: 'GET',
        url: '/users/me/mentions?limit=20',
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      const ids = mentionsRes.json().data.map((m: { messageId: string }) => m.messageId);
      expect(ids).not.toContain(msgId);
    });

    it('excludes mentions from blocked senders', async () => {
      const tokenBlocked = await createTestToken(userBlocked);
      const sent = await app.inject({
        method: 'POST',
        url: `/conversations/${groupConvId}/messages`,
        headers: { authorization: `Bearer ${tokenBlocked}` },
        payload: { body: 'Blocked sender mentioning @alice' },
      });
      expect(sent.statusCode).toBe(201);
      const msgId = sent.json().data.id;

      await redis.set(`rel:${userAlice}:${userBlocked}`, JSON.stringify({ blocked: true }), 'EX', 3600);

      const mentionsRes = await app.inject({
        method: 'GET',
        url: '/users/me/mentions?limit=20',
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      const ids = mentionsRes.json().data.map((m: { messageId: string }) => m.messageId);
      expect(ids).not.toContain(msgId);
    });

    it('excludes mentions from conversations user is no longer a member of', async () => {
      // Remove Charlie from group
      const rem = await app.inject({
        method: 'DELETE',
        url: `/conversations/${groupConvId}/members/${userCharlie}`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(rem.statusCode).toBe(204);

      const mentionsRes = await app.inject({
        method: 'GET',
        url: '/users/me/mentions?limit=20',
        headers: { authorization: `Bearer ${tokenCharlie}` },
      });
      expect(mentionsRes.statusCode).toBe(200);
      expect(mentionsRes.json().data).toEqual([]);
    });
  });
});
