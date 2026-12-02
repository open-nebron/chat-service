import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import http from 'node:http';
import crypto from 'node:crypto';
import type { AddressInfo } from 'node:net';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import { DEFAULT_EVERYONE_PERMISSIONS } from '@nebron/permissions';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';

describe('SPACES-4: Custom Emoji Resolution, Space Message Analytics, Privacy & Block Filter Regression', () => {
  let ctx: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: Redis;
  let mockServer: http.Server;

  const userAlice = crypto.randomUUID();
  const userBob = crypto.randomUUID();
  const spaceId = new Array(24).fill('c').join('');

  let tokenAlice: string;
  let tokenBob: string;

  let blockedPairs = new Set<string>();
  const spaceEmojis = [
    {
      id: 'emoji-1',
      spaceId,
      name: 'party_cat',
      imageKey: `spaces/${spaceId}/emojis/party_cat.png`,
      imageUrl: 'https://cdn.example.com/party_cat.png',
    },
  ];

  beforeAll(async () => {
    mockServer = http.createServer((req, res) => {
      const urlPath = req.url || '';

      if (urlPath === `/internal/spaces/${spaceId}/emojis`) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ emojis: spaceEmojis }));
        return;
      }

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

      if (req.method === 'POST' && urlPath.includes('/resolve-mentions')) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ matchedRoles: [], allMemberIds: [] }));
        return;
      }

      if (req.method === 'POST' && urlPath.endsWith('/users/resolve-usernames')) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({}));
        return;
      }

      if (urlPath.startsWith('/relationships/check')) {
        const parsedUrl = new URL(urlPath, 'http://127.0.0.1');
        const fromUserId = parsedUrl.searchParams.get('fromUserId') || '';
        const peerIds = (parsedUrl.searchParams.get('userIds') || '').split(',').filter(Boolean);
        const data: Record<string, { blocked: boolean }> = {};
        for (const p of peerIds) {
          const blocked =
            blockedPairs.has(`${fromUserId}:${p}`) || blockedPairs.has(`${p}:${fromUserId}`);
          data[p] = { blocked };
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ data }));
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
            isPrivate: uid === userBob,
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

    tokenAlice = await createTestToken(userAlice);
    tokenBob = await createTestToken(userBob);
  });

  beforeEach(async () => {
    blockedPairs = new Set();
    const keys = await redis.keys('space:emojis:*');
    const relKeys = await redis.keys('rel:*');
    const all = [...keys, ...relKeys];
    if (all.length > 0) await redis.del(...all);
  });

  afterAll(async () => {
    await app.close();
    await new Promise<void>((resolve) => mockServer.close(() => resolve()));
    await ctx.drop();
  });

  it('resolves known :custom_emoji: tokens on send and history fetch while leaving unknown tokens untouched', async () => {
    const chId = crypto.randomBytes(12).toString('hex');
    const prov = await app.inject({
      method: 'POST',
      url: '/internal/channels',
      headers: { 'x-internal-token': 'test-internal-token' },
      payload: { spaceId, channelId: chId, name: 'emoji-chat' },
    });
    const convId = prov.json().conversationId as string;

    const sendRes = await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenAlice}` },
      payload: { body: 'Hello :party_cat: and :nonexistent_emoji:!' },
    });
    expect(sendRes.statusCode).toBe(201);
    const msg = sendRes.json().data;
    expect(msg.body).toBe('Hello :party_cat: and :nonexistent_emoji:!');
    expect(msg.resolvedEmojis).toEqual([
      {
        token: ':party_cat:',
        name: 'party_cat',
        imageUrl: 'https://cdn.example.com/party_cat.png',
      },
    ]);

    const histRes = await app.inject({
      method: 'GET',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenBob}` },
    });
    expect(histRes.statusCode).toBe(200);
    expect(histRes.json().data[0].resolvedEmojis).toEqual([
      {
        token: ':party_cat:',
        name: 'party_cat',
        imageUrl: 'https://cdn.example.com/party_cat.png',
      },
    ]);

    // Check internal space message analytics aggregation
    const analyticsRes = await app.inject({
      method: 'GET',
      url: `/internal/analytics/spaces/${spaceId}/messages`,
      headers: { 'x-internal-token': 'test-internal-token' },
    });
    expect(analyticsRes.statusCode).toBe(200);
    expect(analyticsRes.json()).toMatchObject({
      totalMessages: 1,
      perChannel: [{ channelId: chId, count: 1, uniqueAuthors: 1 }],
    });
    expect(analyticsRes.json().hourlyCounts).toHaveLength(24);
  });

  it('respects private-user message visibility in shared channels and enforces two-way block filter', async () => {
    const chId = crypto.randomBytes(12).toString('hex');
    const prov = await app.inject({
      method: 'POST',
      url: '/internal/channels',
      headers: { 'x-internal-token': 'test-internal-token' },
      payload: { spaceId, channelId: chId, name: 'privacy-check' },
    });
    const convId = prov.json().conversationId as string;

    // Bob has isPrivate: true; Alice still sees his channel messages cleanly
    await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenAlice}` },
      payload: { body: 'From Alice' },
    });
    await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenBob}` },
      payload: { body: 'From Private Bob' },
    });

    const beforeBlock = await app.inject({
      method: 'GET',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenAlice}` },
    });
    expect(beforeBlock.json().data.map((m: any) => m.body)).toContain('From Private Bob');

    // Now Alice blocks Bob -> invalidate block cache & verify bidirectional hiding
    blockedPairs.add(`${userAlice}:${userBob}`);
    const relKeys = await redis.keys('rel:*');
    if (relKeys.length > 0) await redis.del(...relKeys);
    const aliceView = await app.inject({
      method: 'GET',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenAlice}` },
    });
    expect(aliceView.json().data.map((m: any) => m.body)).toEqual(['From Alice']);

    const bobView = await app.inject({
      method: 'GET',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenBob}` },
    });
    expect(bobView.json().data.map((m: any) => m.body)).toEqual(['From Private Bob']);
  });
});
