import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import http from 'node:http';
import crypto from 'node:crypto';
import type { AddressInfo } from 'node:net';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import { PermissionBits, DEFAULT_EVERYONE_PERMISSIONS } from '@nebron/permissions';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';

describe('SPACES-1: Block filter, Unread, Mentions, Pinning, System Messages', () => {
  let ctx: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: Redis;
  let mockServer: http.Server;
  let mockUrl: string;

  const userAlice = crypto.randomUUID();
  const userBob = crypto.randomUUID();
  const userMod = crypto.randomUUID();
  const userEveryone = crypto.randomUUID();
  const spaceId = new Array(24).fill('a').join('');
  const channel1Id = new Array(24).fill('b').join('');
  const channel2Id = new Array(24).fill('c').join('');
  const modRoleId = new Array(24).fill('d').join('');

  let tokenAlice: string;
  let tokenBob: string;
  let tokenMod: string;
  let tokenEveryone: string;

  let blockedPairs = new Set<string>();
  const roleUsers: Record<string, string[]> = {
    moderators: [userMod],
  };

  const usernameToId: Record<string, string> = {
    alice_s: userAlice,
    bob_s: userBob,
    mod_s: userMod,
  };

  beforeAll(async () => {
    const permsMap = new Map<string, { isMember: boolean; permissions: bigint }>([
      [userAlice, { isMember: true, permissions: DEFAULT_EVERYONE_PERMISSIONS }],
      [userBob, { isMember: true, permissions: DEFAULT_EVERYONE_PERMISSIONS }],
      [
        userMod,
        {
          isMember: true,
          permissions: DEFAULT_EVERYONE_PERMISSIONS | PermissionBits.MANAGE_MESSAGES,
        },
      ],
      [
        userEveryone,
        {
          isMember: true,
          permissions:
            DEFAULT_EVERYONE_PERMISSIONS | PermissionBits.MENTION_EVERYONE,
        },
      ],
    ]);

    mockServer = http.createServer((req, res) => {
      const urlPath = req.url || '';
      // spaces-service channel permission check
      const permMatch = urlPath.match(/\/spaces\/([^/]+)\/channels\/([^/]+)\/permissions\/([^/?]+)/);
      if (permMatch) {
        const uid = decodeURIComponent(permMatch[3]);
        const entry = permsMap.get(uid) || { isMember: false, permissions: 0n };
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            userId: uid,
            spaceId: permMatch[1],
            channelId: permMatch[2],
            isMember: entry.isMember,
            permissions: entry.permissions.toString(),
          })
        );
        return;
      }

      // spaces-service internal resolve-mentions
      if (req.method === 'POST' && urlPath.includes('/resolve-mentions')) {
        let raw = '';
        req.on('data', (c) => (raw += c));
        req.on('end', () => {
          const parsed = JSON.parse(raw || '{}') as { body: string; includeEveryone?: boolean };
          const matchedRoles: Array<{ id: string; name: string; userIds: string[] }> = [];
          if (/@moderators\b/i.test(parsed.body)) {
            matchedRoles.push({ id: modRoleId, name: 'moderators', userIds: roleUsers.moderators });
          }
          const allMemberIds = parsed.includeEveryone
            ? [userAlice, userBob, userMod, userEveryone]
            : [];
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ matchedRoles, allMemberIds }));
        });
        return;
      }

      // spaces-service internal mute check
      if (req.method === 'GET' && urlPath.includes('/mutes/')) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ muted: false, spaceMuted: false, channelMuted: false }));
        return;
      }

      // core-backend username resolution
      if (req.method === 'POST' && urlPath.endsWith('/users/resolve-usernames')) {
        let raw = '';
        req.on('data', (c) => (raw += c));
        req.on('end', () => {
          const parsed = JSON.parse(raw || '{}') as { usernames: string[] };
          const out: Record<string, string | null> = {};
          for (const u of parsed.usernames || []) {
            out[u.toLowerCase()] = usernameToId[u.toLowerCase()] ?? null;
          }
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(out));
        });
        return;
      }

      // core-backend relationships/check (symmetric block map)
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

      // core-backend user profile
      const userMatch = urlPath.match(/^\/users\/([^/?]+)$/);
      if (userMatch) {
        const uid = decodeURIComponent(userMatch[1]);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            userId: uid,
            username: uid.slice(0, 8),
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
    const port = (mockServer.address() as AddressInfo).port;
    mockUrl = `http://127.0.0.1:${port}`;

    ctx = await setupTestKeyspace();
    const res = await createRealTestApp(ctx, {
      SPACES_URL: mockUrl,
      CORE_URL: mockUrl,
    });
    app = res.app;
    redis = res.redis;

    tokenAlice = await createTestToken(userAlice);
    tokenBob = await createTestToken(userBob);
    tokenMod = await createTestToken(userMod);
    tokenEveryone = await createTestToken(userEveryone);
  });

  beforeEach(async () => {
    blockedPairs = new Set();
    const relKeys = await redis.keys('rel:*');
    if (relKeys.length > 0) await redis.del(...relKeys);
    const mentionKeys = await redis.keys('mention_cache:*');
    if (mentionKeys.length > 0) await redis.del(...mentionKeys);
    const muteKeys = await redis.keys('space:mute:check:*');
    if (muteKeys.length > 0) await redis.del(...muteKeys);
    vi.restoreAllMocks();
  });

  afterAll(async () => {
    await app.close();
    await new Promise<void>((resolve) => mockServer.close(() => resolve()));
    await ctx.drop();
  });

  async function provisionChannel(chId: string, name: string): Promise<string> {
    const r = await app.inject({
      method: 'POST',
      url: '/internal/channels',
      headers: { 'x-internal-token': 'test-internal-token' },
      payload: { spaceId, channelId: chId, name },
    });
    return r.json().conversationId as string;
  }

  describe('Block filter in space channels (B2)', () => {
    it('hides messages in both directions between blocked users in GET /messages, GET /:messageId, and GET /pinned', async () => {
      const convId = await provisionChannel(new Array(24).fill('1').join(''), 'block-ch');

      const aMsg = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Message from Alice' },
      });
      const aMsgId = aMsg.json().data.id as string;

      const bMsg = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: { body: 'Message from Bob' },
      });
      const bMsgId = bMsg.json().data.id as string;

      const modMsg = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenMod}` },
        payload: { body: 'Message from Mod' },
      });
      const modMsgId = modMsg.json().data.id as string;

      // Pin Bob's and Mod's messages
      await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${bMsgId}/pin`,
        headers: { authorization: `Bearer ${tokenMod}` },
      });
      await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${modMsgId}/pin`,
        headers: { authorization: `Bearer ${tokenMod}` },
      });

      // Alice blocks Bob
      blockedPairs.add(`${userAlice}:${userBob}`);

      // Alice sees Mod & system pin messages, NOT Bob
      const listAlice = await app.inject({
        method: 'GET',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(listAlice.statusCode).toBe(200);
      const bodiesAlice = listAlice.json().data.map((m: any) => m.body);
      expect(bodiesAlice).toContain('Message from Alice');
      expect(bodiesAlice).toContain('Message from Mod');
      expect(bodiesAlice).not.toContain('Message from Bob');

      // Single message fetch by Alice for Bob's message -> 404
      const singleAlice = await app.inject({
        method: 'GET',
        url: `/conversations/${convId}/messages/${bMsgId}`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(singleAlice.statusCode).toBe(404);

      // Pinned list for Alice hides Bob's pinned message
      const pinnedAlice = await app.inject({
        method: 'GET',
        url: `/conversations/${convId}/messages/pinned`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(pinnedAlice.statusCode).toBe(200);
      expect(pinnedAlice.json().data.map((m: any) => m.id)).toEqual([modMsgId]);

      // Symmetric direction: Bob ALSO does not see Alice's messages
      const listBob = await app.inject({
        method: 'GET',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
      });
      expect(listBob.statusCode).toBe(200);
      expect(listBob.json().data.map((m: any) => m.id)).not.toContain(aMsgId);
      expect(listBob.json().data.map((m: any) => m.id)).toContain(modMsgId);
    });
  });

  describe('Per-channel unread tracking (5 tests)', () => {
    it('tracks per-channel unread counts, clears on open, sets hasMention & spaceHasMention', async () => {
      const conv1 = await provisionChannel(channel1Id, 'general');
      const conv2 = await provisionChannel(channel2Id, 'random');

      // Bob opens both channels initially
      await app.inject({
        method: 'GET',
        url: `/conversations/${conv1}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
      });
      await app.inject({
        method: 'GET',
        url: `/conversations/${conv2}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
      });

      // 1. Alice sends 2 messages in channel 1 (1 mentioning @bob_s)
      await app.inject({
        method: 'POST',
        url: `/conversations/${conv1}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'First unread' },
      });
      await app.inject({
        method: 'POST',
        url: `/conversations/${conv1}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Ping @bob_s' },
      });

      // 2. Mod sends 1 message in channel 2 (no mention)
      await app.inject({
        method: 'POST',
        url: `/conversations/${conv2}/messages`,
        headers: { authorization: `Bearer ${tokenMod}` },
        payload: { body: 'In ch2' },
      });

      // Check unread summary for Bob
      const unread1 = await app.inject({
        method: 'GET',
        url: `/internal/spaces/unread?userId=${encodeURIComponent(userBob)}&spaceId=${encodeURIComponent(spaceId)}`,
        headers: { 'x-internal-token': 'test-internal-token' },
      });
      expect(unread1.statusCode).toBe(200);
      const uBody1 = unread1.json();
      expect(uBody1.spaceHasMention).toBe(true);
      const c1State = uBody1.channels.find((c: any) => c.channelId === conv1);
      const c2State = uBody1.channels.find((c: any) => c.channelId === conv2);
      expect(c1State.unreadCount).toBe(2);
      expect(c1State.hasMention).toBe(true);
      expect(c1State.lastMessageAt).toBeTruthy();
      expect(c2State.unreadCount).toBe(1);
      expect(c2State.hasMention).toBe(false);

      // Auth guard on /internal/spaces/unread
      const unauth = await app.inject({
        method: 'GET',
        url: `/internal/spaces/unread?userId=${userBob}&spaceId=${spaceId}`,
      });
      expect(unauth.statusCode).toBe(403);

      // Bob opens channel 1 -> clears ch1 unread & mention, leaves ch2 intact
      await app.inject({
        method: 'GET',
        url: `/conversations/${conv1}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
      });

      const unread2 = await app.inject({
        method: 'GET',
        url: `/internal/spaces/unread?userId=${encodeURIComponent(userBob)}&spaceId=${encodeURIComponent(spaceId)}`,
        headers: { 'x-internal-token': 'test-internal-token' },
      });
      const uBody2 = unread2.json();
      expect(uBody2.spaceHasMention).toBe(false);
      expect(uBody2.channels.find((c: any) => c.channelId === conv1).unreadCount).toBe(0);
      expect(uBody2.channels.find((c: any) => c.channelId === conv2).unreadCount).toBe(1);
    });
  });

  describe('Channel mentions: @username, @role, @everyone + space.mention (3 tests)', () => {
    it('resolves @username, @moderators role, and gates @everyone by MENTION_EVERYONE', async () => {
      const convId = await provisionChannel(new Array(24).fill('2').join(''), 'mentions-ch');

      // Collect WS frames published to ws:user:{userMod}
      const subRedis = redis.duplicate();
      const receivedMod: any[] = [];
      await subRedis.subscribe(`ws:user:${userMod}`);
      subRedis.on('message', (_ch, msg) => {
        receivedMod.push(JSON.parse(msg));
      });

      // 1. @username + @moderators role mention
      const r1 = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Hey @bob_s and @moderators check this!' },
      });
      expect(r1.statusCode).toBe(201);
      expect(r1.json().data.mentions).toContain(userBob);
      expect(r1.json().data.mentions).toContain(userMod);

      await new Promise((r) => setTimeout(r, 150));
      const spaceMentionFrame = receivedMod.find((f) => f.type === 'space.mention');
      expect(spaceMentionFrame).toBeDefined();
      expect(spaceMentionFrame.payload.spaceId).toBe(spaceId);
      expect(spaceMentionFrame.payload.senderId).toBe(userAlice);
      expect(spaceMentionFrame.payload.messagePreview).toContain('@moderators');

      // 2. @everyone WITHOUT MENTION_EVERYONE -> only resolves explicit @username, not everyone
      const rNoPerm = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: '@everyone meeting now!' },
      });
      expect(rNoPerm.statusCode).toBe(201);
      expect(rNoPerm.json().data.mentions).toEqual([]);

      // 3. @everyone WITH MENTION_EVERYONE -> resolves all space members
      const rWithPerm = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenEveryone}` },
        payload: { body: '@everyone announcement!' },
      });
      expect(rWithPerm.statusCode).toBe(201);
      expect(rWithPerm.json().data.mentions).toEqual(
        expect.arrayContaining([userAlice, userBob, userMod])
      );

      await subRedis.quit();
    });
  });

  describe('Message pinning in channels (5 tests) & System messages (2 tests)', () => {
    it('enforces MANAGE_MESSAGES, pins/unpins multiple messages DESC with pagination, and writes pin_added system message', async () => {
      const convId = await provisionChannel(new Array(24).fill('3').join(''), 'pins-ch');

      const m1 = (
        await app.inject({
          method: 'POST',
          url: `/conversations/${convId}/messages`,
          headers: { authorization: `Bearer ${tokenAlice}` },
          payload: { body: 'First pin candidate' },
        })
      ).json().data.id as string;

      const m2 = (
        await app.inject({
          method: 'POST',
          url: `/conversations/${convId}/messages`,
          headers: { authorization: `Bearer ${tokenAlice}` },
          payload: { body: 'Second pin candidate' },
        })
      ).json().data.id as string;

      // Pin without MANAGE_MESSAGES -> 403
      const forbiddenPin = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${m1}/pin`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(forbiddenPin.statusCode).toBe(403);

      // Pin first message with MANAGE_MESSAGES -> 204
      const pin1 = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${m1}/pin`,
        headers: { authorization: `Bearer ${tokenMod}` },
      });
      expect(pin1.statusCode).toBe(204);

      await new Promise((r) => setTimeout(r, 25));

      // Pin second message -> 204
      const pin2 = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${m2}/pin`,
        headers: { authorization: `Bearer ${tokenMod}` },
      });
      expect(pin2.statusCode).toBe(204);

      // Pinned list returns DESC by pinnedAt & paginates
      const page1 = (
        await app.inject({
          method: 'GET',
          url: `/conversations/${convId}/messages/pinned?limit=1`,
          headers: { authorization: `Bearer ${tokenAlice}` },
        })
      ).json();
      expect(page1.data).toHaveLength(1);
      expect(page1.data[0].id).toBe(m2);
      expect(page1.hasMore).toBe(true);
      expect(page1.nextCursor).toBeTruthy();

      const page2 = (
        await app.inject({
          method: 'GET',
          url: `/conversations/${convId}/messages/pinned?limit=1&before=${encodeURIComponent(page1.nextCursor)}`,
          headers: { authorization: `Bearer ${tokenAlice}` },
        })
      ).json();
      expect(page2.data).toHaveLength(1);
      expect(page2.data[0].id).toBe(m1);

      // Verify pin_added system message was inserted with kind='system' and senderId=null
      const history = (
        await app.inject({
          method: 'GET',
          url: `/conversations/${convId}/messages`,
          headers: { authorization: `Bearer ${tokenAlice}` },
        })
      ).json();
      const sysPin = history.data.find((m: any) => m.kind === 'system');
      expect(sysPin).toBeDefined();
      expect(sysPin.senderId).toBeNull();
      expect(JSON.parse(sysPin.body).type).toBe('pin_added');

      // Internal system message endpoint inserts system messages with senderId=null
      const sysRes = await app.inject({
        method: 'POST',
        url: `/internal/channels/${convId}/system-message`,
        headers: { 'x-internal-token': 'test-internal-token' },
        payload: { systemType: 'member_joined', data: { userId: userBob, name: 'Bob' } },
      });
      expect(sysRes.statusCode).toBe(201);
      expect(sysRes.json().data.kind).toBe('system');
      expect(sysRes.json().data.senderId).toBeNull();

      // Unpin second message -> 204 & only 1 pinned remains
      const unpin = await app.inject({
        method: 'DELETE',
        url: `/conversations/${convId}/messages/${m2}/pin`,
        headers: { authorization: `Bearer ${tokenMod}` },
      });
      expect(unpin.statusCode).toBe(204);

      const pinnedAfter = (
        await app.inject({
          method: 'GET',
          url: `/conversations/${convId}/messages/pinned`,
          headers: { authorization: `Bearer ${tokenAlice}` },
        })
      ).json();
      expect(pinnedAfter.data.map((m: any) => m.id)).toEqual([m1]);
    });
  });
});
