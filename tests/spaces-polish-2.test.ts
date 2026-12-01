import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import http from 'node:http';
import crypto from 'node:crypto';
import type { AddressInfo } from 'node:net';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import WebSocket from 'ws';
import { PermissionBits, DEFAULT_EVERYONE_PERMISSIONS } from '@nebron/permissions';
import { processInactiveThreads } from '../src/jobs/thread-auto-archive.js';
import { getWsUrl, trackSocket, waitForMessage } from './ws/ws-helper.js';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';

describe('SPACES-2: Threads, Forum Channels, Slow Mode', () => {
  let ctx: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: Redis;
  let mockServer: http.Server;
  let mockUrl: string;
  let baseHttpUrl: string;
  let baseWsUrl: string;

  const userAlice = crypto.randomUUID();
  const userBob = crypto.randomUUID();
  const userMod = crypto.randomUUID();
  const spaceId = new Array(24).fill('a').join('');

  let tokenAlice: string;
  let tokenBob: string;
  let tokenMod: string;

  let blockedPairs = new Set<string>();
  const channelCfgMap = new Map<string, { kind: 'text' | 'voice' | 'announcement' | 'forum'; slowModeSeconds: number }>();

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
    ]);

    mockServer = http.createServer((req, res) => {
      const urlPath = req.url || '';

      const cfgMatch = urlPath.match(/^\/internal\/spaces\/([^/]+)\/channels\/([^/?]+)$/);
      if (cfgMatch) {
        const chId = decodeURIComponent(cfgMatch[2]);
        const cfg = channelCfgMap.get(chId) || { kind: 'text', slowModeSeconds: 0 };
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            id: chId,
            spaceId: decodeURIComponent(cfgMatch[1]),
            kind: cfg.kind,
            slowModeSeconds: cfg.slowModeSeconds,
          })
        );
        return;
      }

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
            privacy: { showOnlineStatus: 'everyone', showLastSeen: 'everyone', sendReadReceipts: true },
          })
        );
        return;
      }

      res.writeHead(404).end();
    });

    await new Promise<void>((resolve) => mockServer.listen(0, '127.0.0.1', resolve));
    mockUrl = `http://127.0.0.1:${(mockServer.address() as AddressInfo).port}`;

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
    tokenBob = await createTestToken(userBob);
    tokenMod = await createTestToken(userMod);
  });

  beforeEach(async () => {
    blockedPairs = new Set();
    channelCfgMap.clear();
    const patterns = ['rel:*', 'space:ch_cfg:*', 'slow:*'];
    for (const pat of patterns) {
      const keys = await redis.keys(pat);
      if (keys.length > 0) await redis.del(...keys);
    }
  });

  afterAll(async () => {
    await app.close();
    await new Promise<void>((resolve) => mockServer.close(() => resolve()));
    await ctx.drop();
  });

  async function provisionChannel(
    name: string,
    kind: 'text' | 'announcement' | 'forum' = 'text',
    slowModeSeconds = 0
  ): Promise<{ convId: string; chId: string }> {
    const chId = crypto.randomBytes(12).toString('hex');
    channelCfgMap.set(chId, { kind, slowModeSeconds });
    const r = await app.inject({
      method: 'POST',
      url: '/internal/channels',
      headers: { 'x-internal-token': 'test-internal-token' },
      payload: { spaceId, channelId: chId, name },
    });
    return { convId: r.json().conversationId as string, chId };
  }

  describe('Threads', () => {
    it('creates a thread from a channel message idempotently and allows replying', async () => {
      const { convId } = await provisionChannel('threads-general');
      const msgRes = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Let us discuss SPACES-2!' },
      });
      expect(msgRes.statusCode).toBe(201);
      const parentMsgId = msgRes.json().data.id as string;

      const t1 = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${parentMsgId}/thread`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { title: 'SPACES-2 Discussion' },
      });
      expect(t1.statusCode).toBe(201);
      const threadId = t1.json().thread.threadConversationId as string;
      expect(t1.json().thread.title).toBe('SPACES-2 Discussion');
      expect(t1.json().thread.messageCount).toBe(0);

      // Idempotent call returns existing thread
      const t2 = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${parentMsgId}/thread`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: {},
      });
      expect(t2.statusCode).toBe(200);
      expect(t2.json().thread.threadConversationId).toBe(threadId);

      // Reply inside thread increments messageCount & tracks participant
      const replyRes = await app.inject({
        method: 'POST',
        url: `/conversations/${threadId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: { body: 'First reply in thread' },
      });
      expect(replyRes.statusCode).toBe(201);

      const getRes = await app.inject({
        method: 'GET',
        url: `/conversations/${convId}/messages/${parentMsgId}/thread`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(getRes.statusCode).toBe(200);
      expect(getRes.json().thread.messageCount).toBe(1);
      expect(getRes.json().thread.participantIds).toContain(userBob);
      expect(getRes.json().parentMessage.body).toBe('Let us discuss SPACES-2!');

      // GET /conversations/:id/messages includes threadSummary
      const listMsgs = await app.inject({
        method: 'GET',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      const parentRow = listMsgs.json().data.find((m: any) => m.id === parentMsgId);
      expect(parentRow.threadSummary.threadConversationId).toBe(threadId);
      expect(parentRow.threadSummary.messageCount).toBe(1);
    });

    it('archives and unarchives threads with author or MANAGE_MESSAGES permission and blocks sends while archived', async () => {
      const { convId } = await provisionChannel('threads-archive');
      const mRes = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Archive test parent' },
      });
      const parentMsgId = mRes.json().data.id as string;

      const tRes = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${parentMsgId}/thread`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: {},
      });
      const threadId = tRes.json().thread.threadConversationId as string;

      // Bob (neither author nor MANAGE_MESSAGES) cannot archive
      const bobArchive = await app.inject({
        method: 'POST',
        url: `/threads/${threadId}/archive`,
        headers: { authorization: `Bearer ${tokenBob}` },
      });
      expect(bobArchive.statusCode).toBe(403);

      // Author (Alice) can archive
      const aliceArchive = await app.inject({
        method: 'POST',
        url: `/threads/${threadId}/archive`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(aliceArchive.statusCode).toBe(200);
      expect(aliceArchive.json().thread.archivedAt).toBeTruthy();

      // Sending to archived thread fails
      const sendWhileArchived = await app.inject({
        method: 'POST',
        url: `/conversations/${threadId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Should fail' },
      });
      expect(sendWhileArchived.statusCode).toBe(403);
      expect(sendWhileArchived.json().error.code).toBe('thread_archived');

      // Archived thread excluded by default, included with ?includeArchived=true
      const activeOnly = await app.inject({
        method: 'GET',
        url: `/conversations/${convId}/threads`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(activeOnly.json().threads).toHaveLength(0);

      const withArchived = await app.inject({
        method: 'GET',
        url: `/conversations/${convId}/threads?includeArchived=true`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(withArchived.json().threads).toHaveLength(1);

      // Mod (MANAGE_MESSAGES) unarchives
      const modUnarchive = await app.inject({
        method: 'POST',
        url: `/threads/${threadId}/unarchive`,
        headers: { authorization: `Bearer ${tokenMod}` },
      });
      expect(modUnarchive.statusCode).toBe(200);
      expect(modUnarchive.json().thread.archivedAt).toBeNull();

      const sendAfterUnarchive = await app.inject({
        method: 'POST',
        url: `/conversations/${threadId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: { body: 'Back open!' },
      });
      expect(sendAfterUnarchive.statusCode).toBe(201);
    });

    it('auto-archives inactive threads after autoArchiveMinutes and keeps parent-deleted threads readable', async () => {
      const { convId } = await provisionChannel('threads-auto-archive');
      const mRes = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Ephemeral parent' },
      });
      const parentMsgId = mRes.json().data.id as string;

      const tRes = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${parentMsgId}/thread`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { autoArchiveMinutes: 60 },
      });
      const threadId = tRes.json().thread.threadConversationId as string;

      // Delete parent message -> GET thread still succeeds with deleted parent placeholder
      await app.inject({
        method: 'DELETE',
        url: `/conversations/${convId}/messages/${parentMsgId}`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      const orphanGet = await app.inject({
        method: 'GET',
        url: `/conversations/${convId}/messages/${parentMsgId}/thread`,
        headers: { authorization: `Bearer ${tokenBob}` },
      });
      expect(orphanGet.statusCode).toBe(200);
      expect(orphanGet.json().parentMessage.deleted).toBe(true);

      // Before 60 mins -> not archived
      const earlyRun = await processInactiveThreads(app, Date.now() + 30 * 60_000);
      expect(earlyRun.archivedIds).not.toContain(threadId);

      // Past 60 mins -> archived
      const lateRun = await processInactiveThreads(app, Date.now() + 65 * 60_000);
      expect(lateRun.archivedIds).toContain(threadId);

      const postAfterAuto = await app.inject({
        method: 'POST',
        url: `/conversations/${threadId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Too late' },
      });
      expect(postAfterAuto.statusCode).toBe(403);
    });

    it('disables threads in announcement channels', async () => {
      const { convId } = await provisionChannel('announcements-ch', 'announcement');
      const mRes = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenMod}` },
        payload: { body: 'Big announcement!' },
      });
      expect(mRes.statusCode).toBe(201);

      const tRes = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${mRes.json().data.id}/thread`,
        headers: { authorization: `Bearer ${tokenMod}` },
        payload: {},
      });
      expect(tRes.statusCode).toBe(403);
      expect(tRes.json().error.code).toBe('threads_disabled');
    });

    it('enforces B2 block filter inside thread messages', async () => {
      const { convId } = await provisionChannel('threads-block');
      const mRes = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages`,
        headers: { authorization: `Bearer ${tokenMod}` },
        payload: { body: 'Shared thread topic' },
      });
      const tRes = await app.inject({
        method: 'POST',
        url: `/conversations/${convId}/messages/${mRes.json().data.id}/thread`,
        headers: { authorization: `Bearer ${tokenMod}` },
        payload: {},
      });
      const threadId = tRes.json().thread.threadConversationId as string;

      await app.inject({
        method: 'POST',
        url: `/conversations/${threadId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Alice thread reply' },
      });
      await app.inject({
        method: 'POST',
        url: `/conversations/${threadId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: { body: 'Bob thread reply' },
      });

      blockedPairs.add(`${userAlice}:${userBob}`);
      const aliceView = await app.inject({
        method: 'GET',
        url: `/conversations/${threadId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      const bodies = (aliceView.json().data as Array<{ body: string }>).map((m) => m.body);
      expect(bodies).toContain('Alice thread reply');
      expect(bodies).not.toContain('Bob thread reply');
    });
  });

  describe('Forum channels', () => {
    it('creates forum posts with title/body/tags, sorts by recent activity, and filters by tag', async () => {
      const { convId: textConvId } = await provisionChannel('not-forum', 'text');
      const rejectNonForum = await app.inject({
        method: 'POST',
        url: `/conversations/${textConvId}/forum/threads`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { title: 'Test', body: 'Should fail' },
      });
      expect(rejectNonForum.statusCode).toBe(403);

      const { convId: forumConvId } = await provisionChannel('help-forum', 'forum');

      const post1 = await app.inject({
        method: 'POST',
        url: `/conversations/${forumConvId}/forum/threads`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: {
          title: 'How to deploy Docker?',
          body: 'Seeing port 4005 conflict',
          tags: ['help', 'docker'],
        },
      });
      expect(post1.statusCode).toBe(201);
      expect(post1.json().thread.messageCount).toBe(1);
      const t1Id = post1.json().thread.threadConversationId as string;

      await new Promise((r) => setTimeout(r, 15));

      const post2 = await app.inject({
        method: 'POST',
        url: `/conversations/${forumConvId}/forum/threads`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: {
          title: 'Showcase: Spaces UI',
          body: 'Look at our new community features',
          tags: ['showcase'],
        },
      });
      expect(post2.statusCode).toBe(201);
      const t2Id = post2.json().thread.threadConversationId as string;

      // Initially post2 is newer -> appears first
      const listInitial = await app.inject({
        method: 'GET',
        url: `/conversations/${forumConvId}/forum/threads`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(listInitial.statusCode).toBe(200);
      expect(listInitial.json().threads.map((t: any) => t.threadConversationId)).toEqual([t2Id, t1Id]);
      expect(listInitial.json().availableTags).toEqual(['docker', 'help', 'showcase']);

      // Replying to post1 bumps its lastMessageAt above post2
      await new Promise((r) => setTimeout(r, 15));
      await app.inject({
        method: 'POST',
        url: `/conversations/${t1Id}/messages`,
        headers: { authorization: `Bearer ${tokenMod}` },
        payload: { body: 'Check compose ports!' },
      });

      const listBumped = await app.inject({
        method: 'GET',
        url: `/conversations/${forumConvId}/forum/threads`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(listBumped.json().threads.map((t: any) => t.threadConversationId)).toEqual([t1Id, t2Id]);

      // Tag filter + pagination
      const tagHelp = await app.inject({
        method: 'GET',
        url: `/conversations/${forumConvId}/forum/threads?tag=help&limit=10&offset=0`,
        headers: { authorization: `Bearer ${tokenAlice}` },
      });
      expect(tagHelp.json().threads).toHaveLength(1);
      expect(tagHelp.json().threads[0].threadConversationId).toBe(t1Id);
    });
  });

  describe('Slow mode enforcement', () => {
    it('enforces slowModeSeconds over REST and WS, expires cleanly, and skips when 0', async () => {
      const { convId: slowConvId, chId: slowChId } = await provisionChannel('slow-room', 'text', 15);

      const first = await app.inject({
        method: 'POST',
        url: `/conversations/${slowConvId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'First message' },
      });
      expect(first.statusCode).toBe(201);

      const second = await app.inject({
        method: 'POST',
        url: `/conversations/${slowConvId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Too fast!' },
      });
      expect(second.statusCode).toBe(429);
      expect(second.json().error.code).toBe('slow_mode');
      expect(second.json().error.retryAfterSeconds).toBeGreaterThan(0);

      // Different user (Bob) is independent and can send
      const bobFirst = await app.inject({
        method: 'POST',
        url: `/conversations/${slowConvId}/messages`,
        headers: { authorization: `Bearer ${tokenBob}` },
        payload: { body: 'Bob first message' },
      });
      expect(bobFirst.statusCode).toBe(201);

      // WS enforcement returns slow_mode error frame with retryAfterSeconds
      const ws = trackSocket(new WebSocket(getWsUrl(app, tokenAlice)));
      await waitForMessage(ws, (m) => m.type === 'ready');
      const wsErrorPromise = waitForMessage(
        ws,
        (m) => m.type === 'error' && m.payload?.code === 'slow_mode'
      );
      ws.send(
        JSON.stringify({
          type: 'message.send',
          id: 'ack-slow-1',
          payload: { conversationId: slowConvId, body: 'WS too fast' },
        })
      );
      const wsErr = await wsErrorPromise;
      expect(wsErr.payload.code).toBe('slow_mode');
      expect(wsErr.payload.retryAfterSeconds).toBeGreaterThan(0);
      ws.close();

      // After Redis slow-mode TTL expires, Alice can send again
      await redis.del(`slow:${userAlice}:${slowChId}`);
      const afterExpiry = await app.inject({
        method: 'POST',
        url: `/conversations/${slowConvId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Cooldown done' },
      });
      expect(afterExpiry.statusCode).toBe(201);

      // slowModeSeconds = 0 allows rapid consecutive messages
      const { convId: fastConvId } = await provisionChannel('fast-room', 'text', 0);
      const f1 = await app.inject({
        method: 'POST',
        url: `/conversations/${fastConvId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Rapid 1' },
      });
      const f2 = await app.inject({
        method: 'POST',
        url: `/conversations/${fastConvId}/messages`,
        headers: { authorization: `Bearer ${tokenAlice}` },
        payload: { body: 'Rapid 2' },
      });
      expect(f1.statusCode).toBe(201);
      expect(f2.statusCode).toBe(201);
    });
  });
});
