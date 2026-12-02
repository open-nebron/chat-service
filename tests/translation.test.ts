import crypto from 'node:crypto';
import { describe, it, expect, beforeAll, afterAll, beforeEach, afterEach, vi } from 'vitest';
import type { FastifyInstance } from 'fastify';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';

describe('POST /messages/:messageId/translate (V6-2)', () => {
  let context: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: any;

  const user1 = '11111111-1111-4111-8111-111111111111';
  const user2 = '22222222-2222-4222-8222-222222222222';
  const outsider = '33333333-3333-4333-8333-333333333333';

  beforeAll(async () => {
    context = await setupTestKeyspace();
    const res = await createRealTestApp(context);
    app = res.app;
    redis = res.redis;
  });

  afterAll(async () => {
    await app.close();
    await context.drop();
  });

  beforeEach(async () => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();

    const patterns = [
      'translation:*',
      'user_lang:*',
      'rel:*',
      'space:perm:*',
      'fastify-rate-limit*',
    ];
    for (const pattern of patterns) {
      const keys = await redis.keys(pattern);
      if (keys.length > 0) {
        await redis.del(...keys);
      }
    }
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  function stubExternalServices(options?: {
    preferredLanguages?: Record<string, string>;
    blockedPairs?: Array<[string, string]>;
    spacePermissions?: Record<string, { isMember: boolean; permissions: string }>;
    onTranslate?: (payload: { text: string; targetLang: string }) => {
      translatedText: string;
      detectedLang: string;
    };
  }) {
    const translateCalls: Array<{ text: string; targetLang: string }> = [];

    const fetchMock = vi.fn(async (input: string | URL, init?: RequestInit) => {
      const urlStr = String(input);

      if (urlStr.includes('/relationships/check')) {
        const parsed = new URL(urlStr);
        const fromUserId = parsed.searchParams.get('fromUserId') || '';
        const userIds = (parsed.searchParams.get('userIds') || '').split(',').filter(Boolean);
        const data: Record<string, { blocked: boolean }> = {};
        for (const peerId of userIds) {
          const isBlocked = Boolean(
            options?.blockedPairs?.some(
              ([a, b]) => (a === fromUserId && b === peerId) || (a === peerId && b === fromUserId)
            )
          );
          data[peerId] = { blocked: isBlocked };
        }
        return new Response(JSON.stringify({ data }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }

      if (urlStr.includes('/internal/translate')) {
        const payload = JSON.parse(String(init?.body || '{}')) as {
          text: string;
          targetLang: string;
        };
        translateCalls.push(payload);
        const res = options?.onTranslate?.(payload) ?? {
          translatedText: `Translated(${payload.targetLang}): ${payload.text}`,
          detectedLang: 'es',
        };
        return new Response(
          JSON.stringify({
            translatedText: res.translatedText,
            detectedLang: res.detectedLang,
            targetLang: payload.targetLang,
            fromCache: false,
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }

      if (urlStr.includes('/users/')) {
        const userId = decodeURIComponent(urlStr.split('/users/')[1].split('?')[0]);
        const language = options?.preferredLanguages?.[userId] ?? 'en';
        return new Response(
          JSON.stringify({ userId, username: 'user', language }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }

      if (urlStr.includes('/permissions/')) {
        const parts = urlStr.split('/permissions/');
        const userId = decodeURIComponent(parts[1].split('?')[0]);
        const perm = options?.spacePermissions?.[userId] ?? {
          isMember: false,
          permissions: '0',
        };
        return new Response(JSON.stringify(perm), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }

      return new Response(JSON.stringify({ error: 'unexpected_url' }), { status: 404 });
    });

    vi.stubGlobal('fetch', fetchMock);
    return { fetchMock, translateCalls };
  }

  it('1. Translates DM message via core /internal/translate and serves subsequent hits from Redis cache', async () => {
    const conv = await app.repos.conversations.createDirect(user1, user2);
    const msg = await app.repos.messages.insert({
      conversationId: conv.id,
      senderId: user1,
      body: 'Hola amigos',
      kind: 'text',
    });

    const { translateCalls } = stubExternalServices();
    const token2 = await createTestToken(user2);

    const first = await app.inject({
      method: 'POST',
      url: `/messages/${msg.id}/translate?lang=en`,
      headers: { Authorization: `Bearer ${token2}` },
    });

    expect(first.statusCode).toBe(200);
    expect(first.json()).toEqual({
      translatedText: 'Translated(en): Hola amigos',
      detectedLang: 'es',
      sourceLang: 'es',
      targetLang: 'en',
      fromCache: false,
    });
    expect(translateCalls).toHaveLength(1);

    // Second request hits Redis directly
    const second = await app.inject({
      method: 'POST',
      url: `/messages/${msg.id}/translate?lang=en`,
      headers: { Authorization: `Bearer ${token2}` },
    });

    expect(second.statusCode).toBe(200);
    expect(second.json()).toEqual({
      translatedText: 'Translated(en): Hola amigos',
      detectedLang: 'es',
      sourceLang: 'es',
      targetLang: 'en',
      fromCache: true,
    });
    expect(translateCalls).toHaveLength(1);
  });

  it('2. Enforces membership on DMs/groups and space channel permissions on channel messages', async () => {
    const groupConv = await app.repos.conversations.createGroup({
      name: 'Translators',
      ownerId: user1,
      initialMemberIds: [user2],
    });
    const groupMsg = await app.repos.messages.insert({
      conversationId: groupConv.id,
      senderId: user1,
      body: 'Buenos dias equipo',
      kind: 'text',
    });

    const chanConv = await app.repos.conversations.createChannelConversation({
      spaceId: 'spc-1',
      channelId: 'ch-1',
      name: 'general',
    });
    const chanMsg = await app.repos.messages.insert({
      conversationId: chanConv.id,
      senderId: user1,
      body: 'Bonjour tout le monde',
      kind: 'text',
    });

    stubExternalServices({
      spacePermissions: {
        [user2]: { isMember: true, permissions: '1073741823' },
        [outsider]: { isMember: false, permissions: '0' },
      },
      onTranslate: () => ({ translatedText: 'Good morning', detectedLang: 'es' }),
    });

    const tokenOutsider = await createTestToken(outsider);
    const tokenMember = await createTestToken(user2);

    const groupForbidden = await app.inject({
      method: 'POST',
      url: `/messages/${groupMsg.id}/translate?lang=en`,
      headers: { Authorization: `Bearer ${tokenOutsider}` },
    });
    expect(groupForbidden.statusCode).toBe(403);
    expect(groupForbidden.json().error.code).toBe('not_a_member');

    const groupOk = await app.inject({
      method: 'POST',
      url: `/messages/${groupMsg.id}/translate?lang=en`,
      headers: { Authorization: `Bearer ${tokenMember}` },
    });
    expect(groupOk.statusCode).toBe(200);

    const channelForbidden = await app.inject({
      method: 'POST',
      url: `/messages/${chanMsg.id}/translate?lang=en`,
      headers: { Authorization: `Bearer ${tokenOutsider}` },
    });
    expect(channelForbidden.statusCode).toBe(403);

    const channelOk = await app.inject({
      method: 'POST',
      url: `/messages/${chanMsg.id}/translate?lang=en`,
      headers: { Authorization: `Bearer ${tokenMember}` },
    });
    expect(channelOk.statusCode).toBe(200);
  });

  it('3. Defaults targetLang to viewer profile.language when ?lang= is omitted, and hides blocked/deleted messages', async () => {
    const conv = await app.repos.conversations.createDirect(user1, user2);
    const msg = await app.repos.messages.insert({
      conversationId: conv.id,
      senderId: user1,
      body: 'Good afternoon',
      kind: 'text',
    });
    const blockedMsg = await app.repos.messages.insert({
      conversationId: conv.id,
      senderId: user1,
      body: 'Unique blocked text',
      kind: 'text',
    });

    const { translateCalls } = stubExternalServices({
      preferredLanguages: { [user2]: 'fr' },
      blockedPairs: [[user2, outsider]],
    });

    const token2 = await createTestToken(user2);
    const defaultLangRes = await app.inject({
      method: 'POST',
      url: `/messages/${msg.id}/translate`,
      headers: { Authorization: `Bearer ${token2}` },
    });
    expect(defaultLangRes.statusCode).toBe(200);
    expect(defaultLangRes.json().targetLang).toBe('fr');
    expect(translateCalls[0].targetLang).toBe('fr');

    // Blocked sender message returns 404
    const convBlocked = await app.repos.conversations.createDirect(outsider, user2);
    const msgFromBlocked = await app.repos.messages.insert({
      conversationId: convBlocked.id,
      senderId: outsider,
      body: 'Blocked hello',
      kind: 'text',
    });
    const blockedRes = await app.inject({
      method: 'POST',
      url: `/messages/${msgFromBlocked.id}/translate?lang=en`,
      headers: { Authorization: `Bearer ${token2}` },
    });
    expect(blockedRes.statusCode).toBe(404);

    // Deleted message returns 404
    await app.repos.messages.softDelete(conv.id, blockedMsg.id, user1);
    const deletedRes = await app.inject({
      method: 'POST',
      url: `/messages/${blockedMsg.id}/translate?lang=en`,
      headers: { Authorization: `Bearer ${token2}` },
    });
    expect(deletedRes.statusCode).toBe(404);

    // Missing message returns 404
    const missingRes = await app.inject({
      method: 'POST',
      url: `/messages/${crypto.randomUUID()}/translate?lang=en`,
      headers: { Authorization: `Bearer ${token2}` },
    });
    expect(missingRes.statusCode).toBe(404);
  });

  it('4. Enforces 30/min per-user rate limit on POST /messages/:messageId/translate', async () => {
    const rateUserId = '44444444-4444-4444-8444-444444444444';
    const conv = await app.repos.conversations.createDirect(user1, rateUserId);
    const msg = await app.repos.messages.insert({
      conversationId: conv.id,
      senderId: user1,
      body: 'Rate limit test message',
      kind: 'text',
    });

    stubExternalServices();
    const rateUser = await createTestToken(rateUserId);

    for (let i = 0; i < 30; i++) {
      const ok = await app.inject({
        method: 'POST',
        url: `/messages/${msg.id}/translate?lang=en`,
        headers: { Authorization: `Bearer ${rateUser}` },
      });
      expect(ok.statusCode).toBe(200);
    }

    const limited = await app.inject({
      method: 'POST',
      url: `/messages/${msg.id}/translate?lang=en`,
      headers: { Authorization: `Bearer ${rateUser}` },
    });
    expect(limited.statusCode).toBe(429);
  });
});
