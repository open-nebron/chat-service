import { describe, it, expect, beforeAll, afterAll, beforeEach, afterEach, vi } from 'vitest';
import type { FastifyInstance } from 'fastify';
import { Redis } from 'ioredis';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';

describe('Sticker Messages & Reactions (V6-3)', () => {
  let context: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: Redis;
  let subRedis: Redis;

  const userA = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';
  const userB = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb';
  const outsider = 'cccccccc-cccc-4ccc-8ccc-cccccccccccc';

  const publicSticker = {
    id: 'stk-pub-1',
    packId: 'pack-pub-1',
    name: 'wave1',
    fileKey: 'stickers/userA/wave1.webp',
    fileUrl: 'https://media.nebron.com/stickers/userA/wave1.webp',
    format: 'webp' as const,
    width: 256,
    height: 256,
    sizeBytes: 12345,
  };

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

    for (const pattern of ['sticker_meta:*', 'rel:*', 'space:perm:*', 'fastify-rate-limit*']) {
      const keys = await redis.keys(pattern);
      if (keys.length > 0) await redis.del(...keys);
    }
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  function stubCoreStickers(options?: { deniedStickerIds?: string[]; missingStickerIds?: string[] }) {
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

      if (urlStr.includes('/internal/stickers/batch')) {
        return new Response(JSON.stringify({ stickers: [publicSticker] }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }

      if (urlStr.includes('/internal/stickers/')) {
        const sid = decodeURIComponent(urlStr.split('/internal/stickers/')[1].split('?')[0]);
        if (options?.missingStickerIds?.includes(sid)) {
          return new Response(JSON.stringify({ error: { code: 'sticker_not_found' } }), { status: 404 });
        }
        if (options?.deniedStickerIds?.includes(sid)) {
          return new Response(JSON.stringify({ error: { code: 'forbidden' } }), { status: 403 });
        }
        return new Response(JSON.stringify({ sticker: publicSticker }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }

      return new Response(JSON.stringify({ error: 'unexpected_url' }), { status: 404 });
    });
  }

  it('1. Sends a sticker message, stores kind=sticker with JSON body, and broadcasts message.new via WS pubsub', async () => {
    const conv = await app.repos.conversations.createDirect(userA, userB);
    const tokenA = await createTestToken(userA);
    stubCoreStickers();

    const receivedEvents: Array<{ type: string; payload: any }> = [];
    await subRedis.subscribe(`ws:conv:${conv.id}`);
    subRedis.on('message', (_channel, raw) => {
      receivedEvents.push(JSON.parse(raw));
    });

    const sendRes = await app.inject({
      method: 'POST',
      url: `/conversations/${conv.id}/messages/sticker`,
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: { stickerId: publicSticker.id },
    });

    expect(sendRes.statusCode).toBe(201);
    const { data: msg } = sendRes.json();
    expect(msg.kind).toBe('sticker');
    const parsedBody = JSON.parse(msg.body);
    expect(parsedBody.stickerId).toBe(publicSticker.id);
    expect(parsedBody.packId).toBe(publicSticker.packId);
    expect(parsedBody.fileUrl).toBe(publicSticker.fileUrl);

    // Wait briefly for Redis pubsub delivery
    await new Promise((r) => setTimeout(r, 100));
    await subRedis.unsubscribe(`ws:conv:${conv.id}`);
    subRedis.removeAllListeners('message');

    const wsMsg = receivedEvents.find((e) => e.type === 'message.new');
    expect(wsMsg).toBeDefined();
    expect(wsMsg?.payload.message.kind).toBe('sticker');
    expect(wsMsg?.payload.message.id).toBe(msg.id);

    // Verify GET messages lists the persisted sticker message
    const tokenB = await createTestToken(userB);
    const listRes = await app.inject({
      method: 'GET',
      url: `/conversations/${conv.id}/messages`,
      headers: { Authorization: `Bearer ${tokenB}` },
    });
    expect(listRes.statusCode).toBe(200);
    expect(listRes.json().data[0].kind).toBe('sticker');
  });

  it('2. Blocks non-members and private/unaccessible sticker packs with 403/404', async () => {
    const conv = await app.repos.conversations.createDirect(userA, userB);
    const tokenA = await createTestToken(userA);
    const tokenOut = await createTestToken(outsider);
    stubCoreStickers({ deniedStickerIds: ['stk-private'], missingStickerIds: ['stk-missing'] });

    const outRes = await app.inject({
      method: 'POST',
      url: `/conversations/${conv.id}/messages/sticker`,
      headers: { Authorization: `Bearer ${tokenOut}` },
      payload: { stickerId: publicSticker.id },
    });
    expect(outRes.statusCode).toBe(403);

    const privRes = await app.inject({
      method: 'POST',
      url: `/conversations/${conv.id}/messages/sticker`,
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: { stickerId: 'stk-private' },
    });
    expect(privRes.statusCode).toBe(403);
    expect(privRes.json().error.code).toBe('sticker_access_denied');

    const missRes = await app.inject({
      method: 'POST',
      url: `/conversations/${conv.id}/messages/sticker`,
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: { stickerId: 'stk-missing' },
    });
    expect(missRes.statusCode).toBe(404);
  });

  it('3. Supports sticker reactions with metadata hydration and removal', async () => {
    const conv = await app.repos.conversations.createDirect(userA, userB);
    const msg = await app.repos.messages.insert({
      conversationId: conv.id,
      senderId: userA,
      body: 'React with sticker!',
      kind: 'text',
    });

    stubCoreStickers();
    const tokenB = await createTestToken(userB);

    const addRes = await app.inject({
      method: 'PUT',
      url: `/conversations/${conv.id}/messages/${msg.id}/reactions/sticker/${publicSticker.id}`,
      headers: { Authorization: `Bearer ${tokenB}` },
    });
    expect(addRes.statusCode).toBe(200);
    const { reactions } = addRes.json().data;
    expect(reactions).toHaveLength(1);
    expect(reactions[0].emoji).toBe(`sticker:${publicSticker.id}`);
    expect(reactions[0].stickerId).toBe(publicSticker.id);
    expect(reactions[0].stickerUrl).toBe(publicSticker.fileUrl);

    const listRes = await app.inject({
      method: 'GET',
      url: `/conversations/${conv.id}/messages`,
      headers: { Authorization: `Bearer ${tokenB}` },
    });
    expect(listRes.statusCode).toBe(200);
    expect(listRes.json().data[0].reactions[0].stickerUrl).toBe(publicSticker.fileUrl);

    const delRes = await app.inject({
      method: 'DELETE',
      url: `/conversations/${conv.id}/messages/${msg.id}/reactions/sticker/${publicSticker.id}`,
      headers: { Authorization: `Bearer ${tokenB}` },
    });
    expect(delRes.statusCode).toBe(200);
    expect(delRes.json().data.reactions).toHaveLength(0);
  });
});
