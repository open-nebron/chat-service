import { describe, it, expect, beforeAll, afterAll, beforeEach, afterEach, vi } from 'vitest';
import { WebSocket } from 'ws';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import { RedisStreamEventConsumer } from '../src/modules/events/consumer.js';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';
import { getWsUrl, waitForMessage, waitForClose } from './ws/ws-helper.js';

describe('Live Streaming WS Rooms, Viewer Tracking & Event Relay (V6-6)', () => {
  let context: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: Redis;

  const userViewer1 = 'aaaaaaaa-1111-4111-8111-111111111111';
  const userBlocked = 'bbbbbbbb-2222-4222-8222-222222222222';
  const streamId = '674d00000000000000000001';

  beforeAll(async () => {
    context = await setupTestKeyspace();
    const res = await createRealTestApp(context);
    app = res.app;
    redis = res.redis;
    await app.listen({ port: 0, host: '127.0.0.1' });
  });

  afterAll(async () => {
    await app.close();
    await context.drop();
  });

  beforeEach(async () => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    await redis.del(`live:viewers:${streamId}`);
    const relKeys = await redis.keys('rel:*');
    if (relKeys.length > 0) await redis.del(...relKeys);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  function stubCoreLiveEndpoints() {
    vi.stubGlobal('fetch', async (input: string | URL, init?: RequestInit) => {
      const urlStr = String(input);
      if (urlStr.includes('/viewer-check')) {
        return new Response(JSON.stringify({ allowed: true }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      if (urlStr.includes(`/internal/live/streams/${streamId}/chat`)) {
        const parsed = JSON.parse(String(init?.body || '{}'));
        return new Response(
          JSON.stringify({
            message: {
              id: 'chat_msg_1',
              streamId,
              userId: parsed.userId,
              body: parsed.body,
              username: 'viewer1',
              createdAt: new Date().toISOString(),
            },
          }),
          { status: 201, headers: { 'Content-Type': 'application/json' } }
        );
      }
      if (urlStr.includes('/relationships/check')) {
        const u = new URL(urlStr);
        const ids = (u.searchParams.get('userIds') || '').split(',').filter(Boolean);
        const data: Record<string, { blocked: boolean }> = {};
        for (const id of ids) {
          data[id] = { blocked: id === userBlocked };
        }
        return new Response(JSON.stringify({ data }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      return new Response('{}', { status: 404 });
    });
  }

  it('1. Increments Redis ZSET on live.subscribe, decrements on live.unsubscribe/close, and proxies live.chat', async () => {
    stubCoreLiveEndpoints();
    const token = await createTestToken(userViewer1);
    const ws = new WebSocket(getWsUrl(app, token));
    await waitForMessage(ws, (m) => m.type === 'ready');

    // Subscribe to live stream
    ws.send(
      JSON.stringify({
        type: 'live.subscribe',
        payload: { streamId },
        id: 'sub-live-1',
      })
    );
    const subAck = await waitForMessage(ws, (m) => m.type === 'ack' && m.ackId === 'sub-live-1');
    expect(subAck.payload.viewerCount).toBe(1);
    expect(await redis.zcard(`live:viewers:${streamId}`)).toBe(1);

    // Send live chat over WS
    ws.send(
      JSON.stringify({
        type: 'live.chat',
        payload: { streamId, body: 'Hi stream!' },
        id: 'chat-live-1',
      })
    );
    const chatAck = await waitForMessage(ws, (m) => m.type === 'ack' && m.ackId === 'chat-live-1');
    expect(chatAck.payload.message.body).toBe('Hi stream!');

    // Unsubscribe removes from ZSET
    ws.send(
      JSON.stringify({
        type: 'live.unsubscribe',
        payload: { streamId },
      })
    );
    await new Promise((r) => setTimeout(r, 80));
    expect(await redis.zcard(`live:viewers:${streamId}`)).toBe(0);

    // Re-subscribe then disconnect socket -> close cleanup also removes from ZSET
    ws.send(
      JSON.stringify({
        type: 'live.subscribe',
        payload: { streamId },
        id: 'sub-live-2',
      })
    );
    await waitForMessage(ws, (m) => m.type === 'ack' && m.ackId === 'sub-live-2');
    expect(await redis.zcard(`live:viewers:${streamId}`)).toBe(1);

    ws.close();
    await waitForClose(ws);
    await new Promise((r) => setTimeout(r, 80));
    expect(await redis.zcard(`live:viewers:${streamId}`)).toBe(0);
  });

  it('2. Relays core.live.chat, core.live.viewer_count, and core.live.ended to ws:live and filters blocked senders', async () => {
    stubCoreLiveEndpoints();
    const token = await createTestToken(userViewer1);
    const ws = new WebSocket(getWsUrl(app, token));
    await waitForMessage(ws, (m) => m.type === 'ready');

    ws.send(
      JSON.stringify({
        type: 'live.subscribe',
        payload: { streamId },
        id: 'sub-relay-1',
      })
    );
    await waitForMessage(ws, (m) => m.type === 'ack' && m.ackId === 'sub-relay-1');

    const consumer = new RedisStreamEventConsumer({
      redisUrl: 'redis://127.0.0.1:6379',
      repos: app.repos,
    });
    (consumer as any).redis = redis;

    // Blocked sender chat should be dropped for userViewer1
    await (consumer as any).processMessage('10-0', [
      'type',
      'core.live.chat',
      'payload',
      JSON.stringify({
        id: 'm-blocked',
        streamId,
        userId: userBlocked,
        body: 'Spam from blocked user',
        at: '2026-12-02T15:00:00.000Z',
      }),
    ]);

    // Normal viewer chat should arrive
    await (consumer as any).processMessage('11-0', [
      'type',
      'core.live.chat',
      'payload',
      JSON.stringify({
        id: 'm-allowed',
        streamId,
        userId: 'cccccccc-3333-4333-8333-333333333333',
        body: 'Welcome!',
        username: 'friendly',
        at: '2026-12-02T15:00:01.000Z',
      }),
    ]);

    const chatEvt = await waitForMessage(ws, (m) => m.type === 'live.chat');
    expect(chatEvt.payload.id).toBe('m-allowed');
    expect(chatEvt.payload.body).toBe('Welcome!');

    // Viewer count broadcast
    await (consumer as any).processMessage('12-0', [
      'type',
      'core.live.viewer_count',
      'payload',
      JSON.stringify({
        streamId,
        count: 42,
        at: '2026-12-02T15:00:05.000Z',
      }),
    ]);
    const vcEvt = await waitForMessage(ws, (m) => m.type === 'live.viewer_count');
    expect(vcEvt.payload.count).toBe(42);

    // Stream ended broadcast
    await (consumer as any).processMessage('13-0', [
      'type',
      'core.live.ended',
      'payload',
      JSON.stringify({
        streamId,
        hostId: userBlocked,
        durationSeconds: 120,
        peakViewers: 42,
        endReason: 'host_ended',
        at: '2026-12-02T15:02:00.000Z',
      }),
    ]);
    const endEvt = await waitForMessage(ws, (m) => m.type === 'live.ended');
    expect(endEvt.payload.endReason).toBe('host_ended');

    ws.close();
    await waitForClose(ws);
  });
});
