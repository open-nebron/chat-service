import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { WebSocket } from 'ws';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';
import {
  getWsUrl,
  waitForMessage,
  trackSocket,
  startMockCoreServer,
  type MockCoreServer,
} from './ws/ws-helper.js';

describe('STAGE PRES-1: 4-State Presence, Multi-Device Aggregation, Overrides & Privacy', () => {
  let keyspaceContext: TestKeyspaceContext;
  let mockCore: MockCoreServer;
  let app: FastifyInstance;
  let redis: Redis;

  const userA = 'ea111111-1111-4111-8111-111111111111';
  const userB = 'eb222222-2222-4222-8222-222222222222';
  const userPrivate = 'ec333333-3333-4333-8333-333333333333';

  beforeAll(async () => {
    mockCore = await startMockCoreServer();
    keyspaceContext = await setupTestKeyspace();
    const testApp = await createRealTestApp(keyspaceContext, { CORE_URL: mockCore.url });
    app = testApp.app;
    redis = testApp.redis;
    await app.listen({ port: 0, host: '127.0.0.1' });

    await redis.set(
      `user:privacy:${userPrivate}`,
      JSON.stringify({ showOnlineStatus: 'nobody', showLastSeen: 'nobody', sendReadReceipts: false }),
      'EX',
      300
    );

    const conv = await app.repos.conversations.createDirect(userA, userB, userA);
    await app.repos.userConversations.upsert({
      userId: userA,
      conversationId: conv.id,
      lastMessageAt: conv.createdAt,
      otherUserId: userB,
      unreadDelta: 0,
    });
    await app.repos.userConversations.upsert({
      userId: userB,
      conversationId: conv.id,
      lastMessageAt: conv.createdAt,
      otherUserId: userA,
      unreadDelta: 0,
    });
  });

  afterAll(async () => {
    if (app) await app.close();
    if (mockCore) await mockCore.close();
    if (keyspaceContext) await keyspaceContext.drop();
  });

  it('aggregates multi-device states (PC away + Mobile active = active) and refreshes 5m TTL', async () => {
    const tokenA = await createTestToken(userA);
    const tokenB = await createTestToken(userB);

    const wsB = trackSocket(new WebSocket(getWsUrl(app, tokenB)));
    await waitForMessage(wsB, (m) => m.type === 'ready');

    const wsPc = trackSocket(new WebSocket(`${getWsUrl(app, tokenA)}&deviceId=pc-1`));
    await waitForMessage(wsPc, (m) => m.type === 'ready');

    const wsMob = trackSocket(new WebSocket(`${getWsUrl(app, tokenA)}&deviceId=mob-1`));
    await waitForMessage(wsMob, (m) => m.type === 'ready');

    // PC goes away, Mobile stays active -> overall resolves to active
    wsPc.send(JSON.stringify({ id: 'p1', type: 'presence.update', state: 'away', deviceId: 'pc-1' }));
    const ack1 = await waitForMessage(wsPc, (m) => m.type === 'ack' && m.ackId === 'p1');
    expect(ack1.payload.state).toBe('active');

    // Mobile also goes away -> overall resolves to away and B receives presence.update state='away'
    wsMob.send(JSON.stringify({ id: 'p2', type: 'presence.update', state: 'away', deviceId: 'mob-1' }));
    const ack2 = await waitForMessage(wsMob, (m) => m.type === 'ack' && m.ackId === 'p2');
    expect(ack2.payload.state).toBe('away');

    const awayBroadcast = await waitForMessage(
      wsB,
      (m) => m.type === 'presence.update' && m.userId === userA && m.state === 'away'
    );
    expect(awayBroadcast.online).toBe(true);

    // Verify Redis keys and 5m TTL
    expect(await redis.get(`presence:state:${userA}`)).toBe('away');
    expect(await redis.hget(`presence:devices:${userA}`, 'pc-1')).toBe('away');
    const ttl = await redis.ttl(`presence:state:${userA}`);
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(300);

    // Heartbeat refreshes TTL
    wsPc.send(JSON.stringify({ id: 'hb1', type: 'presence.heartbeat' }));
    const hbAck = await waitForMessage(wsPc, (m) => m.type === 'ack' && m.ackId === 'hb1');
    expect(hbAck.payload.ok).toBe(true);

    wsPc.close();
    wsMob.close();
    wsB.close();
  });

  it('enforces manual overrides (focus/hidden), clears override on null, and respects showOnlineStatus=nobody', async () => {
    const tokenA = await createTestToken(userA);
    const tokenB = await createTestToken(userB);

    const wsA = trackSocket(new WebSocket(`${getWsUrl(app, tokenA)}&deviceId=web-1`));
    await waitForMessage(wsA, (m) => m.type === 'ready');

    // Set manual override to focus
    const focusRes = await app.inject({
      method: 'PUT',
      url: '/presence/override',
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { state: 'focus' },
    });
    expect(focusRes.statusCode).toBe(200);
    expect(focusRes.json().state).toBe('focus');

    // Even if device reports away, override remains focus
    wsA.send(JSON.stringify({ id: 'p3', type: 'presence.update', state: 'away', deviceId: 'web-1' }));
    const ack3 = await waitForMessage(wsA, (m) => m.type === 'ack' && m.ackId === 'p3');
    expect(ack3.payload.state).toBe('focus');

    // Set manual override to hidden -> self sees hidden, peer B sees offline
    const hiddenRes = await app.inject({
      method: 'PUT',
      url: '/presence/override',
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { state: 'hidden' },
    });
    expect(hiddenRes.statusCode).toBe(200);
    expect(hiddenRes.json().state).toBe('hidden');
    expect(hiddenRes.json().publicState).toBe('offline');

    const peerCheck = await app.inject({
      method: 'GET',
      url: `/presence/${userA}`,
      headers: { authorization: `Bearer ${tokenB}` },
    });
    expect(peerCheck.statusCode).toBe(200);
    expect(peerCheck.json().state).toBe('offline');
    expect(peerCheck.json().online).toBe(false);

    // Clear override -> falls back to device state (away)
    const clearRes = await app.inject({
      method: 'PUT',
      url: '/presence/override',
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { state: null },
    });
    expect(clearRes.statusCode).toBe(200);
    expect(clearRes.json().state).toBe('away');

    // showOnlineStatus='nobody' forces hidden globally
    const privRes = await app.inject({
      method: 'GET',
      url: `/presence/${userPrivate}`,
      headers: { authorization: `Bearer ${tokenB}` },
    });
    expect(privRes.statusCode).toBe(200);
    expect(privRes.json().state).toBe('offline');
    expect(privRes.json().online).toBe(false);

    wsA.close();
  });
});
