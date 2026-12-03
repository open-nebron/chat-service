import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import crypto from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import { WebSocket } from 'ws';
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
import { RedisStreamEventConsumer } from '../src/modules/events/consumer.js';

describe('E2E-5 Multi-Device Envelopes & Device Event Fan-Out', () => {
  let keyspaceContext: TestKeyspaceContext;
  let mockCore: MockCoreServer;
  let app: FastifyInstance;
  let redis: Redis;

  const userA = crypto.randomUUID();
  const userB = crypto.randomUUID();
  let tokenA: string;
  let tokenB: string;

  beforeAll(async () => {
    mockCore = await startMockCoreServer();
    keyspaceContext = await setupTestKeyspace();
    const res = await createRealTestApp(keyspaceContext, {
      CORE_URL: mockCore.url,
    });
    app = res.app;
    redis = res.redis;
    await app.listen({ port: 0, host: '127.0.0.1' });

    tokenA = await createTestToken(userA);
    tokenB = await createTestToken(userB);
  });

  afterAll(async () => {
    await app.close();
    await mockCore.close();
    await keyspaceContext.drop();
  });

  it('stores and fans out per-device envelopes over HTTP & WS while keeping plaintext regression intact', async () => {
    // 1. Plaintext DM regression check
    const conv = await app.repos.conversations.createDirect(userA, userB, userA);
    const convId = conv.id;

    await app.repos.userConversations.upsert({
      userId: userA,
      conversationId: convId,
      lastMessageAt: conv.createdAt,
      otherUserId: userB,
      unreadDelta: 0,
    });
    await app.repos.userConversations.upsert({
      userId: userB,
      conversationId: convId,
      lastMessageAt: conv.createdAt,
      otherUserId: userA,
      unreadDelta: 0,
    });

    const plainSend = await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { body: 'Plaintext message works unchanged' },
    });
    expect(plainSend.statusCode).toBe(201);
    expect(plainSend.json().data.body).toBe('Plaintext message works unchanged');
    expect(plainSend.json().data.encrypted).toBe(false);

    // Connect Alice & Bob via WebSocket
    const wsA = trackSocket(new WebSocket(getWsUrl(app, tokenA)));
    const wsB = trackSocket(new WebSocket(getWsUrl(app, tokenB)));
    await Promise.all([
      waitForMessage(wsA, (m) => m.type === 'ready'),
      waitForMessage(wsB, (m) => m.type === 'ready'),
    ]);

    // 2. HTTP multi-device encrypted send (2 devices for Bob + 1 linked own device for Alice)
    const msgNewPromiseB = waitForMessage(
      wsB,
      (m) => m.type === 'message.new' && m.payload?.message?.encrypted === true
    );

    const multiRes = await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: {
        encrypted: true,
        envelopes: [
          {
            deviceId: 'bob-phone',
            recipientUserId: userB,
            envelope: { type: 3, ciphertext: 'cipher-for-bob-phone', senderDeviceId: 'alice-laptop' },
          },
          {
            deviceId: 'bob-tablet',
            recipientUserId: userB,
            envelope: { type: 3, ciphertext: 'cipher-for-bob-tablet', senderDeviceId: 'alice-laptop' },
          },
          {
            deviceId: 'alice-phone',
            recipientUserId: userA,
            envelope: { type: 3, ciphertext: 'cipher-for-alice-phone', senderDeviceId: 'alice-laptop' },
          },
        ],
      },
    });
    expect(multiRes.statusCode).toBe(201);
    const saved = multiRes.json().data;
    expect(saved.body).toBeNull();
    expect(saved.encrypted).toBe(true);
    expect(saved.envelopes).toHaveLength(3);
    expect(saved.envelope.ciphertext).toBe('cipher-for-bob-phone');

    const wsFrameB = await msgNewPromiseB;
    expect(wsFrameB.payload.message.envelopes).toHaveLength(3);

    // 3. WS multi-device send also persists & returns all envelopes
    const wsAckA = waitForMessage(
      wsA,
      (m) => m.type === 'message.sent' && m.payload?.clientId === 'multi-ws-1'
    );
    const wsMsgNewB2 = waitForMessage(
      wsB,
      (m) => m.type === 'message.new' && m.payload?.message?.id !== saved.id
    );

    wsA.send(
      JSON.stringify({
        type: 'message.send',
        payload: {
          conversationId: convId,
          clientId: 'multi-ws-1',
          encrypted: true,
          envelopes: [
            {
              deviceId: 'bob-phone',
              recipientUserId: userB,
              envelope: { type: 2, ciphertext: 'ws-cipher-bob-1', senderDeviceId: 'alice-laptop' },
            },
            {
              deviceId: 'bob-tablet',
              recipientUserId: userB,
              envelope: { type: 2, ciphertext: 'ws-cipher-bob-2', senderDeviceId: 'alice-laptop' },
            },
          ],
        },
      })
    );

    const [ackRes, recvB2] = await Promise.all([wsAckA, wsMsgNewB2]);
    expect(ackRes.payload.message.envelopes).toHaveLength(2);
    expect(recvB2.payload.message.envelopes).toHaveLength(2);

    // 4. GET history returns both multi-device messages and preserved plaintext message
    const history = await app.inject({
      method: 'GET',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenB}` },
    });
    expect(history.statusCode).toBe(200);
    const items = history.json().data;
    expect(items).toHaveLength(3);
    expect(items[0].envelopes).toHaveLength(2);
    expect(items[1].envelopes).toHaveLength(3);
    expect(items[2].body).toBe('Plaintext message works unchanged');
    expect(items[2].encrypted).toBe(false);

    // 5. keys.device_added / keys.device_removed event consumer relays to conversation sockets
    const consumer = new RedisStreamEventConsumer({
      redisUrl: process.env.REDIS_URL || 'redis://localhost:6379',
      repos: app.repos,
    });
    (consumer as any).redis = redis;

    const devAddedPromise = waitForMessage(wsA, (m) => m.type === 'device_added');
    const devRemovedPromise = waitForMessage(wsA, (m) => m.type === 'device_removed');

    await (consumer as any).processMessage('10-0', [
      'type',
      'keys.device_added',
      'payload',
      JSON.stringify({ userId: userB, deviceId: 'bob-desktop' }),
    ]);
    await (consumer as any).processMessage('11-0', [
      'type',
      'keys.device_removed',
      'payload',
      JSON.stringify({ userId: userB, deviceId: 'bob-tablet' }),
    ]);

    const [addedEvt, removedEvt] = await Promise.all([devAddedPromise, devRemovedPromise]);
    expect(addedEvt.payload).toMatchObject({ userId: userB, deviceId: 'bob-desktop' });
    expect(removedEvt.payload).toMatchObject({ userId: userB, deviceId: 'bob-tablet' });

    wsA.close();
    wsB.close();
  });

  it('supports recipientDeviceId entries on group sender key distribution endpoints', async () => {
    const grpRes = await app.inject({
      method: 'POST',
      url: '/conversations/group',
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { name: 'Multi-Device Group', memberIds: [userB] },
    });
    expect(grpRes.statusCode).toBe(201);
    const grpId = grpRes.json().data.id;

    const pubRes = await app.inject({
      method: 'POST',
      url: `/conversations/${grpId}/sender-keys`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: {
        distributionId: 'dist-md-1',
        envelopes: [
          {
            recipientUserId: userB,
            recipientDeviceId: 'bob-dev-1',
            envelope: { type: 3, ciphertext: 'sk-for-bob-1', senderDeviceId: 'alice-dev-1' },
          },
          {
            recipientUserId: userB,
            recipientDeviceId: 'bob-dev-2',
            envelope: { type: 3, ciphertext: 'sk-for-bob-2', senderDeviceId: 'alice-dev-1' },
          },
        ],
      },
    });
    expect(pubRes.statusCode).toBe(201);

    const getRes = await app.inject({
      method: 'GET',
      url: `/conversations/${grpId}/sender-keys`,
      headers: { authorization: `Bearer ${tokenB}` },
    });
    expect(getRes.statusCode).toBe(200);
    expect(getRes.json().data).toHaveLength(2);
    expect(getRes.json().data.map((d: any) => d.recipientDeviceId).sort()).toEqual([
      'bob-dev-1',
      'bob-dev-2',
    ]);
  });
});
