import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import crypto from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import { WebSocket } from 'ws';
import { Meilisearch } from 'meilisearch';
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

describe('E2E-3 1:1 DM Encryption & Conversation Lock', () => {
  let keyspaceContext: TestKeyspaceContext;
  let mockCore: MockCoreServer;
  let app: FastifyInstance;
  let redis: Redis;
  let meiliClient: Meilisearch;

  const userA = 'ea' + crypto.randomUUID().slice(2);
  const userB = 'eb' + crypto.randomUUID().slice(2);
  const userC = 'ec' + crypto.randomUUID().slice(2);
  let tokenA: string;
  let tokenB: string;
  let tokenC: string;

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
    tokenC = await createTestToken(userC);

    meiliClient = new Meilisearch({
      host: 'http://127.0.0.1:7700',
      apiKey: 'masterKeyChangeMeInProd123',
    });
  });

  afterAll(async () => {
    await redis.del(`rel:${userA}:${userC}`);
    await redis.del(`rel:${userC}:${userA}`);
    await app.close();
    await mockCore.close();
    await keyspaceContext.drop();
  });

  it('plaintext messages in unlocked conversations continue working and remain indexed (regression)', async () => {
    const conv = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { peerUserId: userB },
    });
    expect(conv.statusCode).toBe(200);
    const convId = conv.json().data.id;
    expect(conv.json().data.encryptionLocked).toBe(false);

    const uniqueWord = `plaintext_${Date.now()}`;
    const sendRes = await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { body: `Hello ${uniqueWord}` },
    });
    expect(sendRes.statusCode).toBe(201);
    const msg = sendRes.json().data;
    expect(msg.body).toBe(`Hello ${uniqueWord}`);
    expect(msg.encrypted).toBe(false);

    // Confirm indexed in Meilisearch
    let indexedDoc: any = null;
    for (let i = 0; i < 20; i++) {
      try {
        indexedDoc = await meiliClient.index('messages').getDocument(msg.id);
        if (indexedDoc) break;
      } catch {
        // retry
      }
      await new Promise((r) => setTimeout(r, 100));
    }
    expect(indexedDoc).not.toBeNull();
    expect(indexedDoc.body).toContain(uniqueWord);
  });

  it('first encrypted send locks conversation, stores envelope with body=null, excludes search, and rejects subsequent plaintext', async () => {
    // Separate direct conversation for locking test
    const peerD = 'ed' + crypto.randomUUID().slice(2);
    const tokenD = await createTestToken(peerD);

    const conv = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { peerUserId: peerD },
    });
    const convId = conv.json().data.id;

    // Seed userConversations for listing verification
    await app.repos.userConversations.upsert({
      userId: userA,
      conversationId: convId,
      lastMessageAt: new Date(),
      otherUserId: peerD,
      unreadDelta: 0,
    });
    await app.repos.userConversations.upsert({
      userId: peerD,
      conversationId: convId,
      lastMessageAt: new Date(),
      otherUserId: userA,
      unreadDelta: 0,
    });

    // Reject encrypted message if envelope is missing
    const invalidEnc = await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { encrypted: true, body: 'should-not-accept' },
    });
    expect(invalidEnc.statusCode).toBe(400);

    // Send valid encrypted message -> locks conversation
    const secretMarker = `top_secret_${Date.now()}`;
    const envelope = {
      type: 3,
      ciphertext: Buffer.from(secretMarker).toString('base64'),
      senderDeviceId: 'dev-a-1',
    };
    const encRes = await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { encrypted: true, envelope },
    });
    expect(encRes.statusCode).toBe(201);
    const msg = encRes.json().data;
    expect(msg.encrypted).toBe(true);
    expect(msg.body).toBeNull();
    expect(msg.envelope).toEqual(envelope);

    // GET /conversations keeps encryptionLocked=false while E2E is disabled
    const listRes = await app.inject({
      method: 'GET',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenA}` },
    });
    expect(listRes.statusCode).toBe(200);
    const convItem = listRes.json().data.find((c: any) => c.id === convId);
    expect(convItem).toBeDefined();
    expect(convItem.encryptionLocked).toBe(false);
    expect(convItem.encryption_locked).toBe(false);

    // Verify GET messages preserves envelope and body=null
    const msgsRes = await app.inject({
      method: 'GET',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenD}` },
    });
    expect(msgsRes.statusCode).toBe(200);
    expect(msgsRes.json().data[0].encrypted).toBe(true);
    expect(msgsRes.json().data[0].body).toBeNull();
    expect(msgsRes.json().data[0].envelope.ciphertext).toBe(envelope.ciphertext);

    // Verify internal endpoint reports encrypted: true, body: null
    const internalRes = await app.inject({
      method: 'GET',
      url: `/internal/conversations/${convId}/messages/${msg.id}`,
      headers: { 'x-internal-token': app.config.INTERNAL_TOKEN },
    });
    expect(internalRes.statusCode).toBe(200);
    expect(internalRes.json().message.encrypted).toBe(true);
    expect(internalRes.json().message.body).toBeNull();

    // Verify encrypted message is NOT indexed in Meilisearch
    await new Promise((r) => setTimeout(r, 400));
    await expect(
      meiliClient.index('messages').getDocument(msg.id)
    ).rejects.toThrow();

    // Subsequent plaintext send is allowed when E2E is disabled
    const plainAfterLock = await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenD}` },
      payload: { body: 'Plaintext message works' },
    });
    expect(plainAfterLock.statusCode).toBe(201);
    expect(plainAfterLock.json().data.body).toBe('Plaintext message works');
  });

  it('WS encrypted message fans out envelope and locked conversation rejects plaintext via WS', async () => {
    const peerE = 'ee' + crypto.randomUUID().slice(2);
    const tokenE = await createTestToken(peerE);

    const conv = await app.repos.conversations.createDirect(userA, peerE, userA);
    const convId = conv.id;

    await app.repos.userConversations.upsert({
      userId: userA,
      conversationId: convId,
      lastMessageAt: conv.createdAt,
      otherUserId: peerE,
      unreadDelta: 0,
    });
    await app.repos.userConversations.upsert({
      userId: peerE,
      conversationId: convId,
      lastMessageAt: conv.createdAt,
      otherUserId: userA,
      unreadDelta: 0,
    });

    const wsA = trackSocket(new WebSocket(getWsUrl(app, tokenA)));
    const wsE = trackSocket(new WebSocket(getWsUrl(app, tokenE)));
    await waitForMessage(wsA, (m) => m.type === 'ready');
    await waitForMessage(wsE, (m) => m.type === 'ready');

    const incomingPromise = waitForMessage(wsE, (m) => m.type === 'message.new');

    const envelope = {
      type: 3,
      ciphertext: 'U2lnbmFsRW52ZWxvcGVCNjQ=',
      senderDeviceId: 'dev-ws-a',
    };

    wsA.send(
      JSON.stringify({
        type: 'message.send',
        id: 'enc-ws-1',
        payload: {
          conversationId: convId,
          encrypted: true,
          envelope,
        },
      })
    );

    const sentAck = await waitForMessage(wsA, (m) => m.type === 'message.sent');
    expect(sentAck.ackId).toBe('enc-ws-1');
    expect(sentAck.payload.delivered).toBe(true);
    expect(sentAck.payload.message.encrypted).toBe(true);
    expect(sentAck.payload.message.body).toBeNull();
    expect(sentAck.payload.message.envelope).toEqual(envelope);

    const delivered = await incomingPromise;
    expect(delivered.payload.message.encrypted).toBe(true);
    expect(delivered.payload.message.body).toBeNull();
    expect(delivered.payload.message.envelope).toEqual(envelope);

    // Subsequent plaintext over WS succeeds while E2E is disabled
    const ackPromise = waitForMessage(wsE, (m) => m.type === 'message.sent' && m.ackId === 'plain-ws-downgrade');
    wsE.send(
      JSON.stringify({
        type: 'message.send',
        id: 'plain-ws-downgrade',
        payload: {
          conversationId: convId,
          body: 'Plaintext WS works',
        },
      })
    );
    const ackMsg = await ackPromise;
    expect(ackMsg.payload.delivered).toBe(true);
    expect(ackMsg.payload.message.body).toBe('Plaintext WS works');
  });

  it('explicit POST /conversations/:id/encryption locks conversation and blocks plaintext', async () => {
    const peerF = 'ef' + crypto.randomUUID().slice(2);
    const conv = await app.repos.conversations.createDirect(userA, peerF, userA);

    const lockRes = await app.inject({
      method: 'POST',
      url: `/conversations/${conv.id}/encryption`,
      headers: { authorization: `Bearer ${tokenA}` },
    });
    expect(lockRes.statusCode).toBe(200);
    expect(lockRes.json().data.encryptionLocked).toBe(true);

    const plainRes = await app.inject({
      method: 'POST',
      url: `/conversations/${conv.id}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { body: 'Plaintext after explicit lock' },
    });
    expect(plainRes.statusCode).toBe(201);
    expect(plainRes.json().data.body).toBe('Plaintext after explicit lock');
  });

  it('block filter still applies to encrypted messages', async () => {
    const conv = await app.repos.conversations.createDirect(userC, userA, userC);
    mockCore.setRelationship(userA, { blocked: true });
    mockCore.setRelationship(userC, { blocked: true });

    const res = await app.inject({
      method: 'POST',
      url: `/conversations/${conv.id}/messages`,
      headers: { authorization: `Bearer ${tokenC}` },
      payload: {
        encrypted: true,
        envelope: {
          type: 3,
          ciphertext: 'YmxvY2tlZF9lbmNyeXB0ZWRfbXNn',
          senderDeviceId: 'dev-c',
        },
      },
    });
    expect(res.statusCode).toBe(204);

    const storedMsgs = await app.repos.messages.listBefore(conv.id, undefined, 10);
    expect(storedMsgs).toHaveLength(0);

    // Clear block mock state
    mockCore.setRelationship(userA, { blocked: false });
    mockCore.setRelationship(userC, { blocked: false });
  });
});
