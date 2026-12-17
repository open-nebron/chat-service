import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import crypto from 'node:crypto';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import cassandra from 'cassandra-driver';
import { DEFAULT_EVERYONE_PERMISSIONS } from '@nebron/permissions';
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
import { toCassandraUuid } from '../src/lib/conversation-id.js';

describe('STAGE AUTOE2E-1: Default-On E2E & Degraded Fallback (Server)', () => {
  let keyspaceContext: TestKeyspaceContext;
  let mockCore: MockCoreServer;
  let mockSpacesServer: http.Server;
  let app: FastifyInstance;
  let redis: Redis;

  const userKeyedA = crypto.randomUUID();
  const userKeyedB = crypto.randomUUID();
  const userNoKeysC = crypto.randomUUID();

  let tokenA: string;
  let tokenB: string;
  let tokenC: string;

  const spaceId = 'space_e2e_default_1';
  const textChannelId = 'chan_text_e2e_1';
  let spaceMembersList: string[] = [];

  beforeAll(async () => {
    mockCore = await startMockCoreServer();
    mockCore.setKeyStatus(userKeyedA, true);
    mockCore.setKeyStatus(userKeyedB, true);
    mockCore.setKeyStatus(userNoKeysC, false);

    spaceMembersList = [userKeyedA, userKeyedB];

    mockSpacesServer = http.createServer((req, res) => {
      const urlPath = req.url || '';
      const permMatch = urlPath.match(/\/spaces\/([^/]+)\/channels\/([^/]+)\/permissions\/([^/?]+)/);
      if (permMatch) {
        const uid = decodeURIComponent(permMatch[3]);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            userId: uid,
            spaceId: permMatch[1],
            channelId: permMatch[2],
            isMember: spaceMembersList.includes(uid),
            permissions: DEFAULT_EVERYONE_PERMISSIONS.toString(),
          })
        );
        return;
      }

      const chanMatch = urlPath.match(/\/internal\/spaces\/([^/]+)\/channels\/([^/?]+)/);
      if (chanMatch) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            id: chanMatch[2],
            spaceId: chanMatch[1],
            kind: 'text',
            slowModeSeconds: 0,
            conversationId: null,
          })
        );
        return;
      }

      const memMatch = urlPath.match(/\/internal\/spaces\/([^/]+)\/member-ids/);
      if (memMatch) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ memberIds: spaceMembersList }));
        return;
      }

      res.writeHead(404).end();
    });

    await new Promise<void>((resolve) => mockSpacesServer.listen(0, '127.0.0.1', resolve));
    const spacesPort = (mockSpacesServer.address() as AddressInfo).port;
    const mockSpacesUrl = `http://127.0.0.1:${spacesPort}`;

    keyspaceContext = await setupTestKeyspace();
    const res = await createRealTestApp(keyspaceContext, {
      CORE_URL: mockCore.url,
      SPACES_URL: mockSpacesUrl,
    });
    app = res.app;
    redis = res.redis;
    await app.listen({ port: 0, host: '127.0.0.1' });

    tokenA = await createTestToken(userKeyedA);
    tokenB = await createTestToken(userKeyedB);
    tokenC = await createTestToken(userNoKeysC);
  });

  afterAll(async () => {
    await app.close();
    await new Promise<void>((resolve) => mockSpacesServer.close(() => resolve()));
    await mockCore.close();
    await keyspaceContext.drop();
  });

  it('allows plaintext in DM even when peer has published keys (E2E enforcement disabled)', async () => {
    const convRes = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { peerUserId: userKeyedB },
    });
    expect(convRes.statusCode).toBe(200);
    expect(convRes.json().data.encryptionLocked).toBe(false);
    const convId = convRes.json().data.id;

    // HTTP plaintext succeeds without encryption_required error
    const plainRes = await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { body: 'Unencrypted DM attempt' },
    });
    expect(plainRes.statusCode).toBe(201);
    expect(plainRes.json().data.encrypted).toBe(false);
    expect(plainRes.json().data.encryptionStatus).toBe('plaintext');
    expect(plainRes.json().data.body).toBe('Unencrypted DM attempt');

    // WS plaintext also succeeds
    const wsA = trackSocket(new WebSocket(getWsUrl(app, tokenA)));
    await waitForMessage(wsA, (m) => m.type === 'ready');
    const sentPromise = waitForMessage(wsA, (m) => m.type === 'message.sent' && m.ackId === 'ws-plain-dm');
    wsA.send(
      JSON.stringify({
        type: 'message.send',
        id: 'ws-plain-dm',
        payload: { conversationId: convId, body: 'WS unencrypted attempt' },
      })
    );
    const wsSent = await sentPromise;
    expect(wsSent.payload.delivered).toBe(true);
    expect(wsSent.payload.message.body).toBe('WS unencrypted attempt');
    wsA.close();
  });

  it('accepts plaintext in DM with encryption_status=plaintext when peer lacks keys', async () => {
    const convRes = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { peerUserId: userNoKeysC },
    });
    expect(convRes.statusCode).toBe(200);
    expect(convRes.json().data.encryptionLocked).toBe(false);
    const convId = convRes.json().data.id;

    const plainRes = await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { body: 'Fallback plaintext until C updates' },
    });
    expect(plainRes.statusCode).toBe(201);
    const msg = plainRes.json().data;
    expect(msg.encrypted).toBe(false);
    expect(msg.encryptionStatus).toBe('plaintext');
    expect(msg.body).toBe('Fallback plaintext until C updates');
    expect(msg.recipientEncryption).toEqual([{ userId: userNoKeysC, encrypted: false }]);
  });

  it('accepts ciphertext with encryption_status=encrypted', async () => {
    const convRes = await app.inject({
      method: 'POST',
      url: '/conversations',
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { peerUserId: userKeyedB },
    });
    const convId = convRes.json().data.id;

    const encRes = await app.inject({
      method: 'POST',
      url: `/conversations/${convId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: {
        encrypted: true,
        envelope: {
          type: 3,
          ciphertext: Buffer.from('cipher-payload').toString('base64'),
          senderDeviceId: 'dev-a-1',
        },
      },
    });
    expect(encRes.statusCode).toBe(201);
    const msg = encRes.json().data;
    expect(msg.encrypted).toBe(true);
    expect(msg.encryptionStatus).toBe('encrypted');
    expect(msg.body).toBeNull();
  });

  it('handles mixed group as status=partial with recipientEncryption populated and auto-upgrades when missing member publishes keys', async () => {
    const createRes = await app.inject({
      method: 'POST',
      url: '/conversations/group',
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { name: 'Degraded E2E Group', memberIds: [userKeyedB, userNoKeysC] },
    });
    expect(createRes.statusCode).toBe(201);
    const groupId = createRes.json().data.id;

    // Mixed send: encrypted envelope for B + plaintext fallback for C
    const partialRes = await app.inject({
      method: 'POST',
      url: `/conversations/${groupId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: {
        body: 'Hello team (mixed)',
        encrypted: true,
        group_encrypted: true,
        envelope: {
          type: 'sender_key',
          ciphertext: Buffer.from('sender-key-cipher').toString('base64'),
          senderDeviceId: 'dev-a-1',
          distributionId: crypto.randomUUID(),
        },
        recipientEncryption: [
          { userId: userKeyedB, encrypted: true },
          { userId: userNoKeysC, encrypted: false },
        ],
      },
    });
    expect(partialRes.statusCode).toBe(201);
    const partialMsg = partialRes.json().data;
    expect(partialMsg.encryptionStatus).toBe('partial');
    expect(partialMsg.body).toBe('Hello team (mixed)');
    expect(partialMsg.recipientEncryption).toEqual([
      { userId: userKeyedB, encrypted: true },
      { userId: userNoKeysC, encrypted: false },
    ]);

    // Historical pre-migration NULL encryption_status row remains readable as plaintext
    const legacyId = cassandra.types.TimeUuid.now();
    await app.scylla.execute(
      `INSERT INTO "${keyspaceContext.keyspace}".messages (conversation_id, message_id, sender_id, body, created_at, deleted, encrypted) VALUES (?, ?, ?, ?, ?, ?, ?)`,
      [
        cassandra.types.Uuid.fromString(groupId),
        legacyId,
        toCassandraUuid(userKeyedA),
        'Pre-migration plaintext message',
        new Date(Date.now() - 60_000),
        false,
        false,
      ],
      { prepare: true }
    );

    const historyRes = await app.inject({
      method: 'GET',
      url: `/conversations/${groupId}/messages`,
      headers: { authorization: `Bearer ${tokenC}` },
    });
    expect(historyRes.statusCode).toBe(200);
    const msgs = historyRes.json().data as any[];
    const legacyRow = msgs.find((m) => m.id === legacyId.toString());
    expect(legacyRow).toBeDefined();
    expect(legacyRow.body).toBe('Pre-migration plaintext message');
    expect(legacyRow.encryptionStatus).toBe('plaintext');

    // Member C later publishes keys -> plaintext still accepted when E2E is disabled
    mockCore.setKeyStatus(userNoKeysC, true);
    await redis.del(`e2e:keys:${userNoKeysC}`);

    const plainUpgradeAttempt = await app.inject({
      method: 'POST',
      url: `/conversations/${groupId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { body: 'Plaintext still works' },
    });
    expect(plainUpgradeAttempt.statusCode).toBe(201);
    expect(plainUpgradeAttempt.json().data.encryptionStatus).toBe('plaintext');
    expect(plainUpgradeAttempt.json().data.body).toBe('Plaintext still works');

    const fullEncRes = await app.inject({
      method: 'POST',
      url: `/conversations/${groupId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: {
        encrypted: true,
        group_encrypted: true,
        envelope: {
          type: 'sender_key',
          ciphertext: Buffer.from('upgraded-group-cipher').toString('base64'),
          senderDeviceId: 'dev-a-1',
          distributionId: crypto.randomUUID(),
        },
      },
    });
    expect(fullEncRes.statusCode).toBe(201);
    expect(fullEncRes.json().data.encryptionStatus).toBe('encrypted');
    expect(fullEncRes.json().data.body).toBeNull();
  });

  it('allows plaintext in Space text channels when E2E is disabled', async () => {
    const chRes = await app.inject({
      method: 'POST',
      url: '/internal/channels',
      headers: { 'x-internal-token': app.config.INTERNAL_TOKEN },
      payload: { spaceId, channelId: textChannelId, name: 'general' },
    });
    expect(chRes.statusCode).toBe(201);
    const channelConvId = chRes.json().conversationId;

    const plainRes = await app.inject({
      method: 'POST',
      url: `/conversations/${channelConvId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: { body: 'Unencrypted channel message' },
    });
    expect(plainRes.statusCode).toBe(201);
    expect(plainRes.json().data.encryptionStatus).toBe('plaintext');
    expect(plainRes.json().data.body).toBe('Unencrypted channel message');

    // Encrypted message succeeds with encryptionStatus=encrypted
    const encRes = await app.inject({
      method: 'POST',
      url: `/conversations/${channelConvId}/messages`,
      headers: { authorization: `Bearer ${tokenA}` },
      payload: {
        encrypted: true,
        group_encrypted: true,
        envelope: {
          type: 'sender_key',
          ciphertext: Buffer.from('channel-cipher').toString('base64'),
          senderDeviceId: 'dev-a-1',
          distributionId: crypto.randomUUID(),
        },
      },
    });
    expect(encRes.statusCode).toBe(201);
    expect(encRes.json().data.encryptionStatus).toBe('encrypted');
    expect(encRes.json().data.body).toBeNull();
  });
});
