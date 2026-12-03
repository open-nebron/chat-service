import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import crypto from 'node:crypto';
import type { FastifyInstance } from 'fastify';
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

describe('E2E-4 Group & Space Channel Encryption + Sender Keys', () => {
  let keyspaceContext: TestKeyspaceContext;
  let mockCore: MockCoreServer;
  let app: FastifyInstance;

  const owner = crypto.randomUUID();
  const memberB = crypto.randomUUID();
  const memberC = crypto.randomUUID();
  const outsider = crypto.randomUUID();

  let tokenOwner: string;
  let tokenB: string;
  let tokenC: string;
  let tokenOutsider: string;

  beforeAll(async () => {
    mockCore = await startMockCoreServer();
    keyspaceContext = await setupTestKeyspace();
    const res = await createRealTestApp(keyspaceContext, {
      CORE_URL: mockCore.url,
    });
    app = res.app;
    await app.listen({ port: 0, host: '127.0.0.1' });

    tokenOwner = await createTestToken(owner);
    tokenB = await createTestToken(memberB);
    tokenC = await createTestToken(memberC);
    tokenOutsider = await createTestToken(outsider);
  });

  afterAll(async () => {
    await app.close();
    await mockCore.close();
    await keyspaceContext.drop();
  });

  it('plaintext groups continue working unchanged (regression)', async () => {
    const createRes = await app.inject({
      method: 'POST',
      url: '/conversations/group',
      headers: { authorization: `Bearer ${tokenOwner}` },
      payload: { name: 'Plaintext Group', memberIds: [memberB] },
    });
    expect(createRes.statusCode).toBe(201);
    const groupId = createRes.json().data.id;

    const msgRes = await app.inject({
      method: 'POST',
      url: `/conversations/${groupId}/messages`,
      headers: { authorization: `Bearer ${tokenOwner}` },
      payload: { body: 'Plaintext hello group' },
    });
    expect(msgRes.statusCode).toBe(201);
    expect(msgRes.json().data.body).toBe('Plaintext hello group');
    expect(msgRes.json().data.encrypted).toBe(false);
  });

  it('distributes sender keys, fans out WS events & group envelopes, enforces non-member 403, and rotates on add/remove', async () => {
    const createRes = await app.inject({
      method: 'POST',
      url: '/conversations/group',
      headers: { authorization: `Bearer ${tokenOwner}` },
      payload: { name: 'E2E Encrypted Group', memberIds: [memberB] },
    });
    expect(createRes.statusCode).toBe(201);
    const groupId = createRes.json().data.id;

    const wsOwner = trackSocket(new WebSocket(getWsUrl(app, tokenOwner)));
    const wsB = trackSocket(new WebSocket(getWsUrl(app, tokenB)));
    await waitForMessage(wsOwner, (m) => m.type === 'ready');
    await waitForMessage(wsB, (m) => m.type === 'ready');

    // Listen for sender_key_dist on memberB's user channel
    const bDistPromise = waitForMessage(wsB, (m) => m.type === 'sender_key_dist');

    const distId1 = crypto.randomUUID();
    const distRes = await app.inject({
      method: 'POST',
      url: `/conversations/${groupId}/sender-keys`,
      headers: { authorization: `Bearer ${tokenOwner}` },
      payload: {
        distributionId: distId1,
        senderKeyId: distId1,
        envelopes: [
          {
            recipientUserId: memberB,
            envelope: {
              type: 3,
              ciphertext: 'cGFpcndpc2VfZGlzdF9mb3JfYg==',
              senderDeviceId: 'dev-owner-1',
            },
          },
        ],
      },
    });
    expect(distRes.statusCode).toBe(201);
    expect(distRes.json().data.distributionId).toBe(distId1);

    const wsDist = await bDistPromise;
    expect(wsDist.payload.conversationId).toBe(groupId);
    expect(wsDist.payload.distributionId).toBe(distId1);
    expect(wsDist.payload.envelope.ciphertext).toBe('cGFpcndpc2VfZGlzdF9mb3JfYg==');

    // Member B can also fetch via GET /conversations/:id/sender-keys
    const getKeysB = await app.inject({
      method: 'GET',
      url: `/conversations/${groupId}/sender-keys`,
      headers: { authorization: `Bearer ${tokenB}` },
    });
    expect(getKeysB.statusCode).toBe(200);
    expect(getKeysB.json().data).toHaveLength(1);
    expect(getKeysB.json().data[0].senderId).toBe(owner);

    // Non-member rejected with 403
    const getKeysOutsider = await app.inject({
      method: 'GET',
      url: `/conversations/${groupId}/sender-keys`,
      headers: { authorization: `Bearer ${tokenOutsider}` },
    });
    expect(getKeysOutsider.statusCode).toBe(403);

    // Send group_encrypted message -> locks conversation & fans out envelope via WS
    const msgFanoutPromise = waitForMessage(wsB, (m) => m.type === 'message.new');
    const grpSendRes = await app.inject({
      method: 'POST',
      url: `/conversations/${groupId}/messages`,
      headers: { authorization: `Bearer ${tokenOwner}` },
      payload: {
        encrypted: true,
        group_encrypted: true,
        envelope: {
          type: 'sender_key',
          ciphertext: 'c2VuZGVyX2tleV9jaXBoZXJ0ZXh0',
          senderDeviceId: 'dev-owner-1',
          distributionId: distId1,
        },
      },
    });
    expect(grpSendRes.statusCode).toBe(201);
    expect(grpSendRes.json().data.encrypted).toBe(true);
    expect(grpSendRes.json().data.group_encrypted).toBe(true);
    expect(grpSendRes.json().data.body).toBeNull();

    const wsMsg = await msgFanoutPromise;
    expect(wsMsg.payload.message.encrypted).toBe(true);
    expect(wsMsg.payload.message.body).toBeNull();
    expect(wsMsg.payload.message.envelope.ciphertext).toBe('c2VuZGVyX2tleV9jaXBoZXJ0ZXh0');

    // Add memberC -> emits rotation_required (member_added)
    const addRotPromise = waitForMessage(
      wsB,
      (m) => m.type === 'conversation.sender_key_rotation_required'
    );
    const addRes = await app.inject({
      method: 'POST',
      url: `/conversations/${groupId}/members`,
      headers: { authorization: `Bearer ${tokenOwner}` },
      payload: { userIds: [memberC] },
    });
    expect(addRes.statusCode).toBe(200);
    const rotAddEvt = await addRotPromise;
    expect(rotAddEvt.payload.reason).toBe('member_added');

    // Owner publishes distribution for memberC -> memberC sees it
    const distId2 = crypto.randomUUID();
    await app.inject({
      method: 'POST',
      url: `/conversations/${groupId}/sender-keys`,
      headers: { authorization: `Bearer ${tokenOwner}` },
      payload: {
        distributionId: distId2,
        envelopes: [
          {
            recipientUserId: memberC,
            envelope: {
              type: 3,
              ciphertext: 'bmV3X21lbWJlcl9zZW5kZXJfa2V5',
              senderDeviceId: 'dev-owner-1',
            },
          },
        ],
      },
    });
    const getKeysC = await app.inject({
      method: 'GET',
      url: `/conversations/${groupId}/sender-keys`,
      headers: { authorization: `Bearer ${tokenC}` },
    });
    expect(getKeysC.statusCode).toBe(200);
    expect(getKeysC.json().data[0].distributionId).toBe(distId2);

    // MemberB publishes key, then gets removed -> MemberB's server sender keys deleted & rotation emitted
    await app.inject({
      method: 'POST',
      url: `/conversations/${groupId}/sender-keys`,
      headers: { authorization: `Bearer ${tokenB}` },
      payload: {
        distributionId: crypto.randomUUID(),
        envelopes: [
          {
            recipientUserId: owner,
            envelope: { type: 3, ciphertext: 'Yl9zZW5kZXJfa2V5', senderDeviceId: 'dev-b' },
          },
        ],
      },
    });

    const remRotPromise = waitForMessage(
      wsOwner,
      (m) =>
        m.type === 'conversation.sender_key_rotation_required' &&
        m.payload.reason === 'member_removed'
    );
    const delRes = await app.inject({
      method: 'DELETE',
      url: `/conversations/${groupId}/members/${memberB}`,
      headers: { authorization: `Bearer ${tokenOwner}` },
    });
    expect(delRes.statusCode).toBe(204);
    const rotRemEvt = await remRotPromise;
    expect(rotRemEvt.payload.removedUserId).toBe(memberB);

    const remainingForOwner = await app.repos.senderKeys.listForRecipient(groupId, owner);
    expect(remainingForOwner.filter((x) => x.senderId === memberB)).toHaveLength(0);
  });

  it('block filter still applies inside encrypted group conversations', async () => {
    const blockedSender = crypto.randomUUID();
    const blockerPeer = crypto.randomUUID();
    const tokenBlocked = await createTestToken(blockedSender);
    const tokenBlocker = await createTestToken(blockerPeer);

    const createRes = await app.inject({
      method: 'POST',
      url: '/conversations/group',
      headers: { authorization: `Bearer ${tokenBlocker}` },
      payload: { name: 'Blocked Encrypted Group', memberIds: [blockedSender] },
    });
    const groupId = createRes.json().data.id;

    mockCore.setRelationship(blockedSender, { blocked: true });
    mockCore.setRelationship(blockerPeer, { blocked: true });

    const res = await app.inject({
      method: 'POST',
      url: `/conversations/${groupId}/messages`,
      headers: { authorization: `Bearer ${tokenBlocked}` },
      payload: {
        encrypted: true,
        group_encrypted: true,
        envelope: { type: 'sender_key', ciphertext: 'YmxvY2tlZF9ncnA=' },
      },
    });
    expect(res.statusCode).toBe(204);

    mockCore.setRelationship(blockedSender, { blocked: false });
    mockCore.setRelationship(blockerPeer, { blocked: false });
  });

  it('toggles Space channel encryption lock via /internal/spaces/:spaceId/encryption', async () => {
    const spaceId = 'space-' + crypto.randomUUID().slice(0, 8);
    const channelId = 'ch-' + crypto.randomUUID().slice(0, 8);

    const chRes = await app.inject({
      method: 'POST',
      url: '/internal/channels',
      headers: { 'x-internal-token': app.config.INTERNAL_TOKEN },
      payload: { spaceId, channelId, name: 'secret-room', encryptionLocked: true },
    });
    expect(chRes.statusCode).toBe(201);
    const convId = chRes.json().conversationId;
    expect(chRes.json().data.encryptionLocked).toBe(true);

    // Disable space encryption -> unlocks channel conversation
    const disableRes = await app.inject({
      method: 'POST',
      url: `/internal/spaces/${spaceId}/encryption`,
      headers: { 'x-internal-token': app.config.INTERNAL_TOKEN },
      payload: { enabled: false },
    });
    expect(disableRes.statusCode).toBe(200);
    expect(disableRes.json().updatedConversationIds).toContain(convId);

    const convAfterDisable = await app.repos.conversations.getById(convId);
    expect(convAfterDisable?.encryptionLocked).toBe(false);

    // Enable space encryption -> locks channel conversation
    const enableRes = await app.inject({
      method: 'POST',
      url: `/internal/spaces/${spaceId}/encryption`,
      headers: { 'x-internal-token': app.config.INTERNAL_TOKEN },
      payload: { enabled: true },
    });
    expect(enableRes.statusCode).toBe(200);
    const convAfterEnable = await app.repos.conversations.getById(convId);
    expect(convAfterEnable?.encryptionLocked).toBe(true);
  });
});
