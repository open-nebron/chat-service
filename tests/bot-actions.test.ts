import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import crypto from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import {
  setupTestKeyspace,
  createRealTestApp,
  type TestKeyspaceContext,
} from './test-helper.js';

describe('BOTS-ACT-3: Internal Bot Replies, DM Messages, Reactions & Threads', () => {
  let keyspaceContext: TestKeyspaceContext;
  let app: FastifyInstance;

  const botId = crypto.randomBytes(12).toString('hex'); // 24-char ObjectId
  const userId = crypto.randomBytes(12).toString('hex');
  const encryptedUserId = crypto.randomBytes(12).toString('hex');
  const headers = { 'x-internal-token': 'test-internal-token' };

  beforeAll(async () => {
    keyspaceContext = await setupTestKeyspace();
    const res = await createRealTestApp(keyspaceContext);
    app = res.app;
  });

  afterAll(async () => {
    await app.close();
    await keyspaceContext.drop();
  });

  it('supports bot inline replies (replyToId), reaction add/remove, threads, and direct DMs with E2E lock check', async () => {
    const chRes = await app.inject({
      method: 'POST',
      url: '/internal/channels',
      headers,
      payload: {
        spaceId: 'sp_bot_act3',
        channelId: 'ch_bot_act3',
        name: 'bot-arena',
      },
    });
    expect(chRes.statusCode).toBe(201);
    const convId = chRes.json().conversationId as string;

    const msg1Res = await app.inject({
      method: 'POST',
      url: `/internal/bot/channels/${convId}/messages`,
      headers,
      payload: {
        senderId: botId,
        content: 'Initial prompt',
        botName: 'HelperBot',
      },
    });
    expect(msg1Res.statusCode).toBe(201);
    const msg1Id = msg1Res.json().data.id as string;

    // Reply with replyToId
    const replyRes = await app.inject({
      method: 'POST',
      url: `/internal/bot/channels/${convId}/messages`,
      headers,
      payload: {
        senderId: botId,
        content: 'Reply inline',
        replyToId: msg1Id,
      },
    });
    expect(replyRes.statusCode).toBe(201);
    const replyData = replyRes.json().data;
    expect(replyData.replyToId).toBe(msg1Id);
    expect(replyData.message_reference).toEqual({ message_id: msg1Id });
    expect(replyData.replyTo?.id).toBe(msg1Id);
    expect(replyData.replyTo?.body).toBe('Initial prompt');

    // Add & remove reaction
    const reactAdd = await app.inject({
      method: 'PUT',
      url: `/internal/bot/channels/${convId}/messages/${msg1Id}/reactions/%2B1`,
      headers,
      payload: { senderId: botId },
    });
    expect(reactAdd.statusCode).toBe(204);

    const reactDel = await app.inject({
      method: 'DELETE',
      url: `/internal/bot/channels/${convId}/messages/${msg1Id}/reactions/%2B1`,
      headers,
      payload: { senderId: botId },
    });
    expect(reactDel.statusCode).toBe(204);

    // Create thread
    const threadRes = await app.inject({
      method: 'POST',
      url: `/internal/bot/channels/${convId}/messages/${msg1Id}/threads`,
      headers,
      payload: { senderId: botId, name: 'Support Ticket' },
    });
    expect(threadRes.statusCode).toBe(201);
    expect(threadRes.json().thread.title).toBe('Support Ticket');

    // Send DM from bot to user
    const dmRes = await app.inject({
      method: 'POST',
      url: `/internal/bot/users/${userId}/messages`,
      headers,
      payload: {
        senderId: botId,
        content: 'Here is your private verification code: 1234',
        botName: 'HelperBot',
      },
    });
    expect(dmRes.statusCode).toBe(201);
    const dmConvId = dmRes.json().conversationId as string;
    expect(dmConvId).toBeTruthy();
    expect(dmRes.json().data.content).toBe('Here is your private verification code: 1234');

    // Locked E2E DM must reject with 403 channel_encrypted
    const encConv = await (app as any).repos.conversations.createDirect(
      encryptedUserId,
      botId,
      encryptedUserId,
      'active'
    );
    await (app as any).repos.conversations.setEncryptionLocked(encConv.id, true);

    const blockedDm = await app.inject({
      method: 'POST',
      url: `/internal/bot/users/${encryptedUserId}/messages`,
      headers,
      payload: {
        senderId: botId,
        content: 'Should not deliver into locked E2E DM',
      },
    });
    expect(blockedDm.statusCode).toBe(403);
    expect(blockedDm.json().error.code).toBe('channel_encrypted');
  });
});
