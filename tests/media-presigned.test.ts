import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'node:http';
import crypto from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import {
  setupTestKeyspace,
  createRealTestApp,
  createTestToken,
  type TestKeyspaceContext,
} from './test-helper.js';
import type { MediaR2Adapter } from '../src/routes/media.js';

describe('STAGE 1: Presigned R2 Uploads, Zenuxs Quota Ledger & Delete Flow', () => {
  let keyspaceContext: TestKeyspaceContext;
  let app: FastifyInstance;
  let redis: Redis;
  let mockZenuxsServer: http.Server;
  let mockZenuxsUrl = '';

  const userA = 'ea111111-1111-4111-8111-111111111111';
  const userB = 'eb222222-2222-4222-8222-222222222222';
  const hmacSecret = 'test-zenuxs-hmac-secret';

  const r2Objects = new Map<string, { size: number; mimeType: string }>();
  const reservedLog: Array<{ userId: string; bytes: number }> = [];
  const refundedLog: Array<{ userId: string; bytes: number }> = [];
  let forceQuotaExceeded = false;
  const zenuxsUserIdA = '68f1c2a4b5d6e7f8091a2b3c';

  const mockR2: MediaR2Adapter = {
    generateKey: (userId, mimeType, isEncrypted) =>
      `chat-media/${userId}/test-${crypto.randomUUID()}.${isEncrypted ? 'enc' : mimeType === 'video/mp4' ? 'mp4' : 'bin'}`,
    createPresignedPutUrl: async (fileKey) => `http://127.0.0.1:9000/nebron-media/${fileKey}?X-Amz-Signature=mock`,
    createPresignedGetUrl: async (fileKey) => `http://127.0.0.1:9000/nebron-media/${fileKey}?X-Amz-Get=mock`,
    headObject: async (fileKey) => {
      const obj = r2Objects.get(fileKey);
      return obj ? { contentLength: obj.size } : null;
    },
    deleteObject: async (fileKey) => {
      r2Objects.delete(fileKey);
    },
  };

  beforeAll(async () => {
    mockZenuxsServer = http.createServer((req, res) => {
      let body = '';
      req.on('data', (chunk) => {
        body += chunk;
      });
      req.on('end', () => {
        const serviceId = String(req.headers['x-zenuxs-service'] || '');
        const ts = String(req.headers['x-zenuxs-timestamp'] || '');
        const userHeader = String(req.headers['x-zenuxs-user'] || '');
        const sig = String(req.headers['x-zenuxs-signature'] || '');
        const bodyHash = crypto.createHash('sha256').update(body || JSON.stringify({})).digest('hex');
        const expected = crypto
          .createHmac('sha256', hmacSecret)
          .update(`${serviceId}\n${ts}\n${userHeader}\n${bodyHash}`)
          .digest('hex');

        if (!ts || sig !== expected) {
          res.writeHead(401, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'invalid_hmac' }));
          return;
        }

        if (req.url === '/internal/quota/reserve' && req.method === 'POST') {
          if (forceQuotaExceeded) {
            res.writeHead(413, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: 'quota_exceeded' }));
            return;
          }
          const parsed = JSON.parse(body);
          reservedLog.push({ userId: parsed.userId, bytes: parsed.bytes });
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ ok: true, usedBytes: parsed.bytes, limitBytes: 5_000_000_000 }));
          return;
        }

        if (req.url === '/internal/quota/refund' && req.method === 'POST') {
          const parsed = JSON.parse(body);
          refundedLog.push({ userId: parsed.userId, bytes: parsed.bytes });
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ ok: true }));
          return;
        }

        if (req.url?.startsWith('/zenuxs-storage/subscription') && req.method === 'GET') {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(
            JSON.stringify({
              limitBytes: 5 * 1024 * 1024 * 1024,
              totalUsedBytes: 150 * 1024 * 1024,
              remainingBytes: 5 * 1024 * 1024 * 1024 - 150 * 1024 * 1024,
              breakdown: {
                driveBytes: 100 * 1024 * 1024,
                nebronBytes: 50 * 1024 * 1024,
                otherBytes: 0,
              },
              planName: 'Pro',
            })
          );
          return;
        }

        if (req.url?.startsWith('/zenuxs-storage/files') && req.method === 'POST') {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(
            JSON.stringify({
              files: [
                {
                  id: 'drive-file-1',
                  name: 'vacation.png',
                  size: 2048000,
                  mimeType: 'image/png',
                  updatedAt: '2026-12-10T10:00:00.000Z',
                },
              ],
            })
          );
          return;
        }

        res.writeHead(404);
        res.end();
      });
    });

    await new Promise<void>((resolve) => mockZenuxsServer.listen(0, '127.0.0.1', resolve));
    const addr = mockZenuxsServer.address() as { port: number };
    mockZenuxsUrl = `http://127.0.0.1:${addr.port}`;

    keyspaceContext = await setupTestKeyspace();
    const testApp = await createRealTestApp(
      keyspaceContext,
      {
        ZENUXS_ACCOUNT_URL: mockZenuxsUrl,
        ZENUXS_HMAC_SECRET: hmacSecret,
      },
      {
        mediaR2: mockR2,
      }
    );
    app = testApp.app;
    redis = testApp.redis;
  });

  afterAll(async () => {
    await app.close();
    await redis.quit().catch(() => {});
    await keyspaceContext.drop();
    await new Promise<void>((resolve) => mockZenuxsServer.close(() => resolve()));
  });

  it('reserves quota with HMAC using zenuxsUserId, confirms R2 upload to ScyllaDB, and refunds on message delete', async () => {
    const tokenA = await createTestToken(userA, { email: 'alice@example.com', zenuxsUserId: zenuxsUserIdA });
    const conv = await app.repos.conversations.createDirect(userA, userB, userA);

    // 1. Reserve
    const reserveRes = await app.inject({
      method: 'POST',
      url: '/media/reserve',
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: { fileSize: 10240, mimeType: 'video/mp4', isEncrypted: true },
    });
    expect(reserveRes.statusCode).toBe(200);
    const { uploadUrl, fileKey } = reserveRes.json();
    expect(uploadUrl).toContain(fileKey);
    expect(reservedLog).toContainEqual({ userId: zenuxsUserIdA, bytes: 10240 });

    // 2. Confirm before object exists in R2 -> 404
    const missingRes = await app.inject({
      method: 'POST',
      url: '/media/confirm',
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: {
        fileKey,
        fileSize: 10240,
        mimeType: 'video/mp4',
        isEncrypted: true,
        conversationId: conv.id,
      },
    });
    expect(missingRes.statusCode).toBe(404);

    // 3. Simulate direct PUT to R2, then confirm
    r2Objects.set(fileKey, { size: 10240, mimeType: 'video/mp4' });
    const confirmRes = await app.inject({
      method: 'POST',
      url: '/media/confirm',
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: {
        fileKey,
        fileSize: 10240,
        mimeType: 'video/mp4',
        isEncrypted: true,
        conversationId: conv.id,
      },
    });
    expect(confirmRes.statusCode).toBe(201);
    const { message } = confirmRes.json();
    expect(message.fileKey).toBe(fileKey);
    expect(message.fileSize).toBe(10240);
    expect(message.mimeType).toBe('video/mp4');
    expect(message.isEncrypted).toBe(true);

    // Verify stored in ScyllaDB
    const stored = await app.repos.messages.getById(conv.id, message.id);
    expect(stored?.fileKey).toBe(fileKey);
    expect(stored?.fileSize).toBe(10240);
    expect(stored?.mimeType).toBe('video/mp4');
    expect(stored?.isEncrypted).toBe(true);

    // Verify indexed in user_media_library for both sender and receiver
    const senderEntries = await app.mediaLibrary!.listByUser(userA);
    expect(senderEntries).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          userId: userA,
          fileKey,
          fileSize: 10240,
          mimeType: 'video/mp4',
          mediaType: 'video',
          conversationId: conv.id,
          messageId: message.id,
        }),
      ])
    );
    const receiverEntries = await app.mediaLibrary!.listByUser(userB);
    expect(receiverEntries).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          userId: userB,
          fileKey,
          mediaType: 'video',
        }),
      ])
    );

    // 4. Delete message -> deletes from R2 + refunds quota
    const delRes = await app.inject({
      method: 'DELETE',
      url: `/conversations/${conv.id}/messages/${message.id}`,
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(delRes.statusCode).toBe(204);
    expect(r2Objects.has(fileKey)).toBe(false);
    expect(refundedLog).toContainEqual({ userId: zenuxsUserIdA, bytes: 10240 });
  });

  it('returns 400 if zenuxsUserId is null, 413 when quota exceeded, supports /media/refund, and proxies /media/quota', async () => {
    const legacyToken = await createTestToken(userA, { email: 'alice@example.com', zenuxsUserId: null });
    const legacyRes = await app.inject({
      method: 'POST',
      url: '/media/reserve',
      headers: { Authorization: `Bearer ${legacyToken}` },
      payload: { fileSize: 1024, mimeType: 'image/png', isEncrypted: false },
    });
    expect(legacyRes.statusCode).toBe(400);

    const tokenA = await createTestToken(userA, { email: 'alice@example.com', zenuxsUserId: zenuxsUserIdA });

    forceQuotaExceeded = true;
    const res413 = await app.inject({
      method: 'POST',
      url: '/media/reserve',
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: { fileSize: 999999, mimeType: 'image/png', isEncrypted: false },
    });
    expect(res413.statusCode).toBe(413);
    forceQuotaExceeded = false;

    const fakeKey = `chat-media/${userA}/abort-test.png`;
    r2Objects.set(fakeKey, { size: 4096, mimeType: 'image/png' });
    const refundRes = await app.inject({
      method: 'POST',
      url: '/media/refund',
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: { fileKey: fakeKey, fileSize: 4096 },
    });
    expect(refundRes.statusCode).toBe(200);
    expect(r2Objects.has(fakeKey)).toBe(false);
    expect(refundedLog).toContainEqual({ userId: zenuxsUserIdA, bytes: 4096 });

    const quotaRes = await app.inject({
      method: 'GET',
      url: '/media/quota',
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(quotaRes.statusCode).toBe(200);
    expect(quotaRes.json()).toMatchObject({
      limitBytes: 5 * 1024 * 1024 * 1024,
      totalUsedBytes: 150 * 1024 * 1024,
      remainingBytes: 5 * 1024 * 1024 * 1024 - 150 * 1024 * 1024,
      breakdown: {
        driveBytes: 100 * 1024 * 1024,
        nebronBytes: 50 * 1024 * 1024,
        otherBytes: 0,
      },
    });
  });

  it('lists, filters, sorts, and deletes media in /media/library and proxies /media/zenuxs-drive', async () => {
    const tokenA = await createTestToken(userA, { email: 'alice@example.com', zenuxsUserId: zenuxsUserIdA });
    const conv = await app.repos.conversations.createDirect(userA, userB, userA);

    // Seed two media items: an image (5 KB) and a video (20 KB)
    const imgReserve = await app.inject({
      method: 'POST',
      url: '/media/reserve',
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: { fileSize: 5120, mimeType: 'image/png', isEncrypted: false },
    });
    const imgKey = imgReserve.json().fileKey as string;
    r2Objects.set(imgKey, { size: 5120, mimeType: 'image/png' });
    await app.inject({
      method: 'POST',
      url: '/media/confirm',
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: {
        fileKey: imgKey,
        fileSize: 5120,
        mimeType: 'image/png',
        isEncrypted: false,
        conversationId: conv.id,
      },
    });

    const vidReserve = await app.inject({
      method: 'POST',
      url: '/media/reserve',
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: { fileSize: 20480, mimeType: 'video/mp4', isEncrypted: false },
    });
    const vidKey = vidReserve.json().fileKey as string;
    r2Objects.set(vidKey, { size: 20480, mimeType: 'video/mp4' });
    const vidConfirm = await app.inject({
      method: 'POST',
      url: '/media/confirm',
      headers: { Authorization: `Bearer ${tokenA}` },
      payload: {
        fileKey: vidKey,
        fileSize: 20480,
        mimeType: 'video/mp4',
        isEncrypted: false,
        conversationId: conv.id,
      },
    });
    const vidMessageId = vidConfirm.json().message.id as string;

    // 1. Filter by type=video
    const vidListRes = await app.inject({
      method: 'GET',
      url: '/media/library?type=video&sort=size',
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(vidListRes.statusCode).toBe(200);
    const vidList = vidListRes.json();
    expect(vidList.totalCount).toBeGreaterThanOrEqual(1);
    expect(vidList.items.every((i: any) => i.mediaType === 'video')).toBe(true);

    // 2. Delete video from library -> deletes from R2, refunds quota, removes from library, marks message [media deleted]
    const delLibRes = await app.inject({
      method: 'DELETE',
      url: `/media/library/${vidKey}`,
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(delLibRes.statusCode).toBe(200);
    expect(delLibRes.json()).toMatchObject({ ok: true, fileKey: vidKey, refundedBytes: 20480 });
    expect(r2Objects.has(vidKey)).toBe(false);
    expect(refundedLog).toContainEqual({ userId: zenuxsUserIdA, bytes: 20480 });

    const updatedMsg = await app.repos.messages.getById(conv.id, vidMessageId);
    expect(updatedMsg?.body).toBe('[media deleted]');
    expect(updatedMsg?.fileKey).toBeNull();

    const afterEntries = await app.mediaLibrary!.listByUser(userA);
    expect(afterEntries.some((e) => e.fileKey === vidKey)).toBe(false);

    // 3. Proxy /media/zenuxs-drive
    const driveRes = await app.inject({
      method: 'GET',
      url: '/media/zenuxs-drive',
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(driveRes.statusCode).toBe(200);
    expect(driveRes.json()).toMatchObject({
      connected: true,
      files: [expect.objectContaining({ id: 'drive-file-1', name: 'vacation.png' })],
    });
  });
});
