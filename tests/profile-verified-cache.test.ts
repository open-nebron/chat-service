import { describe, it, expect, beforeEach } from 'vitest';
import { RedisStreamEventConsumer } from '../src/modules/events/consumer.js';

describe('chat-service profile verified cache (B1-1)', () => {
  const store = new Map<string, string>();
  const fakeRedis = {
    get: async (k: string) => store.get(k) ?? null,
    set: async (k: string, v: string) => {
      store.set(k, v);
      return 'OK';
    },
    del: async (k: string) => (store.delete(k) ? 1 : 0),
    publish: async () => 0,
  } as any;

  let consumer: RedisStreamEventConsumer;

  beforeEach(() => {
    store.clear();
    consumer = new RedisStreamEventConsumer({ redisUrl: 'redis://localhost:6379' });
    (consumer as any).redis = fakeRedis;
  });

  it('caches verified boolean on core.profile.updated and updates on verified/unverified events', async () => {
    await (consumer as any).processMessage('1-0', [
      'type',
      'core.profile.updated',
      'payload',
      JSON.stringify({
        userId: 'user-1',
        username: 'alice',
        name: 'Alice',
        avatarUrl: null,
        verified: true,
        updatedAt: '2026-11-30T15:00:00.000Z',
      }),
    ]);

    const cached = JSON.parse(store.get('profile:user-1')!);
    expect(cached.verified).toBe(true);

    await (consumer as any).processMessage('2-0', [
      'type',
      'core.user.unverified',
      'payload',
      JSON.stringify({
        userId: 'user-1',
        by: 'admin-1',
        at: '2026-11-30T15:05:00.000Z',
      }),
    ]);

    const afterUnverify = JSON.parse(store.get('profile:user-1')!);
    expect(afterUnverify.verified).toBe(false);

    await (consumer as any).processMessage('3-0', [
      'type',
      'core.user.verified',
      'payload',
      JSON.stringify({
        userId: 'user-1',
        category: 'creator',
        verifiedBy: 'admin-1',
        at: '2026-11-30T15:06:00.000Z',
      }),
    ]);

    const afterVerify = JSON.parse(store.get('profile:user-1')!);
    expect(afterVerify.verified).toBe(true);
  });
});
