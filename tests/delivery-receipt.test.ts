import { Redis } from 'ioredis';
import { expect, it, vi } from 'vitest';
import { insertOnce } from '../src/lib/delivery-receipt.js';

it.skipIf(!process.env.TEST_SCHEDULE_SOCKET)('deduplicates concurrent and replayed sends by user and thread', async () => {
  const redis = new Redis({ path: process.env.TEST_SCHEDULE_SOCKET });
  const insert = vi.fn(async () => ({ id: 'msg', createdAt: new Date(), body: 'private' }));
  const send = (user = 'alice', thread = 'chat') => insertOnce(redis,user,thread,'c1',insert);
  try {
    const results = await Promise.allSettled([send(),send()]);
    expect(results.some(result => result.status === 'fulfilled')).toBe(true);
    const replay = await send();
    expect(replay.receipt?.id).toBe('msg');
    expect(replay.receipt).not.toHaveProperty('body');
    expect(insert).toHaveBeenCalledTimes(1);
    await send('bob');
    await send('alice','other');
    expect(insert).toHaveBeenCalledTimes(3);
  } finally {
    redis.disconnect();
  }
});
