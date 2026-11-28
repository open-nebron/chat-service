import type { Redis } from 'ioredis';

/**
 * Records daily message counts and rolling live Redis counters:
 * - live:messages_last_minute (60s sorted set)
 * - live:active_conversations (5m sorted set)
 */
export async function recordMessageLiveStats(
  redis: Redis,
  conversationId: string,
  messageId: string,
  now: Date = new Date()
): Promise<void> {
  try {
    const today = now.toISOString().slice(0, 10);
    const dailyKey = `stats:messages:${today}`;
    await redis.incr(dailyKey);
    await redis.expire(dailyKey, 86400 * 7);

    if (typeof redis.zadd === 'function') {
      const nowMs = now.getTime();
      await redis.zadd('live:messages_last_minute', nowMs, `${nowMs}:${messageId}`);
      await redis.zremrangebyscore('live:messages_last_minute', 0, nowMs - 60_000);
      await redis.expire('live:messages_last_minute', 300);

      await redis.zadd('live:active_conversations', nowMs, conversationId);
      await redis.zremrangebyscore('live:active_conversations', 0, nowMs - 300_000);
      await redis.expire('live:active_conversations', 600);
    }
  } catch {
    // Non-blocking stats counter
  }
}
