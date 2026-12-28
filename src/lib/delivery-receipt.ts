import { randomUUID } from 'node:crypto';
import type { Redis } from 'ioredis';
import { AppError } from './errors.js';

// Reserve a client ID across tabs and reloads. Never cache the body or envelope here.
export async function insertOnce<T extends { id: string; createdAt: Date }>(
  redis: Redis,
  userId: string,
  conversationId: string,
  clientId: string | undefined,
  insert: () => Promise<T>
) {
  if (!clientId) return { message: await insert() };
  const key = 'chat:receipt:' + JSON.stringify([userId, conversationId, clientId]);
  const claim = 'pending:' + randomUUID();
  if (!(await redis.set(key, claim, 'EX', 60, 'NX'))) {
    const record = await redis.get(key);
    if (!record || record.startsWith('pending:')) {
      throw new AppError('delivery_pending', 'Message delivery is in progress', 409);
    }
    const { id, createdAt } = JSON.parse(record);
    return { receipt: { id, createdAt, conversationId, senderId: userId, clientId } };
  }
  // Keep a short lease on ambiguous DB timeouts, then allow a retry.
  const message = await insert();
  const receipt = JSON.stringify({ id: message.id, createdAt: message.createdAt });
  await redis.eval(
    "if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('SET',KEYS[1],ARGV[2],'EX',604800) end",
    1, key, claim, receipt
  );
  return { message };
}
