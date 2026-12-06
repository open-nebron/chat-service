import type { Redis } from 'ioredis';

const KEY_STATUS_CACHE_PREFIX = 'e2e:keys:';
const KEY_TRUE_TTL_SECONDS = 15;

export function keyStatusCacheKey(userId: string): string {
  return `${KEY_STATUS_CACHE_PREFIX}${userId}`;
}

export async function invalidateUserKeyStatusCache(
  redis: Redis | undefined,
  userId: string
): Promise<void> {
  if (!redis || !userId) return;
  try {
    await redis.del(keyStatusCacheKey(userId));
  } catch {
    // Cache invalidation is best-effort
  }
}

/**
 * Checks whether each userId has at least one published E2E key bundle via core-backend.
 * Caches positive key status briefly (15s) and omits caching negative results so users who
 * publish keys upgrade immediately on the very next send.
 */
export async function fetchRecipientsKeyStatus(
  redis: Redis | undefined,
  coreUrl: string | undefined,
  internalToken: string | undefined,
  userIds: string[],
  logger?: { warn?: (...args: unknown[]) => void }
): Promise<Map<string, boolean>> {
  const unique = Array.from(new Set(userIds.filter(Boolean)));
  const result = new Map<string, boolean>();
  for (const uid of unique) {
    result.set(uid, false);
  }
  if (unique.length === 0) return result;

  const missing: string[] = [];
  if (redis) {
    for (const uid of unique) {
      try {
        const cached = await redis.get(keyStatusCacheKey(uid));
        if (cached === '1') {
          result.set(uid, true);
          continue;
        }
      } catch {
        // Ignore Redis read failure
      }
      missing.push(uid);
    }
  } else {
    missing.push(...unique);
  }

  if (missing.length === 0 || !coreUrl || !internalToken) {
    return result;
  }

  try {
    const url = new URL('/internal/keys/status', coreUrl);
    const response = await fetch(url.toString(), {
      method: 'POST',
      headers: {
        'x-internal-token': internalToken,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ userIds: missing }),
      signal: AbortSignal.timeout(1500),
    });

    if (response.ok) {
      const data = (await response.json()) as { status?: Record<string, boolean> };
      const statusMap = data?.status || {};
      for (const uid of missing) {
        const hasKeys = Boolean(statusMap[uid]);
        result.set(uid, hasKeys);
        if (hasKeys && redis) {
          await redis.set(keyStatusCacheKey(uid), '1', 'EX', KEY_TRUE_TTL_SECONDS).catch(() => undefined);
        }
      }
    }
  } catch (err: unknown) {
    logger?.warn?.(
      { err: err instanceof Error ? err.message : String(err) },
      'Failed checking recipient E2E key status from core-backend'
    );
  }

  return result;
}
