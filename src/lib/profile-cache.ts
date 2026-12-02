import type { Redis } from 'ioredis';
import type { FastifyBaseLogger } from 'fastify';

export interface CachedUserProfile {
  userId: string;
  username: string;
  name: string | null;
  avatarUrl: string | null;
  verified: boolean;
}

export async function getCachedUserProfile(
  redis: Redis,
  coreUrl: string,
  internalToken: string,
  userId: string,
  log?: FastifyBaseLogger
): Promise<CachedUserProfile> {
  const fallback: CachedUserProfile = {
    userId,
    username: 'user',
    name: null,
    avatarUrl: null,
    verified: false,
  };

  try {
    const raw = await redis.get(`profile:${userId}`);
    if (raw) {
      const parsed = JSON.parse(raw) as Partial<CachedUserProfile>;
      if (parsed.username) {
        return {
          userId,
          username: parsed.username,
          name: parsed.name ?? null,
          avatarUrl: parsed.avatarUrl ?? null,
          verified: Boolean(parsed.verified),
        };
      }
    }
  } catch {
    // Cache miss / parse error
  }

  try {
    const res = await fetch(`${coreUrl}/users/${encodeURIComponent(userId)}`, {
      headers: { 'x-internal-token': internalToken },
    });
    if (res.ok) {
      const data = (await res.json()) as Partial<CachedUserProfile>;
      const profile: CachedUserProfile = {
        userId,
        username: data.username || 'user',
        name: data.name ?? null,
        avatarUrl: data.avatarUrl ?? null,
        verified: Boolean(data.verified),
      };
      await redis.set(`profile:${userId}`, JSON.stringify(profile), 'EX', 3600).catch(() => undefined);
      return profile;
    }
  } catch (err) {
    log?.warn({ err: (err as Error).message, userId }, 'Failed fetching user profile from core-backend');
  }

  return fallback;
}

/**
 * Fetches viewer's preferred BCP-47 language from core-backend (short 60s Redis cache).
 */
export async function getUserPreferredLanguage(
  redis: Redis,
  coreUrl: string,
  internalToken: string,
  userId: string,
  log?: FastifyBaseLogger
): Promise<string> {
  const cacheKey = `user_lang:${userId}`;
  try {
    const cached = await redis.get(cacheKey);
    if (cached) return cached;
  } catch {
    // Ignore Redis read error
  }

  try {
    const res = await fetch(`${coreUrl}/users/${encodeURIComponent(userId)}`, {
      headers: { 'x-internal-token': internalToken },
    });
    if (res.ok) {
      const data = (await res.json()) as { language?: string };
      if (data.language && data.language.trim()) {
        const normalized = data.language.trim();
        await redis.set(cacheKey, normalized, 'EX', 60).catch(() => undefined);
        return normalized;
      }
    }
  } catch (err) {
    log?.warn({ err: (err as Error).message, userId }, 'Failed fetching user language from core-backend');
  }

  return 'en';
}
