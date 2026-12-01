import type { Redis } from 'ioredis';
import type { FastifyBaseLogger } from 'fastify';

const MENTION_REGEX = /(?<![a-z0-9_])@([a-z0-9_]{3,20})(?![a-z0-9_-])/gi;
const CACHE_TTL_SECONDS = 300;
const BATCH_LIMIT = 50;

export interface ParseMentionsDeps {
  redis: Redis;
  coreUrl: string;
  internalToken: string;
  log?: FastifyBaseLogger;
}

export interface ParseMentionsResult {
  userIds: string[];
  cleanedBody: string;
}

/**
 * Extract unique valid @username tokens from a message body (case-insensitive).
 * Ignores tokens shorter than 3 chars, longer than 20 chars, hyphenated tokens,
 * and all-numeric tokens (e.g. @123).
 */
export function extractMentionTokens(body: string): string[] {
  if (!body) return [];
  const seen = new Set<string>();
  const tokens: string[] = [];

  MENTION_REGEX.lastIndex = 0;
  let match: RegExpExecArray | null;
  while ((match = MENTION_REGEX.exec(body)) !== null) {
    const raw = match[1];
    if (!raw) continue;
    const token = raw.toLowerCase();
    if (/^\d+$/.test(token)) continue;
    if (!seen.has(token)) {
      seen.add(token);
      tokens.push(token);
    }
  }
  return tokens;
}

/**
 * Parse @username mentions in a message body and resolve them to userIds
 * using Redis cache (`mention_cache:{username}`) + core-backend batch resolution.
 * Never modifies the stored body and silently skips unknown usernames.
 */
export async function parseMentions(
  body: string,
  deps: ParseMentionsDeps
): Promise<ParseMentionsResult> {
  const tokens = extractMentionTokens(body);
  if (tokens.length === 0) {
    return { userIds: [], cleanedBody: body };
  }

  const resolvedMap = new Map<string, string>();
  const misses: string[] = [];

  // Check Redis cache per token
  const cacheKeys = tokens.map((t) => `mention_cache:${t}`);
  let cachedValues: (string | null)[] = [];
  try {
    cachedValues = await deps.redis.mget(...cacheKeys);
  } catch (err) {
    deps.log?.warn({ err: (err as Error).message }, 'Failed reading mention_cache from Redis');
    cachedValues = tokens.map(() => null);
  }

  tokens.forEach((token, idx) => {
    const val = cachedValues[idx];
    if (val && val.length > 0) {
      resolvedMap.set(token, val);
    } else {
      misses.push(token);
    }
  });

  // Batch-resolve cache misses via core-backend internal endpoint
  if (misses.length > 0) {
    for (let i = 0; i < misses.length; i += BATCH_LIMIT) {
      const chunk = misses.slice(i, i + BATCH_LIMIT);
      try {
        const res = await fetch(`${deps.coreUrl}/users/resolve-usernames`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'x-internal-token': deps.internalToken,
          },
          body: JSON.stringify({ usernames: chunk }),
        });

        if (!res.ok) {
          deps.log?.warn({ status: res.status }, 'core-backend resolve-usernames returned non-200');
          continue;
        }

        const data = (await res.json()) as Record<string, string | null>;
        const cacheWrites: Promise<unknown>[] = [];
        for (const [uname, uid] of Object.entries(data)) {
          const normalized = uname.toLowerCase();
          if (uid) {
            resolvedMap.set(normalized, uid);
            cacheWrites.push(
              deps.redis
                .set(`mention_cache:${normalized}`, uid, 'EX', CACHE_TTL_SECONDS)
                .catch(() => undefined)
            );
          }
        }
        if (cacheWrites.length > 0) {
          await Promise.all(cacheWrites);
        }
      } catch (err) {
        deps.log?.warn({ err: (err as Error).message }, 'Failed calling core-backend resolve-usernames');
      }
    }
  }

  const userIds: string[] = [];
  const seenIds = new Set<string>();
  for (const token of tokens) {
    const uid = resolvedMap.get(token);
    if (uid && !seenIds.has(uid)) {
      seenIds.add(uid);
      userIds.push(uid);
    }
  }

  return { userIds, cleanedBody: body };
}

export interface ParseChannelMentionsDeps extends ParseMentionsDeps {
  spacesUrl?: string;
  spaceId: string;
  channelId: string;
  canMentionEveryone: boolean;
}

export interface ParseChannelMentionsResult extends ParseMentionsResult {
  mentionedEveryone: boolean;
  mentionedRoleIds: string[];
}

const EVERYONE_MENTION_REGEX = /(?<![a-z0-9_])@everyone(?![a-z0-9_-])/i;

/**
 * Parse @username, @role, and @everyone mentions in a space channel message.
 * @everyone is gated by MENTION_EVERYONE permission; @role and @everyone resolve
 * via spaces-service /internal/spaces/:id/resolve-mentions.
 */
export async function parseChannelMentions(
  body: string,
  deps: ParseChannelMentionsDeps
): Promise<ParseChannelMentionsResult> {
  const { userIds: usernameUserIds } = await parseMentions(body, deps);
  const hasAtSign = body.includes('@');
  if (!hasAtSign || !deps.spacesUrl) {
    return {
      userIds: usernameUserIds,
      cleanedBody: body,
      mentionedEveryone: false,
      mentionedRoleIds: [],
    };
  }

  const wantsEveryone = EVERYONE_MENTION_REGEX.test(body);
  const includeEveryone = wantsEveryone && deps.canMentionEveryone;

  const seen = new Set<string>(usernameUserIds);
  const mentionedRoleIds: string[] = [];
  let mentionedEveryone = false;

  try {
    const base = deps.spacesUrl.replace(/\/$/, '');
    const res = await fetch(
      `${base}/internal/spaces/${encodeURIComponent(deps.spaceId)}/resolve-mentions`,
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'x-internal-token': deps.internalToken,
        },
        body: JSON.stringify({
          body,
          channelId: deps.channelId,
          includeEveryone,
        }),
        signal: AbortSignal.timeout(2000),
      }
    );

    if (res.ok) {
      const data = (await res.json()) as {
        matchedRoles?: Array<{ id: string; name: string; userIds: string[] }>;
        allMemberIds?: string[];
      };

      if (Array.isArray(data.matchedRoles)) {
        for (const r of data.matchedRoles) {
          mentionedRoleIds.push(r.id);
          for (const uid of r.userIds || []) {
            if (uid && !seen.has(uid)) {
              seen.add(uid);
            }
          }
        }
      }

      if (includeEveryone && Array.isArray(data.allMemberIds)) {
        mentionedEveryone = true;
        for (const uid of data.allMemberIds) {
          if (uid && !seen.has(uid)) {
            seen.add(uid);
          }
        }
      }
    }
  } catch (err) {
    deps.log?.warn({ err: (err as Error).message }, 'Failed resolving space channel role mentions');
  }

  return {
    userIds: Array.from(seen),
    cleanedBody: body,
    mentionedEveryone,
    mentionedRoleIds,
  };
}
