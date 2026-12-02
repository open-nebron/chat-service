import type { Redis } from 'ioredis';

export interface SpaceCustomEmojiItem {
  id?: string;
  name: string;
  imageUrl: string;
}

const EMOJI_TOKEN_REGEX = /:([a-z0-9_]{2,32}):/g;

export async function fetchSpaceEmojisMap(
  redis: Redis | undefined,
  spacesUrl: string,
  internalToken: string,
  spaceId: string
): Promise<Map<string, SpaceCustomEmojiItem>> {
  const map = new Map<string, SpaceCustomEmojiItem>();
  if (!spaceId || !spacesUrl || !internalToken) return map;

  const cacheKey = `space:emojis:${spaceId}`;
  let list: SpaceCustomEmojiItem[] | null = null;

  if (redis) {
    try {
      const cached = await redis.get(cacheKey);
      if (cached) {
        list = JSON.parse(cached) as SpaceCustomEmojiItem[];
      }
    } catch {
      // Ignore Redis read failures
    }
  }

  if (!list) {
    try {
      const base = spacesUrl.replace(/\/$/, '');
      const res = await fetch(`${base}/internal/spaces/${encodeURIComponent(spaceId)}/emojis`, {
        headers: { 'x-internal-token': internalToken },
        signal: AbortSignal.timeout(2000),
      });
      if (res.ok) {
        const json = (await res.json()) as { emojis?: SpaceCustomEmojiItem[] };
        list = Array.isArray(json.emojis) ? json.emojis : [];
        if (redis) {
          await redis.set(cacheKey, JSON.stringify(list), 'EX', 60).catch(() => undefined);
        }
      }
    } catch {
      return map;
    }
  }

  for (const item of list ?? []) {
    if (item?.name && item?.imageUrl) {
      map.set(item.name.toLowerCase(), item);
    }
  }
  return map;
}

/**
 * Finds valid `:emoji_name:` tokens in a message body against the space's custom emoji registry.
 * Unrecognized tokens remain literal text in the body and are omitted here.
 */
export function resolveCustomEmojiTokens(
  body: string | null | undefined,
  emojiMap: Map<string, SpaceCustomEmojiItem>
): Array<{ token: string; name: string; imageUrl: string }> {
  if (!body || emojiMap.size === 0) return [];
  const seen = new Set<string>();
  const resolved: Array<{ token: string; name: string; imageUrl: string }> = [];
  EMOJI_TOKEN_REGEX.lastIndex = 0;
  let match: RegExpExecArray | null;
  while ((match = EMOJI_TOKEN_REGEX.exec(body)) !== null) {
    const name = (match[1] ?? '').toLowerCase();
    if (!name || seen.has(name)) continue;
    const item = emojiMap.get(name);
    if (item) {
      seen.add(name);
      resolved.push({
        token: `:${name}:`,
        name: item.name,
        imageUrl: item.imageUrl,
      });
    }
  }
  return resolved;
}
