import type { Redis } from 'ioredis';
import type { ReactionSummary } from '../db/repositories/reactions.js';
import { AppError, ForbiddenError, NotFoundError } from './errors.js';

export interface StickerMetadata {
  id: string;
  packId: string;
  name: string;
  fileKey: string;
  fileUrl: string;
  format: 'webp' | 'gif' | 'apng' | 'png';
  width: number;
  height: number;
  sizeBytes: number;
}

export const STICKER_REACTION_PREFIX = 'sticker:';

export async function fetchAuthorizedSticker(
  coreUrl: string,
  internalToken: string,
  stickerId: string,
  userId: string,
  trackUsage = true
): Promise<StickerMetadata> {
  const base = coreUrl.replace(/\/+$/, '');
  const url = `${base}/internal/stickers/${encodeURIComponent(stickerId)}?userId=${encodeURIComponent(userId)}${
    trackUsage ? '&trackUsage=1' : ''
  }`;

  const res = await fetch(url, {
    method: 'GET',
    headers: {
      'x-internal-token': internalToken,
      'Content-Type': 'application/json',
    },
    signal: AbortSignal.timeout(3000),
  });

  if (res.status === 404) {
    throw new NotFoundError('sticker_not_found', 'Sticker not found');
  }
  if (res.status === 403) {
    throw new ForbiddenError('sticker_access_denied', 'You do not have access to this sticker pack');
  }
  if (!res.ok) {
    const errBody = (await res.json().catch(() => null)) as {
      error?: { code?: string; message?: string };
    } | null;
    throw new AppError(
      errBody?.error?.code || 'sticker_lookup_failed',
      errBody?.error?.message || `Sticker lookup failed (${res.status})`,
      res.status >= 400 && errBody?.error?.code ? res.status : 502
    );
  }

  const data = (await res.json()) as { sticker?: StickerMetadata };
  if (!data.sticker) {
    throw new NotFoundError('sticker_not_found', 'Sticker not found');
  }
  return data.sticker;
}

export async function getStickerMetadataMap(
  stickerIds: string[],
  redis: Redis,
  coreUrl: string,
  internalToken: string
): Promise<Map<string, StickerMetadata>> {
  const map = new Map<string, StickerMetadata>();
  const uniqueIds = Array.from(new Set(stickerIds.map((s) => s.trim()).filter(Boolean)));
  if (uniqueIds.length === 0) return map;

  const missing: string[] = [];
  for (const id of uniqueIds) {
    try {
      const cached = await redis.get(`sticker_meta:${id}`);
      if (cached) {
        map.set(id, JSON.parse(cached) as StickerMetadata);
        continue;
      }
    } catch {
      // Ignore cache error
    }
    missing.push(id);
  }

  if (missing.length > 0 && coreUrl && internalToken) {
    try {
      const base = coreUrl.replace(/\/+$/, '');
      const url = `${base}/internal/stickers/batch?ids=${encodeURIComponent(missing.join(','))}`;
      const res = await fetch(url, {
        method: 'GET',
        headers: {
          'x-internal-token': internalToken,
          'Content-Type': 'application/json',
        },
        signal: AbortSignal.timeout(2000),
      });
      if (res.ok) {
        const body = (await res.json()) as { stickers?: StickerMetadata[] };
        for (const st of body.stickers || []) {
          map.set(st.id, st);
          await redis
            .set(`sticker_meta:${st.id}`, JSON.stringify(st), 'EX', 300)
            .catch(() => undefined);
        }
      }
    } catch {
      // Fail open: reaction pill still carries sticker:<id>
    }
  }

  return map;
}

export async function hydrateReactionSummaries(
  reactions: ReactionSummary[],
  redis: Redis,
  coreUrl: string,
  internalToken: string
): Promise<ReactionSummary[]> {
  const stickerIds = reactions
    .filter((r) => r.emoji.startsWith(STICKER_REACTION_PREFIX))
    .map((r) => r.emoji.slice(STICKER_REACTION_PREFIX.length));

  if (stickerIds.length === 0) return reactions;

  const metaMap = await getStickerMetadataMap(stickerIds, redis, coreUrl, internalToken);
  return reactions.map((r) => {
    if (!r.emoji.startsWith(STICKER_REACTION_PREFIX)) return r;
    const sid = r.emoji.slice(STICKER_REACTION_PREFIX.length);
    const meta = metaMap.get(sid);
    return meta
      ? { ...r, stickerId: sid, stickerUrl: meta.fileUrl, stickerName: meta.name }
      : { ...r, stickerId: sid };
  });
}
