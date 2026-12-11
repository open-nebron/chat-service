import { MongoClient, type Collection, type Db } from 'mongodb';

export type MediaType = 'image' | 'video' | 'audio' | 'document';

export interface MediaLibraryEntry {
  userId: string;
  fileKey: string;
  fileSize: number;
  mimeType: string;
  mediaType: MediaType;
  conversationId: string;
  messageId: string;
  createdAt: Date;
}

export interface UpsertMediaLibraryInput {
  userId: string;
  fileKey: string;
  fileSize: number;
  mimeType: string;
  conversationId: string;
  messageId: string;
  createdAt?: Date;
}

export type MediaSortOption = 'size' | 'date' | 'newest' | 'oldest';

export interface MediaLibraryQuery {
  userId: string;
  type?: MediaType;
  conversationId?: string;
  conversationIds?: string[];
  sort?: MediaSortOption;
  limit: number;
  offset: number;
}

export interface MediaLibraryQueryResult {
  items: MediaLibraryEntry[];
  totalCount: number;
  totalSize: number;
}

export interface MediaLibraryStats {
  dailyUsage: Array<{ date: string; bytes: number }>;
  topChats: Array<{ conversationId: string; totalBytes: number; count: number }>;
}

export interface MediaLibraryRepository {
  upsertEntry(input: UpsertMediaLibraryInput): Promise<void>;
  listByUser(userId: string): Promise<MediaLibraryEntry[]>;
  queryByUser(query: MediaLibraryQuery): Promise<MediaLibraryQueryResult>;
  findByUserAndKey(userId: string, fileKey: string): Promise<MediaLibraryEntry | null>;
  deleteByFileKey(fileKey: string): Promise<void>;
  getStatsByUser(userId: string, days?: number): Promise<MediaLibraryStats>;
}

/**
 * Normalizes a MIME type into one of the four media library buckets.
 */
export function resolveMediaType(mimeType: string): MediaType {
  const normalized = String(mimeType || '').trim().toLowerCase();
  if (normalized.startsWith('image/')) return 'image';
  if (normalized.startsWith('video/')) return 'video';
  if (normalized.startsWith('audio/')) return 'audio';
  return 'document';
}

export class MongoMediaLibraryRepository implements MediaLibraryRepository {
  private readonly collection: Collection<MediaLibraryEntry>;

  constructor(db: Db) {
    this.collection = db.collection<MediaLibraryEntry>('user_media_library');
  }

  async ensureIndexes(): Promise<void> {
    await Promise.all([
      this.collection.createIndex({ userId: 1, mediaType: 1 }),
      this.collection.createIndex({ userId: 1, conversationId: 1 }),
      this.collection.createIndex({ userId: 1, fileSize: -1 }),
      this.collection.createIndex({ userId: 1, fileKey: 1 }, { unique: true }),
    ]);
  }

  async upsertEntry(input: UpsertMediaLibraryInput): Promise<void> {
    const entry: MediaLibraryEntry = {
      userId: input.userId,
      fileKey: input.fileKey,
      fileSize: Math.max(0, Number(input.fileSize || 0)),
      mimeType: input.mimeType || 'application/octet-stream',
      mediaType: resolveMediaType(input.mimeType),
      conversationId: input.conversationId,
      messageId: input.messageId,
      createdAt: input.createdAt ?? new Date(),
    };

    await this.collection.updateOne(
      { userId: entry.userId, fileKey: entry.fileKey },
      { $setOnInsert: entry },
      { upsert: true }
    );
  }

  async listByUser(userId: string): Promise<MediaLibraryEntry[]> {
    return this.collection.find({ userId }).sort({ createdAt: -1 }).toArray();
  }

  async queryByUser(query: MediaLibraryQuery): Promise<MediaLibraryQueryResult> {
    const filter: Record<string, unknown> = { userId: query.userId };
    if (query.type) {
      filter.mediaType = query.type;
    }
    if (query.conversationId) {
      filter.conversationId = query.conversationId;
    } else if (query.conversationIds) {
      filter.conversationId = { $in: query.conversationIds };
    }

    const sortSpec: Record<string, 1 | -1> =
      query.sort === 'size'
        ? { fileSize: -1, createdAt: -1 }
        : query.sort === 'oldest'
          ? { createdAt: 1 }
          : { createdAt: -1 };

    const [items, totals] = await Promise.all([
      this.collection
        .find(filter)
        .sort(sortSpec)
        .skip(Math.max(0, query.offset))
        .limit(Math.max(1, query.limit))
        .toArray(),
      this.collection
        .aggregate<{ totalCount: number; totalSize: number }>([
          { $match: filter },
          {
            $group: {
              _id: null,
              totalCount: { $sum: 1 },
              totalSize: { $sum: '$fileSize' },
            },
          },
        ])
        .toArray(),
    ]);

    return {
      items,
      totalCount: totals[0]?.totalCount ?? 0,
      totalSize: totals[0]?.totalSize ?? 0,
    };
  }

  async findByUserAndKey(userId: string, fileKey: string): Promise<MediaLibraryEntry | null> {
    return this.collection.findOne({ userId, fileKey });
  }

  async deleteByFileKey(fileKey: string): Promise<void> {
    await this.collection.deleteMany({ fileKey });
  }

  async getStatsByUser(userId: string, days: number = 30): Promise<MediaLibraryStats> {
    const since = new Date(Date.now() - days * 24 * 60 * 60 * 1000);
    const [dailyRows, topChatRows] = await Promise.all([
      this.collection
        .aggregate<{ _id: string; bytes: number }>([
          { $match: { userId, createdAt: { $gte: since } } },
          {
            $group: {
              _id: { $dateToString: { format: '%Y-%m-%d', date: '$createdAt' } },
              bytes: { $sum: '$fileSize' },
            },
          },
          { $sort: { _id: 1 } },
        ])
        .toArray(),
      this.collection
        .aggregate<{ _id: string; totalBytes: number; count: number }>([
          { $match: { userId } },
          {
            $group: {
              _id: '$conversationId',
              totalBytes: { $sum: '$fileSize' },
              count: { $sum: 1 },
            },
          },
          { $sort: { totalBytes: -1 } },
          { $limit: 5 },
        ])
        .toArray(),
    ]);

    return {
      dailyUsage: dailyRows.map((r) => ({ date: r._id, bytes: r.bytes })),
      topChats: topChatRows.map((r) => ({
        conversationId: r._id,
        totalBytes: r.totalBytes,
        count: r.count,
      })),
    };
  }
}

export class InMemoryMediaLibraryRepository implements MediaLibraryRepository {
  private readonly entries = new Map<string, MediaLibraryEntry>();

  private key(userId: string, fileKey: string): string {
    return `${userId}:${fileKey}`;
  }

  async upsertEntry(input: UpsertMediaLibraryInput): Promise<void> {
    const k = this.key(input.userId, input.fileKey);
    if (this.entries.has(k)) return;
    this.entries.set(k, {
      userId: input.userId,
      fileKey: input.fileKey,
      fileSize: Math.max(0, Number(input.fileSize || 0)),
      mimeType: input.mimeType || 'application/octet-stream',
      mediaType: resolveMediaType(input.mimeType),
      conversationId: input.conversationId,
      messageId: input.messageId,
      createdAt: input.createdAt ?? new Date(),
    });
  }

  async listByUser(userId: string): Promise<MediaLibraryEntry[]> {
    return Array.from(this.entries.values())
      .filter((e) => e.userId === userId)
      .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
  }

  async queryByUser(query: MediaLibraryQuery): Promise<MediaLibraryQueryResult> {
    let filtered = Array.from(this.entries.values()).filter((e) => e.userId === query.userId);
    if (query.type) {
      filtered = filtered.filter((e) => e.mediaType === query.type);
    }
    if (query.conversationId) {
      filtered = filtered.filter((e) => e.conversationId === query.conversationId);
    } else if (query.conversationIds) {
      const allowed = new Set(query.conversationIds);
      filtered = filtered.filter((e) => allowed.has(e.conversationId));
    }

    if (query.sort === 'size') {
      filtered.sort((a, b) => b.fileSize - a.fileSize || b.createdAt.getTime() - a.createdAt.getTime());
    } else if (query.sort === 'oldest') {
      filtered.sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime());
    } else {
      filtered.sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
    }

    const totalCount = filtered.length;
    const totalSize = filtered.reduce((sum, e) => sum + e.fileSize, 0);
    const items = filtered.slice(Math.max(0, query.offset), Math.max(0, query.offset) + Math.max(1, query.limit));
    return { items, totalCount, totalSize };
  }

  async findByUserAndKey(userId: string, fileKey: string): Promise<MediaLibraryEntry | null> {
    return this.entries.get(this.key(userId, fileKey)) ?? null;
  }

  async deleteByFileKey(fileKey: string): Promise<void> {
    for (const [k, v] of this.entries.entries()) {
      if (v.fileKey === fileKey) {
        this.entries.delete(k);
      }
    }
  }

  async getStatsByUser(userId: string, days: number = 30): Promise<MediaLibraryStats> {
    const since = Date.now() - days * 24 * 60 * 60 * 1000;
    const mine = Array.from(this.entries.values()).filter((e) => e.userId === userId);
    const dailyMap = new Map<string, number>();
    const chatMap = new Map<string, { totalBytes: number; count: number }>();

    for (const entry of mine) {
      if (entry.createdAt.getTime() >= since) {
        const day = entry.createdAt.toISOString().slice(0, 10);
        dailyMap.set(day, (dailyMap.get(day) ?? 0) + entry.fileSize);
      }
      const prev = chatMap.get(entry.conversationId) ?? { totalBytes: 0, count: 0 };
      prev.totalBytes += entry.fileSize;
      prev.count += 1;
      chatMap.set(entry.conversationId, prev);
    }

    const dailyUsage = Array.from(dailyMap.entries())
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([date, bytes]) => ({ date, bytes }));
    const topChats = Array.from(chatMap.entries())
      .map(([conversationId, stats]) => ({ conversationId, ...stats }))
      .sort((a, b) => b.totalBytes - a.totalBytes)
      .slice(0, 5);

    return { dailyUsage, topChats };
  }
}

export async function connectMediaLibraryRepo(
  mongoUrl: string,
  log?: { warn: (obj: unknown, msg?: string) => void }
): Promise<{ client: MongoClient | null; repo: MediaLibraryRepository }> {
  const client = new MongoClient(mongoUrl, { serverSelectionTimeoutMS: 5000 });
  try {
    await client.connect();
    const repo = new MongoMediaLibraryRepository(client.db());
    await repo.ensureIndexes();
    return { client, repo };
  } catch (err) {
    await client.close().catch(() => {});
    log?.warn({ err }, 'mongo_media_library_unavailable_using_memory_fallback');
    return { client: null, repo: new InMemoryMediaLibraryRepository() };
  }
}
