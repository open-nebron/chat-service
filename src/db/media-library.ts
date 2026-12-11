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

export interface MediaLibraryRepository {
  upsertEntry(input: UpsertMediaLibraryInput): Promise<void>;
  listByUser(userId: string): Promise<MediaLibraryEntry[]>;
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
