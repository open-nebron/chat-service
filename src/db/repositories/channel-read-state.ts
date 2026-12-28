import cassandra from 'cassandra-driver';
import { toCassandraUuid, fromCassandraUuid } from '../../lib/conversation-id.js';
import { compareTimeUuids } from './receipts.js';

export interface ChannelReadState {
  userId: string;
  channelId: string;
  lastReadAt: Date;
  lastReadId: string;
}

export interface ChannelUnreadSummary {
  channelId: string;
  unreadCount: number;
  hasMention: boolean;
  mentionCount: number;
  lastMessageAt: string | null;
}

export class ChannelReadStateRepository {
  constructor(private readonly client: cassandra.Client) {}

  async get(userId: string, channelId: string): Promise<ChannelReadState | null> {
    const res = await this.client.execute(
      'SELECT user_id, channel_id, last_read_at, last_read_id FROM channel_read_state WHERE user_id = ? AND channel_id = ?',
      [toCassandraUuid(userId), cassandra.types.Uuid.fromString(channelId)],
      { prepare: true }
    );
    const row = res.first();
    if (!row || !row.last_read_id) return null;
    return {
      userId,
      channelId,
      lastReadAt: row.last_read_at instanceof Date ? row.last_read_at : new Date(row.last_read_at),
      lastReadId: row.last_read_id.toString(),
    };
  }

  async upsert(
    userId: string,
    channelId: string,
    lastReadId: string,
    lastReadAt: Date = new Date()
  ): Promise<void> {
    const newUuid = cassandra.types.TimeUuid.fromString(lastReadId);
    const existing = await this.get(userId, channelId);
    if (existing) {
      try {
        const curUuid = cassandra.types.TimeUuid.fromString(existing.lastReadId);
        if (compareTimeUuids(newUuid, curUuid) <= 0) {
          return;
        }
      } catch {
        // Ignore parse mismatch and overwrite
      }
    }

    await this.client.execute(
      'INSERT INTO channel_read_state (user_id, channel_id, last_read_at, last_read_id) VALUES (?, ?, ?, ?)',
      [toCassandraUuid(userId), cassandra.types.Uuid.fromString(channelId), lastReadAt, newUuid],
      { prepare: true }
    );
  }

  async listForUser(userId: string): Promise<Map<string, ChannelReadState>> {
    const map = new Map<string, ChannelReadState>();
    const res = await this.client.execute(
      'SELECT user_id, channel_id, last_read_at, last_read_id FROM channel_read_state WHERE user_id = ?',
      [toCassandraUuid(userId)],
      { prepare: true }
    );
    for (const row of res.rows) {
      if (!row.channel_id || !row.last_read_id) continue;
      const channelId = row.channel_id.toString();
      map.set(channelId, {
        userId,
        channelId,
        lastReadAt: row.last_read_at instanceof Date ? row.last_read_at : new Date(row.last_read_at),
        lastReadId: row.last_read_id.toString(),
      });
    }
    return map;
  }

  async computeUnreadForChannel(
    userId: string,
    channelId: string,
    readState: ChannelReadState | undefined,
    blockedSenderIds?: Set<string>
  ): Promise<ChannelUnreadSummary> {
    const convUuid = cassandra.types.Uuid.fromString(channelId);

    const latestRes = await this.client.execute(
      'SELECT created_at, deleted, kind FROM messages WHERE conversation_id = ? LIMIT 1',
      [convUuid],
      { prepare: true }
    );
    const latestRow = latestRes.first();
    const lastMessageAt =
      latestRow?.created_at instanceof Date
        ? latestRow.created_at.toISOString()
        : latestRow?.created_at
        ? new Date(latestRow.created_at).toISOString()
        : null;

    let query: string;
    let params: unknown[];
    if (readState?.lastReadId) {
      query =
        'SELECT message_id, sender_id, deleted, kind, mentions FROM messages WHERE conversation_id = ? AND message_id > ? LIMIT 200';
      params = [convUuid, cassandra.types.TimeUuid.fromString(readState.lastReadId)];
    } else {
      query =
        'SELECT message_id, sender_id, deleted, kind, mentions FROM messages WHERE conversation_id = ? LIMIT 200';
      params = [convUuid];
    }

    const res = await this.client.execute(query, params, { prepare: true });
    let unreadCount = 0;
    let mentionCount = 0;

    for (const row of res.rows) {
      if (row.deleted) continue;
      if (row.kind === 'system') continue;
      const senderId = row.sender_id ? fromCassandraUuid(row.sender_id) : '';
      if (senderId === userId) continue;
      if (blockedSenderIds && senderId && blockedSenderIds.has(senderId)) continue;

      unreadCount++;
      if (Array.isArray(row.mentions)) {
        for (const m of row.mentions) {
          if (fromCassandraUuid(m) === userId) {
            mentionCount++;
            break;
          }
        }
      }
    }

    return {
      channelId,
      unreadCount,
      hasMention: mentionCount > 0,
      mentionCount,
      lastMessageAt,
    };
  }
}
