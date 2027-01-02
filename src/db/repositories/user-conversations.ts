import cassandra from 'cassandra-driver';
import { toCassandraUuid, fromCassandraUuid } from '../../lib/conversation-id.js';

export interface UserConversation {
  userId: string;
  conversationId: string;
  lastMessageAt: Date;
  lastMessageId?: string | null;
  lastMessageBody?: string | null;
  otherUserId?: string | null;
  unreadCount: number;
  isPending?: boolean;
}

export interface UpsertUserConversationParams {
  userId: string;
  conversationId: string;
  lastMessageId?: string | null;
  lastMessageAt: Date;
  lastMessageBody?: string | null;
  otherUserId?: string | null;
  unreadDelta?: number;
  isPending?: boolean;
}

export class UserConversationsRepository {
  // Serialize concurrent read-modify-write upserts per (user, conversation) so
  // two rapid messages can never leave duplicate clustering rows behind.
  private readonly upsertLocks = new Map<string, Promise<void>>();

  constructor(private readonly client: cassandra.Client) {}

  private withLock(key: string, fn: () => Promise<void>): Promise<void> {
    const prev = this.upsertLocks.get(key) ?? Promise.resolve();
    const next = prev.catch(() => {}).then(fn);
    this.upsertLocks.set(key, next);
    next.finally(() => {
      if (this.upsertLocks.get(key) === next) {
        this.upsertLocks.delete(key);
      }
    });
    return next;
  }

  async upsert(params: UpsertUserConversationParams): Promise<void> {
    const lockKey = `${params.userId}:${params.conversationId}`;
    return this.withLock(lockKey, async () => {
      const userUuid = toCassandraUuid(params.userId);
      const convUuid = cassandra.types.Uuid.fromString(params.conversationId);

      // Fetch ALL existing rows for this (user, conversation) partition slice
      const existing = await this.client.execute(
        'SELECT user_id, conversation_id, last_message_at, last_message_id, last_message_body, other_user_id, unread_count, is_pending FROM user_conversations WHERE user_id = ?',
        [userUuid],
        { prepare: true }
      );

      const matchingRows = existing.rows.filter(
        (r) => r.conversation_id.toString() === params.conversationId
      );

      // Rows come back ordered by last_message_at DESC
      const latestRow = matchingRows[0] ?? null;
      const existingOtherUserUuid =
        matchingRows.find((r) => Boolean(r.other_user_id))?.other_user_id ?? null;

      // If seeding without a new message and conversation already exists, preserve it
      // (and clean up any stray duplicates that might already exist).
      if (!params.lastMessageId && latestRow) {
        if (matchingRows.length > 1) {
          for (const dup of matchingRows.slice(1)) {
            await this.client.execute(
              'DELETE FROM user_conversations WHERE user_id = ? AND last_message_at = ? AND conversation_id = ?',
              [userUuid, dup.last_message_at, convUuid],
              { prepare: true }
            );
          }
        }
        return;
      }

      const otherUserUuid = params.otherUserId
        ? toCassandraUuid(params.otherUserId)
        : existingOtherUserUuid;

      let unreadCount = 0;
      if (latestRow) {
        // Delete ALL old clustering rows to guarantee strictly 1 row per (user, conversation)
        await Promise.all(
          matchingRows.map((row) =>
            this.client.execute(
              'DELETE FROM user_conversations WHERE user_id = ? AND last_message_at = ? AND conversation_id = ?',
              [userUuid, row.last_message_at, convUuid],
              { prepare: true }
            )
          )
        );
        unreadCount = Math.max(
          0,
          (latestRow.unread_count || 0) + (params.unreadDelta ?? 0)
        );
      } else {
        unreadCount = Math.max(0, params.unreadDelta ?? 0);
      }

      const isPending =
        params.isPending !== undefined
          ? params.isPending
          : Boolean(latestRow?.is_pending);

      const lastMsgTimeUuid = params.lastMessageId
        ? cassandra.types.TimeUuid.fromString(params.lastMessageId)
        : null;

      await this.client.execute(
        'INSERT INTO user_conversations (user_id, conversation_id, last_message_at, last_message_id, last_message_body, other_user_id, unread_count, is_pending) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
        [
          userUuid,
          convUuid,
          params.lastMessageAt,
          lastMsgTimeUuid,
          params.lastMessageBody ?? null,
          otherUserUuid,
          unreadCount,
          isPending,
        ],
        { prepare: true }
      );
    });
  }

  async listForUser(
    userId: string,
    limit: number = 30,
    before?: Date
  ): Promise<UserConversation[]> {
    const userUuid = toCassandraUuid(userId);
    // Over-fetch slightly so rare transient duplicates never truncate the page
    const fetchLimit = Math.min(Math.max(limit * 3, limit + 30), 500);
    let query: string;
    let params: any[];

    if (before) {
      query =
        'SELECT user_id, conversation_id, last_message_at, last_message_id, last_message_body, other_user_id, unread_count, is_pending FROM user_conversations WHERE user_id = ? AND last_message_at < ? LIMIT ?';
      params = [userUuid, before, fetchLimit];
    } else {
      query =
        'SELECT user_id, conversation_id, last_message_at, last_message_id, last_message_body, other_user_id, unread_count, is_pending FROM user_conversations WHERE user_id = ? LIMIT ?';
      params = [userUuid, fetchLimit];
    }

    const result = await this.client.execute(query, params, { prepare: true });

    // Deduplicate by conversation_id keeping the newest row (DESC order) and
    // backfilling otherUserId if an older row has it.
    const byConv = new Map<string, UserConversation>();
    for (const row of result.rows) {
      const convId = row.conversation_id.toString();
      const otherUserId = row.other_user_id ? fromCassandraUuid(row.other_user_id) : null;
      const existing = byConv.get(convId);
      if (existing) {
        if (!existing.otherUserId && otherUserId) {
          existing.otherUserId = otherUserId;
        }
        continue;
      }
      byConv.set(convId, {
        userId: fromCassandraUuid(row.user_id),
        conversationId: convId,
        lastMessageAt: row.last_message_at,
        lastMessageId: row.last_message_id ? row.last_message_id.toString() : null,
        lastMessageBody: row.last_message_body ?? null,
        otherUserId,
        unreadCount: row.unread_count ?? 0,
        isPending: Boolean(row.is_pending),
      });
      if (byConv.size >= limit) {
        // Continue scanning only if we still need to backfill a missing otherUserId
        const missingPeer = Array.from(byConv.values()).some((c) => !c.otherUserId);
        if (!missingPeer) break;
      }
    }

    return Array.from(byConv.values()).slice(0, limit);
  }

  async clearUnread(userId: string, conversationId: string): Promise<void> {
    const userUuid = toCassandraUuid(userId);
    const convUuid = cassandra.types.Uuid.fromString(conversationId);

    const existing = await this.client.execute(
      'SELECT user_id, conversation_id, last_message_at, unread_count FROM user_conversations WHERE user_id = ?',
      [userUuid],
      { prepare: true }
    );

    const matchingRows = existing.rows.filter(
      (r) => r.conversation_id.toString() === conversationId
    );

    if (matchingRows.length > 0) {
      await Promise.all(
        matchingRows.map((row) =>
          this.client.execute(
            'UPDATE user_conversations SET unread_count = 0 WHERE user_id = ? AND last_message_at = ? AND conversation_id = ?',
            [userUuid, row.last_message_at, convUuid],
            { prepare: true }
          )
        )
      );
    }
  }

  async getByUserAndConversation(
    userId: string,
    conversationId: string
  ): Promise<UserConversation | null> {
    const userUuid = toCassandraUuid(userId);
    const existing = await this.client.execute(
      'SELECT user_id, conversation_id, last_message_at, last_message_id, last_message_body, other_user_id, unread_count, is_pending FROM user_conversations WHERE user_id = ?',
      [userUuid],
      { prepare: true }
    );

    const matching = existing.rows.filter(
      (r) => r.conversation_id.toString() === conversationId
    );
    const row = matching[0];
    if (!row) return null;

    const otherUserRow = matching.find((r) => Boolean(r.other_user_id));

    return {
      userId: fromCassandraUuid(row.user_id),
      conversationId: row.conversation_id.toString(),
      lastMessageAt: row.last_message_at,
      lastMessageId: row.last_message_id ? row.last_message_id.toString() : null,
      lastMessageBody: row.last_message_body ?? null,
      otherUserId: otherUserRow?.other_user_id
        ? fromCassandraUuid(otherUserRow.other_user_id)
        : null,
      unreadCount: row.unread_count ?? 0,
      isPending: Boolean(row.is_pending),
    };
  }

  async remove(conversationId: string, userId: string): Promise<void> {
    const userUuid = toCassandraUuid(userId);
    const convUuid = cassandra.types.Uuid.fromString(conversationId);

    const existing = await this.client.execute(
      'SELECT user_id, conversation_id, last_message_at FROM user_conversations WHERE user_id = ?',
      [userUuid],
      { prepare: true }
    );

    const rowsToDelete = existing.rows.filter(
      (r) => r.conversation_id.toString() === conversationId
    );

    for (const r of rowsToDelete) {
      await this.client.execute(
        'DELETE FROM user_conversations WHERE user_id = ? AND last_message_at = ? AND conversation_id = ?',
        [userUuid, r.last_message_at, convUuid],
        { prepare: true }
      );
    }
  }
}
