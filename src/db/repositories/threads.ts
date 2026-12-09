import cassandra from 'cassandra-driver';
import { toCassandraUuid, fromCassandraUuid } from '../../lib/conversation-id.js';

export interface ThreadMetadata {
  threadConversationId: string;
  parentConversationId: string;
  parentMessageId: string;
  createdBy: string;
  createdAt: Date;
  archivedAt: Date | null;
  locked: boolean;
  autoArchiveMinutes: number;
  title: string | null;
  tags: string[];
  lastMessageAt: Date;
  messageCount: number;
  participantIds: string[];
}

export interface CreateThreadMetadataParams {
  threadConversationId: string;
  parentConversationId: string;
  parentMessageId: string;
  createdBy: string;
  autoArchiveMinutes?: number;
  title?: string | null;
  tags?: string[];
  initialMessageCount?: number;
  initialParticipantIds?: string[];
}

function mapThreadRow(row: any): ThreadMetadata {
  const participants = Array.isArray(row.participant_ids)
    ? row.participant_ids.map(fromCassandraUuid).filter(Boolean)
    : row.participant_ids instanceof Set
    ? Array.from(row.participant_ids).map(fromCassandraUuid).filter(Boolean)
    : [];

  return {
    threadConversationId: row.thread_conversation_id.toString(),
    parentConversationId: row.parent_conversation_id.toString(),
    parentMessageId: row.parent_message_id.toString(),
    createdBy: fromCassandraUuid(row.created_by),
    createdAt: row.created_at instanceof Date ? row.created_at : new Date(row.created_at),
    archivedAt: row.archived_at
      ? row.archived_at instanceof Date
        ? row.archived_at
        : new Date(row.archived_at)
      : null,
    locked: Boolean(row.locked),
    autoArchiveMinutes: typeof row.auto_archive_minutes === 'number' ? row.auto_archive_minutes : 10080,
    title: row.title ?? null,
    tags: Array.isArray(row.tags) ? row.tags : [],
    lastMessageAt: row.last_message_at
      ? row.last_message_at instanceof Date
        ? row.last_message_at
        : new Date(row.last_message_at)
      : row.created_at instanceof Date
      ? row.created_at
      : new Date(row.created_at),
    messageCount: typeof row.message_count === 'number' ? row.message_count : 0,
    participantIds: participants,
  };
}

export class ThreadsRepository {
  constructor(private readonly client: cassandra.Client) {}

  async create(params: CreateThreadMetadataParams): Promise<ThreadMetadata> {
    const now = new Date();
    const autoArchiveMinutes = params.autoArchiveMinutes ?? 10080;
    const participantIds = Array.from(
      new Set([params.createdBy, ...(params.initialParticipantIds || [])].filter(Boolean))
    );
    const participantUuids = participantIds.map(toCassandraUuid);
    const tags = Array.from(new Set((params.tags || []).map((t) => t.trim()).filter(Boolean)));

    await this.client.execute(
      `INSERT INTO thread_metadata (
        thread_conversation_id, parent_conversation_id, parent_message_id,
        created_by, created_at, archived_at, auto_archive_minutes,
        title, tags, last_message_at, message_count, participant_ids
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        cassandra.types.Uuid.fromString(params.threadConversationId),
        cassandra.types.Uuid.fromString(params.parentConversationId),
        cassandra.types.TimeUuid.fromString(params.parentMessageId),
        toCassandraUuid(params.createdBy),
        now,
        null,
        autoArchiveMinutes,
        params.title ?? null,
        tags,
        now,
        params.initialMessageCount ?? 0,
        participantUuids,
      ],
      { prepare: true }
    );

    return {
      threadConversationId: params.threadConversationId,
      parentConversationId: params.parentConversationId,
      parentMessageId: params.parentMessageId,
      createdBy: params.createdBy,
      createdAt: now,
      archivedAt: null,
      locked: false,
      autoArchiveMinutes,
      title: params.title ?? null,
      tags,
      lastMessageAt: now,
      messageCount: params.initialMessageCount ?? 0,
      participantIds,
    };
  }

  async getByThreadId(threadConversationId: string): Promise<ThreadMetadata | null> {
    const res = await this.client.execute(
      `SELECT thread_conversation_id, parent_conversation_id, parent_message_id,
              created_by, created_at, archived_at, locked, auto_archive_minutes,
              title, tags, last_message_at, message_count, participant_ids
       FROM thread_metadata WHERE thread_conversation_id = ?`,
      [cassandra.types.Uuid.fromString(threadConversationId)],
      { prepare: true }
    );
    const row = res.first();
    return row ? mapThreadRow(row) : null;
  }

  async getByParentMessage(
    parentConversationId: string,
    parentMessageId: string
  ): Promise<ThreadMetadata | null> {
    const threads = await this.listByParent(parentConversationId);
    return threads.find((t) => t.parentMessageId === parentMessageId) ?? null;
  }

  async listByParent(parentConversationId: string): Promise<ThreadMetadata[]> {
    const res = await this.client.execute(
      `SELECT thread_conversation_id, parent_conversation_id, parent_message_id,
              created_by, created_at, archived_at, locked, auto_archive_minutes,
              title, tags, last_message_at, message_count, participant_ids
       FROM thread_metadata WHERE parent_conversation_id = ?`,
      [cassandra.types.Uuid.fromString(parentConversationId)],
      { prepare: true }
    );
    return res.rows
      .map(mapThreadRow)
      .sort((a, b) => b.lastMessageAt.getTime() - a.lastMessageAt.getTime());
  }

  async recordMessage(
    threadConversationId: string,
    senderId: string,
    at: Date = new Date()
  ): Promise<ThreadMetadata | null> {
    const existing = await this.getByThreadId(threadConversationId);
    if (!existing) return null;
    const participantIds = Array.from(new Set([...existing.participantIds, senderId]));
    const nextParticipants = participantIds.map(toCassandraUuid);
    const nextCount = existing.messageCount + 1;
    await this.client.execute(
      `UPDATE thread_metadata SET message_count = ?, last_message_at = ?, participant_ids = ? WHERE thread_conversation_id = ?`,
      [
        nextCount,
        at,
        nextParticipants,
        cassandra.types.Uuid.fromString(threadConversationId),
      ],
      { prepare: true }
    );
    return {
      ...existing,
      messageCount: nextCount,
      lastMessageAt: at,
      participantIds,
    };
  }

  async setArchived(threadConversationId: string, archivedAt: Date | null): Promise<ThreadMetadata | null> {
    await this.client.execute(
      'UPDATE thread_metadata SET archived_at = ? WHERE thread_conversation_id = ?',
      [archivedAt, cassandra.types.Uuid.fromString(threadConversationId)],
      { prepare: true }
    );
    return this.getByThreadId(threadConversationId);
  }

  async updateState(
    threadConversationId: string,
    patch: { archived?: boolean; locked?: boolean }
  ): Promise<ThreadMetadata | null> {
    const sets: string[] = [];
    const params: unknown[] = [];
    if (patch.archived !== undefined) {
      sets.push('archived_at = ?');
      params.push(patch.archived ? new Date() : null);
    }
    if (patch.locked !== undefined) {
      sets.push('locked = ?');
      params.push(Boolean(patch.locked));
    }
    if (sets.length > 0) {
      params.push(cassandra.types.Uuid.fromString(threadConversationId));
      await this.client.execute(
        `UPDATE thread_metadata SET ${sets.join(', ')} WHERE thread_conversation_id = ?`,
        params,
        { prepare: true }
      );
    }
    return this.getByThreadId(threadConversationId);
  }

  async listAllActive(): Promise<ThreadMetadata[]> {
    const res = await this.client.execute(
      `SELECT thread_conversation_id, parent_conversation_id, parent_message_id,
              created_by, created_at, archived_at, auto_archive_minutes,
              title, tags, last_message_at, message_count, participant_ids
       FROM thread_metadata`
    );
    return res.rows.map(mapThreadRow).filter((t) => t.archivedAt === null);
  }
}
