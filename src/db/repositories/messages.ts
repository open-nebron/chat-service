import cassandra from 'cassandra-driver';
import { toCassandraUuid, fromCassandraUuid } from '../../lib/conversation-id.js';
import { ForbiddenError, NotFoundError } from '../../lib/errors.js';

export interface MessageEnvelope {
  type: number | string;
  ciphertext: string;
  senderDeviceId?: string;
  distributionId?: string;
  iv?: string;
}

export interface MultiDeviceEnvelopeEntry {
  deviceId: string;
  recipientUserId?: string;
  envelope: MessageEnvelope;
}

export type EncryptionStatus = 'encrypted' | 'partial' | 'plaintext';

export interface RecipientEncryptionEntry {
  userId: string;
  encrypted: boolean;
}

export interface Message {
  id: string; // string representation of timeuuid
  conversationId: string;
  senderId: string;
  body: string | null;
  createdAt: Date;
  editedAt?: Date | null;
  editCount?: number;
  deleted: boolean;
  replyToId?: string | null;
  forwardedFromId?: string | null;
  forwardedFromSenderId?: string | null;
  forwardedFromConversationId?: string | null;
  kind?: string | null;
  mentions?: string[];
  pinnedAt?: Date | null;
  pinnedBy?: string | null;
  encrypted?: boolean;
  encryptionStatus?: EncryptionStatus;
  recipientEncryption?: RecipientEncryptionEntry[] | null;
  envelope?: MessageEnvelope | null;
  envelopes?: MultiDeviceEnvelopeEntry[] | null;
  components?: Array<Record<string, unknown>> | null;
  interactionId?: string | null;
  fileKey?: string | null;
  fileSize?: number | null;
  mimeType?: string | null;
  isEncrypted?: boolean;
}

export interface InsertMessageParams {
  conversationId: string;
  senderId: string | null;
  body: string | null;
  replyToId?: string | null;
  forwardedFromId?: string | null;
  forwardedFromSenderId?: string | null;
  forwardedFromConversationId?: string | null;
  kind?: string | null;
  mentions?: string[];
  encrypted?: boolean;
  encryptionStatus?: EncryptionStatus;
  recipientEncryption?: RecipientEncryptionEntry[] | null;
  envelope?: MessageEnvelope | null;
  envelopes?: MultiDeviceEnvelopeEntry[] | null;
  components?: Array<Record<string, unknown>> | null;
  interactionId?: string | null;
  fileKey?: string | null;
  fileSize?: number | null;
  mimeType?: string | null;
  isEncrypted?: boolean;
}

export interface MentionIndexRow {
  mentionedUserId: string;
  messageId: string;
  conversationId: string;
  senderId: string;
  createdAt: Date;
}

export class MessagesRepository {
  constructor(private readonly client: cassandra.Client) {}

  async insert(params: InsertMessageParams): Promise<Message> {
    const messageId = cassandra.types.TimeUuid.now();
    const now = messageId.getDate();

    let replyUuid: cassandra.types.TimeUuid | null = null;
    if (params.replyToId) {
      try {
        replyUuid = cassandra.types.TimeUuid.fromString(params.replyToId);
      } catch {
        replyUuid = null;
      }
    }
    let fwdIdUuid: cassandra.types.TimeUuid | null = null;
    if (params.forwardedFromId) {
      try {
        fwdIdUuid = cassandra.types.TimeUuid.fromString(params.forwardedFromId);
      } catch {
        fwdIdUuid = null;
      }
    }
    const fwdSenderUuid = params.forwardedFromSenderId ? toCassandraUuid(params.forwardedFromSenderId) : null;
    const fwdConvUuid = params.forwardedFromConversationId ? cassandra.types.Uuid.fromString(params.forwardedFromConversationId) : null;
    const mentionIds = params.encrypted
      ? []
      : Array.from(new Set((params.mentions || []).filter(Boolean)));
    const mentionUuids = mentionIds.map(toCassandraUuid);
    const convUuid = cassandra.types.Uuid.fromString(params.conversationId);
    const senderUuid = params.senderId ? toCassandraUuid(params.senderId) : null;
    const isEncrypted = Boolean(params.encrypted);
    const encryptionStatus: EncryptionStatus =
      params.encryptionStatus ?? (isEncrypted ? 'encrypted' : 'plaintext');
    const keepBody =
      encryptionStatus === 'plaintext' || encryptionStatus === 'partial';
    const storedBody = keepBody ? (params.body ?? '') : null;
    const storedEnvelopes =
      isEncrypted && Array.isArray(params.envelopes) && params.envelopes.length > 0
        ? params.envelopes
        : null;
    const primaryEnvelope =
      isEncrypted
        ? (params.envelope ?? storedEnvelopes?.[0]?.envelope ?? null)
        : null;
    const storedEnvelopeJson = primaryEnvelope ? JSON.stringify(primaryEnvelope) : null;
    const storedEnvelopesJson = storedEnvelopes ? JSON.stringify(storedEnvelopes) : null;
    const storedRecipientEnc =
      Array.isArray(params.recipientEncryption) && params.recipientEncryption.length > 0
        ? params.recipientEncryption
        : null;
    const storedRecipientEncJson = storedRecipientEnc
      ? JSON.stringify(storedRecipientEnc)
      : null;
    const storedComponents =
      !isEncrypted && Array.isArray(params.components) && params.components.length > 0
        ? params.components
        : null;
    const storedComponentsJson = storedComponents ? JSON.stringify(storedComponents) : null;
    const storedInteractionId = params.interactionId ?? null;
    const storedFileKey = params.fileKey ?? null;
    const storedFileSize =
      typeof params.fileSize === 'number' && Number.isFinite(params.fileSize)
        ? Math.max(0, Math.floor(params.fileSize))
        : null;
    const storedMimeType = params.mimeType ?? null;
    const storedIsEncrypted = Boolean(params.isEncrypted ?? isEncrypted);

    await this.client.execute(
      'INSERT INTO messages (conversation_id, message_id, sender_id, body, created_at, edited_at, deleted, edit_count, reply_to_id, forwarded_from_id, forwarded_from_sender_id, forwarded_from_conversation_id, kind, mentions, pinned_at, pinned_by, encrypted, envelope, envelopes, encryption_status, recipient_encryption, components, interaction_id, file_key, file_size, mime_type, is_encrypted) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
      [
        convUuid,
        messageId,
        senderUuid,
        storedBody,
        now,
        null,
        false,
        0,
        replyUuid,
        fwdIdUuid,
        fwdSenderUuid,
        fwdConvUuid,
        params.kind || null,
        mentionUuids,
        null,
        null,
        isEncrypted,
        storedEnvelopeJson,
        storedEnvelopesJson,
        encryptionStatus,
        storedRecipientEncJson,
        storedComponentsJson,
        storedInteractionId,
        storedFileKey,
        storedFileSize,
        storedMimeType,
        storedIsEncrypted,
      ],
      { prepare: true }
    );

    if (mentionUuids.length > 0 && senderUuid) {
      await Promise.all(
        mentionUuids.map((mUuid) =>
          this.client.execute(
            'INSERT INTO mentions_by_user (mentioned_user_id, message_id, conversation_id, sender_id, created_at) VALUES (?, ?, ?, ?, ?)',
            [mUuid, messageId, convUuid, senderUuid, now],
            { prepare: true }
          )
        )
      );
    }

    return {
      id: messageId.toString(),
      conversationId: params.conversationId,
      senderId: params.senderId ?? '',
      body: storedBody,
      createdAt: now,
      editedAt: null,
      editCount: 0,
      deleted: false,
      replyToId: params.replyToId || null,
      forwardedFromId: params.forwardedFromId || null,
      forwardedFromSenderId: params.forwardedFromSenderId || null,
      forwardedFromConversationId: params.forwardedFromConversationId || null,
      kind: params.kind || null,
      mentions: mentionIds,
      pinnedAt: null,
      pinnedBy: null,
      encrypted: isEncrypted,
      encryptionStatus,
      recipientEncryption: storedRecipientEnc,
      envelope: primaryEnvelope,
      envelopes: storedEnvelopes,
      components: storedComponents,
      interactionId: storedInteractionId,
      fileKey: storedFileKey,
      fileSize: storedFileSize,
      mimeType: storedMimeType,
      isEncrypted: storedIsEncrypted,
    };
  }

  async listBefore(
    conversationId: string,
    before?: string,
    limit: number = 30
  ): Promise<Message[]> {
    let query: string;
    let params: unknown[];

    if (before) {
      query =
        'SELECT conversation_id, message_id, sender_id, body, created_at, edited_at, deleted, edit_count, reply_to_id, forwarded_from_id, forwarded_from_sender_id, forwarded_from_conversation_id, kind, mentions, pinned_at, pinned_by, encrypted, envelope, envelopes, encryption_status, recipient_encryption, components, interaction_id, file_key, file_size, mime_type, is_encrypted FROM messages WHERE conversation_id = ? AND message_id < ? LIMIT ?';
      params = [
        cassandra.types.Uuid.fromString(conversationId),
        cassandra.types.TimeUuid.fromString(before),
        limit,
      ];
    } else {
      query =
        'SELECT conversation_id, message_id, sender_id, body, created_at, edited_at, deleted, edit_count, reply_to_id, forwarded_from_id, forwarded_from_sender_id, forwarded_from_conversation_id, kind, mentions, pinned_at, pinned_by, encrypted, envelope, envelopes, encryption_status, recipient_encryption, components, interaction_id, file_key, file_size, mime_type, is_encrypted FROM messages WHERE conversation_id = ? LIMIT ?';
      params = [cassandra.types.Uuid.fromString(conversationId), limit];
    }

    const result = await this.client.execute(query, params, { prepare: true });

    return result.rows.map((row) => this.mapRow(row));
  }

  private mapRow(row: any): Message {
    const isEncrypted = Boolean(row.encrypted);
    const rawStatus = typeof row.encryption_status === 'string' ? row.encryption_status : null;
    const encryptionStatus: EncryptionStatus =
      rawStatus === 'encrypted' || rawStatus === 'partial' || rawStatus === 'plaintext'
        ? rawStatus
        : isEncrypted
          ? 'encrypted'
          : 'plaintext';
    let parsedEnvelope: MessageEnvelope | null = null;
    if (isEncrypted && typeof row.envelope === 'string' && row.envelope.length > 0) {
      try {
        parsedEnvelope = JSON.parse(row.envelope) as MessageEnvelope;
      } catch {
        parsedEnvelope = null;
      }
    }
    let parsedEnvelopes: MultiDeviceEnvelopeEntry[] | null = null;
    if (isEncrypted && typeof row.envelopes === 'string' && row.envelopes.length > 0) {
      try {
        const arr = JSON.parse(row.envelopes);
        if (Array.isArray(arr)) parsedEnvelopes = arr as MultiDeviceEnvelopeEntry[];
      } catch {
        parsedEnvelopes = null;
      }
    }
    let parsedRecipientEnc: RecipientEncryptionEntry[] | null = null;
    if (typeof row.recipient_encryption === 'string' && row.recipient_encryption.length > 0) {
      try {
        const arr = JSON.parse(row.recipient_encryption);
        if (Array.isArray(arr)) parsedRecipientEnc = arr as RecipientEncryptionEntry[];
      } catch {
        parsedRecipientEnc = null;
      }
    }
    let parsedComponents: Array<Record<string, unknown>> | null = null;
    if (!isEncrypted && typeof row.components === 'string' && row.components.length > 0) {
      try {
        const arr = JSON.parse(row.components);
        if (Array.isArray(arr)) parsedComponents = arr as Array<Record<string, unknown>>;
      } catch {
        parsedComponents = null;
      }
    }
    return {
      id: row.message_id.toString(),
      conversationId: row.conversation_id.toString(),
      senderId: fromCassandraUuid(row.sender_id),
      body: encryptionStatus === 'encrypted' ? null : row.body,
      createdAt: row.created_at,
      editedAt: row.edited_at,
      editCount: row.edit_count ?? 0,
      deleted: row.deleted,
      replyToId: row.reply_to_id ? row.reply_to_id.toString() : null,
      forwardedFromId: row.forwarded_from_id ? row.forwarded_from_id.toString() : null,
      forwardedFromSenderId: row.forwardedFromSenderId ? fromCassandraUuid(row.forwarded_from_sender_id) : (row.forwarded_from_sender_id ? fromCassandraUuid(row.forwarded_from_sender_id) : null),
      forwardedFromConversationId: row.forwarded_from_conversation_id ? row.forwarded_from_conversation_id.toString() : null,
      kind: row.kind || null,
      mentions: Array.isArray(row.mentions) ? row.mentions.map(fromCassandraUuid) : [],
      pinnedAt: row.pinned_at ?? null,
      pinnedBy: row.pinned_by ? fromCassandraUuid(row.pinned_by) : null,
      encrypted: isEncrypted,
      encryptionStatus,
      recipientEncryption: parsedRecipientEnc,
      envelope: parsedEnvelope,
      envelopes: parsedEnvelopes,
      components: parsedComponents,
      interactionId: typeof row.interaction_id === 'string' ? row.interaction_id : null,
      fileKey: typeof row.file_key === 'string' ? row.file_key : null,
      fileSize:
        row.file_size !== null && row.file_size !== undefined
          ? Number(row.file_size)
          : null,
      mimeType: typeof row.mime_type === 'string' ? row.mime_type : null,
      isEncrypted:
        typeof row.is_encrypted === 'boolean' ? row.is_encrypted : isEncrypted,
    };
  }

  async getById(conversationId: string, messageId: string): Promise<Message | null> {
    try {
      const convUuid = cassandra.types.Uuid.fromString(conversationId);
      const msgUuid = cassandra.types.TimeUuid.fromString(messageId);
      const result = await this.client.execute(
        'SELECT conversation_id, message_id, sender_id, body, created_at, edited_at, deleted, edit_count, reply_to_id, forwarded_from_id, forwarded_from_sender_id, forwarded_from_conversation_id, kind, mentions, pinned_at, pinned_by, encrypted, envelope, envelopes, encryption_status, recipient_encryption, components, interaction_id, file_key, file_size, mime_type, is_encrypted FROM messages WHERE conversation_id = ? AND message_id = ?',
        [convUuid, msgUuid],
        { prepare: true }
      );

      const row = result.first();
      if (!row) {
        return null;
      }

      return this.mapRow(row);
    } catch {
      return null;
    }
  }

  async getByMessageId(messageId: string): Promise<Message | null> {
    try {
      const msgUuid = cassandra.types.TimeUuid.fromString(messageId);
      const result = await this.client.execute(
        'SELECT conversation_id, message_id, sender_id, body, created_at, edited_at, deleted, edit_count, reply_to_id, forwarded_from_id, forwarded_from_sender_id, forwarded_from_conversation_id, kind, mentions, pinned_at, pinned_by, encrypted, envelope, envelopes, encryption_status, recipient_encryption, components, interaction_id, file_key, file_size, mime_type, is_encrypted FROM messages WHERE message_id = ? LIMIT 1 ALLOW FILTERING',
        [msgUuid],
        { prepare: true }
      );

      const row = result.first();
      return row ? this.mapRow(row) : null;
    } catch {
      return null;
    }
  }

  async batchLoadPreviews(
    conversationId: string,
    messageIds: string[]
  ): Promise<Map<string, { id: string; body: string; senderId: string; createdAt: Date; deleted: boolean }>> {
    const map = new Map<string, { id: string; body: string; senderId: string; createdAt: Date; deleted: boolean }>();
    if (messageIds.length === 0) return map;

    const uniqueIds = Array.from(new Set(messageIds.filter(Boolean)));
    const results = await Promise.all(
      uniqueIds.map((id) => this.getById(conversationId, id))
    );

    for (const msg of results) {
      if (msg) {
        map.set(msg.id, {
          id: msg.id,
          body: msg.encrypted ? '[Encrypted message]' : (msg.body ?? ''),
          senderId: msg.senderId,
          createdAt: msg.createdAt,
          deleted: msg.deleted,
        });
      }
    }

    return map;
  }

  async softDelete(
    conversationId: string,
    messageId: string,
    requesterId: string
  ): Promise<void> {
    const msg = await this.getById(conversationId, messageId);
    if (!msg) {
      throw new NotFoundError('message_not_found', 'Message not found');
    }

    if (msg.senderId !== requesterId) {
      throw new ForbiddenError(
        'not_message_owner',
        'You can only delete your own messages'
      );
    }

    await this.client.execute(
      'UPDATE messages SET deleted = true WHERE conversation_id = ? AND message_id = ?',
      [
        cassandra.types.Uuid.fromString(conversationId),
        cassandra.types.TimeUuid.fromString(messageId),
      ],
      { prepare: true }
    );

    if (msg.pinnedAt) {
      await this.client.execute(
        'DELETE FROM pinned_messages WHERE conversation_id = ? AND pinned_at = ? AND message_id = ?',
        [
          cassandra.types.Uuid.fromString(conversationId),
          msg.pinnedAt,
          cassandra.types.TimeUuid.fromString(messageId),
        ],
        { prepare: true }
      );
    }

    if (msg.mentions && msg.mentions.length > 0) {
      await this.deleteMentionsForMessage(messageId, msg.mentions);
    }
  }

  async adminDelete(conversationId: string, messageId: string): Promise<void> {
    const msg = await this.getById(conversationId, messageId);
    await this.client.execute(
      'UPDATE messages SET deleted = true WHERE conversation_id = ? AND message_id = ?',
      [
        cassandra.types.Uuid.fromString(conversationId),
        cassandra.types.TimeUuid.fromString(messageId),
      ],
      { prepare: true }
    );

    if (msg?.mentions && msg.mentions.length > 0) {
      await this.deleteMentionsForMessage(messageId, msg.mentions);
    }
  }

  async deleteMentionsForMessage(messageId: string, mentionedUserIds: string[]): Promise<void> {
    if (mentionedUserIds.length === 0) return;
    const msgUuid = cassandra.types.TimeUuid.fromString(messageId);
    await Promise.all(
      mentionedUserIds.map((uid) =>
        this.client.execute(
          'DELETE FROM mentions_by_user WHERE mentioned_user_id = ? AND message_id = ?',
          [toCassandraUuid(uid), msgUuid],
          { prepare: true }
        )
      )
    );
  }

  async listMentionsByUser(
    mentionedUserId: string,
    before?: string,
    limit: number = 20
  ): Promise<MentionIndexRow[]> {
    const userUuid = toCassandraUuid(mentionedUserId);
    let query: string;
    let params: unknown[];

    if (before) {
      let beforeUuid: cassandra.types.TimeUuid;
      try {
        beforeUuid = cassandra.types.TimeUuid.fromString(before);
      } catch {
        const dt = new Date(before);
        if (Number.isNaN(dt.getTime())) {
          return [];
        }
        beforeUuid = cassandra.types.TimeUuid.min(dt, 0);
      }
      query =
        'SELECT mentioned_user_id, message_id, conversation_id, sender_id, created_at FROM mentions_by_user WHERE mentioned_user_id = ? AND message_id < ? LIMIT ?';
      params = [userUuid, beforeUuid, limit];
    } else {
      query =
        'SELECT mentioned_user_id, message_id, conversation_id, sender_id, created_at FROM mentions_by_user WHERE mentioned_user_id = ? LIMIT ?';
      params = [userUuid, limit];
    }

    const result = await this.client.execute(query, params, { prepare: true });
    return result.rows.map((row) => ({
      mentionedUserId: fromCassandraUuid(row.mentioned_user_id),
      messageId: row.message_id.toString(),
      conversationId: row.conversation_id.toString(),
      senderId: fromCassandraUuid(row.sender_id),
      createdAt: row.created_at,
    }));
  }

  async updateBody(
    conversationId: string,
    messageId: string,
    newBody: string,
    editCount: number,
    components?: Array<Record<string, unknown>> | null
  ): Promise<Message> {
    const now = new Date();
    if (components !== undefined) {
      const componentsJson =
        Array.isArray(components) && components.length > 0 ? JSON.stringify(components) : null;
      await this.client.execute(
        'UPDATE messages SET body = ?, edited_at = ?, edit_count = ?, components = ? WHERE conversation_id = ? AND message_id = ?',
        [
          newBody,
          now,
          editCount,
          componentsJson,
          cassandra.types.Uuid.fromString(conversationId),
          cassandra.types.TimeUuid.fromString(messageId),
        ],
        { prepare: true }
      );
    } else {
      await this.client.execute(
        'UPDATE messages SET body = ?, edited_at = ?, edit_count = ? WHERE conversation_id = ? AND message_id = ?',
        [
          newBody,
          now,
          editCount,
          cassandra.types.Uuid.fromString(conversationId),
          cassandra.types.TimeUuid.fromString(messageId),
        ],
        { prepare: true }
      );
    }

    const updated = await this.getById(conversationId, messageId);
    if (!updated) {
      throw new NotFoundError('message_not_found', 'Message not found');
    }
    return updated;
  }

  async pinMessage(
    conversationId: string,
    messageId: string,
    pinnedBy: string
  ): Promise<{ pinnedAt: Date; newlyPinned: boolean }> {
    const msg = await this.getById(conversationId, messageId);
    if (!msg || msg.deleted) {
      throw new NotFoundError('message_not_found', 'Message not found');
    }
    if (msg.pinnedAt) {
      return { pinnedAt: msg.pinnedAt, newlyPinned: false };
    }

    const now = new Date();
    const convUuid = cassandra.types.Uuid.fromString(conversationId);
    const msgUuid = cassandra.types.TimeUuid.fromString(messageId);
    const byUuid = toCassandraUuid(pinnedBy);

    await this.client.execute(
      'UPDATE messages SET pinned_at = ?, pinned_by = ? WHERE conversation_id = ? AND message_id = ?',
      [now, byUuid, convUuid, msgUuid],
      { prepare: true }
    );
    await this.client.execute(
      'INSERT INTO pinned_messages (conversation_id, pinned_at, message_id, pinned_by) VALUES (?, ?, ?, ?)',
      [convUuid, now, msgUuid, byUuid],
      { prepare: true }
    );

    return { pinnedAt: now, newlyPinned: true };
  }

  async unpinMessage(conversationId: string, messageId: string): Promise<void> {
    const msg = await this.getById(conversationId, messageId);
    if (!msg) {
      throw new NotFoundError('message_not_found', 'Message not found');
    }
    if (!msg.pinnedAt) {
      return;
    }

    const convUuid = cassandra.types.Uuid.fromString(conversationId);
    const msgUuid = cassandra.types.TimeUuid.fromString(messageId);

    await this.client.execute(
      'DELETE FROM pinned_messages WHERE conversation_id = ? AND pinned_at = ? AND message_id = ?',
      [convUuid, msg.pinnedAt, msgUuid],
      { prepare: true }
    );
    await this.client.execute(
      'UPDATE messages SET pinned_at = null, pinned_by = null WHERE conversation_id = ? AND message_id = ?',
      [convUuid, msgUuid],
      { prepare: true }
    );
  }

  async listPinned(
    conversationId: string,
    before?: string,
    limit: number = 30
  ): Promise<{ messages: Message[]; hasMore: boolean; nextCursor: string | null }> {
    const convUuid = cassandra.types.Uuid.fromString(conversationId);
    const fetchLimit = limit + 1;
    let query: string;
    let params: unknown[];

    if (before) {
      const dt = new Date(before);
      if (Number.isNaN(dt.getTime())) {
        return { messages: [], hasMore: false, nextCursor: null };
      }
      query =
        'SELECT conversation_id, pinned_at, message_id, pinned_by FROM pinned_messages WHERE conversation_id = ? AND pinned_at < ? LIMIT ?';
      params = [convUuid, dt, fetchLimit];
    } else {
      query =
        'SELECT conversation_id, pinned_at, message_id, pinned_by FROM pinned_messages WHERE conversation_id = ? LIMIT ?';
      params = [convUuid, fetchLimit];
    }

    const res = await this.client.execute(query, params, { prepare: true });
    const hasMore = res.rows.length > limit;
    const pageRows = hasMore ? res.rows.slice(0, limit) : res.rows;

    const loaded = await Promise.all(
      pageRows.map((row) => this.getById(conversationId, row.message_id.toString()))
    );
    const messages = loaded.filter((m): m is Message => Boolean(m && !m.deleted));
    const lastRow = pageRows[pageRows.length - 1];
    const nextCursor =
      hasMore && lastRow?.pinned_at
        ? (lastRow.pinned_at instanceof Date ? lastRow.pinned_at : new Date(lastRow.pinned_at)).toISOString()
        : null;

    return { messages, hasMore, nextCursor };
  }

  async markMediaDeleted(
    conversationId: string,
    messageId: string
  ): Promise<Message | null> {
    const msg = await this.getById(conversationId, messageId);
    if (!msg) {
      return null;
    }

    const nextBody =
      msg.body && msg.body.trim().length > 0 ? msg.body : '[media deleted]';

    await this.client.execute(
      'UPDATE messages SET body = ?, file_key = null, file_size = null, mime_type = null WHERE conversation_id = ? AND message_id = ?',
      [
        nextBody,
        cassandra.types.Uuid.fromString(conversationId),
        cassandra.types.TimeUuid.fromString(messageId),
      ],
      { prepare: true }
    );

    return {
      ...msg,
      body: nextBody,
      fileKey: null,
      fileSize: null,
      mimeType: null,
    };
  }
}
