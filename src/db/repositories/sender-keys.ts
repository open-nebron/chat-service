import cassandra from 'cassandra-driver';
import { toCassandraUuid, fromCassandraUuid } from '../../lib/conversation-id.js';

export interface PairwiseKeyEnvelope {
  type: number | string;
  ciphertext: string;
  senderDeviceId?: string;
}

export interface SenderKeyDistributionEntry {
  conversationId: string;
  userId: string;
  distributionId: string;
  senderKeyId: string;
  recipientEnvelopes: Record<string, PairwiseKeyEnvelope>;
  createdAt: Date;
}

export interface UpsertSenderKeyDistributionParams {
  conversationId: string;
  userId: string;
  distributionId: string;
  senderKeyId: string;
  recipientEnvelopes: Record<string, PairwiseKeyEnvelope>;
}

export class SenderKeysRepository {
  constructor(private readonly client: cassandra.Client) {}

  async upsert(params: UpsertSenderKeyDistributionParams): Promise<SenderKeyDistributionEntry> {
    const convUuid = cassandra.types.Uuid.fromString(params.conversationId);
    const userUuid = toCassandraUuid(params.userId);
    const now = new Date();
    const encodedEnvelopes = JSON.stringify(params.recipientEnvelopes || {});

    await this.client.execute(
      'INSERT INTO group_sender_key_distributions (conversation_id, user_id, distribution_id, sender_key_id, recipient_envelopes, created_at) VALUES (?, ?, ?, ?, ?, ?)',
      [
        convUuid,
        userUuid,
        params.distributionId,
        params.senderKeyId,
        encodedEnvelopes,
        now,
      ],
      { prepare: true }
    );

    return {
      conversationId: params.conversationId,
      userId: params.userId,
      distributionId: params.distributionId,
      senderKeyId: params.senderKeyId,
      recipientEnvelopes: params.recipientEnvelopes,
      createdAt: now,
    };
  }

  async listForConversation(conversationId: string): Promise<SenderKeyDistributionEntry[]> {
    const convUuid = cassandra.types.Uuid.fromString(conversationId);
    const res = await this.client.execute(
      'SELECT conversation_id, user_id, distribution_id, sender_key_id, recipient_envelopes, created_at FROM group_sender_key_distributions WHERE conversation_id = ?',
      [convUuid],
      { prepare: true }
    );

    return res.rows.map((row) => {
      let recipientEnvelopes: Record<string, PairwiseKeyEnvelope> = {};
      if (typeof row.recipient_envelopes === 'string' && row.recipient_envelopes.length > 0) {
        try {
          recipientEnvelopes = JSON.parse(row.recipient_envelopes) as Record<
            string,
            PairwiseKeyEnvelope
          >;
        } catch {
          recipientEnvelopes = {};
        }
      }
      return {
        conversationId: row.conversation_id.toString(),
        userId: fromCassandraUuid(row.user_id),
        distributionId: String(row.distribution_id),
        senderKeyId: String(row.sender_key_id || row.distribution_id),
        recipientEnvelopes,
        createdAt: row.created_at instanceof Date ? row.created_at : new Date(row.created_at),
      };
    });
  }

  async listForRecipient(
    conversationId: string,
    recipientUserId: string
  ): Promise<
    Array<{
      conversationId: string;
      senderId: string;
      distributionId: string;
      senderKeyId: string;
      recipientDeviceId?: string;
      envelope: PairwiseKeyEnvelope;
      createdAt: Date;
    }>
  > {
    const entries = await this.listForConversation(conversationId);
    const out: Array<{
      conversationId: string;
      senderId: string;
      distributionId: string;
      senderKeyId: string;
      recipientDeviceId?: string;
      envelope: PairwiseKeyEnvelope;
      createdAt: Date;
    }> = [];

    const prefix = `${recipientUserId}:`;
    for (const entry of entries) {
      for (const [key, env] of Object.entries(entry.recipientEnvelopes)) {
        if (key === recipientUserId || key.startsWith(prefix)) {
          const recipientDeviceId = key.startsWith(prefix)
            ? key.slice(prefix.length)
            : undefined;
          out.push({
            conversationId: entry.conversationId,
            senderId: entry.userId,
            distributionId: entry.distributionId,
            senderKeyId: entry.senderKeyId,
            ...(recipientDeviceId ? { recipientDeviceId } : {}),
            envelope: env,
            createdAt: entry.createdAt,
          });
        }
      }
    }

    out.sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime());
    return out;
  }

  async deleteForSender(conversationId: string, senderUserId: string): Promise<void> {
    const convUuid = cassandra.types.Uuid.fromString(conversationId);
    const userUuid = toCassandraUuid(senderUserId);
    await this.client.execute(
      'DELETE FROM group_sender_key_distributions WHERE conversation_id = ? AND user_id = ?',
      [convUuid, userUuid],
      { prepare: true }
    );
  }

  async deleteAllForConversation(conversationId: string): Promise<void> {
    const convUuid = cassandra.types.Uuid.fromString(conversationId);
    await this.client.execute(
      'DELETE FROM group_sender_key_distributions WHERE conversation_id = ?',
      [convUuid],
      { prepare: true }
    );
  }
}
