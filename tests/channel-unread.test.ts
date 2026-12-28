import { expect, it, vi } from 'vitest';
import type cassandra from 'cassandra-driver';
import { ChannelReadStateRepository } from '../src/db/repositories/channel-read-state.js';

it('counts distinct messages that ping the reader, excluding ignored messages', async () => {
  const userId = '11111111-1111-4111-8111-111111111111';
  const ping = { sender_id: 'other', mentions: [userId, userId] };
  const execute = vi.fn()
    .mockResolvedValueOnce({ first: () => null })
    .mockResolvedValueOnce({ rows: [
      ping, ping, { sender_id: 'other', mentions: ['someone'] },
      { ...ping, deleted: true }, { ...ping, kind: 'system' },
      { ...ping, sender_id: userId }, { ...ping, sender_id: 'blocked' },
    ] });
  const repo = new ChannelReadStateRepository({ execute } as unknown as cassandra.Client);
  const summary = await repo.computeUnreadForChannel(userId, '22222222-2222-4222-8222-222222222222',
    undefined, new Set(['blocked']));
  expect(summary).toMatchObject({ unreadCount: 3, mentionCount: 2, hasMention: true });
});

vi.mock('../src/lib/privacy.js', () => ({ getUserPrivacy: async () => ({ sendReadReceipts: false }) }));
vi.mock('../src/lib/space-permissions.js', () => ({
  ChannelChecks: { view: 'view' },
  checkChannelAccess: async () => true,
  isSpaceConversationKind: (kind: string) => kind === 'channel',
}));

it('saves private channel progress over WebSocket with public receipts off', async () => {
  const { handleMessageRead } = await import('../src/ws/handlers/message.js');
  const conversationId = '11111111-1111-4111-8111-111111111111';
  const messageId = '22222222-2222-4222-8222-222222222222';
  const createdAt = new Date();
  const upsert = vi.fn();
  const send = vi.fn();
  const service = { config: {}, repos: {
    conversations: { getById: async () => ({ kind: 'channel' }) },
    messages: { getById: async () => ({ createdAt }) },
    channelReadState: { upsert },
  }};
  const socket = { userId: 'reader', send, rateLimiter: { allowRead: () => true } };
  type Args = Parameters<typeof handleMessageRead>;
  await handleMessageRead(service as unknown as Args[0], socket as unknown as Args[1],
    { type: 'message.read', payload: { conversationId, messageId } });
  expect(upsert).toHaveBeenCalledWith('reader', conversationId, messageId, createdAt);
  expect(JSON.parse(send.mock.calls[0][0]).type).toBe('message.read.ack');
});
