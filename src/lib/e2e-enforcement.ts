import type { Redis } from 'ioredis';
import type { Conversation } from '../db/repositories/conversations.js';
import type { EncryptionStatus, MultiDeviceEnvelopeEntry, RecipientEncryptionEntry } from '../db/repositories/messages.js';
import { ForbiddenError } from './errors.js';
import { fetchRecipientsKeyStatus } from './key-status.js';
import { capture } from './analytics.js';

export interface EvaluateE2EParams {
  conv: Conversation;
  senderId: string;
  isEncrypted: boolean;
  sanitizedBody: string;
  envelope?: { type: number | string; ciphertext: string; senderDeviceId?: string; iv?: string } | null;
  envelopes?: MultiDeviceEnvelopeEntry[] | null;
  recipientEncryption?: RecipientEncryptionEntry[] | null;
  encryptionFallback?: 'encrypt_error' | null;
  redis?: Redis;
  coreUrl?: string;
  spacesUrl?: string;
  internalToken?: string;
  logger?: { warn?: (...args: unknown[]) => void };
}

export interface EvaluatedE2EResult {
  encryptionStatus: EncryptionStatus;
  storeEncrypted: boolean;
  storePlaintextBody: boolean;
  recipientEncryption: RecipientEncryptionEntry[] | null;
}

async function resolveSpaceTextChannelScope(
  conv: Conversation,
  spacesUrl: string | undefined,
  internalToken: string | undefined
): Promise<{ isTextChannel: boolean; memberIds: string[] }> {
  if (!spacesUrl || !internalToken || !conv.spaceId || !conv.channelId) {
    return { isTextChannel: false, memberIds: conv.memberIds };
  }

  try {
    const metaUrl = new URL(
      `/internal/spaces/${encodeURIComponent(conv.spaceId)}/channels/${encodeURIComponent(conv.channelId)}`,
      spacesUrl
    );
    const metaRes = await fetch(metaUrl.toString(), {
      method: 'GET',
      headers: { 'x-internal-token': internalToken },
      signal: AbortSignal.timeout(1500),
    });
    if (!metaRes.ok) {
      return { isTextChannel: false, memberIds: conv.memberIds };
    }
    const meta = (await metaRes.json()) as { kind?: string };
    if (meta.kind !== 'text') {
      return { isTextChannel: false, memberIds: [] };
    }

    const membersUrl = new URL(
      `/internal/spaces/${encodeURIComponent(conv.spaceId)}/member-ids`,
      spacesUrl
    );
    const memRes = await fetch(membersUrl.toString(), {
      method: 'GET',
      headers: { 'x-internal-token': internalToken },
      signal: AbortSignal.timeout(1500),
    });
    if (!memRes.ok) {
      return { isTextChannel: true, memberIds: conv.memberIds };
    }
    const memData = (await memRes.json()) as { memberIds?: string[] };
    return {
      isTextChannel: true,
      memberIds: Array.isArray(memData.memberIds) ? memData.memberIds : conv.memberIds,
    };
  } catch {
    return { isTextChannel: false, memberIds: conv.memberIds };
  }
}

async function recordNoKeysFallback(params: {
  senderId: string;
  recipientIds: string[];
  redis?: Redis;
  logger?: { warn?: (...args: unknown[]) => void };
}): Promise<void> {
  const { senderId, recipientIds, redis, logger } = params;
  const day = new Date().toISOString().slice(0, 10);

  for (const peerId of recipientIds) {
    const analyticsTag = `recipient_no_keys:${senderId}:${peerId}`;
    logger?.warn?.(
      { tag: analyticsTag, senderId, peerId },
      'Recipient lacks E2E keys; accepting degraded plaintext fallback'
    );
    capture(senderId, 'recipient_no_keys', {
      recipientId: peerId,
      analyticsKey: analyticsTag,
    });
    if (redis) {
      await Promise.all([
        redis.incr(`analytics:recipient_no_keys:${day}`).catch(() => undefined),
        redis.sadd(`analytics:recipient_no_keys:events:${day}`, analyticsTag).catch(() => undefined),
      ]);
    }
  }
}

/**
 * Enforces default-on E2E policy across direct, group, and Space text channels,
 * with degraded fallback to plaintext (or partial group encryption) when recipients lack keys.
 */
export async function evaluateDefaultOnE2E(
  params: EvaluateE2EParams
): Promise<EvaluatedE2EResult> {
  const {
    conv,
    senderId,
    isEncrypted,
    sanitizedBody,
    envelope,
    envelopes,
    recipientEncryption,
    encryptionFallback,
    redis,
    coreUrl,
    spacesUrl,
    internalToken,
    logger,
  } = params;

  const isTargetKind =
    conv.kind === 'direct' ||
    conv.kind === 'group' ||
    conv.kind === 'channel';

  if (!isTargetKind) {
    return {
      encryptionStatus: isEncrypted ? 'encrypted' : 'plaintext',
      storeEncrypted: isEncrypted,
      storePlaintextBody: !isEncrypted,
      recipientEncryption: recipientEncryption ?? null,
    };
  }

  let recipientIds: string[] = [];
  if (conv.kind === 'direct') {
    const peer = conv.memberIds.find((m) => m !== senderId);
    recipientIds = peer ? [peer] : [senderId];
  } else if (conv.kind === 'group') {
    recipientIds = conv.memberIds.filter((m) => m !== senderId);
  } else if (conv.kind === 'channel') {
    const scope = await resolveSpaceTextChannelScope(conv, spacesUrl, internalToken);
    if (!scope.isTextChannel) {
      return {
        encryptionStatus: isEncrypted ? 'encrypted' : 'plaintext',
        storeEncrypted: isEncrypted,
        storePlaintextBody: !isEncrypted,
        recipientEncryption: recipientEncryption ?? null,
      };
    }
    recipientIds = scope.memberIds.filter((m) => m !== senderId);
  }

  // Case 1: Encrypted or partial payload supplied by client
  if (isEncrypted) {
    const hasExplicitRecip =
      Array.isArray(recipientEncryption) && recipientEncryption.length > 0;
    const hasPlaintextRecip =
      hasExplicitRecip &&
      recipientEncryption!.some((entry) => entry.encrypted === false);

    // Mixed group/channel send: ciphertext for keyed members + plaintext body for unkeyed members
    if (hasPlaintextRecip && (conv.kind === 'group' || conv.kind === 'channel')) {
      const noKeyRecipients = recipientEncryption!
        .filter((e) => !e.encrypted)
        .map((e) => e.userId);
      await recordNoKeysFallback({ senderId, recipientIds: noKeyRecipients, redis, logger });
      return {
        encryptionStatus: 'partial',
        storeEncrypted: true,
        storePlaintextBody: sanitizedBody.length > 0,
        recipientEncryption: recipientEncryption!,
      };
    }

    // Legacy implicit mixed group detection if envelopes cover only subset & body is non-empty
    if (
      !hasExplicitRecip &&
      (conv.kind === 'group' || conv.kind === 'channel') &&
      sanitizedBody.length > 0 &&
      Array.isArray(envelopes) &&
      envelopes.some((e) => Boolean(e.recipientUserId))
    ) {
      const coveredUsers = new Set(
        envelopes.map((e) => e.recipientUserId).filter((u): u is string => Boolean(u))
      );
      const derivedRecip: RecipientEncryptionEntry[] = recipientIds.map((uid) => ({
        userId: uid,
        encrypted: coveredUsers.has(uid),
      }));
      const missingKeyUsers = derivedRecip.filter((r) => !r.encrypted).map((r) => r.userId);
      if (missingKeyUsers.length > 0) {
        await recordNoKeysFallback({ senderId, recipientIds: missingKeyUsers, redis, logger });
        return {
          encryptionStatus: 'partial',
          storeEncrypted: true,
          storePlaintextBody: true,
          recipientEncryption: derivedRecip,
        };
      }
    }

    const fullRecip: RecipientEncryptionEntry[] | null = hasExplicitRecip
      ? recipientEncryption!
      : recipientIds.length > 0
        ? recipientIds.map((uid) => ({ userId: uid, encrypted: true }))
        : envelope || (envelopes && envelopes.length > 0)
          ? []
          : null;

    return {
      encryptionStatus: 'encrypted',
      storeEncrypted: true,
      storePlaintextBody: false,
      recipientEncryption: fullRecip && fullRecip.length > 0 ? fullRecip : null,
    };
  }

  // Case 2: Client sent plaintext (encrypted: false)
  if (encryptionFallback === 'encrypt_error') {
    logger?.warn?.(
      { conversationId: conv.id, senderId },
      'Client reported E2E encrypt_error fallback to plaintext'
    );
    capture(senderId, 'e2e_encrypt_error_fallback', { conversationId: conv.id });
    return {
      encryptionStatus: 'plaintext',
      storeEncrypted: false,
      storePlaintextBody: true,
      recipientEncryption: recipientIds.map((uid) => ({ userId: uid, encrypted: false })),
    };
  }

  const keyStatusMap = await fetchRecipientsKeyStatus(
    redis,
    coreUrl,
    internalToken,
    recipientIds,
    logger
  );
  const keyedRecipients = recipientIds.filter((uid) => keyStatusMap.get(uid) === true);

  if (keyedRecipients.length > 0 || conv.encryptionLocked) {
    throw new ForbiddenError(
      'encryption_required',
      'This conversation is end-to-end encrypted. Plaintext messages are not allowed.'
    );
  }

  // Degraded fallback: none of the recipients have published keys yet
  if (recipientIds.length > 0) {
    await recordNoKeysFallback({ senderId, recipientIds, redis, logger });
  }

  return {
    encryptionStatus: 'plaintext',
    storeEncrypted: false,
    storePlaintextBody: true,
    recipientEncryption: recipientIds.map((uid) => ({ userId: uid, encrypted: false })),
  };
}
