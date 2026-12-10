import type { Redis } from 'ioredis';
import { getUserPrivacy } from '../lib/privacy.js';

export type PresenceState = 'active' | 'away' | 'focus' | 'hidden' | 'offline';
export type DevicePresenceState = 'active' | 'away';
export type PresenceOverrideState = 'active' | 'away' | 'focus' | 'hidden';

export const PRESENCE_STATE_TTL_SECONDS = 300;

export interface PresencePayload {
  type: 'presence.update';
  userId: string;
  state: PresenceState;
  online: boolean;
  lastSeenAt?: string;
}

export interface ResolvedPresence {
  state: PresenceState;
  publicState: PresenceState;
  override: PresenceOverrideState | null;
  forcedHidden: boolean;
}

const VALID_OVERRIDES = new Set<PresenceOverrideState>(['active', 'away', 'focus', 'hidden']);
const VALID_DEVICE_STATES = new Set<DevicePresenceState>(['active', 'away']);

export function isValidPresenceOverride(val: unknown): val is PresenceOverrideState {
  return typeof val === 'string' && VALID_OVERRIDES.has(val as PresenceOverrideState);
}

export function isValidDevicePresenceState(val: unknown): val is DevicePresenceState {
  return typeof val === 'string' && VALID_DEVICE_STATES.has(val as DevicePresenceState);
}

export function toPublicPresenceState(effective: PresenceState): PresenceState {
  return effective === 'hidden' ? 'offline' : effective;
}

export class PresenceManager {
  private readonly redis: Redis;
  private readonly ttlSeconds: number;
  private readonly coreUrl?: string;
  private readonly internalToken?: string;

  constructor(redis: Redis, ttlSeconds = 3600, coreUrl?: string, internalToken?: string) {
    this.redis = redis;
    this.ttlSeconds = ttlSeconds;
    this.coreUrl = coreUrl;
    this.internalToken = internalToken;
  }

  public async onConnect(userId: string, deviceId?: string): Promise<number> {
    const key = `presence:${userId}`;
    const sockets = await this.redis.hincrby(key, 'sockets', 1);
    await this.redis.hdel(key, 'lastSeenAt');
    await this.redis.expire(key, this.ttlSeconds);

    if (deviceId) {
      const devicesKey = `presence:devices:${userId}`;
      await this.redis.hset(devicesKey, deviceId, 'active');
      await this.redis.expire(devicesKey, PRESENCE_STATE_TTL_SECONDS);
    }

    await this.resolveState(userId);

    // Approximate live online user count (best-effort INCR on first active socket)
    if (sockets === 1 && typeof this.redis.incr === 'function') {
      try {
        await this.redis.incr('live:online_users');
      } catch {
        // Non-blocking approximate live counter
      }
    }
    return sockets;
  }

  public async onDisconnect(userId: string, deviceId?: string): Promise<number> {
    const key = `presence:${userId}`;
    if (deviceId) {
      await this.redis.hdel(`presence:devices:${userId}`, deviceId).catch(() => {});
    }

    const remaining = await this.redis.hincrby(key, 'sockets', -1);
    if (remaining <= 0) {
      const nowIso = new Date().toISOString();
      await this.redis.hset(key, 'lastSeenAt', nowIso);
      await this.redis.del(key);
      await this.redis.del(`presence:devices:${userId}`).catch(() => {});
      await this.redis.set(`presence:state:${userId}`, 'offline', 'EX', PRESENCE_STATE_TTL_SECONDS).catch(() => {});
      // Approximate live online user count (best-effort DECR when user's last socket closes)
      if (typeof this.redis.decr === 'function') {
        try {
          const val = await this.redis.decr('live:online_users');
          if (val < 0 && typeof this.redis.set === 'function') {
            await this.redis.set('live:online_users', '0');
          }
        } catch {
          // Non-blocking approximate live counter
        }
      }
    } else {
      await this.resolveState(userId);
    }
    return remaining;
  }

  public async setDeviceState(
    userId: string,
    deviceId: string,
    deviceState: DevicePresenceState
  ): Promise<ResolvedPresence> {
    const devicesKey = `presence:devices:${userId}`;
    await this.redis.hset(devicesKey, deviceId, deviceState);
    await this.redis.expire(devicesKey, PRESENCE_STATE_TTL_SECONDS);
    return this.resolveState(userId);
  }

  public async setOverride(
    userId: string,
    overrideState: PresenceOverrideState | null
  ): Promise<ResolvedPresence> {
    const overrideKey = `presence:override:${userId}`;
    if (overrideState === null) {
      await this.redis.del(overrideKey);
    } else {
      await this.redis.set(overrideKey, overrideState);
    }
    return this.resolveState(userId);
  }

  public async resolveState(userId: string): Promise<ResolvedPresence> {
    let forcedHidden = false;
    if (this.coreUrl && this.internalToken) {
      const privacy = await getUserPrivacy(this.redis, this.coreUrl, this.internalToken, userId);
      if (privacy.showOnlineStatus === 'nobody') {
        forcedHidden = true;
      }
    }

    let rawOverride: string | null = null;
    try {
      rawOverride = await this.redis.get(`presence:override:${userId}`);
    } catch {
      rawOverride = null;
    }
    const override = isValidPresenceOverride(rawOverride) ? rawOverride : null;

    let effective: PresenceState = 'offline';
    if (forcedHidden) {
      effective = 'hidden';
    } else if (override) {
      effective = override;
    } else {
      let deviceStates: string[] = [];
      try {
        const rawMap = await this.redis.hgetall(`presence:devices:${userId}`);
        deviceStates = rawMap ? Object.values(rawMap) : [];
      } catch {
        deviceStates = [];
      }
      if (deviceStates.includes('active')) {
        effective = 'active';
      } else if (deviceStates.includes('away')) {
        effective = 'away';
      } else {
        const socketsRaw = await this.redis.hget(`presence:${userId}`, 'sockets').catch(() => null);
        effective = Number(socketsRaw) > 0 ? 'active' : 'offline';
      }
    }

    try {
      await this.redis.set(`presence:state:${userId}`, effective, 'EX', PRESENCE_STATE_TTL_SECONDS);
    } catch {
      // Non-fatal
    }

    return {
      state: effective,
      publicState: toPublicPresenceState(effective),
      override,
      forcedHidden,
    };
  }

  public async refreshPresence(userId: string): Promise<void> {
    const key = `presence:${userId}`;
    await this.redis.expire(key, this.ttlSeconds);
    await this.redis.expire(`presence:state:${userId}`, PRESENCE_STATE_TTL_SECONDS).catch(() => {});
    await this.redis.expire(`presence:devices:${userId}`, PRESENCE_STATE_TTL_SECONDS).catch(() => {});
  }

  public async publishPresenceUpdate(
    conversationIds: string[],
    userId: string,
    online: boolean,
    lastSeenAt?: string,
    explicitState?: PresenceState
  ): Promise<void> {
    let effectiveLastSeenAt = lastSeenAt;
    if (this.coreUrl && this.internalToken) {
      const privacy = await getUserPrivacy(this.redis, this.coreUrl, this.internalToken, userId);
      if (privacy.showOnlineStatus === 'nobody') {
        return;
      }
      if (privacy.showLastSeen === 'nobody') {
        effectiveLastSeenAt = undefined;
      }
    }

    let resolvedState: PresenceState;
    if (explicitState) {
      resolvedState = toPublicPresenceState(explicitState);
    } else {
      const resolved = await this.resolveState(userId);
      if (resolved.forcedHidden) {
        return;
      }
      resolvedState = online ? resolved.publicState : 'offline';
      if (resolved.state === 'hidden') {
        resolvedState = 'offline';
      }
    }

    const effectiveOnline = resolvedState !== 'offline' && online;
    const payload: PresencePayload = {
      type: 'presence.update',
      userId,
      state: effectiveOnline ? resolvedState : 'offline',
      online: effectiveOnline,
      ...(effectiveLastSeenAt ? { lastSeenAt: effectiveLastSeenAt } : {}),
    };

    const message = JSON.stringify(payload);
    for (const convId of conversationIds) {
      try {
        await this.redis.publish(`ws:conv:${convId}`, message);
      } catch {
        // Continue publishing to remaining channels
      }
    }
  }

  public async getOnlineUsersSnapshot(
    userIds: string[]
  ): Promise<Array<{ userId: string; online: boolean; state: PresenceState }>> {
    const uniqueIds = Array.from(new Set(userIds.filter(Boolean)));
    if (uniqueIds.length === 0) return [];

    const pipeline = this.redis.pipeline();
    for (const uid of uniqueIds) {
      pipeline.hget(`presence:${uid}`, 'sockets');
      pipeline.get(`presence:state:${uid}`);
    }
    const results = await pipeline.exec();
    if (!results) return [];

    const candidateOnline: Array<{ userId: string; state: PresenceState }> = [];
    for (let i = 0; i < uniqueIds.length; i++) {
      const uid = uniqueIds[i];
      const [sockErr, sockVal] = results[i * 2] || [];
      const [stateErr, stateVal] = results[i * 2 + 1] || [];
      const rawState = !stateErr && typeof stateVal === 'string' ? (stateVal as PresenceState) : null;
      const isConnected = !sockErr && Number(sockVal) > 0;
      if (!uid || !isConnected) continue;
      if (rawState === 'hidden' || rawState === 'offline') continue;
      candidateOnline.push({
        userId: uid,
        state: rawState || 'active',
      });
    }

    if (candidateOnline.length === 0) return [];

    if (!this.coreUrl || !this.internalToken) {
      return candidateOnline.map((item) => ({
        userId: item.userId,
        online: true,
        state: item.state,
      }));
    }

    const privacyChecks = await Promise.all(
      candidateOnline.map(async (item) => {
        const privacy = await getUserPrivacy(this.redis, this.coreUrl!, this.internalToken!, item.userId);
        return { ...item, show: privacy.showOnlineStatus !== 'nobody' };
      })
    );

    const visibleUsers: Array<{ userId: string; online: boolean; state: PresenceState }> = [];
    for (const item of privacyChecks) {
      if (item.show) {
        visibleUsers.push({ userId: item.userId, online: true, state: item.state });
      }
    }
    return visibleUsers;
  }
}
