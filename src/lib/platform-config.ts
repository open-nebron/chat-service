import type { Redis } from 'ioredis';

export interface PlatformConfig {
  groups: { maxUsersPerGroup: number; maxGroupNameLength: number };
  uploads: {
    maxFileUploadMb: number;
    maxImageUploadMb: number;
    maxVideoUploadMb: number;
    maxAudioUploadMb: number;
    uploadsEnabled: boolean;
  };
  chat: { maxMessageLength: number; wsMaxConnectionsPerUser: number; allowE2eOnlyMode: boolean };
  rateLimits: { messagesPerMinute: number; groupCreatesPerMinute: number; uploadsPerMinute: number };
  platform: { maintenanceMode: boolean; maintenanceMessage: string };
}

const DEFAULTS: PlatformConfig = {
  groups: { maxUsersPerGroup: 100, maxGroupNameLength: 100 },
  uploads: {
    maxFileUploadMb: 100,
    maxImageUploadMb: 15,
    maxVideoUploadMb: 100,
    maxAudioUploadMb: 25,
    uploadsEnabled: true,
  },
  chat: { maxMessageLength: 4000, wsMaxConnectionsPerUser: 5, allowE2eOnlyMode: false },
  rateLimits: { messagesPerMinute: 30, groupCreatesPerMinute: 5, uploadsPerMinute: 20 },
  platform: { maintenanceMode: false, maintenanceMessage: '' },
};

let cache: { expiresAt: number; value: PlatformConfig } | null = null;

export async function getPlatformConfig(redis?: Redis | null): Promise<PlatformConfig> {
  const now = Date.now();
  if (cache && now < cache.expiresAt) return cache.value;

  let value = DEFAULTS;
  if (redis) {
    try {
      const raw = await redis.get('platform:config');
      if (raw) {
        const parsed = JSON.parse(raw) as Partial<PlatformConfig>;
        value = {
          groups: { ...DEFAULTS.groups, ...(parsed.groups || {}) },
          uploads: { ...DEFAULTS.uploads, ...(parsed.uploads || {}) },
          chat: { ...DEFAULTS.chat, ...(parsed.chat || {}) },
          rateLimits: { ...DEFAULTS.rateLimits, ...(parsed.rateLimits || {}) },
          platform: { ...DEFAULTS.platform, ...(parsed.platform || {}) },
        };
      }
    } catch {
      // Fail open to defaults
    }
  }
  cache = { expiresAt: now + 10_000, value };
  return value;
}
