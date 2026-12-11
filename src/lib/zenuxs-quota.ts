import crypto from 'node:crypto';
import type { Config } from '../config.js';
import { AppError } from './errors.js';

export interface QuotaReservationResult {
  ok: boolean;
  usedBytes?: number;
  limitBytes?: number;
}

export interface QuotaSubscriptionResult {
  storageSynced: boolean;
  limitBytes: number;
  totalUsedBytes: number;
  remainingBytes: number;
  breakdown: {
    driveBytes: number;
    nebronBytes: number;
    otherBytes: number;
  };
  planName?: string;
}

export interface ZenuxsDriveFile {
  id: string;
  name: string;
  size: number;
  mimeType: string;
  updatedAt: string | null;
}

export interface ZenuxsDriveListResult {
  files: ZenuxsDriveFile[];
  connected: boolean;
}

export function signZenuxsHmac(
  secret: string,
  serviceId: string,
  timestamp: string,
  subject: string,
  body: string
): string {
  const bodyHash = crypto.createHash('sha256').update(body).digest('hex');
  const canonical = `${serviceId}\n${timestamp}\n${subject}\n${bodyHash}`;
  return crypto.createHmac('sha256', secret).update(canonical).digest('hex');
}

export class ZenuxsQuotaClient {
  constructor(
    private readonly cfg: Config,
    private readonly fetchImpl: typeof fetch = fetch
  ) {}

  private isConfigured(): boolean {
    return Boolean(this.cfg.ZENUXS_ACCOUNT_URL && this.cfg.ZENUXS_ACCOUNT_URL.trim().length > 0);
  }

  private buildHeaders(subject: string, bodyStr: string): Record<string, string> {
    const serviceId = 'nebron';
    const timestamp = String(Math.floor(Date.now() / 1000));
    const signature = signZenuxsHmac(
      this.cfg.ZENUXS_HMAC_SECRET,
      serviceId,
      timestamp,
      subject,
      bodyStr
    );
    return {
      'Content-Type': 'application/json',
      'X-Zenuxs-Service': serviceId,
      'X-Zenuxs-Timestamp': timestamp,
      'X-Zenuxs-User': subject,
      'X-Zenuxs-Signature': signature,
    };
  }

  async reserveQuota(zenuxsUserId: string | null | undefined, bytes: number): Promise<QuotaReservationResult> {
    if (!this.isConfigured()) {
      return { ok: true, usedBytes: 0, limitBytes: 5 * 1024 * 1024 * 1024 };
    }
    if (!zenuxsUserId) {
      throw new AppError(
        'storage_not_initialized',
        'Storage not initialized. Please log out and log in again.',
        400
      );
    }

    const baseUrl = this.cfg.ZENUXS_ACCOUNT_URL.replace(/\/+$/, '');
    const path = '/internal/quota/reserve';
    const bodyStr = JSON.stringify({
      userId: zenuxsUserId,
      bytes,
      appId: 'nebron',
    });

    const res = await this.fetchImpl(`${baseUrl}${path}`, {
      method: 'POST',
      headers: this.buildHeaders(zenuxsUserId, bodyStr),
      body: bodyStr,
    });

    if (res.status === 413) {
      throw new AppError('quota_exceeded', 'Storage quota exceeded', 413);
    }
    if (!res.ok) {
      const text = await res.text().catch(() => '');
      throw new AppError(
        'quota_service_error',
        `Quota reservation failed (${res.status}): ${text || res.statusText}`,
        502
      );
    }

    const data = (await res.json().catch(() => ({}))) as QuotaReservationResult;
    return { ...data, ok: true };
  }

  async refundQuota(zenuxsUserId: string | null | undefined, bytes: number): Promise<void> {
    if (!this.isConfigured() || !zenuxsUserId || bytes <= 0) {
      return;
    }

    const baseUrl = this.cfg.ZENUXS_ACCOUNT_URL.replace(/\/+$/, '');
    const path = '/internal/quota/refund';
    const bodyStr = JSON.stringify({
      userId: zenuxsUserId,
      bytes,
      appId: 'nebron',
    });

    const res = await this.fetchImpl(`${baseUrl}${path}`, {
      method: 'POST',
      headers: this.buildHeaders(zenuxsUserId, bodyStr),
      body: bodyStr,
    });

    if (!res.ok) {
      const text = await res.text().catch(() => '');
      throw new AppError(
        'quota_service_error',
        `Quota refund failed (${res.status}): ${text || res.statusText}`,
        502
      );
    }
  }

  async getSubscription(zenuxsUserId: string | null | undefined): Promise<QuotaSubscriptionResult> {
    const defaultLimit = 5 * 1024 * 1024 * 1024;
    if (!this.isConfigured()) {
      return {
        storageSynced: true,
        limitBytes: defaultLimit,
        totalUsedBytes: 0,
        remainingBytes: defaultLimit,
        breakdown: {
          driveBytes: 0,
          nebronBytes: 0,
          otherBytes: 0,
        },
        planName: 'Free',
      };
    }

    if (!zenuxsUserId) {
      return {
        storageSynced: false,
        limitBytes: defaultLimit,
        totalUsedBytes: 0,
        remainingBytes: defaultLimit,
        breakdown: {
          driveBytes: 0,
          nebronBytes: 0,
          otherBytes: 0,
        },
        planName: 'Syncing',
      };
    }

    const baseUrl = this.cfg.ZENUXS_ACCOUNT_URL.replace(/\/+$/, '');
    const path = `/zenuxs-storage/subscription?userId=${encodeURIComponent(zenuxsUserId)}`;

    const res = await this.fetchImpl(`${baseUrl}${path}`, {
      method: 'GET',
      headers: this.buildHeaders(zenuxsUserId, JSON.stringify({})),
    });

    if (!res.ok) {
      const text = await res.text().catch(() => '');
      throw new AppError(
        'quota_service_error',
        `Quota subscription lookup failed (${res.status}): ${text || res.statusText}`,
        502
      );
    }

    const data = (await res.json()) as {
      limitBytes?: number;
      totalUsedBytes?: number;
      remainingBytes?: number;
      usedBytes?: number;
      subscription?: { storageLimitBytes?: number; planName?: string };
      breakdown?: {
        driveBytes?: number;
        nebronBytes?: number;
        otherBytes?: number;
        driveFilesUsedBytes?: number;
        nebronChatUsedBytes?: number;
      };
      planName?: string;
    };
    const limitBytes = Number(
      data.limitBytes ?? data.subscription?.storageLimitBytes ?? defaultLimit
    );
    const driveBytes = Number(
      data.breakdown?.driveBytes ?? data.breakdown?.driveFilesUsedBytes ?? 0
    );
    const nebronBytes = Number(
      data.breakdown?.nebronBytes ?? data.breakdown?.nebronChatUsedBytes ?? 0
    );
    const otherBytes = Number(data.breakdown?.otherBytes ?? 0);
    const totalUsedBytes = Number(
      data.totalUsedBytes ?? data.usedBytes ?? (driveBytes + nebronBytes + otherBytes)
    );
    const remainingBytes = Number(
      data.remainingBytes ?? Math.max(0, limitBytes - totalUsedBytes)
    );
    return {
      storageSynced: true,
      limitBytes,
      totalUsedBytes,
      remainingBytes,
      breakdown: {
        driveBytes,
        nebronBytes,
        otherBytes,
      },
      planName: data.planName ?? data.subscription?.planName ?? 'Standard',
    };
  }

  async listZenuxsDriveFiles(
    zenuxsUserId: string | null | undefined
  ): Promise<ZenuxsDriveListResult> {
    if (!this.isConfigured() || !zenuxsUserId) {
      return { files: [], connected: false };
    }

    const baseUrl = this.cfg.ZENUXS_ACCOUNT_URL.replace(/\/+$/, '');
    const path = `/zenuxs-storage/files?userId=${encodeURIComponent(zenuxsUserId)}`;
    const bodyStr = JSON.stringify({ operation: 'list', path: '' });

    const res = await this.fetchImpl(`${baseUrl}${path}`, {
      method: 'POST',
      headers: this.buildHeaders(zenuxsUserId, bodyStr),
      body: bodyStr,
    });

    if (!res.ok) {
      return { files: [], connected: false };
    }

    const data = (await res.json().catch(() => ({}))) as {
      files?: Array<Record<string, unknown>>;
      items?: Array<Record<string, unknown>>;
    };
    const rawFiles = Array.isArray(data.files)
      ? data.files
      : Array.isArray(data.items)
        ? data.items
        : [];

    const files: ZenuxsDriveFile[] = rawFiles.map((f) => ({
      id: String(f.id ?? f.key ?? f.path ?? f.name ?? ''),
      name: String(f.name ?? f.key ?? 'Untitled'),
      size: Number(f.size ?? 0),
      mimeType: String(f.mimeType ?? f.contentType ?? 'application/octet-stream'),
      updatedAt: f.updatedAt
        ? String(f.updatedAt)
        : f.lastModified
          ? String(f.lastModified)
          : null,
    }));

    return { files, connected: true };
  }
}
