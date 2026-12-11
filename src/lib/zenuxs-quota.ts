import crypto from 'node:crypto';
import type { Config } from '../config.js';
import { AppError } from './errors.js';

export interface QuotaReservationResult {
  ok: boolean;
  usedBytes?: number;
  limitBytes?: number;
}

export interface QuotaSubscriptionResult {
  usedBytes: number;
  limitBytes: number;
  nebronChatBytes?: number;
  planName?: string;
}

export function signZenuxsHmac(
  secret: string,
  serviceId: string,
  timestamp: string,
  userEmail: string,
  body: string
): string {
  const bodyHash = crypto.createHash('sha256').update(body).digest('hex');
  const canonical = `${serviceId}\n${timestamp}\n${userEmail}\n${bodyHash}`;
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

  private buildHeaders(userEmail: string, bodyStr: string): Record<string, string> {
    const serviceId = 'nebron';
    const timestamp = String(Math.floor(Date.now() / 1000));
    const signature = signZenuxsHmac(
      this.cfg.ZENUXS_HMAC_SECRET,
      serviceId,
      timestamp,
      userEmail,
      bodyStr
    );
    return {
      'Content-Type': 'application/json',
      'X-Zenuxs-Service': serviceId,
      'X-Zenuxs-Timestamp': timestamp,
      'X-Zenuxs-User': userEmail,
      'X-Zenuxs-Signature': signature,
    };
  }

  async reserveQuota(userEmail: string, bytes: number): Promise<QuotaReservationResult> {
    if (!this.isConfigured()) {
      return { ok: true, usedBytes: 0, limitBytes: 5 * 1024 * 1024 * 1024 };
    }

    const baseUrl = this.cfg.ZENUXS_ACCOUNT_URL.replace(/\/+$/, '');
    const path = '/internal/quota/reserve';
    const bodyStr = JSON.stringify({
      email: userEmail,
      bytes,
      appId: 'nebron',
    });

    const res = await this.fetchImpl(`${baseUrl}${path}`, {
      method: 'POST',
      headers: this.buildHeaders(userEmail, bodyStr),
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

  async refundQuota(userEmail: string, bytes: number): Promise<void> {
    if (!this.isConfigured() || bytes <= 0) {
      return;
    }

    const baseUrl = this.cfg.ZENUXS_ACCOUNT_URL.replace(/\/+$/, '');
    const path = '/internal/quota/refund';
    const bodyStr = JSON.stringify({
      email: userEmail,
      bytes,
      source: 'nebron-chat',
    });

    const res = await this.fetchImpl(`${baseUrl}${path}`, {
      method: 'POST',
      headers: this.buildHeaders(userEmail, bodyStr),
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

  async getSubscription(userEmail: string): Promise<QuotaSubscriptionResult> {
    if (!this.isConfigured()) {
      return {
        usedBytes: 0,
        limitBytes: 5 * 1024 * 1024 * 1024,
        nebronChatBytes: 0,
        planName: 'Free',
      };
    }

    const baseUrl = this.cfg.ZENUXS_ACCOUNT_URL.replace(/\/+$/, '');
    const path = `/zenuxs-storage/subscription?email=${encodeURIComponent(userEmail)}`;

    const res = await this.fetchImpl(`${baseUrl}${path}`, {
      method: 'GET',
      headers: this.buildHeaders(userEmail, JSON.stringify({})),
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
      usedBytes?: number;
      totalUsedBytes?: number;
      limitBytes?: number;
      subscription?: { storageLimitBytes?: number; planName?: string };
      breakdown?: { nebronChatUsedBytes?: number };
      nebronChatBytes?: number;
      planName?: string;
    };
    return {
      usedBytes: Number(data.totalUsedBytes ?? data.usedBytes ?? 0),
      limitBytes: Number(
        data.subscription?.storageLimitBytes ?? data.limitBytes ?? 5 * 1024 * 1024 * 1024
      ),
      nebronChatBytes: Number(
        data.breakdown?.nebronChatUsedBytes ?? data.nebronChatBytes ?? 0
      ),
      planName: data.subscription?.planName ?? data.planName ?? 'Standard',
    };
  }
}
