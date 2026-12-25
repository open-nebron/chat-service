import crypto from 'node:crypto';
import {
  S3Client,
  PutObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  DeleteObjectCommand,
  type HeadObjectCommandOutput,
} from '@aws-sdk/client-s3';
import { getSignedUrl } from '@aws-sdk/s3-request-presigner';
import type { Config } from '../config.js';

let cachedClientKey = '';
let cachedS3Client: S3Client | null = null;
let cachedPresignClientKey = '';
let cachedPresignS3Client: S3Client | null = null;

export function getR2Client(cfg: Config): S3Client {
  const key = `${cfg.R2_ENDPOINT}|${cfg.R2_ACCESS_KEY_ID}|${cfg.NODE_ENV}`;
  if (cachedS3Client && cachedClientKey === key) {
    return cachedS3Client;
  }

  cachedClientKey = key;
  cachedS3Client = new S3Client({
    region: 'auto',
    endpoint: cfg.R2_ENDPOINT,
    credentials: {
      accessKeyId: cfg.R2_ACCESS_KEY_ID,
      secretAccessKey: cfg.R2_SECRET_ACCESS_KEY,
    },
    forcePathStyle: !cfg.R2_ENDPOINT.includes('cloudflarestorage.com'),
  });

  return cachedS3Client;
}

export function getR2PresignClient(cfg: Config): S3Client {
  const presignEndpoint = cfg.R2_CLIENT_ENDPOINT || cfg.R2_ENDPOINT;
  const key = `${presignEndpoint}|${cfg.R2_ACCESS_KEY_ID}|${cfg.NODE_ENV}`;
  if (cachedPresignS3Client && cachedPresignClientKey === key) {
    return cachedPresignS3Client;
  }

  cachedPresignClientKey = key;
  cachedPresignS3Client = new S3Client({
    region: 'auto',
    endpoint: presignEndpoint,
    credentials: {
      accessKeyId: cfg.R2_ACCESS_KEY_ID,
      secretAccessKey: cfg.R2_SECRET_ACCESS_KEY,
    },
    forcePathStyle: !cfg.R2_ENDPOINT.includes('cloudflarestorage.com'),
  });

  return cachedPresignS3Client;
}

const MIME_TO_EXT: Record<string, string> = {
  'image/jpeg': 'jpg',
  'image/png': 'png',
  'image/webp': 'webp',
  'image/gif': 'gif',
  'video/mp4': 'mp4',
  'video/webm': 'webm',
  'audio/mpeg': 'mp3',
  'audio/mp3': 'mp3',
  'audio/mp4': 'm4a',
  'audio/m4a': 'm4a',
  'audio/x-m4a': 'm4a',
  'audio/aac': 'aac',
  'audio/wav': 'wav',
  'audio/x-wav': 'wav',
  'audio/ogg': 'ogg',
  'audio/webm': 'webm',
  'application/pdf': 'pdf',
  'application/octet-stream': 'bin',
};

export function generateChatMediaKey(userId: string, mimeType: string, isEncrypted: boolean): string {
  const baseMime = (mimeType || '').split(';')[0]!.trim().toLowerCase();
  const ext = isEncrypted ? 'enc' : (MIME_TO_EXT[baseMime] || 'bin');
  return `chat-media/${userId}/${crypto.randomUUID()}.${ext}`;
}

export async function createPresignedPutUrl(
  cfg: Config,
  fileKey: string,
  mimeType: string,
  _fileSize: number,
  expiresInSeconds: number = 300
): Promise<string> {
  const s3 = getR2PresignClient(cfg);
  const cmd = new PutObjectCommand({
    Bucket: cfg.R2_BUCKET,
    Key: fileKey,
    ContentType: mimeType || 'application/octet-stream',
  });
  return getSignedUrl(s3, cmd, { expiresIn: expiresInSeconds });
}

export async function createPresignedGetUrl(
  cfg: Config,
  fileKey: string,
  expiresInSeconds: number = 3600
): Promise<string> {
  const s3 = getR2PresignClient(cfg);
  const cmd = new GetObjectCommand({
    Bucket: cfg.R2_BUCKET,
    Key: fileKey,
  });
  return getSignedUrl(s3, cmd, { expiresIn: expiresInSeconds });
}

export async function headR2Object(
  cfg: Config,
  fileKey: string
): Promise<HeadObjectCommandOutput | null> {
  const s3 = getR2Client(cfg);
  try {
    return await s3.send(
      new HeadObjectCommand({
        Bucket: cfg.R2_BUCKET,
        Key: fileKey,
      })
    );
  } catch (err: any) {
    if (err?.name === 'NotFound' || err?.$metadata?.httpStatusCode === 404) {
      return null;
    }
    throw err;
  }
}

export async function deleteR2Object(cfg: Config, fileKey: string): Promise<void> {
  const s3 = getR2Client(cfg);
  try {
    await s3.send(
      new DeleteObjectCommand({
        Bucket: cfg.R2_BUCKET,
        Key: fileKey,
      })
    );
  } catch (err: any) {
    if (err?.name === 'NotFound' || err?.$metadata?.httpStatusCode === 404) {
      return;
    }
    throw err;
  }
}
