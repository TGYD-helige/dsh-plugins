/**
 * Built-in S3-compatible whole-file transport.
 *
 * `@aws-sdk/client-s3` is an optional peer dependency imported dynamically only
 * when this transport initializes. Never requests byte ranges and never logs or
 * persists credentials.
 */

/* eslint-disable @typescript-eslint/no-explicit-any */

import type {
  GetObjectParams,
  GetObjectResult,
  HeadObjectParams,
  HeadObjectResult,
  ObjectStorageTransport,
  PutObjectParams,
  PutObjectResult,
  S3ArchiveConfig,
} from './transport.js';

export type S3SdkLoader = () => Promise<any>;

async function defaultLoadS3Sdk(): Promise<any> {
  // Dynamic specifier keeps TypeScript and bundlers from requiring the optional peer at build time.
  const specifier = '@aws-sdk/client-s3';
  return import(specifier);
}

async function bodyToUint8Array(body: any): Promise<Uint8Array> {
  if (!body) return new Uint8Array(0);
  if (body instanceof Uint8Array) return body;
  if (typeof body.transformToByteArray === 'function') {
    return await body.transformToByteArray();
  }
  const chunks: Uint8Array[] = [];
  let total = 0;
  for await (const chunk of body) {
    const bytes = chunk instanceof Uint8Array ? chunk : Buffer.from(chunk);
    chunks.push(bytes);
    total += bytes.byteLength;
  }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return merged;
}

function isNotFoundError(error: any): boolean {
  const name = error?.name ?? error?.Code ?? error?.code;
  // Never mask a missing/misconfigured bucket as an absent object key.
  if (name === 'NoSuchBucket') return false;
  if (name === 'NoSuchKey' || name === 'NotFound') return true;
  return error?.$metadata?.httpStatusCode === 404;
}

function base64ToHex(value: unknown): string | undefined {
  if (typeof value !== 'string' || !value) return undefined;
  return Buffer.from(value, 'base64').toString('hex');
}

function hexToBase64(value: string): string {
  return Buffer.from(value, 'hex').toString('base64');
}

export class S3ArchiveTransport implements ObjectStorageTransport {
  private clientPromise: Promise<{ client: any; sdk: any }> | undefined;

  constructor(
    private readonly config: S3ArchiveConfig,
    private readonly loadSdk: S3SdkLoader = defaultLoadS3Sdk,
  ) {
    if (!config.bucket) {
      throw new Error('S3 archive bucket is required');
    }
  }

  private getClient(): Promise<{ client: any; sdk: any }> {
    if (!this.clientPromise) {
      this.clientPromise = (async () => {
        const sdk = await this.loadSdk();
        const clientConfig: Record<string, unknown> = {
          region: this.config.region || 'us-east-1',
          forcePathStyle: Boolean(this.config.forcePathStyle),
        };
        if (this.config.endpoint) {
          clientConfig.endpoint = this.config.endpoint;
        }
        if (this.config.accessKeyId || this.config.secretAccessKey) {
          clientConfig.credentials = {
            accessKeyId: this.config.accessKeyId,
            secretAccessKey: this.config.secretAccessKey,
            ...(this.config.sessionToken ? { sessionToken: this.config.sessionToken } : {}),
          };
        }
        const client = new sdk.S3Client(clientConfig);
        return { client, sdk };
      })().catch((error) => {
        this.clientPromise = undefined;
        throw error;
      });
    }
    return this.clientPromise;
  }

  async putObject(params: PutObjectParams): Promise<PutObjectResult> {
    const { client, sdk } = await this.getClient();
    const command = new sdk.PutObjectCommand({
      Bucket: this.config.bucket,
      Key: params.key,
      Body: params.body,
      ...(params.contentType ? { ContentType: params.contentType } : {}),
      ...(params.sha256
        ? {
            ChecksumAlgorithm: 'SHA256',
            ChecksumSHA256: hexToBase64(params.sha256),
          }
        : {}),
    });
    const response = await client.send(
      command,
      params.signal ? { abortSignal: params.signal } : undefined,
    );
    const validatedSha256 = base64ToHex(response?.ChecksumSHA256);
    return {
      ...(typeof response?.VersionId === 'string' ? { versionId: response.VersionId } : {}),
      ...(typeof response?.ETag === 'string' ? { etag: response.ETag } : {}),
      ...(validatedSha256 ? { sha256: validatedSha256 } : {}),
    };
  }

  async getObject(params: GetObjectParams): Promise<GetObjectResult | null> {
    const { client, sdk } = await this.getClient();
    // Whole-file download only: never pass Range.
    const command = new sdk.GetObjectCommand({
      Bucket: this.config.bucket,
      Key: params.key,
      ...(params.versionId ? { VersionId: params.versionId } : {}),
    });
    try {
      const response = await client.send(
        command,
        params.signal ? { abortSignal: params.signal } : undefined,
      );
      const body = await bodyToUint8Array(response?.Body);
      return {
        body,
        ...(typeof response?.VersionId === 'string' ? { versionId: response.VersionId } : {}),
        ...(typeof response?.ETag === 'string' ? { etag: response.ETag } : {}),
      };
    } catch (error) {
      if (isNotFoundError(error)) return null;
      throw error;
    }
  }

  async headObject(params: HeadObjectParams): Promise<HeadObjectResult> {
    const { client, sdk } = await this.getClient();
    const command = new sdk.HeadObjectCommand({
      Bucket: this.config.bucket,
      Key: params.key,
      ChecksumMode: 'ENABLED',
      ...(params.versionId ? { VersionId: params.versionId } : {}),
    });
    try {
      const response = await client.send(
        command,
        params.signal ? { abortSignal: params.signal } : undefined,
      );
      const validatedSha256 = base64ToHex(response?.ChecksumSHA256);
      return {
        exists: true,
        ...(typeof response?.ContentLength === 'number'
          ? { sizeBytes: response.ContentLength }
          : {}),
        ...(typeof response?.VersionId === 'string' ? { versionId: response.VersionId } : {}),
        ...(typeof response?.ETag === 'string' ? { etag: response.ETag } : {}),
        ...(validatedSha256 ? { sha256: validatedSha256 } : {}),
      };
    } catch (error) {
      if (isNotFoundError(error)) return { exists: false };
      throw error;
    }
  }

  async close(): Promise<void> {
    if (!this.clientPromise) return;
    const loaded = await this.clientPromise.catch(() => undefined);
    this.clientPromise = undefined;
    loaded?.client?.destroy?.();
  }
}

/** Build a stable, non-secret destination ID for fixed S3 config (never includes credentials). */
export function fixedS3DestinationId(config: S3ArchiveConfig): string {
  const endpoint = config.endpoint ? config.endpoint.replace(/\/+$/, '') : 'aws';
  const region = config.region || 'us-east-1';
  return `s3:${endpoint}/${region}/${config.bucket}`;
}
