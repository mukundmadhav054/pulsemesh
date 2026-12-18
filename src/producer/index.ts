/**
 * Ingestion API: strict validation, bounded sliding-window rate limiting,
 * SHA-256 payload-hashed idempotency, and consistent-hash shard routing.
 */
import { InMemoryStreams, shardStreamName } from '../broker/streams';
import { computePayloadHash, encodeEnvelope, generateTraceparent } from '../schemas';

export class IdempotencyKeyRequiredError extends Error {
  constructor() {
    super('idempotencyKey is required');
    this.name = 'IdempotencyKeyRequiredError';
  }
}

export class IdempotencyConflictError extends Error {
  constructor(key: string) {
    super(`idempotencyKey "${key}" was already used with a different payload`);
    this.name = 'IdempotencyConflictError';
  }
}

export class ValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ValidationError';
  }
}

export class RateLimitError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'RateLimitError';
  }
}

export interface IngestInput {
  type: string;
  partitionKey: string;
  payload: unknown;
  idempotencyKey?: string;
  bucket?: string;
  traceparent?: string;
}

export interface IngestResult {
  entryId: string;
  deduplicated: boolean;
  stream: string;
  traceparent: string;
  payloadHash: string;
}

function stringSchema(
  value: unknown,
  field: string,
  opts: { min?: number; max?: number; required?: boolean } = {},
): string {
  const { min = 1, max = 256, required = true } = opts;
  if (value === undefined || value === null || value === '') {
    if (!required) return '';
    throw new ValidationError(`${field} is required`);
  }
  if (typeof value !== 'string') throw new ValidationError(`${field} must be a string`);
  if (value.length < min) throw new ValidationError(`${field} must not be empty`);
  if (value.length > max) throw new ValidationError(`${field} must be <= ${max} chars`);
  if (/[\x00-\x1f\x7f]/.test(value)) {
    throw new ValidationError(`${field} contains invalid control characters`);
  }
  return value;
}

export class SlidingWindowRateLimiter {
  private hits = new Map<string, number[]>();

  constructor(
    private readonly maxRequests: number = 100,
    private readonly windowMs: number = 60_000,
    private readonly maxBuckets: number = 10_000,
  ) {}

  check(bucket: string, now = Date.now()): void {
    const cutoff = now - this.windowMs;
    if (this.hits.size >= this.maxBuckets && !this.hits.has(bucket)) {
      for (const [k, stamps] of this.hits.entries()) {
        if (stamps.every((t) => t <= cutoff)) this.hits.delete(k);
        if (this.hits.size < this.maxBuckets) break;
      }
      if (this.hits.size >= this.maxBuckets) {
        throw new RateLimitError(`rate limiter bucket capacity exceeded (${this.maxBuckets})`);
      }
    }
    const kept = (this.hits.get(bucket) ?? []).filter((t) => t > cutoff);
    if (kept.length >= this.maxRequests) {
      throw new RateLimitError(
        `rate limit exceeded for bucket "${bucket}" (${this.maxRequests}/${this.windowMs}ms)`,
      );
    }
    kept.push(now);
    this.hits.set(bucket, kept);
  }

  snapshotBucket(bucket: string, now = Date.now()): { used: number; limit: number; remaining: number } {
    const cutoff = now - this.windowMs;
    const kept = (this.hits.get(bucket) ?? []).filter((t) => t > cutoff);
    return {
      used: kept.length,
      limit: this.maxRequests,
      remaining: Math.max(0, this.maxRequests - kept.length),
    };
  }

  reset(): void {
    this.hits.clear();
  }
}

export interface ProducerOptions {
  stream?: string;
  shardCount?: number;
  rateLimitMax?: number;
  rateLimitWindowMs?: number;
}

export class IngestService {
  private readonly limiter: SlidingWindowRateLimiter;
  private readonly stream: string;
  private readonly shardCount: number;

  constructor(
    private readonly streams: InMemoryStreams,
    opts: ProducerOptions = {},
  ) {
    this.stream = opts.stream ?? 'pulsemesh:tasks';
    const shards = opts.shardCount ?? 1;
    if (!Number.isInteger(shards) || shards < 1) {
      throw new ValidationError('shardCount must be an integer >= 1');
    }
    this.shardCount = shards;
    this.limiter = new SlidingWindowRateLimiter(
      opts.rateLimitMax ?? 1000,
      opts.rateLimitWindowMs ?? 60_000,
    );
  }

  ingest(input: IngestInput): IngestResult {
    if (!input.idempotencyKey) throw new IdempotencyKeyRequiredError();
    const type = stringSchema(input.type, 'type', { max: 64 });
    const partitionKey = stringSchema(input.partitionKey, 'partitionKey', { max: 128 });
    const idempotencyKey = stringSchema(input.idempotencyKey, 'idempotencyKey', { max: 128 });
    if (typeof input.payload !== 'object' || input.payload === null || Array.isArray(input.payload)) {
      throw new ValidationError('payload must be a non-null JSON object');
    }

    this.limiter.check(input.bucket ?? 'default');

    const traceparent = input.traceparent ?? generateTraceparent();
    const payloadHash = computePayloadHash(type, partitionKey, input.payload);
    const targetStream = shardStreamName(this.stream, partitionKey, this.shardCount);
    const body = encodeEnvelope({
      type,
      idempotencyKey,
      partitionKey,
      payload: input.payload,
      traceparent,
      payloadHash,
    });

    const res = this.streams.xaddDetailed(
      targetStream,
      {
        idempotencyKey,
        partitionKey,
        body,
        type,
        payloadHash,
      },
      Date.now(),
      this.stream,
    );
    if (res.conflict) {
      throw new IdempotencyConflictError(idempotencyKey);
    }
    return {
      entryId: res.entryId,
      deduplicated: res.deduplicated,
      stream: targetStream,
      traceparent,
      payloadHash,
    };
  }

  get targetStreams(): string[] {
    if (this.shardCount <= 1) return [this.stream];
    return Array.from({ length: this.shardCount }, (_, i) => `${this.stream}:shard-${i}`);
  }

  get rateLimiter(): SlidingWindowRateLimiter {
    return this.limiter;
  }
}
