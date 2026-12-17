/** Typed payload envelope with W3C traceparent and SHA-256 payload fingerprinting. */
import * as crypto from 'crypto';

export const PAYLOAD_VERSION = 2;

export interface TaskEnvelope<T = unknown> {
  v: number;
  type: string;
  idempotencyKey: string;
  partitionKey: string;
  traceparent?: string;
  payloadHash?: string;
  createdAt: number;
  payload: T;
}

function canonicalStringify(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalStringify).join(',')}]`;
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalStringify(obj[k])}`).join(',')}}`;
}

export function computePayloadHash(type: string, partitionKey: string, payload: unknown): string {
  const h = crypto.createHash('sha256');
  h.update(JSON.stringify([type, partitionKey, canonicalStringify(payload)]));
  return `sha256:${h.digest('hex').slice(0, 16)}`;
}

export function generateTraceparent(): string {
  const traceId = crypto.randomBytes(16).toString('hex');
  const spanId = crypto.randomBytes(8).toString('hex');
  return `00-${traceId}-${spanId}-01`;
}

export function encodeEnvelope<T>(input: {
  type: string;
  idempotencyKey: string;
  partitionKey: string;
  payload: T;
  traceparent?: string;
  payloadHash?: string;
}): string {
  const envelope: TaskEnvelope<T> = {
    v: PAYLOAD_VERSION,
    type: input.type,
    idempotencyKey: input.idempotencyKey,
    partitionKey: input.partitionKey,
    traceparent: input.traceparent ?? generateTraceparent(),
    payloadHash: input.payloadHash ?? computePayloadHash(input.type, input.partitionKey, input.payload),
    createdAt: Date.now(),
    payload: input.payload,
  };
  return JSON.stringify(envelope);
}

export class EnvelopeDecodeError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'EnvelopeDecodeError';
  }
}

export function decodeEnvelope<T = unknown>(raw: string): TaskEnvelope<T> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new EnvelopeDecodeError('envelope is not valid JSON');
  }
  if (typeof parsed !== 'object' || parsed === null) {
    throw new EnvelopeDecodeError('envelope must be a JSON object');
  }
  const env = parsed as Record<string, unknown>;
  if (env['v'] !== 1 && env['v'] !== PAYLOAD_VERSION) {
    throw new EnvelopeDecodeError(`unsupported envelope version: ${String(env['v'])}`);
  }
  if (typeof env['type'] !== 'string' || env['type'].length === 0) {
    throw new EnvelopeDecodeError('envelope.type must be a non-empty string');
  }
  if (typeof env['idempotencyKey'] !== 'string' || env['idempotencyKey'].length === 0) {
    throw new EnvelopeDecodeError('envelope.idempotencyKey is required');
  }
  if (typeof env['partitionKey'] !== 'string' || env['partitionKey'].length === 0) {
    throw new EnvelopeDecodeError('envelope.partitionKey is required');
  }
  return parsed as TaskEnvelope<T>;
}
