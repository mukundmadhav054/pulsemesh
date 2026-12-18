/**
 * Redis Streams abstraction with consistent-hash sharding, bounded memory,
 * payload-hashed idempotency, and unified async StreamBroker interface.
 */

import type { createClient } from 'redis';

export type RedisClient = ReturnType<typeof createClient>;

export interface StreamFields {
  idempotencyKey: string;
  partitionKey: string;
  body: string;
  type: string;
  payloadHash?: string;
}

export interface StreamRecord extends StreamFields {
  id: string;
  deliveries: number;
  enqueuedAt: number;
  deliveredAt: number;
  owner: string | null;
}

export interface XAddDetailedResult {
  entryId: string;
  deduplicated: boolean;
  conflict: boolean;
}

export interface StreamBroker {
  xadd(stream: string, fields: StreamFields, dedupeScope?: string): Promise<string> | string;
  ensureGroup?(stream: string, group: string): Promise<void>;
  xreadgroup(stream: string, group: string, consumer: string, count?: number): Promise<StreamRecord[]> | StreamRecord[];
  xack(stream: string, group: string, id: string): Promise<number> | number;
  xautoclaim(stream: string, group: string, consumer: string, minIdleMs: number, count?: number): Promise<StreamRecord[]> | StreamRecord[];
  xpending(stream: string, group: string): Promise<StreamRecord[]> | StreamRecord[];
  xlen(stream: string): Promise<number> | number;
  release(stream: string, id: string): Promise<void> | void;
  quit?(): Promise<void>;
}

export const MAX_DELIVERIES = 5;

export class IdempotencyCapacityError extends Error {
  constructor(scope: string, limit: number) {
    super(`idempotency key capacity reached for "${scope}" (limit=${limit})`);
    this.name = 'IdempotencyCapacityError';
  }
}

export function fnv1a32(input: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < input.length; i++) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return hash >>> 0;
}

export function shardIndexForKey(partitionKey: string, shardCount: number): number {
  if (shardCount <= 1) return 0;
  return fnv1a32(partitionKey) % shardCount;
}

export function shardStreamName(baseStream: string, partitionKey: string, shardCount: number): string {
  if (shardCount <= 1) return baseStream;
  return `${baseStream}:shard-${shardIndexForKey(partitionKey, shardCount)}`;
}

function nextId(counter: number): string {
  return `${Date.now()}-${counter}`;
}

interface SeenKeyMeta {
  entryId: string;
  payloadHash?: string;
  expiresAt: number;
}

export interface InMemoryStreamsOptions {
  maxStreamLen?: number;
  idempotencyTtlMs?: number;
  maxSeenKeys?: number;
}

export class InMemoryStreams implements StreamBroker {
  private streams = new Map<string, StreamRecord[]>();
  private acked = new Map<string, Map<string, Set<string>>>();
  private seenKeys = new Map<string, Map<string, SeenKeyMeta>>();
  private counter = 0;
  private readonly maxStreamLen: number;
  private readonly idempotencyTtlMs: number;
  private readonly maxSeenKeys: number;

  constructor(opts: InMemoryStreamsOptions = {}) {
    this.maxStreamLen = opts.maxStreamLen ?? 20_000;
    this.idempotencyTtlMs = opts.idempotencyTtlMs ?? 3_600_000;
    this.maxSeenKeys = opts.maxSeenKeys ?? 100_000;
  }

  private groupAcks(stream: string, group: string): Set<string> {
    let groups = this.acked.get(stream);
    if (!groups) {
      groups = new Map();
      this.acked.set(stream, groups);
    }
    let set = groups.get(group);
    if (!set) {
      set = new Set();
      groups.set(group, set);
    }
    return set;
  }

  private trimStreamIfNeeded(stream: string): void {
    const list = this.streams.get(stream);
    if (!list || list.length <= this.maxStreamLen) return;
    const groups = this.acked.get(stream);
    const excess = list.length - this.maxStreamLen;
    let removed = 0;
    const kept: StreamRecord[] = [];
    for (const rec of list) {
      if (removed < excess) {
        const allAcked =
          groups && groups.size > 0
            ? Array.from(groups.values()).every((set) => set.has(rec.id))
            : false;
        if (allAcked) {
          removed += 1;
          if (groups) {
            for (const set of groups.values()) set.delete(rec.id);
          }
          continue;
        }
      }
      kept.push(rec);
    }
    this.streams.set(stream, kept);
  }

  xaddDetailed(
    stream: string,
    fields: StreamFields,
    now = Date.now(),
    dedupeScope = stream,
  ): XAddDetailedResult {
    let keys = this.seenKeys.get(dedupeScope);
    if (!keys) {
      keys = new Map();
      this.seenKeys.set(dedupeScope, keys);
    }
    const existing = keys.get(fields.idempotencyKey);
    if (existing) {
      if (existing.expiresAt > now) {
        if (existing.payloadHash && fields.payloadHash && existing.payloadHash !== fields.payloadHash) {
          return { entryId: existing.entryId, deduplicated: false, conflict: true };
        }
        return { entryId: existing.entryId, deduplicated: true, conflict: false };
      }
      keys.delete(fields.idempotencyKey);
    }

    if (keys.size >= this.maxSeenKeys) {
      for (const [k, meta] of keys.entries()) {
        if (meta.expiresAt <= now) keys.delete(k);
        if (keys.size < this.maxSeenKeys) break;
      }
      if (keys.size >= this.maxSeenKeys) {
        throw new IdempotencyCapacityError(dedupeScope, this.maxSeenKeys);
      }
    }

    const record: StreamRecord = {
      ...fields,
      id: nextId(this.counter++),
      deliveries: 0,
      enqueuedAt: now,
      deliveredAt: 0,
      owner: null,
    };
    const list = this.streams.get(stream) ?? [];
    list.push(record);
    this.streams.set(stream, list);
    keys.set(fields.idempotencyKey, {
      entryId: record.id,
      payloadHash: fields.payloadHash,
      expiresAt: now + this.idempotencyTtlMs,
    });
    this.trimStreamIfNeeded(stream);
    return { entryId: record.id, deduplicated: false, conflict: false };
  }

  xadd(stream: string, fields: StreamFields, dedupeScope = stream): string {
    return this.xaddDetailed(stream, fields, Date.now(), dedupeScope).entryId;
  }

  xreadgroup(stream: string, group: string, consumer: string, count = 10): StreamRecord[] {
    const acked = this.groupAcks(stream, group);
    const list = this.streams.get(stream) ?? [];
    const out: StreamRecord[] = [];
    for (const rec of list) {
      if (out.length >= count) break;
      if (acked.has(rec.id)) continue;
      if (rec.owner !== null) continue;
      rec.deliveries += 1;
      rec.deliveredAt = Date.now();
      rec.owner = consumer;
      out.push({ ...rec });
    }
    return out;
  }

  xack(stream: string, group: string, id: string): number {
    const acked = this.groupAcks(stream, group);
    if (acked.has(id)) return 0;
    const list = this.streams.get(stream) ?? [];
    if (!list.some((r) => r.id === id)) return 0;
    acked.add(id);
    this.trimStreamIfNeeded(stream);
    return 1;
  }

  xautoclaim(
    stream: string,
    _group: string,
    consumer: string,
    minIdleMs: number,
    count = 10,
  ): StreamRecord[] {
    const now = Date.now();
    const list = this.streams.get(stream) ?? [];
    const out: StreamRecord[] = [];
    for (const rec of list) {
      if (out.length >= count) break;
      if (rec.owner === null || rec.owner === consumer) continue;
      if (now - rec.deliveredAt < minIdleMs) continue;
      // Transfer ownership without burning a delivery/retry attempt
      rec.deliveredAt = now;
      rec.owner = consumer;
      out.push({ ...rec });
    }
    return out;
  }

  xpending(stream: string, group: string): StreamRecord[] {
    const acked = this.groupAcks(stream, group);
    return (this.streams.get(stream) ?? []).filter((r) => r.owner !== null && !acked.has(r.id));
  }

  xlen(stream: string): number {
    return (this.streams.get(stream) ?? []).length;
  }

  ackedCount(stream: string, group: string): number {
    return this.groupAcks(stream, group).size;
  }

  unackedCount(stream: string, group: string): number {
    const acked = this.groupAcks(stream, group);
    let count = 0;
    for (const rec of this.streams.get(stream) ?? []) {
      if (!acked.has(rec.id)) count += 1;
    }
    return count;
  }

  get(stream: string, id: string): StreamRecord | undefined {
    return (this.streams.get(stream) ?? []).find((r) => r.id === id);
  }

  release(stream: string, id: string): void {
    const rec = this.get(stream, id);
    if (rec) rec.owner = null;
  }

  listStreams(): string[] {
    return Array.from(this.streams.keys());
  }

  async quit(): Promise<void> {
    // no-op for in-memory broker
  }

  reset(): void {
    this.streams.clear();
    this.acked.clear();
    this.seenKeys.clear();
    this.counter = 0;
  }
}

export class RedisStreamBroker implements StreamBroker {
  private client: RedisClient | null = null;
  private readonly deliveries = new Map<string, number>();

  constructor(
    private readonly url: string,
    private readonly clientFactory?: () => Promise<RedisClient>,
  ) {}

  private deliveryKey(stream: string, group: string, id: string): string {
    return `${stream}\0${group}\0${id}`;
  }

  private async getClient(): Promise<RedisClient> {
    if (!this.client) {
      if (this.clientFactory) {
        this.client = await this.clientFactory();
      } else {
        // eslint-disable-next-line @typescript-eslint/no-require-imports
        const { createClient } = require('redis') as typeof import('redis');
        this.client = createClient({ url: this.url });
        await this.client.connect();
      }
    }
    return this.client;
  }

  async ping(): Promise<boolean> {
    const client = await this.getClient();
    return (await client.ping()) === 'PONG';
  }

  async ensureGroup(stream: string, group: string): Promise<void> {
    const client = await this.getClient();
    try {
      await client.xGroupCreate(stream, group, '0', { MKSTREAM: true });
    } catch (err: unknown) {
      if (!(err instanceof Error && err.message.includes('BUSYGROUP'))) throw err;
    }
  }

  async xadd(stream: string, fields: StreamFields, dedupeScope = stream): Promise<string> {
    const client = await this.getClient();
    const dedupeKey = `pulsemesh:idem:${encodeURIComponent(dedupeScope)}:${encodeURIComponent(fields.idempotencyKey)}`;
    const lua = `
      local existing = redis.call('GET', KEYS[1])
      if existing then
        local decoded = cjson.decode(existing)
        if decoded.payloadHash and decoded.payloadHash ~= '' and ARGV[5] ~= '' and decoded.payloadHash ~= ARGV[5] then
          return {'CONFLICT', decoded.entryId}
        end
        return {'DUP', decoded.entryId}
      end
      local id = redis.call('XADD', KEYS[2], '*', 'idempotencyKey', ARGV[1], 'partitionKey', ARGV[2], 'body', ARGV[3], 'type', ARGV[4], 'payloadHash', ARGV[5])
      local meta = cjson.encode({ entryId = id, payloadHash = ARGV[5] })
      redis.call('SET', KEYS[1], meta, 'PX', tonumber(ARGV[6]))
      return {'NEW', id}
    `;
    const res = (await client.eval(lua, {
      keys: [String(dedupeKey), String(stream)],
      arguments: [
        String(fields.idempotencyKey),
        String(fields.partitionKey),
        String(fields.body),
        String(fields.type),
        String(fields.payloadHash ?? ''),
        '3600000',
      ],
    })) as [string, string];
    if (res[0] === 'CONFLICT') {
      throw new Error(`idempotency conflict for key ${fields.idempotencyKey}`);
    }
    return res[1] ?? '';
  }

  async xreadgroup(stream: string, group: string, consumer: string, count = 10): Promise<StreamRecord[]> {
    const client = await this.getClient();
    await this.ensureGroup(stream, group);
    const res = await client.xReadGroup(group, consumer, [{ key: stream, id: '>' }], { COUNT: count });
    if (!res || res.length === 0) return [];
    const out: StreamRecord[] = [];
    for (const msg of res[0].messages ?? []) {
      const dKey = this.deliveryKey(stream, group, msg.id);
      const d = (this.deliveries.get(dKey) ?? 0) + 1;
      this.deliveries.set(dKey, d);
      out.push({
        id: msg.id,
        idempotencyKey: msg.message.idempotencyKey ?? '',
        partitionKey: msg.message.partitionKey ?? '',
        body: msg.message.body ?? '{}',
        type: msg.message.type ?? 'unknown',
        payloadHash: msg.message.payloadHash || undefined,
        deliveries: d,
        enqueuedAt: Number(msg.id.split('-')[0] ?? Date.now()),
        deliveredAt: Date.now(),
        owner: consumer,
      });
    }
    return out;
  }

  async xack(stream: string, group: string, id: string): Promise<number> {
    const client = await this.getClient();
    this.deliveries.delete(this.deliveryKey(stream, group, id));
    return client.xAck(stream, group, id);
  }

  async xautoclaim(stream: string, group: string, consumer: string, minIdleMs: number, count = 10): Promise<StreamRecord[]> {
    const client = await this.getClient();
    await this.ensureGroup(stream, group);
    const out: StreamRecord[] = [];
    let cursor = '0-0';
    do {
      const claimed = await client.xAutoClaim(stream, group, consumer, minIdleMs, cursor, {
        COUNT: Math.max(1, count - out.length),
      });
      cursor = claimed?.nextId ?? '0-0';
      for (const msg of claimed?.messages ?? []) {
        if (!msg) continue;
        const d = this.deliveries.get(this.deliveryKey(stream, group, msg.id)) ?? 1;
        out.push({
          id: msg.id,
          idempotencyKey: msg.message?.idempotencyKey ?? '',
          partitionKey: msg.message?.partitionKey ?? '',
          body: msg.message?.body ?? '{}',
          type: msg.message?.type ?? 'unknown',
          deliveries: d,
          enqueuedAt: Number(String(msg.id).split('-')[0] ?? Date.now()),
          deliveredAt: Date.now(),
          owner: consumer,
        });
      }
    } while (cursor !== '0-0' && out.length < count);
    return out;
  }

  async xpending(stream: string, group: string): Promise<StreamRecord[]> {
    const client = await this.getClient();
    await this.ensureGroup(stream, group);
    const summary = await client.xPending(stream, group);
    const count = Math.min(summary?.pending ?? 0, 100);
    if (count === 0) return [];
    const range = await client.xPendingRange(stream, group, '-', '+', count);
    return (range ?? []).map((p) => ({
      id: p.id,
      idempotencyKey: '',
      partitionKey: '',
      body: '',
      type: '',
      deliveries: p.deliveriesCounter ?? 1,
      enqueuedAt: Number(String(p.id).split('-')[0] ?? Date.now()),
      deliveredAt: Date.now() - (p.millisecondsSinceLastDelivery ?? 0),
      owner: p.owner ?? null,
    }));
  }

  async xlen(stream: string): Promise<number> {
    const client = await this.getClient();
    return client.xLen(stream);
  }

  async release(): Promise<void> {}

  async quit(): Promise<void> {
    if (this.client) {
      await this.client.quit();
      this.client = null;
    }
  }
}

export function createStreams(): InMemoryStreams | RedisStreamBroker {
  if (process.env['REDIS_URL']) return new RedisStreamBroker(process.env['REDIS_URL'] as string);
  return new InMemoryStreams();
}
