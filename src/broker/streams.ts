/**
 * Redis Streams abstraction with consistent-hash sharding, bounded memory,
 * payload-hashed idempotency, and unified async StreamBroker interface.
 */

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
  xadd(stream: string, fields: StreamFields): Promise<string> | string;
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

  xaddDetailed(stream: string, fields: StreamFields, now = Date.now()): XAddDetailedResult {
    let keys = this.seenKeys.get(stream);
    if (!keys) {
      keys = new Map();
      this.seenKeys.set(stream, keys);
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
      const oldestKey = keys.keys().next().value;
      if (oldestKey !== undefined) keys.delete(oldestKey);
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

  xadd(stream: string, fields: StreamFields): string {
    return this.xaddDetailed(stream, fields).entryId;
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
      rec.deliveries += 1;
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
  private client: any = null;
  private readonly deliveries = new Map<string, number>();

  constructor(private readonly url: string) {}

  private async getClient(): Promise<any> {
    if (!this.client) {
      // eslint-disable-next-line @typescript-eslint/no-require-imports
      const { createClient } = require('redis') as typeof import('redis');
      this.client = createClient({ url: this.url });
      await this.client.connect();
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

  async xadd(stream: string, fields: StreamFields): Promise<string> {
    const client = await this.getClient();
    const dedupeKey = `pulsemesh:idem:${stream}:${fields.idempotencyKey}`;
    const existing = await client.get(dedupeKey);
    if (existing) {
      const parsed = JSON.parse(existing) as { entryId: string; payloadHash?: string };
      if (parsed.payloadHash && fields.payloadHash && parsed.payloadHash !== fields.payloadHash) {
        throw new Error(`idempotency conflict for key ${fields.idempotencyKey}`);
      }
      return parsed.entryId;
    }
    const entryId = await client.xAdd(
      stream,
      '*',
      {
        idempotencyKey: fields.idempotencyKey,
        partitionKey: fields.partitionKey,
        body: fields.body,
        type: fields.type,
        payloadHash: fields.payloadHash ?? '',
      },
      { TRIM: { strategy: 'MAXLEN', strategyModifier: '~', threshold: 20_000 } },
    );
    await client.set(dedupeKey, JSON.stringify({ entryId, payloadHash: fields.payloadHash }), { PX: 3_600_000 });
    return entryId;
  }

  async xreadgroup(stream: string, group: string, consumer: string, count = 10): Promise<StreamRecord[]> {
    const client = await this.getClient();
    await this.ensureGroup(stream, group);
    const res = await client.xReadGroup(group, consumer, [{ key: stream, id: '>' }], { COUNT: count });
    if (!res || res.length === 0) return [];
    const out: StreamRecord[] = [];
    for (const msg of res[0].messages ?? []) {
      const d = (this.deliveries.get(msg.id) ?? 0) + 1;
      this.deliveries.set(msg.id, d);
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
    this.deliveries.delete(id);
    return client.xAck(stream, group, id);
  }

  async xautoclaim(stream: string, group: string, consumer: string, minIdleMs: number, count = 10): Promise<StreamRecord[]> {
    const client = await this.getClient();
    await this.ensureGroup(stream, group);
    const claimed = await client.xAutoClaim(stream, group, consumer, minIdleMs, '0-0', { COUNT: count });
    return (claimed?.messages ?? []).map((msg: any) => {
      const d = (this.deliveries.get(msg.id) ?? 1) + 1;
      this.deliveries.set(msg.id, d);
      return {
        id: msg.id,
        idempotencyKey: msg.message?.idempotencyKey ?? '',
        partitionKey: msg.message?.partitionKey ?? '',
        body: msg.message?.body ?? '{}',
        type: msg.message?.type ?? 'unknown',
        deliveries: d,
        enqueuedAt: Number(String(msg.id).split('-')[0] ?? Date.now()),
        deliveredAt: Date.now(),
        owner: consumer,
      };
    });
  }

  async xpending(stream: string, group: string): Promise<StreamRecord[]> {
    const client = await this.getClient();
    await this.ensureGroup(stream, group);
    const summary = await client.xPending(stream, group);
    const count = Math.min(summary?.pending ?? 0, 100);
    if (count === 0) return [];
    const range = await client.xPendingRange(stream, group, '-', '+', count);
    return (range ?? []).map((p: any) => ({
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
