/**
 * Idempotent worker pool: multi-stream consumer-group consumption, per-job LRU
 * dedupe, scheduled XAUTOCLAIM recovery, DLQ replay, and deadline-bounded drain.
 */
import { InMemoryStreams, MAX_DELIVERIES } from '../broker/streams';
import { TaskEventBatchWriter } from '../storage/batch';

export const MAX_RETRIES = MAX_DELIVERIES;

export interface TaskContext {
  entryId: string;
  stream: string;
  type: string;
  attempt: number;
  idempotencyKey: string;
  partitionKey: string;
  body: string;
}

export type TaskHandler = (ctx: TaskContext) => Promise<void> | void;

export interface PoolOptions {
  stream?: string;
  streamsList?: string[];
  group?: string;
  baseDelayMs?: number;
  maxDelayMs?: number;
  reclaimIdleMs?: number;
  reclaimIntervalMs?: number;
  maxProcessedCache?: number;
  batchWriter?: TaskEventBatchWriter;
  sleep?: (ms: number) => Promise<void>;
  random?: () => number;
}

export interface PoolStats {
  processed: number;
  failed: number;
  dlq: number;
  retried: number;
  reclaimed: number;
}

export interface DlqEntry {
  entryId: string;
  stream: string;
  type: string;
  idempotencyKey: string;
  partitionKey: string;
  body: string;
  reason: string;
  attempts: number;
  enqueuedAt: number;
}

const defaultSleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

export function computeBackoffMs(
  attempt: number,
  baseDelayMs: number,
  maxDelayMs: number,
  random: () => number = Math.random,
): number {
  const exp = baseDelayMs * 2 ** Math.max(0, attempt - 1);
  const jitter = exp * 0.25 * random();
  return Math.min(exp + jitter, maxDelayMs);
}

export class WorkerPool {
  private readonly streamList: string[];
  private readonly group: string;
  private readonly baseDelayMs: number;
  private readonly maxDelayMs: number;
  private readonly reclaimIdleMs: number;
  private readonly reclaimIntervalMs: number;
  private readonly maxProcessedCache: number;
  private readonly batchWriter?: TaskEventBatchWriter;
  private readonly sleep: (ms: number) => Promise<void>;
  private readonly random: () => number;
  private readonly processedJobs = new Set<string>();
  private readonly dlq: DlqEntry[] = [];
  private readonly stats: PoolStats = { processed: 0, failed: 0, dlq: 0, retried: 0, reclaimed: 0 };
  private running = false;
  private loopPromise: Promise<void> | null = null;
  private inFlight = 0;
  private replaySeq = 0;

  constructor(
    private readonly streams: InMemoryStreams,
    private readonly handler: TaskHandler,
    opts: PoolOptions = {},
  ) {
    const base = opts.stream ?? 'pulsemesh:tasks';
    this.streamList = opts.streamsList && opts.streamsList.length > 0 ? opts.streamsList : [base];
    this.group = opts.group ?? 'pulsemesh-workers';
    this.baseDelayMs = opts.baseDelayMs ?? 100;
    this.maxDelayMs = opts.maxDelayMs ?? 10_000;
    this.reclaimIdleMs = opts.reclaimIdleMs ?? 5_000;
    this.reclaimIntervalMs = opts.reclaimIntervalMs ?? 2_000;
    this.maxProcessedCache = opts.maxProcessedCache ?? 50_000;
    this.batchWriter = opts.batchWriter;
    this.sleep = opts.sleep ?? defaultSleep;
    this.random = opts.random ?? Math.random;
  }

  get dlqEntries(): readonly DlqEntry[] {
    return this.dlq;
  }

  getStats(): PoolStats {
    return { ...this.stats };
  }

  private rememberProcessed(jobKey: string): void {
    if (this.processedJobs.size >= this.maxProcessedCache) {
      const oldest = this.processedJobs.values().next().value;
      if (oldest !== undefined) this.processedJobs.delete(oldest);
    }
    this.processedJobs.add(jobKey);
  }

  async processOnce(consumer: string, count = 10): Promise<number> {
    let totalRead = 0;
    for (const stream of this.streamList) {
      const records = this.streams.xreadgroup(stream, this.group, consumer, count);
      totalRead += records.length;
      for (const rec of records) {
        const jobKey = `${stream}:${rec.id}`;
        if (this.processedJobs.has(jobKey)) {
          this.streams.xack(stream, this.group, rec.id);
          this.stats.processed += 1;
          continue;
        }
        const ctx: TaskContext = {
          entryId: rec.id,
          stream,
          type: rec.type,
          attempt: rec.deliveries,
          idempotencyKey: rec.idempotencyKey,
          partitionKey: rec.partitionKey,
          body: rec.body,
        };
        this.inFlight += 1;
        try {
          this.batchWriter?.add({
            idempotencyKey: rec.idempotencyKey,
            partitionKey: rec.partitionKey,
            stream,
            entryId: rec.id,
            type: rec.type,
            status: 'PROCESSING',
            attempt: rec.deliveries,
          });
          await this.handler(ctx);
          this.rememberProcessed(jobKey);
          this.streams.xack(stream, this.group, rec.id);
          this.stats.processed += 1;
          this.batchWriter?.add({
            idempotencyKey: rec.idempotencyKey,
            partitionKey: rec.partitionKey,
            stream,
            entryId: rec.id,
            type: rec.type,
            status: 'SUCCEEDED',
            attempt: rec.deliveries,
          });
        } catch (err) {
          const reason = err instanceof Error ? err.message : String(err);
          if (rec.deliveries >= MAX_RETRIES) {
            this.dlq.push({
              entryId: rec.id,
              stream,
              type: rec.type,
              idempotencyKey: rec.idempotencyKey,
              partitionKey: rec.partitionKey,
              body: rec.body,
              reason,
              attempts: rec.deliveries,
              enqueuedAt: Date.now(),
            });
            this.streams.xack(stream, this.group, rec.id);
            this.stats.dlq += 1;
            this.stats.failed += 1;
            this.batchWriter?.add({
              idempotencyKey: rec.idempotencyKey,
              partitionKey: rec.partitionKey,
              stream,
              entryId: rec.id,
              type: rec.type,
              status: 'DLQ',
              attempt: rec.deliveries,
              error: reason,
            });
          } else {
            this.stats.retried += 1;
            this.streams.release(stream, rec.id);
            this.batchWriter?.add({
              idempotencyKey: rec.idempotencyKey,
              partitionKey: rec.partitionKey,
              stream,
              entryId: rec.id,
              type: rec.type,
              status: 'FAILED',
              attempt: rec.deliveries,
              error: reason,
            });
            const delay = computeBackoffMs(
              rec.deliveries,
              this.baseDelayMs,
              this.maxDelayMs,
              this.random,
            );
            await this.sleep(delay);
          }
        } finally {
          this.inFlight = Math.max(0, this.inFlight - 1);
        }
      }
    }
    return totalRead;
  }

  async reclaimIdle(consumer: string, minIdleMs: number): Promise<number> {
    let total = 0;
    for (const stream of this.streamList) {
      const reclaimed = this.streams.xautoclaim(stream, this.group, consumer, minIdleMs);
      for (const rec of reclaimed) this.streams.release(stream, rec.id);
      total += reclaimed.length;
    }
    this.stats.reclaimed += total;
    return total;
  }

  replayDlq(entryId: string): { replayedEntryId: string; stream: string } | null {
    const idx = this.dlq.findIndex((e) => e.entryId === entryId);
    if (idx < 0) return null;
    const entry = this.dlq[idx]!;
    const replayKey = `${entry.idempotencyKey}:replay:${entry.entryId}:${Date.now()}:${this.replaySeq++}`;
    const replayedEntryId = this.streams.xadd(entry.stream, {
      idempotencyKey: replayKey,
      partitionKey: entry.partitionKey,
      body: entry.body,
      type: entry.type,
    });
    this.dlq.splice(idx, 1);
    return { replayedEntryId, stream: entry.stream };
  }

  async start(consumer: string, opts: { intervalMs?: number } = {}): Promise<void> {
    this.running = true;
    const interval = opts.intervalMs ?? 50;
    let lastReclaim = Date.now();
    const loop = async () => {
      while (this.running) {
        const now = Date.now();
        if (now - lastReclaim >= this.reclaimIntervalMs) {
          await this.reclaimIdle(consumer, this.reclaimIdleMs);
          lastReclaim = now;
        }
        const n = await this.processOnce(consumer);
        if (n === 0 && this.running) await this.sleep(interval);
      }
    };
    this.loopPromise = loop();
    await this.loopPromise;
  }

  stop(): void {
    this.running = false;
  }

  async drain(timeoutMs = 5_000): Promise<void> {
    this.stop();
    const deadline = Date.now() + timeoutMs;
    let loopStopped = this.loopPromise === null;
    if (this.loopPromise) {
      const tracked = this.loopPromise.finally(() => {
        loopStopped = true;
      });
      const rem = Math.max(0, deadline - Date.now());
      await Promise.race([tracked, this.sleep(rem)]);
    }
    while (this.inFlight > 0 && Date.now() < deadline) {
      await this.sleep(10);
    }
    if (this.batchWriter && loopStopped && this.inFlight === 0) {
      const rem = Math.max(0, deadline - Date.now());
      if (rem > 0) {
        await Promise.race([this.batchWriter.flush(), this.sleep(rem)]);
      }
      this.batchWriter.close();
    }
  }
}
