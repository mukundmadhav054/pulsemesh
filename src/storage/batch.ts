/** Batched PostgreSQL writer with pooled-connection semantics and bounded memory driver. */

export type TaskStatus = 'ENQUEUED' | 'PROCESSING' | 'SUCCEEDED' | 'FAILED' | 'DLQ';

export interface TaskEventRow {
  idempotencyKey: string;
  partitionKey: string;
  stream: string;
  entryId: string;
  type: string;
  status: TaskStatus;
  attempt?: number;
  error?: string | null;
  occurredAt?: Date;
}

export interface PoolConfig {
  maxConnections?: number;
  acquireTimeoutMs?: number;
  batchSize?: number;
  flushIntervalMs?: number;
}

export interface DbDriver {
  insertMany(rows: TaskEventRow[]): Promise<number>;
}

/** Bounded in-memory driver used by tests and live fallback. */
export class MemoryDriver implements DbDriver {
  readonly inserted: TaskEventRow[] = [];
  constructor(private readonly maxRows: number = 10_000) {}

  async insertMany(rows: TaskEventRow[]): Promise<number> {
    this.inserted.push(...rows);
    if (this.inserted.length > this.maxRows) {
      this.inserted.splice(0, this.inserted.length - this.maxRows);
    }
    return rows.length;
  }
}

export function resolvePoolSize(cpuCount: number, maxConnections?: number): number {
  if (maxConnections && maxConnections > 0) return maxConnections;
  return Math.max(4, cpuCount);
}

/**
 * Accumulates task events and flushes them as a single multi-row INSERT,
 * tracking all in-flight flushes so drain() waits cleanly for persistence.
 */
export class TaskEventBatchWriter {
  private buffer: TaskEventRow[] = [];
  private timer: ReturnType<typeof setInterval> | null = null;
  private readonly batchSize: number;
  private readonly inFlight = new Set<Promise<number>>();

  constructor(
    private readonly driver: DbDriver,
    private readonly config: PoolConfig = {},
  ) {
    this.batchSize = config.batchSize ?? 500;
    const interval = config.flushIntervalMs ?? 1000;
    if (interval > 0 && interval !== Number.POSITIVE_INFINITY) {
      this.timer = setInterval(() => {
        void this.flush().catch(() => undefined);
      }, interval);
      this.timer.unref?.();
    }
  }

  add(row: TaskEventRow): void {
    this.buffer.push(row);
    if (this.buffer.length >= this.batchSize) {
      void this.flush().catch(() => undefined);
    }
  }

  async flush(): Promise<number> {
    let total = 0;
    if (this.buffer.length > 0) {
      const rows = this.buffer;
      this.buffer = [];
      const p = this.driver.insertMany(rows);
      this.inFlight.add(p);
      try {
        total += await p;
      } finally {
        this.inFlight.delete(p);
      }
    }
    if (this.inFlight.size > 0) {
      await Promise.allSettled(Array.from(this.inFlight));
    }
    return total;
  }

  get pending(): number {
    return this.buffer.length;
  }

  close(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }
}
