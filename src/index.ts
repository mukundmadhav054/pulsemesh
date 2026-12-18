/**
 * Hardened HTTP ingestion API + sharded WorkerPool + BatchWriter +
 * Prometheus /metrics + Nano Banana Ops Console UI + graceful SIGTERM drain.
 */
import * as crypto from 'crypto';
import * as http from 'http';
import { IdempotencyCapacityError, InMemoryStreams } from './broker/streams';
import {
  IdempotencyConflictError,
  IdempotencyKeyRequiredError,
  IngestService,
  RateLimitError,
  ValidationError,
} from './producer/index';
import { decodeEnvelope, generateTraceparent } from './schemas';
import { MemoryDriver, TaskEventBatchWriter } from './storage/batch';
import { createMetrics, PulseMeshMetrics } from './telemetry/metrics';
import { renderOpsConsoleHtml } from './ui/console';
import { WorkerPool } from './workers/pool';

const PORT = Number(process.env['PORT'] ?? 3000);
const STREAM = 'pulsemesh:tasks';
const GROUP = 'pulsemesh-workers';
const SHARD_COUNT = Math.max(1, Number(process.env['SHARD_COUNT'] ?? 4));
const DEFAULT_MAX_BODY_BYTES = Number(process.env['MAX_BODY_BYTES'] ?? 262_144);
const DEFAULT_MAX_QUEUE_DEPTH = Number(process.env['MAX_QUEUE_DEPTH'] ?? 5_000);

export interface AppConfig {
  streams?: InMemoryStreams;
  shardCount?: number;
  maxBodyBytes?: number;
  maxQueueDepth?: number;
  apiKey?: string;
  allowUnauthenticatedProd?: boolean;
  rateLimitMax?: number;
}

class PayloadTooLargeError extends Error {
  constructor(limit: number) {
    super(`request body exceeds ${limit} bytes`);
    this.name = 'PayloadTooLargeError';
  }
}

class UnsupportedMediaTypeError extends Error {
  constructor() {
    super('Content-Type must be application/json');
    this.name = 'UnsupportedMediaTypeError';
  }
}

function readBodyBounded(req: http.IncomingMessage, maxBytes: number): Promise<string> {
  return new Promise((resolve, reject) => {
    const cl = req.headers['content-length'];
    if (cl && Number(cl) > maxBytes) {
      req.resume();
      reject(new PayloadTooLargeError(maxBytes));
      return;
    }
    let total = 0;
    const chunks: Buffer[] = [];
    let aborted = false;
    req.on('data', (chunk: Buffer | string) => {
      if (aborted) return;
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      total += buf.length;
      if (total > maxBytes) {
        aborted = true;
        req.resume();
        reject(new PayloadTooLargeError(maxBytes));
        return;
      }
      chunks.push(buf);
    });
    req.on('end', () => {
      if (!aborted) resolve(Buffer.concat(chunks).toString('utf8'));
    });
    req.on('error', (err) => {
      if (!aborted) reject(err);
    });
  });
}

function constantTimeTokenMatch(provided: string | undefined, expected: string): boolean {
  if (!provided) return false;
  const a = Buffer.from(provided, 'utf8');
  const b = Buffer.from(expected, 'utf8');
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

function extractBearerOrKey(req: http.IncomingMessage): string | undefined {
  const auth = req.headers['authorization'];
  if (typeof auth === 'string' && auth.toLowerCase().startsWith('bearer ')) {
    return auth.slice(7).trim();
  }
  const key = req.headers['x-api-key'];
  return typeof key === 'string' ? key.trim() : undefined;
}

function setSecurityHeaders(res: http.ServerResponse, traceparent?: string): void {
  res.setHeader('x-content-type-options', 'nosniff');
  res.setHeader('x-frame-options', 'DENY');
  res.setHeader('referrer-policy', 'no-referrer');
  res.setHeader('cache-control', 'no-store');
  if (traceparent) res.setHeader('traceparent', traceparent);
}

export interface TaskTrackRecord {
  entryId: string;
  stream: string;
  type: string;
  partitionKey: string;
  idempotencyKey: string;
  payloadHash: string;
  traceId: string;
  status: string;
  attempt: number;
  updatedAt: number;
}

export function createPulseMeshApp(cfg: AppConfig = {}) {
  const streams = cfg.streams ?? new InMemoryStreams();
  const shardCount = cfg.shardCount ?? SHARD_COUNT;
  const maxBodyBytes = cfg.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
  const maxQueueDepth = cfg.maxQueueDepth ?? DEFAULT_MAX_QUEUE_DEPTH;
  const expectedApiKey = cfg.apiKey ?? process.env['PULSEMESH_API_KEY'] ?? '';
  const isProd = process.env['NODE_ENV'] === 'production';
  const allowUnauth = cfg.allowUnauthenticatedProd ?? process.env['ALLOW_UNAUTHENTICATED_DEV'] === 'true';

  const ingest = new IngestService(streams, {
    stream: STREAM,
    shardCount,
    rateLimitMax: cfg.rateLimitMax ?? 1000,
  });
  const metrics: PulseMeshMetrics = createMetrics();
  const memoryDriver = new MemoryDriver(1_000);
  const batchWriter = new TaskEventBatchWriter(memoryDriver, { batchSize: 100, flushIntervalMs: 500 });
  const recentTasks = new Map<string, TaskTrackRecord>();

  const recordTaskState = (patch: Partial<TaskTrackRecord> & { entryId: string }) => {
    const prev = recentTasks.get(patch.entryId);
    if (recentTasks.size >= 500 && !prev) {
      const oldest = recentTasks.keys().next().value;
      if (oldest !== undefined) recentTasks.delete(oldest);
    }
    recentTasks.set(patch.entryId, {
      entryId: patch.entryId,
      stream: patch.stream ?? prev?.stream ?? STREAM,
      type: patch.type ?? prev?.type ?? 'unknown',
      partitionKey: patch.partitionKey ?? prev?.partitionKey ?? '',
      idempotencyKey: patch.idempotencyKey ?? prev?.idempotencyKey ?? '',
      payloadHash: patch.payloadHash ?? prev?.payloadHash ?? '',
      traceId: patch.traceId ?? prev?.traceId ?? '',
      status: patch.status ?? prev?.status ?? 'ENQUEUED',
      attempt: patch.attempt ?? prev?.attempt ?? 0,
      updatedAt: Date.now(),
    });
  };

  const pool = new WorkerPool(
    streams,
    async (ctx) => {
      const end = metrics.processingDuration.startTimer({ type: ctx.type });
      try {
        recordTaskState({
          entryId: ctx.entryId,
          stream: ctx.stream,
          type: ctx.type,
          partitionKey: ctx.partitionKey,
          idempotencyKey: ctx.idempotencyKey,
          status: 'PROCESSING',
          attempt: ctx.attempt,
        });
        const env = decodeEnvelope<{ simulatePoison?: boolean }>(ctx.body);
        if (env.payloadHash || env.traceparent) {
          recordTaskState({
            entryId: ctx.entryId,
            payloadHash: env.payloadHash ?? '',
            traceId: env.traceparent?.split('-')[1] ?? '',
          });
        }
        if (env.payload && typeof env.payload === 'object' && env.payload.simulatePoison === true) {
          throw new Error('simulated poison pill failure');
        }
        metrics.processed.inc({ type: ctx.type });
        recordTaskState({ entryId: ctx.entryId, status: 'SUCCEEDED', attempt: ctx.attempt });
      } catch (err) {
        metrics.failed.inc({ type: ctx.type });
        if (ctx.attempt >= 5) metrics.dlq.inc({ type: ctx.type });
        recordTaskState({
          entryId: ctx.entryId,
          status: ctx.attempt >= 5 ? 'DLQ' : 'FAILED',
          attempt: ctx.attempt,
        });
        throw err;
      } finally {
        end();
      }
    },
    {
      stream: STREAM,
      streamsList: ingest.targetStreams,
      group: GROUP,
      batchWriter,
      baseDelayMs: 50,
      maxDelayMs: 500,
    },
  );

  const totalPendingCount = (): number => {
    let total = 0;
    for (const s of ingest.targetStreams) {
      total += streams.unackedCount(s, GROUP);
    }
    return total;
  };

  const checkAuth = (req: http.IncomingMessage): { ok: boolean; status: number; error: string } => {
    if (!expectedApiKey) {
      if (isProd && !allowUnauth) {
        return { ok: false, status: 503, error: 'server misconfigured: PULSEMESH_API_KEY required in production' };
      }
      return { ok: true, status: 200, error: '' };
    }
    const token = extractBearerOrKey(req);
    if (!constantTimeTokenMatch(token, expectedApiKey)) {
      return { ok: false, status: 401, error: 'unauthorized' };
    }
    return { ok: true, status: 200, error: '' };
  };

  const server = http.createServer(async (req, res) => {
    const incomingTp = typeof req.headers['traceparent'] === 'string' ? req.headers['traceparent'] : undefined;
    const traceparent = incomingTp && /^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$/.test(incomingTp)
      ? incomingTp
      : generateTraceparent();
    const traceId = traceparent.split('-')[1] ?? '';
    setSecurityHeaders(res, traceparent);

    try {
      let path = '/';
      try {
        const url = new URL(req.url ?? '/', 'http://localhost');
        path = url.pathname;
      } catch {
        throw new ValidationError('invalid request target');
      }
      if (req.method === 'GET' && path === '/') {
        res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
        res.end(renderOpsConsoleHtml());
        return;
      }

      if (req.method === 'GET' && path === '/health') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: true }));
        return;
      }

      if (req.method === 'GET' && path === '/readyz') {
        const pending = totalPendingCount();
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(
          JSON.stringify({
            ready: true,
            shards: ingest.targetStreams.length,
            pending,
            persistedEvents: memoryDriver.inserted.length,
          }),
        );
        return;
      }

      if (req.method === 'GET' && path === '/metrics') {
        let totalPending = 0;
        let oldestAll = Date.now();
        for (const s of ingest.targetStreams) {
          const pending = streams.xpending(s, GROUP);
          totalPending += pending.length;
          const oldest = pending.reduce((min, r) => Math.min(min, r.enqueuedAt), Date.now());
          oldestAll = Math.min(oldestAll, oldest);
          metrics.queueDepth.set({ stream: s }, pending.length);
          metrics.queueLagMs.set({ stream: s }, pending.length === 0 ? 0 : Date.now() - oldest);
        }
        metrics.queueDepth.set({ stream: STREAM }, totalPending);
        metrics.queueLagMs.set({ stream: STREAM }, totalPending === 0 ? 0 : Date.now() - oldestAll);
        const body = await metrics.register.metrics();
        res.writeHead(200, { 'content-type': metrics.register.contentType });
        res.end(body);
        return;
      }

      if (req.method === 'GET' && path === '/api/overview') {
        const auth = checkAuth(req);
        if (!auth.ok) {
          res.writeHead(auth.status, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: auth.error }));
          return;
        }
        const shards = ingest.targetStreams.map((s) => {
          const pending = streams.xpending(s, GROUP);
          const oldest = pending.reduce((min, r) => Math.min(min, r.enqueuedAt), Date.now());
          return {
            name: s.split(':').pop() ?? s,
            stream: s,
            xlen: streams.xlen(s),
            pending: pending.length,
            lagMs: pending.length === 0 ? 0 : Date.now() - oldest,
          };
        });
        const totalPending = shards.reduce((acc, s) => acc + s.pending, 0);
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(
          JSON.stringify({
            stats: pool.getStats(),
            totalPending,
            backpressureActive: totalPending >= maxQueueDepth,
            saturationPct: Math.min(100, (totalPending / Math.max(1, maxQueueDepth)) * 100),
            authRequired: Boolean(expectedApiKey),
            rateLimiter: ingest.rateLimiter.snapshotBucket('default'),
            shards,
            dlq: pool.dlqEntries,
            recentTasks: Array.from(recentTasks.values()).reverse().slice(0, 20),
          }),
        );
        return;
      }

      if (req.method === 'GET' && path.startsWith('/tasks/')) {
        const auth = checkAuth(req);
        if (!auth.ok) {
          res.writeHead(auth.status, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: auth.error }));
          return;
        }
        const entryId = decodeURIComponent(path.slice('/tasks/'.length));
        const task = recentTasks.get(entryId);
        if (!task) {
          res.writeHead(404, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: 'task not found' }));
          return;
        }
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(task));
        return;
      }

      if (req.method === 'GET' && path === '/dlq') {
        const auth = checkAuth(req);
        if (!auth.ok) {
          res.writeHead(auth.status, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: auth.error }));
          return;
        }
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ count: pool.dlqEntries.length, entries: pool.dlqEntries }));
        return;
      }

      if (req.method === 'POST' && path.startsWith('/dlq/') && path.endsWith('/replay')) {
        const auth = checkAuth(req);
        if (!auth.ok) {
          res.writeHead(auth.status, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: auth.error }));
          return;
        }
        const entryId = decodeURIComponent(path.slice('/dlq/'.length, -'/replay'.length));
        const dlqEntry = pool.dlqEntries.find((e) => e.entryId === entryId);
        const replayed = pool.replayDlq(entryId);
        if (!replayed) {
          res.writeHead(404, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: 'dlq entry not found' }));
          return;
        }
        if (dlqEntry) {
          let payloadHash = '';
          let traceIdFromEnv = '';
          try {
            const env = decodeEnvelope(dlqEntry.body);
            payloadHash = env.payloadHash ?? '';
            traceIdFromEnv = env.traceparent?.split('-')[1] ?? '';
          } catch {
            // keep defaults if DLQ entry had malformed JSON body
          }
          const replayedRec = streams.get(replayed.stream, replayed.replayedEntryId);
          recordTaskState({
            entryId: replayed.replayedEntryId,
            stream: replayed.stream,
            type: dlqEntry.type,
            partitionKey: dlqEntry.partitionKey,
            idempotencyKey: replayedRec?.idempotencyKey ?? dlqEntry.idempotencyKey,
            payloadHash,
            traceId: traceIdFromEnv,
            status: 'ENQUEUED',
            attempt: 0,
          });
        }
        res.writeHead(202, { 'content-type': 'application/json' });
        res.end(JSON.stringify(replayed));
        return;
      }

      if (req.method === 'POST' && path === '/ingest') {
        const auth = checkAuth(req);
        if (!auth.ok) {
          res.writeHead(auth.status, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: auth.error }));
          return;
        }
        const ct = String(req.headers['content-type'] ?? '').toLowerCase();
        if (!ct.includes('application/json')) {
          throw new UnsupportedMediaTypeError();
        }
        if (totalPendingCount() >= maxQueueDepth) {
          res.writeHead(503, { 'content-type': 'application/json', 'retry-after': '2' });
          res.end(JSON.stringify({ error: 'backpressure active: queue depth watermark reached' }));
          return;
        }
        const raw = await readBodyBounded(req, maxBodyBytes);
        let rawParsed: unknown;
        try {
          rawParsed = JSON.parse(raw);
        } catch {
          throw new ValidationError('request body must be valid JSON');
        }
        if (typeof rawParsed !== 'object' || rawParsed === null || Array.isArray(rawParsed)) {
          throw new ValidationError('request body must be a JSON object');
        }
        const parsed = rawParsed as Record<string, unknown>;
        if (totalPendingCount() >= maxQueueDepth) {
          res.writeHead(503, { 'content-type': 'application/json', 'retry-after': '2' });
          res.end(JSON.stringify({ error: 'backpressure active: queue depth watermark reached' }));
          return;
        }
        const idempotencyKey =
          (req.headers['idempotency-key'] as string | undefined) ??
          (typeof parsed['idempotencyKey'] === 'string' ? parsed['idempotencyKey'] : undefined);
        const result = ingest.ingest({
          type: parsed['type'] as string,
          partitionKey: parsed['partitionKey'] as string,
          payload: parsed['payload'],
          idempotencyKey,
          bucket: typeof req.headers['x-tenant-id'] === 'string' ? req.headers['x-tenant-id'] : 'default',
          traceparent,
        });
        metrics.enqueued.inc({ type: parsed['type'] as string });
        if (!result.deduplicated) {
          batchWriter.add({
            idempotencyKey: idempotencyKey!,
            partitionKey: parsed['partitionKey'] as string,
            stream: result.stream,
            entryId: result.entryId,
            type: parsed['type'] as string,
            status: 'ENQUEUED',
            attempt: 0,
          });
          recordTaskState({
            entryId: result.entryId,
            stream: result.stream,
            type: parsed['type'] as string,
            partitionKey: parsed['partitionKey'] as string,
            idempotencyKey: idempotencyKey!,
            payloadHash: result.payloadHash,
            traceId,
            status: 'ENQUEUED',
            attempt: 0,
          });
        }
        res.writeHead(202, { 'content-type': 'application/json' });
        res.end(JSON.stringify(result));
        return;
      }

      res.writeHead(404, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: 'not found' }));
    } catch (err) {
      let status = 500;
      let message = 'internal server error';
      if (err instanceof PayloadTooLargeError) {
        status = 413;
        message = err.message;
      } else if (err instanceof UnsupportedMediaTypeError) {
        status = 415;
        message = err.message;
      } else if (err instanceof IdempotencyConflictError) {
        status = 409;
        message = err.message;
      } else if (err instanceof IdempotencyCapacityError) {
        status = 503;
        message = err.message;
        res.setHeader('retry-after', '2');
      } else if (err instanceof RateLimitError) {
        status = 429;
        message = err.message;
      } else if (err instanceof IdempotencyKeyRequiredError || err instanceof ValidationError) {
        status = 400;
        message = err.message;
      }
      res.writeHead(status, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: message, traceId }));
    }
  });

  server.requestTimeout = 10_000;
  server.headersTimeout = 5_000;

  return { server, streams, ingest, pool, batchWriter, metrics };
}

export function createServer(): http.Server {
  return createPulseMeshApp().server;
}

if (require.main === module) {
  const { server, pool, streams } = createPulseMeshApp();
  server.listen(PORT, () => {
    // eslint-disable-next-line no-console
    console.log(`pulsemesh api listening on :${PORT}`);
  });
  void pool.start('api-worker');

  const shutdown = () => {
    server.close(async () => {
      await pool.drain(5_000);
      await streams.quit();
      process.exit(0);
    });
    setTimeout(async () => {
      await pool.drain(1_000);
      await streams.quit();
      process.exit(0);
    }, 6_000).unref();
  };
  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());
}
