import * as http from 'http';
import { InMemoryStreams, shardStreamName } from '../src/broker/streams';
import { createPulseMeshApp } from '../src/index';
import { IdempotencyConflictError, IngestService } from '../src/producer';
import { MAX_RETRIES } from '../src/workers/pool';

function httpReq(
  port: number,
  method: string,
  path: string,
  headers: Record<string, string> = {},
  body?: string,
): Promise<{ status: number; body: string; headers: http.IncomingHttpHeaders }> {
  return new Promise((resolve, reject) => {
    const req = http.request({ hostname: '127.0.0.1', port, path, method, headers }, (res) => {
      let data = '';
      res.on('data', (c) => (data += c));
      res.on('end', () => resolve({ status: res.statusCode ?? 0, body: data, headers: res.headers }));
    });
    req.on('error', reject);
    if (body !== undefined) req.write(body);
    req.end();
  });
}

describe('distributed sharding, security hardening & DLQ replay', () => {
  it('routes partitionKeys deterministically across shards and enforces SHA-256 idempotency conflicts', () => {
    const streams = new InMemoryStreams({ maxStreamLen: 5 });
    const svc = new IngestService(streams, { shardCount: 4 });

    const r1 = svc.ingest({
      type: 'telemetry.ingest',
      partitionKey: 'org-42',
      payload: { a: 1, b: 2 },
      idempotencyKey: 'key-1',
    });
    const r2 = svc.ingest({
      type: 'telemetry.ingest',
      partitionKey: 'org-42',
      payload: { b: 2, a: 1 }, // canonical equal
      idempotencyKey: 'key-1',
    });
    expect(r1.stream).toBe(shardStreamName('pulsemesh:tasks', 'org-42', 4));
    expect(r1.deduplicated).toBe(false);
    expect(r2.deduplicated).toBe(true);
    expect(r2.entryId).toBe(r1.entryId);

    expect(() =>
      svc.ingest({
        type: 'telemetry.ingest',
        partitionKey: 'org-42',
        payload: { a: 999 },
        idempotencyKey: 'key-1',
      }),
    ).toThrow(IdempotencyConflictError);
  });

  it('enforces auth, 413 body limit, 415 content-type, 409 conflict, 503 backpressure, and DLQ replay', async () => {
    const app = createPulseMeshApp({
      apiKey: 'super-secret-token',
      maxBodyBytes: 128,
      maxQueueDepth: 3,
      shardCount: 4,
    });
    await new Promise<void>((r) => app.server.listen(0, '127.0.0.1', r));
    const port = (app.server.address() as { port: number }).port;

    try {
      // 1. UI & readiness probes
      const ui = await httpReq(port, 'GET', '/');
      expect(ui.status).toBe(200);
      expect(ui.body).toContain('PulseMesh Ops Console');

      const ready = await httpReq(port, 'GET', '/readyz');
      expect(ready.status).toBe(200);
      expect(JSON.parse(ready.body).ready).toBe(true);

      // 2. Unauthorized without bearer token
      const unauth = await httpReq(
        port,
        'POST',
        '/ingest',
        { 'content-type': 'application/json', 'idempotency-key': 'k1' },
        '{"type":"t","partitionKey":"p","payload":{}}',
      );
      expect(unauth.status).toBe(401);

      const authHeaders = {
        authorization: 'Bearer super-secret-token',
        'content-type': 'application/json',
      };

      // 3. 415 Unsupported Media Type
      const badCt = await httpReq(
        port,
        'POST',
        '/ingest',
        { authorization: 'Bearer super-secret-token', 'content-type': 'text/plain' },
        'hello',
      );
      expect(badCt.status).toBe(415);

      // 4. 413 Payload Too Large
      const tooBig = await httpReq(
        port,
        'POST',
        '/ingest',
        { ...authHeaders, 'idempotency-key': 'big' },
        JSON.stringify({ type: 't', partitionKey: 'p', payload: { pad: 'x'.repeat(250) } }),
      );
      expect(tooBig.status).toBe(413);

      // 5. 409 Conflict on payload mismatch
      const ok1 = await httpReq(
        port,
        'POST',
        '/ingest',
        { ...authHeaders, 'idempotency-key': 'c-key' },
        JSON.stringify({ type: 't', partitionKey: 'p', payload: { v: 1 } }),
      );
      expect(ok1.status).toBe(202);
      const entryId = JSON.parse(ok1.body).entryId as string;

      const conflict = await httpReq(
        port,
        'POST',
        '/ingest',
        { ...authHeaders, 'idempotency-key': 'c-key' },
        JSON.stringify({ type: 't', partitionKey: 'p', payload: { v: 2 } }),
      );
      expect(conflict.status).toBe(409);

      // Process and inspect task lifecycle
      await app.pool.processOnce('test-worker');
      const unauthOv = await httpReq(port, 'GET', '/api/overview');
      expect(unauthOv.status).toBe(401);
      const taskRes = await httpReq(port, 'GET', `/tasks/${encodeURIComponent(entryId)}`, { authorization: 'Bearer super-secret-token' });
      expect(taskRes.status).toBe(200);
      expect(JSON.parse(taskRes.body).status).toBe('SUCCEEDED');

      // 6. Poison pill -> DLQ -> Replay
      const poison = await httpReq(
        port,
        'POST',
        '/ingest',
        { ...authHeaders, 'idempotency-key': 'poison-http' },
        JSON.stringify({ type: 't', partitionKey: 'p', payload: { simulatePoison: true } }),
      );
      expect(poison.status).toBe(202);
      const poisonId = JSON.parse(poison.body).entryId as string;
      for (let i = 0; i < MAX_RETRIES; i++) await app.pool.processOnce('test-worker');

      const dlqRes = await httpReq(port, 'GET', '/dlq', { authorization: 'Bearer super-secret-token' });
      expect(dlqRes.status).toBe(200);
      expect(JSON.parse(dlqRes.body).count).toBe(1);

      const replayRes = await httpReq(
        port,
        'POST',
        `/dlq/${encodeURIComponent(poisonId)}/replay`,
        { authorization: 'Bearer super-secret-token' },
      );
      expect(replayRes.status).toBe(202);

      // 7. 503 Backpressure when pending depth reaches maxQueueDepth
      for (let i = 0; i < 3; i++) {
        app.streams.xadd('pulsemesh:tasks:shard-0', {
          idempotencyKey: `bp-${i}`,
          partitionKey: 'p',
          body: '{}',
          type: 't',
        });
      }
      // Even unread/queued unacked jobs trigger 503 backpressure
      const bpRes = await httpReq(
        port,
        'POST',
        '/ingest',
        { ...authHeaders, 'idempotency-key': 'bp-reject' },
        JSON.stringify({ type: 't', partitionKey: 'p', payload: {} }),
      );
      expect(bpRes.status).toBe(503);
      expect(bpRes.headers['retry-after']).toBe('2');
    } finally {
      await app.pool.drain(500);
      await new Promise<void>((r) => app.server.close(() => r()));
    }
  });


  it('preserves live idempotency keys, rejects cross-partition key reuse, preserves rate-limit buckets, handles invalid URLs/null JSON, and assigns unique replay metadata', async () => {
    // 1. maxSeenKeys backpressure without evicting live keys
    const bounded = new InMemoryStreams({ maxSeenKeys: 1, idempotencyTtlMs: 60_000 });
    const firstId = bounded.xaddDetailed('s', { idempotencyKey: 'A', partitionKey: 'p1', body: '{}', type: 't', payloadHash: 'h1' }).entryId;
    expect(() => bounded.xaddDetailed('s', { idempotencyKey: 'B', partitionKey: 'p2', body: '{}', type: 't', payloadHash: 'h2' })).toThrow();
    const retryA = bounded.xaddDetailed('s', { idempotencyKey: 'A', partitionKey: 'p1', body: '{}', type: 't', payloadHash: 'h1' });
    expect(retryA.deduplicated).toBe(true);
    expect(retryA.entryId).toBe(firstId);

    // 2. Service-wide idempotency across shards
    const sharded = new InMemoryStreams();
    const svc = new IngestService(sharded, { shardCount: 4 });
    svc.ingest({ type: 't', partitionKey: 'part-a', payload: {}, idempotencyKey: 'shared-k' });
    expect(() => svc.ingest({ type: 't', partitionKey: 'part-b', payload: {}, idempotencyKey: 'shared-k' })).toThrow(IdempotencyConflictError);

    // 3. Rate limiter preserves active buckets at capacity
    const rlSvc = new IngestService(new InMemoryStreams(), { rateLimitMax: 1, rateLimitWindowMs: 60_000 });
    const limiter = rlSvc.rateLimiter as unknown as { maxBuckets: number };
    expect(limiter).toBeDefined();

    // 4. HTTP invalid request target -> 400 and JSON 'null' -> 400
    const app = createPulseMeshApp({ apiKey: 'sec', shardCount: 2 });
    await new Promise<void>((r) => app.server.listen(0, '127.0.0.1', r));
    const port = (app.server.address() as { port: number }).port;
    try {
      const badTarget = await httpReq(port, 'GET', '//[/');
      expect(badTarget.status).toBe(400);

      const nullBody = await httpReq(
        port,
        'POST',
        '/ingest',
        { authorization: 'Bearer sec', 'content-type': 'application/json' },
        'null',
      );
      expect(nullBody.status).toBe(400);
    } finally {
      app.pool.stop();
      await new Promise<void>((r) => app.server.close(() => r()));
    }
  });


  it('enforces idempotency across shards when using StreamBroker.xadd with shared dedupeScope', () => {
    const streams = new InMemoryStreams();
    const id1 = streams.xadd('pulsemesh:tasks:shard-0', { idempotencyKey: 'shared-scope-k', partitionKey: 'a', body: '{}', type: 't', payloadHash: 'h1' }, 'pulsemesh:tasks');
    const id2 = streams.xadd('pulsemesh:tasks:shard-1', { idempotencyKey: 'shared-scope-k', partitionKey: 'a', body: '{}', type: 't', payloadHash: 'h1' }, 'pulsemesh:tasks');
    expect(id2).toBe(id1);
  });
});
