import { InMemoryStreams } from '../src/broker/streams';

describe('broker ack tracking (XADD/XREADGROUP/XACK)', () => {
  it('delivers, acks, and never redelivers acked entries', () => {
    const s = new InMemoryStreams();
    const id = s.xadd('tasks', {
      idempotencyKey: 'k-1',
      partitionKey: 'p-1',
      body: '{}',
      type: 't',
    });
    const batch = s.xreadgroup('tasks', 'g', 'c-1', 10);
    expect(batch).toHaveLength(1);
    expect(batch[0]?.id).toBe(id);
    expect(s.xack('tasks', 'g', id)).toBe(1);
    // Second ack is a no-op; group sees nothing pending.
    expect(s.xack('tasks', 'g', id)).toBe(0);
    expect(s.xpending('tasks', 'g')).toHaveLength(0);
    expect(s.xreadgroup('tasks', 'g', 'c-1', 10)).toHaveLength(0);
  });

  it('reclaims idle pending entries via XAUTOCLAIM', () => {
    const s = new InMemoryStreams();
    s.xadd('tasks', { idempotencyKey: 'k-1', partitionKey: 'p-1', body: '{}', type: 't' });
    const first = s.xreadgroup('tasks', 'g', 'crashed-worker', 10);
    expect(first).toHaveLength(1);
    // Fresh entries are not idle yet.
    expect(s.xautoclaim('tasks', 'g', 'rescue', 60_000)).toHaveLength(0);
    // With minIdleMs=0 the idle entry is reclaimed by the new consumer.
    const reclaimed = s.xautoclaim('tasks', 'g', 'rescue', 0);
    expect(reclaimed).toHaveLength(1);
    expect(reclaimed[0]?.owner).toBe('rescue');
  });

  it('partitions: consumers only receive unowned entries', () => {
    const s = new InMemoryStreams();
    for (let i = 0; i < 3; i++) {
      s.xadd('tasks', {
        idempotencyKey: `k-${i}`,
        partitionKey: `shard-${i % 2}`,
        body: '{}',
        type: 't',
      });
    }
    expect(s.xreadgroup('tasks', 'g', 'c-1', 2)).toHaveLength(2);
    expect(s.xreadgroup('tasks', 'g', 'c-2', 10)).toHaveLength(1);
    expect(s.xpending('tasks', 'g')).toHaveLength(3);
  });
});


import { RedisStreamBroker, type RedisClient } from '../src/broker/streams';

describe('RedisStreamBroker typed client contract', () => {
  it('invokes client.eval with string keys/arguments, handles dedupeScope & null xAutoClaim entries', async () => {
    const evalCalls: Array<{ script: string; opts: { keys: string[]; arguments: string[] } }> = [];
    const fakeClient = {
      connect: async () => undefined,
      quit: async () => undefined,
      ping: async () => 'PONG',
      xGroupCreate: async () => 'OK',
      eval: async (script: string, opts: { keys: string[]; arguments: string[] }) => {
        evalCalls.push({ script, opts });
        return ['NEW', '1700000000000-0'];
      },
      xAutoClaim: async () => ({
        nextId: '0-0',
        messages: [
          null,
          { id: '1700000000000-0', message: { idempotencyKey: 'k1', partitionKey: 'p1', body: '{"v":2}', type: 'job' } },
        ],
      }),
    } as unknown as RedisClient;

    const broker = new RedisStreamBroker('redis://localhost:6379', async () => fakeClient);
    const id = await broker.xadd(
      'pulsemesh:tasks:shard-0',
      { idempotencyKey: 'k1', partitionKey: 'p1', body: '{"v":2}', type: 'job', payloadHash: 'sha256:abc' },
      'pulsemesh:tasks',
    );
    expect(id).toBe('1700000000000-0');
    expect(evalCalls).toHaveLength(1);
    expect(evalCalls[0]?.opts.keys).toEqual(['pulsemesh:idem:pulsemesh%3Atasks:k1', 'pulsemesh:tasks:shard-0']);
    expect(evalCalls[0]?.opts.arguments).toEqual(['k1', 'p1', '{"v":2}', 'job', 'sha256:abc', '3600000']);

    const reclaimed = await broker.xautoclaim('pulsemesh:tasks:shard-0', 'g', 'c2', 0);
    expect(reclaimed).toHaveLength(1);
    expect(reclaimed[0]?.id).toBe('1700000000000-0');
  });
});
