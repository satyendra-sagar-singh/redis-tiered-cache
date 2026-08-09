import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createCache } from '../../src/index.js';
import type { CacheApi } from '../../src/index.js';

/**
 * Redis Cluster integration.
 *
 * Skipped unless `REDIS_CLUSTER_NODES` is set:
 *
 *   REDIS_CLUSTER_NODES=127.0.0.1:7000,127.0.0.1:7001 npm test
 *
 * Cluster mode reaches code paths that standalone Redis never does, and each of
 * them fails loudly in production if it is wrong:
 *
 *   - Multi-key commands are illegal across hash slots. `MGET` and multi-key
 *     `UNLINK` must be rewritten as pipelines that ioredis routes per key.
 *   - `SCAN` is per-node, so `clear()` must walk every master or it silently
 *     deletes only a fraction of the namespace.
 *   - Internal keys (tag indexes, locks) need `{}` hash tags so their multi-key
 *     operations land on one slot.
 */
const NODES = process.env.REDIS_CLUSTER_NODES;
const describeCluster = NODES ? describe : describe.skip;

function parseNodes(value: string): Array<{ host: string; port: number }> {
  return value.split(',').map((entry) => {
    const [host, port] = entry.trim().split(':');
    return { host: host ?? '127.0.0.1', port: Number(port ?? 6379) };
  });
}

describeCluster('Redis Cluster', () => {
  const namespace = `rtc-cluster-${process.pid}`;
  let cache: CacheApi;

  beforeAll(async () => {
    cache = createCache({
      namespace,
      ttl: '2m',
      ttlJitter: 0,
      memory: { max: 500, ttl: '5s' },
      clusters: {
        primary: { role: 'primary', nodes: parseNodes(NODES as string) },
      },
    });
    await cache.connect();
  });

  afterAll(async () => {
    await cache?.clear();
    await cache?.close();
  });

  it('reads and writes across slots', async () => {
    // Deliberately unrelated key shapes, so they hash to different slots.
    await cache.set('alpha', { n: 1 });
    await cache.set('beta', { n: 2 });
    await cache.set('gamma:nested:key', { n: 3 });

    expect(await cache.get('alpha', { skipMemory: true })).toEqual({ n: 1 });
    expect(await cache.get('gamma:nested:key', { skipMemory: true })).toEqual({ n: 3 });
  });

  it('runs getMany across slots without a CROSSSLOT error', async () => {
    const keys = Array.from({ length: 50 }, (_, index) => `spread:${index}`);
    await cache.setMany(keys.map((key, index) => ({ key, value: index })));

    const found = await cache.getMany<number>(keys, { skipMemory: true });

    expect(found.size).toBe(50);
    expect(found.get('spread:0')).toBe(0);
    expect(found.get('spread:49')).toBe(49);
  });

  it('deletes many keys across slots', async () => {
    const keys = Array.from({ length: 30 }, (_, index) => `bulkdel:${index}`);
    await cache.setMany(keys.map((key, index) => ({ key, value: index })));

    expect(await cache.deleteMany(keys)).toBe(30);
    expect((await cache.getMany(keys, { skipMemory: true })).size).toBe(0);
  });

  it('invalidates by tag, with the index hash-tagged onto one slot', async () => {
    const keys = Array.from({ length: 40 }, (_, index) => `tagged:${index}`);
    await cache.setMany(keys.map((key, index) => ({ key, value: index, tags: ['cluster-tag'] })));

    expect(await cache.invalidateTag('cluster-tag')).toBe(40);
    expect(await cache.get('tagged:20', { skipMemory: true })).toBeUndefined();
  });

  it('clears the namespace by scanning every master', async () => {
    const keys = Array.from({ length: 60 }, (_, index) => `sweep:${index}`);
    await cache.setMany(keys.map((key, index) => ({ key, value: index })));

    await cache.clear();

    // A per-node SCAN bug shows up here as a partial delete, not a total failure,
    // which is exactly why this asserts on the whole set rather than one key.
    const remaining = await cache.getMany(keys, { skipMemory: true });
    expect(remaining.size).toBe(0);
  });

  it('holds a distributed lock on a hash-tagged key', async () => {
    let executions = 0;

    const results = await Promise.all(
      Array.from({ length: 20 }, () =>
        cache.wrap('cluster-contended', async () => {
          executions += 1;
          await new Promise((resolve) => setTimeout(resolve, 80));
          return 'loaded';
        }),
      ),
    );

    expect(results.every((value) => value === 'loaded')).toBe(true);
    expect(executions).toBe(1);
  });

  it('increments atomically', async () => {
    const results = await Promise.all(
      Array.from({ length: 25 }, () => cache.increment('cluster-counter')),
    );

    expect(Math.max(...results)).toBe(25);
  });

  it('reports healthy', async () => {
    const health = await cache.health();
    expect(health.healthy).toBe(true);
  });
});
