import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createCache } from '../../src/index.js';
import type { CacheApi } from '../../src/index.js';

/**
 * Integration tests against a real Redis.
 *
 * Skipped unless `REDIS_URL` is set, so `npm test` stays hermetic and fast for
 * contributors. CI sets it via a Redis service container.
 *
 *   REDIS_URL=redis://localhost:6379 npm test
 *
 * These exist because the in-memory driver, however faithful, cannot verify the
 * things that only a real server can: that the Lua scripts are valid, that
 * `SET ... PX ... NX` behaves as assumed, that SCAN cursors terminate, and that
 * ioredis's Buffer variants round-trip binary payloads unmodified.
 */
const REDIS_URL = process.env.REDIS_URL;
const describeIntegration = REDIS_URL ? describe : describe.skip;

describeIntegration('ioredis integration', () => {
  const namespace = `rtc-test-${process.pid}`;
  let cache: CacheApi;

  beforeAll(async () => {
    cache = createCache({
      namespace,
      ttl: '1m',
      ttlJitter: 0,
      memory: { max: 100, ttl: '10s' },
      clusters: { primary: { url: REDIS_URL, role: 'primary' } },
    });
    await cache.connect();
  });

  afterEach(async () => {
    await cache.clear();
  });

  afterAll(async () => {
    await cache?.close();
  });

  it('round-trips values through a real server', async () => {
    await cache.set('user:1', { id: 1, name: 'Ada', joined: new Date('2024-01-01T00:00:00.000Z') });

    const value = await cache.get<{ id: number; name: string; joined: Date }>('user:1', {
      skipMemory: true,
    });

    expect(value?.name).toBe('Ada');
    expect(value?.joined).toBeInstanceOf(Date);
  });

  it('applies a real TTL', async () => {
    await cache.set('ephemeral', 'v', { ttl: '1s', memoryTtl: '1s' });
    expect(await cache.get('ephemeral', { skipMemory: true })).toBe('v');

    await new Promise((resolve) => setTimeout(resolve, 1200));
    expect(await cache.get('ephemeral', { skipMemory: true })).toBeUndefined();
  });

  it('runs the compare-and-delete lock script correctly', async () => {
    let executions = 0;
    const loader = async () => {
      executions += 1;
      await new Promise((resolve) => setTimeout(resolve, 100));
      return 'loaded';
    };

    // Two independent cache instances contend for the same key.
    const other = createCache({
      namespace,
      ttl: '1m',
      memory: { enabled: false },
      clusters: { primary: { url: REDIS_URL, role: 'primary' } },
    });

    try {
      const [a, b] = await Promise.all([
        cache.wrap('contended', loader),
        other.wrap('contended', loader),
      ]);

      expect(a).toBe('loaded');
      expect(b).toBe('loaded');
      expect(executions).toBe(1);
    } finally {
      await other.close();
    }
  });

  it('increments atomically via the Lua counter script', async () => {
    const results = await Promise.all(
      Array.from({ length: 50 }, () => cache.increment('concurrent-counter')),
    );

    expect(Math.max(...results)).toBe(50);
    expect(new Set(results).size).toBe(50); // every increment returned a distinct value
  });

  it('sets a TTL on a counter only on first write', async () => {
    await cache.increment('ttl-counter', 1, { ttl: '10s' });
    await new Promise((resolve) => setTimeout(resolve, 1100));
    await cache.increment('ttl-counter', 1, { ttl: '10s' });

    // If the TTL were reapplied on every increment the counter would be immortal.
    expect(await cache.get<number>('ttl-counter')).toBe(2);
  });

  it('invalidates by tag using real SSCAN cursors', async () => {
    await cache.setMany(
      Array.from({ length: 300 }, (_, index) => ({
        key: `tagged:${index}`,
        value: index,
        tags: ['bulk'],
      })),
    );

    expect(await cache.invalidateTag('bulk')).toBe(300);
    expect(await cache.get('tagged:150', { skipMemory: true })).toBeUndefined();
  });

  it('clears only its own namespace via SCAN', async () => {
    const neighbour = createCache({
      namespace: `${namespace}-other`,
      clusters: { primary: { url: REDIS_URL, role: 'primary' } },
    });

    try {
      await cache.set('mine', 1);
      await neighbour.set('theirs', 1);

      await cache.clear();

      expect(await cache.get('mine', { skipMemory: true })).toBeUndefined();
      expect(await neighbour.get('theirs', { skipMemory: true })).toBe(1);
    } finally {
      await neighbour.clear();
      await neighbour.close();
    }
  });

  it('propagates invalidation over real pub/sub', async () => {
    const reader = createCache({
      namespace,
      ttl: '1m',
      memory: { max: 100, ttl: '1m' },
      clusters: { primary: { url: REDIS_URL, role: 'primary' } },
    });

    try {
      await reader.connect();

      await cache.set('shared', 'v1');
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(await reader.get('shared')).toBe('v1');

      await cache.set('shared', 'v2');
      await new Promise((resolve) => setTimeout(resolve, 200));

      expect(await reader.get('shared')).toBe('v2');
    } finally {
      await reader.close();
    }
  });

  it('round-trips compressed binary payloads unmodified', async () => {
    const compressed = createCache({
      namespace: `${namespace}-gz`,
      compression: { enabled: true, algorithm: 'gzip', threshold: 64 },
      memory: { enabled: false },
      clusters: { primary: { url: REDIS_URL, role: 'primary' } },
    });

    try {
      const payload = { blob: 'x'.repeat(10_000), binary: Buffer.from([0, 1, 2, 253, 254, 255]) };
      await compressed.set('big', payload);

      const restored = await compressed.get<typeof payload>('big');
      expect(restored?.blob).toHaveLength(10_000);
      expect(Buffer.compare(restored!.binary, payload.binary)).toBe(0);
    } finally {
      await compressed.clear();
      await compressed.close();
    }
  });

  it('reports healthy against a live server', async () => {
    const health = await cache.health();
    expect(health.healthy).toBe(true);
    expect(health.clusters[0]?.status).toBe('ready');
  });
});
