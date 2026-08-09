import { afterEach, describe, expect, it } from 'vitest';
import { LatencyRecorder, MetricsCollector } from '../src/metrics/metrics.js';
import { CacheManager } from '../src/index.js';
import { ConfigurationError } from '../src/errors/index.js';
import { createTestCache, wait } from './helpers/factory.js';
import type { TestCacheHandle } from './helpers/factory.js';
import { FakeRedisServer, MemoryDriver } from './helpers/memoryDriver.js';

let handle: TestCacheHandle | undefined;

afterEach(async () => {
  await handle?.close();
  handle = undefined;
});

describe('LatencyRecorder', () => {
  it('reports zeros before any observation', () => {
    expect(new LatencyRecorder().snapshot()).toEqual({
      count: 0,
      meanMs: 0,
      p50Ms: 0,
      p95Ms: 0,
      p99Ms: 0,
      maxMs: 0,
    });
  });

  it('computes percentiles over the observations', () => {
    const recorder = new LatencyRecorder(1024);
    for (let value = 1; value <= 100; value += 1) recorder.record(value);

    const snapshot = recorder.snapshot();
    expect(snapshot.count).toBe(100);
    expect(snapshot.meanMs).toBeCloseTo(50.5, 1);
    expect(snapshot.p50Ms).toBe(50);
    expect(snapshot.p95Ms).toBe(95);
    expect(snapshot.maxMs).toBe(100);
  });

  it('keeps a bounded window but an unbounded count', () => {
    const recorder = new LatencyRecorder(16);
    for (let value = 1; value <= 1000; value += 1) recorder.record(value);

    const snapshot = recorder.snapshot();
    expect(snapshot.count).toBe(1000); // total observations
    expect(snapshot.p50Ms).toBeGreaterThan(980); // percentiles reflect recent samples
  });

  it('ignores impossible observations', () => {
    const recorder = new LatencyRecorder();
    recorder.record(-1);
    recorder.record(Number.NaN);
    expect(recorder.snapshot().count).toBe(0);
  });

  it('times an operation whether it resolves or rejects', async () => {
    const recorder = new LatencyRecorder();

    await recorder.time(async () => wait(5));
    await recorder
      .time(async () => {
        throw new Error('x');
      })
      .catch(() => undefined);

    expect(recorder.snapshot().count).toBe(2);
  });
});

describe('MetricsCollector', () => {
  it('computes hit rates', () => {
    const collector = new MetricsCollector();
    collector.increment('hits', 7);
    collector.increment('memoryHits', 5);
    collector.increment('misses', 3);

    const snapshot = collector.snapshot();
    expect(snapshot.hitRate).toBe(0.7);
    expect(snapshot.memoryHitRate).toBe(0.5);
  });

  it('reports a zero hit rate with no traffic rather than NaN', () => {
    expect(new MetricsCollector().snapshot().hitRate).toBe(0);
  });

  it('can be disabled without breaking the snapshot shape', () => {
    const collector = new MetricsCollector({ enabled: false });
    collector.increment('hits', 10);
    expect(collector.snapshot().hits).toBe(0);
  });

  it('resets every counter and series', () => {
    const collector = new MetricsCollector();
    collector.increment('hits', 5);
    collector.recordGet(10);
    collector.reset();

    expect(collector.snapshot().hits).toBe(0);
    expect(collector.snapshot().latency.get.count).toBe(0);
  });
});

describe('cache metrics', () => {
  it('separates memory hits, Redis hits and loader executions', async () => {
    handle = createTestCache();

    await handle.cache.wrap('k', async () => 'value'); // miss → loader → set
    await handle.cache.get('k'); // memory hit
    await handle.cache.get('k', { skipMemory: true }); // redis hit
    await handle.cache.get('absent'); // miss

    const metrics = handle.cache.metrics();
    expect(metrics.dbHits).toBe(1);
    expect(metrics.memoryHits).toBe(1);
    expect(metrics.redisHits).toBe(1);
    expect(metrics.misses).toBe(2); // the initial wrap miss and 'absent'
    expect(metrics.sets).toBe(1);
  });

  it('records lock acquisition and wait time', async () => {
    handle = createTestCache();
    await handle.cache.wrap('k', async () => 'v');

    const metrics = handle.cache.metrics();
    expect(metrics.locksAcquired).toBe(1);
    expect(metrics.latency.lockWait.count).toBe(1);
  });

  it('records loader latency separately from cache latency', async () => {
    handle = createTestCache();
    await handle.cache.wrap('slow', async () => {
      await wait(30);
      return 'v';
    });

    const metrics = handle.cache.metrics();
    expect(metrics.latency.loader.maxMs).toBeGreaterThanOrEqual(25);
    expect(metrics.latency.get.maxMs).toBeLessThan(metrics.latency.loader.maxMs);
  });

  it('counts invalidations sent and received', async () => {
    const server = new FakeRedisServer();
    const writer = createTestCache({}, server);
    const reader = createTestCache({}, server);

    await Promise.all([writer.cache.connect(), reader.cache.connect()]);
    await writer.cache.set('k', 'v');
    await new Promise((resolve) => setImmediate(resolve));
    await new Promise((resolve) => setImmediate(resolve));

    expect(writer.cache.metrics().invalidationsSent).toBe(1);
    expect(reader.cache.metrics().invalidationsReceived).toBe(1);

    await writer.close();
    await reader.close();
  });

  it('tracks deletes and errors', async () => {
    handle = createTestCache();
    await handle.cache.set('k', 'v');
    await handle.cache.delete('k');

    handle.server.inject({ failAlways: true });
    await handle.cache.get('x', { skipMemory: true });

    const metrics = handle.cache.metrics();
    expect(metrics.deletes).toBe(1);
    expect(metrics.errors).toBeGreaterThan(0);
  });

  it('exposes uptime and a collection timestamp', async () => {
    handle = createTestCache();
    const metrics = handle.cache.metrics();

    expect(metrics.uptimeMs).toBeGreaterThanOrEqual(0);
    expect(metrics.collectedAt).toBeGreaterThan(0);
  });

  it('keeps two caches in one process independent', async () => {
    const server = new FakeRedisServer();
    const first = createTestCache({ namespace: 'a' }, server);
    const second = createTestCache({ namespace: 'b' }, server);

    await first.cache.set('k', 'v');
    await first.cache.get('k');

    expect(first.cache.metrics().hits).toBe(1);
    expect(second.cache.metrics().hits).toBe(0);

    await first.close();
    await second.close();
  });
});

describe('CacheManager', () => {
  it('registers, resolves and closes several caches', async () => {
    const manager = new CacheManager();
    const server = new FakeRedisServer();

    manager.register('sessions', {
      ttl: '30s',
      clusters: { primary: { driver: new MemoryDriver(server, { name: 'a' }) } },
    });
    manager.register('reference', {
      ttl: '24h',
      clusters: { primary: { driver: new MemoryDriver(server, { name: 'b' }) } },
    });

    expect(manager.names).toEqual(['sessions', 'reference']);

    await manager.require('sessions').set('user:1', 'v');
    expect(await manager.require('sessions').get('user:1')).toBe('v');

    await manager.connectAll();
    await manager.closeAll();
    expect(manager.names).toHaveLength(0);
  });

  it('rejects duplicate names and unknown lookups', () => {
    const manager = new CacheManager();
    manager.register('only', {});

    expect(() => manager.register('only', {})).toThrow(ConfigurationError);
    expect(() => manager.require('missing')).toThrow(ConfigurationError);
    expect(manager.get('missing')).toBeUndefined();
  });
});

describe('configuration validation', () => {
  it('rejects a cluster with no connection source', () => {
    expect(() => createTestCache({ clusters: { primary: {} } })).toThrow(ConfigurationError);
  });

  it('names the offending cluster in the error', () => {
    expect(() => createTestCache({ clusters: { analytics: {} } })).toThrow(/analytics/);
  });
});
