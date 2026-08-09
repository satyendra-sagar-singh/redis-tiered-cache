import { afterEach, describe, expect, it, vi } from 'vitest';
import { createCache } from '../src/index.js';
import type { CacheApi } from '../src/index.js';
import { FakeRedisServer, MemoryDriver } from './helpers/memoryDriver.js';
import { wait } from './helpers/factory.js';

let cache: CacheApi | undefined;

afterEach(async () => {
  await cache?.close();
  cache = undefined;
});

function build(overrides: Parameters<typeof createCache>[0] = {}, server = new FakeRedisServer()) {
  const instance = createCache({
    namespace: 'app',
    ttl: '1m',
    ttlJitter: 0,
    timeout: 0,
    memory: { max: 100, ttl: '1m' },
    clusters: {
      primary: {
        role: 'primary',
        driver: new MemoryDriver(server, { name: 'primary' }),
        pingIntervalMs: 0,
      },
    },
    retry: { retries: 0 },
    ...overrides,
  });

  return { cache: instance, server };
}

describe('fail-open behaviour', () => {
  it('reports a miss instead of throwing when Redis is down', async () => {
    const built = build();
    cache = built.cache;

    built.server.inject({ failAlways: true });

    await expect(cache.get('k')).resolves.toBeUndefined();
    expect(cache.metrics().errors).toBeGreaterThan(0);
  });

  it('does not throw on writes while Redis is down', async () => {
    const built = build();
    cache = built.cache;
    built.server.inject({ failAlways: true });

    await expect(cache.set('k', 'v')).resolves.toBeUndefined();
    await expect(cache.delete('k')).resolves.toBeDefined();
    await expect(cache.clear()).resolves.toBeUndefined();
  });

  it('keeps serving reads from L1 during a Redis outage', async () => {
    const built = build();
    cache = built.cache;

    await cache.set('k', 'cached-before-outage');
    built.server.inject({ failAlways: true });

    // The L1 copy is unaffected by the remote failure.
    expect(await cache.get('k')).toBe('cached-before-outage');
  });

  it('keeps wrap() working by falling through to the loader', async () => {
    const built = build();
    cache = built.cache;
    built.server.inject({ failAlways: true });

    const loader = vi.fn().mockResolvedValue({ id: 1 });
    await expect(cache.wrap('user:1', loader)).resolves.toEqual({ id: 1 });
    expect(loader).toHaveBeenCalled();
  });

  it('does not stall wrap() waiting for a lock that Redis cannot grant', async () => {
    const built = build({ lock: { timeout: '10s', retryDelay: '50ms' } });
    cache = built.cache;
    built.server.inject({ failAlways: true });

    const started = Date.now();
    await cache.wrap('k', async () => 'value');
    const elapsed = Date.now() - started;

    // Polling for the configured 10s lock timeout would turn a cache outage
    // into an application outage. Acquisition must abandon immediately.
    expect(elapsed).toBeLessThan(500);
  });

  it('propagates errors when fail-open is disabled', async () => {
    const built = build({ failOpen: false });
    cache = built.cache;
    built.server.inject({ failAlways: true });

    await expect(cache.get('k')).rejects.toThrow();
    await expect(cache.set('k', 'v')).rejects.toThrow();
  });

  it('recovers automatically once Redis returns', async () => {
    const built = build();
    cache = built.cache;

    built.server.inject({ failAlways: true });
    await expect(cache.get('k')).resolves.toBeUndefined();

    built.server.clearFailures();
    await cache.set('k', 'back-online');
    expect(await cache.get('k', { skipMemory: true })).toBe('back-online');
  });

  it('survives a transient blip through retries', async () => {
    const built = build({ retry: { retries: 3, strategy: 'fixed', minDelayMs: 1, maxDelayMs: 5 } });
    cache = built.cache;

    await cache.set('k', 'value');
    built.server.inject({ failNext: 2 });

    expect(await cache.get('k', { skipMemory: true })).toBe('value');
  });
});

describe('circuit breaker integration', () => {
  it('opens after repeated failures and reports the cluster as degraded', async () => {
    const built = build({ circuitBreaker: { failureThreshold: 3, resetTimeout: '10s' } });
    cache = built.cache;

    const opened = vi.fn();
    cache.on('circuit-open', opened);

    built.server.inject({ failAlways: true });
    for (let index = 0; index < 5; index += 1) {
      await cache.get(`k:${index}`, { skipMemory: true });
    }

    expect(opened).toHaveBeenCalled();
    expect(cache.metrics().circuitOpens).toBeGreaterThan(0);

    const health = await cache.health();
    expect(health.clusters[0]?.circuit).not.toBe('closed');
  });

  it('rejects instantly once open instead of waiting on the transport', async () => {
    const built = build({ circuitBreaker: { failureThreshold: 2, resetTimeout: '10s' } });
    cache = built.cache;

    built.server.inject({ failAlways: true, latencyMs: 30 });
    for (let index = 0; index < 4; index += 1) {
      await cache.get(`warm:${index}`, { skipMemory: true });
    }

    const started = Date.now();
    await cache.get('after-open', { skipMemory: true });

    // An open circuit short-circuits before the 30ms transport delay.
    expect(Date.now() - started).toBeLessThan(25);
  });

  it('closes again after the cooldown once Redis is healthy', async () => {
    const built = build({
      circuitBreaker: { failureThreshold: 2, resetTimeout: '50ms', successThreshold: 1 },
    });
    cache = built.cache;

    built.server.inject({ failAlways: true });
    for (let index = 0; index < 4; index += 1) {
      await cache.get(`k:${index}`, { skipMemory: true });
    }
    expect((await cache.health()).clusters[0]?.circuit).not.toBe('closed');

    built.server.clearFailures();
    await wait(70);

    await cache.get('probe', { skipMemory: true });
    expect((await cache.health()).clusters[0]?.circuit).toBe('closed');
  });
});

describe('multi-cluster degradation', () => {
  it('fails a read over to a healthy replica', async () => {
    const primaryServer = new FakeRedisServer();
    const replicaServer = new FakeRedisServer();

    cache = createCache({
      namespace: 'app',
      ttlJitter: 0,
      timeout: 0,
      memory: { enabled: false },
      invalidation: { enabled: false },
      retry: { retries: 0 },
      clusters: {
        primary: {
          role: 'primary',
          driver: new MemoryDriver(primaryServer, { name: 'primary' }),
          pingIntervalMs: 0,
        },
        replica: {
          role: 'replica',
          driver: new MemoryDriver(replicaServer, { name: 'replica' }),
          pingIntervalMs: 0,
        },
      },
      routing: 'write-primary-read-replica',
    });

    // Seed both sides, then take the replica out.
    await cache.set('k', 'from-primary');
    replicaServer.strings.set('app:k', primaryServer.strings.get('app:k')!);
    replicaServer.inject({ failAlways: true });

    expect(await cache.get('k')).toBe('from-primary');
  });

  it('does not fail a write because a secondary cluster is unreachable', async () => {
    const primaryServer = new FakeRedisServer();
    const secondaryServer = new FakeRedisServer();

    cache = createCache({
      namespace: 'app',
      ttlJitter: 0,
      timeout: 0,
      invalidation: { enabled: false },
      retry: { retries: 0 },
      clusters: {
        primary: {
          role: 'primary',
          driver: new MemoryDriver(primaryServer, { name: 'primary' }),
          pingIntervalMs: 0,
        },
        secondary: {
          role: 'primary',
          driver: new MemoryDriver(secondaryServer, { name: 'secondary' }),
          pingIntervalMs: 0,
        },
      },
      routing: 'write-all',
    });

    secondaryServer.inject({ failAlways: true });

    await expect(cache.set('k', 'v')).resolves.toBeUndefined();
    expect(primaryServer.strings.has('app:k')).toBe(true);
  });

  it('fails the write when the authoritative cluster is down and fail-open is off', async () => {
    const primaryServer = new FakeRedisServer();

    cache = createCache({
      namespace: 'app',
      ttlJitter: 0,
      timeout: 0,
      failOpen: false,
      invalidation: { enabled: false },
      retry: { retries: 0 },
      clusters: {
        primary: {
          role: 'primary',
          driver: new MemoryDriver(primaryServer, { name: 'primary' }),
          pingIntervalMs: 0,
        },
      },
    });

    primaryServer.inject({ failAlways: true });
    await expect(cache.set('k', 'v')).rejects.toThrow();
  });
});

describe('operation timeouts', () => {
  it('gives up on a hung Redis rather than waiting forever', async () => {
    const server = new FakeRedisServer();
    cache = createCache({
      namespace: 'app',
      ttlJitter: 0,
      timeout: '30ms',
      memory: { enabled: false },
      invalidation: { enabled: false },
      retry: { retries: 0 },
      clusters: {
        primary: { driver: new MemoryDriver(server, { name: 'primary' }), pingIntervalMs: 0 },
      },
    });

    server.inject({ latencyMs: 300 });

    const started = Date.now();
    await expect(cache.get('k')).resolves.toBeUndefined();
    expect(Date.now() - started).toBeLessThan(250);
  });
});

describe('error events', () => {
  it('emits a structured error event carrying the operation', async () => {
    const built = build();
    cache = built.cache;

    const errors: Array<{ operation: string; error: Error }> = [];
    cache.on('error', (event) => errors.push(event));

    built.server.inject({ failAlways: true });
    await cache.get('k', { skipMemory: true });

    expect(errors.length).toBeGreaterThan(0);
    expect(errors.some((event) => event.operation === 'get')).toBe(true);
  });

  it('never crashes when an error has no listener', async () => {
    const built = build();
    cache = built.cache;

    built.server.inject({ failAlways: true });
    await expect(cache.get('k')).resolves.toBeUndefined();
  });

  it('contains a throwing event listener', async () => {
    const built = build();
    cache = built.cache;

    cache.on('hit', () => {
      throw new Error('listener bug');
    });

    await cache.set('k', 'v');
    await expect(cache.get('k')).resolves.toBe('v');
  });
});
