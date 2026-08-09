import { afterEach, describe, expect, it, vi } from 'vitest';
import { LockTimeoutError } from '../src/errors/index.js';
import { FakeRedisServer } from './helpers/memoryDriver.js';
import { createTestCache, createMemoryOnlyCache, wait } from './helpers/factory.js';
import type { TestCacheHandle } from './helpers/factory.js';

const open: TestCacheHandle[] = [];

function cacheOn(server: FakeRedisServer, config: Parameters<typeof createTestCache>[0] = {}) {
  const handle = createTestCache(config, server);
  open.push(handle);
  return handle;
}

afterEach(async () => {
  await Promise.all(open.splice(0).map((handle) => handle.close()));
});

describe('wrap', () => {
  it('returns the cached value without invoking the loader', async () => {
    const { cache } = cacheOn(new FakeRedisServer());
    const loader = vi.fn().mockResolvedValue('fresh');

    await cache.set('k', 'cached');
    expect(await cache.wrap('k', loader)).toBe('cached');
    expect(loader).not.toHaveBeenCalled();
  });

  it('runs the loader on a miss and caches the result', async () => {
    const { cache } = cacheOn(new FakeRedisServer());
    const loader = vi.fn().mockResolvedValue({ id: 1 });

    expect(await cache.wrap('user:1', loader)).toEqual({ id: 1 });
    expect(await cache.get('user:1')).toEqual({ id: 1 });
    expect(loader).toHaveBeenCalledTimes(1);
  });

  it('applies TTL and tags from the wrap options', async () => {
    const { cache } = cacheOn(new FakeRedisServer());

    await cache.wrap('user:1', async () => ({ id: 1 }), { ttl: '10m', tags: ['users'] });
    expect(await cache.invalidateTag('users')).toBe(1);
  });

  it('bypasses the cache when forceRefresh is set', async () => {
    const { cache } = cacheOn(new FakeRedisServer());
    await cache.set('k', 'stale-value');

    const loader = vi.fn().mockResolvedValue('reloaded');
    expect(await cache.wrap('k', loader, { forceRefresh: true })).toBe('reloaded');
    expect(await cache.get('k')).toBe('reloaded');
  });

  it('honours shouldCache to skip caching empty results', async () => {
    const { cache } = cacheOn(new FakeRedisServer());

    const result = await cache.wrap('search:xyz', async () => [], {
      shouldCache: (value: unknown[]) => value.length > 0,
    });

    expect(result).toEqual([]);
    expect(await cache.get('search:xyz')).toBeUndefined();
  });

  it('propagates loader errors without caching them', async () => {
    const { cache } = cacheOn(new FakeRedisServer());
    const loader = vi.fn().mockRejectedValue(new Error('database is down'));

    await expect(cache.wrap('k', loader)).rejects.toThrow('database is down');
    expect(await cache.get('k')).toBeUndefined();

    loader.mockResolvedValue('recovered');
    expect(await cache.wrap('k', loader)).toBe('recovered');
  });
});

describe('stampede protection', () => {
  it('collapses concurrent in-process calls into a single loader run', async () => {
    const { cache } = cacheOn(new FakeRedisServer());
    const loader = vi.fn(async () => {
      await wait(30);
      return 'value';
    });

    const results = await Promise.all(
      Array.from({ length: 50 }, () => cache.wrap('hot-key', loader)),
    );

    expect(results.every((result) => result === 'value')).toBe(true);
    expect(loader).toHaveBeenCalledTimes(1);
  });

  it('runs the loader once across multiple instances sharing one Redis', async () => {
    const server = new FakeRedisServer();
    const instanceA = cacheOn(server);
    const instanceB = cacheOn(server);
    const instanceC = cacheOn(server);

    let executions = 0;
    const loader = async () => {
      executions += 1;
      await wait(60);
      return { id: 1, from: 'database' };
    };

    const results = await Promise.all([
      instanceA.cache.wrap('user:1', loader),
      instanceB.cache.wrap('user:1', loader),
      instanceC.cache.wrap('user:1', loader),
    ]);

    expect(executions).toBe(1);
    for (const result of results) expect(result).toEqual({ id: 1, from: 'database' });
  });

  it('counts coalesced callers in the metrics', async () => {
    const { cache } = cacheOn(new FakeRedisServer());
    const loader = async () => {
      await wait(20);
      return 'v';
    };

    await Promise.all(Array.from({ length: 10 }, () => cache.wrap('k', loader)));

    const metrics = cache.metrics();
    expect(metrics.coalesced).toBe(9);
    expect(metrics.dbHits).toBe(1);
  });

  it('serialises sequential loads for different keys independently', async () => {
    const { cache } = cacheOn(new FakeRedisServer());
    const loader = vi.fn(async (key: string) => `value-for-${key}`);

    const [a, b] = await Promise.all([
      cache.wrap('a', () => loader('a')),
      cache.wrap('b', () => loader('b')),
    ]);

    expect(a).toBe('value-for-a');
    expect(b).toBe('value-for-b');
    expect(loader).toHaveBeenCalledTimes(2);
  });

  it('still coalesces without Redis, using an in-process mutex', async () => {
    const cache = createMemoryOnlyCache();
    const loader = vi.fn(async () => {
      await wait(20);
      return 'v';
    });

    await Promise.all(Array.from({ length: 20 }, () => cache.wrap('k', loader)));
    expect(loader).toHaveBeenCalledTimes(1);

    await cache.close();
  });
});

describe('lock timeout behaviour', () => {
  it('throws when configured to, rather than duplicating expensive work', async () => {
    const server = new FakeRedisServer();
    const holder = cacheOn(server);
    const waiter = cacheOn(server, { lock: { timeout: '60ms', retryDelay: '10ms' } });

    // Hold the lock for longer than the waiter is willing to wait, and never
    // populate the key, so the waiter's post-timeout re-check also misses.
    const holding = holder.cache.wrap('slow', async () => {
      await wait(300);
      return 'eventually';
    });

    await wait(20);

    await expect(
      waiter.cache.wrap('slow', async () => 'duplicate', { onLockTimeout: 'throw' }),
    ).rejects.toThrow(LockTimeoutError);

    await holding;
  });

  it('runs the loader anyway by default, favouring availability', async () => {
    const server = new FakeRedisServer();
    const holder = cacheOn(server);
    const waiter = cacheOn(server, { lock: { timeout: '50ms', retryDelay: '10ms' } });

    const holding = holder.cache.wrap('slow', async () => {
      await wait(300);
      return 'from-holder';
    });

    await wait(20);
    const value = await waiter.cache.wrap('slow', async () => 'from-waiter');

    expect(value).toBe('from-waiter');
    await holding;
  });

  it('skips locking entirely when disabled', async () => {
    const server = new FakeRedisServer();
    const { cache } = cacheOn(server, { lock: { enabled: false } });

    server.commandLog.length = 0;
    await cache.wrap('k', async () => 'v');

    expect(server.commandLog.some((command) => command.includes('__lock'))).toBe(false);
  });
});

describe('stale-while-revalidate', () => {
  it('serves the stale value immediately and refreshes in the background', async () => {
    const { cache } = cacheOn(new FakeRedisServer(), {
      ttl: '40ms',
      memory: { ttl: '1m' },
      stale: { enabled: true, staleTtl: '10m' },
    });

    let version = 1;
    const loader = vi.fn(async () => {
      await wait(20);
      return `v${version}`;
    });

    expect(await cache.wrap('k', loader)).toBe('v1');
    await wait(60); // past the fresh window, well inside the stale window

    version = 2;
    const started = Date.now();
    const stale = await cache.wrap('k', loader);
    const elapsed = Date.now() - started;

    // Served from cache, so the caller did not pay the 20ms reload.
    expect(stale).toBe('v1');
    expect(elapsed).toBeLessThan(15);

    await wait(80);
    expect(await cache.wrap('k', loader)).toBe('v2');
    expect(loader).toHaveBeenCalledTimes(2);
  });

  it('runs only one background refresh for a burst of stale reads', async () => {
    const { cache } = cacheOn(new FakeRedisServer(), {
      ttl: '30ms',
      memory: { ttl: '1m' },
      stale: { enabled: true, staleTtl: '10m' },
    });

    const loader = vi.fn(async () => {
      await wait(40);
      return 'value';
    });

    await cache.wrap('k', loader);
    await wait(50);

    await Promise.all(Array.from({ length: 25 }, () => cache.wrap('k', loader)));
    await wait(80);

    expect(loader).toHaveBeenCalledTimes(2); // initial load + one refresh
    expect(cache.metrics().backgroundRefreshes).toBe(1);
  });

  it('reloads synchronously when stale serving is disabled', async () => {
    const { cache } = cacheOn(new FakeRedisServer(), {
      ttl: '30ms',
      memory: { ttl: '30ms' },
      stale: { enabled: false },
    });

    let version = 1;
    const loader = async () => `v${version}`;

    expect(await cache.wrap('k', loader)).toBe('v1');
    await wait(50);

    version = 2;
    expect(await cache.wrap('k', loader)).toBe('v2');
  });

  it('records stale hits in the metrics', async () => {
    const { cache } = cacheOn(new FakeRedisServer(), {
      ttl: '20ms',
      memory: { ttl: '1m' },
      stale: { enabled: true, staleTtl: '10m' },
    });

    await cache.wrap('k', async () => 'v');
    await wait(40);
    await cache.wrap('k', async () => 'v');

    expect(cache.metrics().staleServed).toBeGreaterThanOrEqual(1);
  });
});
