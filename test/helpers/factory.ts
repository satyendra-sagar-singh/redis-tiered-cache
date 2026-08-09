import { createCache } from '../../src/index.js';
import type { CacheApi, CacheConfig } from '../../src/index.js';
import { FakeRedisServer, MemoryDriver } from './memoryDriver.js';

export interface TestCacheHandle {
  readonly cache: CacheApi;
  readonly server: FakeRedisServer;
  close(): Promise<void>;
}

/**
 * Builds a cache backed by the in-memory driver.
 *
 * Pass an existing `server` to model a second application instance talking to
 * the same Redis — the basis of every cross-instance invalidation test.
 */
export function createTestCache(
  overrides: Partial<CacheConfig> = {},
  server: FakeRedisServer = new FakeRedisServer(),
): TestCacheHandle {
  const cache = createCache({
    name: 'test-cache',
    namespace: 'test',
    ttl: '1m',
    ttlJitter: 0,
    timeout: 0,
    memory: { max: 500, ttl: '1m' },
    clusters: {
      primary: { role: 'primary', driver: new MemoryDriver(server, { name: 'primary' }) },
    },
    ...overrides,
  });

  return {
    cache,
    server,
    close: () => cache.close(),
  };
}

/** Memory-only cache: no clusters configured at all. */
export function createMemoryOnlyCache(overrides: Partial<CacheConfig> = {}): CacheApi {
  return createCache({
    name: 'memory-only',
    ttl: '1m',
    ttlJitter: 0,
    memory: { max: 100 },
    ...overrides,
  });
}

/** Resolves after `ms` of real time. Used sparingly, for genuine TTL expiry. */
export function wait(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
