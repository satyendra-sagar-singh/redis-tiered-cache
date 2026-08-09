import { afterEach, describe, expect, it } from 'vitest';
import { CacheClosedError } from '../src/errors/index.js';
import { createTestCache, createMemoryOnlyCache, wait } from './helpers/factory.js';
import type { TestCacheHandle } from './helpers/factory.js';

let handle: TestCacheHandle | undefined;

afterEach(async () => {
  await handle?.close();
  handle = undefined;
});

describe('get / set', () => {
  it('round-trips a value through both tiers', async () => {
    handle = createTestCache();
    await handle.cache.set('user:1', { id: 1, name: 'Ada' });

    expect(await handle.cache.get<{ id: number; name: string }>('user:1')).toEqual({
      id: 1,
      name: 'Ada',
    });
  });

  it('returns undefined for a miss', async () => {
    handle = createTestCache();
    expect(await handle.cache.get('nope')).toBeUndefined();
  });

  it('serves the second read from L1 without touching Redis', async () => {
    handle = createTestCache();
    await handle.cache.set('user:1', { id: 1 });

    handle.server.commandLog.length = 0;
    await handle.cache.get('user:1');

    expect(handle.server.commandLog).toHaveLength(0);
  });

  it('falls back to Redis when L1 is bypassed', async () => {
    handle = createTestCache();
    await handle.cache.set('user:1', { id: 1 });

    handle.server.commandLog.length = 0;
    const value = await handle.cache.get<{ id: number }>('user:1', { skipMemory: true });

    expect(value).toEqual({ id: 1 });
    expect(handle.server.commandLog.some((command) => command.startsWith('get'))).toBe(true);
  });

  it('reports which tier answered', async () => {
    handle = createTestCache();
    await handle.cache.set('k', 'v');

    expect((await handle.cache.getWithMeta('k')).tier).toBe('memory');
    expect((await handle.cache.getWithMeta('k', { skipMemory: true })).tier).toBe('redis');
    expect((await handle.cache.getWithMeta('absent')).hit).toBe(false);
  });

  it('populates L1 from a Redis hit so the next read is local', async () => {
    const server = createTestCache().server;
    const writer = createTestCache({}, server);
    handle = createTestCache({}, server);

    await writer.cache.set('shared:1', 'value');
    await writer.close();

    expect(await handle.cache.get('shared:1')).toBe('value');

    server.commandLog.length = 0;
    expect(await handle.cache.get('shared:1')).toBe('value');
    expect(server.commandLog).toHaveLength(0);
  });

  it('namespaces keys in Redis', async () => {
    handle = createTestCache({ namespace: 'tenant-a', version: 'v2' });
    await handle.cache.set('user:1', 'value');

    expect([...handle.server.strings.keys()]).toContain('tenant-a:v2:user:1');
  });

  it('keeps values written under different versions apart', async () => {
    const server = createTestCache().server;
    const v1 = createTestCache({ version: 'v1' }, server);
    const v2 = createTestCache({ version: 'v2' }, server);

    await v1.cache.set('user:1', 'old');
    await v2.cache.set('user:1', 'new');

    expect(await v1.cache.get('user:1')).toBe('old');
    expect(await v2.cache.get('user:1')).toBe('new');

    await v1.close();
    await v2.close();
  });

  it('expires values once the TTL elapses', async () => {
    handle = createTestCache({ ttl: '40ms', memory: { ttl: '40ms' } });
    await handle.cache.set('k', 'v');

    expect(await handle.cache.get('k')).toBe('v');
    await wait(70);
    expect(await handle.cache.get('k')).toBeUndefined();
  });

  it('honours a per-call TTL override', async () => {
    handle = createTestCache({ ttl: '1h' });
    await handle.cache.set('k', 'v', { ttl: '30ms', memoryTtl: '30ms' });

    await wait(60);
    expect(await handle.cache.get('k')).toBeUndefined();
  });

  it('writes only to L1 when Redis is skipped', async () => {
    handle = createTestCache();
    await handle.cache.set('local', 'v', { skipRedis: true });

    expect(await handle.cache.get('local')).toBe('v');
    expect(handle.server.strings.size).toBe(0);
  });
});

describe('exists', () => {
  it('answers from L1, then Redis', async () => {
    handle = createTestCache();
    await handle.cache.set('k', 'v');

    expect(await handle.cache.exists('k')).toBe(true);
    expect(await handle.cache.exists('k', { skipMemory: true })).toBe(true);
    expect(await handle.cache.exists('absent')).toBe(false);
  });
});

describe('delete', () => {
  it('removes from both tiers', async () => {
    handle = createTestCache();
    await handle.cache.set('k', 'v');

    expect(await handle.cache.delete('k')).toBe(true);
    expect(await handle.cache.get('k')).toBeUndefined();
    expect(handle.server.strings.size).toBe(0);
  });

  it('reports false when nothing was removed', async () => {
    handle = createTestCache();
    expect(await handle.cache.delete('absent')).toBe(false);
  });

  it('deletes many keys in one call', async () => {
    handle = createTestCache();
    await handle.cache.set('a', 1);
    await handle.cache.set('b', 2);
    await handle.cache.set('c', 3);

    expect(await handle.cache.deleteMany(['a', 'b'])).toBe(2);
    expect(await handle.cache.get('c')).toBe(3);
  });

  it('treats an empty key list as a no-op', async () => {
    handle = createTestCache();
    expect(await handle.cache.deleteMany([])).toBe(0);
  });
});

describe('clear', () => {
  it('removes every key in the namespace', async () => {
    handle = createTestCache({ namespace: 'app' });
    await handle.cache.set('a', 1);
    await handle.cache.set('b', 2);

    await handle.cache.clear();

    expect(await handle.cache.get('a')).toBeUndefined();
    expect(handle.server.strings.size).toBe(0);
  });

  it('leaves other namespaces on the same Redis untouched', async () => {
    const server = createTestCache().server;
    const appA = createTestCache({ namespace: 'app-a' }, server);
    const appB = createTestCache({ namespace: 'app-b' }, server);

    await appA.cache.set('k', 'a');
    await appB.cache.set('k', 'b');

    await appA.cache.clear();

    expect(await appA.cache.get('k')).toBeUndefined();
    expect(await appB.cache.get('k')).toBe('b');

    await appA.close();
    await appB.close();
  });
});

describe('touch', () => {
  it('extends the lifetime of an existing key', async () => {
    handle = createTestCache({ ttl: '50ms', memory: { ttl: '50ms' } });
    await handle.cache.set('k', 'v');

    await wait(30);
    expect(await handle.cache.touch('k', '5s')).toBe(true);

    await wait(40);
    expect(await handle.cache.get('k')).toBe('v');
  });

  it('reports false for an unknown key', async () => {
    handle = createTestCache();
    expect(await handle.cache.touch('absent', '1m')).toBe(false);
  });
});

describe('getMany / setMany', () => {
  it('writes and reads a batch', async () => {
    handle = createTestCache();
    await handle.cache.setMany([
      { key: 'a', value: 1 },
      { key: 'b', value: 2 },
      { key: 'c', value: 3 },
    ]);

    const found = await handle.cache.getMany<number>(['a', 'b', 'c']);
    expect(found.get('a')).toBe(1);
    expect(found.size).toBe(3);
  });

  it('omits misses from the result map', async () => {
    handle = createTestCache();
    await handle.cache.set('a', 1);

    const found = await handle.cache.getMany<number>(['a', 'missing']);
    expect(found.size).toBe(1);
    expect(found.has('missing')).toBe(false);
  });

  it('mixes L1 hits with a single Redis batch for the rest', async () => {
    const server = createTestCache().server;
    const writer = createTestCache({}, server);
    handle = createTestCache({}, server);

    await writer.cache.setMany([
      { key: 'a', value: 1 },
      { key: 'b', value: 2 },
    ]);
    await writer.close();

    await handle.cache.get('a'); // warm L1 for 'a' only
    server.commandLog.length = 0;

    const found = await handle.cache.getMany<number>(['a', 'b']);

    expect(found.get('a')).toBe(1);
    expect(found.get('b')).toBe(2);
    expect(server.commandLog.filter((command) => command.startsWith('mget'))).toHaveLength(1);
  });

  it('supports per-entry TTLs and tags', async () => {
    handle = createTestCache();
    await handle.cache.setMany([
      { key: 'a', value: 1, ttl: '1h', tags: ['batch'] },
      { key: 'b', value: 2, tags: ['batch'] },
    ]);

    expect(await handle.cache.invalidateTag('batch')).toBe(2);
  });

  it('treats empty batches as no-ops', async () => {
    handle = createTestCache();
    await handle.cache.setMany([]);
    expect((await handle.cache.getMany([])).size).toBe(0);
  });
});

describe('increment / decrement', () => {
  it('counts atomically from zero', async () => {
    handle = createTestCache();

    expect(await handle.cache.increment('views')).toBe(1);
    expect(await handle.cache.increment('views', 5)).toBe(6);
    expect(await handle.cache.decrement('views', 2)).toBe(4);
  });

  it('is readable through get', async () => {
    handle = createTestCache();
    await handle.cache.increment('views', 7);

    expect(await handle.cache.get<number>('views')).toBe(7);
  });

  it('does not serve a stale local copy after another process increments', async () => {
    const server = createTestCache().server;
    const instanceA = createTestCache({}, server);
    const instanceB = createTestCache({}, server);

    await instanceA.cache.increment('counter', 1);
    await instanceB.cache.increment('counter', 1);

    expect(await instanceA.cache.get<number>('counter')).toBe(2);

    await instanceA.close();
    await instanceB.close();
  });

  it('works without Redis', async () => {
    const cache = createMemoryOnlyCache();
    expect(await cache.increment('n', 3)).toBe(3);
    expect(await cache.increment('n', 2)).toBe(5);
    await cache.close();
  });
});

describe('memory-only mode', () => {
  it('supports the full API with no clusters configured', async () => {
    const cache = createMemoryOnlyCache();

    await cache.set('k', { id: 1 });
    expect(await cache.get('k')).toEqual({ id: 1 });
    expect(await cache.exists('k')).toBe(true);
    expect(await cache.delete('k')).toBe(true);

    await cache.set('a', 1, { tags: ['t'] });
    expect(await cache.invalidateTag('t')).toBe(1);

    await cache.set('b', 2);
    await cache.clear();
    expect(await cache.get('b')).toBeUndefined();

    await cache.close();
  });

  it('reports memory-only health', async () => {
    const cache = createMemoryOnlyCache();
    const health = await cache.health();

    expect(health.healthy).toBe(true);
    expect(health.clusters).toHaveLength(0);
    expect(health.memory.enabled).toBe(true);

    await cache.close();
  });
});

describe('namespace()', () => {
  it('isolates keys while sharing the connection', async () => {
    handle = createTestCache({ namespace: 'root' });
    const tenantA = handle.cache.namespace('tenant-a');
    const tenantB = handle.cache.namespace('tenant-b');

    await tenantA.set('user:1', 'a');
    await tenantB.set('user:1', 'b');

    expect(await tenantA.get('user:1')).toBe('a');
    expect(await tenantB.get('user:1')).toBe('b');
    expect([...handle.server.strings.keys()].sort()).toEqual([
      'tenant-a:user:1',
      'tenant-b:user:1',
    ]);
  });

  it('does not tear down shared infrastructure when a child closes', async () => {
    handle = createTestCache();
    const child = handle.cache.namespace('child');

    await child.set('k', 'v');
    await child.close();

    await handle.cache.set('parent-key', 'still works');
    expect(await handle.cache.get('parent-key')).toBe('still works');
  });
});

describe('lifecycle', () => {
  it('rejects operations after close', async () => {
    const local = createTestCache();
    await local.close();

    await expect(local.cache.get('k')).rejects.toThrow(CacheClosedError);
    await expect(local.cache.set('k', 'v')).rejects.toThrow(CacheClosedError);
  });

  it('is safe to close twice', async () => {
    const local = createTestCache();
    await local.close();
    await expect(local.close()).resolves.toBeUndefined();
  });

  it('connects eagerly on request', async () => {
    handle = createTestCache();
    await expect(handle.cache.connect()).resolves.toBeUndefined();

    const health = await handle.cache.health();
    expect(health.healthy).toBe(true);
    expect(health.clusters[0]?.status).toBe('ready');
  });
});
