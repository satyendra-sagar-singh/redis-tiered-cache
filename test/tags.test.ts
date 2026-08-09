import { afterEach, describe, expect, it } from 'vitest';
import { createMemoryOnlyCache, createTestCache } from './helpers/factory.js';
import type { TestCacheHandle } from './helpers/factory.js';

let handle: TestCacheHandle | undefined;

afterEach(async () => {
  await handle?.close();
  handle = undefined;
});

describe('tag invalidation', () => {
  it('removes every key carrying the tag and leaves the rest alone', async () => {
    handle = createTestCache();

    await handle.cache.set('user:1', { id: 1 }, { tags: ['users'] });
    await handle.cache.set('user:2', { id: 2 }, { tags: ['users'] });
    await handle.cache.set('post:1', { id: 1 }, { tags: ['posts'] });

    expect(await handle.cache.invalidateTag('users')).toBe(2);

    expect(await handle.cache.get('user:1')).toBeUndefined();
    expect(await handle.cache.get('user:2')).toBeUndefined();
    expect(await handle.cache.get('post:1')).toEqual({ id: 1 });
  });

  it('handles a key belonging to several tags', async () => {
    handle = createTestCache();
    await handle.cache.set('user:1', 'v', { tags: ['users', 'admins'] });

    expect(await handle.cache.invalidateTag('admins')).toBe(1);
    expect(await handle.cache.get('user:1')).toBeUndefined();
  });

  it('invalidates several tags in one call', async () => {
    handle = createTestCache();
    await handle.cache.set('a', 1, { tags: ['x'] });
    await handle.cache.set('b', 2, { tags: ['y'] });
    await handle.cache.set('c', 3, { tags: ['z'] });

    expect(await handle.cache.invalidateTags(['x', 'y'])).toBe(2);
    expect(await handle.cache.get('c')).toBe(3);
  });

  it('is a no-op for an unknown tag', async () => {
    handle = createTestCache();
    expect(await handle.cache.invalidateTag('never-used')).toBe(0);
    expect(await handle.cache.invalidateTags([])).toBe(0);
  });

  it('clears the L1 copy, not just Redis', async () => {
    handle = createTestCache();
    await handle.cache.set('user:1', 'v', { tags: ['users'] });

    await handle.cache.get('user:1'); // ensure it is resident in L1
    await handle.cache.invalidateTag('users');

    // Reading with Redis disabled proves the local entry is genuinely gone.
    expect(await handle.cache.get('user:1', { skipRedis: true })).toBeUndefined();
  });

  it('maintains the tag index in Redis under a reserved key', async () => {
    handle = createTestCache({ namespace: 'app' });
    await handle.cache.set('user:1', 'v', { tags: ['users'] });

    expect(handle.server.sets.has('app:__tag:users')).toBe(true);
    expect(handle.server.sets.get('app:__tag:users')?.members.has('app:user:1')).toBe(true);
  });

  it('removes the tag index itself after invalidation', async () => {
    handle = createTestCache({ namespace: 'app' });
    await handle.cache.set('user:1', 'v', { tags: ['users'] });
    await handle.cache.invalidateTag('users');

    expect(handle.server.sets.has('app:__tag:users')).toBe(false);
  });

  it('tolerates a tag index holding already-expired members', async () => {
    handle = createTestCache({ namespace: 'app' });
    await handle.cache.set('user:1', 'v', { tags: ['users'] });

    // Simulate the documented drift: the value expired, the index did not.
    handle.server.strings.delete('app:user:1');

    expect(await handle.cache.invalidateTag('users')).toBe(0);
    expect(handle.server.sets.has('app:__tag:users')).toBe(false);
  });

  it('scales past a single batch', async () => {
    handle = createTestCache();

    await handle.cache.setMany(
      Array.from({ length: 1200 }, (_, index) => ({
        key: `item:${index}`,
        value: index,
        tags: ['bulk'],
      })),
    );

    expect(await handle.cache.invalidateTag('bulk')).toBe(1200);
    expect(await handle.cache.get('item:500')).toBeUndefined();
  });

  it('works without Redis', async () => {
    const cache = createMemoryOnlyCache();

    await cache.set('a', 1, { tags: ['t'] });
    await cache.set('b', 2, { tags: ['t'] });
    await cache.set('c', 3);

    expect(await cache.invalidateTag('t')).toBe(2);
    expect(await cache.get('c')).toBe(3);

    await cache.close();
  });

  it('keeps tags scoped to a namespace', async () => {
    const server = createTestCache().server;
    const tenantA = createTestCache({ namespace: 'tenant-a' }, server);
    const tenantB = createTestCache({ namespace: 'tenant-b' }, server);

    await tenantA.cache.set('user:1', 'a', { tags: ['users'] });
    await tenantB.cache.set('user:1', 'b', { tags: ['users'] });

    expect(await tenantA.cache.invalidateTag('users')).toBe(1);
    expect(await tenantB.cache.get('user:1')).toBe('b');

    await tenantA.close();
    await tenantB.close();
  });
});
