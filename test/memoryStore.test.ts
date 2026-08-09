import { describe, expect, it } from 'vitest';
import { MemoryStore } from '../src/memory/memoryStore.js';
import type { CacheEntry } from '../src/types/interfaces.js';
import { ManualClock } from '../src/utils/time.js';

function entry<T>(value: T, options: Partial<CacheEntry<T>> = {}): CacheEntry<T> {
  return {
    value,
    createdAt: 0,
    freshUntil: 0,
    expiresAt: 0,
    ...options,
  };
}

describe('MemoryStore', () => {
  it('stores and retrieves entries', () => {
    const store = new MemoryStore({ sweepIntervalMs: 0 });
    store.set('k', entry({ id: 1 }));

    expect(store.get<{ id: number }>('k')?.value).toEqual({ id: 1 });
    expect(store.has('k')).toBe(true);
    expect(store.size).toBe(1);
  });

  it('returns undefined for unknown keys', () => {
    const store = new MemoryStore({ sweepIntervalMs: 0 });
    expect(store.get('missing')).toBeUndefined();
    expect(store.has('missing')).toBe(false);
  });

  it('expires entries lazily on read', () => {
    const clock = new ManualClock();
    const store = new MemoryStore({ clock, sweepIntervalMs: 0 });

    store.set('k', entry('v', { expiresAt: clock.now() + 1000 }));
    expect(store.get('k')?.value).toBe('v');

    clock.advance(1001);
    expect(store.get('k')).toBeUndefined();
    expect(store.size).toBe(0);
  });

  it('treats expiresAt: 0 as never expiring', () => {
    const clock = new ManualClock();
    const store = new MemoryStore({ clock, sweepIntervalMs: 0 });

    store.set('k', entry('v', { expiresAt: 0 }));
    clock.advance(10_000_000);
    expect(store.get('k')?.value).toBe('v');
  });

  it('evicts by LRU at capacity', () => {
    const store = new MemoryStore({ max: 2, sweepIntervalMs: 0 });
    store.set('a', entry(1));
    store.set('b', entry(2));
    store.get('a');
    store.set('c', entry(3));

    expect(store.get('a')).toBeDefined();
    expect(store.get('b')).toBeUndefined();
  });

  it('proactively sweeps expired entries so memory is reclaimed', () => {
    const clock = new ManualClock();
    const store = new MemoryStore({ clock, sweepIntervalMs: 0 });

    store.set('a', entry(1, { expiresAt: clock.now() + 100 }));
    store.set('b', entry(2, { expiresAt: clock.now() + 100 }));
    store.set('c', entry(3, { expiresAt: 0 }));

    clock.advance(200);
    expect(store.sweepExpired()).toBe(2);
    expect(store.size).toBe(1);
  });

  describe('tags', () => {
    it('drops every entry carrying a tag', () => {
      const store = new MemoryStore({ sweepIntervalMs: 0 });
      store.set('a', entry(1, { tags: ['users'] }));
      store.set('b', entry(2, { tags: ['users', 'admins'] }));
      store.set('c', entry(3, { tags: ['posts'] }));

      expect(store.dropTag('users')).toBe(2);
      expect(store.get('a')).toBeUndefined();
      expect(store.get('b')).toBeUndefined();
      expect(store.get('c')).toBeDefined();
    });

    it('unlinks tags when an entry is replaced', () => {
      const store = new MemoryStore({ sweepIntervalMs: 0 });
      store.set('a', entry(1, { tags: ['old'] }));
      store.set('a', entry(2, { tags: ['new'] }));

      expect(store.dropTag('old')).toBe(0);
      expect(store.get('a')?.value).toBe(2);
      expect(store.dropTag('new')).toBe(1);
    });

    it('unlinks tags when an entry is evicted, so the index cannot leak', () => {
      const store = new MemoryStore({ max: 1, sweepIntervalMs: 0 });
      store.set('a', entry(1, { tags: ['t'] }));
      store.set('b', entry(2, { tags: ['t'] }));

      expect(store.stats().tags).toBe(1);
      expect(store.dropTag('t')).toBe(1);
      expect(store.stats().tags).toBe(0);
    });

    it('reports zero for an unknown tag', () => {
      expect(new MemoryStore({ sweepIntervalMs: 0 }).dropTag('nope')).toBe(0);
    });
  });

  describe('touch', () => {
    it('extends both the hard expiry and the fresh window', () => {
      const clock = new ManualClock();
      const store = new MemoryStore({ clock, sweepIntervalMs: 0 });

      store.set('k', entry('v', { freshUntil: clock.now() + 100, expiresAt: clock.now() + 100 }));
      clock.advance(50);

      expect(store.touch('k', 5000)).toBe(true);
      clock.advance(1000);

      const stored = store.get('k');
      expect(stored?.value).toBe('v');
      expect(stored?.freshUntil).toBeGreaterThan(clock.now());
    });

    it('will not resurrect an expired entry', () => {
      const clock = new ManualClock();
      const store = new MemoryStore({ clock, sweepIntervalMs: 0 });

      store.set('k', entry('v', { expiresAt: clock.now() + 10 }));
      clock.advance(20);

      expect(store.touch('k', 5000)).toBe(false);
    });
  });

  describe('dropPrefix', () => {
    it('removes only the matching partition', () => {
      const store = new MemoryStore({ sweepIntervalMs: 0 });
      store.set('tenant-a:user:1', entry(1));
      store.set('tenant-a:user:2', entry(2));
      store.set('tenant-b:user:1', entry(3));

      expect(store.dropPrefix('tenant-a:')).toBe(2);
      expect(store.get('tenant-b:user:1')).toBeDefined();
    });

    it('clears everything for an empty prefix', () => {
      const store = new MemoryStore({ sweepIntervalMs: 0 });
      store.set('a', entry(1));
      store.set('b', entry(2));

      expect(store.dropPrefix('')).toBe(2);
      expect(store.size).toBe(0);
    });
  });

  describe('clone mode', () => {
    it('shares references by default, which is fast but mutable', () => {
      const store = new MemoryStore({ sweepIntervalMs: 0 });
      const value = { count: 1 };
      store.set('k', entry(value));

      const read = store.get<{ count: number }>('k');
      read!.value.count = 99;

      expect(store.get<{ count: number }>('k')?.value.count).toBe(99);
    });

    it('isolates callers when clone is enabled', () => {
      const store = new MemoryStore({ clone: true, sweepIntervalMs: 0 });
      store.set('k', entry({ count: 1 }));

      const read = store.get<{ count: number }>('k');
      read!.value.count = 99;

      expect(store.get<{ count: number }>('k')?.value.count).toBe(1);
    });

    it('isolates the value passed to set from later external mutation', () => {
      const store = new MemoryStore({ clone: true, sweepIntervalMs: 0 });
      const value = { count: 1 };
      store.set('k', entry(value));
      value.count = 42;

      expect(store.get<{ count: number }>('k')?.value.count).toBe(1);
    });
  });

  describe('byte accounting', () => {
    it('tracks approximate size and evicts on the byte budget', () => {
      const store = new MemoryStore({
        max: 0,
        maxBytes: 500,
        sizeOf: () => 200,
        sweepIntervalMs: 0,
      });

      store.set('a', entry('x'));
      store.set('b', entry('y'));
      store.set('c', entry('z'));

      expect(store.size).toBeLessThan(3);
      expect(store.bytes).toBeLessThanOrEqual(500 + 96 * 2);
    });

    it('reports zero bytes when accounting is disabled', () => {
      const store = new MemoryStore({ sweepIntervalMs: 0 });
      store.set('a', entry('x'));
      expect(store.bytes).toBe(0);
    });
  });

  it('exposes statistics for diagnostics', () => {
    const store = new MemoryStore({ max: 1, sweepIntervalMs: 0 });
    store.set('a', entry(1));
    store.set('b', entry(2));

    const stats = store.stats();
    expect(stats.entries).toBe(1);
    expect(stats.evictions).toBe(1);
  });

  it('clears everything including the tag index', () => {
    const store = new MemoryStore({ sweepIntervalMs: 0 });
    store.set('a', entry(1, { tags: ['t'] }));
    store.clear();

    expect(store.size).toBe(0);
    expect(store.stats().tags).toBe(0);
  });
});
