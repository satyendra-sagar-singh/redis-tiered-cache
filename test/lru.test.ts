import { describe, expect, it, vi } from 'vitest';
import { LruMap } from '../src/utils/lru.js';

describe('LruMap', () => {
  it('stores and retrieves values', () => {
    const map = new LruMap<string, number>({ maxEntries: 10 });
    map.set('a', 1);
    expect(map.get('a')).toBe(1);
    expect(map.size).toBe(1);
  });

  it('evicts the least recently used entry at capacity', () => {
    const map = new LruMap<string, number>({ maxEntries: 2 });
    map.set('a', 1);
    map.set('b', 2);
    map.set('c', 3);

    expect(map.get('a')).toBeUndefined();
    expect(map.get('b')).toBe(2);
    expect(map.get('c')).toBe(3);
  });

  it('promotes on read, so a hot key survives eviction', () => {
    const map = new LruMap<string, number>({ maxEntries: 2 });
    map.set('a', 1);
    map.set('b', 2);
    map.get('a'); // 'a' is now most-recent, 'b' is the eviction candidate
    map.set('c', 3);

    expect(map.get('a')).toBe(1);
    expect(map.get('b')).toBeUndefined();
  });

  it('peek does not affect recency', () => {
    const map = new LruMap<string, number>({ maxEntries: 2 });
    map.set('a', 1);
    map.set('b', 2);
    map.peek('a');
    map.set('c', 3);

    expect(map.peek('a')).toBeUndefined();
  });

  it('reports the eviction reason', () => {
    const onEvict = vi.fn();
    const map = new LruMap<string, number>({ maxEntries: 1, onEvict });

    map.set('a', 1);
    map.set('b', 2);
    expect(onEvict).toHaveBeenCalledWith('a', 1, 'capacity');

    map.delete('b');
    expect(onEvict).toHaveBeenCalledWith('b', 2, 'delete');
  });

  it('signals replacement so callers can unlink stale secondary indexes', () => {
    const onEvict = vi.fn();
    const map = new LruMap<string, number>({ maxEntries: 10, onEvict });

    map.set('a', 1);
    map.set('a', 2);

    expect(onEvict).toHaveBeenCalledWith('a', 1, 'replace');
    expect(map.size).toBe(1);
  });

  it('evicts by byte budget when a sizer is supplied', () => {
    const map = new LruMap<string, string>({
      maxBytes: 100,
      sizeOf: (value) => value.length,
    });

    map.set('a', 'x'.repeat(60));
    map.set('b', 'y'.repeat(60));

    expect(map.get('a')).toBeUndefined();
    expect(map.get('b')).toBeDefined();
    expect(map.bytes).toBe(60);
  });

  it('keeps a single oversized entry rather than making it uncacheable', () => {
    const map = new LruMap<string, string>({ maxBytes: 10, sizeOf: (value) => value.length });
    map.set('big', 'x'.repeat(500));
    expect(map.get('big')).toBeDefined();
  });

  it('releases byte accounting on delete and clear', () => {
    const map = new LruMap<string, string>({ maxBytes: 1000, sizeOf: (value) => value.length });
    map.set('a', 'x'.repeat(50));
    expect(map.bytes).toBe(50);

    map.delete('a');
    expect(map.bytes).toBe(0);

    map.set('b', 'y'.repeat(30));
    map.clear();
    expect(map.bytes).toBe(0);
    expect(map.size).toBe(0);
  });

  it('treats maxEntries: 0 as unbounded', () => {
    const map = new LruMap<number, number>({ maxEntries: 0 });
    for (let index = 0; index < 1000; index += 1) map.set(index, index);
    expect(map.size).toBe(1000);
  });

  it('iterates least- to most-recently used', () => {
    const map = new LruMap<string, number>({ maxEntries: 5 });
    map.set('a', 1);
    map.set('b', 2);
    map.get('a');

    expect(map.toArray().map(([key]) => key)).toEqual(['b', 'a']);
  });
});
