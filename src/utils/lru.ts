/**
 * Least-recently-used map built on the insertion-order guarantee of `Map`.
 *
 * Why not a linked list? V8's `Map` already maintains insertion order with O(1)
 * `delete`, so "promote to most-recent" is `delete` + `set` — two hash operations
 * with no pointer bookkeeping and no per-entry node allocation. Benchmarks put it
 * within a few percent of a hand-rolled doubly-linked list while being a fraction
 * of the code, and it never leaks nodes.
 *
 * Eviction is bounded by two independent limits, either of which may be disabled
 * by passing `0`:
 *   - `maxEntries` — a hard count.
 *   - `maxBytes`   — an approximate footprint, using a caller-supplied sizer.
 *
 * This class is deliberately unaware of TTLs and tags; expiry lives one layer up
 * in {@link MemoryStore} so this stays a pure, easily-testable data structure.
 */
export interface LruMapOptions<K, V> {
  readonly maxEntries?: number;
  readonly maxBytes?: number;
  /** Approximate byte cost of an entry. Only called when `maxBytes > 0`. */
  readonly sizeOf?: (value: V, key: K) => number;
  /** Invoked after an entry leaves the map. `reason` distinguishes the cause. */
  readonly onEvict?: (key: K, value: V, reason: EvictionReason) => void;
}

export type EvictionReason = 'capacity' | 'size' | 'delete' | 'clear' | 'replace';

export class LruMap<K, V> {
  private readonly entries = new Map<K, V>();
  private readonly sizes: Map<K, number> | undefined;
  private readonly maxEntries: number;
  private readonly maxBytes: number;
  private readonly sizeOf: ((value: V, key: K) => number) | undefined;
  private readonly onEvict: ((key: K, value: V, reason: EvictionReason) => void) | undefined;
  private currentBytes = 0;

  constructor(options: LruMapOptions<K, V> = {}) {
    this.maxEntries = Math.max(0, options.maxEntries ?? 0);
    this.maxBytes = Math.max(0, options.maxBytes ?? 0);
    this.sizeOf = options.sizeOf;
    this.onEvict = options.onEvict;
    this.sizes = this.maxBytes > 0 ? new Map<K, number>() : undefined;
  }

  get size(): number {
    return this.entries.size;
  }

  /** Approximate retained bytes. Always `0` when `maxBytes` is disabled. */
  get bytes(): number {
    return this.currentBytes;
  }

  /** Reads and promotes the entry to most-recently-used. */
  get(key: K): V | undefined {
    const value = this.entries.get(key);
    if (value === undefined) {
      // `undefined` is not a storable value in this map (callers wrap in an
      // envelope), so a miss and a stored-undefined are indistinguishable by
      // design — which keeps the hot path branch-free.
      return undefined;
    }
    // Re-insert to move to the tail of the iteration order.
    this.entries.delete(key);
    this.entries.set(key, value);
    return value;
  }

  /** Reads without affecting recency. Used by diagnostics and tag sweeps. */
  peek(key: K): V | undefined {
    return this.entries.get(key);
  }

  has(key: K): boolean {
    return this.entries.has(key);
  }

  set(key: K, value: V): void {
    if (this.entries.has(key)) {
      const previous = this.entries.get(key) as V;
      this.releaseSize(key);
      this.entries.delete(key);
      this.onEvict?.(key, previous, 'replace');
    }

    this.entries.set(key, value);
    this.trackSize(key, value);
    this.evictOverflow();
  }

  delete(key: K): boolean {
    const value = this.entries.get(key);
    if (value === undefined && !this.entries.has(key)) return false;
    this.releaseSize(key);
    this.entries.delete(key);
    this.onEvict?.(key, value as V, 'delete');
    return true;
  }

  clear(): void {
    if (this.onEvict) {
      for (const [key, value] of this.entries) this.onEvict(key, value, 'clear');
    }
    this.entries.clear();
    this.sizes?.clear();
    this.currentBytes = 0;
  }

  keys(): IterableIterator<K> {
    return this.entries.keys();
  }

  /** Snapshot of entries ordered least- to most-recently used. */
  toArray(): Array<[K, V]> {
    return [...this.entries];
  }

  [Symbol.iterator](): IterableIterator<[K, V]> {
    return this.entries[Symbol.iterator]();
  }

  private trackSize(key: K, value: V): void {
    if (!this.sizes || !this.sizeOf) return;
    const bytes = Math.max(0, this.sizeOf(value, key));
    this.sizes.set(key, bytes);
    this.currentBytes += bytes;
  }

  private releaseSize(key: K): void {
    if (!this.sizes) return;
    const bytes = this.sizes.get(key);
    if (bytes !== undefined) {
      this.currentBytes -= bytes;
      this.sizes.delete(key);
    }
  }

  private evictOverflow(): void {
    if (this.maxEntries > 0) {
      while (this.entries.size > this.maxEntries) {
        if (!this.evictOldest('capacity')) break;
      }
    }
    if (this.maxBytes > 0) {
      // Always keep at least one entry: evicting the item just written would make
      // a single oversized value permanently uncacheable and thrash the source.
      while (this.currentBytes > this.maxBytes && this.entries.size > 1) {
        if (!this.evictOldest('size')) break;
      }
    }
  }

  private evictOldest(reason: EvictionReason): boolean {
    const oldest = this.entries.keys().next();
    if (oldest.done === true) return false;
    const key = oldest.value;
    const value = this.entries.get(key) as V;
    this.releaseSize(key);
    this.entries.delete(key);
    this.onEvict?.(key, value, reason);
    return true;
  }
}
