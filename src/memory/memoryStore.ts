import { estimateSize } from '../serialization/envelope.js';
import type { CacheEntry, SyncCacheStore } from '../types/interfaces.js';
import { LruMap } from '../utils/lru.js';
import { type Clock, systemClock } from '../utils/time.js';

export interface MemoryStoreOptions {
  readonly name?: string;
  /** Maximum entries. `0` disables the count limit. Defaults to `10_000`. */
  readonly max?: number;
  /** Approximate byte ceiling. `0` (default) disables size accounting. */
  readonly maxBytes?: number;
  /** Deep-clone values on read and write. Off by default; see below. */
  readonly clone?: boolean;
  /** Custom size estimator. Only used when `maxBytes > 0`. */
  readonly sizeOf?: (value: unknown) => number;
  /**
   * Background sweep interval for expired entries. `0` disables it, leaving
   * expiry purely lazy. Defaults to `30s`.
   */
  readonly sweepIntervalMs?: number;
  readonly clock?: Clock;
}

export interface MemoryStoreStats {
  readonly entries: number;
  readonly bytes: number;
  readonly evictions: number;
  readonly expirations: number;
  readonly tags: number;
}

/**
 * The L1 tier: a process-local, LRU-bounded, TTL-aware map.
 *
 * Three properties make this worth having in front of Redis:
 *
 * 1. **It removes the network entirely.** A same-VPC Redis GET is ~0.3–1ms;
 *    this is tens of nanoseconds. For a key read on every request, that is the
 *    difference between a millisecond of p99 and none.
 * 2. **It absorbs hot keys.** A single popular key can saturate one Redis shard
 *    no matter how many nodes you add, because it lives on exactly one slot.
 *    L1 turns that into zero remote traffic.
 * 3. **It stores decoded values.** No deserialization on a hit — which is often
 *    a larger cost than the network round-trip for big objects.
 *
 * The price is coherence: every process holds an independent copy, so a write on
 * one instance must be broadcast to the rest. That is what the pub/sub layer
 * exists for, and why the L1 TTL should be short — it bounds the damage if a
 * broadcast is ever missed.
 *
 * Synchronous by design. Wrapping a `Map.get` in a promise would add a microtask
 * to the hottest path in the library for no benefit.
 */
export class MemoryStore implements SyncCacheStore {
  readonly name: string;
  private readonly entries: LruMap<string, CacheEntry<unknown>>;
  /** tag → storage keys. Enables O(members) local tag invalidation. */
  private readonly tagIndex = new Map<string, Set<string>>();
  private readonly clock: Clock;
  private readonly shouldClone: boolean;
  private readonly sweepTimer: NodeJS.Timeout | undefined;

  private evictions = 0;
  private expirations = 0;

  constructor(options: MemoryStoreOptions = {}) {
    this.name = options.name ?? 'memory';
    this.clock = options.clock ?? systemClock;
    this.shouldClone = options.clone ?? false;

    const maxBytes = options.maxBytes ?? 0;
    const sizeOf = options.sizeOf;

    this.entries = new LruMap<string, CacheEntry<unknown>>({
      maxEntries: options.max ?? 10_000,
      maxBytes,
      ...(maxBytes > 0
        ? { sizeOf: (entry: CacheEntry<unknown>) => (sizeOf ?? estimateSize)(entry.value) + 96 }
        : {}),
      onEvict: (key, entry, reason) => {
        // Tag links must be dropped whatever the cause, or the index leaks keys
        // that no longer exist and tag invalidation walks phantom members.
        this.unindexTags(key, entry.tags);
        if (reason === 'capacity' || reason === 'size') this.evictions += 1;
      },
    });

    const sweepInterval = options.sweepIntervalMs ?? 30_000;
    if (sweepInterval > 0) {
      this.sweepTimer = setInterval(() => this.sweepExpired(), sweepInterval);
      // Never keep the process alive for a cache sweep.
      this.sweepTimer.unref?.();
    }
  }

  get size(): number {
    return this.entries.size;
  }

  get bytes(): number {
    return this.entries.bytes;
  }

  /**
   * Reads an entry, removing it if hard-expired.
   *
   * Freshness (the `freshUntil` stale-while-revalidate window) is deliberately
   * *not* evaluated here — that is a policy decision belonging to the cache
   * orchestrator, which knows whether background refresh is enabled.
   */
  get<T>(storageKey: string): CacheEntry<T> | undefined {
    const entry = this.entries.get(storageKey);
    if (entry === undefined) return undefined;

    if (this.isExpired(entry)) {
      this.entries.delete(storageKey);
      this.expirations += 1;
      return undefined;
    }

    return (this.shouldClone ? this.cloneEntry(entry) : entry) as CacheEntry<T>;
  }

  set<T>(storageKey: string, entry: CacheEntry<T>): void {
    const stored = (this.shouldClone ? this.cloneEntry(entry) : entry) as CacheEntry<unknown>;
    // `LruMap.set` fires `onEvict('replace')` for any prior entry, which unlinks
    // its old tags before the new ones are indexed below.
    this.entries.set(storageKey, stored);
    this.indexTags(storageKey, entry.tags);
  }

  delete(storageKey: string): boolean {
    return this.entries.delete(storageKey);
  }

  has(storageKey: string): boolean {
    const entry = this.entries.peek(storageKey);
    if (entry === undefined) return false;
    if (this.isExpired(entry)) {
      this.entries.delete(storageKey);
      this.expirations += 1;
      return false;
    }
    return true;
  }

  /**
   * Rewrites the expiry of an existing entry.
   * Extends both the hard expiry and the fresh window by the same amount, so a
   * touched entry is genuinely fresh rather than immediately stale.
   */
  touch(storageKey: string, ttlMs: number): boolean {
    const entry = this.entries.peek(storageKey);
    if (entry === undefined || this.isExpired(entry)) return false;

    const now = this.clock.now();
    const expiresAt = ttlMs > 0 ? now + ttlMs : 0;
    this.entries.set(storageKey, { ...entry, freshUntil: expiresAt, expiresAt });
    return true;
  }

  clear(): void {
    this.entries.clear();
    this.tagIndex.clear();
  }

  /** Removes every entry carrying `tag`. Returns the number removed. */
  dropTag(tag: string): number {
    const members = this.tagIndex.get(tag);
    if (members === undefined) return 0;

    // Snapshot first: `delete` mutates the same Set through `onEvict`.
    const keys = [...members];
    let removed = 0;
    for (const key of keys) {
      if (this.entries.delete(key)) removed += 1;
    }
    this.tagIndex.delete(tag);
    return removed;
  }

  /** Removes every entry whose storage key starts with `prefix`. */
  dropPrefix(prefix: string): number {
    if (prefix === '') {
      const removed = this.entries.size;
      this.clear();
      return removed;
    }

    const matching = [...this.entries.keys()].filter((key) => key.startsWith(prefix));
    for (const key of matching) this.entries.delete(key);
    return matching.length;
  }

  stats(): MemoryStoreStats {
    return {
      entries: this.entries.size,
      bytes: this.entries.bytes,
      evictions: this.evictions,
      expirations: this.expirations,
      tags: this.tagIndex.size,
    };
  }

  /** Stops the sweep timer. Safe to call more than once. */
  close(): void {
    if (this.sweepTimer) clearInterval(this.sweepTimer);
    this.clear();
  }

  /** Proactively drops expired entries so memory is reclaimed without a read. */
  sweepExpired(): number {
    const now = this.clock.now();
    const expired: string[] = [];

    for (const [key, entry] of this.entries) {
      if (entry.expiresAt > 0 && entry.expiresAt <= now) expired.push(key);
    }

    for (const key of expired) this.entries.delete(key);
    this.expirations += expired.length;
    return expired.length;
  }

  private isExpired(entry: CacheEntry<unknown>): boolean {
    return entry.expiresAt > 0 && entry.expiresAt <= this.clock.now();
  }

  private indexTags(storageKey: string, tags: readonly string[] | undefined): void {
    if (!tags || tags.length === 0) return;
    for (const tag of tags) {
      let members = this.tagIndex.get(tag);
      if (members === undefined) {
        members = new Set<string>();
        this.tagIndex.set(tag, members);
      }
      members.add(storageKey);
    }
  }

  private unindexTags(storageKey: string, tags: readonly string[] | undefined): void {
    if (!tags || tags.length === 0) return;
    for (const tag of tags) {
      const members = this.tagIndex.get(tag);
      if (members === undefined) continue;
      members.delete(storageKey);
      if (members.size === 0) this.tagIndex.delete(tag);
    }
  }

  private cloneEntry<T>(entry: CacheEntry<T>): CacheEntry<T> {
    return { ...entry, value: structuredClone(entry.value) };
  }
}
