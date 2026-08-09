import { CacheClosedError, LockTimeoutError, toCacheError } from '../errors/index.js';
import type { CacheEventEmitter } from '../events/events.js';
import type { MemoryStore } from '../memory/memoryStore.js';
import type { MetricsCollector } from '../metrics/metrics.js';
import type { PluginHost } from '../plugins/plugin.js';
import type { ClusterRegistry } from '../redis/cluster.js';
import type { ResolvedTimings } from '../types/config.js';
import type {
  BulkSetEntry,
  CacheApi,
  CacheEntry,
  CacheEventMap,
  CacheEventName,
  CacheHealth,
  CachePlugin,
  CacheReadResult,
  CacheStore,
  CacheTier,
  DeleteOptions,
  GetOptions,
  InvalidationMessage,
  InvalidationBus,
  InvalidationType,
  LockProvider,
  MetricsSnapshot,
  SetOptions,
  StoreContext,
  WrapOptions,
} from '../types/interfaces.js';
import { SingleFlight } from '../utils/singleFlight.js';
import { type Clock } from '../utils/time.js';
import { type Duration, jitterTtl, resolveTtl } from '../utils/ttl.js';
import type { KeyBuilder } from '../utils/keys.js';

export interface StaleSettings {
  readonly enabled: boolean;
  readonly staleTtlMs: number;
  /** Probabilistic early-expiration aggressiveness. `0` disables. */
  readonly beta: number;
}

/**
 * Everything {@link Cache} needs, injected.
 *
 * Constructor injection rather than internal construction: it keeps `Cache`
 * testable in isolation (every collaborator can be a fake), keeps the wiring
 * decisions in one place ({@link createCache}), and makes the dependency graph
 * legible from the type alone.
 */
export interface CacheDependencies {
  readonly name: string;
  readonly instanceId: string;
  readonly keys: KeyBuilder;
  readonly memory: MemoryStore | undefined;
  readonly redis: CacheStore | undefined;
  readonly locks: LockProvider;
  readonly bus: InvalidationBus;
  readonly metrics: MetricsCollector;
  readonly events: CacheEventEmitter;
  readonly plugins: PluginHost;
  readonly clusters: ClusterRegistry;
  readonly clock: Clock;
  readonly timings: ResolvedTimings;
  readonly ttlJitter: number;
  readonly failOpen: boolean;
  readonly lockEnabled: boolean;
  readonly stale: StaleSettings;
  /**
   * False for caches produced by `namespace()`, which borrow their parent's
   * connections, L1 and bus and therefore must not tear them down on `close()`.
   */
  readonly ownsResources: boolean;
  /** Builds a namespaced sibling that shares this cache's infrastructure. */
  readonly createChild: (namespace: string, version: string | undefined) => CacheApi;
  /**
   * Resolves once background start-up — pub/sub subscription and plugin
   * initialisation — has finished. Awaited by `connect()` so callers who want
   * a fully-warm cache before serving traffic can have one.
   */
  readonly ready: Promise<void>;
}

/**
 * The cache.
 *
 * This class owns *orchestration only* — deciding which tier to consult, when to
 * take a lock, what to broadcast, which hooks to run. Every mechanism it
 * orchestrates lives behind an interface it does not construct: stores, locks,
 * the bus, the router, plugins. That separation is what keeps a class with this
 * much surface area from becoming the god object such classes usually become.
 *
 * ### Read path
 *
 * ```
 *   L1 memory  →  L2 Redis  →  miss
 *                    │
 *                    └── populate L1 on the way back
 * ```
 *
 * ### Write path
 *
 * ```
 *   Redis  →  L1  →  broadcast invalidation to every other instance
 * ```
 *
 * Redis is written first: it is the shared source of truth, and populating L1
 * for a write that then failed remotely would leave this process serving a value
 * no one else can see.
 */
export class Cache implements CacheApi {
  private readonly deps: CacheDependencies;

  /** Coalesces concurrent loads for the same key inside this process. */
  private readonly loads = new SingleFlight<unknown>();
  /** Tracks background stale-refreshes so only one per key runs at a time. */
  private readonly refreshes = new SingleFlight<unknown>();

  private closed = false;

  constructor(dependencies: CacheDependencies) {
    this.deps = dependencies;
  }

  /* ==================================================================== */
  /*                                 Reads                                 */
  /* ==================================================================== */

  async get<T>(key: string, options: GetOptions = {}): Promise<T | undefined> {
    const result = await this.getWithMeta<T>(key, options);
    return result.value;
  }

  async getWithMeta<T>(key: string, options: GetOptions = {}): Promise<CacheReadResult<T>> {
    this.assertOpen();

    const storageKey = this.deps.keys.build(key);
    const started = process.hrtime.bigint();

    let effectiveOptions = options;
    if (this.deps.plugins.hasBeforeGet) {
      const hook = await this.deps.plugins.runBeforeGet({
        cache: this.deps.name,
        namespace: this.deps.keys.namespace,
        key,
        storageKey,
        operation: 'get',
        options,
      });

      if (hook?.short) {
        // A plugin answered the read outright (feature flag, test double, an
        // upstream tier of its own). Report it as a hit but attribute no tier.
        return { value: hook.short.value as T, hit: true, stale: false };
      }
      if (hook?.options) effectiveOptions = hook.options;
    }

    let result: CacheReadResult<T>;
    try {
      result = await this.readTiers<T>(key, storageKey, effectiveOptions);
    } catch (error) {
      result = await this.handleReadFailure<T>(key, error);
    }

    const durationMs = elapsedMs(started);
    this.recordRead(key, result, durationMs);

    if (this.deps.plugins.hasAfterGet) {
      await this.deps.plugins.runAfterGet({
        cache: this.deps.name,
        namespace: this.deps.keys.namespace,
        key,
        storageKey,
        operation: 'get',
        value: result.value,
        hit: result.hit,
        tier: result.tier,
        durationMs,
      });
    }

    return result;
  }

  async exists(key: string, options: GetOptions = {}): Promise<boolean> {
    this.assertOpen();
    const storageKey = this.deps.keys.build(key);

    if (this.deps.memory && options.skipMemory !== true && this.deps.memory.has(storageKey)) {
      return true;
    }
    if (!this.deps.redis || options.skipRedis === true) return false;

    try {
      return await this.deps.redis.has(storageKey, this.storeContext(options));
    } catch (error) {
      await this.reportError('exists', key, error);
      if (!this.deps.failOpen) throw error;
      return false;
    }
  }

  async getMany<T>(keys: readonly string[], options: GetOptions = {}): Promise<Map<string, T>> {
    this.assertOpen();
    const found = new Map<string, T>();
    if (keys.length === 0) return found;

    const started = process.hrtime.bigint();
    const missing: string[] = [];
    const storageKeys = new Map<string, string>();

    for (const key of keys) {
      const storageKey = this.deps.keys.build(key);
      storageKeys.set(key, storageKey);

      if (this.deps.memory && options.skipMemory !== true) {
        const entry = this.deps.memory.get<T>(storageKey);
        if (entry) {
          found.set(key, entry.value);
          this.deps.metrics.increment('hits');
          this.deps.metrics.increment('memoryHits');
          continue;
        }
      }
      missing.push(key);
    }

    if (missing.length > 0 && this.deps.redis && options.skipRedis !== true) {
      try {
        const remoteKeys = missing.map((key) => storageKeys.get(key) as string);
        const entries = await this.deps.redis.getMany<T>(remoteKeys, this.storeContext(options));

        for (const key of missing) {
          const storageKey = storageKeys.get(key) as string;
          const entry = entries.get(storageKey);
          if (!entry) continue;

          found.set(key, entry.value);
          this.populateMemory(storageKey, entry);
          this.deps.metrics.increment('hits');
          this.deps.metrics.increment('redisHits');
        }
      } catch (error) {
        await this.reportError('getMany', undefined, error);
        if (!this.deps.failOpen) throw error;
      }
    }

    this.deps.metrics.increment('misses', keys.length - found.size);
    this.deps.metrics.recordGet(elapsedMs(started));
    return found;
  }

  /* ==================================================================== */
  /*                                Writes                                 */
  /* ==================================================================== */

  async set<T>(key: string, value: T, options: SetOptions = {}): Promise<void> {
    this.assertOpen();

    const storageKey = this.deps.keys.build(key);
    const started = process.hrtime.bigint();

    let effectiveValue = value;
    let ttlMs = this.resolveWriteTtl(options.ttl);
    let tags = options.tags ?? [];

    if (this.deps.plugins.hasBeforeSet) {
      const hook = await this.deps.plugins.runBeforeSet({
        cache: this.deps.name,
        namespace: this.deps.keys.namespace,
        key,
        storageKey,
        operation: 'set',
        value,
        ttlMs,
        tags,
      });

      if (hook?.skip === true) return;
      if (hook?.value !== undefined) effectiveValue = hook.value as T;
      if (hook?.ttlMs !== undefined) ttlMs = hook.ttlMs;
      if (hook?.tags !== undefined) tags = hook.tags;
    }

    const entry = this.buildEntry(effectiveValue, ttlMs, tags, options);

    try {
      if (this.deps.redis && options.skipRedis !== true) {
        await this.deps.redis.set(storageKey, entry, this.storeContext(options));
      }
      if (options.skipMemory !== true) this.populateMemory(storageKey, entry, options.memoryTtl);
      if (options.silent !== true) await this.broadcast('set', [storageKey]);
    } catch (error) {
      await this.reportError('set', key, error);
      if (!this.deps.failOpen) throw error;
      return;
    }

    const durationMs = elapsedMs(started);
    this.deps.metrics.increment('sets');
    this.deps.metrics.recordSet(durationMs);
    this.deps.events.emitLazy('set', () => [{ key, ttlMs, tags, durationMs }]);

    if (this.deps.plugins.hasAfterSet) {
      await this.deps.plugins.runAfterSet({
        cache: this.deps.name,
        namespace: this.deps.keys.namespace,
        key,
        storageKey,
        operation: 'set',
        value: effectiveValue,
        ttlMs,
        durationMs,
      });
    }
  }

  async setMany<T>(entries: readonly BulkSetEntry<T>[], options: SetOptions = {}): Promise<void> {
    this.assertOpen();
    if (entries.length === 0) return;

    const started = process.hrtime.bigint();
    const encoded = new Map<string, CacheEntry<T>>();

    for (const item of entries) {
      const storageKey = this.deps.keys.build(item.key);
      const ttlMs = this.resolveWriteTtl(item.ttl ?? options.ttl);
      encoded.set(
        storageKey,
        this.buildEntry(item.value, ttlMs, item.tags ?? options.tags ?? [], options),
      );
    }

    try {
      if (this.deps.redis && options.skipRedis !== true) {
        await this.deps.redis.setMany(encoded, this.storeContext(options));
      }
      if (options.skipMemory !== true) {
        for (const [storageKey, entry] of encoded) {
          this.populateMemory(storageKey, entry, options.memoryTtl);
        }
      }
      if (options.silent !== true) await this.broadcast('set', [...encoded.keys()]);
    } catch (error) {
      await this.reportError('setMany', undefined, error);
      if (!this.deps.failOpen) throw error;
      return;
    }

    this.deps.metrics.increment('sets', entries.length);
    this.deps.metrics.recordSet(elapsedMs(started));
  }

  /* ==================================================================== */
  /*                             Read-through                              */
  /* ==================================================================== */

  /**
   * Read-through with layered stampede protection.
   *
   * The protocol, in order:
   *
   * 1. **Cache lookup.** A fresh hit returns immediately.
   * 2. **Stale hit** (past `freshUntil`, before `expiresAt`) returns the stale
   *    value *now* and refreshes in the background. The request that would have
   *    paid the reload latency pays none.
   * 3. **In-process coalescing.** Concurrent callers in this process for the
   *    same key attach to a single execution — no lock, no extra round trip.
   * 4. **Distributed lock.** The single winner across the fleet re-checks Redis
   *    (someone may have populated it while we waited), then runs the loader.
   * 5. **Losers** re-read Redis once the lock frees. If the value is still
   *    absent — the holder crashed, or the lock timed out — behaviour is set by
   *    `onLockTimeout`: run the loader anyway (default, favours availability) or
   *    throw.
   *
   * Layers 3 and 4 are separate on purpose and ordered this way: coalescing
   * locally first means one Redis lock attempt per *process* rather than per
   * *request*, which is the difference between a lock under contention from ten
   * nodes and one under contention from ten thousand requests.
   */
  async wrap<T>(key: string, loader: () => Promise<T>, options: WrapOptions<T> = {}): Promise<T> {
    this.assertOpen();
    const storageKey = this.deps.keys.build(key);

    if (options.forceRefresh !== true) {
      const cached = await this.getWithMeta<T>(key, options);

      if (cached.hit) {
        if (!cached.stale && !this.shouldExpireEarly(cached.entry)) {
          return cached.value as T;
        }

        if (this.deps.stale.enabled) {
          this.deps.metrics.increment('staleServed');
          this.deps.events.emitLazy('refresh', () => [{ key, reason: 'stale' as const }]);
          this.scheduleBackgroundRefresh(key, storageKey, loader, options);
          return cached.value as T;
        }
        // Stale-serving disabled: fall through and reload synchronously.
      }
    }

    return this.loads.run(
      storageKey,
      () => this.loadThroughLock(key, storageKey, loader, options),
      () => this.deps.metrics.increment('coalesced'),
    ) as Promise<T>;
  }

  private async loadThroughLock<T>(
    key: string,
    storageKey: string,
    loader: () => Promise<T>,
    options: WrapOptions<T>,
  ): Promise<T> {
    if (!this.deps.lockEnabled) return this.runLoader(key, loader, options);

    const lock = await this.deps.locks.acquire(storageKey, {
      ttl: this.deps.timings.lockTtlMs,
      timeout: options.lockTimeout ?? this.deps.timings.lockTimeoutMs,
      retryDelay: this.deps.timings.lockRetryDelayMs,
      autoExtend: true,
      ...(options.signal !== undefined && { signal: options.signal }),
    });

    if (lock) {
      this.deps.metrics.increment('locksAcquired');
      this.deps.metrics.recordLockWait(lock.waitedMs);
      this.deps.events.emitLazy('lock', () => [
        { key, token: lock.token, waitedMs: lock.waitedMs },
      ]);

      try {
        // Re-check before loading: between our miss and winning the lock, the
        // previous holder may have populated the key. Skipping L1 because our
        // own L1 is what missed a moment ago.
        //
        // `forceRefresh` must skip this — the caller explicitly asked to bypass
        // any cached value, and honouring a re-check hit here would silently
        // turn a forced reload back into a cache read.
        if (options.forceRefresh !== true) {
          const recheck = await this.readRemote<T>(storageKey, options);
          if (recheck && !this.isStale(recheck)) return recheck.value;
        }

        return await this.runLoader(key, loader, options);
      } finally {
        const heldMs = Date.now() - lock.acquiredAt;
        await lock.release();
        this.deps.events.emitLazy('unlock', () => [{ key, token: lock.token, heldMs }]);
      }
    }

    // Lost the race and timed out waiting. The holder has most likely finished.
    this.deps.metrics.increment('lockTimeouts');
    this.deps.events.emitLazy('lock-timeout', () => [
      { key, waitedMs: this.deps.timings.lockTimeoutMs },
    ]);

    if (options.forceRefresh !== true) {
      const populated = await this.readRemote<T>(storageKey, options);
      if (populated) {
        this.populateMemory(storageKey, populated);
        return populated.value;
      }
    }

    if (options.onLockTimeout === 'throw') {
      throw new LockTimeoutError(`Timed out waiting for another instance to populate "${key}"`, {
        context: { key, operation: 'wrap' },
      });
    }

    return this.runLoader(key, loader, options);
  }

  /** Executes the loader and writes the result through. */
  private async runLoader<T>(
    key: string,
    loader: () => Promise<T>,
    options: WrapOptions<T>,
  ): Promise<T> {
    const started = process.hrtime.bigint();
    let value: T;

    try {
      value = await loader();
    } catch (error) {
      await this.reportError('wrap.loader', key, error);
      throw error;
    }

    const durationMs = elapsedMs(started);
    this.deps.metrics.increment('dbHits');
    this.deps.metrics.recordLoader(durationMs);

    // `shouldCache` exists because "no result" is often not worth caching — an
    // empty list from a search is cheap to recompute and expensive to serve
    // wrongly. Negative caching remains available by returning `true`.
    if (options.shouldCache === undefined || options.shouldCache(value)) {
      await this.set(key, value, options);
    }

    return value;
  }

  /**
   * Refreshes a stale entry without blocking the caller.
   *
   * Deliberately fire-and-forget, but coalesced per key so a burst of stale hits
   * produces exactly one refresh. Failures are swallowed: the caller has already
   * been served, and the stale value stays valid until its hard expiry.
   */
  private scheduleBackgroundRefresh<T>(
    key: string,
    storageKey: string,
    loader: () => Promise<T>,
    options: WrapOptions<T>,
  ): void {
    if (this.refreshes.has(storageKey)) return;

    void this.refreshes
      .run(storageKey, async () => {
        this.deps.metrics.increment('backgroundRefreshes');
        return this.loadThroughLock(key, storageKey, loader, options);
      })
      .catch(() => undefined);
  }

  /* ==================================================================== */
  /*                             Invalidation                              */
  /* ==================================================================== */

  async delete(key: string, options: DeleteOptions = {}): Promise<boolean> {
    return (await this.deleteMany([key], options)) > 0;
  }

  async deleteMany(keys: readonly string[], options: DeleteOptions = {}): Promise<number> {
    this.assertOpen();
    if (keys.length === 0) return 0;

    const started = process.hrtime.bigint();
    const storageKeys = keys.map((key) => this.deps.keys.build(key));

    if (this.deps.plugins.hasDeleteHooks) {
      await this.deps.plugins.runBeforeDelete({
        cache: this.deps.name,
        namespace: this.deps.keys.namespace,
        key: keys[0] as string,
        storageKey: storageKeys[0] as string,
        operation: 'delete',
        keys: storageKeys,
      });
    }

    let deleted = 0;
    try {
      if (this.deps.redis) {
        deleted = await this.deps.redis.delete(storageKeys, this.storeContext(options));
      }
      if (this.deps.memory) {
        for (const storageKey of storageKeys) {
          if (this.deps.memory.delete(storageKey) && !this.deps.redis) deleted += 1;
        }
      }
      if (options.silent !== true) await this.broadcast('delete', storageKeys);
    } catch (error) {
      await this.reportError('delete', keys[0], error);
      if (!this.deps.failOpen) throw error;
    }

    const durationMs = elapsedMs(started);
    this.deps.metrics.increment('deletes', keys.length);
    this.deps.events.emitLazy('delete', () => [{ keys, deleted }]);

    if (this.deps.plugins.hasDeleteHooks) {
      await this.deps.plugins.runAfterDelete({
        cache: this.deps.name,
        namespace: this.deps.keys.namespace,
        key: keys[0] as string,
        storageKey: storageKeys[0] as string,
        operation: 'delete',
        keys: storageKeys,
        deleted,
        durationMs,
      });
    }

    return deleted;
  }

  async invalidateTag(tag: string, options: DeleteOptions = {}): Promise<number> {
    return this.invalidateTags([tag], options);
  }

  async invalidateTags(tags: readonly string[], options: DeleteOptions = {}): Promise<number> {
    this.assertOpen();
    if (tags.length === 0) return 0;

    let deleted = 0;
    try {
      if (this.deps.redis) {
        for (const tag of tags) {
          deleted += await this.deps.redis.dropTag(tag, this.storeContext(options));
        }
      }
      if (this.deps.memory) {
        for (const tag of tags) {
          const dropped = this.deps.memory.dropTag(tag);
          if (!this.deps.redis) deleted += dropped;
        }
      }
      if (options.silent !== true) await this.broadcast('tag-invalidated', undefined, tags);
    } catch (error) {
      await this.reportError('invalidateTag', tags[0], error);
      if (!this.deps.failOpen) throw error;
    }

    this.deps.events.emitLazy('invalidate', () => [{ keys: [], tags, remote: false }]);
    return deleted;
  }

  async clear(options: DeleteOptions = {}): Promise<void> {
    this.assertOpen();
    let deleted = 0;

    try {
      if (this.deps.redis) deleted = await this.deps.redis.clear(this.storeContext(options));
      if (this.deps.memory) {
        const dropped = this.deps.memory.dropPrefix(this.deps.keys.prefix);
        if (!this.deps.redis) deleted = dropped;
      }
      if (options.silent !== true) await this.broadcast('clear');
    } catch (error) {
      await this.reportError('clear', undefined, error);
      if (!this.deps.failOpen) throw error;
    }

    this.deps.events.emitLazy('clear', () => [{ namespace: this.deps.keys.namespace, deleted }]);
  }

  async touch(key: string, ttl?: Duration, options: DeleteOptions = {}): Promise<boolean> {
    this.assertOpen();

    const storageKey = this.deps.keys.build(key);
    const ttlMs = this.resolveWriteTtl(ttl);
    let touched = false;

    try {
      if (this.deps.redis) {
        touched = await this.deps.redis.touch(storageKey, ttlMs, this.storeContext(options));
      }
      if (this.deps.memory) {
        const local = this.deps.memory.touch(storageKey, this.memoryTtlFor(ttlMs));
        if (!this.deps.redis) touched = local;
      }
      if (touched && options.silent !== true) await this.broadcast('touch', [storageKey]);
    } catch (error) {
      await this.reportError('touch', key, error);
      if (!this.deps.failOpen) throw error;
      return false;
    }

    this.deps.events.emitLazy('touch', () => [{ key, ttlMs }]);
    return touched;
  }

  /* ==================================================================== */
  /*                               Counters                                */
  /* ==================================================================== */

  /**
   * Atomic counter increment.
   *
   * Counters bypass L1 entirely. A counter's whole purpose is a value that
   * multiple processes agree on, and a process-local copy is stale the instant
   * another process increments it. The local entry is therefore *invalidated*
   * rather than updated, so the next read goes to Redis.
   */
  async increment(key: string, delta = 1, options: SetOptions = {}): Promise<number> {
    this.assertOpen();

    const storageKey = this.deps.keys.build(key);
    const ttlMs = this.resolveWriteTtl(options.ttl);

    try {
      let value: number;

      if (this.deps.redis) {
        value = await this.deps.redis.increment(
          storageKey,
          delta,
          ttlMs,
          this.storeContext(options),
        );
        this.deps.memory?.delete(storageKey);
      } else {
        value = this.incrementLocally(storageKey, delta, ttlMs);
      }

      if (options.silent !== true) await this.broadcast('delete', [storageKey]);
      this.deps.metrics.increment('sets');
      return value;
    } catch (error) {
      await this.reportError('increment', key, error);
      throw error;
    }
  }

  async decrement(key: string, delta = 1, options: SetOptions = {}): Promise<number> {
    return this.increment(key, -delta, options);
  }

  /* ==================================================================== */
  /*                              Lifecycle                                */
  /* ==================================================================== */

  use(plugin: CachePlugin): this {
    this.deps.plugins.register(plugin);

    // Registration is synchronous but `onInit` may not be. Surface a failure as
    // an error event rather than an unhandled rejection.
    void (async () => {
      try {
        await plugin.onInit?.(this);
      } catch (error) {
        await this.reportError(`plugin:${plugin.name}:onInit`, undefined, error);
      }
    })();

    return this;
  }

  on<K extends CacheEventName>(event: K, listener: (...args: CacheEventMap[K]) => void): this {
    this.deps.events.on(event, listener);
    return this;
  }

  once<K extends CacheEventName>(event: K, listener: (...args: CacheEventMap[K]) => void): this {
    this.deps.events.once(event, listener);
    return this;
  }

  off<K extends CacheEventName>(event: K, listener: (...args: CacheEventMap[K]) => void): this {
    this.deps.events.off(event, listener);
    return this;
  }

  metrics(): MetricsSnapshot {
    return this.deps.metrics.snapshot();
  }

  async health(): Promise<CacheHealth> {
    const clusters = await Promise.all(
      this.deps.clusters.all.map((connection) => connection.health()),
    );

    return {
      healthy: clusters.length === 0 || clusters.some((cluster) => cluster.status === 'ready'),
      clusters,
      memory: {
        enabled: this.deps.memory !== undefined,
        entries: this.deps.memory?.size ?? 0,
        bytes: this.deps.memory?.bytes ?? 0,
      },
    };
  }

  async connect(): Promise<void> {
    if (!this.deps.ownsResources) return;
    await this.deps.clusters.connectAll();
    await this.deps.ready;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;

    this.loads.clear();
    this.refreshes.clear();

    // A namespaced child borrows its parent's infrastructure; closing it must
    // not take the parent's connections down with it.
    if (!this.deps.ownsResources) return;

    await this.deps.plugins.close();
    await this.deps.bus.close();
    this.deps.memory?.close();
    await this.deps.clusters.closeAll();
  }

  namespace(namespace: string, version?: string): CacheApi {
    return this.deps.createChild(namespace, version);
  }

  /**
   * Applies an invalidation broadcast from another instance.
   *
   * Only L1 is touched: Redis is the shared source of truth and the publisher
   * already mutated it. Re-deleting remotely would multiply every write by the
   * fleet size and, worse, race with a concurrent legitimate write.
   */
  applyInvalidation(message: InvalidationMessage): void {
    this.deps.metrics.increment('invalidationsReceived');
    const memory = this.deps.memory;

    if (memory) {
      switch (message.t) {
        case 'set':
        case 'delete':
        case 'touch':
          for (const storageKey of message.k ?? []) memory.delete(storageKey);
          break;
        case 'tag-invalidated':
          for (const tag of message.g ?? []) memory.dropTag(tag);
          break;
        case 'clear':
          memory.dropPrefix(message.n ?? '');
          break;
      }
    }

    this.deps.events.emitLazy('invalidate', () => [
      { keys: message.k ?? [], tags: message.g ?? [], remote: true },
    ]);
  }

  /* ==================================================================== */
  /*                              Internals                                */
  /* ==================================================================== */

  private async readTiers<T>(
    key: string,
    storageKey: string,
    options: GetOptions,
  ): Promise<CacheReadResult<T>> {
    if (this.deps.memory && options.skipMemory !== true) {
      const entry = this.deps.memory.get<T>(storageKey);
      if (entry) {
        const stale = this.isStale(entry);
        this.deps.events.emitLazy('memory-hit', () => [{ key, stale }]);
        return { value: entry.value, hit: true, tier: 'memory', stale, entry };
      }
    }

    if (this.deps.redis && options.skipRedis !== true) {
      const entry = await this.deps.redis.get<T>(storageKey, this.storeContext(options));
      if (entry) {
        this.populateMemory(storageKey, entry);
        const stale = this.isStale(entry);
        this.deps.events.emitLazy('redis-hit', () => [
          { key, stale, cluster: this.deps.redis?.name ?? 'redis' },
        ]);
        return { value: entry.value, hit: true, tier: 'redis', stale, entry };
      }
    }

    return { value: undefined, hit: false, stale: false };
  }

  /** Reads Redis only. Used by the lock re-check and post-timeout paths. */
  private async readRemote<T>(
    storageKey: string,
    options: GetOptions,
  ): Promise<CacheEntry<T> | undefined> {
    if (!this.deps.redis || options.skipRedis === true) return undefined;
    try {
      return await this.deps.redis.get<T>(storageKey, this.storeContext(options));
    } catch {
      // A failed re-check is not fatal: worst case we run the loader we were
      // about to run anyway.
      return undefined;
    }
  }

  /**
   * Converts a Redis failure into a miss when `failOpen` is set.
   *
   * This is the single most important availability property of the package. A
   * cache that throws when its backing store is unreachable converts a
   * degradation into an outage — every request that touches the cache fails,
   * even though the source of truth is perfectly healthy.
   */
  private async handleReadFailure<T>(key: string, error: unknown): Promise<CacheReadResult<T>> {
    await this.reportError('get', key, error);
    if (!this.deps.failOpen) throw error;
    return { value: undefined, hit: false, stale: false };
  }

  private recordRead<T>(key: string, result: CacheReadResult<T>, durationMs: number): void {
    this.deps.metrics.recordGet(durationMs);

    if (!result.hit) {
      this.deps.metrics.increment('misses');
      this.deps.events.emitLazy('miss', () => [{ key, durationMs }]);
      return;
    }

    this.deps.metrics.increment('hits');
    if (result.tier === 'memory') this.deps.metrics.increment('memoryHits');
    else if (result.tier === 'redis') this.deps.metrics.increment('redisHits');

    this.deps.events.emitLazy('hit', () => [
      { key, tier: result.tier as CacheTier, stale: result.stale, durationMs },
    ]);
  }

  private buildEntry<T>(
    value: T,
    ttlMs: number,
    tags: readonly string[],
    _options: SetOptions,
  ): CacheEntry<T> {
    const now = this.deps.clock.now();
    const staleTtlMs = this.deps.stale.enabled ? this.deps.stale.staleTtlMs : 0;

    return {
      value,
      ...(tags.length > 0 && { tags }),
      createdAt: now,
      freshUntil: ttlMs > 0 ? now + ttlMs : 0,
      expiresAt: ttlMs > 0 ? now + ttlMs + staleTtlMs : 0,
    };
  }

  /**
   * Mirrors an entry into L1 with its own, usually shorter, expiry.
   *
   * The L1 TTL is capped at the remote expiry — never extended past it — so a
   * long-lived L1 copy cannot outlive the value it mirrors.
   */
  private populateMemory<T>(storageKey: string, entry: CacheEntry<T>, memoryTtl?: Duration): void {
    const memory = this.deps.memory;
    if (!memory) return;

    const ttlMs =
      memoryTtl !== undefined
        ? resolveTtl(memoryTtl, this.deps.timings.memoryTtlMs)
        : this.deps.timings.memoryTtlMs;

    if (ttlMs <= 0) {
      memory.set(storageKey, entry);
      return;
    }

    const localExpiry = this.deps.clock.now() + ttlMs;
    memory.set(storageKey, {
      ...entry,
      expiresAt: entry.expiresAt > 0 ? Math.min(entry.expiresAt, localExpiry) : localExpiry,
    });
  }

  private memoryTtlFor(ttlMs: number): number {
    const configured = this.deps.timings.memoryTtlMs;
    if (configured <= 0) return ttlMs;
    return ttlMs > 0 ? Math.min(ttlMs, configured) : configured;
  }

  private isStale(entry: CacheEntry<unknown>): boolean {
    return entry.freshUntil > 0 && entry.freshUntil <= this.deps.clock.now();
  }

  /**
   * Probabilistic early expiration (XFetch).
   *
   * Even with stale-while-revalidate, every instance flips from fresh to stale
   * at the same instant, so the *first* request after that instant on each
   * instance triggers a refresh simultaneously. XFetch instead gives each read a
   * small, rising chance of refreshing early:
   *
   * ```
   *   now − delta · beta · ln(random)  ≥  freshUntil
   * ```
   *
   * `delta` is how long a recompute takes — expensive loaders start hedging
   * sooner, cheap ones barely at all. The mean observed loader latency is used
   * as the estimate; a per-key estimate would be more precise but would mean
   * storing and reading a duration alongside every value.
   */
  private shouldExpireEarly(entry: CacheEntry<unknown> | undefined): boolean {
    const beta = this.deps.stale.beta;
    if (beta <= 0 || !entry || entry.freshUntil <= 0) return false;

    const delta = Math.max(1, this.deps.metrics.loaderLatency.snapshot().meanMs);
    const now = this.deps.clock.now();
    return now - delta * beta * Math.log(Math.random()) >= entry.freshUntil;
  }

  private incrementLocally(storageKey: string, delta: number, ttlMs: number): number {
    const memory = this.deps.memory;
    if (!memory) return delta;

    const existing = memory.get<number>(storageKey);
    const next = (typeof existing?.value === 'number' ? existing.value : 0) + delta;
    const now = this.deps.clock.now();

    memory.set(storageKey, {
      value: next,
      createdAt: now,
      freshUntil: ttlMs > 0 ? now + ttlMs : 0,
      expiresAt: ttlMs > 0 ? now + ttlMs : (existing?.expiresAt ?? 0),
    });
    return next;
  }

  private resolveWriteTtl(ttl: Duration | undefined): number {
    const base = resolveTtl(ttl, this.deps.timings.ttlMs);
    return jitterTtl(base, this.deps.ttlJitter);
  }

  private storeContext(options: GetOptions | SetOptions | DeleteOptions): StoreContext {
    return {
      ...(options.cluster !== undefined && { cluster: options.cluster }),
      ...(options.timeout !== undefined && { timeout: options.timeout }),
      ...(options.signal !== undefined && { signal: options.signal }),
    };
  }

  private async broadcast(
    type: InvalidationType,
    storageKeys?: readonly string[],
    tags?: readonly string[],
  ): Promise<void> {
    this.deps.metrics.increment('invalidationsSent');
    await this.deps.bus.publish({
      t: type,
      o: this.deps.instanceId,
      ts: this.deps.clock.now(),
      n: this.deps.keys.prefix,
      ...(storageKeys && storageKeys.length > 0 && { k: storageKeys }),
      ...(tags && tags.length > 0 && { g: tags }),
    });
  }

  private async reportError(
    operation: string,
    key: string | undefined,
    error: unknown,
  ): Promise<void> {
    this.deps.metrics.increment('errors');
    const normalised = toCacheError(error, `Cache ${operation} failed`, { key, operation });

    this.deps.events.emitLazy('error', () => [
      { operation, ...(key !== undefined && { key }), error: normalised },
    ]);

    await this.deps.plugins.runOnError({
      cache: this.deps.name,
      operation,
      ...(key !== undefined && { key }),
      error: normalised,
    });
  }

  private assertOpen(): void {
    if (this.closed) throw new CacheClosedError(`Cache "${this.deps.name}" has been closed`);
  }
}

function elapsedMs(started: bigint): number {
  return Number(process.hrtime.bigint() - started) / 1e6;
}
