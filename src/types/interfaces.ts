import type { Duration } from '../utils/ttl.js';

/* -------------------------------------------------------------------------- */
/*                                  Entries                                    */
/* -------------------------------------------------------------------------- */

/**
 * What actually gets stored, in both tiers.
 *
 * Timestamps are absolute epoch milliseconds rather than relative TTLs so an
 * entry read from Redis by a *different* process can be evaluated for freshness
 * without knowing when it was written. (This assumes reasonably synchronised
 * clocks across the fleet — true on any managed platform running NTP/chrony.
 * Redis's own PX expiry remains the authority for hard eviction; these stamps
 * only drive the stale-while-revalidate decision.)
 */
export interface CacheEntry<T = unknown> {
  readonly value: T;
  /** Tags this entry belongs to, if any. */
  readonly tags?: readonly string[];
  /** When the entry was written. */
  readonly createdAt: number;
  /**
   * End of the *fresh* window. Past this point the value is served but a
   * background refresh is triggered. `0` means "always fresh".
   */
  readonly freshUntil: number;
  /** Hard expiry. `0` means "never expires". */
  readonly expiresAt: number;
}

/** A cache read, annotated with where it came from. */
export interface CacheReadResult<T> {
  readonly value: T | undefined;
  readonly hit: boolean;
  /** Which tier answered. `undefined` on a miss. */
  readonly tier?: CacheTier;
  /** True when served past `freshUntil` — a background refresh may be running. */
  readonly stale: boolean;
  readonly entry?: CacheEntry<T>;
}

export type CacheTier = 'memory' | 'redis';

/* -------------------------------------------------------------------------- */
/*                              Operation options                              */
/* -------------------------------------------------------------------------- */

export interface GetOptions {
  /** Skip the L1 lookup and read straight from Redis. */
  readonly skipMemory?: boolean;
  /** Skip the Redis lookup; L1 only. */
  readonly skipRedis?: boolean;
  /** Route this read to a specific named cluster, bypassing the router. */
  readonly cluster?: string;
  /** Per-call deadline in ms. Overrides the configured operation timeout. */
  readonly timeout?: number;
  /** Aborts the in-flight operation. */
  readonly signal?: AbortSignal;
}

export interface SetOptions {
  /** Time to live. Falls back to the configured default when omitted. */
  readonly ttl?: Duration;
  /**
   * Extra lifetime *beyond* `ttl` during which the value is still served while
   * being refreshed in the background. Enables stale-while-revalidate.
   */
  readonly staleTtl?: Duration;
  /** Tags for grouped invalidation via {@link CacheApi.invalidateTag}. */
  readonly tags?: readonly string[];
  /** Override the L1 TTL independently of the Redis TTL. */
  readonly memoryTtl?: Duration;
  /** Do not write to L1. Useful for large values you never want resident. */
  readonly skipMemory?: boolean;
  /** Do not write to Redis. Effectively a process-local cache entry. */
  readonly skipRedis?: boolean;
  /** Suppress the invalidation broadcast for this write. */
  readonly silent?: boolean;
  readonly cluster?: string;
  readonly timeout?: number;
  readonly signal?: AbortSignal;
}

export interface WrapOptions<T = unknown> extends SetOptions {
  /**
   * Maximum time to wait for another instance to populate the key before
   * giving up on the lock. Defaults to the configured lock timeout.
   */
  readonly lockTimeout?: Duration;
  /**
   * What to do when the lock cannot be acquired in time.
   * - `run` (default) — execute the loader anyway. Favours availability: a brief
   *   duplicate load beats a failed request.
   * - `throw` — surface a `LockTimeoutError`. Correct when the loader is
   *   genuinely expensive or has side effects.
   */
  readonly onLockTimeout?: 'run' | 'throw';
  /** Bypass any cached value and force the loader to run. */
  readonly forceRefresh?: boolean;
  /** Return `false` to skip caching a particular result (e.g. empty lists). */
  readonly shouldCache?: (value: T) => boolean;
}

export interface DeleteOptions {
  readonly silent?: boolean;
  readonly cluster?: string;
  readonly timeout?: number;
  readonly signal?: AbortSignal;
}

/* -------------------------------------------------------------------------- */
/*                                Public API                                   */
/* -------------------------------------------------------------------------- */

/**
 * The surface returned by `createCache()`.
 *
 * Generics are per-call rather than per-instance: one cache instance typically
 * holds many value shapes, and forcing `Cache<User>` would push callers toward a
 * cache-per-type explosion. `get<User>('user:1')` keeps inference at the call
 * site where the key and the type actually correlate.
 */
export interface CacheApi {
  /** Reads a value. Returns `undefined` on a miss. */
  get<T>(key: string, options?: GetOptions): Promise<T | undefined>;

  /** Reads a value along with tier/staleness metadata. */
  getWithMeta<T>(key: string, options?: GetOptions): Promise<CacheReadResult<T>>;

  /** Writes a value to every enabled tier and broadcasts an invalidation. */
  set<T>(key: string, value: T, options?: SetOptions): Promise<void>;

  /** Removes a key from every tier. Resolves to `true` if anything was removed. */
  delete(key: string, options?: DeleteOptions): Promise<boolean>;

  /** Existence check. Consults L1 first, then Redis. */
  exists(key: string, options?: GetOptions): Promise<boolean>;

  /** Removes every key in this cache's namespace/version. Never issues FLUSHDB. */
  clear(options?: DeleteOptions): Promise<void>;

  /**
   * Read-through with stampede protection. The central API of this package.
   *
   * On a miss, exactly one caller across the entire fleet executes `loader`;
   * everyone else waits for the result. See the README for the full protocol.
   */
  wrap<T>(key: string, loader: () => Promise<T>, options?: WrapOptions<T>): Promise<T>;

  /** Extends the TTL of an existing key without rewriting its value. */
  touch(key: string, ttl?: Duration, options?: DeleteOptions): Promise<boolean>;

  /** Atomically increments a numeric key. Creates it at `delta` if absent. */
  increment(key: string, delta?: number, options?: SetOptions): Promise<number>;

  /** Atomically decrements a numeric key. */
  decrement(key: string, delta?: number, options?: SetOptions): Promise<number>;

  /** Batched read. The returned map contains only the keys that were found. */
  getMany<T>(keys: readonly string[], options?: GetOptions): Promise<Map<string, T>>;

  /** Batched write. Entries may carry individual options. */
  setMany<T>(entries: readonly BulkSetEntry<T>[], options?: SetOptions): Promise<void>;

  /** Batched delete. Resolves to the number of keys removed. */
  deleteMany(keys: readonly string[], options?: DeleteOptions): Promise<number>;

  /** Removes every key carrying `tag`, across every instance. */
  invalidateTag(tag: string, options?: DeleteOptions): Promise<number>;

  /** Removes every key carrying any of `tags`. */
  invalidateTags(tags: readonly string[], options?: DeleteOptions): Promise<number>;

  /** Registers a plugin. Returns `this` for chaining. */
  use(plugin: CachePlugin): this;

  /**
   * Subscribes to a cache event.
   *
   * Unlike a bare `EventEmitter`, an unobserved `error` event never throws — a
   * cache is expected to degrade, not to crash the process.
   */
  on<K extends CacheEventName>(event: K, listener: (...args: CacheEventMap[K]) => void): this;

  /** Subscribes for a single occurrence. */
  once<K extends CacheEventName>(event: K, listener: (...args: CacheEventMap[K]) => void): this;

  /** Removes a previously registered listener. */
  off<K extends CacheEventName>(event: K, listener: (...args: CacheEventMap[K]) => void): this;

  /** Point-in-time metrics snapshot. */
  metrics(): MetricsSnapshot;

  /** Health of every configured cluster plus tier statistics. */
  health(): Promise<CacheHealth>;

  /** Establishes connections eagerly. Optional — operations connect lazily. */
  connect(): Promise<void>;

  /** Flushes pending work and releases every connection. Idempotent. */
  close(): Promise<void>;

  /** A view over the same connections with a different namespace/version. */
  namespace(namespace: string, version?: string): CacheApi;
}

export interface BulkSetEntry<T = unknown> {
  readonly key: string;
  readonly value: T;
  readonly ttl?: Duration;
  readonly tags?: readonly string[];
}

export interface CacheHealth {
  readonly healthy: boolean;
  readonly clusters: readonly ClusterHealth[];
  readonly memory: { readonly enabled: boolean; readonly entries: number; readonly bytes: number };
}

export interface ClusterHealth {
  readonly name: string;
  readonly role: ClusterRole;
  readonly region?: string;
  readonly status: 'ready' | 'connecting' | 'degraded' | 'offline';
  readonly circuit: 'closed' | 'open' | 'half-open';
  readonly latencyMs: number | undefined;
}

/* -------------------------------------------------------------------------- */
/*                                   Stores                                    */
/* -------------------------------------------------------------------------- */

/**
 * A remote (network-backed) cache tier.
 *
 * Async by nature. L1 deliberately does *not* implement this interface — see
 * {@link SyncCacheStore} — because forcing a promise onto an in-process map read
 * costs a microtask on the single hottest path in the library.
 */
export interface CacheStore {
  readonly name: string;
  get<T>(storageKey: string, ctx?: StoreContext): Promise<CacheEntry<T> | undefined>;
  getMany<T>(
    storageKeys: readonly string[],
    ctx?: StoreContext,
  ): Promise<Map<string, CacheEntry<T>>>;
  set<T>(storageKey: string, entry: CacheEntry<T>, ctx?: StoreContext): Promise<void>;
  setMany<T>(entries: ReadonlyMap<string, CacheEntry<T>>, ctx?: StoreContext): Promise<void>;
  delete(storageKeys: readonly string[], ctx?: StoreContext): Promise<number>;
  has(storageKey: string, ctx?: StoreContext): Promise<boolean>;
  touch(storageKey: string, ttlMs: number, ctx?: StoreContext): Promise<boolean>;
  clear(ctx?: StoreContext): Promise<number>;
  increment(storageKey: string, delta: number, ttlMs: number, ctx?: StoreContext): Promise<number>;
  keysByTag(tag: string, ctx?: StoreContext): Promise<string[]>;
  dropTag(tag: string, ctx?: StoreContext): Promise<number>;
  close(): Promise<void>;
}

/** Per-call routing and cancellation hints handed down to a store. */
export interface StoreContext {
  readonly cluster?: string;
  readonly timeout?: number;
  readonly signal?: AbortSignal;
}

/** The in-process tier. Synchronous because every operation is a map lookup. */
export interface SyncCacheStore {
  readonly name: string;
  get<T>(storageKey: string): CacheEntry<T> | undefined;
  set<T>(storageKey: string, entry: CacheEntry<T>): void;
  delete(storageKey: string): boolean;
  has(storageKey: string): boolean;
  touch(storageKey: string, ttlMs: number): boolean;
  clear(): void;
  dropTag(tag: string): number;
  readonly size: number;
  readonly bytes: number;
}

/* -------------------------------------------------------------------------- */
/*                             Serialization / codecs                          */
/* -------------------------------------------------------------------------- */

/**
 * Converts values to bytes and back.
 *
 * `name` is embedded in the stored header, so a cache can be read by a process
 * configured with a different default serializer — essential during the deploy
 * window when you switch from JSON to MessagePack.
 */
export interface Serializer {
  readonly name: string;
  serialize<T>(value: T): Buffer | Promise<Buffer>;
  deserialize<T>(data: Buffer): T | Promise<T>;
}

/** Byte-level transform applied after serialization. */
export interface Compressor {
  readonly name: string;
  compress(data: Buffer): Buffer | Promise<Buffer>;
  decompress(data: Buffer): Buffer | Promise<Buffer>;
}

/** Resolves a codec by the name recorded in a stored payload's header. */
export interface CodecRegistry<T> {
  register(codec: T): void;
  get(name: string): T | undefined;
  resolve(name: string): T;
  readonly names: readonly string[];
}

/* -------------------------------------------------------------------------- */
/*                                  Locking                                    */
/* -------------------------------------------------------------------------- */

/** A held lock. Always release in a `finally`. */
export interface LockHandle {
  readonly key: string;
  /** Fencing token. Release and extend are no-ops unless it still matches. */
  readonly token: string;
  readonly acquiredAt: number;
  /** Milliseconds spent waiting to acquire. Feeds the `lockWaitTime` metric. */
  readonly waitedMs: number;
  /** Pushes out the expiry. Returns `false` if the lock was already lost. */
  extend(ttlMs: number): Promise<boolean>;
  /** Releases the lock. Safe to call twice. */
  release(): Promise<boolean>;
  /** False once released or expired locally. */
  readonly held: boolean;
}

export interface LockOptions {
  /** How long the lock survives without renewal. Must exceed loader runtime. */
  readonly ttl?: Duration;
  /** How long to keep trying to acquire before giving up. */
  readonly timeout?: Duration;
  /** Delay between acquisition attempts. */
  readonly retryDelay?: Duration;
  /** Automatically extend the lock while the critical section runs. */
  readonly autoExtend?: boolean;
  readonly signal?: AbortSignal;
}

export interface LockProvider {
  /** Resolves to `undefined` when the lock could not be acquired in time. */
  acquire(key: string, options?: LockOptions): Promise<LockHandle | undefined>;
  /** Acquire → run → release, with guaranteed cleanup. */
  withLock<T>(key: string, fn: (lock: LockHandle) => Promise<T>, options?: LockOptions): Promise<T>;
}

/* -------------------------------------------------------------------------- */
/*                            Invalidation transport                           */
/* -------------------------------------------------------------------------- */

export type InvalidationType = 'set' | 'delete' | 'clear' | 'touch' | 'tag-invalidated';

/**
 * Wire format for cross-instance invalidation.
 *
 * Field names are single characters because this travels on every mutation and
 * a fleet doing 50k writes/sec would otherwise spend real bandwidth on JSON keys.
 */
export interface InvalidationMessage {
  /** Message type. */
  readonly t: InvalidationType;
  /** Origin instance id — used to ignore our own broadcasts. */
  readonly o: string;
  /** Affected storage keys. */
  readonly k?: readonly string[];
  /** Affected tags. */
  readonly g?: readonly string[];
  /** Publish timestamp (epoch ms). */
  readonly ts: number;
  /** Namespace prefix of the originating cache. */
  readonly n?: string;
}

export interface InvalidationBus {
  publish(message: InvalidationMessage): Promise<void>;
  subscribe(handler: (message: InvalidationMessage) => void): Promise<void>;
  close(): Promise<void>;
  readonly connected: boolean;
}

/* -------------------------------------------------------------------------- */
/*                                   Routing                                   */
/* -------------------------------------------------------------------------- */

export type ClusterRole = 'primary' | 'replica' | 'analytics' | (string & {});

export type RoutingStrategyName =
  | 'read-primary'
  | 'read-nearest'
  | 'read-replica'
  | 'write-primary'
  | 'write-all'
  | 'write-primary-read-replica';

export type CacheOperationKind = 'read' | 'write';

export interface RoutingContext {
  readonly operation: CacheOperationKind;
  /** The physical key, when the decision is key-dependent (e.g. sharding). */
  readonly key?: string;
  /** Explicit cluster pin from call options. Routers must honour it. */
  readonly cluster?: string;
}

/**
 * Chooses which cluster connections serve an operation.
 *
 * Reads return an ordered preference list — the store walks it until one answers,
 * giving automatic failover. Writes return a fan-out set; the first entry is
 * authoritative and the rest are best-effort.
 */
export interface CacheRouter {
  readonly name: string;
  selectRead(ctx: RoutingContext): readonly RoutableConnection[];
  selectWrite(ctx: RoutingContext): readonly RoutableConnection[];
}

/** The slice of a cluster connection a router is allowed to see. */
export interface RoutableConnection {
  readonly name: string;
  readonly role: ClusterRole;
  readonly region: string | undefined;
  readonly weight: number;
  readonly available: boolean;
  /** Rolling RTT estimate in ms, or `undefined` before the first probe. */
  readonly latencyMs: number | undefined;
}

/* -------------------------------------------------------------------------- */
/*                                   Plugins                                   */
/* -------------------------------------------------------------------------- */

/** Shared context passed to every plugin hook. */
export interface PluginContext {
  readonly cache: string;
  readonly namespace: string | undefined;
  readonly key: string;
  readonly storageKey: string;
  readonly operation: string;
}

export interface BeforeGetContext extends PluginContext {
  readonly options: GetOptions;
}

export interface AfterGetContext<T = unknown> extends PluginContext {
  readonly value: T | undefined;
  readonly hit: boolean;
  readonly tier: CacheTier | undefined;
  readonly durationMs: number;
}

export interface BeforeSetContext<T = unknown> extends PluginContext {
  readonly value: T;
  readonly ttlMs: number;
  readonly tags: readonly string[];
}

export interface AfterSetContext<T = unknown> extends PluginContext {
  readonly value: T;
  readonly ttlMs: number;
  readonly durationMs: number;
}

export interface DeleteContext extends PluginContext {
  readonly keys: readonly string[];
}

export interface AfterDeleteContext extends DeleteContext {
  readonly deleted: number;
  readonly durationMs: number;
}

export interface ErrorContext {
  readonly cache: string;
  readonly operation: string;
  readonly key?: string;
  readonly error: Error;
}

/**
 * Extension point.
 *
 * Every hook is optional, so a plugin implements only what it cares about.
 * `beforeGet` and `beforeSet` may return a partial result to transform the
 * operation (that is how per-tenant TTL policies or automatic tagging are
 * implemented); returning `void` leaves it unchanged. `beforeGet` may
 * additionally short-circuit by returning a value, which is how a feature flag
 * that bypasses caching, or a read-through test double, is built.
 *
 * Values are typed `unknown` rather than generic. A plugin runs across every
 * key in the cache and cannot know the type of any particular one, so a generic
 * hook would promise type safety it is structurally unable to deliver — while
 * forcing every implementation to be written as a generic function. `unknown`
 * states the real contract and keeps plugins ordinary object literals.
 */
export interface CachePlugin {
  /** Unique name. Registering the same name twice throws. */
  readonly name: string;

  onInit?(cache: CacheApi): void | Promise<void>;

  beforeGet?(
    ctx: BeforeGetContext,
  ): void | BeforeGetHookResult | Promise<void | BeforeGetHookResult>;
  afterGet?(ctx: AfterGetContext): void | Promise<void>;

  beforeSet?(
    ctx: BeforeSetContext,
  ): void | BeforeSetHookResult | Promise<void | BeforeSetHookResult>;
  afterSet?(ctx: AfterSetContext): void | Promise<void>;

  beforeDelete?(ctx: DeleteContext): void | Promise<void>;
  afterDelete?(ctx: AfterDeleteContext): void | Promise<void>;

  onError?(ctx: ErrorContext): void | Promise<void>;

  onClose?(): void | Promise<void>;
}

export interface BeforeGetHookResult {
  /** Skip both tiers and resolve with this value. */
  readonly short?: { readonly value: unknown };
  /** Replace the options for the remainder of the operation. */
  readonly options?: GetOptions;
}

export interface BeforeSetHookResult {
  readonly value?: unknown;
  readonly ttlMs?: number;
  readonly tags?: readonly string[];
  /** Abort the write entirely. */
  readonly skip?: boolean;
}

/* -------------------------------------------------------------------------- */
/*                                   Metrics                                   */
/* -------------------------------------------------------------------------- */

export interface LatencySnapshot {
  readonly count: number;
  readonly meanMs: number;
  readonly p50Ms: number;
  readonly p95Ms: number;
  readonly p99Ms: number;
  readonly maxMs: number;
}

export interface MetricsSnapshot {
  readonly hits: number;
  readonly misses: number;
  readonly memoryHits: number;
  readonly redisHits: number;
  /** Loader executions — i.e. requests that reached the source of truth. */
  readonly dbHits: number;
  readonly sets: number;
  readonly deletes: number;
  readonly errors: number;
  /** Requests that joined an in-flight load instead of running their own. */
  readonly coalesced: number;
  readonly locksAcquired: number;
  readonly lockTimeouts: number;
  readonly staleServed: number;
  readonly backgroundRefreshes: number;
  readonly invalidationsSent: number;
  readonly invalidationsReceived: number;
  readonly circuitOpens: number;
  /** hits / (hits + misses). `0` when there has been no traffic. */
  readonly hitRate: number;
  readonly memoryHitRate: number;
  readonly latency: {
    readonly get: LatencySnapshot;
    readonly set: LatencySnapshot;
    readonly loader: LatencySnapshot;
    readonly lockWait: LatencySnapshot;
  };
  readonly uptimeMs: number;
  readonly collectedAt: number;
}

/* -------------------------------------------------------------------------- */
/*                                   Events                                    */
/* -------------------------------------------------------------------------- */

export interface CacheEventMap {
  hit: [{ key: string; tier: CacheTier; stale: boolean; durationMs: number }];
  miss: [{ key: string; durationMs: number }];
  'memory-hit': [{ key: string; stale: boolean }];
  'redis-hit': [{ key: string; stale: boolean; cluster: string }];
  set: [{ key: string; ttlMs: number; tags: readonly string[]; durationMs: number }];
  delete: [{ keys: readonly string[]; deleted: number }];
  clear: [{ namespace: string | undefined; deleted: number }];
  touch: [{ key: string; ttlMs: number }];
  error: [{ operation: string; key?: string; error: Error }];
  lock: [{ key: string; token: string; waitedMs: number }];
  unlock: [{ key: string; token: string; heldMs: number }];
  'lock-timeout': [{ key: string; waitedMs: number }];
  refresh: [{ key: string; reason: 'stale' | 'forced' }];
  invalidate: [{ keys: readonly string[]; tags: readonly string[]; remote: boolean }];
  'circuit-open': [{ cluster: string }];
  'circuit-close': [{ cluster: string }];
  connect: [{ cluster: string }];
  disconnect: [{ cluster: string; error?: Error }];
}

export type CacheEventName = keyof CacheEventMap;
