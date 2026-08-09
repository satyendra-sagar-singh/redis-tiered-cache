import type { Duration } from '../utils/ttl.js';
import type { RetryPolicy } from '../utils/retry.js';
import type { Clock } from '../utils/time.js';
import type { CacheDriver } from '../redis/driver.js';
import type { ClusterRegistry } from '../redis/cluster.js';
import type {
  CachePlugin,
  CacheRouter,
  ClusterRole,
  Compressor,
  RoutingStrategyName,
  Serializer,
} from './interfaces.js';

/* -------------------------------------------------------------------------- */
/*                                  Clusters                                   */
/* -------------------------------------------------------------------------- */

export interface ClusterNode {
  readonly host: string;
  readonly port: number;
}

/**
 * One named Redis deployment.
 *
 * Exactly one connection source must be provided: `driver` (bring your own),
 * `client` (a pre-built ioredis instance), `nodes` (Cluster mode), or
 * `url`/`host` (standalone). Supplying none throws at construction rather than
 * failing on the first cache call.
 */
export interface ClusterConfig {
  /**
   * How the router treats this cluster. Roles are free-form strings so you can
   * model `analytics`, `eu-replica`, `archive`, etc., but the built-in
   * strategies only look for `primary` and `replica`.
   */
  readonly role?: ClusterRole;

  /** Used by the `read-nearest` strategy to prefer same-region traffic. */
  readonly region?: string;

  /** Relative selection weight among equal candidates. Defaults to `1`. */
  readonly weight?: number;

  /** `redis://` or `rediss://` connection string. */
  readonly url?: string;

  readonly host?: string;
  readonly port?: number;
  readonly db?: number;
  readonly username?: string;
  readonly password?: string;
  readonly tls?: boolean | Record<string, unknown>;

  /** Node list for Redis Cluster mode. Presence of this switches the driver. */
  readonly nodes?: readonly ClusterNode[];

  /** Escape hatch: merged verbatim into the ioredis constructor options. */
  readonly options?: Record<string, unknown>;

  /**
   * A pre-built client (ioredis `Redis` or `Cluster`). Use when your app already
   * manages connection lifecycle, or to share a pool. The cache will not close
   * a client it did not create.
   */
  readonly client?: unknown;

  /**
   * A fully custom driver. This is the seam that keeps the package testable and
   * client-agnostic — the in-memory test driver and any future node-redis
   * adapter both arrive through here.
   */
  readonly driver?: CacheDriver;

  /** Reject writes routed here. A safety net for genuine read replicas. */
  readonly readOnly?: boolean;

  /** Per-cluster overrides. Fall back to the top-level settings when omitted. */
  readonly retry?: Partial<RetryPolicy>;
  readonly circuitBreaker?: CircuitBreakerConfig;

  /** Interval for the latency probe that feeds `read-nearest`. `0` disables. */
  readonly pingIntervalMs?: number;
}

/** Builds a router once the cache's cluster connections exist. */
export type CacheRouterFactory = (registry: ClusterRegistry) => CacheRouter;

export interface CircuitBreakerConfig {
  readonly enabled?: boolean;
  readonly failureThreshold?: number;
  readonly resetTimeout?: Duration;
  readonly successThreshold?: number;
  readonly rollingWindow?: Duration;
}

/* -------------------------------------------------------------------------- */
/*                                   Tiers                                     */
/* -------------------------------------------------------------------------- */

export interface MemoryConfig {
  /** Defaults to `true`. Set `false` for a Redis-only cache. */
  readonly enabled?: boolean;
  /** Maximum entries before LRU eviction. Defaults to `10_000`. */
  readonly max?: number;
  /**
   * Approximate byte ceiling. `0` (default) disables size accounting, which
   * avoids paying for a size estimate on every write.
   */
  readonly maxBytes?: number;
  /**
   * L1 TTL. Usually much shorter than the Redis TTL — L1 is a de-duplication
   * buffer for hot keys, not a second source of truth, and a short TTL bounds
   * staleness if an invalidation message is ever dropped.
   */
  readonly ttl?: Duration;
  /**
   * Deep-clone on read and write via `structuredClone`.
   *
   * Off by default: it is the single largest cost you can add to an L1 hit.
   * Turn it on if callers mutate cached objects — otherwise one caller's
   * mutation silently corrupts the entry for everyone else in the process.
   */
  readonly clone?: boolean;
  /** Custom size estimator, used only when `maxBytes > 0`. */
  readonly sizeOf?: (value: unknown) => number;
}

/* -------------------------------------------------------------------------- */
/*                           Serialization / compression                       */
/* -------------------------------------------------------------------------- */

export type BuiltinSerializer = 'json' | 'msgpack';
export type BuiltinCompression = 'none' | 'gzip' | 'brotli' | 'lz4';

export interface SerializationConfig {
  /** Serializer used for new writes. Defaults to `json`. */
  readonly serializer?: BuiltinSerializer | Serializer;
  /**
   * Additional serializers to register for *reading*. Anything that wrote data
   * still in the cache must be listed here during a migration window.
   */
  readonly additional?: readonly Serializer[];
}

export interface CompressionConfig {
  /** Defaults to `false`. */
  readonly enabled?: boolean;
  /** Codec for new writes. Defaults to `gzip`. */
  readonly algorithm?: BuiltinCompression | Compressor;
  /**
   * Only compress payloads at least this many bytes. Defaults to `1024`.
   * Below roughly a kilobyte, compression reliably makes payloads *larger*
   * once framing overhead is counted, and burns CPU doing it.
   */
  readonly threshold?: number;
  /** Codecs registered for reading only. Needed when changing algorithms. */
  readonly additional?: readonly Compressor[];
}

/* -------------------------------------------------------------------------- */
/*                              Locking & refresh                              */
/* -------------------------------------------------------------------------- */

export interface LockConfig {
  /** Defaults to `true`. Disabling removes cross-process stampede protection. */
  readonly enabled?: boolean;
  /**
   * Lock lifetime. Must comfortably exceed the slowest loader, or a second
   * caller will start duplicate work while the first is still running.
   * Defaults to `30s`, with auto-extension enabled.
   */
  readonly ttl?: Duration;
  /** Maximum wait for another instance to finish. Defaults to `5s`. */
  readonly timeout?: Duration;
  /** Poll interval while waiting. Defaults to `50ms`. */
  readonly retryDelay?: Duration;
  /** Renew the lock at half its TTL while the loader runs. Defaults to `true`. */
  readonly autoExtend?: boolean;
}

export interface StaleConfig {
  /**
   * Serve expired-but-recent values while refreshing in the background.
   * Turns a latency spike at expiry into no spike at all.
   */
  readonly enabled?: boolean;
  /** Extra lifetime past the TTL during which stale values are served. */
  readonly staleTtl?: Duration;
  /**
   * Probabilistic early expiration (Vattani et al., "Optimal Probabilistic Cache
   * Stampede Prevention"). Each read may spontaneously trigger a refresh as the
   * TTL approaches, with probability rising toward expiry. Spreads refresh work
   * over time instead of concentrating it at the expiry instant.
   * `0` disables; `1` is the standard setting.
   */
  readonly earlyExpirationBeta?: number;
}

/* -------------------------------------------------------------------------- */
/*                                Invalidation                                 */
/* -------------------------------------------------------------------------- */

export interface InvalidationConfig {
  /** Defaults to `true` whenever a Redis cluster is configured. */
  readonly enabled?: boolean;
  /** Pub/Sub channel. Defaults to `redis-tiered-cache:invalidation`. */
  readonly channel?: string;
  /** Which cluster carries the pub/sub traffic. Defaults to the primary. */
  readonly cluster?: string;
  /**
   * Coalesce broadcasts over this window to bound message volume under
   * write-heavy load. `0` (default) publishes immediately for lowest latency.
   */
  readonly batchWindow?: Duration;
  /** Maximum keys per batched message. Defaults to `500`. */
  readonly maxBatchSize?: number;
}

/* -------------------------------------------------------------------------- */
/*                                  Root config                                */
/* -------------------------------------------------------------------------- */

export interface CacheConfig {
  /** Human-readable name. Appears in events, logs and errors. */
  readonly name?: string;

  /** Key prefix partitioning this cache from others sharing the Redis instance. */
  readonly namespace?: string;

  /** Schema version segment. Bump to orphan every previously written key. */
  readonly version?: string;

  /** Separator between key segments. Defaults to `:`. */
  readonly keySeparator?: string;

  /**
   * Wrap internal key suffixes in `{}` hash tags so multi-key operations work on
   * Redis Cluster. Enabled automatically when any cluster uses `nodes`.
   */
  readonly hashTags?: boolean;

  /** Default TTL for `set`/`wrap` when none is given. Defaults to `5m`. */
  readonly ttl?: Duration;

  /**
   * Randomises each TTL by ±ratio so keys written together do not expire
   * together. Defaults to `0.05` (±5%).
   */
  readonly ttlJitter?: number;

  /** Named Redis deployments. Omit entirely for a memory-only cache. */
  readonly clusters?: Readonly<Record<string, ClusterConfig>>;

  /**
   * How operations are routed across clusters. Accepts three forms:
   *
   * - a built-in strategy name;
   * - a ready-made {@link CacheRouter};
   * - a **factory** receiving the live {@link ClusterRegistry}.
   *
   * The factory form exists because a router must return the cache's own
   * connection objects, and those are constructed during `createCache()` — a
   * caller writing key-based sharding or a latency-aware policy has no other
   * way to reach them.
   *
   * Defaults to `write-primary-read-replica` when a replica is configured, and
   * `read-primary` otherwise.
   */
  readonly routing?: RoutingStrategyName | CacheRouter | CacheRouterFactory;

  /** This process's region, used by `read-nearest`. */
  readonly region?: string;

  readonly memory?: MemoryConfig;
  readonly serialization?: SerializationConfig;
  readonly compression?: CompressionConfig;
  readonly lock?: LockConfig;
  readonly stale?: StaleConfig;
  readonly invalidation?: InvalidationConfig;

  readonly retry?: Partial<RetryPolicy>;
  readonly circuitBreaker?: CircuitBreakerConfig;

  /** Per-operation deadline. Defaults to `1s`. `0` disables. */
  readonly timeout?: Duration;

  /**
   * When Redis fails, resolve reads as misses instead of throwing.
   * Defaults to `true` — a cache that takes down the application when it is
   * unavailable is worse than no cache at all.
   */
  readonly failOpen?: boolean;

  readonly plugins?: readonly CachePlugin[];

  /** Metrics collection. Enabled by default; the cost is a few counters. */
  readonly metrics?: { readonly enabled?: boolean; readonly sampleSize?: number };

  /** Injected for deterministic tests. */
  readonly clock?: Clock;

  /** Stable id for this process. Auto-generated when omitted. */
  readonly instanceId?: string;
}

/** Fully-resolved configuration; every optional field is populated. */
export interface ResolvedTimings {
  readonly ttlMs: number;
  readonly memoryTtlMs: number;
  readonly staleTtlMs: number;
  readonly lockTtlMs: number;
  readonly lockTimeoutMs: number;
  readonly lockRetryDelayMs: number;
  readonly operationTimeoutMs: number;
}
