import {
  CompressorRegistry,
  createBuiltinCompressor,
  noopCompressor,
} from '../compression/compression.js';
import { ConfigurationError, toCacheError } from '../errors/index.js';
import { CacheEventEmitter } from '../events/events.js';
import { MemoryLockProvider, RedisLockProvider } from '../locking/distributedLock.js';
import { MemoryStore } from '../memory/memoryStore.js';
import { MetricsCollector } from '../metrics/metrics.js';
import { PluginHost } from '../plugins/plugin.js';
import { ClusterConnection, ClusterRegistry } from '../redis/cluster.js';
import { NoopInvalidationBus, RedisInvalidationBus } from '../redis/pubsub.js';
import { RedisStore } from '../redis/redisStore.js';
import { ValueCodec } from '../serialization/envelope.js';
import { jsonSerializer } from '../serialization/json.js';
import { MsgpackSerializer } from '../serialization/msgpack.js';
import { SerializerRegistry } from '../serialization/serializer.js';
import type {
  BuiltinCompression,
  BuiltinSerializer,
  CacheConfig,
  ClusterConfig,
  ResolvedTimings,
} from '../types/config.js';
import type {
  CacheApi,
  CacheRouter,
  CacheStore,
  Compressor,
  InvalidationBus,
  LockProvider,
  Serializer,
} from '../types/interfaces.js';
import { createInstanceId } from '../utils/id.js';
import { KeyBuilder } from '../utils/keys.js';
import { DEFAULT_RETRY_POLICY, type RetryPolicy } from '../utils/retry.js';
import { systemClock } from '../utils/time.js';
import { parseDuration } from '../utils/ttl.js';
import { Cache, type CacheDependencies } from './cache.js';
import { createRouter, defaultStrategyFor } from './router.js';

/**
 * Infrastructure shared between a cache and the namespaced children it spawns.
 *
 * Extracted so `namespace()` is genuinely cheap: a child re-uses the connection
 * pool, the L1 map, the metrics collector and the single pub/sub subscription,
 * and only rebuilds the parts that are actually namespace-dependent — the key
 * builder, the Redis store (whose tag and scan keys are prefixed) and the lock
 * provider. A multi-tenant app can therefore hold one cache per tenant without
 * one connection per tenant.
 */
interface SharedInfrastructure {
  readonly name: string;
  readonly instanceId: string;
  readonly clusters: ClusterRegistry;
  readonly router: CacheRouter;
  readonly codec: ValueCodec;
  readonly memory: MemoryStore | undefined;
  readonly bus: InvalidationBus;
  readonly metrics: MetricsCollector;
  readonly events: CacheEventEmitter;
  readonly plugins: PluginHost;
  readonly timings: ResolvedTimings;
  readonly config: CacheConfig;
  readonly children: Cache[];
}

/**
 * Builds a cache from declarative configuration.
 *
 * This is the only place in the package that decides *which* implementation
 * satisfies each interface. Every other class receives its collaborators
 * pre-built, which is what keeps them independently testable and free of
 * conditional wiring logic.
 *
 * Connections are lazy: nothing opens a socket until the first operation, or
 * until you call `connect()` explicitly. Startup therefore cannot be blocked by
 * a Redis that is slow to accept connections.
 *
 * ```ts
 * const cache = createCache({
 *   namespace: 'api',
 *   ttl: '5m',
 *   memory: { max: 10_000, ttl: '30s' },
 *   clusters: {
 *     primary: { host: 'redis-primary', role: 'primary' },
 *     replica: { host: 'redis-replica', role: 'replica' },
 *   },
 *   routing: 'write-primary-read-replica',
 * });
 * ```
 */
export function createCache(config: CacheConfig = {}): CacheApi {
  const shared = buildSharedInfrastructure(config);
  return buildCache(shared, config.namespace, config.version, true);
}

/* -------------------------------------------------------------------------- */
/*                                   Wiring                                    */
/* -------------------------------------------------------------------------- */

function buildSharedInfrastructure(config: CacheConfig): SharedInfrastructure {
  const name = config.name ?? 'cache';
  const instanceId = config.instanceId ?? createInstanceId();
  const clock = config.clock ?? systemClock;
  const timings = resolveTimings(config);

  const events = new CacheEventEmitter();
  const metrics = new MetricsCollector({
    enabled: config.metrics?.enabled ?? true,
    ...(config.metrics?.sampleSize !== undefined && { sampleSize: config.metrics.sampleSize }),
    clock,
  });

  const plugins = new PluginHost({
    onError: (error) => events.emit('error', { operation: 'plugin', error }),
  });

  events.onListenerError((error, event) => {
    // A throwing listener is a bug in consumer code, not a cache failure — but
    // swallowing it entirely would make it undebuggable.
    if (event !== 'error') {
      events.emit('error', {
        operation: `event:${event}`,
        error: toCacheError(error, 'Cache event listener threw'),
      });
    }
  });

  const memory = buildMemoryStore(config);
  const clusters = buildClusterRegistry(config, timings, events, metrics);
  const router = buildRouter(config, clusters);
  const codec = buildCodec(config);
  const bus = buildInvalidationBus(config, clusters, instanceId, events);

  return {
    name,
    instanceId,
    clusters,
    router,
    codec,
    memory,
    bus,
    metrics,
    events,
    plugins,
    timings,
    config,
    children: [],
  };
}

function buildCache(
  shared: SharedInfrastructure,
  namespace: string | undefined,
  version: string | undefined,
  ownsResources: boolean,
): Cache {
  const config = shared.config;
  const clock = config.clock ?? systemClock;

  const keys = new KeyBuilder({
    ...(namespace !== undefined && { namespace }),
    ...(version !== undefined && { version }),
    ...(config.keySeparator !== undefined && { separator: config.keySeparator }),
    hashTags: config.hashTags ?? hasClusterMode(config),
  });

  const redis: CacheStore | undefined = shared.clusters.isEmpty
    ? undefined
    : new RedisStore({
        router: shared.router,
        keys,
        codec: shared.codec,
        onSecondaryError: (cluster, error) =>
          shared.events.emit('error', {
            operation: `write:${cluster}`,
            error: toCacheError(error, 'Secondary cluster write failed', { cluster }),
          }),
      });

  const locks = buildLockProvider(config, shared, keys);

  // Start-up work needs the cache instance, which does not exist yet — so the
  // promise handed to the constructor is settled just below, once it does.
  let signalReady: (result: Promise<void>) => void = () => undefined;
  const ready = ownsResources
    ? new Promise<void>((resolve, reject) => {
        signalReady = (result) => {
          void result.then(resolve, reject);
        };
      })
    : Promise.resolve();

  const cache = new Cache({
    name: shared.name,
    instanceId: shared.instanceId,
    keys,
    memory: shared.memory,
    redis,
    locks,
    bus: shared.bus,
    metrics: shared.metrics,
    events: shared.events,
    plugins: shared.plugins,
    clusters: shared.clusters,
    clock,
    timings: shared.timings,
    ttlJitter: config.ttlJitter ?? 0.05,
    failOpen: config.failOpen ?? true,
    lockEnabled: config.lock?.enabled ?? true,
    stale: {
      enabled: config.stale?.enabled ?? false,
      staleTtlMs: shared.timings.staleTtlMs,
      beta: config.stale?.earlyExpirationBeta ?? 0,
    },
    ownsResources,
    createChild: (childNamespace, childVersion) =>
      buildCache(shared, childNamespace, childVersion ?? version, false),
    ready,
  } satisfies CacheDependencies);

  // Every cache built on this infrastructure must see remote invalidations —
  // including namespaced children, whose L1 entries live in the shared map.
  shared.children.push(cache);

  if (ownsResources) {
    for (const plugin of config.plugins ?? []) shared.plugins.register(plugin);
    signalReady(startBackgroundInit(shared, cache));
  }

  return cache;
}

/**
 * Subscribes to invalidations and initialises plugins.
 *
 * Runs eagerly rather than on first use: an instance that has not yet subscribed
 * will happily serve L1 entries that another instance has already invalidated,
 * and "the cache was briefly incoherent at boot" is a genuinely hard bug to
 * diagnose. The promise is retained so `connect()` can await it; failures are
 * surfaced as `error` events rather than unhandled rejections.
 */
function startBackgroundInit(shared: SharedInfrastructure, cache: Cache): Promise<void> {
  const ready = (async () => {
    await shared.bus.subscribe((message) => {
      for (const child of shared.children) child.applyInvalidation(message);
    });
    await shared.plugins.init(cache);
  })();

  ready.catch((error: unknown) => {
    shared.events.emit('error', {
      operation: 'invalidation.subscribe',
      error: toCacheError(error, 'Failed to subscribe to invalidation channel'),
    });
  });

  return ready;
}

/* -------------------------------------------------------------------------- */
/*                              Component builders                             */
/* -------------------------------------------------------------------------- */

function resolveTimings(config: CacheConfig): ResolvedTimings {
  const ttlMs = parseDuration(config.ttl ?? '5m');

  // L1 defaults to the shorter of 30s and the value TTL. A short L1 lifetime is
  // the safety net for a dropped invalidation message: it bounds how long any
  // instance can serve something it should have dropped.
  const defaultMemoryTtl = ttlMs > 0 ? Math.min(ttlMs, 30_000) : 30_000;

  return {
    ttlMs,
    memoryTtlMs:
      config.memory?.ttl !== undefined ? parseDuration(config.memory.ttl) : defaultMemoryTtl,
    staleTtlMs: parseDuration(config.stale?.staleTtl ?? '30s'),
    lockTtlMs: parseDuration(config.lock?.ttl ?? '30s'),
    lockTimeoutMs: parseDuration(config.lock?.timeout ?? '5s'),
    lockRetryDelayMs: parseDuration(config.lock?.retryDelay ?? '50ms'),
    operationTimeoutMs: parseDuration(config.timeout ?? '1s'),
  };
}

function buildMemoryStore(config: CacheConfig): MemoryStore | undefined {
  if (config.memory?.enabled === false) return undefined;

  return new MemoryStore({
    max: config.memory?.max ?? 10_000,
    maxBytes: config.memory?.maxBytes ?? 0,
    clone: config.memory?.clone ?? false,
    ...(config.memory?.sizeOf !== undefined && { sizeOf: config.memory.sizeOf }),
    ...(config.clock !== undefined && { clock: config.clock }),
  });
}

function buildClusterRegistry(
  config: CacheConfig,
  timings: ResolvedTimings,
  events: CacheEventEmitter,
  metrics: MetricsCollector,
): ClusterRegistry {
  const registry = new ClusterRegistry();
  const entries = Object.entries(config.clusters ?? {});
  if (entries.length === 0) return registry;

  const retryPolicy: RetryPolicy = { ...DEFAULT_RETRY_POLICY, ...config.retry };

  for (const [clusterName, clusterConfig] of entries) {
    assertConnectable(clusterName, clusterConfig);

    registry.add(
      new ClusterConnection({
        name: clusterName,
        config: clusterConfig,
        retryPolicy,
        circuitBreaker: config.circuitBreaker ?? {},
        operationTimeoutMs: timings.operationTimeoutMs,
        listeners: {
          onError: (cluster, error) =>
            events.emit('error', { operation: `redis:${cluster}`, error }),
          onConnect: (cluster) => events.emit('connect', { cluster }),
          onDisconnect: (cluster) => events.emit('disconnect', { cluster }),
          onCircuitChange: (cluster, _from, to) => {
            if (to === 'open') {
              metrics.increment('circuitOpens');
              events.emit('circuit-open', { cluster });
            } else if (to === 'closed') {
              events.emit('circuit-close', { cluster });
            }
          },
        },
      }),
    );
  }

  return registry;
}

function buildRouter(config: CacheConfig, clusters: ClusterRegistry): CacheRouter {
  if (typeof config.routing === 'function') return config.routing(clusters);
  if (config.routing !== undefined && typeof config.routing !== 'string') return config.routing;

  const strategy = config.routing ?? defaultStrategyFor(clusters);
  return createRouter(strategy, clusters, {
    ...(config.region !== undefined && { region: config.region }),
  });
}

function buildCodec(config: CacheConfig): ValueCodec {
  const serializer = resolveSerializer(config.serialization?.serializer);
  const serializers = new SerializerRegistry([
    jsonSerializer,
    serializer,
    ...(config.serialization?.additional ?? []),
  ]);

  const compressionEnabled = config.compression?.enabled ?? false;
  const compressor = compressionEnabled
    ? resolveCompressor(config.compression?.algorithm ?? 'gzip')
    : noopCompressor;

  const compressors = new CompressorRegistry([
    compressor,
    ...(config.compression?.additional ?? []),
    // Register every built-in for *reading*: a value compressed by a previous
    // deployment with a different algorithm must stay decodable after a config
    // change, otherwise flipping `algorithm` poisons the entire cache.
    createBuiltinCompressor('gzip'),
    createBuiltinCompressor('brotli'),
  ]);

  return new ValueCodec({
    serializers,
    compressors,
    serializer,
    compressor,
    compressionThreshold: config.compression?.threshold ?? 1024,
  });
}

function resolveSerializer(serializer: BuiltinSerializer | Serializer | undefined): Serializer {
  if (serializer === undefined || serializer === 'json') return jsonSerializer;
  if (serializer === 'msgpack') return new MsgpackSerializer();
  if (typeof serializer === 'object' && 'name' in serializer) return serializer;

  throw new ConfigurationError(
    `Unknown serializer "${String(serializer)}". Built-ins: json, msgpack. Or pass a Serializer instance.`,
  );
}

function resolveCompressor(algorithm: BuiltinCompression | Compressor): Compressor {
  if (typeof algorithm === 'string') return createBuiltinCompressor(algorithm);
  if (typeof algorithm === 'object' && 'name' in algorithm) return algorithm;

  throw new ConfigurationError('compression.algorithm must be a built-in name or a Compressor');
}

function buildInvalidationBus(
  config: CacheConfig,
  clusters: ClusterRegistry,
  instanceId: string,
  events: CacheEventEmitter,
): InvalidationBus {
  const enabled = config.invalidation?.enabled ?? true;
  if (!enabled || clusters.isEmpty) return new NoopInvalidationBus();

  const connection = config.invalidation?.cluster
    ? clusters.require(config.invalidation.cluster)
    : clusters.primary;

  if (!connection) return new NoopInvalidationBus();

  return new RedisInvalidationBus({
    connection,
    channel: config.invalidation?.channel ?? 'redis-tiered-cache:invalidation',
    instanceId,
    ...(config.namespace !== undefined && { namespace: config.namespace }),
    batchWindowMs: config.invalidation?.batchWindow
      ? parseDuration(config.invalidation.batchWindow)
      : 0,
    maxBatchSize: config.invalidation?.maxBatchSize ?? 500,
    onError: (error) => events.emit('error', { operation: 'invalidation', error }),
  });
}

function buildLockProvider(
  config: CacheConfig,
  shared: SharedInfrastructure,
  keys: KeyBuilder,
): LockProvider {
  const primary = shared.clusters.primary;

  // No Redis means a single process, where an in-process mutex provides exactly
  // the same mutual exclusion at none of the cost.
  if (!primary) return new MemoryLockProvider({ timeoutMs: shared.timings.lockTimeoutMs });

  return new RedisLockProvider({
    connection: primary,
    keys,
    ttlMs: shared.timings.lockTtlMs,
    timeoutMs: shared.timings.lockTimeoutMs,
    retryDelayMs: shared.timings.lockRetryDelayMs,
    autoExtend: config.lock?.autoExtend ?? true,
    onError: (error) =>
      shared.events.emit('error', {
        operation: 'lock',
        error: toCacheError(error, 'Distributed lock operation failed'),
      }),
  });
}

/* -------------------------------------------------------------------------- */
/*                                  Validation                                 */
/* -------------------------------------------------------------------------- */

function assertConnectable(name: string, config: ClusterConfig): void {
  const hasSource =
    config.driver !== undefined ||
    config.client !== undefined ||
    (config.nodes !== undefined && config.nodes.length > 0) ||
    config.url !== undefined ||
    config.host !== undefined;

  if (!hasSource) {
    throw new ConfigurationError(
      `Cluster "${name}" has no connection source. Provide one of: driver, client, nodes, url, host.`,
      { context: { cluster: name } },
    );
  }
}

function hasClusterMode(config: CacheConfig): boolean {
  return Object.values(config.clusters ?? {}).some(
    (cluster) => cluster.nodes !== undefined && cluster.nodes.length > 0,
  );
}

/* -------------------------------------------------------------------------- */
/*                                   Manager                                   */
/* -------------------------------------------------------------------------- */

/**
 * Registry for applications that run several independent caches.
 *
 * A typical service has more than one caching policy — short-TTL session data,
 * long-TTL reference data, a separate analytics cache — with different TTLs,
 * clusters and eviction budgets. Rather than threading several cache instances
 * through the application, register them once and resolve by name.
 *
 * Explicitly *not* a singleton and not global. A module-level default instance
 * would make tests order-dependent and make two independently-configured caches
 * in one process impossible.
 */
export class CacheManager {
  private readonly caches = new Map<string, CacheApi>();

  /** Creates and registers a cache. @throws on a duplicate name. */
  register(name: string, config: CacheConfig): CacheApi {
    if (this.caches.has(name)) {
      throw new ConfigurationError(`A cache named "${name}" is already registered`);
    }
    const cache = createCache({ ...config, name: config.name ?? name });
    this.caches.set(name, cache);
    return cache;
  }

  /** Registers an already-built cache, e.g. one wrapped by the consumer. */
  adopt(name: string, cache: CacheApi): CacheApi {
    if (this.caches.has(name)) {
      throw new ConfigurationError(`A cache named "${name}" is already registered`);
    }
    this.caches.set(name, cache);
    return cache;
  }

  get(name: string): CacheApi | undefined {
    return this.caches.get(name);
  }

  /** @throws {ConfigurationError} when the name is not registered. */
  require(name: string): CacheApi {
    const cache = this.caches.get(name);
    if (!cache) {
      throw new ConfigurationError(
        `Unknown cache "${name}". Registered: [${[...this.caches.keys()].join(', ')}]`,
      );
    }
    return cache;
  }

  get names(): readonly string[] {
    return [...this.caches.keys()];
  }

  async connectAll(): Promise<void> {
    await Promise.all([...this.caches.values()].map((cache) => cache.connect()));
  }

  /** Closes every registered cache. Call from your shutdown handler. */
  async closeAll(): Promise<void> {
    await Promise.allSettled([...this.caches.values()].map((cache) => cache.close()));
    this.caches.clear();
  }
}
