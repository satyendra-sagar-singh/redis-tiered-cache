/**
 * redis-tiered-cache — distributed multi-layer caching for Node.js.
 *
 * Every export is a named export and the package is marked `sideEffects: false`,
 * so a bundler drops anything you do not import. Importing `createCache` alone
 * does not pull in MessagePack, LZ4 or ioredis — those resolve through dynamic
 * `import()` only when the corresponding feature is actually configured.
 *
 * @packageDocumentation
 */

/* ------------------------------- public API ------------------------------- */

export { createCache, CacheManager } from './core/cacheManager.js';
export { Cache, type CacheDependencies, type StaleSettings } from './core/cache.js';

/* --------------------------------- routing -------------------------------- */

export {
  StrategyRouter,
  createRouter,
  defaultStrategyFor,
  createNearestStrategy,
  readPrimaryStrategy,
  readReplicaStrategy,
  writeAllStrategy,
  writePrimaryStrategy,
  type RouterOptions,
  type SelectionStrategy,
  type StrategyRouterOptions,
} from './core/router.js';

/* --------------------------------- stores --------------------------------- */

export {
  MemoryStore,
  type MemoryStoreOptions,
  type MemoryStoreStats,
} from './memory/memoryStore.js';
export { RedisStore, type RedisStoreOptions } from './redis/redisStore.js';

/* --------------------------------- drivers -------------------------------- */

export {
  collectCursor,
  type BulkSetCommand,
  type BulkSetMembersCommand,
  type CacheDriver,
  type DriverStatus,
  type DriverSubscriber,
  type SetCommandOptions,
  type Unsubscribe,
} from './redis/driver.js';
export {
  IoRedisDriver,
  createDriverFromConfig,
  type IoRedisDriverOptions,
} from './redis/ioredisDriver.js';
export {
  ClusterConnection,
  ClusterRegistry,
  type ClusterConnectionListeners,
  type ClusterConnectionOptions,
} from './redis/cluster.js';

/* ------------------------------ invalidation ------------------------------ */

export {
  NoopInvalidationBus,
  RedisInvalidationBus,
  type RedisInvalidationBusOptions,
} from './redis/pubsub.js';

/* --------------------------------- locking -------------------------------- */

export {
  MemoryLockProvider,
  RedisLockProvider,
  type RedisLockProviderOptions,
} from './locking/distributedLock.js';

/* ------------------------------ serialization ----------------------------- */

export { SerializerRegistry } from './serialization/serializer.js';
export {
  JsonSerializer,
  jsonSerializer,
  type JsonSerializerOptions,
} from './serialization/json.js';
export { MsgpackSerializer, createMsgpackSerializer } from './serialization/msgpack.js';
export { ValueCodec, estimateSize, type ValueCodecOptions } from './serialization/envelope.js';

/* ------------------------------- compression ------------------------------ */

export {
  BrotliCompressor,
  CompressorRegistry,
  GzipCompressor,
  Lz4Compressor,
  createBuiltinCompressor,
  noopCompressor,
  type BrotliCompressorOptions,
  type GzipCompressorOptions,
} from './compression/compression.js';

/* --------------------------------- plugins -------------------------------- */

export { PluginHost, type PluginHostOptions } from './plugins/plugin.js';
export {
  LoggerPlugin,
  type Logger,
  type LoggerPluginOptions,
  type LogLevel,
} from './plugins/builtin/loggerPlugin.js';
export { MetricsPlugin, type MetricsPluginOptions } from './plugins/builtin/metricsPlugin.js';

/* --------------------------- metrics and events --------------------------- */

export {
  LatencyRecorder,
  MetricsCollector,
  type CacheCounters,
  type CounterName,
  type MetricsCollectorOptions,
} from './metrics/metrics.js';
export { CacheEventEmitter } from './events/events.js';

/* --------------------------------- errors --------------------------------- */

export {
  CacheClosedError,
  CacheError,
  CacheErrorCode,
  CircuitOpenError,
  CompressionError,
  ConfigurationError,
  LockTimeoutError,
  PluginError,
  RedisConnectionError,
  SerializationError,
  TimeoutError,
  toCacheError,
  type CacheErrorCodeValue,
  type CacheErrorContext,
} from './errors/index.js';

/* -------------------------------- utilities ------------------------------- */

export { KeyBuilder, type KeyBuilderOptions } from './utils/keys.js';
export { LruMap, type EvictionReason, type LruMapOptions } from './utils/lru.js';
export {
  CircuitBreaker,
  type CircuitBreakerOptions,
  type CircuitBreakerSnapshot,
  type CircuitState,
} from './utils/circuitBreaker.js';
export {
  DEFAULT_RETRY_POLICY,
  computeBackoff,
  retry,
  type BackoffStrategy,
  type RetryPolicy,
} from './utils/retry.js';
export { SingleFlight } from './utils/singleFlight.js';
export { ManualClock, startTimer, systemClock, type Clock } from './utils/time.js';
export {
  formatDuration,
  jitterTtl,
  parseDuration,
  resolveTtl,
  type Duration,
} from './utils/ttl.js';

/* ---------------------------------- types --------------------------------- */

export type {
  AfterDeleteContext,
  AfterGetContext,
  AfterSetContext,
  BeforeGetContext,
  BeforeGetHookResult,
  BeforeSetContext,
  BeforeSetHookResult,
  BulkSetEntry,
  CacheApi,
  CacheEntry,
  CacheEventMap,
  CacheEventName,
  CacheHealth,
  CacheOperationKind,
  CachePlugin,
  CacheReadResult,
  CacheRouter,
  CacheStore,
  CacheTier,
  ClusterHealth,
  ClusterRole,
  CodecRegistry,
  Compressor,
  DeleteContext,
  DeleteOptions,
  ErrorContext,
  GetOptions,
  InvalidationBus,
  InvalidationMessage,
  InvalidationType,
  LatencySnapshot,
  LockHandle,
  LockOptions,
  LockProvider,
  MetricsSnapshot,
  PluginContext,
  RoutableConnection,
  RoutingContext,
  RoutingStrategyName,
  Serializer,
  SetOptions,
  StoreContext,
  SyncCacheStore,
  WrapOptions,
} from './types/interfaces.js';

export type {
  BuiltinCompression,
  BuiltinSerializer,
  CacheConfig,
  CircuitBreakerConfig,
  ClusterConfig,
  ClusterNode,
  CompressionConfig,
  InvalidationConfig,
  LockConfig,
  MemoryConfig,
  ResolvedTimings,
  SerializationConfig,
  StaleConfig,
} from './types/config.js';
