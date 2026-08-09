# API reference

Every method returned by `createCache()`. All are `async` unless noted.

Generics are **per call**, not per instance: one cache typically holds many value shapes, and `Cache<User>` would push you toward a cache-per-type explosion. `get<User>('user:1')` keeps inference where the key and the type actually correlate.

---

## Reads

### `get<T>(key, options?): Promise<T | undefined>`

Reads a value. Consults L1, then Redis, populating L1 from an L2 hit.

```ts
const user = await cache.get<User>('user:1');
if (!user) {
  /* miss */
}
```

Returns `undefined` on a miss **and** on a Redis failure when `failOpen` is true. Use `getWithMeta` if you need to distinguish them.

### `getWithMeta<T>(key, options?): Promise<CacheReadResult<T>>`

```ts
const { value, hit, tier, stale, entry } = await cache.getWithMeta<User>('user:1');
// tier: 'memory' | 'redis' | undefined
// stale: true when served past its fresh window
// entry: { value, tags, createdAt, freshUntil, expiresAt }
```

### `getMany<T>(keys, options?): Promise<Map<string, T>>`

L1 is checked per key; everything still missing is fetched in **one** `MGET`.

```ts
const products = await cache.getMany<Product>(['p:1', 'p:2', 'p:3']);
products.get('p:1'); // Product | undefined
```

The map contains only keys that were found — a miss is simply absent, which reads the same at the call site as an explicit `undefined` but carries less noise.

### `exists(key, options?): Promise<boolean>`

Checks L1 first, then Redis. Does not populate L1 — an existence check should not evict a hot entry to cache a value the caller never asked for.

---

## Writes

### `set<T>(key, value, options?): Promise<void>`

Writes to Redis, then L1, then broadcasts an invalidation.

```ts
await cache.set('user:1', user, {
  ttl: '10m',
  tags: ['users', 'org:7'],
  memoryTtl: '30s',
  skipMemory: false,
  skipRedis: false,
  silent: false,
});
```

| Option               | Effect                                                                         |
| -------------------- | ------------------------------------------------------------------------------ |
| `ttl`                | Lifetime. Falls back to the configured default.                                |
| `staleTtl`           | Extra lifetime during which the value is served while refreshing.              |
| `tags`               | Tag membership for grouped invalidation.                                       |
| `memoryTtl`          | L1 lifetime, independent of the Redis TTL. Always capped at the remote expiry. |
| `skipMemory`         | Do not write to L1. Useful for large values you never want resident.           |
| `skipRedis`          | Do not write to Redis. Effectively a process-local entry.                      |
| `silent`             | Suppress the invalidation broadcast.                                           |
| `cluster`            | Pin to a named cluster, bypassing the router.                                  |
| `timeout` / `signal` | Per-call deadline and cancellation.                                            |

**On `silent`:** peers keep their existing L1 copies. Correct for cache warming that must not disturb live traffic; incorrect for anything that changes a value other instances may be serving.

### `setMany<T>(entries, options?): Promise<void>`

```ts
await cache.setMany([
  { key: 'p:1', value: one, ttl: '1h', tags: ['products'] },
  { key: 'p:2', value: two },
]);
```

Writes are pipelined in batches, tag members are grouped so one `SADD` carries every key sharing a tag, and a single broadcast covers the whole batch.

### `touch(key, ttl?, options?): Promise<boolean>`

Extends a TTL without rewriting the value. Resolves `false` if the key does not exist. Extends both the hard expiry and the fresh window, so a touched entry is genuinely fresh rather than immediately stale.

---

## Read-through

### `wrap<T>(key, loader, options?): Promise<T>`

The central API. On a miss, exactly one caller across the fleet executes `loader`.

```ts
const user = await cache.wrap(`user:${id}`, () => db.users.findById(id), {
  ttl: '10m',
  tags: ['users', `user:${id}`],
  shouldCache: (u) => u !== null,
  forceRefresh: false,
  lockTimeout: '5s',
  onLockTimeout: 'run',
});
```

Accepts every `set` option, plus:

| Option          | Default          | Effect                                                                         |
| --------------- | ---------------- | ------------------------------------------------------------------------------ |
| `shouldCache`   | cache everything | Return `false` to skip caching a particular result.                            |
| `forceRefresh`  | `false`          | Bypass any cached value and run the loader. Also skips the post-lock re-check. |
| `lockTimeout`   | `lock.timeout`   | How long to wait for another instance to populate the key.                     |
| `onLockTimeout` | `'run'`          | `'run'` executes the loader anyway; `'throw'` raises `LockTimeoutError`.       |

**On `shouldCache`:** "no result" is often not worth caching — an empty search result is cheap to recompute and expensive to serve wrongly. Negative caching remains available by returning `true`.

**On `onLockTimeout`:** the default favours availability, because a brief duplicate load beats a failed request. Choose `'throw'` when the loader is genuinely expensive or has side effects.

Loader errors propagate and are **not** cached.

---

## Invalidation

### `delete(key, options?): Promise<boolean>`

### `deleteMany(keys, options?): Promise<number>`

Removes from both tiers and broadcasts. `deleteMany` batches the Redis deletes and sends one broadcast.

### `invalidateTag(tag, options?): Promise<number>`

### `invalidateTags(tags, options?): Promise<number>`

Removes every key carrying the tag, on every instance. Resolves to the number removed.

```ts
await cache.set('user:1', user, { tags: ['users'] });
await cache.set('user:2', other, { tags: ['users'] });

await cache.invalidateTag('users'); // 2
```

The tag index is walked with SSCAN and deleted in batches, so a tag with a million members never blocks the server.

### `clear(options?): Promise<void>`

Removes every key in this cache's namespace and version, using SCAN. **Never issues `FLUSHDB`** — namespaced caches routinely share a Redis instance with sessions, queues and rate limiters, and `clear()` must not be capable of destroying them.

---

## Counters

### `increment(key, delta?, options?): Promise<number>`

### `decrement(key, delta?, options?): Promise<number>`

```ts
await cache.increment('views:home'); // 1
await cache.increment('views:home', 5); // 6
await cache.decrement('inventory:sku-1', 2);
await cache.increment('daily', 1, { ttl: '1d' });
```

Atomic in Redis. The TTL is applied only when the key had none — reapplying it on every increment would make a hot counter immortal.

Counters deliberately **bypass L1**: a process-local copy of a shared counter is stale the instant another process increments it. The local entry is invalidated rather than updated.

Readable through `get`:

```ts
const views = await cache.get<number>('views:home');
```

---

## Views and lifecycle

### `namespace(namespace, version?): CacheApi`

A view over the same connections with a different key prefix.

```ts
const tenant = cache.namespace(`tenant-${id}`);
await tenant.set('user:1', user); // → 'tenant-42:user:1'
```

Shares the connection pool, L1 map, metrics collector and pub/sub subscription — so a multi-tenant service can hold one cache per tenant without one connection per tenant. Closing a child does not tear down the parent's infrastructure.

### `connect(): Promise<void>`

Opens connections eagerly and waits for background start-up (pub/sub subscription, plugin `onInit`). Optional — operations connect on demand — but useful for failing fast at boot.

### `close(): Promise<void>`

Flushes buffered invalidations, closes the subscriber, stops timers and releases connections. Idempotent. Call it from your `SIGTERM` handler.

Clients supplied via `clusters.<name>.client` are **not** closed — their lifecycle stays yours.

After `close()`, every operation rejects with `CacheClosedError`.

---

## Plugins and events

### `use(plugin): this`

```ts
cache.use(new LoggerPlugin()).use(new MetricsPlugin({ report }));
```

Registering a duplicate name throws.

### `on / once / off(event, listener): this`

```ts
cache.on('hit', ({ key, tier, stale, durationMs }) => {
  /* … */
});
cache.on('error', ({ operation, key, error }) => {
  /* … */
});
```

| Event                            | Payload                            |
| -------------------------------- | ---------------------------------- |
| `hit`                            | `{ key, tier, stale, durationMs }` |
| `miss`                           | `{ key, durationMs }`              |
| `memory-hit`                     | `{ key, stale }`                   |
| `redis-hit`                      | `{ key, stale, cluster }`          |
| `set`                            | `{ key, ttlMs, tags, durationMs }` |
| `delete`                         | `{ keys, deleted }`                |
| `clear`                          | `{ namespace, deleted }`           |
| `touch`                          | `{ key, ttlMs }`                   |
| `error`                          | `{ operation, key?, error }`       |
| `lock`                           | `{ key, token, waitedMs }`         |
| `unlock`                         | `{ key, token, heldMs }`           |
| `lock-timeout`                   | `{ key, waitedMs }`                |
| `refresh`                        | `{ key, reason }`                  |
| `invalidate`                     | `{ keys, tags, remote }`           |
| `circuit-open` / `circuit-close` | `{ cluster }`                      |
| `connect` / `disconnect`         | `{ cluster }`                      |

An `error` event with no listener never throws — a cache is expected to degrade, not crash the process. A listener that throws is contained and reported rather than failing the operation that emitted it.

---

## Observability

### `metrics(): MetricsSnapshot`

```ts
const m = cache.metrics();
```

| Field                                         | Meaning                                                              |
| --------------------------------------------- | -------------------------------------------------------------------- |
| `hits` / `misses`                             | Total lookups by outcome.                                            |
| `memoryHits` / `redisHits`                    | Which tier answered.                                                 |
| `dbHits`                                      | Loader executions — requests that reached the source.                |
| `coalesced`                                   | Requests that joined an in-flight load instead of running their own. |
| `sets` / `deletes` / `errors`                 | Operation counts.                                                    |
| `locksAcquired` / `lockTimeouts`              | Distributed lock outcomes.                                           |
| `staleServed` / `backgroundRefreshes`         | Stale-while-revalidate activity.                                     |
| `invalidationsSent` / `invalidationsReceived` | Pub/sub volume.                                                      |
| `circuitOpens`                                | Breaker trips.                                                       |
| `hitRate` / `memoryHitRate`                   | Derived ratios; `0` with no traffic.                                 |
| `latency.{get,set,loader,lockWait}`           | `{ count, meanMs, p50Ms, p95Ms, p99Ms, maxMs }`.                     |
| `uptimeMs` / `collectedAt`                    | Snapshot context.                                                    |

Percentiles are computed over a bounded ring of recent samples, not over all time.

**What to alert on:** a falling `hitRate` (TTLs too short, or invalidation too aggressive); a rising `lockTimeouts` (loaders outrunning `lock.ttl`); any sustained `circuitOpens` (Redis is unhealthy); `errors` climbing while `hits` stays flat (failing open, silently).

### `health(): Promise<CacheHealth>`

```ts
const { healthy, clusters, memory } = await cache.health();
// clusters[]: { name, role, region, status, circuit, latencyMs }
// status: 'ready' | 'connecting' | 'degraded' | 'offline'
```

Suitable for a readiness probe — though with `failOpen: true` a degraded cache is not a reason to fail readiness, since the service still serves correct responses from the source of truth.

---

## Errors

Every error extends `CacheError` and carries a stable `code`. Branch on `code` rather than `instanceof`: it survives bundling, duplicated copies of the package in a dependency tree, and structured-clone across worker threads.

```ts
import { CacheError, CacheErrorCode } from 'redis-tiered-cache';

try {
  await cache.wrap('k', loader, { onLockTimeout: 'throw' });
} catch (error) {
  if (CacheError.isCacheError(error) && error.code === CacheErrorCode.LOCK_TIMEOUT) {
    // another instance is loading it
  }
}
```

| Class                  | Code                         | Raised when                              |
| ---------------------- | ---------------------------- | ---------------------------------------- |
| `CacheError`           | `ERR_CACHE`                  | Generic or unclassified.                 |
| `SerializationError`   | `ERR_CACHE_SERIALIZATION`    | A value could not be encoded or decoded. |
| `CompressionError`     | `ERR_CACHE_COMPRESSION`      | Compression or decompression failed.     |
| `RedisConnectionError` | `ERR_CACHE_REDIS_CONNECTION` | Transport-level failure.                 |
| `LockTimeoutError`     | `ERR_CACHE_LOCK_TIMEOUT`     | Lock not acquired within the window.     |
| `PluginError`          | `ERR_CACHE_PLUGIN`           | A plugin hook threw. Carries `.plugin`.  |
| `CircuitOpenError`     | `ERR_CACHE_CIRCUIT_OPEN`     | Rejected without being attempted.        |
| `ConfigurationError`   | `ERR_CACHE_CONFIGURATION`    | Invalid configuration.                   |
| `TimeoutError`         | `ERR_CACHE_TIMEOUT`          | Operation exceeded its deadline.         |
| `CacheClosedError`     | `ERR_CACHE_CLOSED`           | Used after `close()`.                    |

Every error carries `context` (key, cluster, operation) and preserves the original via the native `cause`. `toJSON()` gives a log-safe plain object.

---

## Exported building blocks

Beyond `createCache` and `CacheManager`, the internals are exported so you can compose your own:

**Stores** — `MemoryStore`, `RedisStore`
**Drivers** — `CacheDriver` (interface), `IoRedisDriver`, `createDriverFromConfig`, `ClusterConnection`, `ClusterRegistry`
**Routing** — `StrategyRouter`, `createRouter`, `createNearestStrategy`, `readPrimaryStrategy`, `readReplicaStrategy`, `writePrimaryStrategy`, `writeAllStrategy`
**Locking** — `RedisLockProvider`, `MemoryLockProvider`
**Invalidation** — `RedisInvalidationBus`, `NoopInvalidationBus`
**Codecs** — `JsonSerializer`, `MsgpackSerializer`, `SerializerRegistry`, `ValueCodec`, `GzipCompressor`, `BrotliCompressor`, `Lz4Compressor`, `CompressorRegistry`
**Plugins** — `PluginHost`, `LoggerPlugin`, `MetricsPlugin`
**Utilities** — `KeyBuilder`, `LruMap`, `CircuitBreaker`, `SingleFlight`, `retry`, `parseDuration`, `ManualClock`

Everything is a named export and the package is `sideEffects: false`, so a bundler drops what you do not import.
