# Configuration

Every option accepted by `createCache()`, with its default and the reasoning behind it.

All options are optional. `createCache()` with no arguments gives a working memory-only cache with a 5-minute TTL.

---

## Identity and keys

```ts
createCache({
  name: 'api-cache',
  namespace: 'api',
  version: 'v1',
  keySeparator: ':',
  hashTags: false,
});
```

| Option         | Default   | Notes                                                                                                                                   |
| -------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `name`         | `'cache'` | Appears in events, logs and errors. Set it when you run more than one cache.                                                            |
| `namespace`    | —         | Prefixes every key. Set this whenever anything else shares the Redis instance.                                                          |
| `version`      | —         | Second key segment. Bump it to orphan every previously written key at once.                                                             |
| `keySeparator` | `':'`     | The Redis convention. Change only if your keys already contain colons meaningfully.                                                     |
| `hashTags`     | auto      | Wraps internal key suffixes in `{}` so multi-key operations work on Redis Cluster. Enabled automatically when any cluster uses `nodes`. |
| `instanceId`   | auto      | Identity of this process in the invalidation mesh. Auto-generated as `host:pid:random`.                                                 |

Key layout: `<namespace>:<version>:<key>` — `tenant-a:v2:user:1`. Omitted segments collapse cleanly.

**On `version`:** this is how you ship a breaking change to a cached shape without a flush. Deploy with `version: 'v2'`; every `v1` key becomes unreachable and expires on its own schedule. No `FLUSHDB`, no cold-start thundering herd from a full flush.

---

## TTL

```ts
createCache({
  ttl: '5m',
  ttlJitter: 0.05,
});
```

| Option      | Default | Notes                                                                |
| ----------- | ------- | -------------------------------------------------------------------- |
| `ttl`       | `'5m'`  | Default lifetime for `set` and `wrap` when no per-call TTL is given. |
| `ttlJitter` | `0.05`  | Randomises each TTL by ±5%.                                          |

Accepted duration forms: `1000` (ms), `'500ms'`, `'30s'`, `'5m'`, `'2h'`, `'7d'`, `'1w'`, compound `'1h30m'` / `'2d 12h'`, and `'never'` / `0` for no expiry.

Malformed durations throw rather than falling back to a default. A typo like `'10 minutes!'` silently caching for five minutes is the kind of bug that surfaces weeks later as an unexplained hit-rate regression.

**On jitter:** a batch of keys written together — a cache warm-up, a bulk import — would otherwise all expire in the same millisecond, producing a synchronised stampede at the source. Set `0` only if you need exactly reproducible expiry in tests.

---

## Memory tier (L1)

```ts
createCache({
  memory: {
    enabled: true,
    max: 10_000,
    maxBytes: 0,
    ttl: '30s',
    clone: false,
    sizeOf: undefined,
  },
});
```

| Option     | Default            | Notes                                                                                                                    |
| ---------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------ |
| `enabled`  | `true`             | `false` gives a Redis-only cache.                                                                                        |
| `max`      | `10_000`           | Maximum entries before LRU eviction. `0` disables the count limit.                                                       |
| `maxBytes` | `0`                | Approximate byte ceiling. `0` disables size accounting entirely, which avoids paying for a size estimate on every write. |
| `ttl`      | `min(ttl, 30s)`    | L1 lifetime.                                                                                                             |
| `clone`    | `false`            | Deep-clone on read and write via `structuredClone`.                                                                      |
| `sizeOf`   | built-in estimator | Custom size function. Only called when `maxBytes > 0`.                                                                   |

**On `ttl`:** keep it short — 10 to 60 seconds. L1 is a de-duplication buffer for hot keys, not a second source of truth, and its TTL is the safety net if a pub/sub invalidation is ever dropped. It bounds how long any instance can serve something it should have discarded. The L1 TTL is always capped at the remote expiry, never extended past it.

**On `clone`:** off by default because it is the single largest cost you can add to an L1 hit. Turn it on if callers mutate cached objects — otherwise one caller's mutation silently corrupts the entry for every other caller in the process. If your code treats cached values as immutable, leave it off.

**Sizing `max`:** L1 holds decoded JavaScript objects, so a 10,000-entry cache of 2 KB objects is roughly 20 MB of live heap before V8 overhead. Use `maxBytes` if your values vary wildly in size.

---

## Clusters

```ts
createCache({
  clusters: {
    primary: {
      role: 'primary',
      host: 'redis-primary.internal',
      port: 6379,
      region: 'eu-west-1',
      weight: 1,
    },
    replica: { role: 'replica', url: 'redis://redis-replica.internal:6379' },
  },
});
```

Exactly one connection source per cluster is required — `driver`, `client`, `nodes`, `url`, or `host`. Supplying none throws at construction rather than failing on the first cache call.

| Option                                 | Default              | Notes                                                                                |
| -------------------------------------- | -------------------- | ------------------------------------------------------------------------------------ |
| `role`                                 | `'primary'`          | Free-form. Built-in strategies look for `primary` and `replica`.                     |
| `region`                               | —                    | Used by `read-nearest`.                                                              |
| `weight`                               | `1`                  | Tiebreaker among equal candidates.                                                   |
| `url`                                  | —                    | `redis://` or `rediss://`.                                                           |
| `host` / `port`                        | `127.0.0.1:6379`     | Standalone connection.                                                               |
| `db` / `username` / `password` / `tls` | —                    | Standard connection settings.                                                        |
| `nodes`                                | —                    | Node list for Redis Cluster. Presence switches the driver and enables hash tags.     |
| `options`                              | —                    | Merged verbatim into the ioredis constructor.                                        |
| `client`                               | —                    | An existing ioredis instance. **Never closed by the cache** — lifecycle stays yours. |
| `driver`                               | —                    | A custom `CacheDriver`. The seam used by tests and future adapters.                  |
| `readOnly`                             | `role === 'replica'` | Rejects writes routed here.                                                          |
| `pingIntervalMs`                       | `15_000`             | Latency probe interval for `read-nearest`. `0` disables.                             |
| `retry` / `circuitBreaker`             | inherit              | Per-cluster overrides.                                                               |

Connections are **lazy**: nothing opens a socket until the first operation or an explicit `connect()`. Startup cannot be blocked by a Redis that is slow to accept connections.

The exception is the invalidation subscriber, which connects eagerly. An instance that has not yet subscribed will serve L1 entries another instance has already invalidated, and "the cache was briefly incoherent at boot" is a genuinely hard bug to diagnose. Set `invalidation.enabled: false` to defer.

---

## Routing

```ts
createCache({
  routing: 'write-primary-read-replica',
  region: process.env.AWS_REGION,
});
```

| Strategy                     | Reads                                 | Writes                 |
| ---------------------------- | ------------------------------------- | ---------------------- |
| `read-primary`               | primary first, replicas as failover   | primary                |
| `read-replica`               | replicas first, primary last          | primary                |
| `read-nearest`               | same region, then lowest measured RTT | primary                |
| `write-primary`              | primary first                         | primary                |
| `write-all`                  | primary first                         | every writable cluster |
| `write-primary-read-replica` | replicas first                        | primary                |

Default: `write-primary-read-replica` when any replica is configured, otherwise `read-primary`.

Also accepts a ready-made `CacheRouter`, or a **factory** receiving the live cluster registry:

```ts
routing: (registry) => ({
  name: 'by-key-shard',
  selectRead:  (ctx) => [registry.require(shardFor(ctx.key))],
  selectWrite: (ctx) => [registry.require(shardFor(ctx.key))],
}),
```

The factory form exists because a router must return the cache's _own_ connection objects, which are constructed during `createCache()` — a caller has no other way to reach them.

---

## Serialization

```ts
createCache({
  serialization: {
    serializer: 'json',
    additional: [],
  },
});
```

| Option       | Default  | Notes                                              |
| ------------ | -------- | -------------------------------------------------- |
| `serializer` | `'json'` | `'json'`, `'msgpack'`, or a `Serializer` instance. |
| `additional` | `[]`     | Extra serializers registered for **reading only**. |

**JSON (default)** round-trips `Date`, `Map`, `Set`, `BigInt`, `RegExp`, `URL`, `Buffer` and non-finite numbers. Plain `JSON.stringify` silently degrades all of these, and since `wrap()` must return the same shape whether it hit or missed, that degradation is a correctness bug rather than a limitation. Use `new JsonSerializer({ plain: true })` when other services — possibly in other languages — read the same keys, or when you know values are plain and want the ~2× encode speedup.

**MessagePack** wins on integers, booleans and binary. Floats are a flat nine bytes and can be _larger_ than their decimal text form, and `Map`/`Set`/`BigInt` are not preserved. Requires `@msgpack/msgpack`.

**Migrating serializers** is a two-deploy operation:

```ts
// Deploy 1: read both, still write JSON
serialization: { serializer: 'json', additional: [new MsgpackSerializer()] }

// Deploy 2: write msgpack, still read JSON
serialization: { serializer: 'msgpack', additional: [jsonSerializer] }
```

At no point is there a window where a running process cannot decode what another wrote.

---

## Compression

```ts
createCache({
  compression: {
    enabled: false,
    algorithm: 'gzip',
    threshold: 1024,
    additional: [],
  },
});
```

| Algorithm | Speed   | Ratio   | Notes                                                                          |
| --------- | ------- | ------- | ------------------------------------------------------------------------------ |
| `gzip`    | good    | good    | Level 6. The safe default; runs on libuv's threadpool.                         |
| `brotli`  | slower  | best    | Quality 4, not the archival default of 11, which has no place on a write path. |
| `lz4`     | fastest | weakest | Pure JS, so it runs _on_ the event loop. Requires `lz4js`.                     |

**On `threshold`:** below roughly a kilobyte, compression reliably makes payloads larger once framing is counted, and burns CPU proving it. The compressed form is also discarded if it did not actually shrink the payload, so incompressible data never pays a size penalty.

**Choosing:** if Redis is in the same VPC you are latency-constrained, not bandwidth-constrained — `lz4`, or no compression at all. If you cross an availability zone or store large documents, `gzip` or `brotli` earns its CPU.

All built-in codecs are always registered for _reading_, so changing `algorithm` cannot poison existing entries.

---

## Locking

```ts
createCache({
  lock: {
    enabled: true,
    ttl: '30s',
    timeout: '5s',
    retryDelay: '50ms',
    autoExtend: true,
  },
});
```

| Option       | Default  | Notes                                                                                            |
| ------------ | -------- | ------------------------------------------------------------------------------------------------ |
| `enabled`    | `true`   | `false` removes cross-process stampede protection but keeps in-process coalescing.               |
| `ttl`        | `'30s'`  | Must comfortably exceed the slowest loader.                                                      |
| `timeout`    | `'5s'`   | Maximum wait for another instance to finish.                                                     |
| `retryDelay` | `'50ms'` | Poll interval. A small fixed poll, not backoff — the expected hold time is one loader execution. |
| `autoExtend` | `true`   | Renews at half the TTL while the loader runs.                                                    |

**Sizing `ttl`:** if it expires mid-load a second caller starts duplicate work. `autoExtend` makes this largely self-correcting, but the initial TTL should still exceed your p99 loader latency. A rising `lockTimeouts` metric means loaders are outrunning it.

When no cluster is configured, a process-local mutex is used instead — with one process there is nothing to coordinate across.

---

## Stale-while-revalidate

```ts
createCache({
  stale: {
    enabled: false,
    staleTtl: '30s',
    earlyExpirationBeta: 0,
  },
});
```

| Option                | Default | Notes                                                                |
| --------------------- | ------- | -------------------------------------------------------------------- |
| `enabled`             | `false` | Serve expired-but-recent values while refreshing behind the request. |
| `staleTtl`            | `'30s'` | Extra lifetime past the TTL during which stale values are served.    |
| `earlyExpirationBeta` | `0`     | Probabilistic early refresh (XFetch). `1` is the standard setting.   |

Enable this for any loader expensive enough that its latency would be visible to a user. It converts an expiry-time latency spike into no spike at all: the request that would have paid the reload cost is served immediately from the stale value while one background refresh runs.

`earlyExpirationBeta` addresses the residual problem that every instance flips from fresh to stale at the same instant. It spreads refreshes over time, weighted by how expensive the loader has historically been.

---

## Invalidation

```ts
createCache({
  invalidation: {
    enabled: true,
    channel: 'redis-tiered-cache:invalidation',
    cluster: undefined,
    batchWindow: 0,
    maxBatchSize: 500,
  },
});
```

| Option         | Default                             | Notes                                                               |
| -------------- | ----------------------------------- | ------------------------------------------------------------------- |
| `enabled`      | `true` when a cluster exists        | Disabling means L1 copies go stale independently on every instance. |
| `channel`      | `'redis-tiered-cache:invalidation'` | Change if several unrelated applications share one Redis.           |
| `cluster`      | primary                             | Which cluster carries pub/sub traffic.                              |
| `batchWindow`  | `0`                                 | Coalesce broadcasts over this window. `0` publishes immediately.    |
| `maxBatchSize` | `500`                               | Flush early when a batch fills.                                     |

`batchWindow` trades coherence latency for message volume. Under write-heavy load a 10–50 ms window sharply reduces publish traffic; the cost is that peers keep stale L1 entries for that much longer. Buffered messages are flushed on `close()`.

---

## Resilience

```ts
createCache({
  retry: {
    retries: 2,
    strategy: 'exponential-jitter',
    minDelayMs: 20,
    maxDelayMs: 500,
    factor: 2,
  },
  circuitBreaker: {
    enabled: true,
    failureThreshold: 5,
    successThreshold: 2,
    resetTimeout: '10s',
    rollingWindow: '30s',
  },
  timeout: '1s',
  failOpen: true,
});
```

| Option                            | Default                | Notes                                                  |
| --------------------------------- | ---------------------- | ------------------------------------------------------ |
| `retry.retries`                   | `2`                    | Retries _after_ the initial attempt.                   |
| `retry.strategy`                  | `'exponential-jitter'` | The only one you should use in production — see below. |
| `circuitBreaker.failureThreshold` | `5`                    | Failures within the rolling window before opening.     |
| `circuitBreaker.successThreshold` | `2`                    | Successful probes in half-open before closing.         |
| `circuitBreaker.resetTimeout`     | `'10s'`                | How long to stay open before admitting a probe.        |
| `circuitBreaker.rollingWindow`    | `'30s'`                | Window over which failures are counted.                |
| `timeout`                         | `'1s'`                 | Per-operation deadline. `0` disables.                  |
| `failOpen`                        | `true`                 | Resolve Redis failures as misses instead of throwing.  |

**On `exponential-jitter`:** plain exponential backoff synchronises retries across a fleet — every instance that saw the same failure retries at the same instant, producing the exact thundering herd the backoff was meant to prevent. Full jitter samples uniformly over the window. The unjittered variants exist for deterministic tests.

**On `timeout`:** applies per operation, not per command. Cursor-based operations (`clear`, `invalidateTag`) are deliberately exempt — a tag with a million members legitimately takes longer than a per-command deadline, and bounding it would make large tags permanently un-invalidatable.

**On `failOpen`:** leave it `true` unless a stale-free guarantee genuinely outranks availability. Setting `false` means a Redis blip becomes a user-visible error even though your database is healthy.

---

## Metrics and plugins

```ts
createCache({
  metrics: { enabled: true, sampleSize: 1024 },
  plugins: [new LoggerPlugin(), new MetricsPlugin({ report })],
});
```

| Option               | Default | Notes                                                         |
| -------------------- | ------- | ------------------------------------------------------------- |
| `metrics.enabled`    | `true`  | The cost is a few integer increments.                         |
| `metrics.sampleSize` | `1024`  | Latency reservoir size per series.                            |
| `plugins`            | `[]`    | Registered at construction; `onInit` runs during `connect()`. |

Latency percentiles are computed over a fixed-size ring of recent samples, not over all time — which is what you want operationally, since a p99 polluted by a deploy six hours ago tells you nothing about now.

Plugins are not free: each registered hook costs an async dispatch on the relevant path. Register what you use.

---

## Testing

```ts
createCache({
  clock: new ManualClock(), // deterministic TTL tests
  clusters: {
    primary: { driver: myFakeDriver }, // no server required
  },
});
```

`clock` injects a controllable time source so TTL and staleness behaviour can be tested without fake timers or real waiting. `driver` accepts any `CacheDriver` implementation — this is how the package's own suite runs 273 tests against simulated multi-instance topologies in under two seconds.
