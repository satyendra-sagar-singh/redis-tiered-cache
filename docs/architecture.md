# Architecture

This document explains how the package is put together and, more importantly, _why_ — the alternatives that were considered and the reasons they were not chosen. If you are extending the package or debugging behaviour that surprised you, start here.

## Contents

- [Layering](#layering)
- [The driver seam](#the-driver-seam)
- [The read path](#the-read-path)
- [The write path](#the-write-path)
- [Cache stampede protection](#cache-stampede-protection)
- [Distributed locking](#distributed-locking)
- [Cross-instance invalidation](#cross-instance-invalidation)
- [Tag invalidation](#tag-invalidation)
- [Multi-cluster routing](#multi-cluster-routing)
- [Failure handling](#failure-handling)
- [The storage format](#the-storage-format)
- [Consistency model](#consistency-model)

---

## Layering

```
┌──────────────────────────────────────────────────────────────┐
│ createCache()  — the composition root                        │
│ The only place that decides which implementation satisfies    │
│ which interface. Everything else receives collaborators.      │
└───────────────────────────┬──────────────────────────────────┘
                            │
┌───────────────────────────▼──────────────────────────────────┐
│ Cache — orchestration only                                    │
│ Which tier to consult, when to lock, what to broadcast,       │
│ which hooks to run. Constructs nothing.                       │
└───┬───────────────┬──────────────┬─────────────┬─────────────┘
    │               │              │             │
┌───▼──────┐  ┌─────▼──────┐  ┌────▼─────┐  ┌────▼──────┐
│ Memory   │  │ RedisStore │  │ Lock     │  │ Plugin    │
│ Store    │  │            │  │ Provider │  │ Host      │
│ (L1)     │  │ (L2)       │  │          │  │           │
└──────────┘  └─────┬──────┘  └────┬─────┘  └───────────┘
                    │              │
              ┌─────▼──────────────▼─────┐
              │ CacheRouter               │
              └─────────────┬─────────────┘
                            │
              ┌─────────────▼─────────────┐
              │ ClusterConnection          │
              │ timeout → breaker → retry  │
              └─────────────┬─────────────┘
                            │
              ┌─────────────▼─────────────┐
              │ CacheDriver (interface)    │
              └─────────────┬─────────────┘
                            │
        ┌───────────────────┼───────────────────┐
   ┌────▼─────┐      ┌──────▼──────┐     ┌──────▼──────┐
   │ ioredis  │      │ in-memory   │     │ your own    │
   └──────────┘      └─────────────┘     └─────────────┘
```

Two properties keep this from collapsing into a god object:

**`Cache` constructs nothing.** Every collaborator arrives through `CacheDependencies`. That is what makes each one substitutable in tests and what confines all wiring logic to one file.

**Each layer knows only the one below it.** `RedisStore` knows about routing but not about L1, plugins or locks. `ClusterConnection` knows about resilience but not about cache semantics. The driver knows about Redis but nothing about caching.

---

## The driver seam

The single most consequential decision in the package.

`CacheDriver` is **not** a RESP command surface. It exposes the capabilities the cache needs, with the semantics it needs:

```ts
interface CacheDriver {
  get(key): Promise<Buffer | null>;
  set(key, value, { ttlMs, ifNotExists }): Promise<boolean>;
  delIfEqual(key, token): Promise<boolean>; // compare-and-delete
  pexpireIfEqual(key, token, ttlMs): Promise<boolean>;
  incrBy(key, delta, ttlMs): Promise<number>; // TTL only on first write
  scan(pattern, count): AsyncIterable<string[]>;
  createSubscriber(): Promise<DriverSubscriber>;
  // …
}
```

`delIfEqual` is compare-and-swap; on a real server it happens to be Lua. That detail lives in the ioredis adapter, not in core.

**What this buys:**

1. Core code cannot accidentally depend on ioredis-specific argument quirks.
2. Almost the whole suite — stampede protection, distributed locking, pub/sub invalidation across simulated instances, cluster failover, circuit breaking — runs against an in-memory driver with no server, no ports and no cleanup: 273 tests in ~1.6 s. Only the 18 integration tests need a real server.
3. Adding a node-redis or Valkey adapter is a new file, not a refactor.

**The alternative** — typing against `import type { Redis } from 'ioredis'` — makes ioredis a hard compile-time dependency of the package, breaks builds without optional peers installed, and makes every test require a live server.

Cluster-mode awkwardness is absorbed here too. `MGET` across hash slots is a `CROSSSLOT` error, so on a cluster the adapter rewrites it as a pipeline of `GET`s that ioredis routes per key. Callers see identical semantics either way.

---

## The read path

```
get(key)
  │
  ├─ plugin beforeGet  ─── may short-circuit ──▶ return
  │
  ├─ L1 MemoryStore
  │    │
  │    └─ hit ──▶ metrics, events ──▶ return          (~0.5 µs)
  │
  ├─ L2 RedisStore
  │    │
  │    ├─ router.selectRead() → ordered candidates
  │    ├─ walk candidates, moving on when one *errors*
  │    ├─ decode envelope
  │    ├─ populate L1
  │    └─ hit ──▶ return
  │
  ├─ miss
  │
  └─ plugin afterGet
```

**Failover on error, not on miss.** A miss is a valid answer from a healthy cluster. Re-querying every remaining cluster on every miss would multiply read cost by the cluster count precisely when the cache is cold — the moment it is already under most pressure.

**L1 stores decoded values, not bytes.** No deserialization on a hit, which for a large object is often a larger cost than the network round trip. The trade-off is that callers share references; `memory.clone: true` deep-clones on read and write when callers mutate cached objects.

**Reads never write to Redis.** Populating L1 from an L2 hit is a local operation. Nothing on the read path touches the network beyond the read itself.

---

## The write path

```
set(key, value)
  │
  ├─ plugin beforeSet ─── may transform value / ttl / tags, or skip
  ├─ resolve TTL, apply ±5% jitter
  ├─ build envelope { value, tags, createdAt, freshUntil, expiresAt }
  │
  ├─ Redis  ◀── written FIRST
  │    ├─ SET key payload PX ttl
  │    └─ SADD tag-index members (pipelined)
  │
  ├─ L1 (TTL capped at the remote expiry)
  │
  ├─ PUBLISH invalidation ──▶ every other instance drops its L1 copy
  │
  └─ plugin afterSet
```

**Why Redis first.** It is the shared source of truth. Populating L1 for a write that then failed remotely would leave this process serving a value no other instance can see — the worst kind of cache bug, because it only reproduces on one pod.

**Why the L1 TTL is capped, never extended.** `populateMemory` uses `min(remoteExpiry, now + memoryTtl)`. A long-lived L1 copy must not outlive the value it mirrors.

**Why TTLs are jittered.** A batch of keys written together would otherwise expire in the same millisecond, producing a synchronised stampede at the source.

---

## Cache stampede protection

The problem: a hot key expires, every concurrent request misses simultaneously, and every one reaches the database. At 5,000 rps across 10 instances that is 5,000 identical queries.

`wrap()` applies four layers:

```
wrap(key, loader)
  │
  1. cache lookup ──── fresh hit ──▶ return
  │
  2. stale hit? ──▶ return stale value NOW
  │                 └─ schedule background refresh (coalesced per key)
  │
  3. SingleFlight (in-process)
  │     500 concurrent local callers → 1 execution
  │
  4. Distributed lock (SET NX PX)
  │     ├─ won  ─▶ re-check Redis ─▶ run loader ─▶ set ─▶ release
  │     └─ lost ─▶ wait, then re-read Redis
  │                 ├─ found ─▶ return
  │                 └─ absent ─▶ onLockTimeout: 'run' (default) | 'throw'
```

**Why 3 before 4.** Coalescing locally first means one Redis lock attempt per _process_ rather than per _request_ — the difference between a lock contended by ten nodes and one contended by ten thousand requests.

**Why the winner re-checks Redis.** Between our miss and winning the lock, the previous holder may have populated the key. Skipping that check would run a redundant loader on every lock handoff. (`forceRefresh` deliberately skips the re-check — otherwise a forced reload would silently turn back into a cache read.)

**Why `onLockTimeout` defaults to `run`.** Availability over efficiency: a brief duplicate load beats a failed request. Switch to `throw` when the loader is genuinely expensive or has side effects.

### Stale-while-revalidate

With `stale.enabled`, an entry has two horizons:

```
   written                freshUntil                    expiresAt
      │                        │                             │
      ├────────  fresh  ───────┼───── stale, still served ───┤
      │                        │                             │
   return                 return + refresh in background   miss
```

Redis holds the key for `ttl + staleTtl`; `freshUntil` marks the boundary. A request arriving in the stale window is served immediately and triggers exactly one background refresh per key per process.

### Probabilistic early expiration

Even with stale-serving, every instance flips from fresh to stale at the same instant. `earlyExpirationBeta` (XFetch, Vattani et al.) gives each read a small and rising chance of refreshing early:

```
refresh if:  now − delta · beta · ln(random)  ≥  freshUntil
```

`delta` is how long a recompute takes, so expensive loaders start hedging sooner. The mean observed loader latency is used as the estimate — a per-key estimate would be more precise but would mean storing and reading a duration alongside every value.

---

## Distributed locking

`SET lock:<key> <token> PX <ttl> NX`, released with a compare-and-delete.

### Why not Redlock

Redlock coordinates a majority quorum across N independent masters. It is also, as Kleppmann's critique established, not a _correct_ lock under GC pauses and clock drift — it requires a fencing token validated by the protected resource to be safe.

That debate does not apply here because of what this lock protects. The resource is a **cache population**, and the worst case of losing mutual exclusion is that two instances run the same loader and write the same value twice. That is a small efficiency loss, never a correctness violation. Paying for quorum — N round trips per acquire, N per release, plus the operational complexity of independent masters — to eliminate a duplicate database read is a bad trade.

**Do not reuse this as a general-purpose lock** for operations with side effects. Those need real fencing.

### What does hold

- **No deadlocks.** Every lock has a TTL, so a crashed holder cannot block a key forever.
- **No stolen releases.** Release and extend are compare-and-swap against a random token, so a holder whose lock already expired cannot delete the lock now held by someone else.
- **Bounded waiting.** Acquisition gives up after `lock.timeout`, and the caller decides what happens next.
- **Auto-extension.** The lock renews at half its TTL while the loader runs, leaving a full half-TTL of slack for a failed renewal to be retried. If a renewal reveals the lock was lost, renewal stops rather than fighting for a lock it no longer holds.

### Fail-fast when Redis is down

Acquisition distinguishes three outcomes: `acquired`, `taken`, `unavailable`. On `unavailable` it abandons immediately rather than polling for the configured timeout — otherwise every `wrap()` during a Redis outage would stall for the full five seconds, converting a cache outage into an application outage. Collapsing those two failure modes into a boolean is exactly the bug that makes outages look like hangs.

Without any Redis configured, a process-local mutex is used instead: with one process there is by definition nothing to coordinate across.

---

## Cross-instance invalidation

Every mutation publishes a message on a Redis Pub/Sub channel:

```json
{ "t": "set", "o": "web-07:4821:a1b2c3", "k": ["api:v1:user:1"], "ts": 1730000000000 }
```

Field names are single characters because this ships on every write.

Receiving instances apply it to **L1 only**. Redis is the shared source of truth and the publisher already mutated it; re-deleting remotely would multiply every write by the fleet size and race with concurrent legitimate writes.

**Self-filtering.** Each message carries the origin instance id. Without it, a `set` would immediately invalidate the L1 entry the same process just wrote — halving the local hit rate.

### Why broadcast invalidations rather than values

Broadcasting values would keep every instance's L1 warm, but every write would be multiplied by the fleet size in both bandwidth and memory, and every instance would cache keys it may never read. Invalidation messages are a few dozen bytes regardless of value size; the next reader repopulates L1 at the cost of one round trip.

### Delivery guarantees, stated honestly

Redis Pub/Sub is fire-and-forget. A subscriber disconnected at the moment of publish never receives the message. This is a deliberate, bounded risk, and the mitigation is a **short L1 TTL**, which caps how long any instance can serve a value it should have dropped.

If a workload cannot tolerate that window at all, the value does not belong in L1 — use `memory.enabled: false` or per-call `skipMemory`.

Redis Streams with consumer groups would give at-least-once delivery, at the cost of persistence, consumer-group management and much higher latency. For an L1 coherence hint, that is the wrong trade.

### Batching

`invalidation.batchWindow` coalesces broadcasts over a window, bounding message volume under write-heavy load at the cost of that much added coherence latency. Buffered messages are flushed on `close()`, so a graceful shutdown does not strand other instances with stale entries.

---

## Tag invalidation

```
set('user:1', v, { tags: ['users'] })
  ├─ SET  api:v1:user:1  <payload>  PX ttl
  └─ SADD api:v1:__tag:users  api:v1:user:1   (TTL refreshed)

invalidateTag('users')
  ├─ SSCAN api:v1:__tag:users     (cursor — never SMEMBERS)
  ├─ UNLINK members in batches of 500
  ├─ UNLINK the tag index itself
  └─ PUBLISH tag-invalidated ──▶ peers drop matching L1 entries by tag
```

**SSCAN, not SMEMBERS.** A tag covering a hundred thousand keys would return in one reply, blocking the server while it serialises and spiking memory on both ends.

**UNLINK, not DEL.** UNLINK frees memory on a background thread; DEL blocks the server for the duration of the free, which is measurable on large values.

**No reverse index.** The tag Set may contain keys that have already expired. Deleting them is a cheap no-op. Maintaining an exact key→tags index would double the cost of _every write_ to make _rare_ invalidations marginally cheaper. Tag Sets carry their own TTL, so abandoned ones expire on their own.

### Why Sets rather than version counters

The main alternative is tag-version indirection: each tag holds a counter, each value records the counter values at write time, and a read compares them. Invalidation becomes O(1) — just `INCR`.

The cost is that **every read** must also fetch the tag versions. That is an extra round trip (or a larger pipeline) on the hottest path in the system, to make an operation that happens on writes cheaper. Sets keep reads free and pay only on invalidation.

L1 maintains its own in-process tag index, so a `tag-invalidated` broadcast is applied locally without touching Redis.

---

## Multi-cluster routing

`CacheRouter` returns connections for one direction of traffic. Reads and writes are separate strategies because they have genuinely different shapes: a read wants an **ordered preference list** to walk until one answers (failover); a write wants a **fan-out set** whose first member is authoritative. Modelling both as one function forces one of them into the wrong shape.

Two rules apply on top of whatever a strategy decides:

1. An explicit `cluster` in call options always wins — debugging tools and read-your-own-write paths need to pin traffic.
2. Unavailable connections are filtered out **unless every candidate is unavailable**, in which case the full list is returned anyway. An empty list would surface as "no route" instead of the real Redis error, and would prevent the breaker's half-open probe from ever being attempted.

`read-nearest` prefers same-region over lower measured RTT, because RTT is noisy under load while topology is not: a cross-region link that momentarily probes fast is still cross-region. Unprobed connections sort _last_, not first — an unmeasured connection is an unknown quantity.

`write-all` offers no conflict resolution. Concurrent writes to the same key in two regions resolve last-writer-wins per cluster, and the clusters can disagree. Fine when the cache holds derivations of a shared source of truth; not fine when the cache is itself authoritative.

---

## Failure handling

```
   timeout  →  circuit breaker  →  retry  →  driver
```

The ordering is deliberate:

- **The breaker sits outside the retry.** An open circuit rejects instantly instead of burning the whole retry budget first, and one logical operation counts as one failure rather than three.
- **The timeout sits outside everything.** A call's total latency is bounded regardless of how many attempts happen underneath.
- **Timeouts count as breaker failures.** A Redis that hangs is at least as damaging as one that refuses connections.

### Rolling-window failure counting

A consecutive-failure counter is reset by a single lucky success, so a connection flapping at a 50% error rate stays closed indefinitely. Failures are counted in a rolling window instead. A success in the closed state retires one unit of accumulated failure, so a gradually recovering connection walks back from the edge.

### Retries use full jitter

Plain exponential backoff synchronises retries across a fleet — every instance that saw the same failure retries at the same instant, producing the exact thundering herd the backoff was meant to prevent. Full jitter samples uniformly over the window.

### Fail-open

When `failOpen` is true (the default), a Redis failure on a read resolves as a miss. This is the single most important availability property of the package: a cache that throws when its backing store is unreachable converts a degradation into an outage, with every request failing even though the source of truth is perfectly healthy.

---

## The storage format

```
 byte 0      magic          0xC5
 byte 1      format version 0x01
 byte 2      flags          bit0 = compressed
 byte 3      len(serializer name)
 byte 4      len(compressor name)
 bytes 5..   serializer name (ASCII)
 bytes ..    compressor name (ASCII, empty when uncompressed)
 bytes ..    payload = compress(serialize(envelope))
```

The envelope carries `{ value, tags, createdAt, freshUntil, expiresAt }` with single-character keys.

**Why self-describing rather than numeric codec ids.** A rolling deploy means two versions of the application read the same Redis simultaneously. With numeric ids, changing serializer requires every process in the fleet to agree on the id mapping at the same instant — impossible mid-deploy, and the failure mode is silent data corruption rather than a clean error. Embedding codec _names_ costs about ten bytes and makes every payload independently decodable forever.

**Unframed payloads are not an error.** A value without the magic byte is one written by something else — most commonly a counter created by `INCR`, or a key set by another service. It is surfaced as a plain value with no metadata, which is what keeps `increment()` and cross-service key sharing working.

**Compression is decided per value.** Below the threshold (1 KB by default) it is skipped entirely, because compressing a 200-byte payload reliably makes it larger. Above the threshold, the compressed form is kept only if it actually won — incompressible data (already-gzipped blobs, random ids) otherwise pays a size penalty.

---

## Consistency model

Stated plainly, so you can decide whether it fits:

| Property                            | Guarantee                                                                                   |
| ----------------------------------- | ------------------------------------------------------------------------------------------- |
| **Redis (L2)**                      | Strongly consistent per key within a cluster. Last-writer-wins.                             |
| **L1 across instances**             | Eventually consistent, bounded by `memory.ttl`.                                             |
| **Invalidation delivery**           | Best-effort (Pub/Sub). A disconnected subscriber misses messages.                           |
| **Replica reads**                   | Subject to replication lag. A read after a write may miss.                                  |
| **`write-all` across clusters**     | No conflict resolution. Clusters can disagree.                                              |
| **Loader execution under `wrap()`** | Exactly once per key in the common case; at-least-once under lock timeout or Redis failure. |
| **Counters**                        | Atomic in Redis, never cached in L1.                                                        |

The practical summary: this is a **cache**, not a database. Every value must be reconstructible from a source of truth. If losing an entry, or briefly serving one that is a few seconds stale, would be a correctness problem rather than a performance one, that data does not belong here.
