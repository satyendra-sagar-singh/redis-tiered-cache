# Migration guide

Moving to `redis-tiered-cache` from what you probably have now.

The general advice: migrate **one key namespace at a time**, not the whole application at once. Set a distinct `namespace`, run it alongside the existing cache, and cut over when the hit rate looks right. Nothing about this package requires a big-bang migration.

---

## From raw ioredis

The most common starting point: a hand-rolled cache-aside helper.

### Before

```ts
import Redis from 'ioredis';
const redis = new Redis(process.env.REDIS_URL);

async function getUser(id: number): Promise<User> {
  const cached = await redis.get(`user:${id}`);
  if (cached) return JSON.parse(cached);

  const user = await db.users.findById(id);
  await redis.set(`user:${id}`, JSON.stringify(user), 'EX', 600);
  return user;
}

async function updateUser(id: number, patch: Partial<User>) {
  const user = await db.users.update(id, patch);
  await redis.del(`user:${id}`);
  await redis.del(`org:${user.organisationId}:users`); // easy to forget one
  return user;
}
```

### After

```ts
import { createCache } from 'redis-tiered-cache';

const cache = createCache({
  namespace: 'api',
  ttl: '10m',
  memory: { max: 10_000, ttl: '30s' },
  clusters: { primary: { url: process.env.REDIS_URL, role: 'primary' } },
});

async function getUser(id: number): Promise<User> {
  return cache.wrap(`user:${id}`, () => db.users.findById(id), {
    tags: ['users', `user:${id}`],
  });
}

async function updateUser(id: number, patch: Partial<User>) {
  const user = await db.users.update(id, patch);
  await cache.invalidateTags([`user:${id}`, `org:${user.organisationId}`]);
  return user;
}
```

### What changed

|                            | Before                       | After                        |
| -------------------------- | ---------------------------- | ---------------------------- |
| Concurrent misses          | N database queries           | 1                            |
| Repeated reads             | Redis round trip every time  | L1 hit, ~0.5 µs              |
| `Date` fields              | Returned as strings          | Returned as `Date`           |
| Invalidation               | Enumerate every affected key | One tag                      |
| Redis down                 | Every request throws         | Degrades to database reads   |
| Cache warm-up after deploy | Cold                         | Cold, but stampede-protected |

### Reusing an existing client

You do not need a second connection pool:

```ts
const cache = createCache({
  clusters: { primary: { client: redis, role: 'primary' } },
});
```

The cache adopts the client but **never closes it** — lifecycle stays yours.

### Reading keys written by the old code

Values written by `JSON.stringify` lack this package's framing header. They are still readable: an unframed payload is surfaced as a plain value rather than an error. So a mixed period during rollout works, with one caveat — the old values carry no TTL or tag metadata, so they are treated as never-fresh and cannot be tag-invalidated. Give the new cache a `namespace` if you want a clean separation instead.

---

## From `cache-manager`

```ts
// Before
import { caching } from 'cache-manager';
const cache = await caching('memory', { max: 100, ttl: 10_000 });
await cache.set('key', value);
await cache.wrap('key', () => loader());
```

```ts
// After
import { createCache } from 'redis-tiered-cache';
const cache = createCache({ memory: { max: 100 }, ttl: '10s' });
await cache.set('key', value);
await cache.wrap('key', () => loader());
```

The API is intentionally close. Differences worth knowing:

|                               | `cache-manager`                         | `redis-tiered-cache`                                  |
| ----------------------------- | --------------------------------------- | ----------------------------------------------------- |
| Multi-store                   | `multiCaching`, stores queried in order | L1 + L2 are first-class, with automatic L1 population |
| Stampede protection           | None across processes                   | Distributed lock                                      |
| Invalidation across instances | None                                    | Pub/sub                                               |
| Tags                          | Not supported                           | First-class                                           |
| TTL format                    | milliseconds                            | milliseconds or `'10m'`                               |
| Store construction            | `await caching(...)`                    | `createCache(...)` — synchronous, lazy connect        |
| Redis failure                 | Propagates                              | Fails open by default                                 |

The `ttl` unit is the same (milliseconds), so numeric TTLs port unchanged.

---

## From `node-cache` or a plain `Map`

If you are on a single-process in-memory cache and about to scale horizontally, this is the migration that matters — a `Map` in each pod means every pod has a different answer.

```ts
// Before
const cache = new Map<string, { value: User; expires: number }>();
```

```ts
// After — same locality, plus coherence
const cache = createCache({
  memory: { max: 10_000, ttl: '30s' },
  clusters: { primary: { url: process.env.REDIS_URL, role: 'primary' } },
});
```

L1 keeps the in-process speed you had; L2 and pub/sub make every pod agree.

Start with `memory` only (no `clusters`) if Redis is not yet available — the API is identical, and adding `clusters` later requires no code change.

---

## From a homegrown two-tier cache

If you already have L1 + L2 and a pub/sub invalidation channel, the parts most likely to be missing or subtly wrong:

**Self-message filtering.** If your invalidation messages do not carry an origin id, every write invalidates the L1 entry the writing process just created, halving its own hit rate. Check for this first — it is common and invisible.

**Lock release safety.** A plain `DEL` on lock release lets a caller whose lock already expired delete the lock now held by someone else, collapsing mutual exclusion exactly when load is highest. Release must be a compare-and-swap against a random token.

**`KEYS` in a clear path.** `KEYS` is O(N) _and_ blocks the server for the whole traversal. On a large instance that is a production incident. This package only ever uses `SCAN` and `SSCAN`.

**Unjittered backoff.** Plain exponential backoff resynchronises a fleet after a shared failure, reproducing the thundering herd it was meant to prevent.

**Counting consecutive failures in the breaker.** A single lucky success resets the counter, so a connection flapping at a 50% error rate never trips. Count within a rolling window instead.

---

## Cutover strategy

### 1. Shadow

Deploy with a distinct `namespace` alongside the existing cache. Write to both, read from the old one. Watch `hitRate` and `errors`.

```ts
const cache = createCache({ namespace: 'api-v2' /* … */ });
```

### 2. Read through the new cache

Switch reads over. `failOpen: true` (the default) means a problem degrades to your source of truth rather than failing requests.

### 3. Remove the old path

Delete the old helper. Keep the namespace — it is what makes `clear()` safe on a shared Redis.

### Rolling back

Because the new cache uses its own namespace, rolling back is a deploy: the old code reads its own keys, which were never touched. No data migration, no cleanup.

---

## Schema changes without a flush

When a cached shape changes incompatibly, do **not** flush. Bump the version:

```ts
createCache({ namespace: 'api', version: 'v2' });
```

Every `v1` key becomes unreachable immediately and expires on its own schedule. A `FLUSHDB` instead would empty the cache instantly and send every request in the fleet to your database at once — a self-inflicted stampede at exactly the moment you are deploying.

---

## Checklist

- [ ] Set a `namespace`. Non-negotiable if anything else shares the Redis instance.
- [ ] Replace manual get/set pairs with `wrap()` — that is where stampede protection lives.
- [ ] Add `tags` at every write site. Retrofitting later leaves old entries un-invalidatable until they expire.
- [ ] Keep `memory.ttl` short (10–60 s).
- [ ] Call `cache.close()` on `SIGTERM`.
- [ ] Leave `failOpen: true` unless a stale-free guarantee outranks availability.
- [ ] Wire `cache.on('error', …)` into your logger.
- [ ] Alert on `hitRate`, `errors`, `lockTimeouts` and `circuitOpens`.
- [ ] Use `version` for breaking shape changes, not `FLUSHDB`.
