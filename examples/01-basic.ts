/**
 * Basic usage: read-through caching with stampede protection.
 *
 *   npx tsx examples/01-basic.ts
 *
 * Runs without a Redis server (memory-only). Set REDIS_URL to add the L2 tier.
 */

import { createCache } from 'redis-tiered-cache';

interface User {
  id: number;
  name: string;
  email: string;
  createdAt: Date;
}

/** Stand-in for a real database call. */
async function fetchUserFromDatabase(id: number): Promise<User> {
  console.log(`  [db] SELECT * FROM users WHERE id = ${id}`);
  await new Promise((resolve) => setTimeout(resolve, 50));
  return {
    id,
    name: 'Ada Lovelace',
    email: 'ada@example.com',
    createdAt: new Date('2024-01-15T09:30:00.000Z'),
  };
}

const cache = createCache({
  namespace: 'api',
  version: 'v1',
  ttl: '5m',

  // L1 keeps hot keys in-process. A short TTL bounds staleness if an
  // invalidation broadcast is ever missed.
  memory: { max: 10_000, ttl: '30s' },

  ...(process.env.REDIS_URL
    ? { clusters: { primary: { url: process.env.REDIS_URL, role: 'primary' as const } } }
    : {}),
});

async function main(): Promise<void> {
  // ---- wrap(): the API you will use most -----------------------------------
  // On a miss it takes a distributed lock, runs the loader exactly once across
  // the whole fleet, caches the result, and returns it.

  console.log('First call (cold):');
  const first = await cache.wrap<User>('user:1', () => fetchUserFromDatabase(1), {
    ttl: '10m',
    tags: ['users'],
  });
  console.log('  ->', first.name);

  console.log('Second call (warm):');
  const second = await cache.wrap<User>('user:1', () => fetchUserFromDatabase(1));
  console.log('  ->', second.name, '(no [db] line above: served from cache)');

  // Types survive the round trip — `createdAt` is still a Date, not a string.
  console.log('  createdAt is a Date:', second.createdAt instanceof Date);

  // ---- 100 concurrent requests, one database call --------------------------

  let databaseCalls = 0;
  await Promise.all(
    Array.from({ length: 100 }, () =>
      cache.wrap('user:2', async () => {
        databaseCalls += 1;
        return fetchUserFromDatabase(2);
      }),
    ),
  );
  console.log(`\n100 concurrent requests caused ${databaseCalls} database call(s).`);

  // ---- Direct get / set ----------------------------------------------------

  await cache.set('config:features', { newCheckout: true }, { ttl: '1h', tags: ['config'] });
  console.log('\nconfig:features ->', await cache.get('config:features'));

  // ---- Batch operations ----------------------------------------------------

  await cache.setMany([
    { key: 'product:1', value: { name: 'Keyboard', price: 89 } },
    { key: 'product:2', value: { name: 'Monitor', price: 349 } },
  ]);

  const products = await cache.getMany<{ name: string }>(['product:1', 'product:2', 'product:404']);
  console.log('batch ->', [...products.keys()], '(missing keys are simply absent)');

  // ---- Counters ------------------------------------------------------------

  await cache.increment('metrics:page-views', 1, { ttl: '1d' });
  await cache.increment('metrics:page-views', 4);
  console.log('page views ->', await cache.get<number>('metrics:page-views'));

  // ---- Invalidation --------------------------------------------------------

  await cache.delete('product:1');
  console.log('\nafter delete, product:1 ->', await cache.get('product:1'));

  // One call drops every key written with the `users` tag, on every instance.
  // `user:1` was tagged when it was wrapped above, so it goes without being named.
  const dropped = await cache.invalidateTag('users');
  console.log(`invalidateTag('users') removed ${dropped} key(s)`);
  console.log('user:1 is now ->', await cache.get('user:1'));

  // ---- Observability -------------------------------------------------------

  const metrics = cache.metrics();
  console.log('\nmetrics:', {
    hits: metrics.hits,
    misses: metrics.misses,
    hitRate: metrics.hitRate,
    memoryHits: metrics.memoryHits,
    dbHits: metrics.dbHits,
    coalesced: metrics.coalesced,
  });

  await cache.close();
}

void main();
