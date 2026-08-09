/**
 * Benchmark suite.
 *
 * ```
 * npm run bench                                  # framework overhead, no server
 * REDIS_URL=redis://localhost:6379 npm run bench # includes real network I/O
 * ```
 *
 * ## How to read these numbers
 *
 * Without `REDIS_URL`, the "Redis" tier is backed by an in-memory driver. Those
 * rows therefore measure **framework overhead only** — routing, serialization,
 * envelope framing, plugin dispatch, metrics — and not network latency. That is
 * the number worth optimising and worth guarding against regression, because
 * network latency is fixed by physics and identical for every client.
 *
 * With `REDIS_URL`, the same rows include a real round trip, and the comparison
 * against raw ioredis becomes meaningful: it shows what the framework costs on
 * top of the driver you would otherwise call directly.
 */

import { createCache } from '../src/index.js';
import type { CacheApi } from '../src/index.js';
import { IoRedisDriver } from '../src/redis/ioredisDriver.js';
import { collectCursor, type CacheDriver } from '../src/redis/driver.js';
import { JsonSerializer } from '../src/serialization/json.js';
import { MsgpackSerializer } from '../src/serialization/msgpack.js';
import { GzipCompressor } from '../src/compression/compression.js';
import { FakeRedisServer, MemoryDriver } from '../test/helpers/memoryDriver.js';
import { bench, report, type BenchResult } from './harness.js';

const REDIS_URL = process.env.REDIS_URL;

/** Representative cached object: a user profile with nested data. */
const PAYLOAD = {
  id: 12345,
  email: 'ada@example.com',
  name: 'Ada Lovelace',
  roles: ['admin', 'engineer'],
  profile: {
    bio: 'Mathematician and writer, chiefly known for her work on the Analytical Engine.',
    location: 'London',
    links: { site: 'https://example.com', social: 'https://example.com/social' },
  },
  preferences: { theme: 'dark', locale: 'en-GB', notifications: true },
  updatedAt: new Date('2024-06-01T12:00:00.000Z'),
};

const LARGE_PAYLOAD = {
  ...PAYLOAD,
  history: Array.from({ length: 200 }, (_, index) => ({
    id: index,
    action: `event-${index}`,
    at: new Date('2024-06-01T12:00:00.000Z'),
  })),
};

async function createDriver(name: string): Promise<CacheDriver> {
  if (!REDIS_URL) return new MemoryDriver(new FakeRedisServer(), { name });

  const { Redis } = (await import('ioredis')) as unknown as {
    Redis: new (url: string, options: Record<string, unknown>) => unknown;
  };
  const client = new Redis(REDIS_URL, { lazyConnect: true });
  const driver = new IoRedisDriver(client, { name });
  await driver.connect();
  return driver;
}

async function main(): Promise<void> {
  console.log(
    REDIS_URL
      ? `\nBenchmarking against a real Redis at ${REDIS_URL}\n`
      : '\nBenchmarking framework overhead with an in-memory driver.\n' +
          'Set REDIS_URL to include real network latency.\n',
  );

  const caches: CacheApi[] = [];
  const track = <T extends CacheApi>(cache: T): T => {
    caches.push(cache);
    return cache;
  };

  /* ---------------------------- read benchmarks --------------------------- */

  const rawDriver = await createDriver('raw');
  const rawKey = 'bench:raw';
  await rawDriver.set(rawKey, Buffer.from(JSON.stringify(PAYLOAD), 'utf8'));

  const memoryOnly = track(
    createCache({ namespace: 'bench', memory: { max: 50_000 }, metrics: { enabled: false } }),
  );

  const redisOnly = track(
    createCache({
      namespace: 'bench',
      memory: { enabled: false },
      invalidation: { enabled: false },
      metrics: { enabled: false },
      clusters: { primary: { driver: await createDriver('redis-only'), pingIntervalMs: 0 } },
    }),
  );

  const twoTier = track(
    createCache({
      namespace: 'bench',
      memory: { max: 50_000 },
      invalidation: { enabled: false },
      metrics: { enabled: false },
      clusters: { primary: { driver: await createDriver('two-tier'), pingIntervalMs: 0 } },
    }),
  );

  const withMetrics = track(
    createCache({
      namespace: 'bench',
      memory: { max: 50_000 },
      invalidation: { enabled: false },
      metrics: { enabled: true },
      clusters: { primary: { driver: await createDriver('metrics'), pingIntervalMs: 0 } },
    }),
  );

  const withPlugins = track(
    createCache({
      namespace: 'bench',
      memory: { max: 50_000 },
      invalidation: { enabled: false },
      clusters: { primary: { driver: await createDriver('plugins'), pingIntervalMs: 0 } },
      plugins: [
        { name: 'noop-1', beforeGet: () => undefined, afterGet: () => undefined },
        { name: 'noop-2', beforeGet: () => undefined, afterGet: () => undefined },
      ],
    }),
  );

  for (const cache of [memoryOnly, redisOnly, twoTier, withMetrics, withPlugins]) {
    await cache.set('user:1', PAYLOAD, { ttl: '10m' });
  }

  const readResults: BenchResult[] = [
    await bench('raw driver GET + JSON.parse', async () => {
      const raw = await rawDriver.get(rawKey);
      return raw === null ? undefined : JSON.parse(raw.toString('utf8'));
    }),
    await bench('memory only (L1 hit)', () => memoryOnly.get('user:1')),
    await bench('memory + redis (L1 hit)', () => twoTier.get('user:1')),
    await bench('redis only (L2 hit)', () => redisOnly.get('user:1')),
    await bench('L2 hit, L1 bypassed', () => twoTier.get('user:1', { skipMemory: true })),
    await bench('L1 hit with metrics enabled', () => withMetrics.get('user:1')),
    await bench('L1 hit with 2 plugins', () => withPlugins.get('user:1')),
    await bench('wrap() on a warm key', () => twoTier.wrap('user:1', async () => PAYLOAD)),
  ];

  report('Reads', readResults, 'raw driver GET + JSON.parse');

  /* ---------------------------- write benchmarks -------------------------- */

  const writeResults: BenchResult[] = [
    await bench(
      'raw driver SET + JSON.stringify',
      (index) => rawDriver.set(`bench:w:${index % 1000}`, Buffer.from(JSON.stringify(PAYLOAD))),
      { batchSize: 500, batches: 10 },
    ),
    await bench('memory only set', (index) => memoryOnly.set(`w:${index % 1000}`, PAYLOAD), {
      batchSize: 500,
      batches: 10,
    }),
    await bench('memory + redis set', (index) => twoTier.set(`w:${index % 1000}`, PAYLOAD), {
      batchSize: 500,
      batches: 10,
    }),
    await bench(
      'memory + redis set with 2 tags',
      (index) => twoTier.set(`w:${index % 1000}`, PAYLOAD, { tags: ['users', 'profiles'] }),
      { batchSize: 500, batches: 10 },
    ),
  ];

  report('Writes', writeResults, 'raw driver SET + JSON.stringify');

  /* ------------------------- serialization benchmarks --------------------- */

  const json = new JsonSerializer();
  const plainJson = new JsonSerializer({ plain: true, name: 'json-plain' });
  const msgpack = new MsgpackSerializer();
  const gzip = new GzipCompressor();

  const jsonBytes = json.serialize(LARGE_PAYLOAD);
  const packedBytes = await msgpack.serialize(LARGE_PAYLOAD);
  const gzippedBytes = await gzip.compress(jsonBytes);

  const codecResults: BenchResult[] = [
    await bench('JSON.stringify (plain)', () => plainJson.serialize(LARGE_PAYLOAD), {
      batchSize: 200,
      batches: 10,
    }),
    await bench('JSON serialize (type-preserving)', () => json.serialize(LARGE_PAYLOAD), {
      batchSize: 200,
      batches: 10,
    }),
    await bench('JSON deserialize', () => json.deserialize(jsonBytes), {
      batchSize: 200,
      batches: 10,
    }),
    await bench('msgpack serialize', () => msgpack.serialize(LARGE_PAYLOAD), {
      batchSize: 200,
      batches: 10,
    }),
    await bench('msgpack deserialize', () => msgpack.deserialize(packedBytes), {
      batchSize: 200,
      batches: 10,
    }),
    await bench('gzip compress', () => gzip.compress(jsonBytes), { batchSize: 100, batches: 10 }),
    await bench('gzip decompress', () => gzip.decompress(gzippedBytes), {
      batchSize: 100,
      batches: 10,
    }),
  ];

  report('Serialization and compression', codecResults);

  console.log('\n### Payload sizes\n');
  console.log(`| format             | bytes |`);
  console.log(`|--------------------|-------|`);
  console.log(`| JSON               | ${jsonBytes.byteLength} |`);
  console.log(`| MessagePack        | ${packedBytes.byteLength} |`);
  console.log(`| JSON + gzip        | ${gzippedBytes.byteLength} |`);

  /* --------------------------- stampede benchmark ------------------------- */

  const stampede = track(
    createCache({
      namespace: 'bench-stampede',
      memory: { max: 1000 },
      invalidation: { enabled: false },
      clusters: { primary: { driver: await createDriver('stampede'), pingIntervalMs: 0 } },
    }),
  );

  const CONCURRENCY = 100;
  let loaderCalls = 0;
  let requestsIssued = 0;
  let coldKeyCounter = 0;

  const contended = async () => {
    // A fresh key per iteration. Using a timestamp here would collide within the
    // same millisecond and quietly measure cache hits instead of contention.
    const key = `cold:${coldKeyCounter++}`;
    requestsIssued += CONCURRENCY;

    await Promise.all(
      Array.from({ length: CONCURRENCY }, () =>
        stampede.wrap(key, async () => {
          loaderCalls += 1;
          return PAYLOAD;
        }),
      ),
    );
  };

  const stampedeResult = await bench(`${CONCURRENCY} concurrent wrap() on a cold key`, contended, {
    batchSize: 5,
    batches: 5,
    warmup: 5,
  });

  report('Stampede protection', [stampedeResult]);
  console.log(
    `\nLoader executions: ${loaderCalls} for ${requestsIssued} concurrent requests ` +
      `(${(requestsIssued / loaderCalls).toFixed(0)}x reduction)\n`,
  );

  // Benchmarks write tens of thousands of keys. Against a real server that is
  // someone's Redis, so clear the namespaces before disconnecting rather than
  // leaving them to expire.
  await Promise.all(caches.map((cache) => cache.clear().catch(() => undefined)));
  for (const key of await collectCursor(rawDriver.scan('bench:*', 500))) {
    await rawDriver.del([key]);
  }

  await Promise.all(caches.map((cache) => cache.close()));
  await rawDriver.quit();
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
