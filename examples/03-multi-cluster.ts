/**
 * Multi-cluster and multi-region deployments.
 *
 * Four topologies, in increasing order of complexity. Pick the simplest one that
 * solves your actual problem — every additional cluster is another thing that
 * can be down at three in the morning.
 */

import { createCache, type CacheRouter, type ClusterRegistry } from 'redis-tiered-cache';

/* -------------------------------------------------------------------------- */
/* 1. Primary + replica: offload reads                                         */
/* -------------------------------------------------------------------------- */

/**
 * The common case. Writes go to the primary; reads are served by the replica,
 * with the primary as automatic failover if the replica errors.
 *
 * Trade-off: replication lag. A read immediately after a write may miss. That is
 * usually fine for a cache — the value is reconstructible — but it is why this
 * is not the default when only one cluster is configured.
 */
export const readReplicaCache = createCache({
  namespace: 'api',
  ttl: '5m',
  clusters: {
    primary: { host: 'redis-primary.internal', port: 6379, role: 'primary' },
    replica: { host: 'redis-replica.internal', port: 6379, role: 'replica' },
  },
  routing: 'write-primary-read-replica',
});

/* -------------------------------------------------------------------------- */
/* 2. Redis Cluster: horizontal scale                                          */
/* -------------------------------------------------------------------------- */

/**
 * Redis Cluster mode. Supplying `nodes` switches the driver automatically and
 * enables hash tags, so multi-key operations (tag indexes, locks) hash to a
 * single slot instead of failing with CROSSSLOT.
 */
export const shardedCache = createCache({
  namespace: 'api',
  ttl: '15m',
  clusters: {
    primary: {
      role: 'primary',
      nodes: [
        { host: 'redis-node-1.internal', port: 6379 },
        { host: 'redis-node-2.internal', port: 6379 },
        { host: 'redis-node-3.internal', port: 6379 },
      ],
    },
  },
});

/* -------------------------------------------------------------------------- */
/* 3. Multi-region: read locally, write centrally                              */
/* -------------------------------------------------------------------------- */

/**
 * One authoritative writer, regional read replicas.
 *
 * `read-nearest` prefers a cluster in the same region as this process, falling
 * back to the lowest measured RTT. Same-region beats measured latency as a
 * tiebreaker because RTT is noisy under load while topology is not.
 *
 * Set `region` from your platform's metadata (`AWS_REGION`, `FLY_REGION`, the
 * downward API in Kubernetes, and so on).
 */
export const multiRegionCache = createCache({
  namespace: 'api',
  ttl: '10m',
  region: process.env.AWS_REGION ?? 'eu-west-1',

  clusters: {
    'primary-eu': { host: 'redis.eu-west-1.internal', role: 'primary', region: 'eu-west-1' },
    'replica-us': { host: 'redis.us-east-1.internal', role: 'replica', region: 'us-east-1' },
    'replica-ap': { host: 'redis.ap-south-1.internal', role: 'replica', region: 'ap-south-1' },
  },

  routing: 'read-nearest',

  // Cross-region reads are expensive, so lean harder on L1 — but keep the TTL
  // short enough that a missed invalidation cannot persist for long.
  memory: { max: 50_000, ttl: '15s' },
});

/* -------------------------------------------------------------------------- */
/* 4. Active-active: write everywhere                                          */
/* -------------------------------------------------------------------------- */

/**
 * Every region holds a full copy, written on every mutation.
 *
 * Buys the lowest possible read latency at the cost of write amplification. The
 * first target is authoritative — its failure fails the write — while the rest
 * are best-effort, so a slow remote region degrades write throughput but never
 * fails the request.
 *
 * Be aware there is no conflict resolution: concurrent writes to the same key in
 * two regions resolve last-writer-wins *per cluster*, and the clusters can
 * disagree. Fine when the cache holds derivations of a shared source of truth;
 * not fine when the cache is itself authoritative.
 */
export const activeActiveCache = createCache({
  namespace: 'sessions',
  ttl: '30m',
  region: process.env.AWS_REGION ?? 'eu-west-1',
  clusters: {
    eu: { host: 'redis.eu-west-1.internal', role: 'primary', region: 'eu-west-1' },
    us: { host: 'redis.us-east-1.internal', role: 'primary', region: 'us-east-1' },
  },
  routing: 'write-all',
});

/* -------------------------------------------------------------------------- */
/* 5. A dedicated cluster for a specific workload                              */
/* -------------------------------------------------------------------------- */

/**
 * Analytics data is high-volume, low-value and would otherwise evict the hot
 * keys your request path depends on. Give it its own cluster and pin writes to
 * it per call.
 */
export const cacheWithAnalytics = createCache({
  namespace: 'api',
  clusters: {
    primary: { host: 'redis-primary.internal', role: 'primary' },
    analytics: { host: 'redis-analytics.internal', role: 'analytics' },
  },
});

export async function recordPageView(path: string): Promise<void> {
  await cacheWithAnalytics.increment(`views:${path}`, 1, {
    cluster: 'analytics', // bypasses the router entirely
    ttl: '7d',
  });
}

/* -------------------------------------------------------------------------- */
/* 6. Custom routing                                                           */
/* -------------------------------------------------------------------------- */

/**
 * When none of the built-in strategies fit, supply a factory. It receives the
 * live cluster registry — the connections the cache actually built — so a router
 * can return real targets rather than names it hopes exist.
 *
 * This one shards by key prefix: session data on one cluster, everything else on
 * another.
 */
const byWorkload = (registry: ClusterRegistry): CacheRouter => {
  const choose = (key: string | undefined) =>
    key?.includes(':session:') ? registry.require('sessions') : registry.require('general');

  return {
    name: 'by-workload',
    selectRead: (ctx) => [choose(ctx.key)],
    selectWrite: (ctx) => [choose(ctx.key)],
  };
};

export const workloadRoutedCache = createCache({
  namespace: 'app',
  clusters: {
    general: { host: 'redis-general.internal', role: 'primary' },
    sessions: { host: 'redis-sessions.internal', role: 'primary' },
  },
  routing: byWorkload,
});

/* -------------------------------------------------------------------------- */
/* 7. Several caches, one process                                              */
/* -------------------------------------------------------------------------- */

/**
 * Different data deserves different policy. Rather than threading three cache
 * instances through the application, register them by name.
 *
 * `CacheManager` is deliberately not a singleton — two independently configured
 * managers can coexist, which is what keeps tests from leaking into each other.
 */
import { CacheManager } from 'redis-tiered-cache';

export const caches = new CacheManager();

caches.register('sessions', {
  namespace: 'sessions',
  ttl: '30m',
  memory: { max: 5_000, ttl: '10s' }, // short L1: sessions change often
  clusters: { primary: { host: 'redis-sessions.internal', role: 'primary' } },
});

caches.register('reference', {
  namespace: 'reference',
  ttl: '24h',
  memory: { max: 50_000, ttl: '5m' }, // long L1: country codes rarely change
  compression: { enabled: true, algorithm: 'gzip', threshold: 2048 },
  clusters: { primary: { host: 'redis-general.internal', role: 'primary' } },
});

export async function shutdown(): Promise<void> {
  await caches.closeAll();
}
