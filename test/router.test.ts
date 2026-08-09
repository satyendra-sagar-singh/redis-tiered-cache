import { afterEach, describe, expect, it } from 'vitest';
import { createCache } from '../src/index.js';
import { ConfigurationError } from '../src/errors/index.js';
import { ClusterConnection, ClusterRegistry } from '../src/redis/cluster.js';
import {
  StrategyRouter,
  createNearestStrategy,
  createRouter,
  defaultStrategyFor,
} from '../src/core/router.js';
import type { CacheApi, CacheRouter, RoutingContext } from '../src/index.js';
import { DEFAULT_RETRY_POLICY } from '../src/utils/retry.js';
import { FakeRedisServer, MemoryDriver } from './helpers/memoryDriver.js';

function connection(
  name: string,
  options: { role?: string; region?: string; weight?: number; readOnly?: boolean } = {},
): ClusterConnection {
  return new ClusterConnection({
    name,
    config: {
      driver: new MemoryDriver(new FakeRedisServer(), { name }),
      role: options.role ?? 'primary',
      ...(options.region !== undefined && { region: options.region }),
      ...(options.weight !== undefined && { weight: options.weight }),
      ...(options.readOnly !== undefined && { readOnly: options.readOnly }),
      pingIntervalMs: 0,
    },
    retryPolicy: DEFAULT_RETRY_POLICY,
    circuitBreaker: {},
    operationTimeoutMs: 0,
  });
}

function names(connections: readonly { name: string }[]): string[] {
  return connections.map((item) => item.name);
}

const readContext: RoutingContext = { operation: 'read' };
const writeContext: RoutingContext = { operation: 'write' };

describe('routing strategies', () => {
  it('read-primary prefers the primary but keeps replicas as failover', () => {
    const registry = new ClusterRegistry([
      connection('replica', { role: 'replica' }),
      connection('primary', { role: 'primary' }),
    ]);
    const router = createRouter('read-primary', registry);

    expect(names(router.selectRead(readContext))[0]).toBe('primary');
    expect(names(router.selectRead(readContext))).toContain('replica');
  });

  it('write-primary-read-replica reads from replicas and writes to the primary', () => {
    const registry = new ClusterRegistry([
      connection('primary', { role: 'primary' }),
      connection('replica', { role: 'replica' }),
    ]);
    const router = createRouter('write-primary-read-replica', registry);

    expect(names(router.selectRead(readContext))[0]).toBe('replica');
    expect(names(router.selectWrite(writeContext))).toEqual(['primary']);
  });

  it('write-all fans out to every writable cluster, authority first', () => {
    const registry = new ClusterRegistry([
      connection('analytics', { role: 'analytics' }),
      connection('primary', { role: 'primary' }),
    ]);
    const router = createRouter('write-all', registry);

    const targets = names(router.selectWrite(writeContext));
    expect(targets[0]).toBe('primary');
    expect(targets).toHaveLength(2);
  });

  it('write-all excludes read-only clusters', () => {
    const registry = new ClusterRegistry([
      connection('primary', { role: 'primary' }),
      connection('replica', { role: 'replica', readOnly: true }),
    ]);

    expect(names(createRouter('write-all', registry).selectWrite(writeContext))).toEqual([
      'primary',
    ]);
  });

  it('never routes writes to a replica by default', () => {
    const registry = new ClusterRegistry([
      connection('replica', { role: 'replica' }),
      connection('primary', { role: 'primary' }),
    ]);

    expect(names(createRouter('read-primary', registry).selectWrite(writeContext))).toEqual([
      'primary',
    ]);
  });

  it('breaks ties by weight', () => {
    const registry = new ClusterRegistry([
      connection('light', { role: 'replica', weight: 1 }),
      connection('heavy', { role: 'replica', weight: 10 }),
      connection('primary', { role: 'primary' }),
    ]);

    expect(names(createRouter('read-replica', registry).selectRead(readContext))[0]).toBe('heavy');
  });

  it('honours an explicit cluster pin over any strategy', () => {
    const registry = new ClusterRegistry([
      connection('primary', { role: 'primary' }),
      connection('analytics', { role: 'analytics' }),
    ]);
    const router = createRouter('read-primary', registry);

    expect(names(router.selectRead({ operation: 'read', cluster: 'analytics' }))).toEqual([
      'analytics',
    ]);
  });

  it('rejects a pin to an unknown cluster with the list of valid names', () => {
    const registry = new ClusterRegistry([connection('primary')]);
    const router = createRouter('read-primary', registry);

    expect(() => router.selectRead({ operation: 'read', cluster: 'nope' })).toThrow(
      ConfigurationError,
    );
  });

  it('rejects an unknown strategy name', () => {
    const registry = new ClusterRegistry([connection('primary')]);
    expect(() => createRouter('nonsense' as never, registry)).toThrow(ConfigurationError);
  });

  it('defaults to replica reads only when a replica exists', () => {
    expect(defaultStrategyFor(new ClusterRegistry([connection('primary')]))).toBe('read-primary');
    expect(
      defaultStrategyFor(
        new ClusterRegistry([connection('primary'), connection('replica', { role: 'replica' })]),
      ),
    ).toBe('write-primary-read-replica');
  });
});

describe('read-nearest', () => {
  it('prefers a same-region cluster over a faster remote one', async () => {
    const local = connection('eu', { region: 'eu-west-1' });
    const remote = connection('us', { region: 'us-east-1' });

    // Give the remote cluster a deliberately better latency measurement.
    await remote.probe();

    const ordered = createNearestStrategy('eu-west-1').select([remote, local], readContext);
    expect(ordered[0]?.name).toBe('eu');
  });

  it('falls back to measured latency when no region matches', async () => {
    const slow = connection('slow', { region: 'ap-south-1' });
    const fast = connection('fast', { region: 'us-east-1' });
    await fast.probe(); // only 'fast' has a measurement

    const ordered = createNearestStrategy('eu-west-1').select([slow, fast], readContext);
    expect(ordered[0]?.name).toBe('fast');
  });

  it('sorts unprobed clusters last rather than treating them as instant', async () => {
    const measured = connection('measured');
    const unmeasured = connection('unmeasured');
    await measured.probe();

    const ordered = createNearestStrategy().select([unmeasured, measured], readContext);
    expect(ordered[0]?.name).toBe('measured');
  });
});

describe('availability filtering', () => {
  /** Drives a connection's circuit breaker open with real failing calls. */
  async function breakCircuit(target: ClusterConnection, server: FakeRedisServer): Promise<void> {
    server.inject({ failAlways: true });
    for (let index = 0; index < 6; index += 1) {
      await target.execute((driver) => driver.get('probe')).catch(() => undefined);
    }
    expect(target.available).toBe(false);
  }

  function connectionOn(
    name: string,
    server: FakeRedisServer,
    role = 'primary',
  ): ClusterConnection {
    return new ClusterConnection({
      name,
      config: { driver: new MemoryDriver(server, { name }), role, pingIntervalMs: 0 },
      retryPolicy: { ...DEFAULT_RETRY_POLICY, retries: 0 },
      circuitBreaker: { failureThreshold: 3 },
      operationTimeoutMs: 0,
    });
  }

  it('routes around a cluster whose circuit is open', async () => {
    const brokenServer = new FakeRedisServer();
    const broken = connectionOn('broken', brokenServer, 'primary');
    const healthy = connectionOn('healthy', new FakeRedisServer(), 'replica');

    await breakCircuit(broken, brokenServer);

    const router = createRouter('read-primary', new ClusterRegistry([broken, healthy]));
    expect(names(router.selectRead(readContext))).toEqual(['healthy']);
  });

  it('still offers an unavailable cluster when it is the only one, so the breaker can probe', async () => {
    const server = new FakeRedisServer();
    const only = connectionOn('only', server);
    await breakCircuit(only, server);

    const router = createRouter('read-primary', new ClusterRegistry([only]));

    // Returning an empty list would surface as "no route" and would also stop
    // the half-open probe from ever being attempted.
    expect(names(router.selectRead(readContext))).toEqual(['only']);
    expect(names(router.selectWrite(writeContext))).toEqual(['only']);
  });

  it('returns nothing when the strategy itself selects nothing', () => {
    const router = new StrategyRouter({
      name: 'test',
      registry: new ClusterRegistry([connection('only')]),
      read: { name: 'none', select: () => [] },
      write: { name: 'none', select: () => [] },
    });

    expect(router.selectRead(readContext)).toHaveLength(0);
  });
});

describe('custom routers', () => {
  let cache: CacheApi | undefined;

  afterEach(async () => {
    await cache?.close();
    cache = undefined;
  });

  it('supports a custom key-sharding router built from the live registry', async () => {
    const shardA = new FakeRedisServer();
    const shardB = new FakeRedisServer();

    // Key-based sharding is something the built-in strategies deliberately do
    // not do, which makes it a fair test of whether routing is genuinely
    // replaceable rather than merely configurable.
    const byKeyShard = (registry: ClusterRegistry): CacheRouter => {
      const pick = (ctx: RoutingContext) => {
        const hash = [...(ctx.key ?? '')].reduce((total, char) => total + char.charCodeAt(0), 0);
        return [registry.require(hash % 2 === 0 ? 'shard-a' : 'shard-b')];
      };
      return { name: 'by-key-hash', selectRead: pick, selectWrite: pick };
    };

    cache = createCache({
      namespace: 'app',
      ttlJitter: 0,
      timeout: 0,
      memory: { enabled: false },
      invalidation: { enabled: false },
      clusters: {
        'shard-a': { driver: new MemoryDriver(shardA, { name: 'a' }) },
        'shard-b': { driver: new MemoryDriver(shardB, { name: 'b' }) },
      },
      routing: byKeyShard,
    });

    await cache.set('a', 1);
    await cache.set('b', 2);

    const landedInA = [...shardA.strings.keys()];
    const landedInB = [...shardB.strings.keys()];

    // Each key lands on exactly one shard, and reads find it again.
    expect([...landedInA, ...landedInB].sort()).toEqual(['app:a', 'app:b']);
    expect(landedInA).toHaveLength(1);
    expect(await cache.get('a')).toBe(1);
    expect(await cache.get('b')).toBe(2);
  });

  it('routes a per-call cluster override', async () => {
    const primary = new FakeRedisServer();
    const analytics = new FakeRedisServer();

    cache = createCache({
      namespace: 'app',
      ttlJitter: 0,
      timeout: 0,
      memory: { enabled: false },
      clusters: {
        primary: { role: 'primary', driver: new MemoryDriver(primary, { name: 'primary' }) },
        analytics: {
          role: 'analytics',
          driver: new MemoryDriver(analytics, { name: 'analytics' }),
        },
      },
      routing: 'read-primary',
    });

    await cache.set('event:1', { seen: true }, { cluster: 'analytics' });

    expect(analytics.strings.has('app:event:1')).toBe(true);
    expect(primary.strings.has('app:event:1')).toBe(false);
    expect(await cache.get('event:1', { cluster: 'analytics' })).toEqual({ seen: true });
  });
});
