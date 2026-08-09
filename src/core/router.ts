import { ConfigurationError } from '../errors/index.js';
import type { ClusterConnection, ClusterRegistry } from '../redis/cluster.js';
import type { CacheRouter, RoutingContext, RoutingStrategyName } from '../types/interfaces.js';

/**
 * Selects candidate connections for one direction of traffic.
 *
 * Reads and writes are separate strategies because they have genuinely
 * different shapes: a read wants an *ordered preference list* to walk until one
 * answers (failover), while a write wants a *fan-out set* whose first member is
 * authoritative. Modelling both as one function would force one of them into
 * the wrong shape.
 */
export interface SelectionStrategy {
  readonly name: string;
  select(connections: readonly ClusterConnection[], ctx: RoutingContext): ClusterConnection[];
}

export interface RouterOptions {
  /** This process's region, used by `nearest`. */
  readonly region?: string;
}

/* -------------------------------------------------------------------------- */
/*                              Read strategies                                */
/* -------------------------------------------------------------------------- */

/** Primary first, replicas behind it as failover targets. */
export const readPrimaryStrategy: SelectionStrategy = {
  name: 'read-primary',
  select(connections) {
    return orderByRole(connections, ['primary']);
  },
};

/**
 * Replicas first, primary as the last resort.
 *
 * Offloads read traffic from the write node. The trade-off is replication lag:
 * a read immediately following a write may not see it. That is usually
 * acceptable for a cache — the value is reconstructible from the source — but it
 * is why this is not the default.
 */
export const readReplicaStrategy: SelectionStrategy = {
  name: 'read-replica',
  select(connections) {
    return orderByRole(connections, ['replica']);
  },
};

/**
 * Lowest-latency-first, with same-region connections preferred outright.
 *
 * Region beats measured latency as a tiebreaker because RTT is noisy under load
 * while topology is not: a cross-region link that momentarily probes fast is
 * still cross-region, and routing to it would put a real WAN hop on every
 * subsequent read.
 *
 * Connections with no probe yet sort last rather than first — an unmeasured
 * connection is an unknown quantity, and preferring it would send traffic to a
 * cluster that may not even be reachable.
 */
export function createNearestStrategy(region?: string): SelectionStrategy {
  return {
    name: 'read-nearest',
    select(connections) {
      return [...connections].sort((left, right) => {
        const localityDelta = localityRank(left, region) - localityRank(right, region);
        if (localityDelta !== 0) return localityDelta;

        const leftLatency = left.latencyMs ?? Number.POSITIVE_INFINITY;
        const rightLatency = right.latencyMs ?? Number.POSITIVE_INFINITY;
        if (leftLatency !== rightLatency) return leftLatency - rightLatency;

        return right.weight - left.weight;
      });
    },
  };
}

/* -------------------------------------------------------------------------- */
/*                              Write strategies                               */
/* -------------------------------------------------------------------------- */

/**
 * Single authoritative writer.
 *
 * The right default. One writer means one ordering of mutations, so cross-region
 * readers converge on the same value rather than on whichever write happened to
 * land last locally.
 */
export const writePrimaryStrategy: SelectionStrategy = {
  name: 'write-primary',
  select(connections) {
    const writable = connections.filter((connection) => !connection.readOnly);
    const primary = writable.find((connection) => connection.role === 'primary') ?? writable[0];
    return primary ? [primary] : [];
  },
};

/**
 * Fan out to every writable cluster.
 *
 * For active-active deployments where each region owns a full copy and you would
 * rather pay the write amplification than the cross-region read latency. The
 * first entry stays authoritative — the rest are best-effort, so a slow remote
 * cluster degrades write throughput but never fails the request.
 *
 * Be aware this offers no conflict resolution: concurrent writes to the same key
 * in two regions resolve as last-writer-wins per cluster, and the clusters can
 * disagree. Fine for cached derivations of a shared source of truth; not fine if
 * the cache is authoritative.
 */
export const writeAllStrategy: SelectionStrategy = {
  name: 'write-all',
  select(connections) {
    const writable = connections.filter((connection) => !connection.readOnly);
    return orderByRole(writable, ['primary']);
  },
};

/* -------------------------------------------------------------------------- */
/*                                   Router                                    */
/* -------------------------------------------------------------------------- */

export interface StrategyRouterOptions {
  readonly name: string;
  readonly registry: ClusterRegistry;
  readonly read: SelectionStrategy;
  readonly write: SelectionStrategy;
}

/**
 * Composes a read strategy and a write strategy over the cluster registry.
 *
 * Two rules apply on top of whatever the strategies decide:
 *
 * 1. An explicit `cluster` in call options always wins. Debugging tooling and
 *    "read your own write" paths need a way to pin traffic.
 * 2. Unavailable connections (open circuit) are filtered out — unless *every*
 *    candidate is unavailable, in which case the full list is returned anyway.
 *    Returning an empty list would surface as "no route" instead of the real
 *    Redis error, and would also prevent the breaker's half-open probe from
 *    ever being attempted.
 */
export class StrategyRouter implements CacheRouter {
  readonly name: string;
  private readonly registry: ClusterRegistry;
  private readonly readStrategy: SelectionStrategy;
  private readonly writeStrategy: SelectionStrategy;

  constructor(options: StrategyRouterOptions) {
    this.name = options.name;
    this.registry = options.registry;
    this.readStrategy = options.read;
    this.writeStrategy = options.write;
  }

  selectRead(ctx: RoutingContext): readonly ClusterConnection[] {
    return this.select(this.readStrategy, ctx);
  }

  selectWrite(ctx: RoutingContext): readonly ClusterConnection[] {
    const pinned = this.pinned(ctx);
    if (pinned) return pinned;

    const selected = this.writeStrategy.select(this.registry.all, ctx);
    const available = selected.filter((connection) => connection.available);

    // For writes, an unavailable authority is still the authority: attempting it
    // is what lets the breaker recover, and silently writing only to secondaries
    // would leave the primary permanently stale.
    return available.length > 0 ? available : selected;
  }

  private select(strategy: SelectionStrategy, ctx: RoutingContext): readonly ClusterConnection[] {
    const pinned = this.pinned(ctx);
    if (pinned) return pinned;

    const selected = strategy.select(this.registry.all, ctx);
    const available = selected.filter((connection) => connection.available);
    return available.length > 0 ? available : selected;
  }

  private pinned(ctx: RoutingContext): readonly ClusterConnection[] | undefined {
    if (ctx.cluster === undefined) return undefined;
    return [this.registry.require(ctx.cluster)];
  }
}

/** Maps a strategy name to a read/write strategy pair. */
export function createRouter(
  strategy: RoutingStrategyName,
  registry: ClusterRegistry,
  options: RouterOptions = {},
): CacheRouter {
  const nearest = createNearestStrategy(options.region);

  const pairs: Record<RoutingStrategyName, { read: SelectionStrategy; write: SelectionStrategy }> =
    {
      'read-primary': { read: readPrimaryStrategy, write: writePrimaryStrategy },
      'read-replica': { read: readReplicaStrategy, write: writePrimaryStrategy },
      'read-nearest': { read: nearest, write: writePrimaryStrategy },
      'write-primary': { read: readPrimaryStrategy, write: writePrimaryStrategy },
      'write-all': { read: readPrimaryStrategy, write: writeAllStrategy },
      'write-primary-read-replica': { read: readReplicaStrategy, write: writePrimaryStrategy },
    };

  const pair = pairs[strategy];
  if (!pair) {
    throw new ConfigurationError(
      `Unknown routing strategy "${strategy}". Built-ins: ${Object.keys(pairs).join(', ')}. ` +
        'Pass a CacheRouter instance for custom routing.',
    );
  }

  return new StrategyRouter({ name: strategy, registry, read: pair.read, write: pair.write });
}

/**
 * Picks a sensible default so a single-cluster config needs no `routing` field:
 * use replicas for reads when any exist, otherwise everything goes to primary.
 */
export function defaultStrategyFor(registry: ClusterRegistry): RoutingStrategyName {
  return registry.replicas.length > 0 ? 'write-primary-read-replica' : 'read-primary';
}

/* -------------------------------------------------------------------------- */

/** Stable ordering: preferred roles first, then by descending weight. */
function orderByRole(
  connections: readonly ClusterConnection[],
  preferredRoles: readonly string[],
): ClusterConnection[] {
  return [...connections].sort((left, right) => {
    const leftRank = preferredRoles.indexOf(left.role);
    const rightRank = preferredRoles.indexOf(right.role);
    const leftScore = leftRank === -1 ? preferredRoles.length : leftRank;
    const rightScore = rightRank === -1 ? preferredRoles.length : rightRank;
    if (leftScore !== rightScore) return leftScore - rightScore;
    return right.weight - left.weight;
  });
}

function localityRank(connection: ClusterConnection, region: string | undefined): number {
  if (region === undefined) return 1;
  if (connection.region === region) return 0;
  return connection.region === undefined ? 1 : 2;
}
