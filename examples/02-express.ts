/**
 * Express integration.
 *
 * Shows the shape that actually matters in a service: a thin controller, a
 * service layer that owns the caching policy, and a repository that knows
 * nothing about caching at all.
 *
 * The dependency direction is deliberate — the repository is cache-agnostic, so
 * it stays unit-testable and reusable from a background job that should not be
 * populating the request cache.
 *
 * This file is illustrative and does not require express to be installed.
 */

import { createCache, LoggerPlugin, type CacheApi } from 'redis-tiered-cache';

/* -------------------------------------------------------------------------- */
/*                                   Domain                                    */
/* -------------------------------------------------------------------------- */

interface User {
  id: number;
  name: string;
  email: string;
  organisationId: number;
}

/** Repository: talks to the database. No cache awareness. */
class UserRepository {
  async findById(id: number): Promise<User | null> {
    await new Promise((resolve) => setTimeout(resolve, 25));
    return { id, name: 'Ada Lovelace', email: 'ada@example.com', organisationId: 7 };
  }

  async findByOrganisation(organisationId: number): Promise<User[]> {
    await new Promise((resolve) => setTimeout(resolve, 40));
    return [{ id: 1, name: 'Ada Lovelace', email: 'ada@example.com', organisationId }];
  }

  async update(id: number, patch: Partial<User>): Promise<User> {
    await new Promise((resolve) => setTimeout(resolve, 20));
    return { id, name: 'Ada Lovelace', email: 'ada@example.com', organisationId: 7, ...patch };
  }
}

/* -------------------------------------------------------------------------- */
/*                                   Service                                   */
/* -------------------------------------------------------------------------- */

/**
 * Service layer: owns the caching policy.
 *
 * Tagging is what makes write-invalidation tractable. A user appears in several
 * cached shapes — the single-user key and every organisation listing that
 * includes them — and enumerating those keys on every write is exactly the kind
 * of bookkeeping that drifts out of sync. Tagging both on write and dropping the
 * tag on update keeps invalidation correct without that ledger.
 */
class UserService {
  constructor(
    private readonly repository: UserRepository,
    private readonly cache: CacheApi,
  ) {}

  async getUser(id: number): Promise<User | null> {
    return this.cache.wrap(`user:${id}`, () => this.repository.findById(id), {
      ttl: '10m',
      tags: [`user:${id}`, 'users'],
      // Do not cache "not found" for ten minutes: a user created moments later
      // would stay invisible for the whole TTL. Short-lived negative caching
      // is possible via a separate key with its own TTL if 404 storms matter.
      shouldCache: (user) => user !== null,
    });
  }

  async listByOrganisation(organisationId: number): Promise<User[]> {
    return this.cache.wrap(
      `org:${organisationId}:users`,
      () => this.repository.findByOrganisation(organisationId),
      { ttl: '2m', tags: ['users', `org:${organisationId}`] },
    );
  }

  async updateUser(id: number, patch: Partial<User>): Promise<User> {
    const updated = await this.repository.update(id, patch);

    // Drop every cached shape this user appears in, fleet-wide, in one call.
    await this.cache.invalidateTags([`user:${id}`, `org:${updated.organisationId}`]);

    return updated;
  }
}

/* -------------------------------------------------------------------------- */
/*                                  Wiring                                     */
/* -------------------------------------------------------------------------- */

const cache = createCache({
  name: 'api-cache',
  namespace: 'api',
  version: 'v1',
  ttl: '5m',

  memory: { max: 20_000, ttl: '30s' },

  clusters: {
    primary: {
      url: process.env.REDIS_URL ?? 'redis://localhost:6379',
      role: 'primary',
    },
    ...(process.env.REDIS_REPLICA_URL
      ? { replica: { url: process.env.REDIS_REPLICA_URL, role: 'replica' as const } }
      : {}),
  },

  routing: 'write-primary-read-replica',

  // Serve slightly stale data while refreshing behind the request, so an expiry
  // never becomes a latency spike for a user.
  stale: { enabled: true, staleTtl: '1m', earlyExpirationBeta: 1 },

  // A cache outage must degrade to database reads, not 500s.
  failOpen: true,

  plugins: [new LoggerPlugin({ level: 'warn', slowThresholdMs: 100 })],
});

const userService = new UserService(new UserRepository(), cache);

/* -------------------------------------------------------------------------- */
/*                            Express route handlers                           */
/* -------------------------------------------------------------------------- */

// Minimal structural types so the example compiles without express installed.
interface Request {
  params: Record<string, string>;
  body: unknown;
}
interface Response {
  status(code: number): Response;
  json(body: unknown): void;
}

export async function getUserHandler(req: Request, res: Response): Promise<void> {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    res.status(400).json({ error: 'Invalid user id' });
    return;
  }

  const user = await userService.getUser(id);
  if (!user) {
    res.status(404).json({ error: 'User not found' });
    return;
  }

  res.status(200).json(user);
}

export async function updateUserHandler(req: Request, res: Response): Promise<void> {
  const id = Number(req.params.id);
  const updated = await userService.updateUser(id, req.body as Partial<User>);
  res.status(200).json(updated);
}

/** Expose cache health on your readiness probe. */
export async function healthHandler(_req: Request, res: Response): Promise<void> {
  const health = await cache.health();

  // A degraded cache is not a reason to fail readiness — `failOpen` means the
  // service still serves correct responses from the database.
  res.status(200).json({
    status: 'ok',
    cache: {
      healthy: health.healthy,
      clusters: health.clusters.map((cluster) => ({
        name: cluster.name,
        status: cluster.status,
        circuit: cluster.circuit,
        latencyMs: cluster.latencyMs,
      })),
      hitRate: cache.metrics().hitRate,
    },
  });
}

/* -------------------------------------------------------------------------- */
/*                              Graceful shutdown                              */
/* -------------------------------------------------------------------------- */

for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.once(signal, () => {
    void (async () => {
      // Flushes buffered invalidations and releases connections so in-flight
      // work on other instances is not left with stale L1 entries.
      await cache.close();
      process.exit(0);
    })();
  });
}
