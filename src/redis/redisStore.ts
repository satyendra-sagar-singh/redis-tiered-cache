import { RedisConnectionError, toCacheError } from '../errors/index.js';
import type { ValueCodec } from '../serialization/envelope.js';
import type { CacheEntry, CacheRouter, CacheStore, StoreContext } from '../types/interfaces.js';
import { chunk } from '../utils/async.js';
import type { KeyBuilder } from '../utils/keys.js';
import type { ClusterConnection } from './cluster.js';
import { type CacheDriver, collectCursor } from './driver.js';

export interface RedisStoreOptions {
  readonly name?: string;
  readonly router: CacheRouter;
  readonly keys: KeyBuilder;
  readonly codec: ValueCodec;
  /**
   * Lifetime of a tag-index Set. Should exceed the longest value TTL so a tag
   * never outlives its members' reachability. Defaults to 7 days.
   */
  readonly tagTtlMs?: number;
  /** Maximum keys per delete/scan batch. Defaults to 500. */
  readonly batchSize?: number;
  /** Reports failures on non-authoritative write targets. */
  readonly onSecondaryError?: (cluster: string, error: unknown) => void;
}

/**
 * The L2 tier: Redis, behind the router.
 *
 * Responsibilities are narrow by design — this class translates cache
 * operations into driver calls against the connections the router picked, and
 * owns the tag index. It knows nothing about L1, plugins, metrics, locking or
 * stampede protection; that orchestration lives in {@link Cache}.
 *
 * ### Failover semantics
 *
 * Reads walk the router's preference list and move on when a connection
 * *errors*. They do **not** move on when a connection reports a *miss*: a miss
 * is a valid answer, and re-querying every remaining cluster on every miss would
 * multiply read cost by the cluster count precisely when the cache is cold.
 *
 * ### Write semantics
 *
 * The first routed connection is authoritative — its failure fails the
 * operation. Remaining targets (only non-empty under `write-all`) are
 * best-effort: their failures are reported through `onSecondaryError` but do not
 * fail the caller. A cache write that fails because a remote replica is
 * unreachable would be a self-inflicted outage.
 */
export class RedisStore implements CacheStore {
  readonly name: string;

  private readonly router: CacheRouter;
  private readonly keys: KeyBuilder;
  private readonly codec: ValueCodec;
  private readonly tagTtlMs: number;
  private readonly batchSize: number;
  private readonly onSecondaryError: ((cluster: string, error: unknown) => void) | undefined;

  constructor(options: RedisStoreOptions) {
    this.name = options.name ?? 'redis';
    this.router = options.router;
    this.keys = options.keys;
    this.codec = options.codec;
    this.tagTtlMs = options.tagTtlMs ?? 7 * 24 * 60 * 60 * 1000;
    this.batchSize = Math.max(1, options.batchSize ?? 500);
    this.onSecondaryError = options.onSecondaryError;
  }

  /* --------------------------------- reads -------------------------------- */

  async get<T>(storageKey: string, ctx: StoreContext = {}): Promise<CacheEntry<T> | undefined> {
    const raw = await this.readWithFailover(
      (driver) => driver.get(storageKey),
      {
        operation: 'read',
        key: storageKey,
        ...(ctx.cluster !== undefined && { cluster: ctx.cluster }),
      },
      ctx.timeout,
    );

    if (raw === null || raw === undefined) return undefined;
    return this.codec.decode<T>(raw);
  }

  async getMany<T>(
    storageKeys: readonly string[],
    ctx: StoreContext = {},
  ): Promise<Map<string, CacheEntry<T>>> {
    const found = new Map<string, CacheEntry<T>>();
    if (storageKeys.length === 0) return found;

    const rawValues = await this.readWithFailover(
      (driver) => driver.mget(storageKeys),
      { operation: 'read', ...(ctx.cluster !== undefined && { cluster: ctx.cluster }) },
      ctx.timeout,
    );

    if (!rawValues) return found;

    // Decode in parallel: with compression enabled each decode hops to the zlib
    // threadpool, so sequential decoding would serialise the whole batch.
    const decoded = await Promise.all(
      rawValues.map(async (raw, index) => {
        if (raw === null) return undefined;
        const key = storageKeys[index];
        if (key === undefined) return undefined;
        return [key, await this.codec.decode<T>(raw)] as const;
      }),
    );

    for (const entry of decoded) {
      if (entry) found.set(entry[0], entry[1]);
    }
    return found;
  }

  async has(storageKey: string, ctx: StoreContext = {}): Promise<boolean> {
    const exists = await this.readWithFailover(
      (driver) => driver.exists(storageKey),
      {
        operation: 'read',
        key: storageKey,
        ...(ctx.cluster !== undefined && { cluster: ctx.cluster }),
      },
      ctx.timeout,
    );
    return exists === true;
  }

  /* -------------------------------- writes -------------------------------- */

  async set<T>(storageKey: string, entry: CacheEntry<T>, ctx: StoreContext = {}): Promise<void> {
    const payload = await this.codec.encode(entry);
    const ttlMs = entry.expiresAt > 0 ? Math.max(1, entry.expiresAt - Date.now()) : 0;
    const tags = entry.tags ?? [];

    await this.writeWithFanout(
      async (driver) => {
        const writeValue = driver.set(storageKey, payload, ttlMs > 0 ? { ttlMs } : {});

        if (tags.length === 0) {
          await writeValue;
          return;
        }

        // The value and its tag-index entries are independent keys, so issuing
        // them concurrently rather than in sequence halves the latency of a
        // tagged write — measurably, from ~195µs to ~95µs against a local Redis.
        //
        // Ordering buys nothing here. Whichever lands first, a concurrent
        // `invalidateTag` can still interleave between them, and the index is
        // already documented as tolerating members that no longer exist. Both
        // commands are idempotent, so a retry of the whole callback is safe.
        await Promise.all([
          writeValue,
          driver.saddMany(
            tags.map((tag) => ({
              key: this.keys.tagKey(tag),
              members: [storageKey],
              ttlMs: this.tagTtlMs,
            })),
          ),
        ]);
      },
      {
        operation: 'write',
        key: storageKey,
        ...(ctx.cluster !== undefined && { cluster: ctx.cluster }),
      },
      ctx.timeout,
    );
  }

  async setMany<T>(
    entries: ReadonlyMap<string, CacheEntry<T>>,
    ctx: StoreContext = {},
  ): Promise<void> {
    if (entries.size === 0) return;

    const now = Date.now();
    const commands = await Promise.all(
      [...entries].map(async ([storageKey, entry]) => ({
        key: storageKey,
        value: await this.codec.encode(entry),
        ttlMs: entry.expiresAt > 0 ? Math.max(1, entry.expiresAt - now) : 0,
        tags: entry.tags ?? [],
      })),
    );

    // Group tag members so a batch touching 200 keys with the same tag issues one
    // SADD with 200 members rather than 200 single-member SADDs.
    const membersByTag = new Map<string, string[]>();
    for (const command of commands) {
      for (const tag of command.tags) {
        const tagKey = this.keys.tagKey(tag);
        const members = membersByTag.get(tagKey);
        if (members) members.push(command.key);
        else membersByTag.set(tagKey, [command.key]);
      }
    }

    await this.writeWithFanout(
      async (driver) => {
        // Value batches stay sequential so the pipeline size stays bounded, but
        // the tag index is an independent set of keys and rides alongside them.
        const writeValues = (async () => {
          for (const batch of chunk(commands, this.batchSize)) {
            await driver.setMany(
              batch.map(({ key, value, ttlMs }) => ({ key, value, ...(ttlMs > 0 && { ttlMs }) })),
            );
          }
        })();

        if (membersByTag.size === 0) {
          await writeValues;
          return;
        }

        await Promise.all([
          writeValues,
          driver.saddMany(
            [...membersByTag].map(([key, members]) => ({ key, members, ttlMs: this.tagTtlMs })),
          ),
        ]);
      },
      { operation: 'write', ...(ctx.cluster !== undefined && { cluster: ctx.cluster }) },
      ctx.timeout,
    );
  }

  async delete(storageKeys: readonly string[], ctx: StoreContext = {}): Promise<number> {
    if (storageKeys.length === 0) return 0;

    const deleted = await this.writeWithFanout(
      async (driver) => {
        let total = 0;
        for (const batch of chunk(storageKeys, this.batchSize)) {
          total += await driver.del(batch);
        }
        return total;
      },
      { operation: 'write', ...(ctx.cluster !== undefined && { cluster: ctx.cluster }) },
      ctx.timeout,
    );

    return deleted ?? 0;
  }

  async touch(storageKey: string, ttlMs: number, ctx: StoreContext = {}): Promise<boolean> {
    const result = await this.writeWithFanout(
      (driver) => driver.pexpire(storageKey, ttlMs),
      {
        operation: 'write',
        key: storageKey,
        ...(ctx.cluster !== undefined && { cluster: ctx.cluster }),
      },
      ctx.timeout,
    );
    return result === true;
  }

  async increment(
    storageKey: string,
    delta: number,
    ttlMs: number,
    ctx: StoreContext = {},
  ): Promise<number> {
    const result = await this.writeWithFanout(
      (driver) => driver.incrBy(storageKey, delta, ttlMs),
      {
        operation: 'write',
        key: storageKey,
        ...(ctx.cluster !== undefined && { cluster: ctx.cluster }),
      },
      ctx.timeout,
    );

    if (result === undefined) {
      throw new RedisConnectionError('increment produced no result', {
        context: { key: storageKey },
      });
    }
    return result;
  }

  /* --------------------------------- tags --------------------------------- */

  async keysByTag(tag: string, ctx: StoreContext = {}): Promise<string[]> {
    const tagKey = this.keys.tagKey(tag);
    const members = await this.readWithFailover(
      (driver) => collectCursor(driver.sscan(tagKey, this.batchSize)),
      {
        operation: 'read',
        key: tagKey,
        ...(ctx.cluster !== undefined && { cluster: ctx.cluster }),
      },
      // Cursor walks are unbounded by nature — a tag with a million members
      // legitimately takes longer than the per-command timeout. Bounding them
      // with the normal deadline would make large tags permanently
      // un-invalidatable.
      ctx.timeout ?? 0,
    );
    return members ?? [];
  }

  /**
   * Deletes every key carrying `tag`, then the tag index itself.
   *
   * The index is read with SSCAN rather than SMEMBERS: a tag covering a hundred
   * thousand keys would otherwise return in one reply, blocking the server while
   * it serialises and spiking memory on both ends.
   *
   * The index is allowed to contain keys that have already expired — deleting
   * them is a cheap no-op, and maintaining a reverse key→tags index to keep it
   * exact would double the cost of *every* write to make *rare* invalidations
   * marginally cheaper. Tag Sets carry their own TTL so abandoned ones expire.
   */
  async dropTag(tag: string, ctx: StoreContext = {}): Promise<number> {
    const unbounded: StoreContext = { ...ctx, timeout: ctx.timeout ?? 0 };
    const members = await this.keysByTag(tag, unbounded);
    const tagKey = this.keys.tagKey(tag);

    if (members.length === 0) {
      await this.delete([tagKey], unbounded);
      return 0;
    }

    const deleted = await this.delete(members, unbounded);
    await this.delete([tagKey], unbounded);
    return deleted;
  }

  /* -------------------------------- keyspace ------------------------------ */

  /**
   * Removes every key in this cache's namespace.
   *
   * Uses SCAN, never FLUSHDB. Namespaced caches routinely share a Redis instance
   * with other applications — sessions, queues, rate limiters — and `clear()`
   * must not be capable of destroying them.
   */
  async clear(ctx: StoreContext = {}): Promise<number> {
    const pattern = this.keys.scanPattern();

    const deleted = await this.writeWithFanout(
      async (driver) => {
        let total = 0;
        for await (const batch of driver.scan(pattern, this.batchSize)) {
          if (batch.length > 0) total += await driver.del(batch);
        }
        return total;
      },
      { operation: 'write', ...(ctx.cluster !== undefined && { cluster: ctx.cluster }) },
      // As with tag scans, a full-namespace SCAN is not a per-command operation.
      ctx.timeout ?? 0,
    );

    return deleted ?? 0;
  }

  async close(): Promise<void> {
    // Connection lifecycle belongs to the ClusterRegistry, which may be shared
    // with other stores (pub/sub, locking). Closing it here would be a
    // use-after-free for those.
  }

  /* -------------------------------- internals ----------------------------- */

  private async readWithFailover<T>(
    operation: (driver: CacheDriver) => Promise<T>,
    ctx: { operation: 'read'; key?: string; cluster?: string },
    timeoutMs?: number,
  ): Promise<T | undefined> {
    const connections = this.router.selectRead(ctx) as readonly ClusterConnection[];
    if (connections.length === 0) {
      throw new RedisConnectionError('No Redis cluster available for read', { context: ctx });
    }

    let lastError: unknown;
    for (const connection of connections) {
      try {
        return await connection.execute(operation, timeoutMs);
      } catch (error) {
        lastError = error;
        // Fall through to the next candidate. The breaker on the failed
        // connection has already recorded this.
      }
    }

    throw toCacheError(lastError, 'All Redis read targets failed', {
      ...ctx,
      clusters: connections.map((connection) => connection.name),
    });
  }

  private async writeWithFanout<T>(
    operation: (driver: CacheDriver) => Promise<T>,
    ctx: { operation: 'write'; key?: string; cluster?: string },
    timeoutMs?: number,
  ): Promise<T | undefined> {
    const connections = this.router.selectWrite(ctx) as readonly ClusterConnection[];
    const [authoritative, ...secondaries] = connections;

    if (!authoritative) {
      throw new RedisConnectionError('No writable Redis cluster available', { context: ctx });
    }

    const secondaryWrites = secondaries.map((connection) =>
      connection.execute(operation, timeoutMs).catch((error: unknown) => {
        this.onSecondaryError?.(connection.name, error);
        return undefined;
      }),
    );

    try {
      return await authoritative.execute(operation, timeoutMs);
    } finally {
      // Awaited so a `close()` immediately after a write cannot tear down the
      // connection mid-command, but never awaited *before* the caller's result.
      await Promise.allSettled(secondaryWrites);
    }
  }
}
