/**
 * The Redis abstraction boundary.
 *
 * This is deliberately *not* a RESP command surface. It exposes the handful of
 * **capabilities** the cache needs, with the semantics it needs — notably
 * `delIfEqual` / `pexpireIfEqual`, which are compare-and-swap operations that
 * happen to be implemented with Lua on a real server.
 *
 * Three things follow from designing the seam this way:
 *
 * 1. Core code never constructs a Redis command, so it cannot accidentally
 *    depend on ioredis-specific argument quirks.
 * 2. The entire test suite — including pub/sub, locking, cluster failover and
 *    stampede behaviour — runs against an in-memory driver with no server.
 * 3. Adding a node-redis or Valkey adapter is a new file, not a refactor.
 *
 * Byte-level I/O: values are `Buffer` in both directions. Redis is binary-safe
 * and forcing UTF-8 strings would corrupt MessagePack and compressed payloads.
 */

export type DriverStatus = 'idle' | 'connecting' | 'ready' | 'closed' | 'error';

export interface SetCommandOptions {
  /** Expiry in ms. Omitted or `0` stores the key without a TTL. */
  readonly ttlMs?: number;
  /** `SET ... NX` — only write if the key does not exist. */
  readonly ifNotExists?: boolean;
}

export interface BulkSetCommand {
  readonly key: string;
  readonly value: Buffer;
  readonly ttlMs?: number;
}

export interface BulkSetMembersCommand {
  readonly key: string;
  readonly members: readonly string[];
  /** Refresh the set's own TTL so orphaned tag indexes self-clean. */
  readonly ttlMs?: number;
}

/** Receives messages for one or more channels on a dedicated connection. */
export interface DriverSubscriber {
  subscribe(channel: string, handler: (message: Buffer) => void): Promise<void>;
  unsubscribe(channel: string): Promise<void>;
  close(): Promise<void>;
  readonly connected: boolean;
}

export type Unsubscribe = () => void;

export interface CacheDriver {
  /** Identifies the driver in logs and errors, e.g. `ioredis`, `memory`. */
  readonly name: string;

  /** True for Redis Cluster, which constrains multi-key operations to a slot. */
  readonly isCluster: boolean;

  readonly status: DriverStatus;

  connect(): Promise<void>;

  /** Graceful shutdown. Must be idempotent. */
  quit(): Promise<void>;

  /** Round-trip probe. Resolves with the measured RTT in milliseconds. */
  ping(): Promise<number>;

  /* ----------------------------- string values ---------------------------- */

  get(key: string): Promise<Buffer | null>;

  /**
   * Multi-get. Implementations must return an array positionally aligned with
   * `keys`, using `null` for misses — callers rely on the index correspondence.
   */
  mget(keys: readonly string[]): Promise<(Buffer | null)[]>;

  /** Resolves `false` when `ifNotExists` was set and the key already existed. */
  set(key: string, value: Buffer, options?: SetCommandOptions): Promise<boolean>;

  /** Pipelined multi-set. Not atomic; partial application is possible on error. */
  setMany(commands: readonly BulkSetCommand[]): Promise<void>;

  /** Returns the number of keys actually removed. */
  del(keys: readonly string[]): Promise<number>;

  exists(key: string): Promise<boolean>;

  /** Resolves `false` if the key does not exist. */
  pexpire(key: string, ttlMs: number): Promise<boolean>;

  /** Remaining TTL in ms; `-1` no expiry, `-2` no such key (Redis semantics). */
  pttl(key: string): Promise<number>;

  /**
   * Atomic counter. When `ttlMs > 0`, the expiry is applied only if the key had
   * none — refreshing a counter's TTL on every increment would make it immortal
   * under sustained traffic.
   */
  incrBy(key: string, delta: number, ttlMs?: number): Promise<number>;

  /* --------------------------------- sets --------------------------------- */

  sadd(key: string, members: readonly string[], ttlMs?: number): Promise<number>;

  /** Pipelined multi-set-add, used to write the tag index in one round trip. */
  saddMany(commands: readonly BulkSetMembersCommand[]): Promise<void>;

  srem(key: string, members: readonly string[]): Promise<number>;

  scard(key: string): Promise<number>;

  /** Cursor-based set iteration. Yields batches; never materialises the set. */
  sscan(key: string, count?: number): AsyncIterable<string[]>;

  /* -------------------------------- keyspace ------------------------------ */

  /**
   * Cursor-based keyspace iteration. Yields batches of matching keys.
   *
   * Implementations must use SCAN, never KEYS: KEYS is O(N) *and* blocks the
   * server for the whole traversal, which on a large instance is a production
   * incident. On Cluster, every master must be scanned.
   */
  scan(pattern: string, count?: number): AsyncIterable<string[]>;

  /* ---------------------------- compare-and-swap -------------------------- */

  /** Deletes `key` only if its value equals `token`. The safe lock release. */
  delIfEqual(key: string, token: string): Promise<boolean>;

  /** Extends `key`'s TTL only if its value equals `token`. */
  pexpireIfEqual(key: string, token: string, ttlMs: number): Promise<boolean>;

  /* --------------------------------- pubsub ------------------------------- */

  publish(channel: string, message: Buffer): Promise<number>;

  /**
   * Opens a second connection for subscriptions.
   *
   * A subscribed Redis connection may not issue normal commands, so this cannot
   * reuse the command connection — a constraint that has to surface in the
   * driver contract rather than being hidden.
   */
  createSubscriber(): Promise<DriverSubscriber>;

  /* --------------------------------- events ------------------------------- */

  onError(handler: (error: Error) => void): Unsubscribe;
  onReady(handler: () => void): Unsubscribe;
  onClose(handler: () => void): Unsubscribe;
}

/** Collects every key produced by an async-iterable cursor into one array. */
export async function collectCursor(cursor: AsyncIterable<string[]>): Promise<string[]> {
  const out: string[] = [];
  for await (const batch of cursor) out.push(...batch);
  return out;
}
