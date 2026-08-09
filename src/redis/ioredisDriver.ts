import { ConfigurationError, RedisConnectionError } from '../errors/index.js';
import type { ClusterConfig } from '../types/config.js';
import type {
  BulkSetCommand,
  BulkSetMembersCommand,
  CacheDriver,
  DriverStatus,
  DriverSubscriber,
  SetCommandOptions,
  Unsubscribe,
} from './driver.js';

/* -------------------------------------------------------------------------- */
/*                          Structural ioredis typing                          */
/* -------------------------------------------------------------------------- */

/**
 * The slice of ioredis this adapter uses, declared structurally.
 *
 * Typing against `import type { Redis } from 'ioredis'` would make ioredis a
 * hard compile-time dependency of the package — consumers who bring their own
 * driver, and CI jobs that build without optional peers, would both break.
 * Declaring the shape here keeps `tsc` self-contained while still type-checking
 * every call we make.
 */
interface RedisClientLike {
  status: string;
  connect(): Promise<void>;
  quit(): Promise<unknown>;
  disconnect(): void;
  duplicate(): RedisClientLike;
  defineCommand(name: string, definition: { numberOfKeys: number; lua: string }): void;

  ping(): Promise<string>;
  getBuffer(key: string): Promise<Buffer | null>;
  mgetBuffer(keys: string[]): Promise<(Buffer | null)[]>;
  set(key: string, value: Buffer, ...args: (string | number)[]): Promise<string | null>;
  unlink(...keys: string[]): Promise<number>;
  del(...keys: string[]): Promise<number>;
  exists(key: string): Promise<number>;
  pexpire(key: string, ms: number): Promise<number>;
  pttl(key: string): Promise<number>;
  sadd(key: string, ...members: string[]): Promise<number>;
  srem(key: string, ...members: string[]): Promise<number>;
  scard(key: string): Promise<number>;
  sscan(key: string, cursor: string, ...args: (string | number)[]): Promise<[string, string[]]>;
  scan(cursor: string, ...args: (string | number)[]): Promise<[string, string[]]>;
  publish(channel: string, message: Buffer): Promise<number>;
  subscribe(...channels: string[]): Promise<unknown>;
  unsubscribe(...channels: string[]): Promise<unknown>;
  pipeline(): PipelineLike;
  nodes?(role: 'master' | 'slave' | 'all'): RedisClientLike[];

  on(event: string, listener: (...args: never[]) => void): unknown;
  off(event: string, listener: (...args: never[]) => void): unknown;
}

interface PipelineLike {
  get(key: string): PipelineLike;
  getBuffer(key: string): PipelineLike;
  set(key: string, value: Buffer, ...args: (string | number)[]): PipelineLike;
  unlink(key: string): PipelineLike;
  sadd(key: string, ...members: string[]): PipelineLike;
  pexpire(key: string, ms: number): PipelineLike;
  exec(): Promise<Array<[Error | null, unknown]> | null>;
}

/** Scripts registered via `defineCommand`, which uses EVALSHA with auto-fallback. */
type ScriptCommands = {
  tieredCacheDelIfEqual(key: string, token: string): Promise<number>;
  tieredCachePexpireIfEqual(key: string, token: string, ttlMs: number): Promise<number>;
  tieredCacheIncrBy(key: string, delta: number, ttlMs: number): Promise<number>;
};

/* -------------------------------------------------------------------------- */
/*                                 Lua scripts                                 */
/* -------------------------------------------------------------------------- */

/**
 * Compare-and-delete. The only correct way to release a distributed lock:
 * a plain `DEL` would let a caller whose lock already expired delete the lock
 * now legitimately held by someone else, collapsing mutual exclusion exactly
 * when the system is under the load that made the lock expire.
 */
const DEL_IF_EQUAL = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0`;

/** Compare-and-extend. Same fencing rationale as above. */
const PEXPIRE_IF_EQUAL = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0`;

/**
 * Increment with first-write-only expiry.
 *
 * Applying `PEXPIRE` on every increment would keep a hot counter alive forever;
 * applying it never means a counter created by `INCR` has no TTL at all. The
 * TTL is therefore set only when the key currently has none, atomically with
 * the increment so two concurrent callers cannot both skip it.
 */
const INCR_BY = `
local value = redis.call('INCRBY', KEYS[1], ARGV[1])
local ttl = tonumber(ARGV[2])
if ttl > 0 and redis.call('PTTL', KEYS[1]) < 0 then
  redis.call('PEXPIRE', KEYS[1], ttl)
end
return value`;

/* -------------------------------------------------------------------------- */
/*                                   Adapter                                   */
/* -------------------------------------------------------------------------- */

const STATUS_MAP: Readonly<Record<string, DriverStatus>> = Object.freeze({
  wait: 'idle',
  connecting: 'connecting',
  connect: 'connecting',
  reconnecting: 'connecting',
  ready: 'ready',
  close: 'closed',
  end: 'closed',
});

export interface IoRedisDriverOptions {
  readonly name?: string;
  /** Set when the client was supplied by the caller, so we must not close it. */
  readonly owned?: boolean;
}

/**
 * Adapts an ioredis `Redis` or `Cluster` client to {@link CacheDriver}.
 *
 * Cluster-mode caveats are handled here rather than leaking upward:
 * multi-key commands (`MGET`, multi-key `UNLINK`) are illegal across hash slots,
 * so on a cluster they are rewritten as pipelines of single-key commands, which
 * ioredis routes to the correct node individually. Callers see identical
 * semantics either way.
 */
export class IoRedisDriver implements CacheDriver {
  readonly name: string;
  readonly isCluster: boolean;

  private readonly client: RedisClientLike;
  private readonly scripts: ScriptCommands;
  private readonly owned: boolean;
  private connectPromise: Promise<void> | undefined;
  private closed = false;
  private lastError: Error | undefined;

  constructor(client: unknown, options: IoRedisDriverOptions = {}) {
    this.client = client as RedisClientLike;
    this.name = options.name ?? 'ioredis';
    this.owned = options.owned ?? true;
    this.isCluster = typeof this.client.nodes === 'function';

    this.client.defineCommand('tieredCacheDelIfEqual', { numberOfKeys: 1, lua: DEL_IF_EQUAL });
    this.client.defineCommand('tieredCachePexpireIfEqual', {
      numberOfKeys: 1,
      lua: PEXPIRE_IF_EQUAL,
    });
    this.client.defineCommand('tieredCacheIncrBy', { numberOfKeys: 1, lua: INCR_BY });
    this.scripts = this.client as unknown as ScriptCommands;

    this.client.on('error', (error: Error) => {
      this.lastError = error;
    });
  }

  get status(): DriverStatus {
    if (this.closed) return 'closed';
    return STATUS_MAP[this.client.status] ?? 'error';
  }

  /** Idempotent and concurrency-safe: parallel callers share one attempt. */
  async connect(): Promise<void> {
    if (this.closed) throw new RedisConnectionError('Driver has been closed');
    if (this.client.status === 'ready') return;

    this.connectPromise ??= this.client
      .connect()
      .catch((error: unknown) => {
        // ioredis rejects if a connection is already in progress; that is not a
        // failure from our perspective.
        if (this.client.status === 'ready' || this.client.status === 'connecting') return;
        throw new RedisConnectionError(`Failed to connect to Redis (${this.name})`, {
          cause: error,
          context: { cluster: this.name },
        });
      })
      .finally(() => {
        this.connectPromise = undefined;
      });

    return this.connectPromise;
  }

  async quit(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (!this.owned) return; // caller-supplied client: not ours to close

    try {
      await this.client.quit();
    } catch {
      // A server that is already gone rejects QUIT. Force the socket shut so the
      // event loop is not held open by a half-dead connection.
      this.client.disconnect();
    }
  }

  async ping(): Promise<number> {
    const started = process.hrtime.bigint();
    await this.client.ping();
    return Number(process.hrtime.bigint() - started) / 1e6;
  }

  /* ------------------------------ string values --------------------------- */

  async get(key: string): Promise<Buffer | null> {
    return this.client.getBuffer(key);
  }

  async mget(keys: readonly string[]): Promise<(Buffer | null)[]> {
    if (keys.length === 0) return [];
    if (keys.length === 1) return [await this.client.getBuffer(keys[0] as string)];

    if (this.isCluster) {
      // MGET across hash slots is a CROSSSLOT error — and so is a *pipeline*
      // spanning slots, which ioredis rejects with "All keys in the pipeline
      // should belong to the same slots allocation group". Only individually
      // dispatched commands are routed per key. `enableAutoPipelining` (set for
      // cluster connections) then regroups them into one pipeline per node, so
      // this costs roughly the same round trips as a same-slot pipeline would.
      const values = await Promise.all(keys.map((key) => this.client.getBuffer(key)));
      return values.map((value) => (Buffer.isBuffer(value) ? value : null));
    }

    return this.client.mgetBuffer([...keys]);
  }

  async set(key: string, value: Buffer, options: SetCommandOptions = {}): Promise<boolean> {
    const args: (string | number)[] = [];
    if (options.ttlMs !== undefined && options.ttlMs > 0) args.push('PX', Math.ceil(options.ttlMs));
    if (options.ifNotExists === true) args.push('NX');

    const result = await this.client.set(key, value, ...args);
    // `SET ... NX` returns null when the key already existed.
    return result !== null;
  }

  async setMany(commands: readonly BulkSetCommand[]): Promise<void> {
    if (commands.length === 0) return;

    // A batch write almost always spans slots, so on Cluster it must be issued
    // as individual commands rather than one pipeline.
    if (this.isCluster) {
      await Promise.all(
        commands.map((command) =>
          this.set(
            command.key,
            command.value,
            command.ttlMs !== undefined && command.ttlMs > 0 ? { ttlMs: command.ttlMs } : {},
          ),
        ),
      );
      return;
    }

    const pipeline = this.client.pipeline();
    for (const command of commands) {
      if (command.ttlMs !== undefined && command.ttlMs > 0) {
        pipeline.set(command.key, command.value, 'PX', Math.ceil(command.ttlMs));
      } else {
        pipeline.set(command.key, command.value);
      }
    }

    const results = await pipeline.exec();
    this.assertPipelineOk(results, 'setMany');
  }

  async del(keys: readonly string[]): Promise<number> {
    if (keys.length === 0) return 0;

    // UNLINK frees memory on a background thread; DEL blocks the server for the
    // duration of the free, which is measurable on large values.
    if (this.isCluster && keys.length > 1) {
      const removed = await Promise.all(keys.map((key) => this.client.unlink(key)));
      return removed.reduce<number>((total, count) => total + count, 0);
    }

    return this.client.unlink(...keys);
  }

  async exists(key: string): Promise<boolean> {
    return (await this.client.exists(key)) > 0;
  }

  async pexpire(key: string, ttlMs: number): Promise<boolean> {
    return (await this.client.pexpire(key, Math.ceil(ttlMs))) === 1;
  }

  async pttl(key: string): Promise<number> {
    return this.client.pttl(key);
  }

  async incrBy(key: string, delta: number, ttlMs = 0): Promise<number> {
    return this.scripts.tieredCacheIncrBy(key, delta, Math.ceil(ttlMs));
  }

  /* ---------------------------------- sets -------------------------------- */

  async sadd(key: string, members: readonly string[], ttlMs?: number): Promise<number> {
    if (members.length === 0) return 0;
    const added = await this.client.sadd(key, ...members);
    if (ttlMs !== undefined && ttlMs > 0) await this.client.pexpire(key, Math.ceil(ttlMs));
    return added;
  }

  async saddMany(commands: readonly BulkSetMembersCommand[]): Promise<void> {
    if (commands.length === 0) return;

    // Distinct tags hash to distinct slots, so the same Cluster constraint as
    // `setMany` applies: dispatch per tag index rather than in one pipeline.
    if (this.isCluster) {
      await Promise.all(
        commands
          .filter((command) => command.members.length > 0)
          .map((command) => this.sadd(command.key, command.members, command.ttlMs)),
      );
      return;
    }

    const pipeline = this.client.pipeline();
    for (const command of commands) {
      if (command.members.length === 0) continue;
      pipeline.sadd(command.key, ...command.members);
      if (command.ttlMs !== undefined && command.ttlMs > 0) {
        pipeline.pexpire(command.key, Math.ceil(command.ttlMs));
      }
    }

    const results = await pipeline.exec();
    this.assertPipelineOk(results, 'saddMany');
  }

  async srem(key: string, members: readonly string[]): Promise<number> {
    if (members.length === 0) return 0;
    return this.client.srem(key, ...members);
  }

  async scard(key: string): Promise<number> {
    return this.client.scard(key);
  }

  async *sscan(key: string, count = 250): AsyncIterable<string[]> {
    let cursor = '0';
    do {
      const [next, batch] = await this.client.sscan(key, cursor, 'COUNT', count);
      cursor = next;
      if (batch.length > 0) yield batch;
    } while (cursor !== '0');
  }

  /* -------------------------------- keyspace ------------------------------ */

  async *scan(pattern: string, count = 250): AsyncIterable<string[]> {
    // On Cluster, SCAN is per-node: it only ever sees the keys on the node it is
    // issued against, so every master must be walked independently.
    const targets = this.isCluster
      ? (this.client.nodes?.('master') ?? [this.client])
      : [this.client];

    for (const node of targets) {
      let cursor = '0';
      do {
        const [next, batch] = await node.scan(cursor, 'MATCH', pattern, 'COUNT', count);
        cursor = next;
        if (batch.length > 0) yield batch;
      } while (cursor !== '0');
    }
  }

  /* ---------------------------- compare-and-swap -------------------------- */

  async delIfEqual(key: string, token: string): Promise<boolean> {
    return (await this.scripts.tieredCacheDelIfEqual(key, token)) === 1;
  }

  async pexpireIfEqual(key: string, token: string, ttlMs: number): Promise<boolean> {
    return (await this.scripts.tieredCachePexpireIfEqual(key, token, Math.ceil(ttlMs))) === 1;
  }

  /* --------------------------------- pubsub ------------------------------- */

  async publish(channel: string, message: Buffer): Promise<number> {
    return this.client.publish(channel, message);
  }

  async createSubscriber(): Promise<DriverSubscriber> {
    const connection = this.client.duplicate();
    return new IoRedisSubscriber(connection);
  }

  /* --------------------------------- events ------------------------------- */

  onError(handler: (error: Error) => void): Unsubscribe {
    return this.bind('error', handler);
  }

  onReady(handler: () => void): Unsubscribe {
    return this.bind('ready', handler);
  }

  onClose(handler: () => void): Unsubscribe {
    return this.bind('end', handler);
  }

  /** Most recent transport error, for health reporting. */
  get lastConnectionError(): Error | undefined {
    return this.lastError;
  }

  private bind(event: string, handler: (...args: never[]) => void): Unsubscribe {
    this.client.on(event, handler);
    return () => {
      this.client.off(event, handler);
    };
  }

  private assertPipelineOk(
    results: Array<[Error | null, unknown]> | null,
    operation: string,
  ): void {
    if (results === null) return;
    const failure = results.find(([error]) => error !== null);
    if (failure) {
      throw new RedisConnectionError(`Redis ${operation} pipeline failed`, {
        cause: failure[0],
        context: { cluster: this.name, operation },
      });
    }
  }
}

/** Dedicated subscriber connection. A subscribed client cannot run commands. */
class IoRedisSubscriber implements DriverSubscriber {
  private readonly handlers = new Map<string, (message: Buffer) => void>();
  private closed = false;

  constructor(private readonly connection: RedisClientLike) {
    this.connection.on('messageBuffer', (channel: Buffer, message: Buffer) => {
      this.handlers.get(channel.toString('utf8'))?.(message);
    });
  }

  get connected(): boolean {
    return !this.closed && this.connection.status === 'ready';
  }

  async subscribe(channel: string, handler: (message: Buffer) => void): Promise<void> {
    this.handlers.set(channel, handler);
    if (this.connection.status !== 'ready') {
      // `duplicate()` inherits lazyConnect, so the socket may not be open yet.
      await this.connection.connect().catch(() => undefined);
    }
    await this.connection.subscribe(channel);
  }

  async unsubscribe(channel: string): Promise<void> {
    this.handlers.delete(channel);
    await this.connection.unsubscribe(channel);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.handlers.clear();
    try {
      await this.connection.quit();
    } catch {
      this.connection.disconnect();
    }
  }
}

/* -------------------------------------------------------------------------- */
/*                                   Factory                                   */
/* -------------------------------------------------------------------------- */

interface IoRedisModule {
  Redis: new (...args: unknown[]) => RedisClientLike;
  Cluster: new (...args: unknown[]) => RedisClientLike;
  default?: new (...args: unknown[]) => RedisClientLike;
}

let ioredisPromise: Promise<IoRedisModule> | undefined;

async function loadIoRedis(): Promise<IoRedisModule> {
  ioredisPromise ??= import('ioredis')
    .then((mod) => mod as unknown as IoRedisModule)
    .catch((error: unknown) => {
      ioredisPromise = undefined;
      throw new ConfigurationError(
        'Redis support requires the peer dependency "ioredis". Install it with: npm install ioredis. ' +
          'Alternatively, supply your own driver via clusters.<name>.driver.',
        { cause: error },
      );
    });
  return ioredisPromise;
}

/**
 * Builds a driver from cluster configuration.
 *
 * Resolution order — first match wins:
 *   1. `driver`  — a custom {@link CacheDriver}; returned untouched.
 *   2. `client`  — an existing ioredis instance; adopted but never closed by us.
 *   3. `nodes`   — Redis Cluster.
 *   4. `url` / `host` — standalone.
 */
export async function createDriverFromConfig(
  clusterName: string,
  config: ClusterConfig,
): Promise<CacheDriver> {
  if (config.driver) return config.driver;

  const ioredis = await loadIoRedis();

  if (config.client) {
    return new IoRedisDriver(config.client, { name: clusterName, owned: false });
  }

  const baseOptions: Record<string, unknown> = {
    // Explicit connect() calls keep startup ordering under our control and let
    // `createCache()` stay synchronous.
    lazyConnect: true,
    // Queue commands issued before the socket is up rather than rejecting them;
    // the operation timeout is the real backstop.
    enableOfflineQueue: true,
    // Without a cap, a partitioned Redis grows an unbounded queue of pending
    // commands and the process eventually dies of memory exhaustion instead of
    // degrading to the source of truth.
    maxRetriesPerRequest: 2,
    connectTimeout: 5_000,
    ...(config.db !== undefined ? { db: config.db } : {}),
    ...(config.username !== undefined ? { username: config.username } : {}),
    ...(config.password !== undefined ? { password: config.password } : {}),
    ...(config.tls ? { tls: config.tls === true ? {} : config.tls } : {}),
    ...config.options,
  };

  if (config.nodes && config.nodes.length > 0) {
    const client = new ioredis.Cluster([...config.nodes], {
      // Multi-key work on Cluster has to be dispatched one command at a time,
      // because both MGET and pipelines are constrained to a single slot.
      // Auto-pipelining regroups those individual commands into one pipeline per
      // node within the same event-loop tick, recovering nearly all of the
      // batching that a same-slot pipeline would have given.
      enableAutoPipelining: true,
      redisOptions: baseOptions,
      // Reads may be served by replicas only when the deployment says so.
      scaleReads: config.role === 'replica' ? 'slave' : 'master',
      ...(config.options?.clusterOptions as Record<string, unknown> | undefined),
    });
    return new IoRedisDriver(client, { name: clusterName });
  }

  const client = config.url
    ? new ioredis.Redis(config.url, baseOptions)
    : new ioredis.Redis({
        host: config.host ?? '127.0.0.1',
        port: config.port ?? 6379,
        ...baseOptions,
      });

  return new IoRedisDriver(client, { name: clusterName });
}
