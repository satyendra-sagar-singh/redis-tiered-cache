import type {
  BulkSetCommand,
  BulkSetMembersCommand,
  CacheDriver,
  DriverStatus,
  DriverSubscriber,
  SetCommandOptions,
  Unsubscribe,
} from '../../src/redis/driver.js';

/**
 * An in-memory Redis substitute that implements the driver contract exactly.
 *
 * This is the payoff of putting a capability interface between the cache and
 * ioredis: the entire suite — stampede protection, distributed locking, pub/sub
 * invalidation across "instances", cluster failover, circuit breaking — runs
 * deterministically with no server, no ports and no cleanup.
 *
 * A `FakeRedisServer` is one logical Redis. Attaching two drivers to the same
 * server models two processes talking to the same instance; attaching them to
 * different servers models separate clusters.
 */

interface StringEntry {
  value: Buffer;
  expiresAt: number;
}

interface SetEntry {
  members: Set<string>;
  expiresAt: number;
}

export interface FailureInjection {
  /** Fail the next N commands, then recover. */
  failNext?: number;
  /** Fail every command until cleared. */
  failAlways?: boolean;
  /** Artificial per-command latency in ms. */
  latencyMs?: number;
  /** Error thrown on an injected failure. */
  error?: Error;
}

export class FakeRedisServer {
  readonly strings = new Map<string, StringEntry>();
  readonly sets = new Map<string, SetEntry>();
  readonly channels = new Map<string, Set<(message: Buffer) => void>>();

  /** Every command executed, for assertions about round-trip counts. */
  readonly commandLog: string[] = [];

  private failure: FailureInjection = {};

  /** Overrideable clock so TTL behaviour can be tested without real waiting. */
  now: () => number = () => Date.now();

  inject(failure: FailureInjection): void {
    this.failure = { ...failure };
  }

  clearFailures(): void {
    this.failure = {};
  }

  reset(): void {
    this.strings.clear();
    this.sets.clear();
    this.channels.clear();
    this.commandLog.length = 0;
    this.failure = {};
  }

  get size(): number {
    this.expireAll();
    return this.strings.size;
  }

  /** Called by the driver before every command. Applies latency and failures. */
  async gate(command: string): Promise<void> {
    this.commandLog.push(command);

    if (this.failure.latencyMs !== undefined && this.failure.latencyMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, this.failure.latencyMs));
    }

    if (this.failure.failAlways === true) {
      throw this.failure.error ?? new Error('FakeRedis: injected failure');
    }

    if (this.failure.failNext !== undefined && this.failure.failNext > 0) {
      this.failure.failNext -= 1;
      throw this.failure.error ?? new Error('FakeRedis: injected failure');
    }
  }

  readString(key: string): StringEntry | undefined {
    const entry = this.strings.get(key);
    if (!entry) return undefined;
    if (entry.expiresAt > 0 && entry.expiresAt <= this.now()) {
      this.strings.delete(key);
      return undefined;
    }
    return entry;
  }

  readSet(key: string): SetEntry | undefined {
    const entry = this.sets.get(key);
    if (!entry) return undefined;
    if (entry.expiresAt > 0 && entry.expiresAt <= this.now()) {
      this.sets.delete(key);
      return undefined;
    }
    return entry;
  }

  private expireAll(): void {
    const now = this.now();
    for (const [key, entry] of this.strings) {
      if (entry.expiresAt > 0 && entry.expiresAt <= now) this.strings.delete(key);
    }
    for (const [key, entry] of this.sets) {
      if (entry.expiresAt > 0 && entry.expiresAt <= now) this.sets.delete(key);
    }
  }
}

export interface MemoryDriverOptions {
  readonly name?: string;
  readonly isCluster?: boolean;
}

export class MemoryDriver implements CacheDriver {
  readonly name: string;
  readonly isCluster: boolean;

  private readonly server: FakeRedisServer;
  private state: DriverStatus = 'idle';
  private readonly errorHandlers = new Set<(error: Error) => void>();
  private readonly readyHandlers = new Set<() => void>();
  private readonly closeHandlers = new Set<() => void>();

  constructor(server: FakeRedisServer, options: MemoryDriverOptions = {}) {
    this.server = server;
    this.name = options.name ?? 'memory-driver';
    this.isCluster = options.isCluster ?? false;
  }

  get status(): DriverStatus {
    return this.state;
  }

  async connect(): Promise<void> {
    this.state = 'ready';
    for (const handler of this.readyHandlers) handler();
  }

  async quit(): Promise<void> {
    this.state = 'closed';
    for (const handler of this.closeHandlers) handler();
  }

  async ping(): Promise<number> {
    await this.server.gate('ping');
    return 0.1;
  }

  async get(key: string): Promise<Buffer | null> {
    await this.server.gate(`get ${key}`);
    return this.server.readString(key)?.value ?? null;
  }

  async mget(keys: readonly string[]): Promise<(Buffer | null)[]> {
    await this.server.gate(`mget ${keys.length}`);
    return keys.map((key) => this.server.readString(key)?.value ?? null);
  }

  async set(key: string, value: Buffer, options: SetCommandOptions = {}): Promise<boolean> {
    await this.server.gate(`set ${key}`);

    if (options.ifNotExists === true && this.server.readString(key) !== undefined) return false;

    this.server.strings.set(key, {
      value: Buffer.from(value),
      expiresAt: options.ttlMs && options.ttlMs > 0 ? this.server.now() + options.ttlMs : 0,
    });
    return true;
  }

  async setMany(commands: readonly BulkSetCommand[]): Promise<void> {
    await this.server.gate(`setMany ${commands.length}`);
    for (const command of commands) {
      this.server.strings.set(command.key, {
        value: Buffer.from(command.value),
        expiresAt: command.ttlMs && command.ttlMs > 0 ? this.server.now() + command.ttlMs : 0,
      });
    }
  }

  async del(keys: readonly string[]): Promise<number> {
    await this.server.gate(`del ${keys.length}`);
    let removed = 0;
    for (const key of keys) {
      if (this.server.strings.delete(key)) removed += 1;
      if (this.server.sets.delete(key)) removed += 1;
    }
    return removed;
  }

  async exists(key: string): Promise<boolean> {
    await this.server.gate(`exists ${key}`);
    return this.server.readString(key) !== undefined || this.server.readSet(key) !== undefined;
  }

  async pexpire(key: string, ttlMs: number): Promise<boolean> {
    await this.server.gate(`pexpire ${key}`);
    const entry = this.server.readString(key);
    if (!entry) return false;
    entry.expiresAt = ttlMs > 0 ? this.server.now() + ttlMs : 0;
    return true;
  }

  async pttl(key: string): Promise<number> {
    await this.server.gate(`pttl ${key}`);
    const entry = this.server.readString(key);
    if (!entry) return -2;
    if (entry.expiresAt === 0) return -1;
    return Math.max(0, entry.expiresAt - this.server.now());
  }

  async incrBy(key: string, delta: number, ttlMs = 0): Promise<number> {
    await this.server.gate(`incrby ${key}`);
    const entry = this.server.readString(key);
    const current = entry ? Number(entry.value.toString('utf8')) : 0;
    const next = (Number.isFinite(current) ? current : 0) + delta;

    // Mirrors the Lua script: apply the TTL only when the key had none.
    const expiresAt =
      entry && entry.expiresAt > 0
        ? entry.expiresAt
        : ttlMs > 0
          ? this.server.now() + ttlMs
          : (entry?.expiresAt ?? 0);

    this.server.strings.set(key, { value: Buffer.from(String(next), 'utf8'), expiresAt });
    return next;
  }

  async sadd(key: string, members: readonly string[], ttlMs?: number): Promise<number> {
    await this.server.gate(`sadd ${key}`);
    let entry = this.server.readSet(key);
    if (!entry) {
      entry = { members: new Set<string>(), expiresAt: 0 };
      this.server.sets.set(key, entry);
    }

    let added = 0;
    for (const member of members) {
      if (!entry.members.has(member)) {
        entry.members.add(member);
        added += 1;
      }
    }
    if (ttlMs !== undefined && ttlMs > 0) entry.expiresAt = this.server.now() + ttlMs;
    return added;
  }

  async saddMany(commands: readonly BulkSetMembersCommand[]): Promise<void> {
    for (const command of commands) {
      await this.sadd(command.key, command.members, command.ttlMs);
    }
  }

  async srem(key: string, members: readonly string[]): Promise<number> {
    await this.server.gate(`srem ${key}`);
    const entry = this.server.readSet(key);
    if (!entry) return 0;
    let removed = 0;
    for (const member of members) {
      if (entry.members.delete(member)) removed += 1;
    }
    return removed;
  }

  async scard(key: string): Promise<number> {
    await this.server.gate(`scard ${key}`);
    return this.server.readSet(key)?.members.size ?? 0;
  }

  async *sscan(key: string, count = 250): AsyncIterable<string[]> {
    await this.server.gate(`sscan ${key}`);
    const entry = this.server.readSet(key);
    if (!entry) return;

    const members = [...entry.members];
    for (let index = 0; index < members.length; index += count) {
      yield members.slice(index, index + count);
    }
  }

  async *scan(pattern: string, count = 250): AsyncIterable<string[]> {
    await this.server.gate(`scan ${pattern}`);
    const matcher = globToRegExp(pattern);
    const matches = [
      ...[...this.server.strings.keys()].filter((key) => matcher.test(key)),
      ...[...this.server.sets.keys()].filter((key) => matcher.test(key)),
    ];

    for (let index = 0; index < matches.length; index += count) {
      yield matches.slice(index, index + count);
    }
  }

  async delIfEqual(key: string, token: string): Promise<boolean> {
    await this.server.gate(`delIfEqual ${key}`);
    const entry = this.server.readString(key);
    if (!entry || entry.value.toString('utf8') !== token) return false;
    this.server.strings.delete(key);
    return true;
  }

  async pexpireIfEqual(key: string, token: string, ttlMs: number): Promise<boolean> {
    await this.server.gate(`pexpireIfEqual ${key}`);
    const entry = this.server.readString(key);
    if (!entry || entry.value.toString('utf8') !== token) return false;
    entry.expiresAt = this.server.now() + ttlMs;
    return true;
  }

  async publish(channel: string, message: Buffer): Promise<number> {
    await this.server.gate(`publish ${channel}`);
    const handlers = this.server.channels.get(channel);
    if (!handlers) return 0;

    const payload = Buffer.from(message);
    // Deliver asynchronously: real pub/sub is never synchronous with the
    // publish, and tests that pass only because delivery was synchronous would
    // be lying about production behaviour.
    for (const handler of handlers) setImmediate(() => handler(payload));
    return handlers.size;
  }

  async createSubscriber(): Promise<DriverSubscriber> {
    return new MemorySubscriber(this.server);
  }

  onError(handler: (error: Error) => void): Unsubscribe {
    this.errorHandlers.add(handler);
    return () => this.errorHandlers.delete(handler);
  }

  onReady(handler: () => void): Unsubscribe {
    this.readyHandlers.add(handler);
    return () => this.readyHandlers.delete(handler);
  }

  onClose(handler: () => void): Unsubscribe {
    this.closeHandlers.add(handler);
    return () => this.closeHandlers.delete(handler);
  }

  /** Test helper: simulate a transport-level error reaching listeners. */
  emitError(error: Error): void {
    for (const handler of this.errorHandlers) handler(error);
  }
}

class MemorySubscriber implements DriverSubscriber {
  private readonly bound = new Map<string, (message: Buffer) => void>();
  private closed = false;

  constructor(private readonly server: FakeRedisServer) {}

  get connected(): boolean {
    return !this.closed;
  }

  async subscribe(channel: string, handler: (message: Buffer) => void): Promise<void> {
    let handlers = this.server.channels.get(channel);
    if (!handlers) {
      handlers = new Set();
      this.server.channels.set(channel, handlers);
    }
    handlers.add(handler);
    this.bound.set(channel, handler);
  }

  async unsubscribe(channel: string): Promise<void> {
    const handler = this.bound.get(channel);
    if (handler) this.server.channels.get(channel)?.delete(handler);
    this.bound.delete(channel);
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const [channel, handler] of this.bound) {
      this.server.channels.get(channel)?.delete(handler);
    }
    this.bound.clear();
  }
}

/** Translates a Redis glob into a regular expression. Supports `*` and `?`. */
function globToRegExp(pattern: string): RegExp {
  const escaped = pattern.replace(/[.+^${}()|[\]\\]/g, '\\$&');
  return new RegExp(`^${escaped.replace(/\*/g, '.*').replace(/\?/g, '.')}$`);
}

/** Waits for queued pub/sub deliveries (which use `setImmediate`) to drain. */
export function flushMicrotasks(times = 3): Promise<void> {
  return new Promise((resolve) => {
    let remaining = times;
    const tick = (): void => {
      remaining -= 1;
      if (remaining <= 0) resolve();
      else setImmediate(tick);
    };
    setImmediate(tick);
  });
}
