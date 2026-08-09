import { toCacheError } from '../errors/index.js';
import type {
  InvalidationBus,
  InvalidationMessage,
  InvalidationType,
} from '../types/interfaces.js';
import type { ClusterConnection } from './cluster.js';
import type { DriverSubscriber } from './driver.js';

export interface RedisInvalidationBusOptions {
  /** Connection carrying pub/sub traffic. Usually the primary. */
  readonly connection: ClusterConnection;
  readonly channel: string;
  /** This process's id; used to filter our own broadcasts. */
  readonly instanceId: string;
  /**
   * Key prefix of the originating cache, stamped onto every message. Needed by
   * prefix-scoped operations such as `clear`, whose effect cannot be expressed
   * as a list of keys.
   */
  readonly namespace?: string;
  /** Coalescing window in ms. `0` publishes immediately. */
  readonly batchWindowMs?: number;
  readonly maxBatchSize?: number;
  readonly onError?: (error: Error) => void;
}

/**
 * Cross-instance invalidation over Redis Pub/Sub.
 *
 * ### Why broadcast invalidations instead of values
 *
 * A `set` publishes "key X changed", not "key X is now Y". Broadcasting values
 * would keep every instance's L1 warm, but it also means every write is
 * multiplied by the fleet size in both bandwidth and memory, and every instance
 * caches keys it may never read. Invalidation messages are a few dozen bytes
 * regardless of value size, and the next reader re-populates L1 from Redis at
 * the cost of one round trip.
 *
 * ### Delivery guarantees
 *
 * Redis Pub/Sub is fire-and-forget: a subscriber that is disconnected at the
 * moment of publish never receives the message. This is a deliberate, bounded
 * risk — the mitigation is a *short L1 TTL*, which caps how long any instance
 * can serve a value it should have dropped. If your workload cannot tolerate
 * that window at all, the value does not belong in L1; set `memory.enabled:
 * false` for those keys or use `skipMemory`.
 *
 * Redis Streams or a keyspace-notification consumer group would give at-least-once
 * delivery, at the cost of persistence, consumer-group management and much
 * higher latency. For an L1 coherence hint, that is the wrong trade.
 */
export class RedisInvalidationBus implements InvalidationBus {
  private readonly connection: ClusterConnection;
  private readonly channel: string;
  private readonly instanceId: string;
  private readonly namespace: string | undefined;
  private readonly batchWindowMs: number;
  private readonly maxBatchSize: number;
  private readonly onError: ((error: Error) => void) | undefined;

  private subscriber: DriverSubscriber | undefined;
  private handler: ((message: InvalidationMessage) => void) | undefined;
  private closed = false;

  /** Pending broadcasts, grouped by type so a flush emits one message per type. */
  private readonly pending = new Map<InvalidationType, { keys: Set<string>; tags: Set<string> }>();
  private flushTimer: NodeJS.Timeout | undefined;

  constructor(options: RedisInvalidationBusOptions) {
    this.connection = options.connection;
    this.channel = options.channel;
    this.instanceId = options.instanceId;
    this.namespace = options.namespace;
    this.batchWindowMs = Math.max(0, options.batchWindowMs ?? 0);
    this.maxBatchSize = Math.max(1, options.maxBatchSize ?? 500);
    this.onError = options.onError;
  }

  get connected(): boolean {
    return this.subscriber?.connected ?? false;
  }

  async publish(message: InvalidationMessage): Promise<void> {
    if (this.closed) return;

    if (this.batchWindowMs === 0) {
      await this.send(message);
      return;
    }

    this.enqueue(message);
  }

  /**
   * Subscribes to the channel.
   *
   * ioredis re-subscribes automatically after a reconnect, so a transient
   * network partition self-heals; messages published during the gap are lost,
   * which is the documented trade-off above.
   */
  async subscribe(handler: (message: InvalidationMessage) => void): Promise<void> {
    this.handler = handler;
    if (this.subscriber) return;

    const driver = await this.connection.getDriver();
    this.subscriber = await driver.createSubscriber();

    await this.subscriber.subscribe(this.channel, (raw) => this.receive(raw));
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;

    if (this.flushTimer) {
      clearTimeout(this.flushTimer);
      this.flushTimer = undefined;
    }
    // Drain buffered invalidations so a graceful shutdown does not strand other
    // instances with stale L1 entries.
    await this.flush().catch(() => undefined);

    const subscriber = this.subscriber;
    this.subscriber = undefined;
    this.handler = undefined;
    if (subscriber) await subscriber.close().catch(() => undefined);
  }

  /* -------------------------------- internals ----------------------------- */

  private receive(raw: Buffer): void {
    if (!this.handler) return;

    let message: InvalidationMessage;
    try {
      message = JSON.parse(raw.toString('utf8')) as InvalidationMessage;
    } catch (error) {
      this.onError?.(toCacheError(error, 'Failed to parse invalidation message'));
      return;
    }

    // Ignore our own broadcasts: otherwise a `set` would immediately evict the
    // L1 entry the same process just wrote.
    if (message.o === this.instanceId) return;

    // No namespace filtering: keys on the wire are fully qualified, so a message
    // from a sibling namespace names keys this cache does not hold and deleting
    // them is a no-op. Filtering here would instead break `namespace()` children,
    // which deliberately share one subscription to avoid a connection per tenant.

    try {
      this.handler(message);
    } catch (error) {
      this.onError?.(toCacheError(error, 'Invalidation handler threw'));
    }
  }

  private async send(message: InvalidationMessage): Promise<void> {
    const payload = Buffer.from(JSON.stringify(message), 'utf8');
    try {
      await this.connection.execute((driver) => driver.publish(this.channel, payload));
    } catch (error) {
      // A failed broadcast degrades coherence but must never fail the write that
      // triggered it — the value is already durably in Redis.
      this.onError?.(toCacheError(error, 'Failed to publish invalidation'));
    }
  }

  private enqueue(message: InvalidationMessage): void {
    let bucket = this.pending.get(message.t);
    if (!bucket) {
      bucket = { keys: new Set<string>(), tags: new Set<string>() };
      this.pending.set(message.t, bucket);
    }

    for (const key of message.k ?? []) bucket.keys.add(key);
    for (const tag of message.g ?? []) bucket.tags.add(tag);

    // Flush early when a bucket fills, so a burst of writes does not build one
    // enormous message that stalls the subscriber decoding it.
    if (bucket.keys.size >= this.maxBatchSize || bucket.tags.size >= this.maxBatchSize) {
      void this.flush();
      return;
    }

    if (!this.flushTimer) {
      this.flushTimer = setTimeout(() => void this.flush(), this.batchWindowMs);
      this.flushTimer.unref?.();
    }
  }

  private async flush(): Promise<void> {
    if (this.flushTimer) {
      clearTimeout(this.flushTimer);
      this.flushTimer = undefined;
    }
    if (this.pending.size === 0) return;

    const batches = [...this.pending];
    this.pending.clear();

    await Promise.all(
      batches.map(([type, bucket]) =>
        this.send({
          t: type,
          o: this.instanceId,
          ts: Date.now(),
          ...(this.namespace !== undefined && { n: this.namespace }),
          ...(bucket.keys.size > 0 && { k: [...bucket.keys] }),
          ...(bucket.tags.size > 0 && { g: [...bucket.tags] }),
        }),
      ),
    );
  }
}

/**
 * No-op bus for memory-only caches and for deployments that deliberately opt out
 * of cross-instance coherence.
 *
 * Having a null object rather than an `if (bus)` check at every mutation site
 * keeps the orchestration code branch-free and makes "invalidation disabled" a
 * configuration choice instead of a scattered special case.
 */
export class NoopInvalidationBus implements InvalidationBus {
  readonly connected = false;

  async publish(): Promise<void> {
    /* intentionally empty */
  }

  async subscribe(): Promise<void> {
    /* intentionally empty */
  }

  async close(): Promise<void> {
    /* intentionally empty */
  }
}
