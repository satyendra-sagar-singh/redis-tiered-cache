import { LockTimeoutError } from '../errors/index.js';
import type { ClusterConnection } from '../redis/cluster.js';
import type { LockHandle, LockOptions, LockProvider } from '../types/interfaces.js';
import { createDeferred, sleep } from '../utils/async.js';
import { createLockToken } from '../utils/id.js';
import type { KeyBuilder } from '../utils/keys.js';
import { parseDuration } from '../utils/ttl.js';

export interface RedisLockProviderOptions {
  /** Connection hosting the locks. Must be a single authority — see below. */
  readonly connection: ClusterConnection;
  readonly keys: KeyBuilder;
  readonly ttlMs?: number;
  readonly timeoutMs?: number;
  readonly retryDelayMs?: number;
  readonly autoExtend?: boolean;
  readonly onAcquire?: (key: string, token: string, waitedMs: number) => void;
  readonly onRelease?: (key: string, token: string, heldMs: number) => void;
  readonly onTimeout?: (key: string, waitedMs: number) => void;
  readonly onError?: (error: unknown) => void;
}

/**
 * Distributed mutex on a single Redis authority.
 *
 * ### Why not Redlock?
 *
 * Redlock coordinates a majority quorum across N independent masters to survive
 * losing one. It is also, as Kleppmann's critique established, not a *correct*
 * lock in the presence of GC pauses and clock drift — it needs a fencing token
 * validated by the protected resource to be safe.
 *
 * That debate does not apply here, because of what this lock protects. The
 * resource is a cache population, and the worst case of losing mutual exclusion
 * is that two instances run the same loader and write the same value twice.
 * That is a small efficiency loss, never a correctness violation. Paying for
 * quorum — N round trips per acquire, N per release, plus operational complexity
 * — to eliminate a duplicate database read would be a bad trade.
 *
 * **Do not reuse this as a general-purpose lock** for operations with side
 * effects (charging a card, sending an email). Those need real fencing.
 *
 * ### Safety properties that do hold
 *
 * - **No lost locks.** Every lock has a TTL, so a holder that crashes cannot
 *   deadlock the key.
 * - **No stolen releases.** Release and extend are compare-and-swap against a
 *   random token, so a holder whose lock already expired cannot delete the lock
 *   now held by someone else.
 * - **Bounded waiting.** Acquisition gives up after `timeout`, and the caller
 *   decides whether to proceed anyway or fail.
 */
export class RedisLockProvider implements LockProvider {
  private readonly connection: ClusterConnection;
  private readonly keys: KeyBuilder;
  private readonly defaultTtlMs: number;
  private readonly defaultTimeoutMs: number;
  private readonly defaultRetryDelayMs: number;
  private readonly defaultAutoExtend: boolean;
  private readonly options: RedisLockProviderOptions;

  constructor(options: RedisLockProviderOptions) {
    this.options = options;
    this.connection = options.connection;
    this.keys = options.keys;
    this.defaultTtlMs = options.ttlMs ?? 30_000;
    this.defaultTimeoutMs = options.timeoutMs ?? 5_000;
    this.defaultRetryDelayMs = options.retryDelayMs ?? 50;
    this.defaultAutoExtend = options.autoExtend ?? true;
  }

  /**
   * Attempts to acquire the lock, polling until `timeout` elapses.
   *
   * Resolves to `undefined` on timeout rather than throwing: for the read-through
   * path, failing to win the lock is an expected outcome with a legitimate
   * fallback (run the loader anyway), not an exceptional condition. Callers who
   * do want an exception use {@link withLock}.
   */
  async acquire(key: string, options: LockOptions = {}): Promise<LockHandle | undefined> {
    const lockKey = this.keys.lockKey(key);
    const ttlMs = options.ttl ? parseDuration(options.ttl) : this.defaultTtlMs;
    const timeoutMs = options.timeout ? parseDuration(options.timeout) : this.defaultTimeoutMs;
    const retryDelayMs = options.retryDelay
      ? parseDuration(options.retryDelay)
      : this.defaultRetryDelayMs;
    const autoExtend = options.autoExtend ?? this.defaultAutoExtend;

    const token = createLockToken();
    const startedAt = Date.now();
    const deadline = startedAt + timeoutMs;

    for (;;) {
      if (options.signal?.aborted === true) return undefined;

      const outcome = await this.tryAcquire(lockKey, token, ttlMs);

      // Redis is unreachable or its circuit is open. Polling for the full
      // timeout would add seconds of latency to every single `wrap()` during an
      // outage — the exact stall the circuit breaker exists to prevent. Give up
      // at once and let the caller fall back to unsynchronised loading.
      if (outcome === 'unavailable') return undefined;

      if (outcome === 'acquired') {
        const waitedMs = Date.now() - startedAt;
        this.options.onAcquire?.(key, token, waitedMs);
        return new RedisLockHandle({
          key,
          lockKey,
          token,
          ttlMs,
          waitedMs,
          autoExtend,
          connection: this.connection,
          onRelease: this.options.onRelease,
          onError: this.options.onError,
        });
      }

      if (Date.now() + retryDelayMs > deadline) {
        this.options.onTimeout?.(key, Date.now() - startedAt);
        return undefined;
      }

      // A small fixed poll rather than exponential backoff: the expected hold
      // time is one loader execution, and backing off aggressively would leave
      // the key uncached for far longer than the holder actually took.
      await sleep(retryDelayMs, options.signal).catch(() => undefined);
    }
  }

  /**
   * Acquires, runs, and releases — with release guaranteed even if `fn` throws.
   * @throws {LockTimeoutError} when the lock cannot be acquired in time.
   */
  async withLock<T>(
    key: string,
    fn: (lock: LockHandle) => Promise<T>,
    options: LockOptions = {},
  ): Promise<T> {
    const lock = await this.acquire(key, options);
    if (!lock) {
      throw new LockTimeoutError(`Timed out acquiring lock for "${key}"`, {
        context: { key, operation: 'lock' },
      });
    }

    try {
      return await fn(lock);
    } finally {
      await lock.release();
    }
  }

  /**
   * One acquisition attempt.
   *
   * The three outcomes are deliberately distinct. `taken` means the protocol is
   * working and someone else is loading, so waiting is productive. `unavailable`
   * means the lock *service* is down, so waiting achieves nothing — collapsing
   * the two into a boolean is what makes a cache outage look like a hang.
   */
  private async tryAcquire(
    lockKey: string,
    token: string,
    ttlMs: number,
  ): Promise<'acquired' | 'taken' | 'unavailable'> {
    try {
      const acquired = await this.connection.execute((driver) =>
        driver.set(lockKey, Buffer.from(token, 'utf8'), { ttlMs, ifNotExists: true }),
      );
      return acquired ? 'acquired' : 'taken';
    } catch (error) {
      this.options.onError?.(error);
      return 'unavailable';
    }
  }
}

interface RedisLockHandleOptions {
  readonly key: string;
  readonly lockKey: string;
  readonly token: string;
  readonly ttlMs: number;
  readonly waitedMs: number;
  readonly autoExtend: boolean;
  readonly connection: ClusterConnection;
  readonly onRelease?: (key: string, token: string, heldMs: number) => void;
  readonly onError?: (error: unknown) => void;
}

/** A held lock, optionally self-renewing. */
class RedisLockHandle implements LockHandle {
  readonly key: string;
  readonly token: string;
  readonly acquiredAt: number;
  readonly waitedMs: number;

  private readonly lockKey: string;
  private readonly ttlMs: number;
  private readonly connection: ClusterConnection;
  private readonly options: RedisLockHandleOptions;
  private extendTimer: NodeJS.Timeout | undefined;
  private released = false;

  constructor(options: RedisLockHandleOptions) {
    this.options = options;
    this.key = options.key;
    this.lockKey = options.lockKey;
    this.token = options.token;
    this.ttlMs = options.ttlMs;
    this.waitedMs = options.waitedMs;
    this.connection = options.connection;
    this.acquiredAt = Date.now();

    if (options.autoExtend) this.startAutoExtend();
  }

  get held(): boolean {
    return !this.released;
  }

  async extend(ttlMs: number = this.ttlMs): Promise<boolean> {
    if (this.released) return false;
    try {
      return await this.connection.execute((driver) =>
        driver.pexpireIfEqual(this.lockKey, this.token, ttlMs),
      );
    } catch (error) {
      this.options.onError?.(error);
      return false;
    }
  }

  async release(): Promise<boolean> {
    if (this.released) return false;
    this.released = true;
    this.stopAutoExtend();

    try {
      const deleted = await this.connection.execute((driver) =>
        driver.delIfEqual(this.lockKey, this.token),
      );
      this.options.onRelease?.(this.key, this.token, Date.now() - this.acquiredAt);
      return deleted;
    } catch (error) {
      // The lock's TTL is the backstop: a failed release delays the next
      // acquisition by at most one TTL rather than deadlocking the key.
      this.options.onError?.(error);
      return false;
    }
  }

  /**
   * Renews at half the TTL — the standard lease-renewal interval. It leaves a
   * full half-TTL of slack for a renewal to fail and be retried before the lock
   * would actually expire.
   */
  private startAutoExtend(): void {
    const interval = Math.max(50, Math.floor(this.ttlMs / 2));
    this.extendTimer = setInterval(() => {
      void this.extend().then((extended) => {
        // Losing the lock mid-flight means someone else owns it now. Stop
        // renewing rather than fighting for a lock we no longer hold.
        if (!extended) this.stopAutoExtend();
      });
    }, interval);
    this.extendTimer.unref?.();
  }

  private stopAutoExtend(): void {
    if (this.extendTimer) {
      clearInterval(this.extendTimer);
      this.extendTimer = undefined;
    }
  }
}

/**
 * Process-local lock provider for memory-only caches.
 *
 * When there is no Redis there is, by definition, exactly one process holding
 * this cache, so an in-process mutex provides the same guarantee a distributed
 * lock would — with none of the network cost.
 */
export class MemoryLockProvider implements LockProvider {
  private readonly held = new Map<string, Promise<void>>();
  private readonly defaultTimeoutMs: number;

  constructor(options: { timeoutMs?: number } = {}) {
    this.defaultTimeoutMs = options.timeoutMs ?? 5_000;
  }

  async acquire(key: string, options: LockOptions = {}): Promise<LockHandle | undefined> {
    const timeoutMs = options.timeout ? parseDuration(options.timeout) : this.defaultTimeoutMs;
    const startedAt = Date.now();

    while (this.held.has(key)) {
      if (Date.now() - startedAt >= timeoutMs) return undefined;
      // Wait for the current holder rather than polling a timer.
      await Promise.race([this.held.get(key), sleep(timeoutMs)]).catch(() => undefined);
    }

    const gate = createDeferred<void>();
    this.held.set(key, gate.promise);
    const token = createLockToken();
    const acquiredAt = Date.now();
    let released = false;

    const release = async (): Promise<boolean> => {
      if (released) return false;
      released = true;
      this.held.delete(key);
      gate.resolve();
      return true;
    };

    return {
      key,
      token,
      acquiredAt,
      waitedMs: acquiredAt - startedAt,
      get held(): boolean {
        return !released;
      },
      extend: async () => !released,
      release,
    };
  }

  async withLock<T>(
    key: string,
    fn: (lock: LockHandle) => Promise<T>,
    options: LockOptions = {},
  ): Promise<T> {
    const lock = await this.acquire(key, options);
    if (!lock) throw new LockTimeoutError(`Timed out acquiring in-process lock for "${key}"`);
    try {
      return await fn(lock);
    } finally {
      await lock.release();
    }
  }
}
