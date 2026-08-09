import { ConfigurationError, RedisConnectionError } from '../errors/index.js';
import type { CircuitBreakerConfig, ClusterConfig } from '../types/config.js';
import type { ClusterHealth, ClusterRole, RoutableConnection } from '../types/interfaces.js';
import { CircuitBreaker, type CircuitState } from '../utils/circuitBreaker.js';
import { retry, type RetryPolicy } from '../utils/retry.js';
import { parseDuration } from '../utils/ttl.js';
import { withTimeout } from '../utils/async.js';
import type { CacheDriver } from './driver.js';
import { createDriverFromConfig } from './ioredisDriver.js';

export interface ClusterConnectionListeners {
  readonly onError?: (cluster: string, error: Error) => void;
  readonly onConnect?: (cluster: string) => void;
  readonly onDisconnect?: (cluster: string) => void;
  readonly onCircuitChange?: (cluster: string, from: CircuitState, to: CircuitState) => void;
}

export interface ClusterConnectionOptions {
  readonly name: string;
  readonly config: ClusterConfig;
  readonly retryPolicy: RetryPolicy;
  readonly circuitBreaker: CircuitBreakerConfig;
  readonly operationTimeoutMs: number;
  readonly listeners?: ClusterConnectionListeners;
}

/**
 * One named Redis deployment, with everything that makes talking to it safe:
 * lazy connection, retries, a circuit breaker, per-call deadlines and a latency
 * probe.
 *
 * The layering is intentional and ordered:
 *
 * ```
 *   timeout  →  breaker  →  retry  →  driver
 * ```
 *
 * The breaker sits *outside* the retry so that an open circuit rejects instantly
 * instead of burning the whole retry budget first, and so a single logical
 * operation counts as one failure rather than three. The timeout sits outside
 * everything so a call's total latency is bounded regardless of how many
 * attempts happen underneath.
 */
export class ClusterConnection implements RoutableConnection {
  readonly name: string;
  readonly role: ClusterRole;
  readonly region: string | undefined;
  readonly weight: number;
  readonly readOnly: boolean;

  private readonly config: ClusterConfig;
  private readonly retryPolicy: RetryPolicy;
  private readonly breaker: CircuitBreaker;
  private readonly operationTimeoutMs: number;
  private readonly listeners: ClusterConnectionListeners;
  private readonly breakerEnabled: boolean;

  private driver: CacheDriver | undefined;
  private driverPromise: Promise<CacheDriver> | undefined;
  private probeTimer: NodeJS.Timeout | undefined;
  private latency: number | undefined;
  private closed = false;

  constructor(options: ClusterConnectionOptions) {
    this.name = options.name;
    this.config = options.config;
    this.role = options.config.role ?? 'primary';
    this.region = options.config.region;
    this.weight = options.config.weight ?? 1;
    this.readOnly = options.config.readOnly ?? this.role === 'replica';
    this.operationTimeoutMs = options.operationTimeoutMs;
    this.listeners = options.listeners ?? {};

    this.retryPolicy = {
      ...options.retryPolicy,
      ...options.config.retry,
      // A circuit-open rejection must never be retried: the whole point of the
      // breaker is to stop generating load against a failing dependency.
      isRetryable: (error: unknown) => !isCircuitOpen(error),
    };

    const breakerConfig = { ...options.circuitBreaker, ...options.config.circuitBreaker };
    this.breakerEnabled = breakerConfig.enabled ?? true;
    this.breaker = new CircuitBreaker(this.name, {
      failureThreshold: breakerConfig.failureThreshold ?? 5,
      successThreshold: breakerConfig.successThreshold ?? 2,
      resetTimeoutMs: breakerConfig.resetTimeout
        ? parseDuration(breakerConfig.resetTimeout)
        : 10_000,
      rollingWindowMs: breakerConfig.rollingWindow
        ? parseDuration(breakerConfig.rollingWindow)
        : 30_000,
      onStateChange: (from, to) => this.listeners.onCircuitChange?.(this.name, from, to),
    });
  }

  /** False when the breaker is open or the connection has been closed. */
  get available(): boolean {
    return !this.closed && !(this.breakerEnabled && this.breaker.isOpen);
  }

  get latencyMs(): number | undefined {
    return this.latency;
  }

  get circuitState(): CircuitState {
    return this.breaker.currentState;
  }

  /**
   * Resolves the driver, constructing and connecting it on first use.
   *
   * Lazy so that `createCache()` stays synchronous and an application that never
   * touches a given cluster never opens a socket to it.
   */
  async getDriver(): Promise<CacheDriver> {
    if (this.closed) throw new RedisConnectionError(`Cluster "${this.name}" is closed`);
    if (this.driver) return this.driver;

    this.driverPromise ??= this.initialiseDriver().catch((error: unknown) => {
      this.driverPromise = undefined; // let a later call retry construction
      throw error;
    });

    return this.driverPromise;
  }

  /** Eagerly opens the connection. Optional — `execute` connects on demand. */
  async connect(): Promise<void> {
    await this.getDriver();
  }

  /**
   * Runs `operation` against the driver under timeout → breaker → retry.
   *
   * @param timeoutMs per-call override; falls back to the configured default.
   */
  async execute<T>(operation: (driver: CacheDriver) => Promise<T>, timeoutMs?: number): Promise<T> {
    const deadline = timeoutMs ?? this.operationTimeoutMs;

    const run = async (): Promise<T> => {
      const driver = await this.getDriver();
      return retry(() => operation(driver), this.retryPolicy);
    };

    const guarded = this.breakerEnabled ? () => this.breaker.execute(run) : run;

    try {
      return await withTimeout(guarded(), deadline, `Redis operation timed out on "${this.name}"`, {
        cluster: this.name,
      });
    } catch (error) {
      // A timeout is a failure signal for the breaker too — a Redis that hangs
      // is at least as damaging as one that refuses connections.
      if (this.breakerEnabled && !isCircuitOpen(error)) this.breaker.recordFailure();
      this.listeners.onError?.(
        this.name,
        error instanceof Error ? error : new Error(String(error)),
      );
      throw error;
    }
  }

  /** Measures RTT and refreshes the latency estimate used by `read-nearest`. */
  async probe(): Promise<number | undefined> {
    try {
      const driver = await this.getDriver();
      const rtt = await driver.ping();
      // Exponentially weighted moving average: responsive to a real shift while
      // ignoring a single unlucky sample.
      this.latency = this.latency === undefined ? rtt : this.latency * 0.7 + rtt * 0.3;
      return this.latency;
    } catch {
      this.latency = undefined;
      return undefined;
    }
  }

  async health(): Promise<ClusterHealth> {
    const status = this.resolveStatus();
    return {
      name: this.name,
      role: this.role,
      ...(this.region !== undefined ? { region: this.region } : {}),
      status,
      circuit: this.breaker.currentState,
      latencyMs: this.latency,
    };
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;

    if (this.probeTimer) clearInterval(this.probeTimer);

    const driver = this.driver;
    this.driver = undefined;
    this.driverPromise = undefined;

    if (driver) {
      await driver.quit().catch(() => undefined);
      this.listeners.onDisconnect?.(this.name);
    }
  }

  /** Forces the breaker closed. For operational tooling and tests. */
  resetCircuit(): void {
    this.breaker.reset();
  }

  private async initialiseDriver(): Promise<CacheDriver> {
    const driver = await createDriverFromConfig(this.name, this.config);

    driver.onError((error) => this.listeners.onError?.(this.name, error));
    driver.onClose(() => this.listeners.onDisconnect?.(this.name));
    driver.onReady(() => this.listeners.onConnect?.(this.name));

    await driver.connect();

    this.driver = driver;
    this.startProbe();
    return driver;
  }

  private startProbe(): void {
    const interval = this.config.pingIntervalMs ?? 15_000;
    if (interval <= 0 || this.probeTimer) return;

    void this.probe();
    this.probeTimer = setInterval(() => void this.probe(), interval);
    this.probeTimer.unref?.();
  }

  private resolveStatus(): ClusterHealth['status'] {
    if (this.closed || this.driver?.status === 'closed') return 'offline';
    if (this.breakerEnabled && this.breaker.currentState !== 'closed') return 'degraded';
    if (this.driver === undefined) return 'connecting';

    switch (this.driver.status) {
      case 'ready':
        return 'ready';
      case 'connecting':
      case 'idle':
        return 'connecting';
      default:
        return 'offline';
    }
  }
}

function isCircuitOpen(error: unknown): boolean {
  return (
    typeof error === 'object' &&
    error !== null &&
    (error as { code?: string }).code === 'ERR_CACHE_CIRCUIT_OPEN'
  );
}

/**
 * The set of configured clusters.
 *
 * A plain registry rather than a singleton: two caches in one process may point
 * at entirely different Redis deployments, and global state would make that
 * impossible — as well as making tests order-dependent.
 */
export class ClusterRegistry {
  private readonly connections = new Map<string, ClusterConnection>();

  constructor(connections: readonly ClusterConnection[] = []) {
    for (const connection of connections) this.add(connection);
  }

  add(connection: ClusterConnection): void {
    if (this.connections.has(connection.name)) {
      throw new ConfigurationError(`Duplicate cluster name "${connection.name}"`);
    }
    this.connections.set(connection.name, connection);
  }

  get(name: string): ClusterConnection | undefined {
    return this.connections.get(name);
  }

  /** @throws {ConfigurationError} when the name is not configured. */
  require(name: string): ClusterConnection {
    const connection = this.connections.get(name);
    if (!connection) {
      throw new ConfigurationError(
        `Unknown cluster "${name}". Configured: [${this.names.join(', ')}]`,
      );
    }
    return connection;
  }

  get all(): readonly ClusterConnection[] {
    return [...this.connections.values()];
  }

  get names(): readonly string[] {
    return [...this.connections.keys()];
  }

  get isEmpty(): boolean {
    return this.connections.size === 0;
  }

  byRole(role: ClusterRole): readonly ClusterConnection[] {
    return this.all.filter((connection) => connection.role === role);
  }

  /**
   * The write authority. Falls back to the first configured cluster when no
   * cluster declares the `primary` role, so a single-cluster setup needs no
   * `role` field at all.
   */
  get primary(): ClusterConnection | undefined {
    return this.byRole('primary')[0] ?? this.all[0];
  }

  get replicas(): readonly ClusterConnection[] {
    return this.byRole('replica');
  }

  async connectAll(): Promise<void> {
    const results = await Promise.allSettled(this.all.map((connection) => connection.connect()));
    const failures = results.filter(
      (result): result is PromiseRejectedResult => result.status === 'rejected',
    );

    // Partial availability is still availability: a replica being down must not
    // stop the application from booting against a healthy primary.
    if (failures.length === this.connections.size && failures.length > 0) {
      throw new RedisConnectionError('Failed to connect to any configured Redis cluster', {
        cause: failures[0]?.reason,
        context: { clusters: this.names },
      });
    }
  }

  async closeAll(): Promise<void> {
    await Promise.allSettled(this.all.map((connection) => connection.close()));
    this.connections.clear();
  }
}
