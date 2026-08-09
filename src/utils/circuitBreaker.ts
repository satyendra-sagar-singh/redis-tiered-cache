import { CircuitOpenError } from '../errors/index.js';
import { type Clock, systemClock } from './time.js';

export type CircuitState = 'closed' | 'open' | 'half-open';

export interface CircuitBreakerOptions {
  /** Consecutive failures (or failure-rate breaches) before opening. */
  readonly failureThreshold?: number;
  /** How long to stay open before admitting a probe. */
  readonly resetTimeoutMs?: number;
  /** Successful probes required in half-open before closing. */
  readonly successThreshold?: number;
  /** Rolling window over which failures are counted. */
  readonly rollingWindowMs?: number;
  /** Per-call deadline. `0` disables. */
  readonly callTimeoutMs?: number;
  readonly clock?: Clock;
  readonly onStateChange?: (from: CircuitState, to: CircuitState, name: string) => void;
}

export interface CircuitBreakerSnapshot {
  readonly name: string;
  readonly state: CircuitState;
  readonly failures: number;
  readonly successes: number;
  readonly lastFailureAt: number | undefined;
  readonly openedAt: number | undefined;
  readonly nextAttemptAt: number | undefined;
}

/**
 * Circuit breaker guarding a single Redis connection.
 *
 * Rationale: when Redis is down, every cache call still pays the full connect
 * timeout before failing over. At even moderate request rates that converts a
 * cache outage into an application outage through event-loop and socket
 * exhaustion. The breaker turns a slow failure into an instant one, so traffic
 * degrades to L1 + source instead of stalling.
 *
 * Failures are counted in a rolling window rather than as a raw running total.
 * A pure consecutive-failure counter is reset by a single lucky success, which
 * lets a connection flapping at a 50% error rate stay closed indefinitely.
 */
export class CircuitBreaker {
  readonly name: string;
  private readonly failureThreshold: number;
  private readonly resetTimeoutMs: number;
  private readonly successThreshold: number;
  private readonly rollingWindowMs: number;
  private readonly clock: Clock;
  private readonly onStateChange:
    ((from: CircuitState, to: CircuitState, name: string) => void) | undefined;

  private state: CircuitState = 'closed';
  private failureTimestamps: number[] = [];
  private halfOpenSuccesses = 0;
  private openedAt: number | undefined;
  private lastFailureAt: number | undefined;

  constructor(name: string, options: CircuitBreakerOptions = {}) {
    this.name = name;
    this.failureThreshold = Math.max(1, options.failureThreshold ?? 5);
    this.resetTimeoutMs = Math.max(1, options.resetTimeoutMs ?? 10_000);
    this.successThreshold = Math.max(1, options.successThreshold ?? 2);
    this.rollingWindowMs = Math.max(1, options.rollingWindowMs ?? 30_000);
    this.clock = options.clock ?? systemClock;
    this.onStateChange = options.onStateChange;
  }

  get currentState(): CircuitState {
    this.refresh();
    return this.state;
  }

  /** True when a call would be rejected without being attempted. */
  get isOpen(): boolean {
    return this.currentState === 'open';
  }

  /**
   * Runs `operation` under the breaker.
   * @throws {CircuitOpenError} immediately when the circuit is open.
   */
  async execute<T>(operation: () => Promise<T>): Promise<T> {
    this.refresh();

    if (this.state === 'open') {
      throw new CircuitOpenError(
        `Circuit "${this.name}" is open; call rejected without being attempted`,
        { context: { cluster: this.name, nextAttemptAt: this.nextAttemptAt() } },
      );
    }

    try {
      const result = await operation();
      this.recordSuccess();
      return result;
    } catch (error) {
      this.recordFailure();
      throw error;
    }
  }

  recordSuccess(): void {
    if (this.state === 'half-open') {
      this.halfOpenSuccesses += 1;
      if (this.halfOpenSuccesses >= this.successThreshold) this.transition('closed');
      return;
    }
    // A success in the closed state retires one unit of accumulated failure,
    // so a connection that recovers gradually walks back from the edge.
    this.failureTimestamps.shift();
  }

  recordFailure(): void {
    const now = this.clock.monotonic();
    this.lastFailureAt = now;

    if (this.state === 'half-open') {
      // The probe failed — go straight back to open and restart the cooldown.
      this.transition('open');
      return;
    }

    this.failureTimestamps.push(now);
    this.pruneWindow(now);
    if (this.failureTimestamps.length >= this.failureThreshold) this.transition('open');
  }

  /** Forces the breaker closed. Exposed for operational tooling and tests. */
  reset(): void {
    this.failureTimestamps = [];
    this.halfOpenSuccesses = 0;
    this.openedAt = undefined;
    this.transition('closed');
  }

  snapshot(): CircuitBreakerSnapshot {
    this.refresh();
    return {
      name: this.name,
      state: this.state,
      failures: this.failureTimestamps.length,
      successes: this.halfOpenSuccesses,
      lastFailureAt: this.lastFailureAt,
      openedAt: this.openedAt,
      nextAttemptAt: this.nextAttemptAt(),
    };
  }

  private nextAttemptAt(): number | undefined {
    return this.openedAt === undefined ? undefined : this.openedAt + this.resetTimeoutMs;
  }

  /** Promotes open → half-open once the cooldown has elapsed. */
  private refresh(): void {
    if (this.state !== 'open' || this.openedAt === undefined) return;
    if (this.clock.monotonic() - this.openedAt >= this.resetTimeoutMs) {
      this.transition('half-open');
    }
  }

  private pruneWindow(now: number): void {
    const cutoff = now - this.rollingWindowMs;
    while (this.failureTimestamps.length > 0 && (this.failureTimestamps[0] as number) < cutoff) {
      this.failureTimestamps.shift();
    }
  }

  private transition(next: CircuitState): void {
    if (this.state === next) return;
    const previous = this.state;
    this.state = next;

    if (next === 'open') {
      this.openedAt = this.clock.monotonic();
      this.halfOpenSuccesses = 0;
    } else if (next === 'half-open') {
      this.halfOpenSuccesses = 0;
    } else {
      this.failureTimestamps = [];
      this.halfOpenSuccesses = 0;
      this.openedAt = undefined;
    }

    this.onStateChange?.(previous, next, this.name);
  }
}
