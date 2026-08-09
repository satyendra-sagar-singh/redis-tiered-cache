/**
 * Injectable clock.
 *
 * Every expiry, breaker window and latency measurement goes through this instead
 * of calling `Date.now()` directly. It costs one indirection on paths that are
 * already doing I/O, and it buys deterministic tests for TTL behaviour without
 * fake timers leaking across test files.
 */
export interface Clock {
  /** Wall-clock milliseconds since the epoch. Used for absolute expiry stamps. */
  now(): number;
  /**
   * Monotonic milliseconds. Immune to NTP steps and DST, so durations measured
   * with it can never come out negative.
   */
  monotonic(): number;
}

export const systemClock: Clock = Object.freeze({
  now: () => Date.now(),
  monotonic: () => Number(process.hrtime.bigint() / 1_000_000n),
});

/** Deterministic clock for tests and simulations. */
export class ManualClock implements Clock {
  private wall: number;
  private mono: number;

  constructor(startedAt = 1_700_000_000_000) {
    this.wall = startedAt;
    this.mono = 0;
  }

  now(): number {
    return this.wall;
  }

  monotonic(): number {
    return this.mono;
  }

  /** Advances both clocks by `ms`. */
  advance(ms: number): void {
    this.wall += ms;
    this.mono += ms;
  }
}

/** High-resolution elapsed-time measurement in fractional milliseconds. */
export function startTimer(): () => number {
  const started = process.hrtime.bigint();
  return () => Number(process.hrtime.bigint() - started) / 1e6;
}
