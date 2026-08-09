import type { LatencySnapshot, MetricsSnapshot } from '../types/interfaces.js';
import { type Clock, systemClock } from '../utils/time.js';

/**
 * Fixed-size latency reservoir.
 *
 * Percentiles need a sample, and an unbounded array of every observation is a
 * memory leak with extra steps. This keeps the most recent N samples in a
 * pre-allocated `Float64Array` ring — zero allocation per observation, constant
 * memory — and sorts a copy only when a snapshot is actually requested.
 *
 * The trade-off is honest: these are percentiles over a recent window, not over
 * all time. That is what you want operationally anyway, since a p99 polluted by
 * a deploy six hours ago tells you nothing about now. For exact global
 * percentiles, export raw observations to Prometheus via a plugin.
 */
export class LatencyRecorder {
  private readonly samples: Float64Array;
  private readonly capacity: number;
  private cursor = 0;
  private filled = 0;
  private total = 0;
  private observations = 0;
  private max = 0;

  constructor(capacity = 1024) {
    this.capacity = Math.max(16, capacity);
    this.samples = new Float64Array(this.capacity);
  }

  record(milliseconds: number): void {
    if (!Number.isFinite(milliseconds) || milliseconds < 0) return;
    this.samples[this.cursor] = milliseconds;
    this.cursor = (this.cursor + 1) % this.capacity;
    if (this.filled < this.capacity) this.filled += 1;
    this.total += milliseconds;
    this.observations += 1;
    if (milliseconds > this.max) this.max = milliseconds;
  }

  /** Times `operation`, recording its duration whether it resolves or rejects. */
  async time<T>(operation: () => Promise<T>): Promise<T> {
    const started = process.hrtime.bigint();
    try {
      return await operation();
    } finally {
      this.record(Number(process.hrtime.bigint() - started) / 1e6);
    }
  }

  snapshot(): LatencySnapshot {
    if (this.filled === 0) {
      return { count: 0, meanMs: 0, p50Ms: 0, p95Ms: 0, p99Ms: 0, maxMs: 0 };
    }

    const window = this.samples.slice(0, this.filled);
    window.sort();

    return {
      count: this.observations,
      meanMs: round(this.total / this.observations),
      p50Ms: round(percentile(window, 0.5)),
      p95Ms: round(percentile(window, 0.95)),
      p99Ms: round(percentile(window, 0.99)),
      maxMs: round(this.max),
    };
  }

  reset(): void {
    this.samples.fill(0);
    this.cursor = 0;
    this.filled = 0;
    this.total = 0;
    this.observations = 0;
    this.max = 0;
  }
}

function percentile(sorted: Float64Array, quantile: number): number {
  const index = Math.min(sorted.length - 1, Math.max(0, Math.ceil(quantile * sorted.length) - 1));
  return sorted[index] ?? 0;
}

function round(value: number): number {
  return Math.round(value * 1000) / 1000;
}

/** Every monotonically-increasing counter the cache maintains. */
export interface CacheCounters {
  hits: number;
  misses: number;
  memoryHits: number;
  redisHits: number;
  dbHits: number;
  sets: number;
  deletes: number;
  errors: number;
  coalesced: number;
  locksAcquired: number;
  lockTimeouts: number;
  staleServed: number;
  backgroundRefreshes: number;
  invalidationsSent: number;
  invalidationsReceived: number;
  circuitOpens: number;
}

export type CounterName = keyof CacheCounters;

export interface MetricsCollectorOptions {
  readonly enabled?: boolean;
  /** Reservoir size per latency series. Defaults to `1024`. */
  readonly sampleSize?: number;
  readonly clock?: Clock;
}

/**
 * Aggregates counters and latency series for one cache instance.
 *
 * Not a singleton and not global: two caches in the same process report
 * separately, which is the only way per-namespace hit rates mean anything.
 * Metrics are collected in-process and exposed as a pull-based snapshot; pushing
 * to a metrics backend is a plugin's job, not this class's.
 */
export class MetricsCollector {
  private readonly enabled: boolean;
  private readonly clock: Clock;
  private readonly startedAt: number;

  private readonly counters: CacheCounters = {
    hits: 0,
    misses: 0,
    memoryHits: 0,
    redisHits: 0,
    dbHits: 0,
    sets: 0,
    deletes: 0,
    errors: 0,
    coalesced: 0,
    locksAcquired: 0,
    lockTimeouts: 0,
    staleServed: 0,
    backgroundRefreshes: 0,
    invalidationsSent: 0,
    invalidationsReceived: 0,
    circuitOpens: 0,
  };

  readonly getLatency: LatencyRecorder;
  readonly setLatency: LatencyRecorder;
  readonly loaderLatency: LatencyRecorder;
  readonly lockWaitLatency: LatencyRecorder;

  constructor(options: MetricsCollectorOptions = {}) {
    this.enabled = options.enabled ?? true;
    this.clock = options.clock ?? systemClock;
    this.startedAt = this.clock.now();
    const size = options.sampleSize ?? 1024;
    this.getLatency = new LatencyRecorder(size);
    this.setLatency = new LatencyRecorder(size);
    this.loaderLatency = new LatencyRecorder(size);
    this.lockWaitLatency = new LatencyRecorder(size);
  }

  increment(counter: CounterName, by = 1): void {
    if (!this.enabled) return;
    this.counters[counter] += by;
  }

  recordGet(ms: number): void {
    if (this.enabled) this.getLatency.record(ms);
  }

  recordSet(ms: number): void {
    if (this.enabled) this.setLatency.record(ms);
  }

  recordLoader(ms: number): void {
    if (this.enabled) this.loaderLatency.record(ms);
  }

  recordLockWait(ms: number): void {
    if (this.enabled) this.lockWaitLatency.record(ms);
  }

  snapshot(): MetricsSnapshot {
    const { hits, misses, memoryHits } = this.counters;
    const lookups = hits + misses;

    return {
      ...this.counters,
      hitRate: lookups === 0 ? 0 : round(hits / lookups),
      memoryHitRate: lookups === 0 ? 0 : round(memoryHits / lookups),
      latency: {
        get: this.getLatency.snapshot(),
        set: this.setLatency.snapshot(),
        loader: this.loaderLatency.snapshot(),
        lockWait: this.lockWaitLatency.snapshot(),
      },
      uptimeMs: this.clock.now() - this.startedAt,
      collectedAt: this.clock.now(),
    };
  }

  reset(): void {
    for (const key of Object.keys(this.counters) as CounterName[]) this.counters[key] = 0;
    this.getLatency.reset();
    this.setLatency.reset();
    this.loaderLatency.reset();
    this.lockWaitLatency.reset();
  }
}
