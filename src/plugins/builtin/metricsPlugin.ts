import type { CacheApi, CachePlugin, MetricsSnapshot } from '../../types/interfaces.js';

export interface MetricsPluginOptions {
  /** Receives a snapshot on every tick. Ship it to StatsD, OTel, Prometheus… */
  readonly report: (snapshot: MetricsSnapshot) => void | Promise<void>;
  /** Reporting interval in ms. Defaults to `60_000`. */
  readonly intervalMs?: number;
  /** Emit one final snapshot on shutdown. Defaults to `true`. */
  readonly reportOnClose?: boolean;
  readonly onError?: (error: unknown) => void;
}

/**
 * Periodically exports the metrics snapshot to an external system.
 *
 * The cache collects metrics itself — that is a core concern, not a plugin's —
 * but *where those metrics go* is entirely application-specific. Pushing them is
 * therefore a plugin, and a thin one: it owns a timer and a callback, nothing
 * more.
 *
 * The timer is unref'd, so a metrics exporter can never be the reason a process
 * refuses to exit.
 *
 * ```ts
 * cache.use(new MetricsPlugin({
 *   intervalMs: 15_000,
 *   report: (snapshot) => statsd.gauge('cache.hit_rate', snapshot.hitRate),
 * }));
 * ```
 */
export class MetricsPlugin implements CachePlugin {
  readonly name = 'metrics';

  private readonly options: MetricsPluginOptions;
  private cache: CacheApi | undefined;
  private timer: NodeJS.Timeout | undefined;

  constructor(options: MetricsPluginOptions) {
    this.options = options;
  }

  onInit(cache: CacheApi): void {
    this.cache = cache;
    const interval = this.options.intervalMs ?? 60_000;
    if (interval <= 0) return;

    this.timer = setInterval(() => void this.flush(), interval);
    this.timer.unref?.();
  }

  async onClose(): Promise<void> {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
    if (this.options.reportOnClose ?? true) await this.flush();
    this.cache = undefined;
  }

  /** Forces an immediate report. Useful in tests and before a deliberate exit. */
  async flush(): Promise<void> {
    if (!this.cache) return;
    try {
      await this.options.report(this.cache.metrics());
    } catch (error) {
      // A metrics backend being down must never propagate into cache operations.
      this.options.onError?.(error);
    }
  }
}
