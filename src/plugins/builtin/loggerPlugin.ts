import type {
  AfterDeleteContext,
  AfterGetContext,
  AfterSetContext,
  CachePlugin,
  ErrorContext,
} from '../../types/interfaces.js';

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

/**
 * Minimal structured-logger contract.
 *
 * Deliberately narrow so pino, winston, bunyan or `console` all satisfy it
 * without an adapter. Taking a dependency on any specific logger would force it
 * on every consumer of the package.
 */
export interface Logger {
  debug(message: string, meta?: Record<string, unknown>): void;
  info(message: string, meta?: Record<string, unknown>): void;
  warn(message: string, meta?: Record<string, unknown>): void;
  error(message: string, meta?: Record<string, unknown>): void;
}

export interface LoggerPluginOptions {
  readonly logger?: Logger;
  /** Minimum level to emit. Defaults to `info`. */
  readonly level?: LogLevel;
  /**
   * Log every hit and miss. Off by default — at production request rates this
   * produces one log line per cache read, which is how you turn a cache into a
   * log-ingestion bill.
   */
  readonly logReads?: boolean;
  /** Log writes and deletes. Defaults to `true`. */
  readonly logWrites?: boolean;
  /** Emit a warning when an operation exceeds this many ms. `0` disables. */
  readonly slowThresholdMs?: number;
  /** Redact or transform keys before they reach the log (e.g. PII in keys). */
  readonly keyFormatter?: (key: string) => string;
}

const LEVEL_RANK: Record<LogLevel, number> = { debug: 10, info: 20, warn: 30, error: 40 };

/**
 * Wraps `console` in the {@link Logger} shape.
 *
 * The fallback when no logger is supplied, so the plugin is useful in a script
 * or a first experiment without wiring up pino. Production consumers should pass
 * their real logger.
 */
/* eslint-disable no-console -- this is deliberately the console-backed logger */
const consoleLogger: Logger = {
  debug: (message, meta) => console.debug(message, meta ?? ''),
  info: (message, meta) => console.info(message, meta ?? ''),
  warn: (message, meta) => console.warn(message, meta ?? ''),
  error: (message, meta) => console.error(message, meta ?? ''),
};
/* eslint-enable no-console */

/**
 * Observability plugin: structured logs for cache activity.
 *
 * Defaults are tuned for production rather than for a demo — reads are silent,
 * writes and errors are not, and slow operations are surfaced as warnings. Turn
 * `logReads` on locally when you are debugging a hit-rate problem.
 */
export class LoggerPlugin implements CachePlugin {
  readonly name = 'logger';

  private readonly logger: Logger;
  private readonly minRank: number;
  private readonly logReads: boolean;
  private readonly logWrites: boolean;
  private readonly slowThresholdMs: number;
  private readonly formatKey: (key: string) => string;

  constructor(options: LoggerPluginOptions = {}) {
    this.logger = options.logger ?? consoleLogger;
    this.minRank = LEVEL_RANK[options.level ?? 'info'];
    this.logReads = options.logReads ?? false;
    this.logWrites = options.logWrites ?? true;
    this.slowThresholdMs = options.slowThresholdMs ?? 0;
    this.formatKey = options.keyFormatter ?? ((key) => key);
  }

  afterGet<T>(ctx: AfterGetContext<T>): void {
    this.warnIfSlow(ctx.operation, ctx.key, ctx.durationMs);

    if (!this.logReads) return;
    this.write('debug', ctx.hit ? 'cache hit' : 'cache miss', {
      cache: ctx.cache,
      key: this.formatKey(ctx.key),
      tier: ctx.tier,
      durationMs: round(ctx.durationMs),
    });
  }

  afterSet<T>(ctx: AfterSetContext<T>): void {
    this.warnIfSlow(ctx.operation, ctx.key, ctx.durationMs);

    if (!this.logWrites) return;
    this.write('debug', 'cache set', {
      cache: ctx.cache,
      key: this.formatKey(ctx.key),
      ttlMs: ctx.ttlMs,
      durationMs: round(ctx.durationMs),
    });
  }

  afterDelete(ctx: AfterDeleteContext): void {
    if (!this.logWrites) return;
    this.write('debug', 'cache delete', {
      cache: ctx.cache,
      keys: ctx.keys.length,
      deleted: ctx.deleted,
      durationMs: round(ctx.durationMs),
    });
  }

  onError(ctx: ErrorContext): void {
    this.write('error', `cache error during ${ctx.operation}`, {
      cache: ctx.cache,
      ...(ctx.key !== undefined && { key: this.formatKey(ctx.key) }),
      error: ctx.error.message,
      code: (ctx.error as { code?: string }).code,
    });
  }

  private warnIfSlow(operation: string, key: string, durationMs: number): void {
    if (this.slowThresholdMs <= 0 || durationMs < this.slowThresholdMs) return;
    this.write('warn', 'slow cache operation', {
      operation,
      key: this.formatKey(key),
      durationMs: round(durationMs),
      thresholdMs: this.slowThresholdMs,
    });
  }

  private write(level: LogLevel, message: string, meta: Record<string, unknown>): void {
    if (LEVEL_RANK[level] < this.minRank) return;
    this.logger[level](message, meta);
  }
}

function round(value: number): number {
  return Math.round(value * 100) / 100;
}
