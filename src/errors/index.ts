/**
 * Error taxonomy.
 *
 * Every error thrown by this package extends {@link CacheError} and carries a
 * stable, machine-readable `code`. Consumers should branch on `code` rather than
 * on `instanceof` or message text: `code` survives bundling, duplicated copies of
 * the package in a dependency tree, and structured-clone across worker threads.
 *
 * The native `cause` option is used throughout so the underlying driver error is
 * never lost.
 */

/** Stable discriminators for every error this package can produce. */
export const CacheErrorCode = {
  /** Generic / unclassified failure. */
  CACHE: 'ERR_CACHE',
  /** A value could not be encoded or decoded. */
  SERIALIZATION: 'ERR_CACHE_SERIALIZATION',
  /** A value could not be compressed or decompressed. */
  COMPRESSION: 'ERR_CACHE_COMPRESSION',
  /** The Redis driver could not be reached, or a command failed at the transport level. */
  REDIS_CONNECTION: 'ERR_CACHE_REDIS_CONNECTION',
  /** A distributed lock could not be acquired within the configured window. */
  LOCK_TIMEOUT: 'ERR_CACHE_LOCK_TIMEOUT',
  /** A plugin hook threw. */
  PLUGIN: 'ERR_CACHE_PLUGIN',
  /** The circuit breaker is open; the call was rejected without being attempted. */
  CIRCUIT_OPEN: 'ERR_CACHE_CIRCUIT_OPEN',
  /** User-supplied configuration is invalid. */
  CONFIGURATION: 'ERR_CACHE_CONFIGURATION',
  /** An operation exceeded its deadline. */
  TIMEOUT: 'ERR_CACHE_TIMEOUT',
  /** The cache instance has been closed. */
  CLOSED: 'ERR_CACHE_CLOSED',
} as const;

export type CacheErrorCodeValue = (typeof CacheErrorCode)[keyof typeof CacheErrorCode];

export interface CacheErrorContext {
  /** The logical (pre-namespace) cache key involved, when applicable. */
  readonly key?: string;
  /** The named cluster involved, when applicable. */
  readonly cluster?: string;
  /** The operation being performed, e.g. `get`, `set`, `wrap`. */
  readonly operation?: string;
  /** Any additional structured detail worth logging. */
  readonly [extra: string]: unknown;
}

/** Base class for every error produced by this package. */
export class CacheError extends Error {
  readonly code: CacheErrorCodeValue;
  readonly context: CacheErrorContext;

  constructor(
    message: string,
    options: { code?: CacheErrorCodeValue; cause?: unknown; context?: CacheErrorContext } = {},
  ) {
    super(message, { cause: options.cause });
    this.name = new.target.name;
    this.code = options.code ?? CacheErrorCode.CACHE;
    this.context = options.context ?? {};
    // Restores the prototype chain when the package is compiled down to ES5 by a
    // consumer's bundler; harmless on modern targets.
    Object.setPrototypeOf(this, new.target.prototype);
  }

  /** Type guard usable across duplicated copies of the package. */
  static isCacheError(value: unknown): value is CacheError {
    return (
      value instanceof Error &&
      typeof (value as CacheError).code === 'string' &&
      (value as CacheError).code.startsWith('ERR_CACHE')
    );
  }

  /** A log-friendly plain object. Safe to `JSON.stringify`. */
  toJSON(): Record<string, unknown> {
    return {
      name: this.name,
      code: this.code,
      message: this.message,
      context: this.context,
      cause: this.cause instanceof Error ? this.cause.message : this.cause,
    };
  }
}

export class SerializationError extends CacheError {
  constructor(message: string, options: { cause?: unknown; context?: CacheErrorContext } = {}) {
    super(message, { ...options, code: CacheErrorCode.SERIALIZATION });
  }
}

export class CompressionError extends CacheError {
  constructor(message: string, options: { cause?: unknown; context?: CacheErrorContext } = {}) {
    super(message, { ...options, code: CacheErrorCode.COMPRESSION });
  }
}

export class RedisConnectionError extends CacheError {
  constructor(message: string, options: { cause?: unknown; context?: CacheErrorContext } = {}) {
    super(message, { ...options, code: CacheErrorCode.REDIS_CONNECTION });
  }
}

export class LockTimeoutError extends CacheError {
  constructor(message: string, options: { cause?: unknown; context?: CacheErrorContext } = {}) {
    super(message, { ...options, code: CacheErrorCode.LOCK_TIMEOUT });
  }
}

export class PluginError extends CacheError {
  /** Name of the plugin whose hook threw. */
  readonly plugin: string;

  constructor(
    message: string,
    plugin: string,
    options: { cause?: unknown; context?: CacheErrorContext } = {},
  ) {
    super(message, { ...options, code: CacheErrorCode.PLUGIN });
    this.plugin = plugin;
  }
}

export class CircuitOpenError extends CacheError {
  constructor(message: string, options: { cause?: unknown; context?: CacheErrorContext } = {}) {
    super(message, { ...options, code: CacheErrorCode.CIRCUIT_OPEN });
  }
}

export class ConfigurationError extends CacheError {
  constructor(message: string, options: { cause?: unknown; context?: CacheErrorContext } = {}) {
    super(message, { ...options, code: CacheErrorCode.CONFIGURATION });
  }
}

export class TimeoutError extends CacheError {
  constructor(message: string, options: { cause?: unknown; context?: CacheErrorContext } = {}) {
    super(message, { ...options, code: CacheErrorCode.TIMEOUT });
  }
}

export class CacheClosedError extends CacheError {
  constructor(message = 'Cache instance has been closed', options: { cause?: unknown } = {}) {
    super(message, { ...options, code: CacheErrorCode.CLOSED });
  }
}

/** Normalises anything thrown into a `CacheError` without losing the original. */
export function toCacheError(
  error: unknown,
  fallbackMessage: string,
  context?: CacheErrorContext,
): CacheError {
  if (CacheError.isCacheError(error)) return error;
  const message = error instanceof Error ? error.message : String(error);
  return new CacheError(`${fallbackMessage}: ${message}`, { cause: error, context });
}
