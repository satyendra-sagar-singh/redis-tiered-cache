import { TimeoutError } from '../errors/index.js';

/** A promise with externally-callable `resolve` / `reject`. */
export interface Deferred<T> {
  readonly promise: Promise<T>;
  resolve(value: T | PromiseLike<T>): void;
  reject(reason?: unknown): void;
}

export function createDeferred<T>(): Deferred<T> {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

/**
 * Normalises an abort reason into an `Error`.
 *
 * `AbortSignal.reason` is `any` and callers can abort with anything at all —
 * including a string, or `undefined` from an older polyfill. Rejecting with a
 * non-Error loses the stack trace and breaks every `instanceof Error` check
 * downstream, so it is coerced here once.
 */
function toAbortError(signal: AbortSignal | undefined): Error {
  const reason: unknown = signal?.reason;
  if (reason instanceof Error) return reason;
  const detail = typeof reason === 'string' ? reason : JSON.stringify(reason);
  return new Error(reason === undefined ? 'Aborted' : `Aborted: ${detail}`);
}

/** Timer-based delay. The timer is unref'd so it never holds the event loop open. */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    timer.unref?.();

    const onAbort = () => {
      clearTimeout(timer);
      reject(toAbortError(signal));
    };

    if (signal) {
      if (signal.aborted) {
        clearTimeout(timer);
        reject(toAbortError(signal));
        return;
      }
      signal.addEventListener('abort', onAbort, { once: true });
    }
  });
}

/**
 * Rejects with a {@link TimeoutError} if `promise` has not settled within `ms`.
 *
 * The underlying promise is *not* cancelled — JavaScript promises are not
 * cancellable — so callers must assume the work may still complete. This matters
 * for writes: a timed-out `set` may still land in Redis.
 */
export async function withTimeout<T>(
  promise: Promise<T>,
  ms: number,
  message: string,
  context?: Record<string, unknown>,
): Promise<T> {
  if (ms <= 0) return promise;

  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new TimeoutError(message, { context })), ms);
        timer.unref?.();
      }),
    ]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

/**
 * Runs `promise` and swallows rejection, returning `fallback` instead.
 * Used on non-critical paths (metrics, secondary-cluster writes) where a failure
 * must never surface to the caller.
 */
export async function swallow<T>(
  promise: Promise<T>,
  fallback: T,
  onError?: (error: unknown) => void,
): Promise<T> {
  try {
    return await promise;
  } catch (error) {
    onError?.(error);
    return fallback;
  }
}

/**
 * Splits an array into fixed-size chunks. Used to bound the size of Redis
 * pipelines: a single `UNLINK` of 100k keys blocks the server, 500 at a time
 * does not.
 */
export function chunk<T>(items: readonly T[], size: number): T[][] {
  if (size <= 0) throw new RangeError('chunk size must be > 0');
  const out: T[][] = [];
  for (let index = 0; index < items.length; index += size) {
    out.push(items.slice(index, index + size));
  }
  return out;
}
