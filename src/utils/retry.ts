import { sleep } from './async.js';

/**
 * Backoff strategies.
 *
 * `exponential-jitter` is the default everywhere and the only one you should use
 * in production. Plain `exponential` synchronises retries across a fleet — every
 * instance that saw the same failure retries at the same instant, producing the
 * exact thundering herd the backoff was meant to prevent. Full jitter spreads
 * them uniformly over the window (AWS Architecture Blog, "Exponential Backoff
 * and Jitter"). The unjittered variants are kept for deterministic tests.
 */
export type BackoffStrategy = 'fixed' | 'linear' | 'exponential' | 'exponential-jitter';

export interface RetryPolicy {
  /** Number of retries *after* the initial attempt. `0` disables retrying. */
  readonly retries: number;
  readonly strategy: BackoffStrategy;
  /** Base delay in ms; meaning depends on the strategy. */
  readonly minDelayMs: number;
  /** Upper bound applied to every computed delay. */
  readonly maxDelayMs: number;
  /** Growth factor for `exponential*`. Defaults to 2. */
  readonly factor?: number;
  /** Return `false` to fail fast without consuming the remaining budget. */
  readonly isRetryable?: (error: unknown) => boolean;
  /** Called before each sleep. Useful for metrics and log breadcrumbs. */
  readonly onRetry?: (error: unknown, attempt: number, delayMs: number) => void;
}

export const DEFAULT_RETRY_POLICY: RetryPolicy = Object.freeze({
  retries: 2,
  strategy: 'exponential-jitter' as const,
  minDelayMs: 20,
  maxDelayMs: 500,
  factor: 2,
});

/** Computes the delay preceding `attempt` (1-based). Exported for testing. */
export function computeBackoff(
  policy: RetryPolicy,
  attempt: number,
  random: () => number = Math.random,
): number {
  const factor = policy.factor ?? 2;
  const base = policy.minDelayMs;

  let delay: number;
  switch (policy.strategy) {
    case 'fixed':
      delay = base;
      break;
    case 'linear':
      delay = base * attempt;
      break;
    case 'exponential':
      delay = base * Math.pow(factor, attempt - 1);
      break;
    case 'exponential-jitter': {
      // "Full jitter": uniformly sample [0, exponential window].
      const window = Math.min(policy.maxDelayMs, base * Math.pow(factor, attempt - 1));
      delay = random() * window;
      break;
    }
  }

  return Math.max(0, Math.min(policy.maxDelayMs, Math.round(delay)));
}

/**
 * Executes `operation`, retrying according to `policy`.
 *
 * The last error is rethrown once the budget is exhausted so the caller sees the
 * real cause rather than a synthetic "retries exceeded" wrapper.
 */
export async function retry<T>(
  operation: (attempt: number) => Promise<T>,
  policy: RetryPolicy = DEFAULT_RETRY_POLICY,
  signal?: AbortSignal,
): Promise<T> {
  let lastError: unknown;

  for (let attempt = 0; attempt <= policy.retries; attempt += 1) {
    try {
      return await operation(attempt);
    } catch (error) {
      lastError = error;

      const exhausted = attempt >= policy.retries;
      const retryable = policy.isRetryable?.(error) ?? true;
      if (exhausted || !retryable || signal?.aborted === true) break;

      const delay = computeBackoff(policy, attempt + 1);
      policy.onRetry?.(error, attempt + 1, delay);
      await sleep(delay, signal);
    }
  }

  throw lastError;
}
