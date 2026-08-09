import { describe, expect, it, vi } from 'vitest';
import { CircuitOpenError } from '../src/errors/index.js';
import { CircuitBreaker } from '../src/utils/circuitBreaker.js';
import {
  DEFAULT_RETRY_POLICY,
  computeBackoff,
  retry,
  type RetryPolicy,
} from '../src/utils/retry.js';
import { SingleFlight } from '../src/utils/singleFlight.js';
import { ManualClock } from '../src/utils/time.js';
import { chunk, withTimeout } from '../src/utils/async.js';
import { TimeoutError } from '../src/errors/index.js';

describe('CircuitBreaker', () => {
  const fail = () => Promise.reject(new Error('boom'));
  const succeed = () => Promise.resolve('ok');

  it('stays closed while calls succeed', async () => {
    const breaker = new CircuitBreaker('test');
    await expect(breaker.execute(succeed)).resolves.toBe('ok');
    expect(breaker.currentState).toBe('closed');
  });

  it('opens after the failure threshold and then rejects without calling through', async () => {
    const breaker = new CircuitBreaker('test', { failureThreshold: 3 });
    const operation = vi.fn(fail);

    for (let index = 0; index < 3; index += 1) {
      await expect(breaker.execute(operation)).rejects.toThrow('boom');
    }

    expect(breaker.currentState).toBe('open');
    await expect(breaker.execute(operation)).rejects.toThrow(CircuitOpenError);
    expect(operation).toHaveBeenCalledTimes(3); // the 4th never reached the operation
  });

  it('moves to half-open once the cooldown elapses', async () => {
    const clock = new ManualClock();
    const breaker = new CircuitBreaker('test', {
      failureThreshold: 1,
      resetTimeoutMs: 1000,
      clock,
    });

    await expect(breaker.execute(fail)).rejects.toThrow('boom');
    expect(breaker.currentState).toBe('open');

    clock.advance(999);
    expect(breaker.currentState).toBe('open');

    clock.advance(1);
    expect(breaker.currentState).toBe('half-open');
  });

  it('closes after enough successful probes', async () => {
    const clock = new ManualClock();
    const breaker = new CircuitBreaker('test', {
      failureThreshold: 1,
      resetTimeoutMs: 100,
      successThreshold: 2,
      clock,
    });

    await expect(breaker.execute(fail)).rejects.toThrow();
    clock.advance(100);

    await breaker.execute(succeed);
    expect(breaker.currentState).toBe('half-open');

    await breaker.execute(succeed);
    expect(breaker.currentState).toBe('closed');
  });

  it('reopens immediately when a probe fails', async () => {
    const clock = new ManualClock();
    const breaker = new CircuitBreaker('test', {
      failureThreshold: 1,
      resetTimeoutMs: 100,
      successThreshold: 3,
      clock,
    });

    await expect(breaker.execute(fail)).rejects.toThrow();
    clock.advance(100);
    expect(breaker.currentState).toBe('half-open');

    await expect(breaker.execute(fail)).rejects.toThrow();
    expect(breaker.currentState).toBe('open');
  });

  it('drops failures that age out of the rolling window', async () => {
    const clock = new ManualClock();
    const breaker = new CircuitBreaker('test', {
      failureThreshold: 3,
      rollingWindowMs: 1000,
      clock,
    });

    await expect(breaker.execute(fail)).rejects.toThrow();
    await expect(breaker.execute(fail)).rejects.toThrow();
    clock.advance(1001); // both failures are now outside the window

    await expect(breaker.execute(fail)).rejects.toThrow();
    expect(breaker.currentState).toBe('closed');
  });

  it('reports state transitions', async () => {
    const onStateChange = vi.fn();
    const breaker = new CircuitBreaker('redis-primary', { failureThreshold: 1, onStateChange });

    await expect(breaker.execute(fail)).rejects.toThrow();
    expect(onStateChange).toHaveBeenCalledWith('closed', 'open', 'redis-primary');
  });

  it('can be reset by operational tooling', async () => {
    const breaker = new CircuitBreaker('test', { failureThreshold: 1 });
    await expect(breaker.execute(fail)).rejects.toThrow();

    breaker.reset();
    expect(breaker.currentState).toBe('closed');
    expect(breaker.snapshot().failures).toBe(0);
  });
});

describe('retry', () => {
  it('returns the first successful result without delay', async () => {
    const operation = vi.fn().mockResolvedValue('ok');
    await expect(retry(operation, { ...DEFAULT_RETRY_POLICY, retries: 3 })).resolves.toBe('ok');
    expect(operation).toHaveBeenCalledTimes(1);
  });

  it('retries up to the budget then rethrows the real error', async () => {
    const operation = vi.fn().mockRejectedValue(new Error('nope'));
    const policy: RetryPolicy = {
      retries: 2,
      strategy: 'fixed',
      minDelayMs: 1,
      maxDelayMs: 1,
    };

    await expect(retry(operation, policy)).rejects.toThrow('nope');
    expect(operation).toHaveBeenCalledTimes(3); // initial + 2 retries
  });

  it('recovers when a later attempt succeeds', async () => {
    const operation = vi
      .fn()
      .mockRejectedValueOnce(new Error('transient'))
      .mockResolvedValue('recovered');

    await expect(
      retry(operation, { retries: 2, strategy: 'fixed', minDelayMs: 1, maxDelayMs: 1 }),
    ).resolves.toBe('recovered');
  });

  it('fails fast on a non-retryable error', async () => {
    const operation = vi.fn().mockRejectedValue(new Error('permanent'));

    await expect(
      retry(operation, {
        retries: 5,
        strategy: 'fixed',
        minDelayMs: 1,
        maxDelayMs: 1,
        isRetryable: () => false,
      }),
    ).rejects.toThrow('permanent');

    expect(operation).toHaveBeenCalledTimes(1);
  });

  it('reports each retry', async () => {
    const onRetry = vi.fn();
    const operation = vi.fn().mockRejectedValueOnce(new Error('x')).mockResolvedValue('ok');

    await retry(operation, {
      retries: 1,
      strategy: 'fixed',
      minDelayMs: 1,
      maxDelayMs: 1,
      onRetry,
    });

    expect(onRetry).toHaveBeenCalledTimes(1);
  });
});

describe('computeBackoff', () => {
  const base: RetryPolicy = { retries: 5, strategy: 'fixed', minDelayMs: 100, maxDelayMs: 10_000 };

  it('holds constant when fixed', () => {
    expect(computeBackoff(base, 1)).toBe(100);
    expect(computeBackoff(base, 4)).toBe(100);
  });

  it('grows linearly', () => {
    const policy = { ...base, strategy: 'linear' as const };
    expect(computeBackoff(policy, 1)).toBe(100);
    expect(computeBackoff(policy, 3)).toBe(300);
  });

  it('doubles when exponential', () => {
    const policy = { ...base, strategy: 'exponential' as const };
    expect(computeBackoff(policy, 1)).toBe(100);
    expect(computeBackoff(policy, 2)).toBe(200);
    expect(computeBackoff(policy, 3)).toBe(400);
  });

  it('samples the whole window when jittered, so a fleet does not resynchronise', () => {
    const policy = { ...base, strategy: 'exponential-jitter' as const };

    expect(computeBackoff(policy, 3, () => 0)).toBe(0);
    expect(computeBackoff(policy, 3, () => 1)).toBe(400);
    expect(computeBackoff(policy, 3, () => 0.5)).toBe(200);
  });

  it('never exceeds the ceiling', () => {
    const policy = { ...base, strategy: 'exponential' as const, maxDelayMs: 500 };
    expect(computeBackoff(policy, 10)).toBe(500);
  });
});

describe('SingleFlight', () => {
  it('collapses concurrent calls for the same key into one execution', async () => {
    const flight = new SingleFlight<string>();
    const operation = vi.fn(async () => {
      await new Promise((resolve) => setTimeout(resolve, 10));
      return 'result';
    });

    const results = await Promise.all([
      flight.run('k', operation),
      flight.run('k', operation),
      flight.run('k', operation),
    ]);

    expect(results).toEqual(['result', 'result', 'result']);
    expect(operation).toHaveBeenCalledTimes(1);
  });

  it('reports how many callers joined an existing execution', async () => {
    const flight = new SingleFlight<string>();
    const onJoin = vi.fn();
    const operation = () => new Promise<string>((resolve) => setTimeout(() => resolve('x'), 5));

    await Promise.all([
      flight.run('k', operation, onJoin),
      flight.run('k', operation, onJoin),
      flight.run('k', operation, onJoin),
    ]);

    expect(onJoin).toHaveBeenCalledTimes(2);
  });

  it('keeps distinct keys independent', async () => {
    const flight = new SingleFlight<string>();
    const operation = vi.fn(async (value: string) => value);

    await Promise.all([
      flight.run('a', () => operation('a')),
      flight.run('b', () => operation('b')),
    ]);
    expect(operation).toHaveBeenCalledTimes(2);
  });

  it('propagates rejection to every joined caller and clears the slot', async () => {
    const flight = new SingleFlight<string>();
    const failing = () => Promise.reject(new Error('load failed'));

    const results = await Promise.allSettled([flight.run('k', failing), flight.run('k', failing)]);

    expect(results.every((result) => result.status === 'rejected')).toBe(true);
    expect(flight.size).toBe(0);
  });

  it('does not leak the slot when the operation throws synchronously', async () => {
    const flight = new SingleFlight<string>();
    await expect(
      flight.run('k', () => {
        throw new Error('sync');
      }),
    ).rejects.toThrow('sync');

    expect(flight.size).toBe(0);
  });
});

describe('async utilities', () => {
  it('rejects with TimeoutError past the deadline', async () => {
    const slow = new Promise((resolve) => setTimeout(resolve, 200));
    await expect(withTimeout(slow, 10, 'too slow')).rejects.toThrow(TimeoutError);
  });

  it('treats a zero deadline as unbounded', async () => {
    await expect(withTimeout(Promise.resolve('ok'), 0, 'n/a')).resolves.toBe('ok');
  });

  it('splits arrays into bounded batches', () => {
    expect(chunk([1, 2, 3, 4, 5], 2)).toEqual([[1, 2], [3, 4], [5]]);
    expect(chunk([], 10)).toEqual([]);
    expect(() => chunk([1], 0)).toThrow(RangeError);
  });
});
