import { describe, expect, it } from 'vitest';
import { ConfigurationError } from '../src/errors/index.js';
import { formatDuration, jitterTtl, parseDuration, resolveTtl } from '../src/utils/ttl.js';

describe('parseDuration', () => {
  it('treats bare numbers as milliseconds', () => {
    expect(parseDuration(1000)).toBe(1000);
    expect(parseDuration('1000')).toBe(1000);
  });

  it('parses every documented unit', () => {
    expect(parseDuration('500ms')).toBe(500);
    expect(parseDuration('30s')).toBe(30_000);
    expect(parseDuration('5m')).toBe(300_000);
    expect(parseDuration('2h')).toBe(7_200_000);
    expect(parseDuration('7d')).toBe(604_800_000);
    expect(parseDuration('1w')).toBe(604_800_000);
  });

  it('sums compound durations', () => {
    expect(parseDuration('1h30m')).toBe(5_400_000);
    expect(parseDuration('2d 12h')).toBe(216_000_000);
    expect(parseDuration('1m 30s')).toBe(90_000);
  });

  it('accepts long-form and plural units', () => {
    expect(parseDuration('5 minutes')).toBe(300_000);
    expect(parseDuration('1 hour')).toBe(3_600_000);
  });

  it('is case-insensitive and whitespace-tolerant', () => {
    expect(parseDuration('  10M  ')).toBe(600_000);
  });

  it('treats sentinel values as "no expiry"', () => {
    expect(parseDuration('never')).toBe(0);
    expect(parseDuration(Number.POSITIVE_INFINITY)).toBe(0);
    expect(parseDuration(0)).toBe(0);
  });

  it('clamps negative durations to zero rather than producing a past expiry', () => {
    expect(parseDuration(-5000)).toBe(0);
  });

  it('rejects malformed input instead of silently defaulting', () => {
    expect(() => parseDuration('10 fortnights')).toThrow(ConfigurationError);
    expect(() => parseDuration('10m!!!')).toThrow(ConfigurationError);
    expect(() => parseDuration('')).toThrow(ConfigurationError);
    expect(() => parseDuration('soon')).toThrow(ConfigurationError);
  });
});

describe('resolveTtl', () => {
  it('falls back to the default for null and undefined', () => {
    expect(resolveTtl(undefined, 5000)).toBe(5000);
    expect(resolveTtl(null, 5000)).toBe(5000);
  });

  it('prefers an explicit value', () => {
    expect(resolveTtl('1s', 5000)).toBe(1000);
  });
});

describe('jitterTtl', () => {
  it('is a no-op when the ratio is zero', () => {
    expect(jitterTtl(1000, 0)).toBe(1000);
  });

  it('is a no-op for non-expiring TTLs', () => {
    expect(jitterTtl(0, 0.5)).toBe(0);
  });

  it('stays within the requested band', () => {
    for (let index = 0; index < 200; index += 1) {
      const jittered = jitterTtl(10_000, 0.1);
      expect(jittered).toBeGreaterThanOrEqual(9000);
      expect(jittered).toBeLessThanOrEqual(11_000);
    }
  });

  it('spreads deterministically for a fixed random source', () => {
    expect(jitterTtl(1000, 0.1, () => 0)).toBe(900);
    expect(jitterTtl(1000, 0.1, () => 1)).toBe(1100);
    expect(jitterTtl(1000, 0.1, () => 0.5)).toBe(1000);
  });

  it('never produces a zero TTL, which would mean "no expiry"', () => {
    expect(jitterTtl(1, 1, () => 0)).toBe(1);
  });
});

describe('formatDuration', () => {
  it('renders compact human output', () => {
    expect(formatDuration(0)).toBe('never');
    expect(formatDuration(1500)).toBe('1s500ms');
    expect(formatDuration(5_400_000)).toBe('1h30m');
  });
});
