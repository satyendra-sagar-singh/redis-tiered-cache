import { ConfigurationError } from '../errors/index.js';

/**
 * A duration accepted anywhere this package takes a TTL.
 *
 * - `number` — milliseconds. `0` and negative values mean "no expiry".
 * - `string` — a human duration: `"500ms"`, `"30s"`, `"10m"`, `"2h"`, `"7d"`, `"1w"`.
 *   Compound forms are supported and summed: `"1h30m"`, `"2d 12h"`.
 * - `null` / `undefined` — inherit the configured default.
 */
export type Duration = number | string;

const UNIT_TO_MS: Readonly<Record<string, number>> = Object.freeze({
  ms: 1,
  s: 1_000,
  sec: 1_000,
  secs: 1_000,
  second: 1_000,
  seconds: 1_000,
  m: 60_000,
  min: 60_000,
  mins: 60_000,
  minute: 60_000,
  minutes: 60_000,
  h: 3_600_000,
  hr: 3_600_000,
  hrs: 3_600_000,
  hour: 3_600_000,
  hours: 3_600_000,
  d: 86_400_000,
  day: 86_400_000,
  days: 86_400_000,
  w: 604_800_000,
  week: 604_800_000,
  weeks: 604_800_000,
  y: 31_536_000_000,
  year: 31_536_000_000,
  years: 31_536_000_000,
});

/** Matches one `<number><unit>` segment, e.g. `1h`, `30 m`, `1.5s`. */
const SEGMENT = /(-?\d+(?:\.\d+)?)\s*([a-z]+)/gi;

/**
 * Parses a {@link Duration} into whole milliseconds.
 *
 * Parsing is intentionally strict — a typo like `"10 minutes!"` throws rather than
 * silently caching for the default TTL, which is the kind of bug that only shows
 * up as a mysterious hit-rate regression weeks later.
 *
 * @throws {ConfigurationError} when the input cannot be parsed.
 */
export function parseDuration(input: Duration): number {
  if (typeof input === 'number') {
    if (!Number.isFinite(input)) {
      if (input === Number.POSITIVE_INFINITY) return 0; // Infinity == never expires
      throw new ConfigurationError(`Invalid duration: ${input}`);
    }
    return Math.max(0, Math.trunc(input));
  }

  const raw = input.trim().toLowerCase();
  if (raw === '') throw new ConfigurationError('Invalid duration: empty string');
  if (raw === 'infinity' || raw === 'never' || raw === 'none') return 0;

  // A bare numeric string is milliseconds, matching the `number` overload.
  if (/^-?\d+(\.\d+)?$/.test(raw)) return Math.max(0, Math.trunc(Number(raw)));

  SEGMENT.lastIndex = 0;
  let total = 0;
  let matched = 0;
  let consumed = 0;

  for (let match = SEGMENT.exec(raw); match !== null; match = SEGMENT.exec(raw)) {
    const [segment, amount, unit] = match as unknown as [string, string, string];
    const multiplier = UNIT_TO_MS[unit];
    if (multiplier === undefined) {
      throw new ConfigurationError(
        `Invalid duration unit "${unit}" in "${input}". Supported units: ${Object.keys(UNIT_TO_MS).join(', ')}`,
      );
    }
    total += Number(amount) * multiplier;
    matched += 1;
    consumed += segment.length;
  }

  if (matched === 0) throw new ConfigurationError(`Invalid duration: "${input}"`);

  // Guard against partially-parsed junk such as "10m!!!" — whitespace is the only
  // filler allowed between segments.
  const filler = raw.replace(SEGMENT, '').trim();
  if (filler !== '' || consumed === 0) {
    throw new ConfigurationError(`Invalid duration: "${input}" (unparsed input "${filler}")`);
  }

  return Math.max(0, Math.trunc(total));
}

/**
 * Resolves an optional TTL against a default.
 * Returns `0` for "no expiry", never a negative number.
 */
export function resolveTtl(ttl: Duration | undefined | null, fallback: number): number {
  if (ttl === undefined || ttl === null) return fallback;
  return parseDuration(ttl);
}

/**
 * Applies jitter to a TTL so that a batch of keys written together does not all
 * expire in the same millisecond, which would produce a synchronised stampede at
 * the source. `ratio` of `0.1` spreads expiry over ±10%.
 */
export function jitterTtl(
  ttlMs: number,
  ratio: number,
  random: () => number = Math.random,
): number {
  if (ttlMs <= 0 || ratio <= 0) return ttlMs;
  const spread = ttlMs * Math.min(ratio, 1);
  const offset = (random() * 2 - 1) * spread;
  return Math.max(1, Math.round(ttlMs + offset));
}

/** Formats milliseconds back into a compact human string. Used in logs and errors. */
export function formatDuration(ms: number): string {
  if (ms <= 0) return 'never';
  const units: Array<[string, number]> = [
    ['d', 86_400_000],
    ['h', 3_600_000],
    ['m', 60_000],
    ['s', 1_000],
    ['ms', 1],
  ];
  let remaining = Math.trunc(ms);
  const parts: string[] = [];
  for (const [label, size] of units) {
    if (remaining >= size) {
      const count = Math.floor(remaining / size);
      remaining -= count * size;
      parts.push(`${count}${label}`);
    }
  }
  return parts.join('') || '0ms';
}
