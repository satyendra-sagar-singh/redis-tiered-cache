/**
 * Dependency-free benchmark harness.
 *
 * Deliberately not tinybench or benchmark.js: a benchmark suite that pulls in
 * dependencies is one more thing to keep current in a package whose whole value
 * proposition includes a small install footprint. What is needed here is
 * warm-up, repeated timed batches, and percentile reporting — about sixty lines.
 */

export interface BenchResult {
  readonly name: string;
  readonly opsPerSecond: number;
  readonly meanUs: number;
  readonly p50Us: number;
  readonly p99Us: number;
  readonly samples: number;
}

export interface BenchOptions {
  /** Iterations per timed batch. Larger amortises timer overhead. */
  readonly batchSize?: number;
  /** Number of timed batches. Percentiles are computed across these. */
  readonly batches?: number;
  /** Untimed iterations before measuring, to let the JIT settle. */
  readonly warmup?: number;
}

export async function bench(
  name: string,
  operation: (iteration: number) => unknown,
  options: BenchOptions = {},
): Promise<BenchResult> {
  const batchSize = options.batchSize ?? 1000;
  const batches = options.batches ?? 20;
  const warmup = options.warmup ?? 2000;

  // V8 needs a few thousand iterations to tier up to optimised code. Measuring
  // before that reports interpreter speed, which nobody runs in production.
  for (let index = 0; index < warmup; index += 1) await operation(index);

  const perOpUs: number[] = [];
  let totalNs = 0n;
  let counter = 0;

  for (let batch = 0; batch < batches; batch += 1) {
    const started = process.hrtime.bigint();
    for (let index = 0; index < batchSize; index += 1) {
      await operation(counter);
      counter += 1;
    }
    const elapsed = process.hrtime.bigint() - started;

    totalNs += elapsed;
    perOpUs.push(Number(elapsed) / batchSize / 1000);
  }

  perOpUs.sort((left, right) => left - right);
  const totalOps = batchSize * batches;
  const meanUs = Number(totalNs) / totalOps / 1000;

  return {
    name,
    opsPerSecond: Math.round(1_000_000 / meanUs),
    meanUs: round(meanUs),
    p50Us: round(percentile(perOpUs, 0.5)),
    p99Us: round(percentile(perOpUs, 0.99)),
    samples: totalOps,
  };
}

/** Renders results as a markdown table, sorted fastest first. */
export function report(title: string, results: readonly BenchResult[], baseline?: string): void {
  const ordered = [...results].sort((left, right) => right.opsPerSecond - left.opsPerSecond);
  const reference = baseline
    ? results.find((result) => result.name === baseline)?.opsPerSecond
    : undefined;

  const rows = ordered.map((result) => [
    result.name,
    formatNumber(result.opsPerSecond),
    result.meanUs.toFixed(3),
    result.p50Us.toFixed(3),
    result.p99Us.toFixed(3),
    reference ? `${(result.opsPerSecond / reference).toFixed(2)}x` : '—',
  ]);

  const headers = ['scenario', 'ops/sec', 'mean µs', 'p50 µs', 'p99 µs', 'vs baseline'];
  const widths = headers.map((header, column) =>
    Math.max(header.length, ...rows.map((row) => (row[column] ?? '').length)),
  );

  const line = (cells: readonly string[]) =>
    `| ${cells.map((cell, column) => cell.padEnd(widths[column] as number)).join(' | ')} |`;

  console.log(`\n### ${title}\n`);
  console.log(line(headers));
  console.log(`|${widths.map((width) => '-'.repeat(width + 2)).join('|')}|`);
  for (const row of rows) console.log(line(row));
}

function percentile(sorted: readonly number[], quantile: number): number {
  if (sorted.length === 0) return 0;
  const index = Math.min(sorted.length - 1, Math.ceil(quantile * sorted.length) - 1);
  return sorted[Math.max(0, index)] as number;
}

function round(value: number): number {
  return Math.round(value * 1000) / 1000;
}

function formatNumber(value: number): string {
  return value.toLocaleString('en-US');
}
