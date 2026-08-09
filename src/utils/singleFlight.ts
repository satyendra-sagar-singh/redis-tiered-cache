/**
 * In-process request coalescing.
 *
 * The first line of stampede defence. When 500 concurrent requests in one Node
 * process miss the same key, this collapses them into a single execution — no
 * network round-trip, no Redis lock, no contention. The distributed lock then
 * only has to arbitrate between *processes*, which is a far smaller problem.
 *
 * Ordering matters: coalesce locally first, then lock globally. Doing it the
 * other way round means N local callers each race for the same Redis lock and
 * N-1 of them sit in a polling loop for no reason.
 */
export class SingleFlight<T = unknown> {
  private readonly inFlight = new Map<string, Promise<T>>();

  /** Number of distinct keys currently executing. Used by tests and metrics. */
  get size(): number {
    return this.inFlight.size;
  }

  /** True when `key` already has an execution in progress. */
  has(key: string): boolean {
    return this.inFlight.has(key);
  }

  /**
   * Runs `operation` for `key`, or joins the execution already in progress.
   *
   * `onJoin` fires for every caller that attached to an existing execution,
   * which is how the metrics layer counts coalesced requests.
   */
  async run(key: string, operation: () => Promise<T>, onJoin?: () => void): Promise<T> {
    const existing = this.inFlight.get(key);
    if (existing !== undefined) {
      onJoin?.();
      return existing;
    }

    // Start eagerly, then register — `operation()` may throw synchronously, and
    // registering first would leave a rejected promise pinned in the map.
    const execution = (async () => operation())();
    this.inFlight.set(key, execution);

    try {
      return await execution;
    } finally {
      // Only clear if we still own the slot. A `delete` racing with a newer
      // execution for the same key would otherwise orphan the newer one.
      if (this.inFlight.get(key) === execution) this.inFlight.delete(key);
    }
  }

  /** Drops tracking for `key`. In-flight callers still receive their result. */
  forget(key: string): void {
    this.inFlight.delete(key);
  }

  clear(): void {
    this.inFlight.clear();
  }
}
