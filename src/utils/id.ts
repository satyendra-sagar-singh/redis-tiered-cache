import { randomUUID, randomBytes } from 'node:crypto';
import { hostname } from 'node:os';

/**
 * Identity of this process within the cache mesh.
 *
 * Every pub/sub message carries the origin id so an instance can ignore its own
 * broadcasts — without this, a `set` would immediately invalidate the L1 entry
 * the same process just wrote, halving the local hit rate.
 *
 * The hostname and pid prefix is purely for human debugging: seeing
 * `web-07:4821:a1b2c3d4` in a log tells you which pod published an invalidation.
 */
export function createInstanceId(prefix?: string): string {
  const host = safeHostname();
  const suffix = randomBytes(6).toString('hex');
  return [prefix, host, process.pid, suffix].filter(Boolean).join(':');
}

/** Cryptographically random token used as a distributed-lock fencing value. */
export function createLockToken(): string {
  return randomUUID();
}

function safeHostname(): string {
  try {
    return hostname().split('.')[0] ?? 'node';
  } catch {
    return 'node';
  }
}
