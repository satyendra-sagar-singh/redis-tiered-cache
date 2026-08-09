import { EventEmitter } from 'node:events';
import type { CacheEventMap, CacheEventName } from '../types/interfaces.js';

/**
 * Strongly-typed event bus for a cache instance.
 *
 * Two deliberate departures from a bare `EventEmitter`:
 *
 * 1. **`error` never throws.** Node's `EventEmitter` throws an uncaught
 *    exception when an `error` event has no listener. For a cache — a component
 *    explicitly designed to degrade rather than fail — that turns "Redis blipped"
 *    into "process crashed". Unobserved errors are dropped; they are still
 *    counted in metrics and still surface through the `onError` plugin hook.
 *
 * 2. **Listener exceptions are contained.** A throwing listener would otherwise
 *    propagate synchronously into whichever cache operation happened to emit,
 *    letting a buggy logging callback fail an unrelated `get`.
 */
export class CacheEventEmitter extends EventEmitter {
  /** Set when a listener throws, so the failure is observable rather than silent. */
  private listenerErrorHandler: ((error: unknown, event: CacheEventName) => void) | undefined;

  constructor() {
    super({ captureRejections: false });
    // Cache instances are commonly shared across many modules, each adding its
    // own listener. The default limit of 10 produces spurious leak warnings.
    this.setMaxListeners(100);
  }

  onListenerError(handler: (error: unknown, event: CacheEventName) => void): void {
    this.listenerErrorHandler = handler;
  }

  override on<K extends CacheEventName>(
    event: K,
    listener: (...args: CacheEventMap[K]) => void,
  ): this {
    return super.on(event, listener as (...args: unknown[]) => void);
  }

  override once<K extends CacheEventName>(
    event: K,
    listener: (...args: CacheEventMap[K]) => void,
  ): this {
    return super.once(event, listener as (...args: unknown[]) => void);
  }

  override off<K extends CacheEventName>(
    event: K,
    listener: (...args: CacheEventMap[K]) => void,
  ): this {
    return super.off(event, listener as (...args: unknown[]) => void);
  }

  override emit<K extends CacheEventName>(event: K, ...args: CacheEventMap[K]): boolean {
    if (this.listenerCount(event) === 0) return false;

    try {
      return super.emit(event, ...args);
    } catch (error) {
      this.listenerErrorHandler?.(error, event);
      return false;
    }
  }

  /**
   * Emits without constructing the payload unless someone is listening.
   *
   * Event payloads are object literals, and on a cache doing six-figure ops/sec
   * the allocation for an unobserved `hit` event is pure garbage-collector
   * pressure. Hot paths use this form.
   */
  emitLazy<K extends CacheEventName>(event: K, build: () => CacheEventMap[K]): void {
    if (this.listenerCount(event) === 0) return;
    this.emit(event, ...build());
  }
}
