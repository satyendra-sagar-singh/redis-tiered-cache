import { ConfigurationError, PluginError } from '../errors/index.js';
import type {
  AfterDeleteContext,
  AfterGetContext,
  AfterSetContext,
  BeforeGetContext,
  BeforeGetHookResult,
  BeforeSetContext,
  BeforeSetHookResult,
  CacheApi,
  CachePlugin,
  DeleteContext,
  ErrorContext,
} from '../types/interfaces.js';

export interface PluginHostOptions {
  /**
   * Rethrow hook failures instead of isolating them. Default `false`.
   *
   * Isolation is the right default: a metrics exporter or a logger has no
   * business being able to fail a cache read. Set `true` only when a plugin is
   * load-bearing — an encryption or authorisation policy, say — where silently
   * continuing would be worse than failing.
   */
  readonly failFast?: boolean;
  readonly onError?: (error: PluginError) => void;
}

/**
 * Runs the plugin pipeline.
 *
 * ### Ordering
 *
 * `before*` hooks run in registration order and each sees the result of the
 * previous one, so plugins compose like middleware. `after*` hooks run in
 * *reverse* order, mirroring the classic onion model: a plugin that wraps an
 * operation observes its own inner layers unwinding before the outer ones.
 *
 * ### Why `before*` is sequential and `after*` is not
 *
 * `before*` hooks transform state, so they must run one after another to have a
 * deterministic outcome. `after*` hooks are observational, so they are fired
 * concurrently — a slow log shipper should not add its latency to a plugin
 * behind it in the list.
 *
 * ### Fast path
 *
 * With no plugins registered — the common case — every hook returns immediately
 * without allocating a context object. The abstraction costs one boolean check.
 */
export class PluginHost {
  private readonly plugins: CachePlugin[] = [];
  private readonly names = new Set<string>();
  private readonly failFast: boolean;
  private readonly onError: ((error: PluginError) => void) | undefined;

  /** Per-hook presence flags, so an unimplemented hook is skipped without a call. */
  private has = {
    beforeGet: false,
    afterGet: false,
    beforeSet: false,
    afterSet: false,
    beforeDelete: false,
    afterDelete: false,
    onError: false,
  };

  constructor(options: PluginHostOptions = {}) {
    this.failFast = options.failFast ?? false;
    this.onError = options.onError;
  }

  get size(): number {
    return this.plugins.length;
  }

  get registered(): readonly string[] {
    return [...this.names];
  }

  register(plugin: CachePlugin): void {
    if (!plugin.name) throw new ConfigurationError('Plugin must declare a name');
    if (this.names.has(plugin.name)) {
      throw new ConfigurationError(
        `Plugin "${plugin.name}" is already registered. Plugin names must be unique.`,
      );
    }

    this.names.add(plugin.name);
    this.plugins.push(plugin);

    this.has = {
      beforeGet: this.has.beforeGet || typeof plugin.beforeGet === 'function',
      afterGet: this.has.afterGet || typeof plugin.afterGet === 'function',
      beforeSet: this.has.beforeSet || typeof plugin.beforeSet === 'function',
      afterSet: this.has.afterSet || typeof plugin.afterSet === 'function',
      beforeDelete: this.has.beforeDelete || typeof plugin.beforeDelete === 'function',
      afterDelete: this.has.afterDelete || typeof plugin.afterDelete === 'function',
      onError: this.has.onError || typeof plugin.onError === 'function',
    };
  }

  async init(cache: CacheApi): Promise<void> {
    for (const plugin of this.plugins) {
      if (!plugin.onInit) continue;
      // `onInit` failures are never isolated: a plugin that cannot initialise is
      // a misconfiguration, and discovering it at startup beats discovering it
      // on the first cache miss in production.
      try {
        await plugin.onInit(cache);
      } catch (error) {
        throw new PluginError(`Plugin "${plugin.name}" failed to initialise`, plugin.name, {
          cause: error,
        });
      }
    }
  }

  /* --------------------------------- get ---------------------------------- */

  get hasBeforeGet(): boolean {
    return this.has.beforeGet;
  }

  get hasAfterGet(): boolean {
    return this.has.afterGet;
  }

  async runBeforeGet(ctx: BeforeGetContext): Promise<BeforeGetHookResult | undefined> {
    if (!this.has.beforeGet) return undefined;

    let current = ctx;
    let result: BeforeGetHookResult | undefined;

    for (const plugin of this.plugins) {
      if (!plugin.beforeGet) continue;
      const hookResult = await this.guard(plugin, 'beforeGet', () => plugin.beforeGet?.(current));
      if (!hookResult) continue;

      // A short-circuit ends the pipeline: later plugins must not observe a read
      // that is no longer going to happen.
      if (hookResult.short) return hookResult;

      if (hookResult.options) {
        current = { ...current, options: hookResult.options };
        result = { ...result, options: hookResult.options };
      }
    }

    return result;
  }

  async runAfterGet(ctx: AfterGetContext): Promise<void> {
    if (!this.has.afterGet) return;
    await this.fanOutReverse((plugin) => plugin.afterGet?.(ctx), 'afterGet');
  }

  /* --------------------------------- set ---------------------------------- */

  get hasBeforeSet(): boolean {
    return this.has.beforeSet;
  }

  get hasAfterSet(): boolean {
    return this.has.afterSet;
  }

  async runBeforeSet(ctx: BeforeSetContext): Promise<BeforeSetHookResult | undefined> {
    if (!this.has.beforeSet) return undefined;

    let current = ctx;
    let merged: BeforeSetHookResult | undefined;

    for (const plugin of this.plugins) {
      if (!plugin.beforeSet) continue;
      const hookResult = await this.guard<BeforeSetHookResult>(plugin, 'beforeSet', () =>
        plugin.beforeSet?.(current),
      );
      if (!hookResult) continue;

      if (hookResult.skip === true) return { skip: true };

      current = {
        ...current,
        ...(hookResult.value !== undefined && { value: hookResult.value }),
        ...(hookResult.ttlMs !== undefined && { ttlMs: hookResult.ttlMs }),
        ...(hookResult.tags !== undefined && { tags: hookResult.tags }),
      };
      merged = { ...merged, ...hookResult };
    }

    return merged;
  }

  async runAfterSet(ctx: AfterSetContext): Promise<void> {
    if (!this.has.afterSet) return;
    await this.fanOutReverse((plugin) => plugin.afterSet?.(ctx), 'afterSet');
  }

  /* -------------------------------- delete -------------------------------- */

  get hasDeleteHooks(): boolean {
    return this.has.beforeDelete || this.has.afterDelete;
  }

  async runBeforeDelete(ctx: DeleteContext): Promise<void> {
    if (!this.has.beforeDelete) return;
    for (const plugin of this.plugins) {
      if (!plugin.beforeDelete) continue;
      await this.guard(plugin, 'beforeDelete', () => plugin.beforeDelete?.(ctx));
    }
  }

  async runAfterDelete(ctx: AfterDeleteContext): Promise<void> {
    if (!this.has.afterDelete) return;
    await this.fanOutReverse((plugin) => plugin.afterDelete?.(ctx), 'afterDelete');
  }

  /* --------------------------------- error -------------------------------- */

  async runOnError(ctx: ErrorContext): Promise<void> {
    if (!this.has.onError) return;
    // Never `guard` here: a plugin throwing inside the error handler would
    // recurse straight back into this method.
    await Promise.all(
      this.plugins.map(async (plugin) => {
        try {
          await plugin.onError?.(ctx);
        } catch {
          /* swallowed to prevent error-handling recursion */
        }
      }),
    );
  }

  async close(): Promise<void> {
    await Promise.all(
      [...this.plugins].reverse().map(async (plugin) => {
        try {
          await plugin.onClose?.();
        } catch (error) {
          this.report(plugin.name, 'onClose', error);
        }
      }),
    );
  }

  /* ------------------------------- internals ------------------------------ */

  private async guard<T>(
    plugin: CachePlugin,
    hook: string,
    run: () => void | T | Promise<void | T>,
  ): Promise<T | undefined> {
    try {
      return (await run()) as T | undefined;
    } catch (error) {
      if (this.failFast) {
        throw new PluginError(`Plugin "${plugin.name}" failed in ${hook}`, plugin.name, {
          cause: error,
        });
      }
      this.report(plugin.name, hook, error);
      return undefined;
    }
  }

  private async fanOutReverse(
    run: (plugin: CachePlugin) => void | Promise<void>,
    hook: string,
  ): Promise<void> {
    const reversed = [...this.plugins].reverse();
    await Promise.all(
      reversed.map(async (plugin) => {
        try {
          await run(plugin);
        } catch (error) {
          if (this.failFast) {
            throw new PluginError(`Plugin "${plugin.name}" failed in ${hook}`, plugin.name, {
              cause: error,
            });
          }
          this.report(plugin.name, hook, error);
        }
      }),
    );
  }

  private report(plugin: string, hook: string, error: unknown): void {
    this.onError?.(
      new PluginError(`Plugin "${plugin}" failed in ${hook}`, plugin, { cause: error }),
    );
  }
}
