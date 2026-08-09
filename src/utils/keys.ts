import { ConfigurationError } from '../errors/index.js';

export interface KeyBuilderOptions {
  /** Logical partition, e.g. a tenant id. Prepended to every key. */
  readonly namespace?: string;
  /**
   * Schema version. Bumping it makes every previously written key unreachable,
   * which is how you ship a breaking change to a cached shape without a flush.
   */
  readonly version?: string;
  /** Separator between key segments. Defaults to `:`, the Redis convention. */
  readonly separator?: string;
  /**
   * Wraps the variable part of internal keys in `{...}` so Redis Cluster hashes
   * them to a single slot. Required for multi-key operations on Cluster.
   */
  readonly hashTags?: boolean;
}

/**
 * Builds the physical Redis keys from logical application keys.
 *
 * Layout: `<namespace>:<version>:<key>` — for example `tenant-a:v2:user:1`.
 * Both prefixes are optional and omitted segments collapse cleanly, so a cache
 * with no namespace and no version stores `user:1` verbatim.
 *
 * Ancillary keys live under reserved sub-namespaces so they never collide with
 * user data and can be scanned independently:
 *   - tag index → `<prefix>:__tag:<tag>`
 *   - locks     → `<prefix>:__lock:<key>`
 *
 * This class is immutable and allocation-light: the prefix is computed once at
 * construction, and `build()` is a single string concatenation on the hot path.
 */
export class KeyBuilder {
  readonly namespace: string | undefined;
  readonly version: string | undefined;
  readonly separator: string;
  private readonly hashTags: boolean;
  /**
   * Precomputed `<namespace>:<version>` including the trailing separator, or ''.
   * Public because prefix-scoped operations (`clear`, L1 sweeps, invalidation
   * messages) need to name the whole partition rather than individual keys.
   */
  readonly prefix: string;

  constructor(options: KeyBuilderOptions = {}) {
    this.separator = options.separator ?? ':';
    if (this.separator.length === 0) {
      throw new ConfigurationError('KeyBuilder separator must be a non-empty string');
    }
    this.namespace = emptyToUndefined(options.namespace);
    this.version = emptyToUndefined(options.version);
    this.hashTags = options.hashTags ?? false;

    const segments = [this.namespace, this.version].filter(
      (segment): segment is string => segment !== undefined,
    );
    this.prefix = segments.length > 0 ? segments.join(this.separator) + this.separator : '';
  }

  /** Logical key → physical key. */
  build(key: string): string {
    if (key === '') throw new ConfigurationError('Cache key must be a non-empty string');
    return this.prefix + key;
  }

  buildMany(keys: readonly string[]): string[] {
    return keys.map((key) => this.build(key));
  }

  /** Physical key → logical key. Inverse of {@link build}. */
  strip(storageKey: string): string {
    return storageKey.startsWith(this.prefix) ? storageKey.slice(this.prefix.length) : storageKey;
  }

  /** Key of the Redis Set holding every member key of a tag. */
  tagKey(tag: string): string {
    if (tag === '') throw new ConfigurationError('Tag must be a non-empty string');
    return `${this.prefix}__tag${this.separator}${this.wrap(tag)}`;
  }

  /** Key of the mutex guarding a single cache key. */
  lockKey(storageKey: string): string {
    return `${this.prefix}__lock${this.separator}${this.wrap(storageKey)}`;
  }

  /** Glob matching every data key owned by this namespace/version pair. */
  scanPattern(): string {
    return `${this.prefix}*`;
  }

  /** True when the key is package-internal bookkeeping rather than user data. */
  isReserved(storageKey: string): boolean {
    const rest = this.strip(storageKey);
    return rest.startsWith('__tag') || rest.startsWith('__lock');
  }

  /** Derives a builder with a different namespace/version, reusing the rest. */
  withOverrides(overrides: KeyBuilderOptions): KeyBuilder {
    return new KeyBuilder({
      namespace: overrides.namespace ?? this.namespace,
      version: overrides.version ?? this.version,
      separator: overrides.separator ?? this.separator,
      hashTags: overrides.hashTags ?? this.hashTags,
    });
  }

  private wrap(value: string): string {
    return this.hashTags ? `{${value}}` : value;
  }
}

function emptyToUndefined(value: string | undefined): string | undefined {
  return value === undefined || value === '' ? undefined : value;
}
