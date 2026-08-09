/**
 * Writing plugins, and knowing when *not* to.
 *
 * The rule of thumb: plugins observe and set policy. Anything that has to change
 * the *bytes* on the wire belongs in a serializer or compressor, because those
 * run inside the codec where the bytes actually exist.
 */

import { createHash, createCipheriv, createDecipheriv, randomBytes } from 'node:crypto';
import {
  createCache,
  type AfterGetContext,
  type BeforeGetContext,
  type BeforeSetContext,
  type CacheApi,
  type CachePlugin,
  type ErrorContext,
  type Serializer,
} from 'redis-tiered-cache';

/* -------------------------------------------------------------------------- */
/* 1. An observability plugin                                                  */
/* -------------------------------------------------------------------------- */

/**
 * Emits OpenTelemetry-style spans. Observation only, so failures here are
 * isolated by the plugin host and can never fail a cache read.
 */
export class TracingPlugin implements CachePlugin {
  readonly name = 'tracing';

  constructor(private readonly tracer: { record(span: Record<string, unknown>): void }) {}

  afterGet(ctx: AfterGetContext): void {
    this.tracer.record({
      operation: 'cache.get',
      'cache.name': ctx.cache,
      'cache.key': ctx.key,
      'cache.hit': ctx.hit,
      'cache.tier': ctx.tier ?? 'none',
      'duration.ms': ctx.durationMs,
    });
  }

  onError(ctx: ErrorContext): void {
    this.tracer.record({
      operation: `cache.${ctx.operation}`,
      error: ctx.error.message,
      code: (ctx.error as { code?: string }).code,
    });
  }
}

/* -------------------------------------------------------------------------- */
/* 2. A policy plugin                                                          */
/* -------------------------------------------------------------------------- */

/**
 * Per-prefix TTL policy.
 *
 * `beforeSet` may return a partial result to change the TTL, the tags, the value,
 * or to skip the write entirely. Returning nothing leaves the operation alone.
 *
 * This centralises a decision that would otherwise be duplicated at every call
 * site — and drift there.
 */
export class TtlPolicyPlugin implements CachePlugin {
  readonly name = 'ttl-policy';

  constructor(private readonly rules: Array<{ prefix: string; ttlMs: number }>) {}

  beforeSet(ctx: BeforeSetContext): { ttlMs: number } | undefined {
    const rule = this.rules.find((candidate) => ctx.key.startsWith(candidate.prefix));
    return rule ? { ttlMs: rule.ttlMs } : undefined;
  }
}

/**
 * Automatic tagging derived from the key structure, so callers cannot forget to
 * tag and leave a key un-invalidatable.
 */
export class AutoTagPlugin implements CachePlugin {
  readonly name = 'auto-tag';

  beforeSet(ctx: BeforeSetContext): { tags: readonly string[] } | undefined {
    const entity = ctx.key.split(':')[0];
    if (!entity) return undefined;

    return { tags: [...new Set([...ctx.tags, entity])] };
  }
}

/* -------------------------------------------------------------------------- */
/* 3. A short-circuiting plugin                                                */
/* -------------------------------------------------------------------------- */

/**
 * A kill switch. `beforeGet` may answer the read outright, which is how you
 * disable caching for a subset of traffic without redeploying — or force a
 * known value in tests.
 */
export class CacheBypassPlugin implements CachePlugin {
  readonly name = 'bypass';

  constructor(private readonly isDisabled: (key: string) => boolean) {}

  beforeGet(ctx: BeforeGetContext): { options: { skipMemory: true; skipRedis: true } } | undefined {
    // Force a miss so `wrap()` falls through to the loader every time.
    return this.isDisabled(ctx.key)
      ? { options: { ...ctx.options, skipMemory: true, skipRedis: true } }
      : undefined;
  }
}

/* -------------------------------------------------------------------------- */
/* 4. Encryption — a serializer, NOT a plugin                                  */
/* -------------------------------------------------------------------------- */

/**
 * Encryption at rest.
 *
 * This is deliberately **not** a plugin. `afterGet` is observational by design —
 * letting every plugin rewrite a value read from cache would make the read path
 * unpredictable and impossible to reason about. Transforming bytes belongs one
 * layer down, in the codec, where encrypt-on-write and decrypt-on-read are
 * inherently symmetric.
 *
 * The decorator pattern makes that composition trivial: wrap any serializer.
 *
 * AES-256-GCM is used because it is authenticated — a tampered ciphertext fails
 * to decrypt rather than silently yielding garbage. A random 12-byte IV per
 * value is mandatory: reusing an IV with GCM is catastrophic, not merely weak.
 */
export class EncryptedSerializer implements Serializer {
  readonly name: string;
  private readonly key: Buffer;

  constructor(
    private readonly inner: Serializer,
    secret: string,
  ) {
    this.name = `enc-${inner.name}`;
    // Deriving a fixed-length key from an arbitrary secret. Use a real KDF
    // (scrypt/argon2) if the secret is a human-chosen password rather than a
    // generated 32-byte key.
    this.key = createHash('sha256').update(secret).digest();
  }

  async serialize<T>(value: T): Promise<Buffer> {
    const plaintext = await this.inner.serialize(value);
    const iv = randomBytes(12);
    const cipher = createCipheriv('aes-256-gcm', this.key, iv);
    const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);

    return Buffer.concat([iv, cipher.getAuthTag(), ciphertext]);
  }

  async deserialize<T>(data: Buffer): Promise<T> {
    const iv = data.subarray(0, 12);
    const authTag = data.subarray(12, 28);
    const ciphertext = data.subarray(28);

    const decipher = createDecipheriv('aes-256-gcm', this.key, iv);
    decipher.setAuthTag(authTag);
    const plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]);

    return this.inner.deserialize<T>(plaintext);
  }
}

/* -------------------------------------------------------------------------- */
/* Putting it together                                                         */
/* -------------------------------------------------------------------------- */

import { jsonSerializer } from 'redis-tiered-cache';

const spans: Array<Record<string, unknown>> = [];

export const cache: CacheApi = createCache({
  namespace: 'api',
  ttl: '5m',

  serialization: {
    serializer: new EncryptedSerializer(jsonSerializer, process.env.CACHE_SECRET ?? 'dev-secret'),
    // Keep plain JSON registered for *reading* so entries written before
    // encryption was enabled remain decodable through the rollout.
    additional: [jsonSerializer],
  },

  plugins: [
    new TracingPlugin({ record: (span) => spans.push(span) }),
    new TtlPolicyPlugin([
      { prefix: 'session:', ttlMs: 30 * 60 * 1000 },
      { prefix: 'reference:', ttlMs: 24 * 60 * 60 * 1000 },
    ]),
    new AutoTagPlugin(),
  ],
});

// Plugins can also be added after construction.
cache.use(new CacheBypassPlugin((key) => key.startsWith('experimental:')));

async function main(): Promise<void> {
  await cache.set('user:1', { id: 1, email: 'ada@example.com' });

  // AutoTagPlugin tagged it `user`, so this works without the caller tagging.
  console.log('invalidated:', await cache.invalidateTag('user'));
  console.log('spans recorded:', spans.length);

  await cache.close();
}

if (process.env.RUN_EXAMPLE) void main();
