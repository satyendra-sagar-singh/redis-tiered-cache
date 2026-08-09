# Plugins

Plugins observe cache operations and set policy. They are the extension point for logging, tracing, metrics export, per-key TTL rules, automatic tagging and kill switches.

They are **not** the extension point for changing the bytes stored in Redis — see [when not to write a plugin](#when-not-to-write-a-plugin).

---

## The hook model

```ts
interface CachePlugin {
  readonly name: string; // unique; duplicates throw

  onInit?(cache): void | Promise<void>;

  beforeGet?(ctx): void | { short?: { value }; options? };
  afterGet?(ctx): void | Promise<void>;

  beforeSet?(ctx): void | { value?; ttlMs?; tags?; skip? };
  afterSet?(ctx): void | Promise<void>;

  beforeDelete?(ctx): void | Promise<void>;
  afterDelete?(ctx): void | Promise<void>;

  onError?(ctx): void | Promise<void>;
  onClose?(): void | Promise<void>;
}
```

Every hook is optional. Implement only what you need.

### Ordering

`before*` hooks run **in registration order**, each seeing the previous one's result — they compose like middleware. `after*` hooks run **concurrently, in reverse order**, mirroring the onion model.

```
       ┌─ p1.beforeSet ─┐
       │                ▼
       │         p2.beforeSet
       │                │
       │           [operation]
       │                │
       └─ p1.afterSet ◀─┴─ p2.afterSet     (concurrent)
```

`before*` hooks transform state, so they must be sequential to have a deterministic outcome. `after*` hooks are observational, so they fire concurrently — a slow log shipper should not add its latency to a plugin behind it in the list.

### Error isolation

A throwing hook is caught, wrapped in `PluginError`, reported through the `error` event, and the operation continues. A metrics exporter has no business being able to fail a cache read.

Two deliberate exceptions:

- **`onInit` failures always throw.** A plugin that cannot initialise is a misconfiguration, and discovering it at startup beats discovering it on the first cache miss in production.
- **`onError` failures are swallowed silently**, because reporting them would recurse straight back into error handling.

Set `failFast` on the `PluginHost` when a plugin is genuinely load-bearing — an authorisation policy, say — and silently continuing would be worse than failing.

### Why values are `unknown`

Hook contexts type values as `unknown`, not generically. A plugin runs across every key in the cache and cannot know the type of any particular one, so a generic hook would promise type safety it is structurally unable to deliver — while forcing every implementation to be written as a generic function. `unknown` states the real contract and keeps plugins ordinary object literals.

---

## Built-in plugins

### LoggerPlugin

```ts
import { LoggerPlugin } from 'redis-tiered-cache';

cache.use(
  new LoggerPlugin({
    logger: pino(), // pino, winston, bunyan or console all fit
    level: 'warn',
    logReads: false, // default — see below
    logWrites: true,
    slowThresholdMs: 100,
    keyFormatter: (key) => key.replace(/email:[^:]+/, 'email:***'),
  }),
);
```

`logReads` is off by default: at production request rates it produces one log line per cache read, which is how a cache turns into a log-ingestion bill. Turn it on locally when debugging a hit-rate problem.

`keyFormatter` exists because keys routinely contain identifiers you do not want in logs.

The `Logger` interface is four methods, so any structured logger satisfies it without an adapter. Taking a dependency on one specific logger would force it on every consumer.

### MetricsPlugin

```ts
import { MetricsPlugin } from 'redis-tiered-cache';

cache.use(
  new MetricsPlugin({
    intervalMs: 15_000,
    report: (snapshot) => {
      statsd.gauge('cache.hit_rate', snapshot.hitRate);
      statsd.gauge('cache.p99_ms', snapshot.latency.get.p99Ms);
      statsd.increment('cache.errors', snapshot.errors);
    },
    reportOnClose: true,
  }),
);
```

The cache collects metrics itself — that is a core concern. _Where they go_ is application-specific, so pushing them is a plugin. The timer is unref'd: a metrics exporter can never be the reason a process refuses to exit.

---

## Writing a plugin

### Observation

```ts
class TracingPlugin implements CachePlugin {
  readonly name = 'tracing';

  constructor(private readonly tracer: Tracer) {}

  afterGet(ctx) {
    this.tracer.record({
      operation: 'cache.get',
      'cache.key': ctx.key,
      'cache.hit': ctx.hit,
      'cache.tier': ctx.tier ?? 'none',
      'duration.ms': ctx.durationMs,
    });
  }

  onError(ctx) {
    this.tracer.record({ operation: `cache.${ctx.operation}`, error: ctx.error.message });
  }
}
```

### Policy: per-prefix TTL

```ts
class TtlPolicyPlugin implements CachePlugin {
  readonly name = 'ttl-policy';

  constructor(private readonly rules: Array<{ prefix: string; ttlMs: number }>) {}

  beforeSet(ctx) {
    const rule = this.rules.find((r) => ctx.key.startsWith(r.prefix));
    return rule ? { ttlMs: rule.ttlMs } : undefined;
  }
}

cache.use(
  new TtlPolicyPlugin([
    { prefix: 'session:', ttlMs: 30 * 60_000 },
    { prefix: 'reference:', ttlMs: 24 * 3600_000 },
  ]),
);
```

This centralises a decision that would otherwise be duplicated at every call site — and drift there.

### Policy: automatic tagging

```ts
class AutoTagPlugin implements CachePlugin {
  readonly name = 'auto-tag';

  beforeSet(ctx) {
    const entity = ctx.key.split(':')[0];
    return entity ? { tags: [...new Set([...ctx.tags, entity])] } : undefined;
  }
}
```

Derives a tag from the key structure so callers cannot forget to tag and leave a key un-invalidatable.

### Short-circuiting a read

```ts
class FeatureFlagPlugin implements CachePlugin {
  readonly name = 'feature-flags';

  beforeGet(ctx) {
    if (!ctx.key.startsWith('flag:')) return undefined;
    return { short: { value: this.flags.get(ctx.key.slice(5)) } };
  }
}
```

`short` ends the pipeline immediately — later plugins do not observe a read that is no longer going to happen.

### A kill switch

```ts
class BypassPlugin implements CachePlugin {
  readonly name = 'bypass';

  constructor(private readonly isDisabled: (key: string) => boolean) {}

  beforeGet(ctx) {
    // Force a miss so wrap() always falls through to the loader.
    return this.isDisabled(ctx.key)
      ? { options: { ...ctx.options, skipMemory: true, skipRedis: true } }
      : undefined;
  }
}
```

Disables caching for a subset of traffic without a redeploy.

### Skipping a write

```ts
class ReadOnlyModePlugin implements CachePlugin {
  readonly name = 'read-only-mode';
  beforeSet() {
    return this.enabled ? { skip: true } : undefined;
  }
}
```

---

## When _not_ to write a plugin

### Transforming stored bytes → write a serializer

`afterGet` is observational by design. Letting every plugin rewrite a value read from cache would make the read path unpredictable and impossible to reason about — and any encrypt-on-write would have no symmetric place to decrypt.

Byte transforms belong one layer down, in the codec, where they are inherently symmetric. The decorator pattern makes composition trivial:

```ts
class EncryptedSerializer implements Serializer {
  readonly name: string;

  constructor(
    private readonly inner: Serializer,
    secret: string,
  ) {
    this.name = `enc-${inner.name}`;
    this.key = createHash('sha256').update(secret).digest();
  }

  async serialize<T>(value: T): Promise<Buffer> {
    const plaintext = await this.inner.serialize(value);
    const iv = randomBytes(12); // never reuse an IV with GCM
    const cipher = createCipheriv('aes-256-gcm', this.key, iv);
    const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
    return Buffer.concat([iv, cipher.getAuthTag(), ciphertext]);
  }

  async deserialize<T>(data: Buffer): Promise<T> {
    const decipher = createDecipheriv('aes-256-gcm', this.key, data.subarray(0, 12));
    decipher.setAuthTag(data.subarray(12, 28));
    return this.inner.deserialize<T>(
      Buffer.concat([decipher.update(data.subarray(28)), decipher.final()]),
    );
  }
}

createCache({
  serialization: {
    serializer: new EncryptedSerializer(jsonSerializer, process.env.CACHE_SECRET),
    additional: [jsonSerializer], // keep reading pre-encryption entries
  },
});
```

AES-256-GCM because it is authenticated: a tampered ciphertext fails to decrypt rather than silently yielding garbage.

Full version in [examples/04-plugins.ts](../examples/04-plugins.ts).

### Compression → it is already a codec

Compression must run after serialization and before the bytes reach Redis, which is inside the codec. It is configured, not plugged in:

```ts
compression: { enabled: true, algorithm: 'gzip', threshold: 1024 }
```

Custom algorithms implement the `Compressor` interface and are passed as `compression.algorithm`.

### Choosing a cluster → write a router

```ts
routing: (registry) => ({
  name: 'by-workload',
  selectRead: (ctx) => [registry.require(pick(ctx.key))],
  selectWrite: (ctx) => [registry.require(pick(ctx.key))],
});
```

### A different backing store → write a driver

Implement `CacheDriver` and pass it as `clusters.<name>.driver`. That is how the package's own test suite runs an entire simulated fleet in memory.

---

## Testing a plugin

Plugins are ordinary objects, so most need no cache at all:

```ts
import { PluginHost } from 'redis-tiered-cache';

const host = new PluginHost();
host.register(new TtlPolicyPlugin([{ prefix: 'session:', ttlMs: 1000 }]));

const result = await host.runBeforeSet({
  cache: 'test',
  namespace: undefined,
  key: 'session:abc',
  storageKey: 'session:abc',
  operation: 'set',
  value: {},
  ttlMs: 60_000,
  tags: [],
});

expect(result?.ttlMs).toBe(1000);
```

For end-to-end behaviour, build a cache over an in-memory driver — no Redis required. See [test/plugins.test.ts](../test/plugins.test.ts).

---

## Cost

Each registered hook costs an async dispatch on its path. In the benchmark suite, two no-op `beforeGet`/`afterGet` plugins take an L1 hit from roughly 1.9M ops/sec to roughly 820k. That is still far faster than any network call, but it is not free — register what you use, and prefer one plugin doing three things over three plugins doing one each.

With no plugins registered, every hook returns immediately without allocating a context object. The abstraction costs one boolean check.
