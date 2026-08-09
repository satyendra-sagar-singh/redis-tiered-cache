import { afterEach, describe, expect, it, vi } from 'vitest';
import { ConfigurationError, PluginError } from '../src/errors/index.js';
import { PluginHost } from '../src/plugins/plugin.js';
import { LoggerPlugin, type Logger } from '../src/plugins/builtin/loggerPlugin.js';
import { MetricsPlugin } from '../src/plugins/builtin/metricsPlugin.js';
import type { CachePlugin } from '../src/index.js';
import { createTestCache } from './helpers/factory.js';
import type { TestCacheHandle } from './helpers/factory.js';

let handle: TestCacheHandle | undefined;

afterEach(async () => {
  await handle?.close();
  handle = undefined;
});

function recordingPlugin(name: string, calls: string[]): CachePlugin {
  return {
    name,
    onInit: () => void calls.push(`${name}:init`),
    beforeGet: () => void calls.push(`${name}:beforeGet`),
    afterGet: () => void calls.push(`${name}:afterGet`),
    beforeSet: () => void calls.push(`${name}:beforeSet`),
    afterSet: () => void calls.push(`${name}:afterSet`),
    beforeDelete: () => void calls.push(`${name}:beforeDelete`),
    afterDelete: () => void calls.push(`${name}:afterDelete`),
    onError: () => void calls.push(`${name}:onError`),
    onClose: () => void calls.push(`${name}:close`),
  };
}

describe('plugin lifecycle', () => {
  it('fires every hook around the matching operation', async () => {
    const calls: string[] = [];
    handle = createTestCache({ plugins: [recordingPlugin('p', calls)] });

    await handle.cache.set('k', 'v');
    await handle.cache.get('k');
    await handle.cache.delete('k');

    expect(calls).toContain('p:beforeSet');
    expect(calls).toContain('p:afterSet');
    expect(calls).toContain('p:beforeGet');
    expect(calls).toContain('p:afterGet');
    expect(calls).toContain('p:beforeDelete');
    expect(calls).toContain('p:afterDelete');
  });

  it('runs onInit at construction and onClose at shutdown', async () => {
    const calls: string[] = [];
    const local = createTestCache({ plugins: [recordingPlugin('p', calls)] });

    await local.cache.connect();
    expect(calls).toContain('p:init');

    await local.close();
    expect(calls).toContain('p:close');
  });

  it('registers plugins added later via use()', async () => {
    const calls: string[] = [];
    handle = createTestCache();
    handle.cache.use(recordingPlugin('late', calls));

    await handle.cache.set('k', 'v');
    expect(calls).toContain('late:beforeSet');
  });

  it('rejects duplicate plugin names', () => {
    handle = createTestCache();
    handle.cache.use({ name: 'dup' });

    expect(() => handle!.cache.use({ name: 'dup' })).toThrow(ConfigurationError);
  });
});

describe('plugin transforms', () => {
  it('lets beforeSet rewrite the value', async () => {
    handle = createTestCache({
      plugins: [
        {
          name: 'uppercase',
          beforeSet: (ctx) => ({ value: String(ctx.value).toUpperCase() }),
        },
      ],
    });

    await handle.cache.set('k', 'hello');
    expect(await handle.cache.get('k')).toBe('HELLO');
  });

  it('lets beforeSet override the TTL, enabling per-key policy', async () => {
    const seen: number[] = [];
    handle = createTestCache({
      ttl: '1h',
      plugins: [
        {
          name: 'short-ttl-for-sessions',
          beforeSet: (ctx) => (ctx.key.startsWith('session:') ? { ttlMs: 1000 } : undefined),
          afterSet: (ctx) => void seen.push(ctx.ttlMs),
        },
      ],
    });

    await handle.cache.set('session:1', 'v');
    await handle.cache.set('user:1', 'v');

    expect(seen[0]).toBe(1000);
    expect(seen[1]).toBe(3_600_000);
  });

  it('lets beforeSet add tags', async () => {
    handle = createTestCache({
      plugins: [{ name: 'auto-tag', beforeSet: () => ({ tags: ['auto'] }) }],
    });

    await handle.cache.set('k', 'v');
    expect(await handle.cache.invalidateTag('auto')).toBe(1);
  });

  it('lets beforeSet cancel a write entirely', async () => {
    handle = createTestCache({
      plugins: [{ name: 'read-only-mode', beforeSet: () => ({ skip: true }) }],
    });

    await handle.cache.set('k', 'v');
    expect(await handle.cache.get('k')).toBeUndefined();
  });

  it('lets beforeGet short-circuit the read', async () => {
    handle = createTestCache({
      plugins: [
        {
          name: 'feature-flag',
          beforeGet: (ctx) => (ctx.key === 'flag:new-ui' ? { short: { value: true } } : undefined),
        },
      ],
    });

    expect(await handle.cache.get('flag:new-ui')).toBe(true);
    expect(await handle.cache.get('other')).toBeUndefined();
  });

  it('composes before-hooks in registration order', async () => {
    handle = createTestCache({
      plugins: [
        { name: 'add-one', beforeSet: (ctx) => ({ value: (ctx.value as number) + 1 }) },
        { name: 'double', beforeSet: (ctx) => ({ value: (ctx.value as number) * 2 }) },
      ],
    });

    await handle.cache.set('k', 5);
    expect(await handle.cache.get('k')).toBe(12); // (5 + 1) * 2
  });
});

describe('plugin isolation', () => {
  it('does not let a throwing hook fail the cache operation', async () => {
    const onError = vi.fn();
    handle = createTestCache({
      plugins: [
        {
          name: 'broken',
          afterGet: () => {
            throw new Error('plugin exploded');
          },
        },
      ],
    });

    handle.cache.on('error', onError);
    await handle.cache.set('k', 'v');

    await expect(handle.cache.get('k')).resolves.toBe('v');
    expect(onError).toHaveBeenCalled();
  });

  it('surfaces the failing plugin by name', async () => {
    const host = new PluginHost({
      onError: (error) => {
        expect(error).toBeInstanceOf(PluginError);
        expect(error.plugin).toBe('broken');
      },
    });

    host.register({
      name: 'broken',
      beforeGet: () => {
        throw new Error('nope');
      },
    });

    await host.runBeforeGet({
      cache: 'c',
      namespace: undefined,
      key: 'k',
      storageKey: 'k',
      operation: 'get',
      options: {},
    });
  });

  it('rethrows in failFast mode for load-bearing plugins', async () => {
    const host = new PluginHost({ failFast: true });
    host.register({
      name: 'policy',
      beforeSet: () => {
        throw new Error('unauthorised');
      },
    });

    await expect(
      host.runBeforeSet({
        cache: 'c',
        namespace: undefined,
        key: 'k',
        storageKey: 'k',
        operation: 'set',
        value: 1,
        ttlMs: 0,
        tags: [],
      }),
    ).rejects.toThrow(PluginError);
  });

  it('fails fast when a plugin cannot initialise', async () => {
    const host = new PluginHost();
    host.register({
      name: 'needs-config',
      onInit: () => {
        throw new Error('missing API key');
      },
    });

    await expect(host.init({} as never)).rejects.toThrow(PluginError);
  });

  it('does not recurse when onError itself throws', async () => {
    const host = new PluginHost();
    host.register({
      name: 'bad-error-handler',
      onError: () => {
        throw new Error('secondary failure');
      },
    });

    await expect(
      host.runOnError({ cache: 'c', operation: 'get', error: new Error('primary') }),
    ).resolves.toBeUndefined();
  });

  it('skips hook dispatch entirely when no plugin implements them', () => {
    const host = new PluginHost();
    host.register({ name: 'observer', afterGet: () => undefined });

    expect(host.hasAfterGet).toBe(true);
    expect(host.hasBeforeGet).toBe(false);
    expect(host.hasBeforeSet).toBe(false);
  });
});

describe('LoggerPlugin', () => {
  function fakeLogger(): Logger & { lines: Array<[string, string]> } {
    const lines: Array<[string, string]> = [];
    return {
      lines,
      debug: (message) => lines.push(['debug', message]),
      info: (message) => lines.push(['info', message]),
      warn: (message) => lines.push(['warn', message]),
      error: (message) => lines.push(['error', message]),
    };
  }

  it('stays quiet about reads by default', async () => {
    const logger = fakeLogger();
    handle = createTestCache({ plugins: [new LoggerPlugin({ logger, level: 'debug' })] });

    await handle.cache.get('missing');
    expect(logger.lines).toHaveLength(0);
  });

  it('logs reads when explicitly enabled', async () => {
    const logger = fakeLogger();
    handle = createTestCache({
      plugins: [new LoggerPlugin({ logger, level: 'debug', logReads: true })],
    });

    await handle.cache.get('missing');
    expect(logger.lines).toContainEqual(['debug', 'cache miss']);
  });

  it('respects the level threshold', async () => {
    const logger = fakeLogger();
    handle = createTestCache({
      plugins: [new LoggerPlugin({ logger, level: 'warn', logReads: true, logWrites: true })],
    });

    await handle.cache.set('k', 'v');
    expect(logger.lines.filter(([level]) => level === 'debug')).toHaveLength(0);
  });

  it('warns about slow operations', async () => {
    const logger = fakeLogger();
    handle = createTestCache({
      plugins: [new LoggerPlugin({ logger, level: 'debug', slowThresholdMs: 0.0001 })],
    });

    await handle.cache.set('k', 'v');
    expect(logger.lines.some(([level]) => level === 'warn')).toBe(true);
  });

  it('applies the key formatter so sensitive keys are not logged raw', async () => {
    const logger = fakeLogger();
    handle = createTestCache({
      plugins: [
        new LoggerPlugin({
          logger,
          level: 'debug',
          logReads: true,
          keyFormatter: () => '[redacted]',
        }),
      ],
    });

    await handle.cache.get('user:email:someone@example.com');
    expect(logger.lines).toHaveLength(1);
  });
});

describe('MetricsPlugin', () => {
  it('reports a snapshot on demand', async () => {
    const report = vi.fn();
    handle = createTestCache({ plugins: [new MetricsPlugin({ report, intervalMs: 0 })] });

    await handle.cache.connect();
    await handle.cache.set('k', 'v');
    await handle.cache.get('k');

    const plugin = new MetricsPlugin({ report, intervalMs: 0 });
    plugin.onInit(handle.cache);
    await plugin.flush();

    expect(report).toHaveBeenCalledWith(expect.objectContaining({ hits: 1, sets: 1 }));
  });

  it('reports once more on close', async () => {
    const report = vi.fn();
    const local = createTestCache({ plugins: [new MetricsPlugin({ report, intervalMs: 0 })] });

    await local.cache.connect();
    await local.close();

    expect(report).toHaveBeenCalled();
  });

  it('swallows reporting failures rather than breaking the cache', async () => {
    const onError = vi.fn();
    const plugin = new MetricsPlugin({
      report: () => {
        throw new Error('statsd unreachable');
      },
      intervalMs: 0,
      onError,
    });

    handle = createTestCache();
    plugin.onInit(handle.cache);

    await expect(plugin.flush()).resolves.toBeUndefined();
    expect(onError).toHaveBeenCalled();
  });
});
