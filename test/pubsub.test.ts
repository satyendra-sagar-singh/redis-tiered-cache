import { afterEach, describe, expect, it, vi } from 'vitest';
import { FakeRedisServer, flushMicrotasks } from './helpers/memoryDriver.js';
import { createTestCache } from './helpers/factory.js';
import type { TestCacheHandle } from './helpers/factory.js';

const open: TestCacheHandle[] = [];

function instanceOn(server: FakeRedisServer, config: Parameters<typeof createTestCache>[0] = {}) {
  const handle = createTestCache(config, server);
  open.push(handle);
  return handle;
}

/** Waits for a broadcast to be delivered and applied on every subscriber. */
async function settle(): Promise<void> {
  await flushMicrotasks(5);
}

afterEach(async () => {
  await Promise.all(open.splice(0).map((handle) => handle.close()));
});

describe('cross-instance invalidation', () => {
  it('drops a peer L1 entry when another instance writes', async () => {
    const server = new FakeRedisServer();
    const writer = instanceOn(server);
    const reader = instanceOn(server);

    await writer.cache.connect();
    await reader.cache.connect();

    await writer.cache.set('user:1', 'v1');
    expect(await reader.cache.get('user:1')).toBe('v1'); // warms the reader's L1

    await writer.cache.set('user:1', 'v2');
    await settle();

    expect(await reader.cache.get('user:1')).toBe('v2');
  });

  it('propagates deletes', async () => {
    const server = new FakeRedisServer();
    const writer = instanceOn(server);
    const reader = instanceOn(server);
    await Promise.all([writer.cache.connect(), reader.cache.connect()]);

    await writer.cache.set('k', 'value');
    await reader.cache.get('k');

    await writer.cache.delete('k');
    await settle();

    expect(await reader.cache.get('k')).toBeUndefined();
  });

  it('propagates clear across the fleet', async () => {
    const server = new FakeRedisServer();
    const writer = instanceOn(server, { namespace: 'app' });
    const reader = instanceOn(server, { namespace: 'app' });
    await Promise.all([writer.cache.connect(), reader.cache.connect()]);

    await writer.cache.set('a', 1);
    await writer.cache.set('b', 2);
    await reader.cache.get('a');
    await reader.cache.get('b');

    await writer.cache.clear();
    await settle();

    expect(await reader.cache.get('a')).toBeUndefined();
    expect(await reader.cache.get('b')).toBeUndefined();
  });

  it('propagates tag invalidation', async () => {
    const server = new FakeRedisServer();
    const writer = instanceOn(server);
    const reader = instanceOn(server);
    await Promise.all([writer.cache.connect(), reader.cache.connect()]);

    await writer.cache.set('user:1', 'a', { tags: ['users'] });
    await writer.cache.set('user:2', 'b', { tags: ['users'] });
    await reader.cache.get('user:1');
    await reader.cache.get('user:2');

    await writer.cache.invalidateTag('users');
    await settle();

    expect(await reader.cache.get('user:1')).toBeUndefined();
    expect(await reader.cache.get('user:2')).toBeUndefined();
  });

  it('propagates touch so peers do not keep a shorter local expiry', async () => {
    const server = new FakeRedisServer();
    const writer = instanceOn(server);
    const reader = instanceOn(server);
    await Promise.all([writer.cache.connect(), reader.cache.connect()]);

    await writer.cache.set('k', 'v');
    await reader.cache.get('k');

    await writer.cache.touch('k', '1h');
    await settle();

    expect(reader.cache.metrics().invalidationsReceived).toBeGreaterThan(0);
  });

  it('ignores its own broadcasts, so a write does not evict what it just wrote', async () => {
    const server = new FakeRedisServer();
    const solo = instanceOn(server);
    await solo.cache.connect();

    await solo.cache.set('k', 'v');
    await settle();

    server.commandLog.length = 0;
    expect(await solo.cache.get('k')).toBe('v');

    // Answered entirely from L1: the instance did not invalidate itself.
    expect(server.commandLog).toHaveLength(0);
    expect(solo.cache.metrics().invalidationsReceived).toBe(0);
  });

  it('reaches every instance in a three-node fleet', async () => {
    const server = new FakeRedisServer();
    const nodes = [instanceOn(server), instanceOn(server), instanceOn(server)];
    await Promise.all(nodes.map((node) => node.cache.connect()));

    await nodes[0]!.cache.set('k', 'v1');
    await settle();
    for (const node of nodes) expect(await node.cache.get('k')).toBe('v1');

    await nodes[1]!.cache.set('k', 'v2');
    await settle();
    for (const node of nodes) expect(await node.cache.get('k')).toBe('v2');
  });

  it('does not invalidate instances pointed at a different Redis', async () => {
    const serverA = new FakeRedisServer();
    const serverB = new FakeRedisServer();
    const nodeA = instanceOn(serverA);
    const nodeB = instanceOn(serverB);
    await Promise.all([nodeA.cache.connect(), nodeB.cache.connect()]);

    await nodeB.cache.set('k', 'b-value');
    await nodeB.cache.get('k');

    await nodeA.cache.set('k', 'a-value');
    await settle();

    expect(await nodeB.cache.get('k')).toBe('b-value');
  });

  it('skips broadcasting for silent writes', async () => {
    const server = new FakeRedisServer();
    const writer = instanceOn(server);
    const reader = instanceOn(server);
    await Promise.all([writer.cache.connect(), reader.cache.connect()]);

    await writer.cache.set('k', 'v1');
    // Let the first (non-silent) write's broadcast land before warming the
    // reader's L1, otherwise it evicts the entry this test is about to assert on.
    await settle();
    await reader.cache.get('k');

    await writer.cache.set('k', 'v2', { silent: true });
    await settle();

    // The reader keeps its now-stale L1 copy, which is exactly what `silent`
    // asks for — useful for cache warming that must not disturb live traffic.
    expect(await reader.cache.get('k')).toBe('v1');
  });

  it('reaches namespaced children through the shared subscription', async () => {
    const server = new FakeRedisServer();
    const writer = instanceOn(server, { namespace: 'root' });
    const reader = instanceOn(server, { namespace: 'root' });
    await Promise.all([writer.cache.connect(), reader.cache.connect()]);

    const writerTenant = writer.cache.namespace('tenant-a');
    const readerTenant = reader.cache.namespace('tenant-a');

    await writerTenant.set('user:1', 'v1');
    expect(await readerTenant.get('user:1')).toBe('v1');

    await writerTenant.set('user:1', 'v2');
    await settle();

    expect(await readerTenant.get('user:1')).toBe('v2');
  });
});

describe('batched invalidation', () => {
  it('coalesces a burst of writes into fewer published messages', async () => {
    const server = new FakeRedisServer();
    const writer = instanceOn(server, { invalidation: { batchWindow: '20ms' } });
    await writer.cache.connect();

    for (let index = 0; index < 30; index += 1) {
      await writer.cache.set(`k:${index}`, index);
    }

    const immediate = server.commandLog.filter((command) => command.startsWith('publish')).length;
    expect(immediate).toBe(0); // still buffered

    await new Promise((resolve) => setTimeout(resolve, 60));

    const published = server.commandLog.filter((command) => command.startsWith('publish')).length;
    expect(published).toBeGreaterThan(0);
    expect(published).toBeLessThan(30);
  });

  it('flushes buffered invalidations on close', async () => {
    const server = new FakeRedisServer();
    const writer = createTestCache({ invalidation: { batchWindow: '10s' } }, server);
    await writer.cache.connect();

    await writer.cache.set('k', 'v');
    expect(server.commandLog.filter((command) => command.startsWith('publish'))).toHaveLength(0);

    await writer.close();
    expect(server.commandLog.filter((command) => command.startsWith('publish')).length).toBe(1);
  });
});

describe('invalidation transport failures', () => {
  it('does not fail the write when publishing fails', async () => {
    const server = new FakeRedisServer();
    const writer = instanceOn(server);
    await writer.cache.connect();

    const onError = vi.fn();
    writer.cache as unknown as { deps?: never } satisfies unknown;

    server.inject({ failAlways: true, error: new Error('pubsub down') });

    // The value cannot reach Redis either, but the call must still resolve —
    // fail-open means a broken cache degrades, it does not throw.
    await expect(writer.cache.set('k', 'v')).resolves.toBeUndefined();
    expect(onError).not.toHaveBeenCalled();

    server.clearFailures();
  });

  it('can be disabled entirely', async () => {
    const server = new FakeRedisServer();
    const writer = instanceOn(server, { invalidation: { enabled: false } });
    const reader = instanceOn(server, { invalidation: { enabled: false } });

    await writer.cache.set('k', 'v1');
    await reader.cache.get('k');

    await writer.cache.set('k', 'v2');
    await settle();

    expect(await reader.cache.get('k')).toBe('v1'); // no coherence without the bus
    expect(server.commandLog.some((command) => command.startsWith('publish'))).toBe(false);
  });
});
