import { describe, expect, it } from 'vitest';
import {
  BrotliCompressor,
  CompressorRegistry,
  GzipCompressor,
  noopCompressor,
} from '../src/compression/compression.js';
import { ConfigurationError, SerializationError } from '../src/errors/index.js';
import { ValueCodec, estimateSize } from '../src/serialization/envelope.js';
import { JsonSerializer, jsonSerializer } from '../src/serialization/json.js';
import { MsgpackSerializer } from '../src/serialization/msgpack.js';
import { SerializerRegistry } from '../src/serialization/serializer.js';
import type { CacheEntry, Serializer } from '../src/types/interfaces.js';

function buildCodec(overrides: Partial<ConstructorParameters<typeof ValueCodec>[0]> = {}) {
  return new ValueCodec({
    serializers: new SerializerRegistry([jsonSerializer]),
    compressors: new CompressorRegistry(),
    serializer: jsonSerializer,
    compressor: noopCompressor,
    compressionThreshold: 1024,
    ...overrides,
  });
}

function entry<T>(value: T, tags?: string[]): CacheEntry<T> {
  return {
    value,
    createdAt: 1_700_000_000_000,
    freshUntil: 1_700_000_060_000,
    expiresAt: 1_700_000_090_000,
    ...(tags ? { tags } : {}),
  };
}

describe('JsonSerializer', () => {
  it('round-trips plain objects', () => {
    const value = { id: 1, name: 'Ada', active: true, scores: [1, 2, 3] };
    expect(jsonSerializer.deserialize(jsonSerializer.serialize(value))).toEqual(value);
  });

  it('round-trips Date without degrading it to a string', () => {
    const value = { createdAt: new Date('2024-03-01T10:20:30.000Z') };
    const restored = jsonSerializer.deserialize<typeof value>(jsonSerializer.serialize(value));

    expect(restored.createdAt).toBeInstanceOf(Date);
    expect(restored.createdAt.toISOString()).toBe('2024-03-01T10:20:30.000Z');
  });

  it('does not mistake a date-shaped string for a Date', () => {
    const value = { label: '2024-03-01T10:20:30.000Z' };
    const restored = jsonSerializer.deserialize<typeof value>(jsonSerializer.serialize(value));

    expect(typeof restored.label).toBe('string');
    expect(restored.label).toBe('2024-03-01T10:20:30.000Z');
  });

  it('round-trips Map, Set, BigInt, RegExp, URL and Buffer', () => {
    const value = {
      map: new Map<string, number>([['a', 1]]),
      set: new Set([1, 2]),
      big: 9007199254740993n,
      pattern: /ab+c/gi,
      url: new URL('https://example.com/path'),
      binary: Buffer.from('hello'),
    };

    const restored = jsonSerializer.deserialize<typeof value>(jsonSerializer.serialize(value));

    expect(restored.map).toBeInstanceOf(Map);
    expect(restored.map.get('a')).toBe(1);
    expect(restored.set).toBeInstanceOf(Set);
    expect([...restored.set]).toEqual([1, 2]);
    expect(restored.big).toBe(9007199254740993n);
    expect(restored.pattern.source).toBe('ab+c');
    expect(restored.pattern.flags).toBe('gi');
    expect(restored.url.href).toBe('https://example.com/path');
    expect(restored.binary.toString()).toBe('hello');
  });

  it('round-trips non-finite numbers that JSON would turn into null', () => {
    const value = { a: Number.NaN, b: Number.POSITIVE_INFINITY, c: Number.NEGATIVE_INFINITY };
    const restored = jsonSerializer.deserialize<typeof value>(jsonSerializer.serialize(value));

    expect(Number.isNaN(restored.a)).toBe(true);
    expect(restored.b).toBe(Number.POSITIVE_INFINITY);
    expect(restored.c).toBe(Number.NEGATIVE_INFINITY);
  });

  it('handles nested Dates inside Maps', () => {
    const value = new Map([['when', new Date('2024-01-01T00:00:00.000Z')]]);
    const restored = jsonSerializer.deserialize<Map<string, Date>>(jsonSerializer.serialize(value));

    expect(restored.get('when')).toBeInstanceOf(Date);
  });

  it('degrades types in plain mode, as documented', () => {
    const plain = new JsonSerializer({ plain: true, name: 'json-plain' });
    const restored = plain.deserialize<{ at: string }>(
      plain.serialize({ at: new Date('2024-01-01T00:00:00.000Z') }),
    );

    expect(typeof restored.at).toBe('string');
  });

  it('wraps parse failures in SerializationError', () => {
    expect(() => jsonSerializer.deserialize(Buffer.from('{not json'))).toThrow(SerializationError);
  });

  it('encodes top-level undefined without throwing', () => {
    expect(jsonSerializer.deserialize(jsonSerializer.serialize(undefined))).toBeNull();
  });
});

describe('MsgpackSerializer', () => {
  it('round-trips objects and Dates', async () => {
    const serializer = new MsgpackSerializer();
    const value = { id: 7, at: new Date('2024-05-05T00:00:00.000Z'), items: [1, 2, 3] };

    const restored = await serializer.deserialize<typeof value>(await serializer.serialize(value));

    expect(restored.id).toBe(7);
    expect(restored.at).toBeInstanceOf(Date);
    expect(restored.items).toEqual([1, 2, 3]);
  });

  it('produces smaller payloads than JSON for integer data', async () => {
    const serializer = new MsgpackSerializer();
    // Integers are where MessagePack wins decisively: a uint32 is 5 bytes versus
    // up to 7 characters of decimal text plus a separator. Float64 values are a
    // flat 9 bytes and can be *larger* than their JSON form, so this is not a
    // blanket "msgpack is smaller" claim.
    const value = { readings: Array.from({ length: 200 }, (_, index) => index * 1000) };

    const packed = await serializer.serialize(value);
    const json = jsonSerializer.serialize(value);

    expect(packed.byteLength).toBeLessThan(json.byteLength);
  });
});

describe('SerializerRegistry', () => {
  it('resolves by name', () => {
    const registry = new SerializerRegistry([jsonSerializer]);
    expect(registry.resolve('json')).toBe(jsonSerializer);
    expect(registry.get('nope')).toBeUndefined();
  });

  it('explains how to fix an unknown serializer', () => {
    const registry = new SerializerRegistry([jsonSerializer]);
    expect(() => registry.resolve('msgpack')).toThrow(/serialization.additional/);
  });

  it('rejects nameless or over-long names that would not fit the header', () => {
    const registry = new SerializerRegistry();
    expect(() => registry.register({ name: '' } as Serializer)).toThrow(ConfigurationError);
    expect(() => registry.register({ name: 'x'.repeat(40) } as Serializer)).toThrow(
      ConfigurationError,
    );
  });
});

describe('ValueCodec', () => {
  it('round-trips an entry with its metadata intact', async () => {
    const codec = buildCodec();
    const original = entry({ id: 1 }, ['users']);
    const decoded = await codec.decode<{ id: number }>(await codec.encode(original));

    expect(decoded.value).toEqual({ id: 1 });
    expect(decoded.tags).toEqual(['users']);
    expect(decoded.createdAt).toBe(original.createdAt);
    expect(decoded.freshUntil).toBe(original.freshUntil);
    expect(decoded.expiresAt).toBe(original.expiresAt);
  });

  it('writes a self-describing header', async () => {
    const codec = buildCodec();
    const encoded = await codec.encode(entry('x'));

    expect(ValueCodec.isFramed(encoded)).toBe(true);
    expect(encoded.subarray(5, 9).toString('ascii')).toBe('json');
  });

  it('decodes payloads written by a different serializer', async () => {
    const registry = new SerializerRegistry([jsonSerializer, new MsgpackSerializer()]);
    const writer = buildCodec({ serializers: registry, serializer: new MsgpackSerializer() });
    const reader = buildCodec({ serializers: registry, serializer: jsonSerializer });

    const decoded = await reader.decode<{ id: number }>(await writer.encode(entry({ id: 42 })));
    expect(decoded.value).toEqual({ id: 42 });
  });

  it('compresses above the threshold and decompresses transparently', async () => {
    const compressors = new CompressorRegistry([new GzipCompressor()]);
    const codec = buildCodec({
      compressors,
      compressor: new GzipCompressor(),
      compressionThreshold: 100,
    });

    const value = { blob: 'a'.repeat(5000) };
    const encoded = await codec.encode(entry(value));

    expect(encoded.byteLength).toBeLessThan(1000);
    expect(encoded.subarray(9, 13).toString('ascii')).toBe('gzip');
    expect((await codec.decode<typeof value>(encoded)).value).toEqual(value);
  });

  it('leaves payloads below the threshold uncompressed', async () => {
    const codec = buildCodec({
      compressors: new CompressorRegistry([new GzipCompressor()]),
      compressor: new GzipCompressor(),
      compressionThreshold: 10_000,
    });

    const encoded = await codec.encode(entry({ small: true }));
    expect(encoded[2]).toBe(0); // compression flag clear
  });

  it('skips compression when it would make the payload larger', async () => {
    const codec = buildCodec({
      compressors: new CompressorRegistry([new GzipCompressor()]),
      compressor: new GzipCompressor(),
      compressionThreshold: 1,
    });

    // Incompressible: random-ish base64 with no repetition to exploit.
    const value = Buffer.from(Array.from({ length: 40 }, (_, i) => (i * 37) % 251)).toString(
      'base64',
    );
    const encoded = await codec.encode(entry(value));

    expect((await codec.decode<string>(encoded)).value).toBe(value);
  });

  it('round-trips through brotli', async () => {
    const codec = buildCodec({
      compressors: new CompressorRegistry([new BrotliCompressor()]),
      compressor: new BrotliCompressor(),
      compressionThreshold: 10,
    });

    const value = { text: 'repeat me '.repeat(500) };
    expect((await codec.decode<typeof value>(await codec.encode(entry(value)))).value).toEqual(
      value,
    );
  });

  it('reads a foreign integer, as INCR would leave behind', async () => {
    const codec = buildCodec();
    const decoded = await codec.decode<number>(Buffer.from('42', 'utf8'));

    expect(decoded.value).toBe(42);
    expect(decoded.expiresAt).toBe(0);
  });

  it('reads a foreign string written by another service', async () => {
    const codec = buildCodec();
    expect((await codec.decode<string>(Buffer.from('hello', 'utf8'))).value).toBe('hello');
  });

  it('rejects a truncated header rather than returning garbage', async () => {
    const codec = buildCodec();
    const encoded = await codec.encode(entry('value'));

    await expect(codec.decode(encoded.subarray(0, 6))).rejects.toThrow(SerializationError);
  });
});

describe('estimateSize', () => {
  it('scales with string length', () => {
    expect(estimateSize('x'.repeat(100))).toBeGreaterThan(estimateSize('x'.repeat(10)));
  });

  it('walks arrays, objects, Maps and Sets', () => {
    expect(
      estimateSize({ a: [1, 2, 3], b: new Map([['k', 'v']]), c: new Set([1]) }),
    ).toBeGreaterThan(0);
  });

  it('terminates on deeply nested structures', () => {
    let nested: Record<string, unknown> = { leaf: true };
    for (let index = 0; index < 100; index += 1) nested = { nested };

    expect(estimateSize(nested)).toBeGreaterThan(0);
  });

  it('counts buffers by byte length', () => {
    expect(estimateSize(Buffer.alloc(1000))).toBeGreaterThanOrEqual(1000);
  });
});
