import { SerializationError } from '../errors/index.js';
import type { CacheEntry, Compressor, Serializer } from '../types/interfaces.js';
import type { CompressorRegistry } from '../compression/compression.js';
import type { SerializerRegistry } from './serializer.js';

/**
 * Wire format for a cached value.
 *
 * ```
 *  byte 0      magic          0xC5
 *  byte 1      format version 0x01
 *  byte 2      flags          bit0 = compressed
 *  byte 3      len(serializer name)
 *  byte 4      len(compressor name)
 *  bytes 5..   serializer name (ASCII)
 *  bytes ..    compressor name (ASCII, empty when uncompressed)
 *  bytes ..    payload = compress(serialize(envelope))
 * ```
 *
 * **Why self-describing rather than a numeric codec id?** A rolling deploy means
 * two versions of the application read the same Redis at the same time. With
 * numeric ids, changing serializer requires every process to agree on the id
 * mapping simultaneously — impossible mid-deploy, and the failure mode is silent
 * data corruption rather than a clean error. Embedding the codec *names* costs
 * ~10 bytes and makes every payload independently decodable forever.
 *
 * **Why is the metadata inside the compressed region?** Because it compresses
 * too, and because keeping the header fixed-width and tiny means the common
 * "is this ours?" check is a single byte comparison.
 */
const MAGIC = 0xc5;
const FORMAT_VERSION = 0x01;
const HEADER_SIZE = 5;
const FLAG_COMPRESSED = 0b0000_0001;

/** On-wire shape of the metadata. Short keys: this ships on every value. */
interface WireEnvelope<T> {
  /** value */
  readonly v: T;
  /** tags */
  readonly g?: readonly string[];
  /** createdAt */
  readonly c: number;
  /** freshUntil */
  readonly f: number;
  /** expiresAt */
  readonly e: number;
}

export interface ValueCodecOptions {
  readonly serializers: SerializerRegistry;
  readonly compressors: CompressorRegistry;
  /** Serializer used for new writes. */
  readonly serializer: Serializer;
  /** Compressor used for new writes. Pass the noop codec to disable. */
  readonly compressor: Compressor;
  /** Skip compression below this many bytes. */
  readonly compressionThreshold: number;
}

/**
 * Encodes and decodes {@link CacheEntry} values to and from Redis bytes.
 *
 * Owns the framing so that neither the store nor the cache orchestration has to
 * know how values are laid out — swapping the format is a change to this file
 * alone.
 */
export class ValueCodec {
  private readonly serializers: SerializerRegistry;
  private readonly compressors: CompressorRegistry;
  private readonly serializer: Serializer;
  private readonly compressor: Compressor;
  private readonly compressionThreshold: number;
  private readonly serializerNameBytes: Buffer;

  constructor(options: ValueCodecOptions) {
    this.serializers = options.serializers;
    this.compressors = options.compressors;
    this.serializer = options.serializer;
    this.compressor = options.compressor;
    this.compressionThreshold = Math.max(0, options.compressionThreshold);
    this.serializerNameBytes = Buffer.from(this.serializer.name, 'ascii');
  }

  async encode<T>(entry: CacheEntry<T>): Promise<Buffer> {
    const wire: WireEnvelope<T> = {
      v: entry.value,
      c: entry.createdAt,
      f: entry.freshUntil,
      e: entry.expiresAt,
      ...(entry.tags && entry.tags.length > 0 ? { g: entry.tags } : {}),
    };

    let payload: Buffer;
    try {
      payload = await this.serializer.serialize(wire);
    } catch (error) {
      throw SerializationError.isCacheError(error)
        ? error
        : new SerializationError('Failed to encode cache entry', { cause: error });
    }

    // Compression is decided per value, not per cache: a 200-byte payload gzips
    // to something larger, and the CPU spent proving that is wasted.
    const shouldCompress =
      this.compressor.name !== 'none' && payload.byteLength >= this.compressionThreshold;

    let compressorName = '';
    if (shouldCompress) {
      const compressed = await this.compressor.compress(payload);
      // Only keep the compressed form if it actually won. Incompressible data
      // (already-gzipped blobs, random ids) otherwise pays a size *penalty*.
      if (compressed.byteLength < payload.byteLength) {
        payload = compressed;
        compressorName = this.compressor.name;
      }
    }

    return this.frame(payload, this.serializerNameBytes, compressorName);
  }

  /**
   * Decodes bytes produced by {@link encode}.
   *
   * Payloads without our magic byte are not an error: they are values written to
   * the same key space by something else — most commonly a counter created by
   * `INCR`, or a key set by another service. Rather than throwing, they are
   * surfaced as a plain value with no metadata, which keeps `increment()` and
   * cross-service key sharing working.
   */
  async decode<T>(data: Buffer): Promise<CacheEntry<T>> {
    if (!ValueCodec.isFramed(data)) return this.decodeForeign<T>(data);

    const flags = data[2] as number;
    const serializerNameLength = data[3] as number;
    const compressorNameLength = data[4] as number;
    const serializerEnd = HEADER_SIZE + serializerNameLength;
    const compressorEnd = serializerEnd + compressorNameLength;

    if (data.byteLength < compressorEnd) {
      throw new SerializationError('Malformed cache payload: header exceeds payload length', {
        context: { bytes: data.byteLength },
      });
    }

    const serializerName = data.toString('ascii', HEADER_SIZE, serializerEnd);
    const serializer = this.serializers.resolve(serializerName);

    let payload = data.subarray(compressorEnd);
    if ((flags & FLAG_COMPRESSED) !== 0) {
      const compressorName = data.toString('ascii', serializerEnd, compressorEnd);
      const compressor = this.compressors.resolve(compressorName);
      payload = await compressor.decompress(payload);
    }

    const wire = await serializer.deserialize<WireEnvelope<T>>(payload);
    if (wire === null || typeof wire !== 'object' || !('v' in wire)) {
      throw new SerializationError('Malformed cache payload: envelope missing value field');
    }

    return {
      value: wire.v,
      createdAt: wire.c ?? 0,
      freshUntil: wire.f ?? 0,
      expiresAt: wire.e ?? 0,
      ...(wire.g ? { tags: wire.g } : {}),
    };
  }

  /** Cheap check for "was this written by us?". */
  static isFramed(data: Buffer): boolean {
    return data.byteLength >= HEADER_SIZE && data[0] === MAGIC && data[1] === FORMAT_VERSION;
  }

  private frame(payload: Buffer, serializerName: Buffer, compressorName: string): Buffer {
    const compressorBytes = Buffer.from(compressorName, 'ascii');
    const header = Buffer.allocUnsafe(
      HEADER_SIZE + serializerName.byteLength + compressorBytes.byteLength,
    );

    header[0] = MAGIC;
    header[1] = FORMAT_VERSION;
    header[2] = compressorName === '' ? 0 : FLAG_COMPRESSED;
    header[3] = serializerName.byteLength;
    header[4] = compressorBytes.byteLength;
    serializerName.copy(header, HEADER_SIZE);
    compressorBytes.copy(header, HEADER_SIZE + serializerName.byteLength);

    return Buffer.concat([header, payload], header.byteLength + payload.byteLength);
  }

  /** Interprets a value this package did not write. */
  private decodeForeign<T>(data: Buffer): CacheEntry<T> {
    const text = data.toString('utf8');
    const asNumber = Number(text);
    const value = text.trim() !== '' && Number.isFinite(asNumber) ? asNumber : text;

    return {
      value: value as T,
      createdAt: 0,
      freshUntil: 0,
      expiresAt: 0,
    };
  }
}

/**
 * Approximate in-memory footprint of a value, for L1 byte accounting.
 *
 * Deliberately an estimate. An exact answer requires walking the object graph
 * and consulting V8 internals, which would cost far more than the eviction
 * decision it informs. Strings dominate real cache payloads, so counting them
 * accurately and everything else roughly is the right precision.
 */
export function estimateSize(value: unknown, depth = 0): number {
  if (value === null || value === undefined) return 8;
  if (depth > 6) return 64; // bail out of pathologically deep graphs

  switch (typeof value) {
    case 'boolean':
      return 4;
    case 'number':
      return 8;
    case 'bigint':
      return 16;
    case 'string':
      return value.length * 2 + 16; // V8 strings are UTF-16 plus a header
    case 'symbol':
    case 'function':
      return 32;
    default:
      break;
  }

  if (Buffer.isBuffer(value) || value instanceof Uint8Array) return value.byteLength + 32;
  if (value instanceof Date) return 32;

  if (Array.isArray(value)) {
    let total = 32;
    for (const item of value) total += estimateSize(item, depth + 1);
    return total;
  }

  if (value instanceof Map) {
    let total = 48;
    for (const [key, item] of value) {
      total += estimateSize(key, depth + 1) + estimateSize(item, depth + 1);
    }
    return total;
  }

  if (value instanceof Set) {
    let total = 48;
    for (const item of value) total += estimateSize(item, depth + 1);
    return total;
  }

  let total = 32;
  for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
    total += key.length * 2 + 16 + estimateSize(item, depth + 1);
  }
  return total;
}
