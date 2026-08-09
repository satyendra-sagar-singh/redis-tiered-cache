import { promisify } from 'node:util';
import {
  brotliCompress,
  brotliDecompress,
  constants as zlibConstants,
  gunzip,
  gzip,
} from 'node:zlib';
import { CompressionError, ConfigurationError } from '../errors/index.js';
import type { CodecRegistry, Compressor } from '../types/interfaces.js';

const gzipAsync = promisify(gzip);
const gunzipAsync = promisify(gunzip);
const brotliCompressAsync = promisify(brotliCompress);
const brotliDecompressAsync = promisify(brotliDecompress);

/**
 * Identity codec. Registered under `none` so that uncompressed payloads and
 * compressed ones travel through exactly the same code path — the decode side
 * has no special case, it just resolves the codec named in the header.
 */
export const noopCompressor: Compressor = Object.freeze({
  name: 'none',
  compress: (data: Buffer) => data,
  decompress: (data: Buffer) => data,
});

export interface GzipCompressorOptions {
  /** 1 (fastest) – 9 (smallest). Defaults to 6, zlib's balance point. */
  readonly level?: number;
}

/**
 * gzip via Node's zlib thread pool.
 *
 * The safe default: universally understood, and the async bindings run on
 * libuv's threadpool so compression does not block the event loop. Level 6 is
 * chosen deliberately — level 9 typically buys 1–3% more compression for
 * roughly double the CPU, which is a bad trade when the goal is lower latency.
 */
export class GzipCompressor implements Compressor {
  readonly name = 'gzip';
  private readonly level: number;

  constructor(options: GzipCompressorOptions = {}) {
    this.level = options.level ?? 6;
  }

  async compress(data: Buffer): Promise<Buffer> {
    try {
      return await gzipAsync(data, { level: this.level });
    } catch (error) {
      throw new CompressionError('gzip compression failed', { cause: error });
    }
  }

  async decompress(data: Buffer): Promise<Buffer> {
    try {
      return await gunzipAsync(data);
    } catch (error) {
      throw new CompressionError('gzip decompression failed', { cause: error });
    }
  }
}

export interface BrotliCompressorOptions {
  /** 0–11. Defaults to 4: near-gzip speed with better ratios. */
  readonly quality?: number;
}

/**
 * Brotli via zlib.
 *
 * Compresses noticeably better than gzip on JSON, but the default quality of 11
 * is an *archival* setting — it can be an order of magnitude slower than gzip and
 * has no place on a cache write path. Quality 4 is the useful operating point:
 * comparable speed to gzip with a meaningfully better ratio.
 */
export class BrotliCompressor implements Compressor {
  readonly name = 'brotli';
  private readonly params: Record<number, number>;

  constructor(options: BrotliCompressorOptions = {}) {
    this.params = {
      [zlibConstants.BROTLI_PARAM_QUALITY]: options.quality ?? 4,
      [zlibConstants.BROTLI_PARAM_MODE]: zlibConstants.BROTLI_MODE_TEXT,
    };
  }

  async compress(data: Buffer): Promise<Buffer> {
    try {
      return await brotliCompressAsync(data, {
        params: { ...this.params, [zlibConstants.BROTLI_PARAM_SIZE_HINT]: data.byteLength },
      });
    } catch (error) {
      throw new CompressionError('brotli compression failed', { cause: error });
    }
  }

  async decompress(data: Buffer): Promise<Buffer> {
    try {
      return await brotliDecompressAsync(data);
    } catch (error) {
      throw new CompressionError('brotli decompression failed', { cause: error });
    }
  }
}

/** Structural shape of the optional `lz4js` package. */
interface Lz4Module {
  compress(data: Uint8Array): Uint8Array;
  decompress(data: Uint8Array): Uint8Array;
}

let lz4Promise: Promise<Lz4Module> | undefined;

async function loadLz4(): Promise<Lz4Module> {
  lz4Promise ??= import('lz4js')
    .then((mod) => (mod as { default?: Lz4Module }).default ?? mod)
    .catch((error: unknown) => {
      lz4Promise = undefined;
      throw new ConfigurationError(
        'LZ4 compression requires the optional peer dependency "lz4js". ' +
          'Install it with: npm install lz4js',
        { cause: error },
      );
    });
  return lz4Promise;
}

/**
 * LZ4.
 *
 * The right choice when the bottleneck is CPU rather than bandwidth: roughly an
 * order of magnitude faster than gzip in both directions, at a weaker ratio.
 * For a cache serving thousands of reads per second on a same-VPC Redis, that
 * trade is usually correct — you are not bandwidth-constrained, you are
 * latency-constrained.
 *
 * Note that `lz4js` is pure JavaScript and therefore synchronous: unlike gzip
 * and brotli it runs on the event loop. That is acceptable precisely because it
 * is fast, but do not point it at multi-megabyte values.
 */
export class Lz4Compressor implements Compressor {
  readonly name = 'lz4';
  private loaded: Lz4Module | undefined;

  async compress(data: Buffer): Promise<Buffer> {
    const lz4 = this.loaded ?? (this.loaded = await loadLz4());
    try {
      return Buffer.from(lz4.compress(data));
    } catch (error) {
      throw new CompressionError('lz4 compression failed', { cause: error });
    }
  }

  async decompress(data: Buffer): Promise<Buffer> {
    const lz4 = this.loaded ?? (this.loaded = await loadLz4());
    try {
      return Buffer.from(lz4.decompress(data));
    } catch (error) {
      throw new CompressionError('lz4 decompression failed', { cause: error });
    }
  }
}

/**
 * Name-keyed registry of compressors, resolved from the stored payload header.
 * Same rolling-deploy rationale as {@link SerializerRegistry}: a process must be
 * able to read what a differently-configured process wrote.
 */
export class CompressorRegistry implements CodecRegistry<Compressor> {
  private readonly registry = new Map<string, Compressor>();

  constructor(compressors: readonly Compressor[] = []) {
    this.register(noopCompressor);
    for (const compressor of compressors) this.register(compressor);
  }

  register(compressor: Compressor): void {
    if (!compressor.name) throw new ConfigurationError('Compressor must declare a name');
    if (compressor.name.length > 32) {
      throw new ConfigurationError(
        `Compressor name "${compressor.name}" exceeds 32 characters (header limit)`,
      );
    }
    this.registry.set(compressor.name, compressor);
  }

  get(name: string): Compressor | undefined {
    return this.registry.get(name);
  }

  resolve(name: string): Compressor {
    const compressor = this.registry.get(name);
    if (!compressor) {
      throw new ConfigurationError(
        `No compressor registered for "${name}". Known: [${this.names.join(', ')}]. ` +
          'Register it via compression.additional so previously written entries remain readable.',
      );
    }
    return compressor;
  }

  get names(): readonly string[] {
    return [...this.registry.keys()];
  }
}

/** Maps a built-in algorithm name to an instance. */
export function createBuiltinCompressor(algorithm: string): Compressor {
  switch (algorithm) {
    case 'none':
      return noopCompressor;
    case 'gzip':
      return new GzipCompressor();
    case 'brotli':
      return new BrotliCompressor();
    case 'lz4':
      return new Lz4Compressor();
    default:
      throw new ConfigurationError(
        `Unknown compression algorithm "${algorithm}". Built-ins: none, gzip, brotli, lz4.`,
      );
  }
}
