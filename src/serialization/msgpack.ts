import { ConfigurationError, SerializationError } from '../errors/index.js';
import type { Serializer } from '../types/interfaces.js';

/**
 * The subset of `@msgpack/msgpack` we depend on. Declared structurally so this
 * file has no compile-time dependency on the optional package — the build works
 * whether or not it is installed.
 */
interface MsgpackModule {
  encode(value: unknown, options?: { extensionCodec?: unknown }): Uint8Array;
  decode(buffer: Uint8Array, options?: { extensionCodec?: unknown }): unknown;
}

let modulePromise: Promise<MsgpackModule> | undefined;

/**
 * Loads `@msgpack/msgpack` on first use.
 *
 * The import is dynamic and the dependency is an optional peer, so a consumer
 * who never asks for MessagePack never installs it and bundlers never pull it in.
 * The promise is memoised — a cache doing thousands of writes per second must
 * not re-enter the module resolver on every one.
 */
async function loadMsgpack(): Promise<MsgpackModule> {
  modulePromise ??= import('@msgpack/msgpack')
    .then((mod) => mod as unknown as MsgpackModule)
    .catch((error: unknown) => {
      modulePromise = undefined; // allow a retry after the dependency is installed
      throw new ConfigurationError(
        'MessagePack serialization requires the optional peer dependency "@msgpack/msgpack". ' +
          'Install it with: npm install @msgpack/msgpack',
        { cause: error },
      );
    });
  return modulePromise;
}

/**
 * MessagePack serializer.
 *
 * Worth choosing over JSON when payloads carry integers, booleans or binary:
 * those encode in one to five bytes and decode without any string-to-number
 * parsing. The win is not universal — floats are a flat nine bytes and can be
 * *larger* than their decimal text form, and for small string-heavy objects the
 * gap narrows to nothing while JSON keeps the advantage of being readable when
 * you `GET` a key by hand during an incident.
 *
 * `Date` survives natively via the MessagePack timestamp extension. `Map`, `Set`
 * and `BigInt` do not — if you rely on those, stay on {@link JsonSerializer} or
 * register a custom extension codec.
 *
 * Encode/decode are async only until the module has loaded; afterwards they run
 * synchronously against the memoised reference.
 */
export class MsgpackSerializer implements Serializer {
  readonly name: string;
  private loaded: MsgpackModule | undefined;

  constructor(options: { name?: string } = {}) {
    this.name = options.name ?? 'msgpack';
  }

  async serialize<T>(value: T): Promise<Buffer> {
    const msgpack = this.loaded ?? (this.loaded = await loadMsgpack());
    try {
      const encoded = msgpack.encode(value);
      // `encode` may return a view over a larger pooled ArrayBuffer; copying the
      // exact byte range prevents writing unrelated memory into Redis.
      return Buffer.from(encoded.buffer, encoded.byteOffset, encoded.byteLength);
    } catch (error) {
      throw new SerializationError('Failed to MessagePack-encode value', { cause: error });
    }
  }

  async deserialize<T>(data: Buffer): Promise<T> {
    const msgpack = this.loaded ?? (this.loaded = await loadMsgpack());
    try {
      return msgpack.decode(data) as T;
    } catch (error) {
      throw new SerializationError('Failed to MessagePack-decode value', {
        cause: error,
        context: { bytes: data.byteLength },
      });
    }
  }
}

/**
 * Eagerly resolves the MessagePack module and returns a fully synchronous
 * serializer. Use at application startup to move the one-time import cost off
 * the first cache write and to fail fast if the dependency is missing.
 */
export async function createMsgpackSerializer(
  options: { name?: string } = {},
): Promise<Serializer> {
  const msgpack = await loadMsgpack();
  const name = options.name ?? 'msgpack';

  return {
    name,
    serialize<T>(value: T): Buffer {
      try {
        const encoded = msgpack.encode(value);
        return Buffer.from(encoded.buffer, encoded.byteOffset, encoded.byteLength);
      } catch (error) {
        throw new SerializationError('Failed to MessagePack-encode value', { cause: error });
      }
    },
    deserialize<T>(data: Buffer): T {
      try {
        return msgpack.decode(data) as T;
      } catch (error) {
        throw new SerializationError('Failed to MessagePack-decode value', { cause: error });
      }
    },
  };
}
