import { SerializationError } from '../errors/index.js';
import type { Serializer } from '../types/interfaces.js';

/**
 * Marker used to tag values that JSON cannot represent natively.
 * The `$` prefix makes an accidental collision with real application data
 * vanishingly unlikely while staying readable when you `GET` a key by hand.
 */
const TYPE_KEY = '$t';
const VALUE_KEY = '$v';

type TaggedValue = { [TYPE_KEY]: string; [VALUE_KEY]: unknown };

export interface JsonSerializerOptions {
  /**
   * Emit plain JSON with no type tags.
   *
   * Use when other services — possibly in other languages — read the same keys.
   * The cost is fidelity: `Date` comes back as a string, `Map`/`Set` as `{}`,
   * and `undefined` properties disappear.
   */
  readonly plain?: boolean;
  /** Registered name. Override only when wrapping this with custom behaviour. */
  readonly name?: string;
}

/**
 * JSON serializer with lossless round-tripping of common JS types.
 *
 * Plain `JSON.stringify` silently degrades a cached object: `new Date()` returns
 * as a string, `Map` as `{}`, `BigInt` throws. Since a cache is supposed to be
 * *transparent* — `wrap()` must return the same shape whether it hit or missed —
 * silent degradation is a correctness bug, not a limitation. Values that JSON
 * cannot express are therefore tagged and restored.
 *
 * Handled: `Date`, `Map`, `Set`, `BigInt`, `RegExp`, `URL`, `Buffer`/`Uint8Array`,
 * `Infinity`/`-Infinity`/`NaN`, and top-level `undefined`.
 */
export class JsonSerializer implements Serializer {
  readonly name: string;
  private readonly plain: boolean;

  constructor(options: JsonSerializerOptions = {}) {
    this.name = options.name ?? 'json';
    this.plain = options.plain ?? false;
  }

  serialize<T>(value: T): Buffer {
    try {
      const json = this.plain
        ? JSON.stringify(value)
        : JSON.stringify(value, this.createReplacer());

      // `JSON.stringify(undefined)` is `undefined`, not a string. Encode it as
      // JSON `null` and let the envelope's own presence flag distinguish
      // "cached undefined" from "not cached".
      return Buffer.from(json ?? 'null', 'utf8');
    } catch (error) {
      throw new SerializationError('Failed to JSON-serialize value', { cause: error });
    }
  }

  deserialize<T>(data: Buffer): T {
    try {
      const text = data.toString('utf8');
      return this.plain
        ? (JSON.parse(text) as T)
        : (JSON.parse(text, (_key, raw: unknown) => this.revive(raw)) as T);
    } catch (error) {
      throw new SerializationError('Failed to JSON-deserialize value', {
        cause: error,
        context: { bytes: data.byteLength },
      });
    }
  }

  /**
   * Builds the `JSON.stringify` replacer.
   *
   * `JSON.stringify` calls `toJSON()` *before* handing a value to the replacer.
   * `Date`, `URL` and `Buffer` all define `toJSON`, so by the time they reach a
   * naive replacer they have already collapsed into a string or a plain object —
   * and an ISO string is indistinguishable from a user-supplied string that
   * happens to look like a date. Sniffing shapes to undo that would revive a
   * genuine string field into a `Date`: silent type corruption.
   *
   * The replacer's `this` is the *holder* object, so `this[key]` is the original,
   * pre-`toJSON` value. Reading from the holder makes every check exact rather
   * than heuristic. It requires a `function` expression — an arrow would capture
   * the wrong `this`.
   */
  private createReplacer(): (this: unknown, key: string, value: unknown) => unknown {
    const replace = this.replace.bind(this);
    return function (this: unknown, key: string, value: unknown): unknown {
      const holder = this as Record<string, unknown> | null | undefined;
      const original = holder == null ? value : holder[key];
      return replace(original === undefined ? value : original);
    };
  }

  private replace(value: unknown): unknown {
    if (value instanceof Date) return tag('Date', value.toISOString());
    if (typeof value === 'bigint') return tag('BigInt', value.toString());
    if (value instanceof Map) return tag('Map', [...value.entries()]);
    if (value instanceof Set) return tag('Set', [...value.values()]);
    if (value instanceof RegExp) return tag('RegExp', [value.source, value.flags]);
    if (value instanceof URL) return tag('URL', value.href);
    if (value instanceof Error) {
      return tag('Error', { name: value.name, message: value.message, stack: value.stack });
    }
    if (Buffer.isBuffer(value)) return tag('Buffer', value.toString('base64'));
    if (value instanceof Uint8Array) return tag('Buffer', Buffer.from(value).toString('base64'));
    if (typeof value === 'number' && !Number.isFinite(value)) {
      return tag('Number', Number.isNaN(value) ? 'NaN' : value > 0 ? 'Infinity' : '-Infinity');
    }
    return value;
  }

  private revive(value: unknown): unknown {
    if (!isTagged(value)) return value;
    const payload = value[VALUE_KEY];

    switch (value[TYPE_KEY]) {
      case 'Date':
        return new Date(payload as string);
      case 'BigInt':
        return BigInt(payload as string);
      case 'Map':
        return new Map(payload as Array<[unknown, unknown]>);
      case 'Set':
        return new Set(payload as unknown[]);
      case 'RegExp': {
        const [source, flags] = payload as [string, string];
        return new RegExp(source, flags);
      }
      case 'URL':
        return new URL(payload as string);
      case 'Buffer':
        return Buffer.from(payload as string, 'base64');
      case 'Error': {
        const shape = payload as { name: string; message: string; stack?: string };
        const error = new Error(shape.message);
        error.name = shape.name;
        if (shape.stack !== undefined) error.stack = shape.stack;
        return error;
      }
      case 'Number': {
        if (payload === 'NaN') return Number.NaN;
        return payload === 'Infinity' ? Number.POSITIVE_INFINITY : Number.NEGATIVE_INFINITY;
      }
      default:
        return value;
    }
  }
}

function tag(type: string, value: unknown): TaggedValue {
  return { [TYPE_KEY]: type, [VALUE_KEY]: value };
}

function isTagged(value: unknown): value is TaggedValue {
  return (
    typeof value === 'object' &&
    value !== null &&
    TYPE_KEY in value &&
    VALUE_KEY in value &&
    typeof (value as TaggedValue)[TYPE_KEY] === 'string'
  );
}

/** Ready-to-use default instance. */
export const jsonSerializer = new JsonSerializer();
