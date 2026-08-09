import { ConfigurationError } from '../errors/index.js';
import type { CodecRegistry, Serializer } from '../types/interfaces.js';

/**
 * Name-keyed registry of serializers.
 *
 * Stored payloads record the *name* of the serializer that produced them, and
 * reads resolve through this registry. That is what makes a serializer migration
 * survivable: deploy a version that registers both `json` and `msgpack` for
 * reading while still writing `json`, then flip the write serializer in a second
 * deploy. At no point is there a window where a running process cannot decode
 * what another process wrote.
 *
 * The alternative — a numeric id baked into the header — is smaller on the wire
 * but forces every deployment in the fleet to agree on the id mapping at the
 * same instant, which is precisely what a rolling deploy cannot provide.
 */
export class SerializerRegistry implements CodecRegistry<Serializer> {
  private readonly registry = new Map<string, Serializer>();

  constructor(serializers: readonly Serializer[] = []) {
    for (const serializer of serializers) this.register(serializer);
  }

  register(serializer: Serializer): void {
    if (!serializer.name) throw new ConfigurationError('Serializer must declare a name');
    if (serializer.name.length > 32) {
      // The name is length-prefixed with a single byte in the payload header.
      throw new ConfigurationError(
        `Serializer name "${serializer.name}" exceeds 32 characters (header limit)`,
      );
    }
    this.registry.set(serializer.name, serializer);
  }

  get(name: string): Serializer | undefined {
    return this.registry.get(name);
  }

  /** @throws {ConfigurationError} when the payload was written by an unknown codec. */
  resolve(name: string): Serializer {
    const serializer = this.registry.get(name);
    if (!serializer) {
      throw new ConfigurationError(
        `No serializer registered for "${name}". Known: [${this.names.join(', ')}]. ` +
          'Register it via serialization.additional so previously written entries remain readable.',
      );
    }
    return serializer;
  }

  get names(): readonly string[] {
    return [...this.registry.keys()];
  }
}
