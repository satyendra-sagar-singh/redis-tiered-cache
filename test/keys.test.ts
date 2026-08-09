import { describe, expect, it } from 'vitest';
import { ConfigurationError } from '../src/errors/index.js';
import { KeyBuilder } from '../src/utils/keys.js';

describe('KeyBuilder', () => {
  it('passes keys through untouched with no namespace or version', () => {
    const keys = new KeyBuilder();
    expect(keys.build('user:1')).toBe('user:1');
  });

  it('prefixes with the namespace', () => {
    const keys = new KeyBuilder({ namespace: 'tenant-a' });
    expect(keys.build('user:1')).toBe('tenant-a:user:1');
  });

  it('prefixes with the version', () => {
    const keys = new KeyBuilder({ version: 'v2' });
    expect(keys.build('user:1')).toBe('v2:user:1');
  });

  it('orders namespace before version', () => {
    const keys = new KeyBuilder({ namespace: 'tenant-a', version: 'v2' });
    expect(keys.build('user:1')).toBe('tenant-a:v2:user:1');
  });

  it('honours a custom separator', () => {
    const keys = new KeyBuilder({ namespace: 'app', separator: '|' });
    expect(keys.build('user:1')).toBe('app|user:1');
  });

  it('round-trips through strip', () => {
    const keys = new KeyBuilder({ namespace: 'tenant-a', version: 'v2' });
    expect(keys.strip(keys.build('user:1'))).toBe('user:1');
  });

  it('treats empty namespace and version as absent', () => {
    const keys = new KeyBuilder({ namespace: '', version: '' });
    expect(keys.build('user:1')).toBe('user:1');
  });

  it('rejects empty keys and tags', () => {
    const keys = new KeyBuilder();
    expect(() => keys.build('')).toThrow(ConfigurationError);
    expect(() => keys.tagKey('')).toThrow(ConfigurationError);
    expect(() => new KeyBuilder({ separator: '' })).toThrow(ConfigurationError);
  });

  it('namespaces internal keys under reserved prefixes', () => {
    const keys = new KeyBuilder({ namespace: 'app' });

    expect(keys.tagKey('users')).toBe('app:__tag:users');
    expect(keys.lockKey('app:user:1')).toBe('app:__lock:app:user:1');
    expect(keys.isReserved(keys.tagKey('users'))).toBe(true);
    expect(keys.isReserved(keys.lockKey('x'))).toBe(true);
    expect(keys.isReserved(keys.build('user:1'))).toBe(false);
  });

  it('wraps internal key suffixes in hash tags for Redis Cluster', () => {
    const keys = new KeyBuilder({ namespace: 'app', hashTags: true });
    expect(keys.tagKey('users')).toBe('app:__tag:{users}');
    expect(keys.lockKey('app:user:1')).toBe('app:__lock:{app:user:1}');
  });

  it('produces a scan pattern scoped to its own partition', () => {
    expect(new KeyBuilder({ namespace: 'app', version: 'v1' }).scanPattern()).toBe('app:v1:*');
    expect(new KeyBuilder().scanPattern()).toBe('*');
  });

  it('derives a builder with overrides while keeping the rest', () => {
    const parent = new KeyBuilder({ namespace: 'app', version: 'v1', separator: '|' });
    const child = parent.withOverrides({ namespace: 'other' });

    expect(child.build('k')).toBe('other|v1|k');
  });
});
