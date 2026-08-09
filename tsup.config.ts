import { defineConfig } from 'tsup';

export default defineConfig({
  entry: ['src/index.ts'],
  format: ['esm', 'cjs'],
  target: 'node20',
  platform: 'node',
  dts: true,
  splitting: false,
  sourcemap: true,
  clean: true,
  treeshake: true,
  minify: false,
  // Optional integrations are resolved with dynamic import() at runtime. Keeping
  // them external means a consumer that never touches msgpack/lz4 never installs them.
  external: ['ioredis', '@msgpack/msgpack', 'lz4js'],
});
