/**
 * Ambient shim for `lz4js`, which ships no type declarations.
 *
 * Only the two functions this package calls are declared. The real module is an
 * optional peer dependency resolved through a dynamic `import()`, so this
 * declaration exists purely to satisfy the compiler at build time.
 */
declare module 'lz4js' {
  export function compress(data: Uint8Array): Uint8Array;
  export function decompress(data: Uint8Array): Uint8Array;
}
