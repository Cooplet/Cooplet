import { defineConfig } from 'tsdown';

export default defineConfig({
  entry: ['src/index.ts'],
  format: ['esm'],
  outExtensions: () => ({ js: '.mjs', dts: '.d.ts' }),
  dts: { isolatedDeclarations: true },
  clean: true,
  deps: {
    neverBundle: [/^[^./]/],
  },
});
