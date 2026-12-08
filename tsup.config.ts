import { defineConfig } from 'tsup';

export default defineConfig({
  entry: {
    index: 'src/index.ts',
    react: 'src/react/index.ts',
    next: 'src/next/index.ts',
    vue: 'src/vue/index.ts',
    angular: 'src/angular/index.ts',
  },
  format: ['esm'],
  dts: true,
  clean: true,
  sourcemap: true,
  target: 'es2022',
  external: ['react', 'next', 'vue', '@angular/core'],
});
