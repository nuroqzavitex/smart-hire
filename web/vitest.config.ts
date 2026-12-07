import { defineConfig, mergeConfig } from 'vitest/config'
import viteConfig from './vite.config'

export default mergeConfig(
  viteConfig,
  defineConfig({
    test: {
      environment: 'jsdom',
      globals: true,
      setupFiles: ['./src/test/setup.ts'],
      include: ['src/**/*.test.{ts,tsx}'],
      exclude: ['e2e/**', 'node_modules/**'],
      coverage: {
        provider: 'v8',
        include: ['src/**'],
        exclude: ['src/api/schema.d.ts', 'src/main.tsx', 'src/test/**', 'src/**/*.test.{ts,tsx}', 'e2e/**'],
        reporter: ['text', 'lcov'],
        thresholds: { lines: 60, statements: 60 },
      },
    },
  }),
)
