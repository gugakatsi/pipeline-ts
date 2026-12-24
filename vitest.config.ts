// vitest.config.ts
import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    globals: true,
    environment: 'node', // because you're testing Node logic, not browser
    setupFiles: [],
  },
});