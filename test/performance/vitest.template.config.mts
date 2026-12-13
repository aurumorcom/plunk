import {defineConfig} from 'vitest/config';

// The renderer and fixtures are local; do not load the database-backed test setup.
export default defineConfig({
  test: {
    environment: 'node',
    include: ['test/performance/template-rendering.perf.test.ts'],
    pool: 'forks',
    execArgv: ['--expose-gc'],
    maxWorkers: 1,
  },
});
