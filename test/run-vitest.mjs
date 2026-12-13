import {spawnSync} from 'node:child_process';
import {realpathSync} from 'node:fs';
import {createRequire} from 'node:module';
import {dirname, join} from 'node:path';

const require = createRequire(import.meta.url);
const cli = join(dirname(require.resolve('vitest/package.json')), 'vitest.mjs');
// On Windows, c: and C: can resolve to separate Node ESM cache entries for the
// same Vitest runner. Set the real working directory before loading Vitest.
const result = spawnSync(process.execPath, [realpathSync.native(cli), ...process.argv.slice(2)], {
  cwd: realpathSync.native(process.cwd()),
  stdio: 'inherit',
});

if (result.error) throw result.error;
process.exitCode = result.status ?? 1;
