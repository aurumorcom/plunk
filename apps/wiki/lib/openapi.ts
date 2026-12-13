import {existsSync} from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {createOpenAPI} from 'fumadocs-openapi/server';

const directory = path.dirname(fileURLToPath(import.meta.url));
const generatedSpec = path.resolve(directory, '../openapi.local.json');
const committedSpec = path.resolve(directory, '../openapi.json');

export const openapi = createOpenAPI({
  // The generated local file is preferred for contributors with a live API spec,
  // while CI/production builds remain reproducible from the committed fallback.
  input: [existsSync(generatedSpec) ? generatedSpec : committedSpec],
});
