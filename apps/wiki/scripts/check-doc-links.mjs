import fs from 'node:fs';
import path from 'node:path';

const root = 'content/docs';
const files = [];
function walk(directory) {
  for (const entry of fs.readdirSync(directory, {withFileTypes: true})) {
    const file = path.join(directory, entry.name);
    if (entry.isDirectory()) walk(file);
    else if (file.endsWith('.mdx')) files.push(file);
  }
}
walk(root);
const routes = new Set(files.map(file => {
  const route = `/${file.slice(root.length + 1).replaceAll('\\', '/').replace(/^\(docs\)\//, '').replace(/\.mdx$/, '')}`;
  return route.endsWith('/index') ? route.slice(0, -6) || '/' : route;
}));
routes.add('/');
routes.add('/api-reference');
routes.add('/recipes');
const errors = [];
for (const file of files) {
  const content = fs.readFileSync(file, 'utf8');
  for (const match of content.matchAll(/\]\((\/[^)#?]+)(?:#[^)]+)?\)/g)) {
    if (!routes.has(match[1]) && match[1] !== '/openapi.json') errors.push(`${file}: unresolved ${match[1]}`);
  }
}
if (errors.length) {
  console.error(errors.join('\n'));
  process.exitCode = 1;
} else {
  console.log(`Internal Wiki route links resolve across ${files.length} MDX files.`);
}
