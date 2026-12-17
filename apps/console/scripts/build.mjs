import { mkdir, copyFile, readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
const base = resolve(import.meta.dirname, '..');
await mkdir(resolve(base, 'dist'), { recursive: true });
for (const name of ['index.html', 'app.js', 'explorer.js', 'styles.css']) {
  const contents = await readFile(resolve(base, 'public', name));
  if (!contents.length) throw new Error(`Empty console asset: ${name}`);
  await copyFile(resolve(base, 'public', name), resolve(base, 'dist', name));
}
console.log('Console assets built.');
