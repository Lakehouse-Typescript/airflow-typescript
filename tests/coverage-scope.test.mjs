import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

test('coverage excludes only modules that emit no runtime code', async () => {
  const config = JSON.parse(await readFile(new URL('../.c8rc.json', import.meta.url), 'utf8'));
  const excludedModules = config.exclude.filter((path) => path.startsWith('dist/'));
  for (const path of excludedModules) {
    const source = await readFile(new URL('../' + path, import.meta.url), 'utf8');
    assert.equal(source.replace(/^\/\/# sourceMappingURL=.*$/gm, '').trim(), 'export {};', path);
  }
});
