import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { normalizeCoverage } from '../scripts/normalize-coverage.mjs';

test('coverage normalization keeps compiled entries and removes incompatible copies', async () => {
  const root = await mkdtemp(join(tmpdir(), 'airflow-report-'));
  try {
    await mkdir(join(root, 'dist'));
    await mkdir(join(root, 'raw'));
    const compiled = pathToFileURL(join(root, 'dist', 'compiled.js')).href;
    const transformed = pathToFileURL(join(root, 'dist', 'transformed.js')).href;
    const provider = pathToFileURL(join(root, 'providers', 'example', 'dist', 'index.js')).href;
    const outside = pathToFileURL(join(root, 'other.js')).href;
    const source = pathToFileURL(join(root, 'src', 'compiled.ts')).href;
    await writeFile(join(root, 'dist', 'compiled.js.map'), JSON.stringify({ mappings: 'original' }));
    await writeFile(join(root, 'dist', 'transformed.js.map'), JSON.stringify({ mappings: 'original' }));
    const report = { result: [compiled, transformed, transformed, provider, outside].map((url) => ({ url })),
      'source-map-cache': {
        [compiled]: { data: { sources: [source], mappings: 'original' } },
        [transformed]: { data: { sources: [source], mappings: 'transformed' } },
        [provider]: { data: { sources: [provider], mappings: 'generated' } },
        [outside]: { data: { sources: [outside], mappings: 'external' } },
      } };
    const file = join(root, 'raw', 'coverage.json');
    await writeFile(file, JSON.stringify(report));
    assert.equal(await normalizeCoverage(join(root, 'raw'), root), 3);
    const normalized = JSON.parse(await readFile(file, 'utf8'));
    assert.deepEqual(normalized.result.map((entry) => entry.url), [compiled, outside]);
    assert.deepEqual(Object.keys(normalized['source-map-cache']), [compiled, outside]);
    assert.equal(await normalizeCoverage(join(root, 'raw'), root), 0);
  } finally { await rm(root, { recursive: true, force: true }); }
});
