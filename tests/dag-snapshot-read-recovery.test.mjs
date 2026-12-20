import assert from 'node:assert/strict';
import { chmod, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DagDirectorySource } from '../dist/index.js';

test('a snapshot keeps its last parsed DAG while a source file is temporarily unreadable', {
  skip: process.platform === 'win32' || process.getuid?.() === 0,
  timeout: 60_000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-snapshot-read-'));
  const file = join(directory, 'dag.mjs');
  const entry = new URL('../dist/index.js', import.meta.url).href;
  const errors = [];
  try {
    await writeFile(file, `import { DAG, task } from ${JSON.stringify(entry)};
      export const dag = new DAG({ dagId: 'snapshot', tasks: [task('work', () => 1)] });`);
    const source = new DagDirectorySource({ rootDir: directory, bundleCacheDir: join(directory, '.cache'),
      onError: (error) => errors.push(error) }, true);
    const original = await source.load();
    assert.equal(original.dags.length, 1);
    await chmod(file, 0);
    const failed = await source.load();
    assert.equal(failed.dags[0].dag, original.dags[0].dag);
    assert.equal(failed.importErrors.length, 1);
    assert.equal((await source.load()).importErrors.length, 1);
    assert.equal(errors.length, 1);
    await chmod(file, 0o644);
    const recovered = await source.load();
    assert.equal(recovered.importErrors.length, 0);
    assert.equal(recovered.dags[0].dag.dagId, 'snapshot');
  } finally {
    try { await chmod(file, 0o644); } finally { await rm(directory, { recursive: true, force: true }); }
  }
});

test('removed files clear import errors even when they never parsed', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-snapshot-errors-'));
  const file = join(directory, 'broken.mjs');
  const errors = [];
  try {
    const contents = '// airflow\nexport const dag = new DAG({';
    await writeFile(file, contents);
    const source = new DagDirectorySource({ rootDir: directory, onError: (error) => errors.push(error) }, true);
    const failed = await source.load();
    assert.equal(failed.importErrors.length, 1);
    assert.equal(errors.length, 1);
    await rm(file);
    assert.equal((await source.load()).importErrors.length, 0);
    await writeFile(file, contents);
    assert.equal((await source.load()).importErrors.length, 1);
    assert.equal(errors.length, 2);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
