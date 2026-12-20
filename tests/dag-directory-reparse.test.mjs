import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DagDirectorySource } from '../dist/index.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('discovery retains the last good DAG through a failed reparse and refreshes safe-mode results', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-reparse-'));
  const root = join(directory, 'dags');
  const keys = ['AIRFLOW__CORE__DAG_DISCOVERY_SAFE_MODE', 'REPARSE_FIXTURE_ENTRY', 'REPARSE_FIXTURE_FAIL'];
  const previous = keys.map((key) => process.env[key]);
  const errors = [];
  try {
    await mkdir(root);
    const file = join(root, 'dag.mjs');
    const contents = `
      if (process.env.REPARSE_FIXTURE_FAIL === '1') throw new Error('dependency unavailable');
      const { DAG, task } = await import(process.env.REPARSE_FIXTURE_ENTRY);
      export const dag = new DAG({ dagId: 'reparse', tasks: [task('work', () => 1)] });
    `;
    await writeFile(file, contents);
    process.env[keys[0]] = 'false';
    process.env[keys[1]] = new URL('../dist/index.js', import.meta.url).href;
    process.env[keys[2]] = '0';
    const source = new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache'),
      onError: (error) => errors.push(error) });
    const first = await source.load();
    assert.equal(first.dags.length, 1);
    process.env[keys[2]] = '1';
    source.requestFileReparse('dag.mjs');
    const failed = await source.load();
    assert.equal(failed.dags[0].dag, first.dags[0].dag);
    assert.match(failed.importErrors[0].message, /dependency unavailable/);
    source.requestFileReparse('dag.mjs');
    assert.equal((await source.load()).importErrors.length, 1);
    assert.equal(errors.length, 1);
    process.env[keys[2]] = '0';
    source.requestFileReparse('dag.mjs');
    const recovered = await source.load();
    assert.equal(recovered.importErrors.length, 0);
    assert.notEqual(recovered.dags[0].dag, first.dags[0].dag);
    process.env[keys[2]] = '1';
    source.requestFileReparse('dag.mjs');
    assert.equal((await source.load()).importErrors.length, 1);
    await rm(file);
    const removed = await source.load();
    assert.deepEqual(removed.dags, []);
    assert.deepEqual(removed.importErrors, []);
    process.env[keys[2]] = '0';
    await writeFile(file, contents);
    const restored = await source.load();
    assert.equal(restored.dags.length, 1);
    assert.notEqual(restored.dags[0].dag, recovered.dags[0].dag);
    process.env[keys[0]] = 'true';
    source.requestFileReparse('dag.mjs');
    assert.equal((await source.load()).dags.length, 0);
    process.env[keys[0]] = 'false';
    source.requestFileReparse('dag.mjs');
    assert.equal((await source.load()).dags.length, 1);

    const fileSource = new DagDirectorySource({ rootDir: file, bundleCacheDir: join(directory, 'other-cache') });
    await assert.rejects(fileSource.load(), /must be a directory/);
  } finally {
    for (const [index, key] of keys.entries()) {
      if (previous[index] === undefined) delete process.env[key]; else process.env[key] = previous[index];
    }
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('loading the same bundle keeps concurrent parsing contexts separate', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-parsing-context-'));
  const root = join(directory, 'dags');
  const entry = new URL('../dist/index.js', import.meta.url).href;
  try {
    await mkdir(root);
    await writeFile(join(root, 'context.mjs'), `// airflow DAG
      import { DAG, task, getParsingContext } from ${JSON.stringify(entry)};
      await Promise.resolve();
      export const dag = new DAG({ dagId: 'context', description: JSON.stringify(getParsingContext()),
        tasks: [task('work', () => 1)] });`);
    const source = new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') });
    const { bundle } = await source.load();
    const contexts = [{ dagId: 'first', taskId: 'one' }, { dagId: 'second', taskId: 'two' }];
    const snapshots = await Promise.all(contexts.map((context) => source.loadVersion(bundle, context)));
    assert.deepEqual(snapshots.map((snapshot) => JSON.parse(snapshot.dags[0].dag.description)), contexts);
  } finally {
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
