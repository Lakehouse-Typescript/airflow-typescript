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

test('discovery reports duplicate DAGs and applies runtime variation policy on reparse', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-discovery-warnings-'));
  const root = join(directory, 'dags');
  const key = 'AIRFLOW__DAG_PROCESSOR__DAG_VERSION_INFLATION_CHECK_LEVEL';
  const previous = process.env[key];
  const errors = [];
  const entry = new URL('../dist/index.js', import.meta.url).href;
  const sourceText = (id, description) => `// airflow DAG
    import { DAG, task } from ${JSON.stringify(entry)};
    export const dag = new DAG({ dagId: ${id}, description: ${JSON.stringify(description)}, tasks: [task('work', () => 1)] });`;
  try {
    await mkdir(root);
    for (const name of ['a', 'b', 'c']) await writeFile(join(root, `${name}.mjs`), sourceText("'shared'", name));
    await writeFile(join(root, 'varying.mjs'), sourceText("'varying_' + Math.random()", 'varying'));
    const source = new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache'),
      onError: (error) => errors.push(error) });
    process.env[key] = 'warning';
    let snapshot = await source.load();
    assert.equal(snapshot.dags.find(({ dag }) => dag.dagId === 'shared').dag.description, 'c');
    const duplicate = snapshot.warnings.find((warning) => warning.warningType === 'duplicate dag id');
    assert.match(duplicate.message, /"c\.mjs"/);
    assert.match(duplicate.message, /"a\.mjs", "b\.mjs"/);
    assert.ok(snapshot.warnings.some((warning) => warning.warningType === 'runtime varying value'));

    process.env[key] = 'error';
    source.requestFileReparse('a.mjs');
    source.requestFileReparse('varying.mjs');
    snapshot = await source.load();
    assert.equal(snapshot.dags.find(({ dag }) => dag.dagId === 'shared').dag.description, 'c');
    assert.equal(snapshot.dags.filter(({ dag }) => dag.dagId.startsWith('varying_')).length, 0);
    assert.equal(snapshot.importErrors.length, 1);
    assert.match(snapshot.importErrors[0].message, /Math\.random/);
    assert.equal(errors.length, 1);

    process.env[key] = 'off';
    source.requestFileReparse('varying.mjs');
    snapshot = await source.load();
    assert.equal(snapshot.importErrors.length, 0);
    assert.equal(snapshot.dags.filter(({ dag }) => dag.dagId.startsWith('varying_')).length, 1);
    assert.equal(snapshot.warnings.filter((warning) => warning.warningType === 'runtime varying value').length, 0);
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
