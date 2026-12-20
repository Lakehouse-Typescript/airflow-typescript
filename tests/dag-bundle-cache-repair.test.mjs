import assert from 'node:assert/strict';
import fsPromises from 'node:fs/promises';
import { chmod, mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { DagDirectorySource } from '../dist/index.js';
import { readDagBundleArchiveFiles } from '../dist/dag-directory.js';

async function makeWritable(path) {
  await chmod(path, 0o755);
  for (const entry of await readdir(path, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(path, entry.name));
  }
}

test('bundle materialization replaces a stale file and shares concurrent cache fills', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cache-repair-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const entry = new URL('../dist/index.js', import.meta.url).href;
  const sourceText = `import { DAG, task } from ${JSON.stringify(entry)};
    export const dag = new DAG({ dagId: 'cache_repair', tasks: [task('work', () => 1)] });`;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), sourceText);
    assert.throws(() => new DagDirectorySource({ rootDir: ' ' }), /must not be empty/);
    assert.throws(() => new DagDirectorySource({ rootDir: root, bundleName: '' }), /bundle name/);
    assert.throws(() => new DagDirectorySource({ rootDir: root, bundleCacheDir: directory }), /must not contain/);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleName: 'fixture',
      bundleCacheDir: join(directory, 'original') }).load();
    assert.equal(snapshot.dags.length, 1);
    const blockedCache = join(directory, 'blocked-cache');
    await writeFile(blockedCache, 'A file cannot hold bundle versions.');
    const blocked = new DagDirectorySource({ rootDir: root, bundleName: 'fixture', bundleCacheDir: blockedCache });
    await assert.rejects(blocked.materializeVersion(snapshot.bundle), { code: 'ENOTDIR' });
    const source = new DagDirectorySource({ rootDir: root, bundleName: 'fixture', bundleCacheDir: cache });
    const target = join(cache, 'fixture', snapshot.bundle.bundleVersion);
    await mkdir(dirname(target), { recursive: true });
    await writeFile(target, 'stale cache entry');
    assert.equal(await source.materializeVersion(snapshot.bundle), target);
    assert.equal(await readFile(join(target, 'dag.mjs'), 'utf8'), sourceText);
    await makeWritable(target);
    await rm(target, { recursive: true });
    const results = await Promise.all([source.materializeVersion(snapshot.bundle), source.materializeVersion(snapshot.bundle)]);
    assert.deepEqual(results, [target, target]);
    assert.deepEqual(await readdir(dirname(target)), [snapshot.bundle.bundleVersion]);
    assert.equal((await source.loadMaterializedVersion('fixture', snapshot.bundle.bundleVersion)).dags[0].dag.dagId, 'cache_repair');
  } finally { await makeWritable(directory); await rm(directory, { recursive: true, force: true }); }
});

test('failed cache publication removes its staging directory and can be retried', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cache-publication-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const rename = fsPromises.rename;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const dag = new DAG({ dagId: 'publication', tasks: [task('work', () => 1)] });
    `);
    const source = new DagDirectorySource({ rootDir: root, bundleName: 'fixture', bundleCacheDir: cache });
    const snapshot = await source.load();
    assert.deepEqual(snapshot.importErrors, []);
    const target = join(cache, 'fixture', snapshot.bundle.bundleVersion);
    await makeWritable(target);
    await rm(target, { recursive: true });
    const failure = Object.assign(new Error('Cache publication failed'), { code: 'EIO' });
    fsPromises.rename = async () => { throw failure; };
    syncBuiltinESMExports();
    await assert.rejects(source.materializeVersion(snapshot.bundle), (error) => error === failure);
    assert.deepEqual(await readdir(dirname(target)), []);
    fsPromises.rename = rename;
    syncBuiltinESMExports();
    assert.equal(await source.materializeVersion(snapshot.bundle), target);
    assert.equal((await source.loadMaterializedVersion('fixture', snapshot.bundle.bundleVersion)).dags[0].dag.dagId,
      'publication');
  } finally {
    fsPromises.rename = rename;
    syncBuiltinESMExports();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('bundle readers detect changed snapshots and materialization repairs the cache', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cache-integrity-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const entry = new URL('../dist/index.js', import.meta.url).href;
  const contents = `import { DAG, task } from ${JSON.stringify(entry)};
    export const dag = new DAG({ dagId: 'integrity', tasks: [task('work', () => 1)] });`;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), contents);
    const source = new DagDirectorySource({ rootDir: root, bundleName: 'fixture', bundleCacheDir: cache });
    const { bundle } = await source.load();
    const changed = { ...bundle, bundleVersion: '0'.repeat(64) };
    await assert.rejects(source.materializeVersion(changed), /content hash check/);
    await assert.rejects(readDagBundleArchiveFiles(changed), /content hash check/);
    assert.deepEqual(await readDagBundleArchiveFiles(bundle), [{ relativeFileloc: 'dag.mjs', content: contents }]);
    await assert.rejects(source.loadMaterializedVersion('other', bundle.bundleVersion), /name or version/);
    const target = await source.materializeVersion(bundle);
    const file = join(target, 'dag.mjs');
    await chmod(target, 0o755);
    await chmod(file, 0o644);
    await writeFile(file, 'An incomplete cached copy.');
    await assert.rejects(source.loadMaterializedVersion('fixture', bundle.bundleVersion), /content hash check/);
    assert.equal(await source.materializeVersion(bundle), target);
    assert.equal(await readFile(file, 'utf8'), contents);
    assert.equal((await source.loadMaterializedVersion('fixture', bundle.bundleVersion)).dags[0].dag.dagId, 'integrity');
  } finally {
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
