import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import test from 'node:test';
import { gzipSync } from 'node:zlib';
import { DagDirectorySource } from '../dist/index.js';
import { getDagSourceDescriptor, getDagTaskSourceDescriptor, readDagBundleArchiveFiles, registerDagSourceDescriptor }
  from '../dist/dag-directory.js';

const entry = new URL('../dist/index.js', import.meta.url).href;
const sourceText = (id) => `import { DAG, task } from ${JSON.stringify(entry)};
  export const dag = new DAG({ dagId: ${JSON.stringify(id)}, tasks: [task('work', () => 'done')] });`;

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const item of await readdir(directory, { withFileTypes: true })) {
    if (item.isDirectory()) await makeWritable(join(directory, item.name));
  }
}

test('DAG discovery applies nested ignore rules and restores cached bundles', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-discovery-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const key = 'AIRFLOW__CORE__DAG_IGNORE_FILE_SYNTAX';
  const previous = process.env[key];
  process.env[key] = 'glob';
  try {
    for (const path of [root, join(root, 'nested'), join(root, 'hidden'), join(root, 'node_modules'), join(root, 'excluded')]) {
      await mkdir(path, { recursive: true });
    }
    await writeFile(join(root, '.airflowignore'), '# ignored files\nignored_*.mjs\n!ignored_keep.mjs\nhidden/\n\\#literal.mjs\n\\!literal.mjs\nnested/*.skip.mjs\n');
    await writeFile(join(root, 'nested', '.airflowignore'), '!special.skip.mjs\n');
    const files = ['visible.mjs', 'ignored_drop.mjs', 'ignored_keep.mjs', '#literal.mjs', '!literal.mjs',
      'nested/other.skip.mjs', 'nested/special.skip.mjs', 'hidden/hidden.mjs', 'node_modules/module.mjs', 'excluded/excluded.mjs'];
    for (const file of files) await writeFile(join(root, file), sourceText(file.replace(/\W/gu, '_')));
    await writeFile(join(root, '.env'), 'EXAMPLE=value');
    const source = new DagDirectorySource({ rootDir: root, bundleCacheDir: cache, excludePaths: ['excluded'] });
    const snapshot = await source.load();
    assert.deepEqual(snapshot.filePaths.map((path) => path.slice(root.length + 1)).sort(),
      ['ignored_keep.mjs', 'nested/special.skip.mjs', 'visible.mjs']);
    assert.deepEqual(snapshot.importErrors, []);
    assert.equal(await source.load(), snapshot);
    const archived = await readDagBundleArchiveFiles(snapshot.bundle);
    assert.ok(archived.some((file) => file.relativeFileloc === 'visible.mjs'));
    assert.ok(archived.every((file) => !file.relativeFileloc.startsWith('node_modules/') && file.relativeFileloc !== '.env'));
    const visible = snapshot.dags.find((item) => basename(item.sourceFile) === 'visible.mjs').dag;
    assert.equal(getDagSourceDescriptor(visible).bundleVersion, snapshot.bundle.bundleVersion);
    assert.equal(getDagTaskSourceDescriptor(visible.tasks[0]).dagId, visible.dagId);
    assert.throws(() => registerDagSourceDescriptor(visible, { dagId: 'other' }), /must match/);
    source.requestFileReparse('visible.mjs');
    const reparsed = await source.load();
    assert.notEqual(reparsed.dags.find((item) => basename(item.sourceFile) === 'visible.mjs').dag, visible);
    assert.equal((await source.loadVersion(snapshot.bundle)).dags.length, 3);
    const materialized = await source.materializeVersion(snapshot.bundle);
    const cachedFile = join(materialized, 'visible.mjs');
    await chmod(cachedFile, 0o644);
    await writeFile(cachedFile, 'corrupted cache');
    await assert.rejects(source.loadMaterializedVersion(source.bundleName, snapshot.bundle.bundleVersion), /hash check/);
    assert.equal(await source.materializeVersion(snapshot.bundle), materialized);
    assert.equal((await source.loadMaterializedVersion(source.bundleName, snapshot.bundle.bundleVersion)).dags.length, 3);
    assert.throws(() => source.requestFileReparse('../outside'), /bundle-relative/);
    await assert.rejects(source.materializeVersion({ ...snapshot.bundle, bundleName: 'other' }), /does not match/);
    await assert.rejects(source.loadMaterializedVersion('other', snapshot.bundle.bundleVersion), /invalid/);
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('regexp ignore rules and typed DAG modules are loaded', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-regexp-'));
  const root = join(directory, 'dags');
  const key = 'AIRFLOW__CORE__DAG_IGNORE_FILE_SYNTAX';
  const previous = process.env[key];
  process.env[key] = 'regexp';
  try {
    await mkdir(root);
    await writeFile(join(root, '.airflowignore'), '# regexp\n^omit_\n');
    await writeFile(join(root, 'omit_file.mjs'), sourceText('omitted'));
    await writeFile(join(root, 'typed.mts'), sourceText('typed').replace('export const dag', 'export const dag: DAG'));
    const common = `// airflow DAG\nconst { DAG, task } = require(${JSON.stringify(new URL('../dist/index.js', import.meta.url).pathname)});\n` +
      `const value: number = 2; module.exports = { dag: new DAG({ dagId: 'common', tasks: [task('work', () => value)] }) };`;
    await writeFile(join(root, 'common.cts'), common);
    await writeFile(join(root, 'direct.cjs'), `// airflow DAG\nconst { DAG, task } = require(${JSON.stringify(new URL('../dist/index.js', import.meta.url).pathname)});\n` +
      `module.exports = new DAG({ dagId: 'direct', tasks: [task('work', () => 1)] });`);
    const source = new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') });
    const snapshot = await source.load();
    assert.deepEqual(snapshot.importErrors, []);
    assert.deepEqual(snapshot.dags.map((item) => item.dag.dagId).sort(), ['common', 'direct', 'typed']);
    await writeFile(join(root, 'common.cts'), common.replace("dagId: 'common'", "dagId: 'updated'"));
    assert.deepEqual((await source.load()).dags.map((item) => item.dag.dagId).sort(), ['direct', 'typed', 'updated']);
    await writeFile(join(root, '.airflowignore'), '[\n');
    await assert.rejects(source.load(), /Invalid regexp in .airflowignore/);
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('bundle archive inspection reports malformed and mismatched snapshots', async () => {
  const bundle = { bundleName: 'test', bundleVersion: '0'.repeat(64), archive: '' };
  const archive = (value) => gzipSync(JSON.stringify(value)).toString('base64');
  await assert.rejects(readDagBundleArchiveFiles({ ...bundle, bundleVersion: 'invalid' }), /malformed/);
  await assert.rejects(readDagBundleArchiveFiles(bundle), /archive is invalid/);
  await assert.rejects(readDagBundleArchiveFiles({ ...bundle, archive: archive({}) }), /file list/);
  await assert.rejects(readDagBundleArchiveFiles({ ...bundle, archive: archive([{}]) }), /invalid file record/);
  await assert.rejects(readDagBundleArchiveFiles({ ...bundle, archive: archive([{ path: 'dag.mjs', contents: '?' }]) }), /canonical/);
  await assert.rejects(readDagBundleArchiveFiles({ ...bundle, archive: archive([]) }), /content hash/);
});

test('empty ignore patterns and directory rules leave matching files visible', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-ignore-'));
  const root = join(directory, 'dags');
  const key = 'AIRFLOW__CORE__DAG_IGNORE_FILE_SYNTAX';
  const previous = process.env[key];
  process.env[key] = 'glob';
  try {
    await mkdir(join(root, 'blocked.mjs.dir'), { recursive: true });
    await writeFile(join(root, '.airflowignore'), '!\n/\n///\nblocked.mjs/\nblocked.mjs.dir/\n');
    await writeFile(join(root, 'blocked.mjs'), sourceText('visible'));
    await writeFile(join(root, 'blocked.mjs.dir', 'hidden.mjs'), sourceText('hidden'));
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }).load();
    assert.deepEqual(snapshot.importErrors, []);
    assert.deepEqual(snapshot.dags.map((item) => item.dag.dagId), ['visible']);
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
