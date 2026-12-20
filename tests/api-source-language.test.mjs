import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, DagDirectorySource, task } from '../dist/index.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('DAG source responses infer language for legacy versions', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-source-language-'));
  const root = join(directory, 'dags');
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const cases = [['js', 'javascript'], ['cjs', 'javascript'], ['mjs', 'javascript'],
    ['ts', 'typescript'], ['mts', 'typescript'], ['cts', 'typescript'], ['tsx', 'typescript'],
    ['yaml', 'yaml'], ['yml', 'yaml'], ['txt', null]];
  try {
    await mkdir(root);
    for (const [extension] of cases) await writeFile(join(root, 'source.' + extension), 'source ' + extension);
    const { bundle } = await new DagDirectorySource({
      rootDir: root, bundleName: 'sources', bundleCacheDir: join(directory, 'cache'),
    }).load();
    for (const [extension, language] of cases) {
      const dagId = 'source_' + extension;
      const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition(), new Date(), {
        root, file: join(root, 'source.' + extension), bundleName: bundle.bundleName, bundleVersion: bundle.bundleVersion,
      }, bundle);
      const response = await api.app.inject({ method: 'GET', url: '/api/v2/dagSources/' + dagId,
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, 200, response.body);
      assert.equal(response.json().language, language);
      assert.equal(response.json().content, 'source ' + extension);
    }
    const missing = new DAG({ dagId: 'missing_source', tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(missing.toDefinition(), new Date(), {
      root, file: join(root, 'missing.mjs'), bundleName: bundle.bundleName, bundleVersion: bundle.bundleVersion,
    }, bundle);
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/dagSources/missing_source',
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, 404, response.body);
    assert.match(response.body, /missing\.mjs.*not found/);
  } finally {
    await api.close(); await store.close();
    await makeWritable(directory); await rm(directory, { recursive: true, force: true });
  }
});
