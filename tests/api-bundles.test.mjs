import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DagDirectorySource, DagProcessorService } from '../dist/index.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('DAG source, bundle, import error and version APIs follow published snapshots', { timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-api-bundle-'));
  const root = join(directory, 'dags');
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const processor = new DagProcessorService({
    dagSource: new DagDirectorySource({ rootDir: root, bundleName: 'reports-bundle', bundleCacheDir: join(directory, 'cache') }),
    metadataStore: store,
  });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, status = 200, headers = {}) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test', ...headers } });
    assert.equal(response.statusCode, status, path + ': ' + response.body.slice(0, 500));
    return response;
  };
  const source = (version) => `
    import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
    export const dag = new DAG({ dagId: 'source_dag', description: '${version}', tasks: [task('work', () => '${version}')] });
  `;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), source('first'));
    await writeFile(join(root, 'broken.mjs'), '// airflow DAG definition\nthrow new Error("Missing setting");');
    await processor.runOnce();
    const bundle = (await request('GET', 'dagBundles')).json().dag_bundles[0];
    assert.equal(bundle.name, 'reports-bundle');
    assert.equal((await request('GET', 'dagBundles/reports-bundle')).json().dag_count, 1);
    const files = (await request('GET', 'dagBundles/reports-bundle/files')).json();
    assert.equal(files.total_entries, 2);
    await request('GET', 'dagBundles/missing/files', 404);
    const errors = (await request('GET', 'importErrors')).json();
    assert.equal(errors.total_entries, 1);
    const error = errors.import_errors[0];
    assert.match(error.stack_trace, /Missing setting/);
    assert.equal((await request('GET', 'importErrors/' + error.import_error_id)).json().filename, error.filename);
    await request('PUT', 'parseDagFile/' + error.file_token, 201);
    await request('PUT', 'parseDagFile/invalid', 404);
    const first = (await request('GET', 'dagSources/source_dag')).json();
    assert.match(first.content, /first/);
    await writeFile(join(root, 'dag.mjs'), source('second'));
    await processor.runOnce();
    const latest = await request('GET', 'dagSources/source_dag', 200, { accept: 'text/plain' });
    assert.match(latest.body, /second/);
    for (const [accept, contentType] of [
      ['text/*;q=0.8, application/json;q=0.3', 'text/plain'],
      ['*/*;q=0.8, text/plain;q=1', 'text/plain'],
      ['text/*;q=0.4, text/plain;q=0.9, application/json;q=0.5', 'text/plain'],
      ['application/*;q=0.9, text/plain;q=0.5', 'application/json'],
    ]) {
      const response = await request('GET', 'dagSources/source_dag', 200, { accept });
      assert.ok(response.headers['content-type'].startsWith(contentType), accept);
    }
    assert.match((await request('GET', 'dagSources/source_dag?version_number=1')).json().content, /first/);
    const diff = (await request('GET', 'dags/source_dag/dagVersions/diff?base_version_number=1&target_version_number=2')).json();
    assert.ok(diff.total_changes > 0);
    await request('GET', 'dagSources/source_dag?version_number=999', 404);
    await request('GET', 'dagSources/source_dag', 406, { accept: 'application/xml' });
    await rm(join(root, 'broken.mjs'));
    await processor.runOnce();
    await request('PUT', 'parseDagFile/' + error.file_token, 404);

    const getSnapshot = store.getDagBundleSnapshot;
    store.getDagBundleSnapshot = async () => null;
    try {
      await request('PUT', 'parseDagFile/' + error.file_token, 404);
      await request('GET', 'dagSources/source_dag', 404);
    } finally { store.getDagBundleSnapshot = getSnapshot; }
    await store.setActiveDagBundle(null);
    await request('PUT', 'parseDagFile/' + error.file_token, 404);
  } finally {
    await processor.stop(); await api.close(); await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
