import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, asset, createSqliteMetadataStore, DagDirectorySource, DagProcessorService, LocalExecutor,
} from '../dist/index.js';
import { renderTaskInstanceFields } from '../dist/task-render-service.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('task rendering restores pinned template extensions and groups inlet events', { timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-render-bundle-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const store = createSqliteMetadataStore(':memory:');
  const source = new DagDirectorySource({ rootDir: root, bundleName: 'reports', bundleCacheDir: cache });
  const processor = new DagProcessorService({ dagSource: source, metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { asset, assetAlias, DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      const work = task('work', (_, args) => args.value, {
        templateFields: ['value'], inlets: [asset('test://orders'), assetAlias('orders_alias')],
      }).partial({ value: '{{ answer() }} {{ "hello" | shout }} {{ inlet_events["test://orders"] | length }} {{ inlet_events["orders_alias"] | length }}' });
      export const dag = new DAG({ dagId: 'pinned_render', tasks: [work], isPausedUponCreation: false,
        userDefinedMacros: { answer: () => 42 }, userDefinedFilters: { shout: (value) => value.toUpperCase() } });
    `);
    const snapshot = await source.load();
    assert.equal(snapshot.dags.length, 1);
    await processor.runOnce();
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/pinned_render/dagRuns',
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null } });
    assert.equal(response.statusCode, 200, response.body);
    await store.createAssetEvent({ asset: asset('test://orders'), aliases: ['orders_alias'] });
    const result = await new LocalExecutor({ metadataStore: store }).runPersisted(
      snapshot.dags[0].dag, await store.getDagRunRecord('pinned_render', 'run'),
    );
    assert.equal(result.dagRun.state, 'success');
    const dag = await store.getDagDefinitionRecord('pinned_render');
    const run = await store.getDagRunRecord('pinned_render', 'run');
    const instance = await store.getTaskInstance('pinned_render', 'run', 'work');
    const fields = await renderTaskInstanceFields(store, dag, run, instance, cache);
    assert.deepEqual(fields, { value: '42 HELLO 1 1' });

    const getSnapshot = store.getDagBundleSnapshot.bind(store);
    store.getDagBundleSnapshot = async () => null;
    try {
      await assert.rejects(renderTaskInstanceFields(store, dag, run, instance, cache), /pinned DAG bundle is unavailable/);
    } finally { store.getDagBundleSnapshot = getSnapshot; }
  } finally {
    await processor.stop(); await api.close(); await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('pinned DAGs resolve relative and source-root template paths from their bundle', { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-pinned-templates-'));
  const root = join(directory, 'dags');
  const store = createSqliteMetadataStore(':memory:');
  try {
    await mkdir(join(root, 'templates'), { recursive: true });
    await writeFile(join(root, 'templates', 'fragment.j2'), 'pinned {{ dag_id }}');
    const entry = new URL('../dist/index.js', import.meta.url).href;
    for (const [name, path] of [['relative', 'templates'], ['absolute', join(root, 'templates')]]) {
      await writeFile(join(root, name + '.mjs'), `
        import { DAG, task } from ${JSON.stringify(entry)};
        export const dag = new DAG({ dagId: ${JSON.stringify(name)}, templateSearchPath: [${JSON.stringify(path)}],
          tasks: [task('work', (_, args) => args.value, { templateFields: ['value'] })
            .partial({ value: '{% include "fragment.j2" %}' })] });
      `);
    }
    const source = new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') });
    const snapshot = await source.load();
    assert.deepEqual(snapshot.importErrors, []);
    assert.equal(snapshot.dags.length, 2);
    await source.materializeVersion(snapshot.bundle);
    await writeFile(join(root, 'templates', 'fragment.j2'), 'changed');
    for (const { dag } of snapshot.dags) {
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances[0].error));
      assert.equal(result.taskInstances[0].result, 'pinned ' + dag.dagId);
    }
  } finally {
    await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
