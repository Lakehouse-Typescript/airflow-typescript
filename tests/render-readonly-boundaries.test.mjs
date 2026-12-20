import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { AirflowApiServer, DagDirectorySource, DagProcessorService, createSqliteMetadataStore, LocalExecutor } from '../dist/index.js';
import { renderTaskInstanceFields } from '../dist/task-render-service.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('rendering a pinned mapped task cannot change metadata', { timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-readonly-render-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const store = createSqliteMetadataStore(':memory:');
  const source = new DagDirectorySource({ rootDir: root, bundleName: 'reports', bundleCacheDir: cache });
  const processor = new DagProcessorService({ dagSource: source, metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const variable = 'AIRFLOW_TEST_RENDER_WRITE';
  const previous = process.env[variable];
  try {
    delete process.env[variable];
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task, TaskMappingExpression, getClient } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      const values = TaskMappingExpression.from([1]).map(async value => {
        const client = getClient();
        switch (process.env.AIRFLOW_TEST_RENDER_WRITE) {
          case 'set': await client.setVariable('key', 'value'); break;
          case 'delete': await client.deleteVariable('key'); break;
          case 'trigger': await client.triggerDagRun({ dagId: 'other', runId: 'run', logicalDate: null,
            runAfter: '2026-01-01T00:00:00Z', conf: {}, resetDagRun: false, failWhenDagIsPaused: false }); break;
          case 'xcom': await client.setXCom({ taskId: 'other', key: 'value', value }); break;
          case 'taskSet': await client.taskStateStore.set('cursor', value); break;
          case 'taskDelete': await client.taskStateStore.delete('cursor'); break;
          case 'taskClear': await client.taskStateStore.clear(); break;
          case 'assetSet': await client.assetStateStore.set('test://orders', 'cursor', value); break;
          case 'assetDelete': await client.assetStateStore.delete('test://orders', 'cursor'); break;
          case 'assetClear': await client.assetStateStore.clear('test://orders'); break;
        }
        return value;
      });
      const work = task('work', (_, args) => args.value, { templateFields: ['value'] }).expand({ value: values });
      export const dag = new DAG({ dagId: 'readonly_render', tasks: [work], isPausedUponCreation: false });
    `);
    const snapshot = await source.load();
    assert.equal(snapshot.dags.length, 1);
    await processor.runOnce();
    const created = await api.app.inject({ method: 'POST', url: '/api/v2/dags/readonly_render/dagRuns',
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null } });
    assert.equal(created.statusCode, 200, created.body);
    const run = await store.getDagRunRecord('readonly_render', 'run');
    const result = await new LocalExecutor({ metadataStore: store }).runPersisted(snapshot.dags[0].dag, run);
    assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances));
    const definition = await store.getDagDefinitionRecord('readonly_render');
    const instance = await store.getTaskInstance('readonly_render', 'run', 'work', 0);
    assert.deepEqual(await renderTaskInstanceFields(store, definition, run, instance, cache), { value: 1 });
    for (const operation of ['set', 'delete', 'trigger', 'xcom', 'taskSet', 'taskDelete', 'taskClear',
      'assetSet', 'assetDelete', 'assetClear']) {
      process.env[variable] = operation;
      await assert.rejects(renderTaskInstanceFields(store, definition, run, instance, cache),
        /Task rendering cannot modify metadata/, operation);
    }
    assert.equal(await store.getVariable('key'), null);
  } finally {
    if (previous === undefined) delete process.env[variable]; else process.env[variable] = previous;
    await processor.stop(); await api.close(); await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
