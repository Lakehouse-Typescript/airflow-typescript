import assert from 'node:assert/strict';
import { chmod, mkdtemp, mkdir, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, bashTask, createSqliteMetadataStore, DAG, DagDirectorySource, DagProcessorService,
  ExecutionApiTaskRunner, LocalExecutor, maskSecret, ProcessTaskRunner, SchedulerService, task, TaskWorkerService,
} from '../dist/index.js';
import { getMinLengthMaskedSecret } from '../dist/config.js';
import { TaskSecretMasker } from '../dist/secret-masker.js';
import { collectTemplateSecrets } from '../dist/rendered-fields.js';

test('mask registration handles nested values, encoded values, and configuration', () => {
  const key = 'AIRFLOW__LOGGING__MIN_LENGTH_MASKED_SECRET';
  const previous = process.env[key];
  try {
    delete process.env[key];
    assert.equal(getMinLengthMaskedSecret(), 5);
    const masker = new TaskSecretMasker();
    const nested = { value: ['two words', 'tiny'] };
    nested.self = nested;
    masker.add(nested);
    masker.add('visible-value', 'ordinary');
    assert.equal(masker.mask('two words two%20words two+words tiny visible-value'), '*** *** *** tiny visible-value');
    assert.deepEqual(collectTemplateSecrets([['access_key', 'key-value']], [
      { extra: { webhook_url: 'hook-value', region: 'eu' } },
    ]).sort(), ['hook-value', 'key-value']);
    process.env[key] = '2';
    masker.add('xy');
    assert.equal(masker.mask('xy'), '***');
    process.env[key] = '-1';
    assert.throws(getMinLengthMaskedSecret, /MIN_LENGTH_MASKED_SECRET/);
  } finally {
    if (previous === undefined) delete process.env[key];
    else process.env[key] = previous;
  }
});

test('task logs mask accessed resources and explicit secrets within each task', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    maskSecret('global-private-value');
    await store.setVariable('api_token', 'variable-private-value');
    await store.setVariable('settings', JSON.stringify({ password: 'nested-private-value', table: 'orders' }));
    await store.createConnection({ connectionId: 'warehouse', connType: 'postgres', password: 'connection-private-value' });
    const logged = task('logged', async ({ client }) => {
      const token = await client.getVariableOrThrow('api_token');
      const settings = JSON.parse(await client.getVariableOrThrow('settings'));
      const connection = await client.getConnectionOrThrow('warehouse');
      maskSecret({ nested: ['custom-private-value'] });
      console.log('values %s %s %s %s %s', token, settings.password, connection.password, 'custom-private-value', settings.table);
      return token;
    });
    const other = task('other', () => {
      console.log('isolated variable-private-value global-private-value');
      return true;
    });
    const result = await new LocalExecutor({ metadataStore: store }).run(
      new DAG({ dagId: 'masked_logs', tasks: [logged, other] }), { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.equal(result.taskInstances.find((item) => item.taskId === 'logged').result, 'variable-private-value');
    const logs = await store.listTaskInstanceLogRecords('masked_logs', 'run', 'logged', -1, 1);
    const content = logs.items.map((item) => item.content).join('');
    assert.match(content, /values \*\*\* \*\*\* \*\*\* \*\*\* orders/);
    for (const secret of ['variable-private-value', 'nested-private-value', 'connection-private-value', 'custom-private-value']) {
      assert.equal(content.includes(secret), false);
    }
    const otherLogs = await store.listTaskInstanceLogRecords('masked_logs', 'run', 'other', -1, 1);
    assert.match(otherLogs.items.map((item) => item.content).join(''), /isolated variable-private-value/);
    assert.equal(otherLogs.items.map((item) => item.content).join('').includes('global-private-value'), false);
  } finally {
    await store.close();
  }
});

test('DAG-level masks also apply to rendered fields', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    maskSecret('template-global-secret');
    const work = task('work', (_, args) => args.value, { templateFields: ['value'] })
      .partial({ value: 'prefix {{ params.value }}' });
    const dag = new DAG({ dagId: 'global_mask', params: { value: 'template-global-secret' }, tasks: [work] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.taskInstances[0].result, 'prefix template-global-secret');
    assert.deepEqual((await store.getTaskInstance('global_mask', 'run', 'work')).renderedFields, { value: '[redacted]' });
  } finally {
    await store.close();
  }
});

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

for (const remote of [false, true]) {
  test(`Bash and task logs are masked in ${remote ? 'remote' : 'process'} workers`, { timeout: 90_000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-mask-worker-'));
    const root = join(directory, 'dags');
    const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
    const processor = new DagProcessorService({
      dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }),
      metadataStore: store,
    });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', executionApiToken: 'token', logger: false });
    let scheduler, worker;
    try {
      await mkdir(root);
      await store.setVariable('api_token', 'worker-private-value');
      await writeFile(join(root, 'dag.mjs'), `
        import { DAG, bashTask, maskSecret, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
        const logs = task('logs', async ({ client }) => {
          const token = await client.getVariableOrThrow('api_token');
          maskSecret('custom-private-value');
          console.log('task', token, 'custom-private-value');
          return true;
        });
        const shell = bashTask('shell', { bashCommand: 'printf "%s\\\\n" "$VALUE"',
          env: { VALUE: '{{ var.value.api_token }}' } });
        export const dag = new DAG({ dagId: 'mask_worker', tasks: [logs, shell] });
      `);
      await processor.runOnce();
      assert.deepEqual((await store.listDagImportErrors()).items, []);
      const created = await api.app.inject({
        method: 'POST', url: '/api/v2/dags/mask_worker/dagRuns',
        headers: { authorization: 'Bearer token' }, payload: { dag_run_id: 'run', logical_date: null },
      });
      assert.equal(created.statusCode, 200, created.body);
      const apiUrl = remote ? await api.app.listen({ host: '127.0.0.1', port: 0 }) : undefined;
      if (remote) {
        worker = new TaskWorkerService({ apiUrl, executionApiToken: 'token', bundleRoot: directory, pollIntervalMs: 25 });
        worker.start();
      }
      scheduler = new SchedulerService({
        metadataStore: store, useSerializedDagDefinitions: true, bundleCacheDir: join(directory, 'cache'),
        taskRunner: remote ? new ExecutionApiTaskRunner({ apiUrl, apiToken: 'token', pollIntervalMs: 25 }) : new ProcessTaskRunner(),
      });
      await scheduler.runOnce();
      await scheduler.stop();
      for (const id of ['logs', 'shell']) {
        const instance = await store.getTaskInstance('mask_worker', 'run', id);
        assert.equal(instance.state, 'success', JSON.stringify(instance.error));
        const logs = await store.listTaskInstanceLogRecords('mask_worker', 'run', id, -1, 1);
        const content = logs.items.map((item) => item.content).join('');
        assert.match(content, /\*\*\*/);
        assert.equal(content.includes('worker-private-value'), false);
        assert.equal(content.includes('custom-private-value'), false);
      }
      assert.equal((await store.getTaskInstance('mask_worker', 'run', 'shell')).result, 'worker-private-value');
    } finally {
      await scheduler?.stop();
      await worker?.stop();
      await processor.stop();
      await api.close();
      await store.close();
      await makeWritable(directory);
      await rm(directory, { recursive: true, force: true });
    }
  });
}
