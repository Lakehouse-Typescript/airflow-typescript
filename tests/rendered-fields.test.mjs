import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { chmod, mkdtemp, mkdir, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, DagDirectorySource,
  DagProcessorService, ExecutionApiTaskRunner, LocalExecutor, ProcessTaskRunner, SchedulerService,
  task, TaskWorkerService,
} from '../dist/index.js';
import { getAirflowRuntimeConfig, getMaxTemplatedFieldLength } from '../dist/config.js';
import { collectTemplateSecrets, sanitizeRenderedFields } from '../dist/rendered-fields.js';

test('rendered field masking and size follow core configuration', () => {
  const key = 'AIRFLOW__CORE__MAX_TEMPLATED_FIELD_LENGTH';
  const previous = process.env[key];
  try {
    delete process.env[key];
    assert.equal(getMaxTemplatedFieldLength(), 4096);
    process.env[key] = '20';
    assert.equal(getAirflowRuntimeConfig('localhost', 8080).find((section) => section.name === 'core')
      .options.find((option) => option.key === 'max_templated_field_length').value, '20');
    const secrets = collectTemplateSecrets([['api_token', '{"key":"private-value"}']], [
      { host: 'example.com', password: 'connection-password', extra: { api_key: 'other-secret' } },
    ]);
    const cyclic = {};
    cyclic.self = cyclic;
    assert.deepEqual(sanitizeRenderedFields({
      password: 'literal', header: 'Bearer private-value', nested: { value: 'other-secret', ok: true },
      long: 'x'.repeat(30), cycle: cyclic, number: 42,
    }, secrets), {
      password: '[redacted]', header: '[redacted]', nested: '[redacted]',
      long: '[redacted]', cycle: '[redacted]', number: 42,
    });
    assert.deepEqual(sanitizeRenderedFields({ exact: 'x'.repeat(20), unicode: '😀'.repeat(20), over: 'x'.repeat(21) }),
      { exact: 'x'.repeat(20), unicode: '😀'.repeat(20), over: '[redacted]' });
    process.env[key] = '-1';
    assert.throws(getMaxTemplatedFieldLength, /MAX_TEMPLATED_FIELD_LENGTH/);
  } finally {
    if (previous === undefined) delete process.env[key];
    else process.env[key] = previous;
  }
});

test('templates resolve dynamic resources in expressions and includes', { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-template-resources-'));
  const store = createSqliteMetadataStore(':memory:');
  try {
    await store.setVariable('table_name', 'orders_eu');
    await store.setVariable('settings', JSON.stringify({ table: 'orders_eu', password: 'nested-secret' }));
    await store.createConnection({ connectionId: 'warehouse_eu', connType: 'postgres', host: 'db.example' });
    await writeFile(join(directory, 'fragment.j2'),
      '{{ conn.get("warehouse_" + params.region).host }} {% raw %}{{ var.value.untouched }}{% endraw %}');
    const work = task('work', (_, args) => args, { templateFields: ['query', 'json', 'password', 'fallback'] })
      .partial({
        query: '{{ var.value[params.keys[0]] }} {% include "fragment.j2" %}',
        json: '{{ var.json.get("settings", {}).table }}',
        password: '{{ var.json.get("settings", {}).password }}',
        fallback: '{{ var.value.get("absent", "fallback") }}',
      });
    const dag = new DAG({ dagId: 'template_resources', tasks: [work], templateSearchPath: [directory],
      params: { region: 'eu', keys: ['table_name'] } });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances[0].error));
    assert.deepEqual(result.taskInstances[0].result, {
      query: 'orders_eu db.example {{ var.value.untouched }}', json: 'orders_eu',
      password: 'nested-secret', fallback: 'fallback',
    });
    assert.deepEqual((await store.getTaskInstance('template_resources', 'run', 'work')).renderedFields, {
      query: 'orders_eu db.example {{ var.value.untouched }}', json: 'orders_eu',
      password: '[redacted]', fallback: 'fallback',
    });
  } finally {
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} persists rendered fields per attempt and exposes them through the API`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const id = 'render_' + randomUUID();
    const variable = id + '_token';
    const connection = id + '_conn';
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', logger: false });
    try {
      await store.setVariable(variable, 'variable-private-value');
      await store.createConnection({ connectionId: connection, connType: 'postgres', password: 'connection-private-value' });
      const work = task('work', (context, args) => {
        assert.equal(args.header, 'Bearer variable-private-value');
        assert.equal(args.credentials, 'connection-private-value');
        if (context.tryNumber === 1) throw new Error('retry');
        return args.attempt;
      }, { templateFields: ['attempt', 'query', 'header', 'credentials', 'nested', 'password'], retries: 1, retryDelayMs: 0 })
        .partial({
          attempt: '{{ try_number }}', query: 'SELECT {{ params.region }}',
          header: `Bearer {{ var.value["${variable}"] }}`,
          credentials: `{{ conn["${connection}"].password }}`,
          nested: { value: '{{ params.region }}' }, password: 'literal-private-value', untouched: '{{ params.region }}',
        });
      const dag = new DAG({ dagId: id, tasks: [work], params: { region: 'eu' }, renderTemplateAsNativeObj: true });
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances.map(({ state, error }) => ({ state, error }))));
      assert.equal(result.taskInstances[0].result, 2);
      const attempts = await store.getTaskInstanceAttempts(id, 'run', 'work', -1);
      assert.equal(attempts.length, 2);
      for (const [index, attempt] of attempts.entries()) {
        assert.deepEqual(attempt.renderedFields, {
          attempt: index + 1, query: 'SELECT eu', header: '[redacted]', credentials: '[redacted]',
          nested: { value: 'eu' }, password: '[redacted]',
        });
      }
      assert.deepEqual((await store.getTaskInstance(id, 'run', 'work', -1)).renderedFields, attempts[1].renderedFields);
      const response = await api.app.inject({
        method: 'GET', url: `/api/v2/dags/${id}/dagRuns/run/taskInstances/work`,
        headers: { authorization: 'Bearer token' },
      });
      assert.equal(response.statusCode, 200, response.body);
      assert.deepEqual(response.json().rendered_fields, attempts[1].renderedFields);
      assert.equal(await store.recordTaskInstanceRenderedFields({
        dagId: id, runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 2,
      }, { query: 'late' }), false);
    } finally {
      await store.deleteVariable(variable);
      await store.deleteConnection(connection);
      await api.close();
      await store.close();
    }
  });
}

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

for (const remote of [false, true]) {
  test(`rendered fields persist through a ${remote ? 'remote' : 'process'} worker`, { timeout: 90_000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-rendered-'));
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
        import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
        const work = task('work', (_, args) => args.header === 'Bearer worker-private-value',
          { templateFields: ['header', 'query'] }).partial({
          header: 'Bearer {{ var.value.api_token }}', query: 'SELECT {{ params.region }}',
        });
        export const dag = new DAG({ dagId: 'render_worker', tasks: [work], params: { region: 'eu' } });
      `);
      await processor.runOnce();
      assert.deepEqual((await store.listDagImportErrors()).items, []);
      const created = await api.app.inject({
        method: 'POST', url: '/api/v2/dags/render_worker/dagRuns',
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
      assert.deepEqual((await store.getDagRun('render_worker', 'run'))?.state, 'success',
        JSON.stringify(await store.listTaskInstances('render_worker', 'run')));
      const instance = await store.getTaskInstance('render_worker', 'run', 'work', -1);
      assert.equal(instance.state, 'success');
      assert.equal(instance.result, true);
      assert.deepEqual(instance.renderedFields, { header: '[redacted]', query: 'SELECT eu' });
      assert.deepEqual((await store.getTaskInstanceAttempt('render_worker', 'run', 'work', -1, 1)).renderedFields,
        instance.renderedFields);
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
