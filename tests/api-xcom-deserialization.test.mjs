import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('XCom reads render stored Airflow and custom serialized values', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const dag = new DAG({ dagId: 'serialized', tasks: [task('work', () => 1)] });
  const encoded = (name, data) => ({ __classname__: name, __version__: 1, __data__: data });
  const cases = [
    ['plain', 'not json', 'not json'],
    ['array', JSON.stringify([true, null, { a: "a'b\n" }]), [true, null, { a: "a'b\n" }]],
    ['asset', encoded('airflow.sdk.definitions.asset.Asset', { uri: 's3://bucket', extra: { day: 1 } }),
      "Asset(uri='s3://bucket', extra={'day': 1})"],
    ['path', encoded('airflow.io.Path', { path: '/tmp/file' }), "Path('/tmp/file')"],
    ['airflow', encoded('airflow.example.Item', 3), 'Item(...)'],
    ['scalar', encoded('example.Item', false), 'example.Item@version=1(false)'],
    ['list', encoded('example.Item', [1, true, null]), 'example.Item@version=1(1,True,)'],
    ['object', encoded('example.Item', { value: 'a', active: false }), "example.Item@version=1(value='a', active=False)"],
    ['empty', encoded('example.Item', null), 'example.Item@version=1()'],
  ];
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    for (const [key, value, expected] of cases) {
      await store.saveXCom({ dagId: dag.dagId, runId: 'run', taskId: 'work', mapIndex: -1,
        tryNumber: 1, key, value, createdAt: new Date() });
      const response = await api.app.inject({ method: 'GET',
        url: `/api/v2/dags/serialized/dagRuns/run/taskInstances/work/xcomEntries/${key}?deserialize=true`,
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, 200, response.body);
      assert.deepEqual(response.json().value, expected);
    }
    for (const [key, expected] of [['array', "[True, None, {'a': 'a\\'b\\n'}]"], ['scalar', 'example.Item@version=1(false)']]) {
      const response = await api.app.inject({ method: 'GET',
        url: `/api/v2/dags/serialized/dagRuns/run/taskInstances/work/xcomEntries/${key}?deserialize=true&stringify=true`,
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.json().value, expected);
    }
  } finally { await api.close(); await store.close(); }
});
