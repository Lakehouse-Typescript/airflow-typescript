import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('cleared mapped tasks reconcile changed and invalid upstream values', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const source = task('source', () => [1, 2, 3]);
  const mapped = task('mapped', (_, { value }) => value * 2).expand({ value: source.output });
  const dag = new DAG({ dagId: 'mapped_recovery', tasks: [source, mapped] });
  const executor = new LocalExecutor({ metadataStore: store });
  try {
    assert.equal((await executor.run(dag, { runId: 'run' })).dagRun.state, 'success');
    const original = await store.getXComRecord(dag.dagId, 'run', 'source', 'return_value');
    assert.ok(original);
    for (const [value, expected] of [[[10], [20]], [[10, 20, 30, 40], [20, 40, 60, 80]], ['invalid', null]]) {
      await store.saveXComs([{ ...original, value }]);
      const response = await api.app.inject({ method: 'POST', url: `/api/v2/dags/${dag.dagId}/clearTaskInstances`,
        headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', task_ids: ['mapped'],
          only_failed: false, dry_run: false } });
      assert.equal(response.statusCode, 200, response.body);
      const record = await store.getDagRunRecord(dag.dagId, 'run');
      const result = await executor.runPersisted(dag, record);
      const instances = (await store.listTaskInstances(dag.dagId, 'run'))
        .filter((item) => item.taskId === 'mapped').sort((a, b) => a.mapIndex - b.mapIndex);
      if (expected === null) {
        assert.equal(result.dagRun.state, 'failed');
        assert.ok(instances.some((item) => item.state === 'failed' && item.error !== null));
      } else {
        assert.equal(result.dagRun.state, 'success');
        assert.deepEqual(instances.filter((item) => item.state === 'success').map((item) => item.result), expected);
      }
    }
  } finally { await api.close(); await store.close(); }
});
