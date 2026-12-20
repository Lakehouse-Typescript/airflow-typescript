import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, task } from '../dist/index.js';

test('cleared mappings recover from empty and invalid argument batches', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const batches = [[{ value: 1 }, { value: 2 }], [], [], [1], [{ value: 3 }, { value: 4 }]];
  const source = task('source', () => batches.shift());
  const mapped = task('mapped', (_, { value }) => value * 2).expandKwargs(source.output);
  const dag = new DAG({ dagId: 'clear_invalid_mapping', tasks: [source, mapped] });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const clear = async () => {
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/clear_invalid_mapping/clearTaskInstances',
      headers: { authorization: 'Bearer test' },
      payload: { dag_run_id: 'run', task_ids: ['source'], include_downstream: true, only_failed: false, dry_run: false } });
    assert.equal(response.statusCode, 200, response.body);
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    try { await scheduler.runOnce(); } finally { await scheduler.stop(); }
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    for (const expected of ['empty', 'empty', 'invalid', 'recovered']) {
      await clear();
      const instances = (await store.listTaskInstances(dag.dagId, 'run')).filter((item) => item.taskId === 'mapped');
      const run = await store.getDagRun(dag.dagId, 'run');
      if (expected === 'empty') {
        assert.equal(run.state, 'success');
        assert.ok(instances.some((item) => item.mapIndex === -1 && item.state === 'skipped'));
      } else if (expected === 'invalid') {
        assert.equal(run.state, 'failed');
        assert.ok(instances.some((item) => item.state === 'failed' && /plain object/.test(item.error?.message)));
      } else {
        assert.equal(run.state, 'success');
        assert.deepEqual(instances.filter((item) => item.state === 'success')
          .sort((a, b) => a.mapIndex - b.mapIndex).map((item) => item.result), [6, 8]);
      }
    }
  } finally { await api.close(); await store.close(); }
});
