import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} cleared mappings wait for upstream and follow changed lengths`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'clear_mapping_' + randomUUID();
    const batches = [[1, 2, 3], [9], [], [4, 5]];
    const source = task('source', () => batches.shift());
    const mapped = task('mapped', (_, { value }) => value * 2).expand({ value: source.output });
    const report = task('report', ({ xcom }) => xcom.pull('mapped'), { triggerRule: 'all_done' }).dependsOn(mapped);
    const dag = new DAG({ dagId, tasks: [source, mapped, report] });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const clear = async () => {
      const response = await api.app.inject({
        method: 'POST', url: `/api/v2/dags/${dagId}/clearTaskInstances`,
        headers: { authorization: 'Bearer test' },
        payload: { dag_run_id: 'run', task_ids: ['source'], include_downstream: true, only_failed: false, dry_run: false },
      });
      assert.equal(response.statusCode, 200, response.body);
      const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
      try { await scheduler.runOnce(); } finally { await scheduler.stop(); }
    };
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      for (const expected of [[18], [], [8, 10]]) {
        await clear();
        assert.equal((await store.getDagRun(dagId, 'run')).state, 'success');
        const instances = await store.listTaskInstances(dagId, 'run');
        assert.deepEqual(instances.find((item) => item.taskId === 'report').result, expected);
        assert.deepEqual(instances.filter((item) => item.taskId === 'mapped' && item.state === 'success')
          .sort((a, b) => a.mapIndex - b.mapIndex).map((item) => item.result), expected);
      }
      const attempts = await store.db.selectFrom('task_instance_attempts').select('try_number')
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').where('task_id', '=', 'mapped')
        .where('map_index', '=', 0).execute();
      assert.ok(attempts.length >= 3);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await api.close(); await store.close(); }
    }
  });

  test(`${dialect} clears only selected mapped indices`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'clear_indices_' + randomUUID();
    let sourceCalls = 0;
    const calls = [];
    const source = task('source', () => ++sourceCalls === 1 ? [1, 2, 3] : [4, 5, 6]);
    const mapped = task('mapped', ({ mapIndex }, { value }) => { calls.push(mapIndex); return value * 2; })
      .expand({ value: source.output });
    const dag = new DAG({ dagId, tasks: [source, mapped] });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      calls.length = 0;
      const payload = {
        dag_run_id: 'run', task_ids: ['source', ['mapped', 0], ['mapped', 2]], only_failed: false,
      };
      const request = (dryRun) => api.app.inject({
        method: 'POST', url: `/api/v2/dags/${dagId}/clearTaskInstances`,
        headers: { authorization: 'Bearer test' }, payload: { ...payload, dry_run: dryRun },
      });
      const preview = await request(true);
      assert.equal(preview.statusCode, 200, preview.body);
      assert.deepEqual(preview.json().task_instances.filter((item) => item.task_id === 'mapped')
        .map((item) => item.map_index).sort(), [0, 2]);
      const cleared = await request(false);
      assert.equal(cleared.statusCode, 200, cleared.body);
      await scheduler.runOnce();
      await scheduler.stop();
      assert.equal((await store.getDagRun(dagId, 'run')).state, 'success');
      assert.deepEqual(calls.sort(), [0, 2]);
      assert.deepEqual((await store.listTaskInstances(dagId, 'run')).filter((item) => item.taskId === 'mapped')
        .sort((a, b) => a.mapIndex - b.mapIndex).map((item) => item.result), [8, 4, 12]);
    } finally {
      await scheduler.stop();
      try { await store.deleteDagDefinition(dagId); } finally { await api.close(); await store.close(); }
    }
  });
}
