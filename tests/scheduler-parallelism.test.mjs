import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, SchedulerService, task } from '../dist/index.js';
import { getAirflowRuntimeConfig, getDefaultSchedulerParallelism } from '../dist/config.js';

const key = 'AIRFLOW__CORE__PARALLELISM';

test('scheduler parallelism uses the core setting with explicit overrides', async () => {
  const previous = process.env[key];
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'parallelism_config', tasks: [task('work', () => 1)] });
  try {
    delete process.env[key];
    assert.equal(getDefaultSchedulerParallelism(), 32);
    assert.equal(new SchedulerService({ dags: [dag], metadataStore: store }).executor.maxConcurrency, 32);
    process.env[key] = '3';
    assert.equal(new SchedulerService({ dags: [dag], metadataStore: store }).executor.maxConcurrency, 3);
    const core = getAirflowRuntimeConfig('localhost', 8080).find((section) => section.name === 'core');
    assert.equal(core.options.find((option) => option.key === 'parallelism').value, '3');
    for (const value of ['0', '-1', '1.5', 'invalid', '9007199254740992']) {
      process.env[key] = value;
      assert.throws(() => new SchedulerService({ dags: [dag], metadataStore: store }), new RegExp(key));
      assert.equal(new SchedulerService({ dags: [dag], metadataStore: store, maxConcurrency: 2 }).executor.maxConcurrency, 2);
    }
  } finally {
    if (previous === undefined) delete process.env[key];
    else process.env[key] = previous;
    await store.close();
  }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} enforces parallelism independently for each scheduler`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const previous = process.env[key];
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['a_', 'b_'].map((prefix) => 'parallelism_' + prefix + randomUUID());
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    const active = [0, 0];
    const peaks = [0, 0];
    const dags = ids.map((dagId, index) => new DAG({
      dagId, maxActiveTasks: 8, tasks: Array.from({ length: 3 }, (_, number) => task('work_' + number, async () => {
        peaks[index] = Math.max(peaks[index], ++active[index]);
        await gate;
        active[index] -= 1;
      })),
    }));
    process.env[key] = '2';
    const schedulers = [
      new SchedulerService({ dags: [dags[0]], metadataStore: store }),
      new SchedulerService({ dags: [dags[1]], metadataStore: store, maxConcurrency: 1 }),
    ];
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    try {
      for (const scheduler of schedulers) await scheduler.runOnce();
      for (const dagId of ids) {
        const response = await api.app.inject({
          method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
          headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null },
        });
        assert.equal(response.statusCode, 200, response.body);
      }
      for (const scheduler of schedulers) await scheduler.runOnce();
      const deadline = Date.now() + 15_000;
      while ((active[0] !== 2 || active[1] !== 1) && Date.now() < deadline) await delay(20);
      assert.deepEqual(active, [2, 1]);
      await delay(50);
      assert.deepEqual(peaks, [2, 1]);
      release();
      await Promise.all(schedulers.map((scheduler) => scheduler.stop()));
      for (const dagId of ids) assert.equal((await store.getDagRun(dagId, 'run')).state, 'success');
    } finally {
      release();
      await Promise.all(schedulers.map((scheduler) => scheduler.stop()));
      if (previous === undefined) delete process.env[key];
      else process.env[key] = previous;
      await api.close();
      try { for (const dagId of ids) await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
