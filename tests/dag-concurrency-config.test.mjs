import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, task,
} from '../dist/index.js';
import { getAirflowRuntimeConfig } from '../dist/config.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

const runsKey = 'AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG';
const tasksKey = 'AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG';

test('DAG concurrency defaults use core settings and preserve explicit and serialized limits', () => {
  const previous = [process.env[runsKey], process.env[tasksKey]];
  const make = (options = {}) => new DAG({ dagId: 'limits', tasks: [task('work', () => 1)], ...options });
  try {
    delete process.env[runsKey];
    delete process.env[tasksKey];
    assert.deepEqual([make().maxActiveRuns, make().maxActiveTasks], [16, 16]);
    process.env[runsKey] = '2';
    process.env[tasksKey] = '3';
    const dag = make();
    assert.deepEqual([dag.maxActiveRuns, dag.maxActiveTasks], [2, 3]);
    assert.deepEqual([make({ maxActiveRuns: 4, maxActiveTasks: 5 }).maxActiveRuns,
      make({ maxActiveRuns: 4, maxActiveTasks: 5 }).maxActiveTasks], [4, 5]);
    assert.equal(make({ schedule: '@continuous' }).maxActiveRuns, 1);
    const core = getAirflowRuntimeConfig('localhost', 8080).find((section) => section.name === 'core');
    assert.equal(core.options.find((option) => option.key === 'max_active_runs_per_dag').value, '2');
    assert.equal(core.options.find((option) => option.key === 'max_active_tasks_per_dag').value, '3');
    process.env[runsKey] = '8';
    process.env[tasksKey] = '9';
    const restored = deserializeDAGDefinition(dag.toDefinition());
    assert.deepEqual([restored.maxActiveRuns, restored.maxActiveTasks], [2, 3]);
    for (const key of [runsKey, tasksKey]) {
      const valid = process.env[key];
      for (const value of ['0', '-1', '1.5', '9007199254740992', 'invalid']) {
        process.env[key] = value;
        assert.throws(() => make(), new RegExp(key));
        assert.doesNotThrow(() => make({ maxActiveRuns: 1, maxActiveTasks: 1 }));
      }
      process.env[key] = valid;
    }
  } finally {
    for (const [index, key] of [runsKey, tasksKey].entries()) {
      if (previous[index] === undefined) delete process.env[key];
      else process.env[key] = previous[index];
    }
  }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} schedules with configured DAG task limits`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const previous = [process.env[runsKey], process.env[tasksKey]];
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'configured_limits_' + randomUUID();
    const active = new Map();
    const peak = new Map();
    try {
      process.env[runsKey] = '2';
      process.env[tasksKey] = '1';
      const work = async ({ runId }) => {
        active.set(runId, (active.get(runId) ?? 0) + 1);
        peak.set(runId, Math.max(peak.get(runId) ?? 0, active.get(runId)));
        await delay(30);
        active.set(runId, active.get(runId) - 1);
      };
      const dag = new DAG({ dagId, tasks: [task('first', work), task('second', work)] });
      const executor = new LocalExecutor({ metadataStore: store, maxConcurrency: 4 });
      const results = await Promise.all(['a', 'b'].map((runId) => executor.run(dag, { runId })));
      assert.ok(results.every((result) => result.dagRun.state === 'success'));
      assert.deepEqual([...peak.values()], [1, 1]);
    } finally {
      for (const [index, key] of [runsKey, tasksKey].entries()) {
        if (previous[index] === undefined) delete process.env[key];
        else process.env[key] = previous[index];
      }
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });

  test(`${dialect} limits scheduled runs using the core default`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const previous = process.env[runsKey];
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'configured_runs_' + randomUUID();
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    let scheduler;
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    try {
      process.env[runsKey] = '2';
      const dag = new DAG({ dagId, tasks: [task('work', () => gate)] });
      scheduler = new SchedulerService({ dags: [dag], metadataStore: store, maxActiveRuns: 4 });
      await scheduler.runOnce();
      for (const runId of ['a', 'b', 'c']) {
        const response = await api.app.inject({
          method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
          headers: { authorization: 'Bearer test' }, payload: { dag_run_id: runId, logical_date: null },
        });
        assert.equal(response.statusCode, 200, response.body);
      }
      await scheduler.runOnce();
      const states = await Promise.all(['a', 'b', 'c'].map(async (runId) => (await store.getDagRun(dagId, runId)).state));
      assert.equal(states.filter((state) => state === 'running').length, 2);
      assert.equal(states.filter((state) => state === 'queued').length, 1);
    } finally {
      release();
      await scheduler?.stop();
      if (previous === undefined) delete process.env[runsKey];
      else process.env[runsKey] = previous;
      try { await store.deleteDagDefinition(dagId); } finally { await api.close(); await store.close(); }
    }
  });
}
