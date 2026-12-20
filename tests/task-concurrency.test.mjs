import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';
import { taskConcurrencyUsage } from '../dist/task-concurrency.js';

test('task limits validate and survive definition serialization and mapping', () => {
  for (const value of [0, -1, 1.5, Infinity]) {
    assert.throws(() => task('bad', () => 1, { maxActiveTisPerDag: value }), RangeError);
    assert.throws(() => task('bad', () => 1, { maxActiveTisPerDagRun: value }), RangeError);
  }
  const mapped = task('mapped', () => 1, {
    maxActiveTisPerDag: 3, maxActiveTisPerDagRun: 2,
  }).expand({ value: [1, 2] });
  const definition = new DAG({ dagId: 'limits', tasks: [mapped] }).toDefinition();
  const restored = deserializeDAGDefinition(definition).toDefinition().tasks[0];
  assert.equal(restored.maxActiveTisPerDag, 3);
  assert.equal(restored.maxActiveTisPerDagRun, 2);
});

test('active and reserved instances are counted once and exclude the candidate', () => {
  const candidate = { dagId: 'd', runId: 'a', taskId: 't', mapIndex: 0 };
  const other = { ...candidate, mapIndex: 1 };
  const otherRun = { ...candidate, runId: 'b' };
  assert.deepEqual(taskConcurrencyUsage(candidate, [candidate, other, otherRun], [other]), {
    acrossRuns: 2, inRun: 1,
  });
});

test('active task lookup includes loop regions and keeps task IDs separate', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const dag = new DAG({ dagId: 'regions', tasks: [task('item_name', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const row = await store.db.selectFrom('task_instances').selectAll()
      .where('dag_id', '=', 'regions').where('run_id', '=', 'run').executeTakeFirstOrThrow();
    await store.db.insertInto('task_instances').values([
      { ...row, task_id: 'item_name\u001fregion\u001f1', state: 'awaiting_input' },
      { ...row, task_id: 'itemXname\u001fregion\u001f1', state: 'running' },
    ]).execute();
    const active = await store.listActiveTaskInstancesForTask('regions', 'item_name');
    assert.equal(active.length, 1);
    assert.equal(active[0].regionId, 'region');
    assert.equal(active[0].regionIndex, 1);
  } finally {
    await store.close();
  }
});

for (const [acrossRuns, inRun] of [[2, 1], [1, 2]]) {
  test(`mapped tasks honor limits across runs ${acrossRuns} and within runs ${inRun}`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let active = 0;
    let peak = 0;
    const byRun = new Map();
    const peakByRun = new Map();
    try {
      const mapped = task('mapped', async ({ runId }, { value }) => {
        active += 1;
        peak = Math.max(peak, active);
        byRun.set(runId, (byRun.get(runId) ?? 0) + 1);
        peakByRun.set(runId, Math.max(peakByRun.get(runId) ?? 0, byRun.get(runId)));
        await delay(30);
        byRun.set(runId, byRun.get(runId) - 1);
        active -= 1;
        return value;
      }, { maxActiveTisPerDag: acrossRuns, maxActiveTisPerDagRun: inRun })
        .expand({ value: [1, 2, 3] });
      const dag = new DAG({ dagId: 'concurrent', tasks: [mapped] });
      const executor = new LocalExecutor({ metadataStore: store, maxConcurrency: 8 });
      const results = await Promise.all(['first', 'second'].map((runId) => executor.run(dag, { runId })));
      assert.ok(results.every((result) => result.dagRun.state === 'success'));
      assert.ok(peak <= acrossRuns, `peak ${peak}`);
      assert.ok([...peakByRun.values()].every((value) => value <= inRun));
      assert.equal(peak, acrossRuns);
    } finally {
      await store.close();
    }
  });
}

test('deferred tasks occupy task limits and API reports the dependency', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test-token', logger: false });
  let calls = 0;
  let pending;
  try {
    const work = task('work', () => ++calls, { maxActiveTisPerDag: 1 });
    const dag = new DAG({ dagId: 'deferred_limit', tasks: [work] });
    const executor = new LocalExecutor({ metadataStore: store });
    await executor.run(dag, { runId: 'first' });
    await store.db.updateTable('task_instances').set({ state: 'deferred' })
      .where('dag_id', '=', 'deferred_limit').where('run_id', '=', 'first').execute();
    pending = executor.run(dag, { runId: 'second' });
    let response;
    for (let attempt = 0; attempt < 100; attempt += 1) {
      response = await api.app.inject({
        method: 'GET',
        url: '/api/v2/dags/deferred_limit/dagRuns/second/taskInstances/work/dependencies',
        headers: { authorization: 'Bearer test-token' },
      });
      if (response.statusCode === 200 && response.json().dependencies.some((dep) => dep.name === 'Task Concurrency')) break;
      await delay(10);
    }
    assert.equal(calls, 1);
    assert.equal(response.statusCode, 200, response.body);
    assert.ok(response.json().dependencies.some((dep) => dep.name === 'Task Concurrency'));
    await store.db.updateTable('task_instances').set({ state: 'success' })
      .where('dag_id', '=', 'deferred_limit').where('run_id', '=', 'first').execute();
    const result = await pending;
    assert.equal(result.dagRun.state, 'success');
    assert.equal(calls, 2);
  } finally {
    await store.db.updateTable('task_instances').set({ state: 'success' })
      .where('dag_id', '=', 'deferred_limit').where('run_id', '=', 'first').execute();
    await pending?.catch(() => {});
    await api.close();
    await store.close();
  }
});
