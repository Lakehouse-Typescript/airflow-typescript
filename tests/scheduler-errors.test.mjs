import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, OnceTimetable, SchedulerService, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} isolates scheduling errors and retries the affected DAG`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['broken_', 'healthy_'].map((prefix) => prefix + randomUUID());
    let broken = true;
    class SometimesBrokenTimetable extends OnceTimetable {
      nextRunInfo(...args) {
        if (broken) throw new Error('Schedule unavailable');
        return super.nextRunInfo(...args);
      }
    }
    const dags = ids.map((dagId, index) => new DAG({
      dagId, schedule: index === 0 ? new SometimesBrokenTimetable() : '@once',
      isPausedUponCreation: false, startDate: new Date('2026-01-01T00:00:00Z'), tasks: [task('work', () => 'done')],
    }));
    const errors = [];
    const scheduler = new SchedulerService({ dags, metadataStore: store, onError: (error, dagId) => {
      errors.push([error.message, dagId]);
    } });
    const now = new Date('2026-02-01T00:00:00Z');
    try {
      await scheduler.runOnce(now);
      await scheduler.runOnce(now);
      assert.equal(await store.getLastAutomatedDagRun(ids[0]), null);
      assert.ok(await store.getLastAutomatedDagRun(ids[1]));
      assert.deepEqual(errors, [['Schedule unavailable', ids[0]]]);
      broken = false;
      await scheduler.runOnce(now);
      assert.ok(await store.getLastAutomatedDagRun(ids[0]));
      broken = true;
      await scheduler.runOnce(now);
      assert.deepEqual(errors, [['Schedule unavailable', ids[0]], ['Schedule unavailable', ids[0]]]);
      await scheduler.stop();
      for (const id of ids) assert.equal((await store.getLastAutomatedDagRun(id)).dagRun.state, 'success');
    } finally {
      await scheduler.stop();
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}

test('scheduler resumes its loop and starts the triggerer after a heartbeat failure', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const heartbeat = store.heartbeatComponent;
  const errors = [];
  const failures = [];
  let heartbeats = 0;
  store.heartbeatComponent = async function (...args) {
    if (++heartbeats === 1) throw new Error('heartbeat unavailable');
    return await heartbeat.apply(this, args);
  };
  const scheduler = new SchedulerService({
    dags: [new DAG({ dagId: 'loop_recovery', tasks: [task('work', () => 1)] })],
    metadataStore: store, pollIntervalMs: 10, onError: (error) => errors.push(error.message),
    metrics: {
      increment(name, value, attributes) {
        if (name === 'scheduler.loop_failures') failures.push([value, attributes]);
      },
      decrement() {}, gauge() {}, timing() {}, close() {},
    },
  });
  try {
    scheduler.start();
    const deadline = Date.now() + 10_000;
    while (!scheduler.triggerer.isRunning && Date.now() < deadline) await delay(10);
    assert.ok(scheduler.triggerer.isRunning);
    assert.ok(heartbeats >= 2);
    assert.deepEqual(errors, ['heartbeat unavailable']);
    assert.deepEqual(failures, [[1, { component: 'scheduler' }]]);
  } finally {
    await scheduler.stop();
    store.heartbeatComponent = heartbeat;
    await store.close();
  }
});
