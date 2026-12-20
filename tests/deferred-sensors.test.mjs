import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService,
  sensor, timeTrigger,
} from '../dist/index.js';

async function until(check) {
  const deadline = Date.now() + 15_000;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error('Timed out waiting for sensor state.');
    await delay(10);
  }
}

for (const dialect of ['sqlite', 'postgres']) {
  const options = { skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 45_000 };
  for (const mode of ['poke', 'reschedule']) {
    test(`${dialect} ${mode} sensor resumes repeated deferrals after a scheduler restart`, options, async () => {
      const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
        : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
      const dagId = 'deferred_sensor_' + randomUUID();
      let calls = 0;
      const dag = new DAG({ dagId, tasks: [sensor('wait', ({ triggerEvent, xcom, tryNumber, defer }) => {
        calls += 1;
        assert.equal(tryNumber, 1);
        if (triggerEvent === undefined) {
          xcom.push('progress', 'saved');
          defer(timeTrigger(new Date(0)));
        }
        assert.ok(triggerEvent.triggeredAt);
        assert.equal(xcom.pull('wait', 'progress'), 'saved');
        if (calls === 2) defer(timeTrigger(new Date(0)));
        return true;
      }, { mode, timeoutMs: 60_000, executionTimeoutMs: 60_000 })] });
      const first = new SchedulerService({ dags: [dag], metadataStore: store, maxConcurrency: 1 });
      const second = new SchedulerService({ dags: [dag], metadataStore: store, maxConcurrency: 1 });
      const instance = () => store.getTaskInstance(dagId, 'run', 'wait');
      try {
        await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
        await until(async () => (await instance())?.state === 'deferred');
        const initial = await store.db.selectFrom('task_triggers').selectAll().where('dag_id', '=', dagId).executeTakeFirstOrThrow();
        await first.triggerer.runOnce();
        await until(async () => (await store.db.selectFrom('task_triggers').select('state')
          .where('trigger_id', '=', initial.trigger_id).executeTakeFirstOrThrow()).state === 'fired');
        await first.stop();
        await second.runOnce();
        await until(async () => calls === 2 && (await instance())?.state === 'deferred');
        await second.triggerer.runOnce();
        await until(async () => (await store.db.selectFrom('task_triggers').select('state')
          .where('dag_id', '=', dagId).where('state', 'in', ['fired', 'consumed']).execute()).length === 2);
        await second.runOnce();
        await until(async () => (await instance())?.state === 'success');
        assert.equal(calls, 3);
        assert.equal((await instance()).tryNumber, 1);
        const triggers = await store.db.selectFrom('task_triggers').selectAll().where('dag_id', '=', dagId).execute();
        assert.equal(triggers.length, 2);
        assert.equal(triggers[0].timeout_at, triggers[1].timeout_at);
      } finally {
        await Promise.all([first.stop(), second.stop()]);
        try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
      }
    });
  }

  test(`${dialect} sensor handles trigger failures with its skip policy`, options, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'failed_sensor_' + randomUUID();
    let calls = 0;
    let skips = 0;
    const dag = new DAG({ dagId, tasks: [sensor('wait', ({ defer }) => {
      calls += 1;
      defer({ type: 'broken', args: {} });
    }, { neverFail: true, silentFail: true, onSkippedCallback: () => { skips += 1; } })] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      const trigger = await store.db.selectFrom('task_triggers').selectAll().where('dag_id', '=', dagId).executeTakeFirstOrThrow();
      const owner = randomUUID();
      const now = new Date();
      assert.ok(await store.claimTaskTriggerForExecution(trigger.trigger_id, owner, now, new Date(+now + 60_000)));
      assert.ok(await store.failTaskTrigger(trigger.trigger_id, owner, { name: 'Error', message: 'trigger failed', stack: null }));
      await scheduler.runOnce();
      await until(async () => (await store.getTaskInstance(dagId, 'run', 'wait'))?.state === 'skipped');
      assert.equal(calls, 1);
      assert.equal(skips, 1);
    } finally {
      await scheduler.stop();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });

  test(`${dialect} sensor retries after a trigger timeout`, options, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'retry_sensor_' + randomUUID();
    const dag = new DAG({ dagId, tasks: [sensor('wait', ({ defer, tryNumber }) => {
      if (tryNumber === 1) defer(timeTrigger(new Date(Date.now() + 60_000)), { timeoutMs: 60_000 });
      return true;
    }, { mode: 'reschedule', retries: 1, retryDelayMs: 0 })] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.db.updateTable('task_triggers').set({ timeout_at: new Date(0).toISOString() })
        .where('dag_id', '=', dagId).execute();
      await scheduler.runOnce();
      await until(async () => (await store.getTaskInstance(dagId, 'run', 'wait'))?.state === 'success');
      const instance = await store.getTaskInstance(dagId, 'run', 'wait');
      assert.equal(instance.tryNumber, 2);
      const attempts = await store.getTaskInstanceAttempts(dagId, 'run', 'wait', -1);
      assert.equal(attempts[0].error.name, 'TriggerTimeoutError');
    } finally {
      await scheduler.stop();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}

test('sensor deferral without a metadata store reports the missing store', async () => {
  const dag = new DAG({ dagId: 'no_store', tasks: [sensor('wait', ({ defer }) => {
    defer(timeTrigger(new Date(0)));
  }, { silentFail: true })] });
  const result = await new LocalExecutor().run(dag);
  assert.equal(result.taskInstances[0].state, 'failed');
  assert.match(result.taskInstances[0].error.message, /requires a metadata store/);
});
