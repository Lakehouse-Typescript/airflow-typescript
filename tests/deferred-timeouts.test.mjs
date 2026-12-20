import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, SchedulerService, task, timeTrigger,
} from '../dist/index.js';

async function until(predicate) {
  for (let attempt = 0; attempt < 1000; attempt++) {
    if (await predicate()) return;
    await delay(10);
  }
  throw new Error('Timed out waiting for task state.');
}

async function fixture(dialect, makeTask, exercise) {
  const store = dialect === 'sqlite'
    ? createSqliteMetadataStore(':memory:')
    : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
  const dagId = 'timeout_' + randomUUID();
  const dag = new DAG({ dagId, tasks: [makeTask()] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
  const replacement = new SchedulerService({ dags: [dag], metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const instance = async () => (await store.listTaskInstances(dagId, 'run'))[0];
  const triggers = async () => store.db.selectFrom('task_triggers').selectAll()
    .where('dag_id', '=', dagId).where('run_id', '=', 'run').orderBy('created_at').execute();
  try {
    await scheduler.runOnce();
    const response = await api.app.inject({
      method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null },
    });
    assert.equal(response.statusCode, 200, response.body);
    await scheduler.runOnce();
    await until(async () => (await instance())?.state === 'deferred');
    await exercise({ store, dagId, scheduler, replacement, instance, triggers });
  } finally {
    await Promise.all([scheduler.stop(), replacement.stop()]);
    await api.close();
    try {
      if (dialect === 'postgres') await store.deleteDagDefinition(dagId);
    } finally {
      await store.close();
    }
  }
}

for (const dialect of ['sqlite', 'postgres']) {
  const options = { skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000 };

  test(`${dialect} keeps the execution deadline across deferrals and scheduler restarts`, options, async () => {
    let calls = 0;
    await fixture(dialect, () => task('wait', (context) => {
      calls++;
      if (calls < 3) context.defer(timeTrigger(new Date(0)));
      return 'done';
    }, { executionTimeoutMs: 60_000 }), async ({ scheduler, replacement, instance, triggers }) => {
      const startedAt = +(await instance()).startDate;
      const [first] = await triggers();
      assert.equal(Date.parse(first.timeout_at), startedAt + 60_000);
      assert.equal(JSON.parse(first.timeout_error_json).value.name, 'TaskExecutionTimeoutError');
      await scheduler.triggerer.runOnce();
      await until(async () => (await triggers())[0]?.state === 'fired');
      await scheduler.stop();
      await replacement.runOnce();
      await until(async () => (await triggers()).length === 2);
      const [, second] = await triggers();
      assert.equal(second.timeout_at, first.timeout_at);
      await replacement.triggerer.runOnce();
      await until(async () => (await triggers())[1]?.state === 'fired');
      await replacement.runOnce();
      await until(async () => (await instance())?.state === 'success');
      assert.equal((await instance()).result, 'done');
      assert.equal(calls, 3);
    });
  });

  test(`${dialect} fails a deferred attempt at its execution deadline and retries with a fresh timeout`, options, async () => {
    await fixture(dialect, () => task('wait', (context) => {
      if (context.tryNumber === 1) context.defer(timeTrigger(new Date(Date.now() + 60_000)));
      return context.tryNumber;
    }, { executionTimeoutMs: 5_000, retries: 1, retryDelayMs: 0 }),
    async ({ store, dagId, scheduler, instance, triggers }) => {
      await scheduler.triggerer.runOnce();
      await until(async () => (await triggers())[0]?.state === 'failed');
      const [trigger] = await triggers();
      assert.equal(JSON.parse(trigger.error_json).value.name, 'TaskExecutionTimeoutError');
      await scheduler.runOnce();
      await until(async () => (await instance())?.state === 'success');
      assert.equal((await instance()).result, 2);
      const attempts = await store.getTaskInstanceAttempts(dagId, 'run', 'wait', -1);
      assert.equal(attempts[0].error.name, 'TaskExecutionTimeoutError');
      assert.match(attempts[0].error.message, /5000ms/);
    });
  });

  test(`${dialect} preserves an earlier trigger timeout`, options, async () => {
    await fixture(dialect, () => task('wait', (context) => {
      context.defer(timeTrigger(new Date(Date.now() + 60_000)), { timeoutMs: 30 });
    }, { executionTimeoutMs: 60_000 }), async ({ scheduler, instance, triggers }) => {
      await scheduler.triggerer.runOnce();
      await until(async () => (await triggers())[0]?.state === 'failed');
      await scheduler.runOnce();
      await until(async () => (await instance())?.state === 'failed');
      assert.equal((await instance()).error.name, 'TriggerTimeoutError');
    });
  });

  test(`${dialect} checks the execution deadline after a trigger fires and before resuming work`, options, async () => {
    let calls = 0;
    await fixture(dialect, () => task('wait', (context) => {
      calls++;
      if (context.triggerEvent === undefined) context.defer(timeTrigger(new Date(0)));
      return 'unexpected';
    }, { executionTimeoutMs: 60_000 }), async ({ store, dagId, scheduler, instance, triggers }) => {
      await scheduler.triggerer.runOnce();
      await until(async () => (await triggers())[0]?.state === 'fired');
      await store.db.updateTable('task_instances').set({ start_date: new Date(Date.now() - 120_000).toISOString() })
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
      await scheduler.runOnce();
      await until(async () => (await instance())?.state === 'failed');
      assert.equal((await instance()).error.name, 'TaskExecutionTimeoutError');
      assert.equal(calls, 1);
    });
  });

  for (const claimed of [false, true]) {
    test(`${dialect} expires a ${claimed ? 'claimed' : 'waiting'} trigger without triggerer capacity`, options, async () => {
      await fixture(dialect, () => task('wait', (context) => {
        context.defer(timeTrigger(new Date(Date.now() + 60_000)));
      }, { executionTimeoutMs: 60_000 }), async ({ store, dagId, scheduler, instance, triggers }) => {
        const [trigger] = await triggers();
        const owner = randomUUID();
        if (claimed) {
          const now = new Date();
          assert.ok(await store.claimTaskTriggerForExecution(trigger.trigger_id, owner, now, new Date(+now + 60_000)));
        }
        await scheduler.triggerer.stop();
        await store.db.updateTable('task_triggers').set({ timeout_at: new Date(0).toISOString() })
          .where('trigger_id', '=', trigger.trigger_id).execute();
        assert.equal(await store.expireTaskTriggers({ dagIds: ['another_dag'] }), 0);
        await scheduler.runOnce();
        await until(async () => (await instance())?.state === 'failed');
        assert.equal((await instance()).error.name, 'TaskExecutionTimeoutError');
        if (claimed) assert.equal(await store.fireTaskTrigger(trigger.trigger_id, owner, null), false);
        assert.equal(await store.expireTaskTriggers({ dagIds: [dagId] }), 0);
      });
    });
  }

  test(`${dialect} expires triggers within the owning bundle scope`, options, async () => {
    await fixture(dialect, () => task('wait', (context) => {
      context.defer(timeTrigger(new Date(Date.now() + 60_000)), { timeoutMs: 60_000 });
    }), async ({ store, dagId, triggers }) => {
      await store.db.updateTable('dag_runs').set({ bundle_name: 'shared' })
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
      await store.db.updateTable('task_triggers').set({ timeout_at: new Date(0).toISOString() })
        .where('dag_id', '=', dagId).execute();
      assert.equal(await store.expireTaskTriggers({ dagIds: [dagId], bundleName: 'other' }), 0);
      assert.equal(await store.expireTaskTriggers({ dagIds: [], bundleName: 'shared' }), 1);
      assert.equal((await triggers())[0].state, 'failed');
    });
  });

  test(`${dialect} resumes repeated deferrals while a sibling is running`, options, async () => {
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'parallel_' + randomUUID();
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    let calls = 0;
    const dag = new DAG({ dagId, tasks: [
      task('wait', (context) => {
        if (++calls < 3) context.defer(timeTrigger(new Date(0)));
        return 'done';
      }),
      task('sibling', async () => { await gate; return 'done'; }),
    ] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    try {
      await scheduler.runOnce();
      const response = await api.app.inject({
        method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
        headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null },
      });
      assert.equal(response.statusCode, 200, response.body);
      await scheduler.runOnce();
      const instances = () => store.listTaskInstances(dagId, 'run');
      await until(async () => {
        const rows = await instances();
        return rows.some((r) => r.taskId === 'wait' && r.state === 'deferred') &&
          rows.some((r) => r.taskId === 'sibling' && r.state === 'running');
      });
      for (let round = 0; round < 2; round++) {
        await scheduler.triggerer.runOnce();
        await until(async () => (await instances()).some((r) => r.taskId === 'wait' &&
          r.state === (round === 0 ? 'deferred' : 'success')) && calls >= round + 2);
      }
      assert.equal((await instances()).find((r) => r.taskId === 'sibling').state, 'running');
      release();
      await until(async () => (await store.getDagRun(dagId, 'run')).state === 'success');
    } finally {
      release();
      await scheduler.stop();
      await api.close();
      try {
        if (dialect === 'postgres') await store.deleteDagDefinition(dagId);
      } finally {
        await store.close();
      }
    }
  });

  test(`${dialect} retries a deferred timeout while a sibling is running`, options, async () => {
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'parallel_' + randomUUID();
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    const dag = new DAG({ dagId, tasks: [
      task('wait', (context) => {
        if (context.tryNumber === 1) context.defer(timeTrigger(new Date(Date.now() + 60_000)));
        return context.tryNumber;
      }, { executionTimeoutMs: 60_000, retries: 1, retryDelayMs: 0 }),
      task('sibling', async () => { await gate; return 'done'; }),
    ] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    try {
      await scheduler.runOnce();
      const response = await api.app.inject({
        method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
        headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null },
      });
      assert.equal(response.statusCode, 200, response.body);
      await scheduler.runOnce();
      const instances = () => store.listTaskInstances(dagId, 'run');
      await until(async () => (await instances()).some((r) => r.taskId === 'wait' && r.state === 'deferred'));
      await store.db.updateTable('task_triggers').set({ timeout_at: new Date(0).toISOString() })
        .where('dag_id', '=', dagId).execute();
      await scheduler.runOnce();
      await until(async () => (await instances()).some((r) => r.taskId === 'wait' && r.state === 'success'));
      assert.equal((await instances()).find((r) => r.taskId === 'sibling').state, 'running');
      const attempts = await store.getTaskInstanceAttempts(dagId, 'run', 'wait');
      assert.equal(attempts[0].error.name, 'TaskExecutionTimeoutError');
      release();
      await until(async () => (await store.getDagRun(dagId, 'run')).state === 'success');
    } finally {
      release();
      await scheduler.stop();
      await api.close();
      try {
        if (dialect === 'postgres') await store.deleteDagDefinition(dagId);
      } finally {
        await store.close();
      }
    }
  });
}
