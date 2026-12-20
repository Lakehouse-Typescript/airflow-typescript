import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, sensor,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  const options = { skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000 };

  for (const mode of ['poke', 'reschedule']) {
    test(`${dialect} ${mode} sensor timeout across retries`, options, async () => {
      const store = dialect === 'sqlite'
        ? createSqliteMetadataStore(':memory:')
        : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
      const dagId = 'sensor_' + randomUUID();
      let calls = 0;
      try {
        const wait = sensor('wait', () => {
          if (++calls === 1) throw new Error('Temporary failure.');
          return true;
        }, { mode, timeoutMs: 50, pokeIntervalMs: 10, retries: 1, retryDelayMs: 100 });
        const result = await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId, tasks: [wait] }), { runId: 'run' });
        const [instance] = result.taskInstances;
        if (mode === 'reschedule') {
          assert.equal(instance.state, 'failed');
          assert.equal(instance.error.name, 'SensorTimeoutError');
          assert.equal(calls, 1);
        } else {
          assert.equal(instance.state, 'success');
          assert.equal(calls, 2);
        }
      } finally {
        try {
          if (dialect === 'postgres') await store.deleteDagDefinition(dagId);
        } finally {
          await store.close();
        }
      }
    });
  }

  test(`${dialect} restores the sensor timeout from earlier attempts after a restart`, options, async () => {
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'sensor_' + randomUUID();
    let calls = 0;
    const dag = new DAG({ dagId, tasks: [sensor('wait', () => {
      if (++calls === 1) throw new Error('Temporary failure.');
      return true;
    }, { mode: 'reschedule', timeoutMs: 60_000, retries: 1, retryDelayMs: 0 })] });
    const executor = new LocalExecutor({ metadataStore: store });
    try {
      await executor.run(dag, { runId: 'run' });
      const past = new Date(Date.now() - 120_000).toISOString();
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
      await store.db.updateTable('task_instances').set({
        state: 'up_for_retry', try_number: 2, start_date: null, end_date: null, duration_ms: null,
        next_run_at: past, error_json: null,
      }).where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
      await store.db.deleteFrom('task_instance_attempts').where('dag_id', '=', dagId)
        .where('run_id', '=', 'run').where('try_number', '=', 2).execute();
      await store.db.updateTable('task_instance_attempts').set({ start_date: past })
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').where('try_number', '=', 1).execute();
      const record = await store.getDagRunRecord(dagId, 'run');
      const result = await executor.resumePersisted(dag, record, []);
      assert.equal(result.taskInstances[0].error.name, 'SensorTimeoutError');
      assert.equal(calls, 2);
    } finally {
      try {
        if (dialect === 'postgres') await store.deleteDagDefinition(dagId);
      } finally {
        await store.close();
      }
    }
  });

  test(`${dialect} sensor execution timeout reports the configured duration`, options, async () => {
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'sensor_' + randomUUID();
    try {
      const wait = sensor('wait', async ({ signal }) => {
        await delay(1_000, undefined, { signal });
        return true;
      }, { mode: 'poke', executionTimeoutMs: 30, timeoutMs: 5_000 });
      const result = await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId, tasks: [wait] }), { runId: 'run' });
      const [instance] = result.taskInstances;
      assert.equal(instance.error.name, 'TaskExecutionTimeoutError');
      assert.match(instance.error.message, /30ms/);
    } finally {
      try {
        if (dialect === 'postgres') await store.deleteDagDefinition(dagId);
      } finally {
        await store.close();
      }
    }
  });
}

test('a poke sensor respects its execution deadline while waiting for the next poke', async () => {
  let calls = 0;
  const wait = sensor('wait', () => { calls++; return false; }, {
    mode: 'poke', executionTimeoutMs: 40, pokeIntervalMs: 5_000, timeoutMs: 10_000,
  });
  const result = await new LocalExecutor().run(new DAG({ dagId: 'poke_deadline', tasks: [wait] }), { runId: 'run' });
  assert.equal(calls, 1);
  assert.equal(result.taskInstances[0].state, 'failed');
  assert.equal(result.taskInstances[0].error.name, 'TaskExecutionTimeoutError');
  assert.match(result.taskInstances[0].error.message, /40ms/);
});
