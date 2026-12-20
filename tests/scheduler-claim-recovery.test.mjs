import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService,
  sensor, task, timeTrigger,
} from '../dist/index.js';

async function waitForRun(store, dagId, state) {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    const actual = (await store.getDagRun(dagId, 'run'))?.state;
    if (actual === state) return;
    if (actual === 'failed') throw new Error('DAG failed: ' + JSON.stringify(await store.getTaskInstance(dagId, 'run', 'work')));
    await delay(10);
  }
  throw new Error('DAG run did not reach ' + state + ': ' + JSON.stringify(await store.getTaskInstance(dagId, 'run', 'work')));
}

for (const dialect of ['sqlite', 'postgres']) {
  for (const mode of ['queued', 'deferred']) {
    test(`${dialect} retries ${mode} admission after a claim failure`, {
      skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 40_000,
    }, async () => {
      const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
        : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
      const dagId = 'claim_' + randomUUID();
      const dag = new DAG({ dagId, isPausedUponCreation: false, tasks: mode === 'queued'
        ? [task('work', () => 'done')]
        : [sensor('work', ({ triggerEvent, defer }) => {
          if (triggerEvent === undefined) defer(timeTrigger(new Date(0)));
          return true;
        })] });
      const errors = [];
      const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
        onError: (error) => errors.push(error.message) });
      const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
      const method = mode === 'queued' ? 'claimQueuedDagRun' : 'claimReadyTaskTriggers';
      const claim = store[method];
      const leases = () => store.db.selectFrom('dag_run_execution_leases').selectAll()
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
      try {
        if (mode === 'queued') {
          await scheduler.runOnce();
          const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/' + dagId + '/dagRuns',
            headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null } });
          assert.equal(response.statusCode, 200, response.body);
        } else {
          await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
          const trigger = await store.db.selectFrom('task_triggers').select('trigger_id')
            .where('dag_id', '=', dagId).executeTakeFirstOrThrow();
          const owner = randomUUID();
          const now = new Date();
          assert.ok(await store.claimTaskTriggerForExecution(trigger.trigger_id, owner, now, new Date(+now + 60_000)));
          assert.ok(await store.fireTaskTrigger(trigger.trigger_id, owner, { ready: true }));
        }
        store[method] = async () => { throw new Error('Claim unavailable'); };
        if (mode === 'queued') {
          await scheduler.runOnce();
          assert.deepEqual(errors, ['Claim unavailable']);
          assert.equal((await leases())[0].expires_at, new Date(0).toISOString());
          assert.equal((await store.getDagRun(dagId, 'run')).state, 'queued');
        } else {
          await assert.rejects(scheduler.runOnce(), /Claim unavailable/);
          assert.deepEqual(await leases(), []);
          assert.equal((await store.getDagRun(dagId, 'run')).state, 'running');
        }
        store[method] = async () => mode === 'queued' ? false : [];
        await scheduler.runOnce();
        assert.deepEqual(await leases(), []);
        store[method] = claim;
        await scheduler.runOnce();
        await waitForRun(store, dagId, 'success');
        assert.equal((await store.getTaskInstance(dagId, 'run', 'work')).state, 'success');
      } finally {
        store[method] = claim;
        await scheduler.stop();
        await api.close();
        try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
      }
    });
  }
}
