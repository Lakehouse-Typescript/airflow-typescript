import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, SchedulerService, task } from '../dist/index.js';

test('scheduler records execution failures and preserves concurrent run changes', { timeout: 120_000 }, async () => {
  for (const scenario of ['failed', 'finished', 'read_error', 'write_error', 'version_changed']) {
    const store = createSqliteMetadataStore(':memory:');
    const dag = new DAG({ dagId: 'failure', isPausedUponCreation: false, tasks: [task('work', () => 1)] });
    const errors = [];
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
      onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]) });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const read = store.getDagRunRecord;
    const write = store.recordDagRunState;
    try {
      await scheduler.runOnce();
      const created = await api.app.inject({ method: 'POST', url: '/api/v2/dags/failure/dagRuns',
        headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null } });
      assert.equal(created.statusCode, 200, created.body);
      scheduler.executor.runClaimed = async () => {
        if (scenario === 'finished') {
          await store.db.updateTable('dag_runs').set({ state: 'success', end_date: new Date().toISOString() })
            .where('dag_id', '=', 'failure').where('run_id', '=', 'run').execute();
        }
        if (scenario === 'read_error') store.getDagRunRecord = async () => { throw new Error('read unavailable'); };
        if (scenario === 'write_error') store.recordDagRunState = async () => { throw new Error('write unavailable'); };
        if (scenario === 'version_changed') store.getDagRunRecord = async function (...args) {
          const record = await read.apply(this, args);
          return { ...record, dagRun: { ...record.dagRun, executionDagVersionId: 'new-version' } };
        };
        throw new Error('execution unavailable');
      };
      await scheduler.runOnce();
      await scheduler.stop();
      store.getDagRunRecord = read;
      store.recordDagRunState = write;
      const run = await store.getDagRun('failure', 'run');
      assert.equal(run.state, scenario === 'failed' ? 'failed' : scenario === 'finished' ? 'success' : 'running');
      assert.equal(errors[0][0], 'execution unavailable');
      assert.deepEqual(errors.map(([message]) => message), scenario === 'read_error'
        ? ['execution unavailable', 'read unavailable'] : scenario === 'write_error'
          ? ['execution unavailable', 'write unavailable'] : ['execution unavailable']);
    } finally {
      store.getDagRunRecord = read;
      store.recordDagRunState = write;
      await scheduler.stop(); await api.close(); await store.close();
    }
  }
});
