import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { DagRunLeaseLostError } from '../dist/dag-run-lease.js';

test('triggering a DAG reports invalid requests, paused targets and lost execution leases', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const createRun = store.tryCreateDagRun;
  const workloadId = randomUUID();
  try {
    for (const dagId of ['parent', 'target']) {
      const dag = new DAG({ dagId, isPausedUponCreation: false, tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition());
      if (dagId === 'parent') await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    }
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', 'parent').where('run_id', '=', 'run').execute();
    assert.ok(await store.claimDagRunExecutionLease('parent', 'run', 'running'));
    await store.enqueueTaskWorkload({ workloadId, dagId: 'parent', runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' });
    store.getDagBundleSnapshot = async () => ({ bundleName: 'bundle' });
    const claim = await api.app.inject({ method: 'POST', url: '/api/v2/execution/workloads/claim',
      headers: { authorization: 'Bearer worker' }, payload: { worker_id: 'worker' } });
    assert.equal(claim.statusCode, 200, claim.body);
    const token = claim.json().leaseToken;
    const inspect = async (path, body, status) => {
      const response = await api.app.inject({ method: 'POST',
        url: `/api/v2/execution/workloads/${workloadId}/${path}`,
        headers: { authorization: 'Bearer ' + token }, payload: body });
      assert.equal(response.statusCode, status, response.body);
      return response.json();
    };
    assert.match((await inspect('dag-run-state', { dagId: 'parent' }, 400)).detail, /runId/);
    assert.deepEqual(await inspect('dag-run-state', { dagId: 'parent', runId: 'run' }, 200), { state: 'running' });
    assert.match((await inspect('external-task-states', { dagId: 'parent', logicalDates: ['invalid'] }, 400)).detail,
      /valid timestamps/);
    const input = { dagId: 'target', runId: 'child', logicalDate: null, runAfter: '2026-01-01T00:00:00Z',
      conf: {}, resetDagRun: false, failWhenDagIsPaused: true };
    const trigger = async (body, status) => {
      const response = await api.app.inject({ method: 'POST',
        url: `/api/v2/execution/workloads/${workloadId}/trigger-dag-run`,
        headers: { authorization: 'Bearer ' + token }, payload: body });
      assert.equal(response.statusCode, status, response.body);
      return response.json();
    };
    assert.match((await trigger({ ...input, dagId: 'missing' }, 404)).detail, /not found/);
    assert.match((await trigger({ ...input, resetDagRun: 'yes' }, 400)).detail, /flags/);
    await store.setDagSchedulingState('target', 'paused');
    assert.match((await trigger(input, 409)).detail, /paused/);
    await store.setDagSchedulingState('target', 'active');
    store.tryCreateDagRun = async () => { throw new DagRunLeaseLostError(); };
    assert.match((await trigger(input, 409)).detail, /lease/);
    store.tryCreateDagRun = async () => { throw new Error('Storage unavailable'); };
    assert.equal((await trigger(input, 500)).message, 'Storage unavailable');
    store.tryCreateDagRun = createRun;
    assert.equal((await trigger(input, 200)).status, 'created');
  } finally {
    store.tryCreateDagRun = createRun;
    await api.close();
    await store.close();
  }
});
