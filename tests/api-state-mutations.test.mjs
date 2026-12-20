import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('manual task changes clear failed descendants and reset their run', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const a = task('a', () => 1);
  const b = task('b', () => 2).dependsOn(a);
  const c = task('c', () => 3).dependsOn(b);
  const dag = new DAG({ dagId: 'chain', tasks: [a, b, c] });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, expected = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, expected, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  const root = 'dags/chain/dagRuns/run';
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const last = await store.getTaskInstance('chain', 'run', 'c', -1);
    assert.equal((await store.patchTaskInstances([], [last], { newState: 'failed' })).state, 'updated');
    assert.equal((await store.patchTaskInstances([], [last], { newState: 'skipped' })).state, 'conflict');
    assert.equal((await store.patchTaskInstances([], [], {})).state, 'updated');
    await assert.rejects(store.patchTaskInstances([last], [], { note: 'x'.repeat(1001) }), RangeError);
    await assert.rejects(store.patchTaskInstances([], [last]), TypeError);
    const firstPath = root + '/taskInstances/a';
    const dry = await request('PATCH', firstPath + '/dry_run', { new_state: 'skipped', include_downstream: true });
    assert.equal(dry.total_entries, 3);
    assert.equal((await store.getTaskInstance('chain', 'run', 'a', -1)).state, 'success');
    await request('PATCH', firstPath + '?update_mask=note', { note: 'Reviewed', new_state: 'skipped' });
    assert.equal((await store.getTaskInstance('chain', 'run', 'a', -1)).note, 'Reviewed');
    assert.equal((await store.getTaskInstance('chain', 'run', 'a', -1)).state, 'success');
    await request('PATCH', firstPath, { new_state: 'skipped' });
    assert.equal((await store.getTaskInstance('chain', 'run', 'a', -1)).state, 'skipped');
    assert.equal((await store.getTaskInstance('chain', 'run', 'c', -1)).state, 'none');
    assert.equal((await store.getDagRun('chain', 'run')).state, 'queued');
    await request('PATCH', firstPath, { new_state: 'skipped' }, 409);
    await request('PATCH', root + '/taskInstances/missing', { note: 'x' }, 404);
    await request('POST', 'dags/chain/clearTaskInstances', { dag_run_id: 'run', task_ids: ['missing'] }, 400);
    await request('POST', 'dags/chain/clearTaskInstances', { dag_run_id: 'run', only_failed: true, only_running: true }, 400);
    const preview = await request('POST', 'dags/chain/clearTaskInstances', {
      dag_run_id: 'run', task_ids: ['a'], include_downstream: true, only_failed: false, dry_run: true,
    });
    assert.equal(preview.total_entries, 3);
    const cleared = await request('POST', 'dags/chain/clearTaskInstances', {
      dag_run_id: 'run', task_ids: ['a'], include_downstream: true, only_failed: false,
      dry_run: false, note: 'Rerun',
    });
    assert.equal(cleared.total_entries, 3);
    assert.ok((await store.listTaskInstances('chain', 'run')).every((item) => item.state === 'none'));
    const current = await store.getTaskInstance('chain', 'run', 'c', -1);
    assert.equal(await store.deleteTaskInstance({ ...current, tryNumber: current.tryNumber + 1 }), 'conflict');
    assert.equal(await store.deleteTaskInstance(current), 'deleted');
    assert.equal(await store.deleteTaskInstance(current), 'not_found');
  } finally { await api.close(); await store.close(); }
});

test('DAG run state changes resolve unfinished tasks and validate transitions', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'states', tasks: [task('one', () => 1), task('two', () => 2)] });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, expected = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, expected, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const definition = (await store.getDagDefinitionRecord('states')).definition.tasks;
    assert.equal(await store.setDagRunState('states', 'missing', 'failed', definition), 'not_found');
    await assert.rejects(store.setDagRunState('states', 'run', 'running', definition), TypeError);
    await assert.rejects(store.setDagRunState('states', 'run', 'success', definition, new Date(), { timedOut: true }), TypeError);
    assert.equal(await store.setDagRunState('states', 'run', 'failed', definition, new Date(), { timedOut: true }), 'conflict');
    const run = await store.getDagRun('states', 'run');
    await store.recordDagRunState({ ...run, state: 'running', endDate: null }, {
      type: 'dag_run_state', dagId: 'states', runId: 'run', state: 'running', timestamp: new Date(),
    });
    const one = await store.getTaskInstance('states', 'run', 'one', -1);
    await store.saveTaskInstance({ ...one, state: 'running' });
    assert.equal(await store.setDagRunState('states', 'run', 'failed', definition, new Date(), { timedOut: true }), 'updated');
    assert.equal((await store.getTaskInstance('states', 'run', 'one', -1)).state, 'skipped');
    const two = await store.getTaskInstance('states', 'run', 'two', -1);
    await store.saveTaskInstance({ ...two, state: 'none' });
    const updated = await request('PATCH', 'dags/states/dagRuns/run', { state: 'success', note: 'Reviewed' });
    assert.equal(updated.state, 'success');
    assert.equal((await store.getTaskInstance('states', 'run', 'two', -1)).state, 'skipped');
    assert.equal((await request('PATCH', 'dags/states/dagRuns/run?update_mask=note', { state: 'failed', note: 'Done' })).state, 'success');
    assert.equal((await request('PATCH', 'dags/states/dagRuns/run', { state: 'queued' })).state, 'queued');
    await request('POST', 'dags/states/clearDagRuns', { only_new: true, only_failed: true }, 422);
    const preview = await request('POST', 'dags/states/clearDagRuns', { dag_runs: [{ dag_run_id: 'run' }], dry_run: true });
    assert.equal(preview.total_entries, 2);
    await request('POST', 'dags/states/clearDagRuns', { dag_runs: [{ dag_run_id: 'run' }], dry_run: false });
    const cleared = await request('POST', 'dags/states/clearPartitions', { run_id: 'run', clear_task_instances: true });
    assert.equal(cleared.dry_run, true);
  } finally { await api.close(); await store.close(); }
});
