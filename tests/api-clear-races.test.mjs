import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('DAG run clear reports concurrent changes and preserves stored state', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const clearLatest = store.clearDagRunToLatestVersion;
  const clearTasks = store.clearTaskInstances;
  const getRecord = store.getDagRunRecord;
  const clear = async (body, status) => {
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/clear_race/dagRuns/run/clear',
      headers: { authorization: 'Bearer test' }, payload: body });
    assert.equal(response.statusCode, status, JSON.stringify(body) + ': ' + response.body);
    return response.json();
  };
  try {
    const group = taskGroup('loop', () => task('work', () => 1)).loop({ maxIterations: 1, until: () => true });
    const dag = new DAG({ dagId: 'clear_race', tasks: [group] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    for (const [outcome, status] of [['not_found', 404], ['conflict', 409]]) {
      store.clearDagRunToLatestVersion = async () => outcome;
      await clear({ only_new: true, dry_run: false }, status);
      store.clearTaskInstances = async (targets) => {
        assert.ok(targets.some((target) => target.loopGroupId === 'loop' && target.loopTaskIds.includes('loop.work')));
        return { state: outcome, taskInstances: [] };
      };
      await clear({ dry_run: false }, status);
    }
    store.clearTaskInstances = async () => ({ state: 'pending', taskInstances: [] });
    await clear({ dry_run: false }, 202);
    let reads = 0;
    store.getDagRunRecord = async function (...args) {
      return ++reads === 1 ? await getRecord.apply(this, args) : null;
    };
    await clear({ dry_run: false }, 404);
    store.getDagRunRecord = getRecord;
    assert.equal((await store.getDagRun('clear_race', 'run')).state, 'success');
  } finally {
    store.clearDagRunToLatestVersion = clearLatest;
    store.clearTaskInstances = clearTasks;
    store.getDagRunRecord = getRecord;
    await api.close(); await store.close();
  }
});
