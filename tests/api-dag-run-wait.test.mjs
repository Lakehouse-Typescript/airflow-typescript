import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('DAG run wait streams state changes and selected results', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const source = task('source', () => [2, 4]);
  const mapped = task('mapped', (_, { value }) => value * 2, { returnsDagResult: true }).expand({ value: source.output });
  const plain = task('plain', () => ({ count: 2 }), { returnsDagResult: true });
  const loop = taskGroup('loop', () => task('step', () => 1)).loop({ maxIterations: 1, until: () => true });
  const dag = new DAG({ dagId: 'wait', tasks: [source, mapped, plain, loop] });
  const get = async (query, status = 200, run = 'run') => {
    const response = await api.app.inject({ method: 'GET', url: `/api/v2/dags/wait/dagRuns/${run}/wait?${query}`,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, response.body);
    return status === 200 ? response.body.trim().split('\n').map(JSON.parse) : response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.deepEqual(await get('interval=1'), [{ state: 'success', results: { mapped: [4, 8], plain: { count: 2 } } }]);
    assert.deepEqual(await get('interval=1&result=source'), [{ state: 'success', results: { source: [2, 4] } }]);
    assert.deepEqual(await get('interval=1&result=missing'), [{ state: 'success' }]);
    assert.deepEqual(await get('interval=1&result='), [{ state: 'success' }]);
    await get('interval=1&result=loop.step', 409);
    await get('interval=0', 422);
    await get('interval=invalid', 422);
    await get('interval=1', 404, 'missing');

    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', 'wait').where('run_id', '=', 'run').execute();
    const readRun = store.getDagRunRecord.bind(store);
    let changed;
    store.getDagRunRecord = async (...args) => {
      const record = await readRun(...args);
      if (changed === undefined) {
        changed = new Promise((resolve, reject) => setTimeout(() => {
          store.db.updateTable('dag_runs').set({ state: 'success' }).where('dag_id', '=', 'wait')
            .where('run_id', '=', 'run').execute().then(resolve, reject);
        }, 20));
      }
      return record;
    };
    const states = await get('interval=0.1&result=plain');
    await changed;
    assert.deepEqual(states, [{ state: 'running' }, { state: 'success', results: { plain: { count: 2 } } }]);

    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', 'wait').where('run_id', '=', 'run').execute();
    let polls = 0;
    store.getDagRunRecord = async (...args) => ++polls === 1 ? readRun(...args) : null;
    assert.deepEqual(await get('interval=0.01&result=plain'), [{ state: 'running' }]);
    assert.equal(polls, 2);
  } finally { await api.close(); await store.close(); }
});
