import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('DAG run wait uses the current definition when a run has no version history', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const result = task('result', () => 42, { returnsDagResult: true });
  const loop = taskGroup('loop', () => task('step', () => 1)).loop({ maxIterations: 1, until: () => true });
  const dag = new DAG({ dagId: 'legacy_wait', tasks: [result, loop] });
  const wait = (resultId) => api.app.inject({
    method: 'GET',
    url: `/api/v2/dags/${dag.dagId}/dagRuns/run/wait?interval=1&result=${resultId}`,
    headers: { authorization: 'Bearer test' },
  });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs')
      .set({ created_dag_version_id: null, execution_dag_version_id: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    for (const table of ['task_instances', 'task_instance_attempts']) {
      await store.db.updateTable(table).set({ dag_version_id: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    }
    const loopResponse = await wait('loop.step');
    assert.equal(loopResponse.statusCode, 409, loopResponse.body);
    assert.match(loopResponse.json().detail, /Cannot collect loop task "loop\.step"/);
    const resultResponse = await wait('result');
    assert.equal(resultResponse.statusCode, 200, resultResponse.body);
    assert.deepEqual(JSON.parse(resultResponse.body.trim()), { state: 'success', results: { result: 42 } });

    await store.saveDagDefinition(new DAG({ dagId: dag.dagId, tasks: [task('replacement', () => 1)] }).toDefinition());
    const links = await api.app.inject({ method: 'GET',
      url: `/api/v2/dags/${dag.dagId}/dagRuns/run/taskInstances/result/links`,
      headers: { authorization: 'Bearer test' } });
    assert.equal(links.statusCode, 404, links.body);
    assert.match(links.json().detail, /Task "result" was not found/);
  } finally {
    await api.close();
    await store.close();
  }
});
