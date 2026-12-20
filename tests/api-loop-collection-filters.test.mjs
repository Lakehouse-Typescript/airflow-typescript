import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('task collection filters loop passes, display names and teams', { timeout: 60_000 }, async () => {
  const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const list = async (query, dagId = 'loop_filters', runId = 'run') => {
    const response = await api.app.inject({ method: 'GET',
      url: '/api/v2/dags/' + dagId + '/dagRuns/' + runId + '/taskInstances?' + new URLSearchParams(query),
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, 200, response.body);
    return response.json().task_instances;
  };
  try {
    await store.syncTeams(['analytics', 'finance']);
    const loop = taskGroup('loop', () => task('work', () => 1, { taskDisplayName: 'Loop report' }))
      .loop({ maxIterations: 2, until: ({ index }) => index === 2 });
    const dag = new DAG({ dagId: 'loop_filters', teamName: 'analytics', isPausedUponCreation: false,
      tasks: [loop, task('plain', () => 2, { taskDisplayName: 'Plain report' })] });
    const executor = new LocalExecutor({ metadataStore: store });
    const bundle = { bundleName: 'analytics_bundle', bundleVersion: 'a'.repeat(64), archive: 'archive', teamName: 'analytics' };
    await store.saveDagDefinition(dag.toDefinition(), new Date(), {
      root: '/virtual', file: '/virtual/dag.mjs', bundleName: bundle.bundleName, bundleVersion: bundle.bundleVersion,
    }, bundle);
    const { record } = await createManualDagRun(store, {
      dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli',
    });
    await executor.runPersisted(dag, record);
    await executor.run(new DAG({ dagId: 'unowned', isPausedUponCreation: false,
      tasks: [task('plain', () => 1)] }), { runId: 'run' });

    const pass = await list({ loop_id: 'loop', iteration: '2', task_group_id: 'loop' });
    assert.ok(pass.length > 0);
    assert.ok(pass.every((item) => item.loop_iteration === 2));
    assert.equal((await list({ loop_id: 'missing' })).length, 0);
    assert.equal((await list({ loop_id: 'loop', iteration: '99' })).length, 0);
    assert.equal((await list({ task_group_id: 'missing' })).length, 0);
    assert.ok((await list({ task_display_name_pattern: 'Loop report' })).every((item) => item.task_id === 'loop.work'));
    assert.equal((await list({ task_display_name_prefix_pattern: 'Absent' })).length, 0);
    assert.ok((await list({ teams: 'analytics' })).length > 0);
    assert.equal((await list({ teams: 'finance' })).length, 0);
    assert.equal((await list({ teams: 'analytics' }, 'unowned')).length, 0);
  } finally {
    await api.close();
    await store.close();
    if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
  }
});
