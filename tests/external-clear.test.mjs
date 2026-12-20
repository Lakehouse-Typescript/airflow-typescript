import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, externalTaskMarker, LocalExecutor, task } from '../dist/index.js';
import { declaredExternalClearTarget, reportedExternalClearTarget, resolveExternalClearTarget } from '../dist/external-clear.js';

test('external task markers require a positive recursion depth', () => {
  for (const recursionDepth of [0, -1, 1.5]) {
    assert.throws(() => externalTaskMarker('marker', { recursionDepth }), /recursion depth/);
  }
});

test('external clears follow literal and reported targets across DAGs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const executor = new LocalExecutor({ metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const restricted = new AirflowApiServer({ metadataStore: store, logger: false, authManager: {
    authenticate: () => ({ username: 'reader' }),
    authorizeRequest: (_, request) => !(request.method === 'POST' && request.params.dag_id === 'middle'),
  } });
  const date = '2026-01-02T00:00:00.000Z';
  const sourceDate = '2026-01-01T00:00:00.000Z';
  const request = async (server, dagId, taskId, expected = 200) => {
    const response = await server.app.inject({ method: 'POST', url: `/api/v2/dags/${dagId}/clearTaskInstances`,
      headers: { authorization: 'Bearer test' }, payload: {
        dag_run_id: 'run', task_ids: [taskId], only_failed: false, include_dependent_dags: true, dry_run: true,
      } });
    assert.equal(response.statusCode, expected, response.body);
    return response.json();
  };
  try {
    const leafRoot = task('root', () => 1);
    const leaf = new DAG({ dagId: 'leaf', tasks: [leafRoot, task('child', () => 2).dependsOn(leafRoot)] });
    const middleRoot = externalTaskMarker('root', { externalDagId: 'leaf', externalTaskId: 'root' });
    const middle = new DAG({ dagId: 'middle', tasks: [middleRoot, task('child', () => 3).dependsOn(middleRoot)] });
    const source = new DAG({ dagId: 'source', params: { destination: 'middle' }, tasks: [
      externalTaskMarker('literal', { externalDagId: 'middle', externalTaskId: 'root', logicalDate: new Date(date) }),
      externalTaskMarker('rendered', { externalDagId: '{{ params.destination }}', externalTaskId: 'root', logicalDate: date }),
      externalTaskMarker('limited', { externalDagId: 'middle', externalTaskId: 'root', logicalDate: date, recursionDepth: 1 }),
    ] });
    for (const [dag, logicalDate] of [[leaf, date], [middle, date], [source, sourceDate]]) {
      const result = await executor.run(dag, { runId: 'run', logicalDate: new Date(logicalDate) });
      assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances));
    }
    for (const id of ['literal', 'rendered']) {
      const preview = await request(api, 'source', id);
      assert.deepEqual(preview.task_instances.map((item) => `${item.dag_id}/${item.task_id}`).sort(),
        [`source/${id}`, 'middle/root', 'middle/child', 'leaf/root', 'leaf/child'].sort());
      assert.equal(preview.total_entries, 5);
    }
    assert.equal((await request(restricted, 'source', 'literal')).total_entries, 1);
    assert.match((await request(api, 'source', 'limited', 400)).detail, /more than 1 levels/);
    const cleared = await api.app.inject({ method: 'POST', url: '/api/v2/dags/source/clearTaskInstances',
      headers: { authorization: 'Bearer test' }, payload: {
        dag_run_id: 'run', task_ids: ['literal'], only_failed: false, include_dependent_dags: true, dry_run: false,
      } });
    assert.equal(cleared.statusCode, 200, cleared.body);
    assert.equal((await store.getTaskInstance('leaf', 'run', 'child', -1)).state, 'none');
    assert.equal((await store.getTaskInstance('source', 'run', 'rendered', -1)).state, 'success');
  } finally { await restricted.close(); await api.close(); await store.close(); }
});

test('external clear targets validate identifiers, dates and stored results', () => {
  const date = new Date('2026-01-01T00:00:00Z');
  const args = { externalDagId: 'other', externalTaskId: 'task' };
  assert.equal(resolveExternalClearTarget(args, 2, null), null);
  assert.deepEqual(resolveExternalClearTarget(args, 2, date), {
    dagId: 'other', taskId: 'task', logicalDate: date.toISOString(), recursionDepth: 2,
  });
  assert.throws(() => resolveExternalClearTarget({ ...args, externalTaskId: '' }, 2, date), /identifier/);
  assert.throws(() => resolveExternalClearTarget(args, 0, date), /recursion depth/);
  assert.equal(reportedExternalClearTarget({ ...args, recursionDepth: 1 }), null);
  assert.equal(reportedExternalClearTarget({ dagId: 'other', taskId: '', logicalDate: date.toISOString(), recursionDepth: 1 }), null);
  assert.equal(declaredExternalClearTarget({ externalClearMarkerDepth: undefined }, date), null);
  assert.equal(declaredExternalClearTarget({ externalClearMarkerDepth: 1, mappingInputs: [{}] }, date), undefined);
});

test('declared external clear targets defer invalid literal values to execution', () => {
  const date = new Date('2026-01-01T00:00:00Z');
  const marker = externalTaskMarker('marker', {
    externalDagId: 'other', externalTaskId: 'work', logicalDate: 'invalid-date',
  });
  const definition = new DAG({ dagId: 'source', tasks: [marker] }).toDefinition().tasks[0];
  assert.equal(declaredExternalClearTarget(definition, date), undefined);
  assert.equal(declaredExternalClearTarget({ ...definition,
    partialArguments: { ...definition.partialArguments, externalDagId: '{{ params.target }}' } }, date), undefined);
});

test('clearing a failed external marker without a successful report stays local', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    const marker = externalTaskMarker('marker', {
      externalDagId: 'other', externalTaskId: 'work', logicalDate: 'invalid-date',
    });
    const dag = new DAG({ dagId: 'source', tasks: [marker] });
    const run = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(run.taskInstances[0].state, 'failed');
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/source/clearTaskInstances',
      headers: { authorization: 'Bearer test' }, payload: {
        dag_run_id: 'run', task_ids: ['marker'], only_failed: true, include_dependent_dags: true, dry_run: true,
      } });
    assert.equal(response.statusCode, 200, response.body);
    assert.deepEqual(response.json().task_instances.map((item) => [item.dag_id, item.task_id]), [['source', 'marker']]);
  } finally { await api.close(); await store.close(); }
});
