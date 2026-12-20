import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DAG, externalTaskMarker, LocalExecutor, mappedTaskGroup, task,
} from '../dist/index.js';

test('external clears include the appropriate setup and teardown scopes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const date = new Date('2026-01-02T00:00:00Z');
  const fail = () => { throw new Error('Work failed'); };
  try {
    let crossSetup;
    const setupGroup = mappedTaskGroup('group', { value: [0, 1] }, () => {
      crossSetup = task('setup', () => 'ready').asSetup();
      return crossSetup;
    });
    const crossWork = task('work', fail).dependsOn(setupGroup);
    const crossCleanup = task('cleanup', () => 'released').dependsOn(crossWork).asTeardown({ setups: crossSetup });
    const cross = new DAG({ dagId: 'cross', tasks: [setupGroup, crossWork, crossCleanup] });
    const mappedGroup = mappedTaskGroup('group', { value: [0, 1] }, () => {
      const setup = task('setup', () => 'ready').asSetup();
      const work = task('work', ({ mapIndex }) => { if (mapIndex === 1) fail(); }).dependsOn(setup);
      return task('cleanup', () => 'released').dependsOn(work).asTeardown({ setups: setup });
    });
    const mapped = new DAG({ dagId: 'mapped', tasks: [mappedGroup] });
    const source = new DAG({ dagId: 'source', tasks: [
      externalTaskMarker('cross', { externalDagId: 'cross', externalTaskId: 'work', logicalDate: date }),
      externalTaskMarker('mapped', { externalDagId: 'mapped', externalTaskId: 'group.work', logicalDate: date }),
    ] });
    const executor = new LocalExecutor({ metadataStore: store });
    for (const dag of [cross, mapped, source]) await executor.run(dag, { runId: 'run', logicalDate: date });
    for (const taskId of ['cross', 'mapped']) {
      const instance = await store.getTaskInstance('source', 'run', taskId);
      assert.equal((await store.patchTaskInstances([], [instance], { newState: 'failed' })).state, 'updated');
    }
    const preview = async (taskId) => {
      const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/source/clearTaskInstances',
        headers: { authorization: 'Bearer test' }, payload: {
          dag_run_id: 'run', task_ids: [taskId], only_failed: true, include_dependent_dags: true,
        } });
      assert.equal(response.statusCode, 200, response.body);
      return response.json().task_instances.map((item) => [item.dag_id, item.task_id, item.map_index]).sort();
    };
    assert.deepEqual(await preview('cross'), [
      ['cross', 'work', -1], ['cross', 'cleanup', -1], ['cross', 'group.setup', 0],
      ['cross', 'group.setup', 1], ['source', 'cross', -1],
    ].sort());
    assert.deepEqual(await preview('mapped'), [
      ['mapped', 'group.work', 1], ['mapped', 'group.setup', 1], ['mapped', 'group.cleanup', 1],
      ['source', 'mapped', -1],
    ].sort());
  } finally { await api.close(); await store.close(); }
});
