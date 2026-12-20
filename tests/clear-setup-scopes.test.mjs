import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, mappedTaskGroup, task,
} from '../dist/index.js';
import { createTaskInstanceId } from '../dist/task-instance-id.js';

async function preview(store, dagId, taskId, mapIndex) {
  const instance = await store.getTaskInstance(dagId, 'run', taskId, mapIndex);
  assert.equal(instance.state, 'failed');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    const response = await api.app.inject({
      method: 'POST', url: `/api/v2/dags/${dagId}/clearTaskInstances`,
      headers: { authorization: 'Bearer test' },
      payload: { dag_run_id: 'run', task_instance_ids: [createTaskInstanceId(instance)], only_failed: true },
    });
    assert.equal(response.statusCode, 200, response.body);
    return response.json().task_instances.map((item) => [item.task_id, item.map_index]).sort();
  } finally { await api.close(); }
}

test('clearing a failed mapped group task includes setup and teardown for its index', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const group = mappedTaskGroup('group', { value: [0, 1] }, () => {
      const setup = task('setup', () => 'ready').asSetup();
      const work = task('work', ({ mapIndex }) => {
        if (mapIndex === 1) throw new Error('Work failed');
      }).dependsOn(setup);
      return task('cleanup', () => 'released').dependsOn(work).asTeardown({ setups: setup });
    });
    const dag = new DAG({ dagId: 'same_scope', tasks: [group] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.deepEqual(await preview(store, dag.dagId, 'group.work', 1),
      [['group.cleanup', 1], ['group.setup', 1], ['group.work', 1]]);
  } finally { await store.close(); }
});

test('clearing work outside a mapped setup includes every setup instance', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    let setup;
    const group = mappedTaskGroup('group', { value: [0, 1] }, () => {
      setup = task('setup', () => 'ready').asSetup();
      return setup;
    });
    const work = task('work', () => { throw new Error('Work failed'); }).dependsOn(group);
    const cleanup = task('cleanup', () => 'released').dependsOn(work).asTeardown({ setups: setup });
    const dag = new DAG({ dagId: 'cross_scope', tasks: [group, work, cleanup] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.deepEqual(await preview(store, dag.dagId, 'work', -1),
      [['cleanup', -1], ['group.setup', 0], ['group.setup', 1], ['work', -1]]);
  } finally { await store.close(); }
});

test('clearing work restores both shared setup scopes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const first = task('first_setup', () => 'ready').asSetup();
  const second = task('second_setup', () => 'ready').asSetup();
  const work = task('work', () => { throw new Error('Work failed'); }).dependsOn(first, second);
  const cleanup = task('cleanup', () => 'released').dependsOn(work).asTeardown({ setups: [first, second] });
  const dag = new DAG({ dagId: 'shared_setup', tasks: [first, second, work, cleanup] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.deepEqual(await preview(store, dag.dagId, 'work', -1),
      [['cleanup', -1], ['first_setup', -1], ['second_setup', -1], ['work', -1]]);
  } finally { await store.close(); }
});

test('clearing multiple failed mapped tasks includes their matching setup and teardown indices', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const group = mappedTaskGroup('group', { value: [0, 1, 2] }, () => {
    const setup = task('setup', () => 'ready').asSetup();
    const work = task('work', ({ mapIndex }) => {
      if (mapIndex !== 1) throw new Error('Work failed');
    }).dependsOn(setup);
    return task('cleanup', () => 'released').dependsOn(work).asTeardown({ setups: setup });
  });
  const dag = new DAG({ dagId: 'multiple_scopes', tasks: [group] });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const response = await api.app.inject({
      method: 'POST', url: `/api/v2/dags/${dag.dagId}/clearTaskInstances`,
      headers: { authorization: 'Bearer test' },
      payload: { dag_run_id: 'run', task_ids: [['group.work', 0], ['group.work', 2]], only_failed: true },
    });
    assert.equal(response.statusCode, 200, response.body);
    assert.deepEqual(response.json().task_instances.map((item) => [item.task_id, item.map_index]).sort(), [
      ['group.cleanup', 0], ['group.cleanup', 2], ['group.setup', 0], ['group.setup', 2],
      ['group.work', 0], ['group.work', 2],
    ]);
  } finally { await api.close(); await store.close(); }
});
