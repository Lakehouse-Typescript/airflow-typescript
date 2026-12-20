import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup,
} from '../dist/index.js';
import { encodeStoredTaskId } from '../dist/storage/task-identity.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} pages task instances and filters XComs and large task selections`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const dagId = 'task_query_' + randomUUID();
    const many = (value) => [...Array.from({ length: 100 }, (_, index) => 'missing_' + index), value];
    try {
      const loop = taskGroup('loop', () => task('step', ({ loop }) => loop.index)).loop({ maxIterations: 2 });
      const mapped = task('mapped', ({ xcom, mapIndex }, { value }) => {
        xcom.push('alpha_first', value);
        xcom.push('beta_second', mapIndex);
        return value;
      }).expand({ value: ['a', 'b'] });
      await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId, tasks: [loop, mapped] }), { runId: 'run' });

      const all = await store.listTaskInstances(dagId, 'run');
      const page = await store.listTaskInstancesPage(dagId, 'run', { limit: 2, offset: 1 });
      assert.equal(page.totalEntries, all.length);
      assert.equal(page.items.length, 2);
      assert.equal((await store.listTaskInstancesPage(dagId, 'run', { limit: 0 })).items.length, 0);
      assert.equal((await store.listTaskInstancesPage(dagId, 'missing')).totalEntries, 0);

      const steps = all.filter((item) => item.taskId === 'loop.step').sort((a, b) => a.regionIndex - b.regionIndex);
      assert.equal(steps.length, 2);
      const encoded = encodeStoredTaskId(steps[0].taskId, steps[0].regionId, steps[0].regionIndex);
      const selection = { dagIds: many(dagId), dagRunIds: many('run'), taskIds: many(encoded), states: Array(101).fill('success') };
      assert.deepEqual((await store.listTaskInstancesBatch(selection)).map((item) => item.regionIndex), [steps[0].regionIndex]);
      const logical = { ...selection, taskIds: many('loop.step') };
      assert.equal(await store.countTaskInstancesBatch(logical), 2);
      const visited = [];
      await store.visitTaskInstanceSummariesBatch(logical, (item) => visited.push(item.regionIndex));
      assert.deepEqual(visited.sort(), steps.map((item) => item.regionIndex));
      assert.equal(await store.countTaskInstancesBatch({ taskIds: [] }), 0);

      const xcoms = (options) => store.listTaskXComEntries(dagId, 'run', 'mapped', options);
      assert.equal((await xcoms({ keyPattern: 'alpha|beta' })).totalEntries, 4);
      assert.equal((await xcoms({ keyPrefixPattern: 'alpha_|beta_' })).totalEntries, 4);
      assert.equal((await xcoms({ key: 'alpha_first' })).totalEntries, 2);
      const filtered = await xcoms({ mapIndex: 1, keyPattern: 'alpha|beta', limit: 1, offset: 1 });
      assert.equal(filtered.totalEntries, 2);
      assert.deepEqual(filtered.items.map((item) => [item.key, item.mapIndex]), [['beta_second', 1]]);
      await assert.rejects(xcoms({ mapIndex: -2 }), /map index/);
      await assert.rejects(xcoms({ keyPattern: 'a'.repeat(2001) }), /2000/);
      const response = await api.app.inject({ method: 'GET',
        url: `/api/v2/dags/${dagId}/dagRuns/run/taskInstances/mapped/xcomEntries?xcom_key_pattern=alpha%7Cbeta&map_index=1`,
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, 200, response.body);
      assert.equal(response.json().total_entries, 2);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await api.close(); await store.close(); }
    }
  });
}
