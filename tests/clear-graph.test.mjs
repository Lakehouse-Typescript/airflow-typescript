import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} clears dependencies from the run graph in each direction`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'clear_graph_' + randomUUID();
    const root = task('root', () => 1);
    const selected = task('selected', () => 2).dependsOn(root);
    const sibling = task('sibling', () => 3).dependsOn(root);
    const child = task('child', () => 4).dependsOn(selected);
    const original = new DAG({ dagId, tasks: [root, selected, sibling, child] });
    const newRoot = task('new_root', () => 5);
    const newSelected = task('selected', () => 6).dependsOn(newRoot);
    const latest = new DAG({ dagId, tasks: [newRoot, newSelected] });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const request = (payload) => api.app.inject({
      method: 'POST', url: `/api/v2/dags/${dagId}/clearTaskInstances`,
      headers: { authorization: 'Bearer test' },
      payload: { dag_run_id: 'run', task_ids: ['selected'], only_failed: false, ...payload },
    });
    try {
      await new LocalExecutor({ metadataStore: store }).run(original, { runId: 'run' });
      const originalVersion = (await store.getDagRun(dagId, 'run')).createdDagVersionId;
      await store.saveDagDefinition(latest.toDefinition());
      const latestVersion = (await store.getDagDefinitionRecord(dagId)).versionNumber;
      assert.equal(latestVersion, 2);
      for (const runOnLatest of [false, true]) {
        const response = await request({
          include_upstream: true, include_downstream: true, run_on_latest_version: runOnLatest, dry_run: true,
        });
        assert.equal(response.statusCode, 200, response.body);
        assert.deepEqual(response.json().task_instances.map((item) => item.task_id).sort(),
          ['child', 'root', 'selected']);
      }
      const cleared = await request({ run_on_latest_version: false, dry_run: false });
      assert.equal(cleared.statusCode, 200, cleared.body);
      assert.equal((await store.getDagRun(dagId, 'run')).createdDagVersionId, originalVersion);
      const upgraded = await request({ run_on_latest_version: true, dry_run: false });
      assert.equal(upgraded.statusCode, 200, upgraded.body);
      assert.equal((await store.getDagRun(dagId, 'run')).createdDagVersionId, (await store.getDagVersion(dagId, 2)).id);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await api.close(); await store.close(); }
    }
  });
}
