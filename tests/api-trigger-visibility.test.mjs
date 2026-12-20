import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  AirflowApiServer, asset, AssetWatcher, createSqliteMetadataStore, DAG, eventTrigger, LocalExecutor, task,
} from '../dist/index.js';

test('trigger lists and logs follow access to their DAG, task and asset', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const admin = new AirflowApiServer({ metadataStore: store, apiToken: 'admin', logger: false });
  const reader = new AirflowApiServer({ metadataStore: store, logger: false, authManager: {
    authenticate: () => ({ username: 'reader' }),
    authorizeRequest: (_, request) => !request.path.startsWith('/api/v2/dags/hidden') &&
      !request.path.includes('/logs/'),
  } });
  const assetReader = new AirflowApiServer({ metadataStore: store, logger: false, authManager: {
    authenticate: () => ({ username: 'reader' }),
    authorizeRequest: (_, request) => !request.path.startsWith('/api/v2/assets/'),
  } });
  const get = async (api, path, status = 200) => {
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/' + path,
      headers: { authorization: 'Bearer admin' } });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  try {
    const source = asset('test://shared-trigger', {
      watchers: [new AssetWatcher('watch', eventTrigger('example.watch'))],
    });
    await store.registerAssets([source.toDefinition()]);
    const executor = new LocalExecutor({ metadataStore: store });
    for (const dagId of ['visible', 'hidden']) {
      const dag = new DAG({ dagId, schedule: source, tasks: [
        task('wait', (context) => context.defer({ type: 'example.wait', args: {} })),
      ] });
      await executor.run(dag, { runId: 'run' });
      await store.planDagRunDeadlines(dagId, 'run', new Date(), [{ name: 'alert',
        reference: { kind: 'dagrun_queued_at' }, intervalMs: 0, callbackKind: 'async',
        queue: 'default', deadlineAt: new Date(0), state: 'pending' }]);
    }
    await store.syncAssetWatcherDefinitions([source.toDefinition()]);
    const owner = randomUUID();
    await store.heartbeatComponent({ instanceId: owner, component: 'triggerer', hostname: 'worker' });
    for (const dagId of ['visible', 'hidden']) {
      await store.claimDagRunDeadline(dagId, 'run', 'alert', owner, new Date(), new Date(Date.now() + 60_000));
    }

    const all = (await get(admin, 'triggers')).triggers;
    assert.equal(all.filter((trigger) => trigger.kind === 'task').length, 2);
    assert.equal(all.filter((trigger) => trigger.kind === 'callback').length, 2);
    const watcher = all.find((trigger) => trigger.kind === 'asset_watcher');
    const visibleTask = all.find((trigger) => trigger.task_instance?.dag_id === 'visible');
    const hiddenTask = all.find((trigger) => trigger.task_instance?.dag_id === 'hidden');
    const hiddenCallback = all.find((trigger) => trigger.callback?.dag_id === 'hidden');
    assert.deepEqual(watcher.asset_watchers[0].scheduled_dag_ids.sort(), ['hidden', 'visible']);

    const visible = (await get(reader, 'triggers')).triggers;
    assert.equal(visible.length, 3);
    assert.deepEqual(visible.find((trigger) => trigger.id === watcher.id).asset_watchers[0].scheduled_dag_ids, ['visible']);
    assert.equal((await get(reader, 'triggers?scheduled_dag_id=hidden')).total_entries, 0);
    assert.equal((await get(reader, 'triggers?scheduled_dag_id=visible')).total_entries, 1);
    await get(reader, 'triggers/' + hiddenTask.id, 404);
    await get(reader, 'triggers/' + hiddenCallback.id, 404);
    await get(reader, 'triggers/' + visibleTask.id);
    await get(reader, 'triggers/' + visibleTask.id + '/logs', 404);
    await get(assetReader, 'triggers/' + watcher.id, 404);
    assert.equal((await get(assetReader, 'triggers?kind=asset_watcher')).total_entries, 0);
  } finally {
    await assetReader.close(); await reader.close(); await admin.close(); await store.close();
  }
});
