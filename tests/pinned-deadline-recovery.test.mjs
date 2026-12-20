import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DagDirectorySource, DagProcessorService,
} from '../dist/index.js';
import { createPinnedDeadlineResolver } from '../dist/deadline-callback-resolver.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('pinned deadline callbacks recover from unavailable bundles and failed execution', { timeout: 120_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-deadline-recovery-'));
  const root = join(directory, 'dags');
  const store = createSqliteMetadataStore(':memory:');
  const processor = new DagProcessorService({ metadataStore: store,
    dagSource: new DagDirectorySource({ rootDir: root, bundleName: 'recovery', bundleCacheDir: join(directory, 'source') }) });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const snapshot = store.getDagBundleSnapshot.bind(store);
  const getVersion = store.getDagVersionById.bind(store);
  const getRun = store.getDagRunRecord.bind(store);
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { AsyncCallback, DAG, DeadlineAlert, DeadlineReference, SyncCallback, task }
        from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      const reference = DeadlineReference.FIXED_DATETIME(new Date(0));
      export const dag = new DAG({ dagId: 'recovery', tasks: [task('work', () => 1)], deadline: [
        new DeadlineAlert({ name: 'async', reference, intervalMs: 0, callback: new AsyncCallback(() => { throw new Error('callback failed'); }, { queue: 'alerts' }) }),
        new DeadlineAlert({ name: 'sync', reference, intervalMs: 0, callback: new SyncCallback(() => {}) }),
      ] });
    `);
    await processor.runOnce();
    assert.deepEqual((await store.listDagImportErrors()).items, []);
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/recovery/dagRuns',
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null } });
    assert.equal(response.statusCode, 200, response.body);
    const resolve = createPinnedDeadlineResolver({ metadataStore: store, bundleCacheDir: join(directory, 'cache') });
    const deadline = { dagId: 'recovery', runId: 'run', name: 'async', deadlineAt: new Date(0), queue: 'fallback' };
    const invoke = (execution, signal = new AbortController().signal) =>
      execution.callbackRunner({ context: execution.context }, signal);
    assert.equal(await resolve({ ...deadline, runId: 'absent' }), null);
    for (const name of ['missing', 'sync']) {
      const unavailable = await resolve({ ...deadline, name });
      assert.equal(unavailable.callback.queue, 'fallback');
      await assert.rejects(invoke(unavailable), /asynchronous deadline callback is unavailable/);
    }
    store.getDagVersionById = async (...args) => {
      const version = await getVersion(...args);
      return { ...version, bundleVersion: 'inconsistent' };
    };
    await assert.rejects(invoke(await resolve(deadline)), /version is unavailable or inconsistent/);
    store.getDagVersionById = getVersion;
    let reads = 0;
    store.getDagBundleSnapshot = async (...args) => ++reads === 1 ? null : await snapshot(...args);
    const execution = await resolve(deadline);
    assert.equal(execution.callback.queue, 'alerts');
    const controller = new AbortController();
    controller.abort(new Error('cancelled'));
    await assert.rejects(invoke(execution, controller.signal), /cancelled/);
    assert.equal(reads, 0);
    await assert.rejects(invoke(execution), /bundle is unavailable/);
    await assert.rejects(invoke(execution), /callback failed/);
    await assert.rejects(invoke(execution), /callback failed/);
    assert.equal(reads, 3);
    store.getDagRunRecord = async (...args) => {
      const record = await getRun(...args);
      return { ...record, dagRun: { ...record.dagRun, createdDagVersionId: null, executionDagVersionId: null } };
    };
    const legacy = await resolve(deadline);
    assert.equal(legacy.callback.queue, 'alerts');
  } finally {
    store.getDagBundleSnapshot = snapshot;
    store.getDagVersionById = getVersion;
    store.getDagRunRecord = getRun;
    await processor.stop();
    await api.close();
    await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
