import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, SchedulerService, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('static scheduling keeps a run queued when its bundle cannot be loaded', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'missing_bundle_loader', isPausedUponCreation: false, tasks: [task('work', () => 42)] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error) => errors.push(error.message) });
  try {
    await scheduler.runOnce();
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    const updateBundle = (bundle_name, bundle_version) => store.db.updateTable('dag_runs').set({ bundle_name, bundle_version })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    await updateBundle('historical', 'a'.repeat(64));
    await scheduler.runOnce();
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'queued');
    assert.ok(errors.some((message) => /requires bundle.*historical/.test(message)), JSON.stringify(errors));
    await updateBundle(null, null);
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline && (await store.getDagRun(dag.dagId, 'run')).state !== 'success') {
      await scheduler.runOnce();
      await delay(10);
    }
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).result, 42);
  } finally { await scheduler.stop(); await store.close(); }
});

test('serialized scheduling keeps invalid pinned versions queued and recovers when the version is available', {
  timeout: 30_000,
}, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dagId = 'pinned_version_errors';
  const bundleName = 'versioned';
  const first = 'a'.repeat(64);
  const second = 'b'.repeat(64);
  const errors = [];
  const readVersion = store.getDagVersionById;
  let mode = 'normal';
  const scheduler = new SchedulerService({
    metadataStore: store, useSerializedDagDefinitions: true,
    taskRunner: { runsPinnedBundleCode: true, async run() { return 'executed'; } },
    onError: (error, id, runId) => errors.push([id, runId, error.message]),
  });
  const publish = async (version, description) => {
    const bundle = { bundleName, bundleVersion: version, archive: 'archive-' + description };
    const dag = new DAG({ dagId, description, isPausedUponCreation: false, tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition(), new Date(), {
      root: '/virtual', file: '/virtual/dag.mjs', bundleName, bundleVersion: version,
    }, bundle);
  };
  try {
    await publish(first, 'first');
    await publish(second, 'second');
    await scheduler.runOnce();
    store.getDagVersionById = async function (...args) {
      const version = await readVersion.apply(this, args);
      if (mode === 'missing') return null;
      if (mode === 'mismatch') return { ...version, bundleVersion: second };
      if (mode === 'unsupported') return { ...version, versionData: { ...version.versionData, serializationVersion: 0 } };
      if (mode === 'callbacks') return { ...version, versionData: { ...version.versionData,
        tasks: version.versionData.tasks.map((item) => ({ ...item, hasOnSuccessCallback: true })) } };
      return version;
    };
    for (const [scenario, message] of [
      ['missing', /unavailable serialized DAG version/], ['mismatch', /unavailable serialized DAG version/],
      ['unsupported', /needs a current serialized DAG definition/], ['callbacks', /does not support pinned task callbacks/],
      ['legacy_missing', /unavailable serialized bundle definition/], ['inconsistent', /inconsistent serialized DAG version/],
    ]) {
      const runId = scenario;
      await createManualDagRun(store, { dagId, runId, logicalDate: null, bundleVersion: first, triggeredBy: 'cli' });
      if (scenario === 'legacy_missing' || scenario === 'inconsistent') {
        const fields = scenario === 'legacy_missing'
          ? { created_dag_version_id: null, execution_dag_version_id: null, bundle_version: 'c'.repeat(64) }
          : { bundle_name: 'other', bundle_version: null, bundle_versioning_disabled: 1 };
        await store.db.updateTable('dag_runs').set(fields).where('dag_id', '=', dagId).where('run_id', '=', runId).execute();
      }
      mode = scenario;
      await scheduler.runOnce();
      assert.equal((await store.getDagRun(dagId, runId)).state, 'queued');
      assert.ok(errors.some(([id, run, detail]) => id === dagId && run === runId && message.test(detail)),
        JSON.stringify(errors));
      await store.setDagRunState(dagId, runId, 'failed', []);
      mode = 'normal';
    }
    await createManualDagRun(store, { dagId, runId: 'recovered', logicalDate: null, bundleVersion: first, triggeredBy: 'cli' });
    await scheduler.runOnce();
    for (let attempt = 0; attempt < 300 && (await store.getDagRun(dagId, 'recovered')).state !== 'success'; attempt++) {
      await delay(20);
    }
    assert.equal((await store.getDagRun(dagId, 'recovered')).state, 'success');
    assert.equal((await store.getTaskInstance(dagId, 'recovered', 'work')).result, 'executed');
  } finally {
    store.getDagVersionById = readVersion;
    await scheduler.stop();
    await store.close();
  }
});

test('live scheduling requires the matching DAG version before admitting a run', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'live_version_errors', isPausedUponCreation: false, tasks: [task('work', () => 42)] });
  const errors = [];
  const readVersion = store.getDagVersionById;
  let mode = 'normal';
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error, id, runId) => errors.push([id, runId, error.message]) });
  try {
    await scheduler.runOnce();
    store.getDagVersionById = async function (...args) {
      const version = await readVersion.apply(this, args);
      if (mode === 'missing') return null;
      if (mode === 'mismatch') return { ...version, versionData: { ...version.versionData, description: 'different' } };
      return version;
    };
    for (const [scenario, message] of [
      ['missing', /unavailable DAG version/], ['mismatch', /requires DAG version/],
    ]) {
      await createManualDagRun(store, { dagId: dag.dagId, runId: scenario, logicalDate: null, triggeredBy: 'cli' });
      mode = scenario;
      await scheduler.runOnce();
      assert.equal((await store.getDagRun(dag.dagId, scenario)).state, 'queued');
      assert.ok(errors.some(([id, run, detail]) => id === dag.dagId && run === scenario && message.test(detail)),
        JSON.stringify(errors));
      await store.setDagRunState(dag.dagId, scenario, 'failed', []);
      mode = 'normal';
    }
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'recovered', logicalDate: null, triggeredBy: 'cli' });
    await scheduler.runOnce();
    for (let attempt = 0; attempt < 300 && (await store.getDagRun(dag.dagId, 'recovered')).state !== 'success'; attempt++) {
      await delay(20);
    }
    assert.equal((await store.getDagRun(dag.dagId, 'recovered')).state, 'success');
    assert.equal((await store.getTaskInstance(dag.dagId, 'recovered', 'work')).result, 42);
  } finally {
    store.getDagVersionById = readVersion;
    await scheduler.stop();
    await store.close();
  }
});
