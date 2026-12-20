import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, SchedulerService, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('scheduler retries missing pinned bundles and reuses loaded versions', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const now = new Date();
  const due = new Date(now.getTime() - 1_000);
  const root = '/virtual/versioned';
  const snapshots = ['a', 'b'].map((version) => {
    const dag = new DAG({ dagId: 'versioned', description: version, isPausedUponCreation: false,
      tasks: [task('work', () => version)] });
    const bundle = { bundleName: 'versioned_bundle', bundleVersion: version.repeat(64), archive: 'archive_' + version };
    return { sourceRoot: root, filePaths: [root + '/dag.ts'], bundle,
      dags: [{ dag, sourceFile: root + '/dag.ts', parsedAt: now }] };
  });
  let current = 0;
  let available = false;
  let loads = 0;
  const errors = [];
  const readBundle = store.getDagBundleSnapshot;
  store.getDagBundleSnapshot = async function (...args) {
    return available ? await readBundle.apply(this, args) : null;
  };
  const scheduler = new SchedulerService({
    metadataStore: store, onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]),
    dagSource: {
      bundleName: 'versioned_bundle',
      async load() { return snapshots[current]; },
      async loadVersion(bundle) {
        loads++;
        return snapshots.find((snapshot) => snapshot.bundle.bundleVersion === bundle.bundleVersion);
      },
    },
  });
  try {
    await scheduler.runOnce(now);
    for (const runId of ['first', 'second']) {
      await createManualDagRun(store, { dagId: 'versioned', runId, logicalDate: null, runAfter: due, triggeredBy: 'cli' });
    }
    current = 1;
    await scheduler.runOnce(now);
    await scheduler.runOnce(now);
    assert.equal(errors.length, 4);
    assert.ok(errors.every(([message]) => message.includes('snapshot') && message.includes('was not found')));
    assert.equal(loads, 0);
    available = true;
    await scheduler.runOnce(now);
    await scheduler.stop();
    assert.equal(loads, 1);
    for (const runId of ['first', 'second']) {
      assert.equal((await store.getDagRun('versioned', runId)).state, 'success');
      assert.equal((await store.getTaskInstance('versioned', runId, 'work')).result, 'a');
    }
  } finally {
    store.getDagBundleSnapshot = readBundle;
    await scheduler.stop();
    await store.close();
  }
});

test('scheduler reuses recent bundles and reloads evicted versions', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const versions = Array.from({ length: 18 }, (_, index) => index.toString(16).padStart(64, '0'));
  const root = '/virtual/cache';
  const snapshots = versions.map((version, index) => ({
    sourceRoot: root, filePaths: [root + '/dag.ts'],
    bundle: { bundleName: 'cache_bundle', bundleVersion: version, archive: 'archive_' + index },
    dags: [{ dag: new DAG({ dagId: 'cache', description: String(index), isPausedUponCreation: false,
      tasks: [task('work', () => index)] }), sourceFile: root + '/dag.ts', parsedAt: new Date() }],
  }));
  let current = 0;
  const loads = [];
  const errors = [];
  const scheduler = new SchedulerService({
    metadataStore: store, onError: (error) => errors.push(error.message),
    dagSource: {
      bundleName: 'cache_bundle',
      async load() { return snapshots[current]; },
      async loadVersion(bundle) {
        loads.push(bundle.bundleVersion);
        return snapshots.find((snapshot) => snapshot.bundle.bundleVersion === bundle.bundleVersion);
      },
    },
  });
  try {
    for (current = 0; current < snapshots.length; current++) await scheduler.runOnce();
    current = snapshots.length - 1;
    for (const [sequence, index] of [...Array.from({ length: 17 }, (_, i) => i), 16, 0].entries()) {
      const runId = 'run_' + sequence;
      await createManualDagRun(store, { dagId: 'cache', runId, logicalDate: null,
        bundleVersion: versions[index], triggeredBy: 'cli' });
      const deadline = Date.now() + 10_000;
      let run;
      do {
        await scheduler.runOnce();
        run = await store.getDagRun('cache', runId);
        if (run.state === 'success') break;
        await delay(10);
      } while (Date.now() < deadline);
      assert.equal(run.state, 'success', JSON.stringify(errors));
      assert.equal((await store.getTaskInstance('cache', runId, 'work')).result, index);
    }
    assert.deepEqual(loads, [...versions.slice(0, 17), versions[0]]);
    assert.deepEqual(errors, []);
  } finally {
    await scheduler.stop();
    await store.close();
  }
});

test('scheduler waits for a consistent pinned bundle before executing', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'consistent_bundle', isPausedUponCreation: false, tasks: [task('work', () => 42)] });
  const bundle = { bundleName: 'bundle', bundleVersion: 'a'.repeat(64), archive: 'archive' };
  const root = '/virtual/bundle';
  const snapshot = { sourceRoot: root, filePaths: [root + '/dag.ts'], bundle,
    dags: [{ dag, sourceFile: root + '/dag.ts', parsedAt: new Date() }] };
  const errors = [];
  const scheduler = new SchedulerService({ metadataStore: store,
    dagSource: { bundleName: 'bundle', async load() { return snapshot; } },
    onError: (error) => errors.push(error.message) });
  const readVersion = store.getDagVersionById;
  try {
    await scheduler.runOnce();
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    store.getDagVersionById = async function (...args) {
      const version = await readVersion.apply(this, args);
      return version === null ? null : { ...version, bundleVersion: 'b'.repeat(64) };
    };
    await scheduler.runOnce();
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'queued');
    assert.ok(errors.some((message) => /inconsistent bundle version/.test(message)), JSON.stringify(errors));
    store.getDagVersionById = readVersion;
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline && (await store.getDagRun(dag.dagId, 'run')).state !== 'success') {
      await scheduler.runOnce();
      await delay(10);
    }
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).result, 42);
  } finally {
    store.getDagVersionById = readVersion;
    await scheduler.stop();
    await store.close();
  }
});
