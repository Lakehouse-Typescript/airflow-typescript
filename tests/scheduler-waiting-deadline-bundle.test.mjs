import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createSqliteMetadataStore, DAG, DeadlineAlert, DeadlineReference, SchedulerService, SyncCallback, task,
} from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('waiting deadlines recover when their pinned bundle becomes available', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const snapshots = ['a', 'b'].map((version) => ({
    sourceRoot: '/virtual/deadlines',
    filePaths: ['/virtual/deadlines/dag.ts'],
    bundle: { bundleName: 'versioned', bundleVersion: version.repeat(64), archive: 'archive_' + version },
    dags: [{
      dag: new DAG({ dagId: 'timed', description: version, isPausedUponCreation: false,
        tasks: [task('work', () => version)],
        deadline: [new DeadlineAlert({ name: 'average', reference: DeadlineReference.AVERAGE_RUNTIME({ maxRuns: 1 }),
          intervalMs: 1000, callback: new SyncCallback(() => {}) })] }),
      sourceFile: '/virtual/deadlines/dag.ts',
      parsedAt: new Date(),
    }],
  }));
  let current = 0;
  let available = true;
  let lease;
  const errors = [];
  const readBundle = store.getDagBundleSnapshot.bind(store);
  const claim = store.claimQueuedDagRun.bind(store);
  store.getDagBundleSnapshot = async (...args) => available ? await readBundle(...args) : null;
  store.claimQueuedDagRun = async () => false;
  const scheduler = new SchedulerService({
    metadataStore: store, onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]),
    dagSource: {
      bundleName: 'versioned',
      async load() { return snapshots[current]; },
      async loadVersion(bundle) { return snapshots.find((item) => item.bundle.bundleVersion === bundle.bundleVersion); },
    },
  });
  const deadlines = () => store.db.selectFrom('dag_run_deadlines').select(['deadline_name', 'state'])
    .where('dag_id', '=', 'timed').where('run_id', '=', 'run').execute();
  try {
    await scheduler.runOnce();
    await createManualDagRun(store, { dagId: 'timed', runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    await scheduler.runOnce();
    assert.deepEqual(await deadlines(), [{ deadline_name: 'average', state: 'waiting' }]);
    lease = await store.claimDagRunExecutionLease('timed', 'run', 'queued');
    assert.ok(lease);
    assert.equal(await claim('timed', 'run', new Date(), 1, undefined, lease), true);
    current = 1;
    available = false;
    await scheduler.runOnce();
    const reported = errors.length;
    assert.ok(reported > 0);
    assert.ok(errors.every(([message, dagId, runId]) => message.includes('snapshot') && dagId === 'timed' && runId === 'run'));
    await scheduler.runOnce();
    assert.equal(errors.length, reported);
    assert.deepEqual(await deadlines(), [{ deadline_name: 'average', state: 'waiting' }]);
    available = true;
    await scheduler.runOnce();
    assert.deepEqual(await deadlines(), [{ deadline_name: 'average', state: 'skipped' }]);
  } finally {
    store.getDagBundleSnapshot = readBundle;
    store.claimQueuedDagRun = claim;
    await scheduler.stop();
    if (lease) await store.releaseDagRunExecutionLease('timed', 'run', lease);
    await store.close();
  }
});
