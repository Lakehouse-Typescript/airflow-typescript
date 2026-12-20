import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, planBackfillRuns, task } from '../dist/index.js';

test('metadata reads report invalid persisted states and shapes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const date = new Date('2026-01-01T00:00:00Z');
  try {
    const dag = new DAG({ dagId: 'stored', schedule: '@daily', startDate: date,
      isPausedUponCreation: false, tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    const runs = planBackfillRuns(dag.toDefinition(), date, date, false, new Date(+date + 172_800_000));
    const backfill = await store.createBackfill({ dagId: dag.dagId, fromDate: date, toDate: date }, runs);
    const updateBackfill = (values) => store.db.updateTable('backfills').set(values)
      .where('id', '=', backfill.id).execute();
    await updateBackfill({ reprocess_behavior: 'unknown' });
    await assert.rejects(store.getBackfillRecord(backfill.id), /unsupported reprocess behavior/);
    await updateBackfill({ reprocess_behavior: 'none', state: 'unknown' });
    await assert.rejects(store.getBackfillRecord(backfill.id), /unsupported state/);
    await updateBackfill({ state: 'active' });
    assert.equal((await store.getBackfillRecord(backfill.id)).state, 'active');

    const workloadId = 'workload';
    await store.enqueueTaskWorkload({ workloadId, dagId: dag.dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' });
    const updateWorkload = (state) => store.db.updateTable('task_workloads').set({ state })
      .where('workload_id', '=', workloadId).execute();
    await updateWorkload('unknown');
    await assert.rejects(store.getTaskWorkload(workloadId), /unsupported state/);
    await updateWorkload('queued');
    assert.equal((await store.getTaskWorkload(workloadId)).state, 'queued');

    await store.createConnection({ connectionId: 'warehouse', connType: 'example' });
    const updateExtra = (extra) => store.db.updateTable('connections').set({ extra, is_extra_encrypted: 0 })
      .where('conn_id', '=', 'warehouse').execute();
    for (const extra of ['[]', 'null', '42']) {
      await updateExtra(extra);
      await assert.rejects(store.getConnection('warehouse'), /extra must be a JSON object/);
    }
    await updateExtra('{"region":"eu"}');
    assert.deepEqual((await store.getConnection('warehouse')).extra, { region: 'eu' });
  } finally { await store.close(); }
});

test('connection test claims roll back when stored request data is invalid', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const hash = 'a'.repeat(64);
  const now = new Date();
  try {
    await store.enqueueConnectionTestRequest({ connectionId: 'warehouse', connType: 'example' }, hash);
    const update = (values) => store.db.updateTable('connection_test_requests').set(values)
      .where('token_hash', '=', hash).execute();
    await update({ state: 'unknown' });
    await assert.rejects(store.getConnectionTestRequest(hash), /unsupported state/);
    await update({ state: 'queued' });
    for (const [value, error] of [
      [{ connection: null }, /ownership is invalid/],
      [{ connection: null, ownerExists: false }, /input must be an object/],
      [null, /input must be an object/],
    ]) {
      await update({ connection_payload: JSON.stringify({ value }), connection_payload_encrypted: 0 });
      await assert.rejects(store.claimNextConnectionTestRequest('worker', 'default', now, new Date(+now + 60_000)), error);
      assert.equal((await store.getConnectionTestRequest(hash)).state, 'queued');
    }
  } finally { await store.close(); }
});
