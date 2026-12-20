import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

async function checkRejections(cases) {
  for (const [operation, message] of cases) await assert.rejects(operation, message);
}

test('DAG metadata validates source, bundle and scheduling settings', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const definition = new DAG({ dagId: 'metadata_bounds', tasks: [task('work', () => 1)] }).toDefinition();
  const invalid = new Date(NaN);
  try {
    await checkRejections([
      [() => store.saveDagDefinition({ ...definition, dagId: 'bad..id' }), /consecutive dots/],
      [() => store.saveDagDefinition(definition, new Date(), { sourceLanguage: ' ' }), /source language/],
      [() => store.saveDagDefinition(definition, new Date(), undefined, { bundleName: 'bundle', bundleVersion: 'a' }), /versions must match/],
      [() => store.getDagBundleSnapshot('', 'a'.repeat(64)), /bundle name/],
      [() => store.getDagBundleSnapshot('bundle', 'bad'), /SHA-256/],
      [() => store.listDagBundleFiles(''), /bundle name/],
      [() => store.listDagWarnings({ dagId: 42 }), /dag_id/],
      [() => store.enqueueDagFileReparseRequests('bundle', ['dag.mjs'], invalid), /request time/],
      [() => store.getDagDisplayNames(null), /array/],
      [() => store.setDagSchedulingStates([{ dagId: 'dag', schedulingState: 'invalid' }]), /scheduling state/],
      [() => store.setDagSchedulingStates([], 'ignore'), /action_on_non_existence/],
      [() => store.listDagTags({ descending: 'yes' }), /sort direction/],
      [() => store.listUnplannedDagRunRecords(-1), /cursor/],
      [() => store.listUnplannedDagRunRecords(2, 10, undefined, undefined, 1), /upper bound/],
      [() => store.listUnplannedDagRunRecords(0, 10, undefined, ['invalid']), /states/i],
      [() => store.getRecentSuccessfulDagRunDurations('dag', 1, invalid), /reference time/],
      [() => store.updateDagRunNote('dag', 'run', 'x'.repeat(1001)), /1000/],
      [() => store.deleteDagRun('dag', 'run', invalid), /deletion time/],
      [() => store.getPreviousSuccessfulDagRun('dag', invalid), /Logical date/],
      [() => store.listReadyDagRunRecords(invalid), /Scheduler time/],
    ]);
    assert.equal(await store.getDagDefinitionRecord('metadata_bounds'), null);
  } finally { await store.close(); }
});

test('resource configuration validates defaults, filters and connection test requests', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const connection = { connectionId: 'warehouse', connType: 'postgres' };
  const hash = 'a'.repeat(64);
  const invalid = new Date(NaN);
  try {
    await checkRejections([
      [() => store.createDefaultConnections(null), /array/],
      [() => store.createDefaultConnections([{ ...connection, teamName: 'finance' }]), /global/],
      [() => store.createDefaultConnections([connection, connection]), /more than once/],
      [() => store.listConnections({ orderBy: ['unknown'] }), /sort fields/],
      [() => store.listVariables({ descending: 'yes' }), /sort direction/],
      [() => store.updateVariable('key', 42, undefined), /values must be strings/],
      [() => store.deleteTaskWorkloadVariable('workload', 'worker', 'key', invalid), /deletion time/],
      [() => store.enqueueConnectionTestRequest(connection, 'bad'), /SHA-256/],
      [() => store.enqueueConnectionTestRequest(connection, hash, 'yes'), /commitOnSuccess/],
      [() => store.enqueueConnectionTestRequest(connection, hash, false, 'default', invalid), /request time/],
      [() => store.getConnectionTestRequest('bad'), /SHA-256/],
      [() => store.expireConnectionTestRequests(invalid), /expiry time/],
      [() => store.listPools({ namePattern: 42 }), /name patterns/],
      [() => store.listPools({ orderBy: [] }), /order_by/],
      [() => store.deletePool('default_pool'), /cannot be deleted/],
    ]);
    await store.createDefaultConnections([connection]);
    await store.createDefaultConnections([connection]);
    assert.equal((await store.listConnections()).totalEntries, 1);
  } finally { await store.close(); }
});

test('asset events and watcher leases validate timestamps and reject stale writers', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const output = asset('test://bounds');
  const invalid = new Date(NaN);
  const now = new Date();
  const failure = { name: 'Error', message: 'failed', stack: null };
  try {
    await checkRejections([
      [() => store.createAssetEvent({ asset: output, timestamp: invalid }), /timestamp/],
      [() => store.createAssetEvent({ asset: output, eventId: '' }), /event ID/],
      [() => store.listAssetEventRecords(undefined, { partitionKeyRegexpPattern: 42 }), /regular expression must be a string/],
      [() => store.listAssetEventRecords(undefined, { sourceMapIndex: 0.5 }), /map index/],
      [() => store.listAssetEventRecords(undefined, { sourceDagId: 42 }), /filters must be strings/],
      [() => store.listAssetEventRecords(undefined, { sourceTaskId: 42 }), /source task ID/],
      [() => store.listAssetEventRecords(undefined, { extra: { key: 42 } }), /extra filters/],
      [() => store.listAssetWatchersForExecution(invalid), /Triggerer time/],
      [() => store.renewAssetWatcherLease('', 'owner', now), /identifier/],
      [() => store.renewAssetWatcherLease('watcher', '', now), /owner/],
      [() => store.renewAssetWatcherLease('watcher', 'owner', invalid), /expiration/],
      [() => store.finishAssetWatcherExecution('watcher', 'owner', invalid), /finish time/],
      [() => store.failAssetWatcherExecution('watcher', 'owner', failure, invalid), /failure time/],
      [() => store.failAssetWatcherExecution('watcher', 'owner', failure, now, invalid), /retry time/],
      [() => store.fireAssetWatcherEvent('watcher', 'owner', 1, null, invalid), /event time/],
      [() => store.getWatcherAssetStateStoreEntry('watcher', 'owner', 'key', invalid), /state-store time/],
      [() => store.setWatcherAssetStateStoreEntry('watcher', 'owner', 'key', 1, invalid), /update time/],
      [() => store.deleteWatcherAssetStateStoreEntry('watcher', 'owner', 'key', invalid), /state-store time/],
      [() => store.clearWatcherAssetStateStore('watcher', 'owner', invalid), /state-store time/],
      [() => store.getWatcherAssetStateStoreEntry('watcher', 'owner', 'key'), /lease is no longer active/],
      [() => store.setWatcherAssetStateStoreEntry('watcher', 'owner', 'key', 1), /lease is no longer active/],
      [() => store.deleteWatcherAssetStateStoreEntry('watcher', 'owner', 'key'), /lease is no longer active/],
      [() => store.clearWatcherAssetStateStore('watcher', 'owner'), /lease is no longer active/],
      [() => store.mergePendingPartitionBatches('dag', 0), /batch limit/],
      [() => store.listPendingPartitionWarningDagIds([42]), /IDs and cursor/],
      [() => store.refreshPendingPartitionedDagWarnings(null), /DAG-to-seconds/],
    ]);
  } finally { await store.close(); }
});

test('empty metadata batches leave existing records intact', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'empty_batches', tasks: [task('work', () => 42)] });
  try {
    await store.saveDagDefinition(dag.toDefinition());
    await store.createDefaultConnections([]);
    await store.registerAssets([]);
    await store.deleteDagFileReparseRequests('bundle', []);
    assert.equal(await store.clearDagRunPartitionFields(dag.dagId, []), 0);
    assert.deepEqual(await store.listUnconsumedAssetEvents(dag.dagId, []), []);
    assert.deepEqual(await store.listDagRunResultXComValues(dag.dagId, 'run', []), []);
    await store.recordPartitionedAssetRunMappings(dag.dagId, []);
    assert.equal((await store.listPools({ namePattern: '^missing_pool$' })).totalEntries, 0);
    assert.deepEqual((await store.listBackfillDagRunRecords(999999)).items, []);
    assert.equal(await store.cancelBackfill(999999), null);
    await assert.rejects(store.createBackfill({ dagId: 'missing', fromDate: new Date('2026-01-01'),
      toDate: new Date('2026-01-02') }, []), /not found/);
    assert.ok(await store.getDagDefinitionRecord(dag.dagId));
  } finally { await store.close(); }
});
