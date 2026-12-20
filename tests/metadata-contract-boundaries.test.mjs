import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { DagRunDefinitionChangedError } from '../dist/dag-run-lease.js';

test('asset lists combine references, ordering and inactive records', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const alpha = asset('test://alpha', { name: 'alpha' });
  const beta = asset('test://beta', { name: 'beta' });
  const orphan = asset('test://orphan');
  const dag = new DAG({ dagId: 'producer', tasks: [task('publish', () => 1, { outlets: [alpha, beta] })] });
  try {
    await store.saveDagDefinition(dag.toDefinition());
    for (const item of [alpha, beta, orphan]) await store.createAssetEvent({ asset: item });
    const list = async (options) => (await store.listAssets(options)).items.map((item) => item.uri);
    assert.deepEqual(await list({}), [alpha.uri, beta.uri]);
    assert.deepEqual(await list({ onlyActive: false, orderBy: ['-name'] }), [orphan.uri, beta.uri, alpha.uri]);
    assert.deepEqual(await list({ dagIds: ['producer'], orderBy: ['-uri'] }), [beta.uri, alpha.uri]);
    assert.deepEqual(await list({ uri: [alpha.uri, orphan.uri], onlyActive: false, namePrefixPattern: 'alpha' }), [alpha.uri]);
    assert.deepEqual(await list({ uriPrefixPattern: 'test://b', orderBy: ['created_at'] }), [beta.uri]);
    assert.deepEqual(await list({ dagIds: ['missing'], onlyActive: false }), []);
    for (const options of [
      { onlyActive: 'yes' }, { namePattern: 3 }, { uriPrefixPattern: 'x'.repeat(2001) },
      { uri: [4] }, { dagIds: [null] }, { orderBy: [] }, { orderBy: ['unknown'] },
    ]) await assert.rejects(store.listAssets(options), TypeError);
  } finally { await store.close(); }
});

test('partition mapping validation leaves pending records unchanged', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const now = new Date('2026-01-01T00:00:00Z');
  const log = { eventId: 'event', referenceKey: 'test://orders', sourcePartitionKey: 'day', targetPartitionKey: 'day' };
  const mapping = { partitionKey: 'day', clauseKey: 'orders', runAfter: now, partitionDate: null,
    batchAssetEvents: false, keyLogs: [log] };
  try {
    await assert.rejects(store.recordPartitionedAssetRunMappings('', []), /DAG ID/);
    await assert.rejects(store.recordPartitionedAssetRunMappings('dag', [], new Date(NaN)), /valid Date/);
    await assert.rejects(store.recordPartitionedAssetRunMappings('dag', [], now, undefined, ['']), /non-empty/);
    for (const invalid of [{ partitionKey: '' }, { clauseKey: '' }, { runAfter: new Date(NaN) },
      { partitionDate: new Date(NaN) }, { batchAssetEvents: null }, { keyLogs: [] }]) {
      await assert.rejects(store.recordPartitionedAssetRunMappings('dag', [{ ...mapping, ...invalid }], now), /mappings are invalid/);
    }
    for (const invalid of [{ eventId: '' }, { referenceKey: '' }, { sourcePartitionKey: '' },
      { targetPartitionKey: 'other' }]) {
      await assert.rejects(store.recordPartitionedAssetRunMappings('dag', [{ ...mapping,
        keyLogs: [{ ...log, ...invalid }] }], now), /key logs are invalid/);
    }
    await store.recordPartitionedAssetRunMappings('missing', [mapping], now);
    await store.recordPartitionedAssetRunMappings('missing', [], now);
    assert.deepEqual(await store.listPendingPartitionedAssetRuns('missing'), []);
  } finally { await store.close(); }
});

test('task and DAG mutations reject stale versions and missing targets atomically', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'mutation_bounds', tasks: [task('one', () => 1), task('two', () => 2)] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const one = await store.getTaskInstance(dag.dagId, 'run', 'one');
    const two = await store.getTaskInstance(dag.dagId, 'run', 'two');
    assert.equal((await store.patchTaskInstances([], [], {})).state, 'updated');
    assert.equal((await store.patchTaskInstances([], [one], { newState: 'success' })).state, 'conflict');
    assert.equal((await store.patchTaskInstances([one, { ...two, taskId: 'missing' }], [], { note: 'note' })).state, 'not_found');
    assert.equal((await store.patchTaskInstances([], [{ ...one, tryNumber: one.tryNumber + 1 }],
      { newState: 'failed' })).state, 'conflict');
    const missing = { dagId: 'missing', runId: 'run', taskId: 'two', mapIndex: -1, maxTries: 1 };
    assert.equal((await store.patchTaskInstances([], [one], { newState: 'failed',
      failedDownstreamTargets: [missing] })).state, 'not_found');
    assert.equal((await store.patchTaskInstances([], [one], { newState: 'failed',
      failedDownstreamTargets: [{ ...missing, dagId: dag.dagId, taskId: 'absent' }] })).state, 'conflict');
    await assert.rejects(store.setDagRunState(dag.dagId, 'run', 'failed', dag.toDefinition().tasks,
      new Date(), { expectedDagVersionId: 'stale' }), DagRunDefinitionChangedError);
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'success');
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'one')).state, 'success');
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'one')).note, one.note);
  } finally { await store.close(); }
});

test('DAG list validates filter types and date bounds', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    for (const options of [
      { tags: [1] }, { owners: [null] }, { lastDagRunState: 'unknown' }, { timetableTypes: [1] },
      ...['isScheduled', 'excludeStale', 'paused', 'hasImportErrors', 'hasAssetSchedule'].map((key) => ({ [key]: 1 })),
      ...['dagRunStartDateGte', 'dagRunStartDateGt', 'dagRunStartDateLte', 'dagRunStartDateLt',
        'dagRunEndDateGte', 'dagRunEndDateGt', 'dagRunEndDateLte', 'dagRunEndDateLt'].map((key) => ({ [key]: new Date(NaN) })),
    ]) await assert.rejects(store.listDagDefinitions(options), TypeError);
  } finally { await store.close(); }
});
