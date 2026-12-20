import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('metadata writes validate task identities, timestamps and payloads', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const invalidDate = new Date(NaN);
  const scope = { dagId: 'dag', runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 1 };
  const metadata = { hostname: 'host', unixname: null, pid: 1 };
  const xcom = { ...scope, key: 'value', value: 1, createdAt: new Date() };
  const log = (index, attempt, stream, content, time) =>
    store.appendTaskInstanceLog('dag', 'run', 'work', index, attempt, stream, content, time);
  try {
    await assert.rejects(store.createXComRecord({ ...xcom, mapIndex: -2 }), /map index/);
    await assert.rejects(store.createXComRecord({ ...xcom, tryNumber: 0 }), /try number/);
    await assert.rejects(store.createXComRecord({ ...xcom, createdAt: invalidDate }), /creation time/);
    await assert.rejects(store.createXComRecord({ ...xcom, isDagResult: 'yes' }), /metadata/);
    await assert.rejects(store.updateXComValue('dag', 'run', 'work', -2, 'value', 1), /map index/);
    await assert.rejects(store.updateXComValue('dag', 'run', 'work', -1, 'value', 1, invalidDate), /update time/);
    await assert.rejects(store.setTaskStateStoreEntry('dag', 'run', 'work', -2, 'key', 1), /map index/);
    await assert.rejects(store.setTaskStateStoreEntry('dag', 'run', 'work', -1, 'key', 1, null, invalidDate), /update time/);
    await assert.rejects(store.updateTaskStateStoreEntry('dag', 'run', 'work', -2, 'key', 1), /map index/);
    await assert.rejects(store.updateTaskStateStoreEntry('dag', 'run', 'work', -1, 'key', 1, invalidDate), /update time/);
    await assert.rejects(log(-2, 1, 'stdout', 'text'), /map index/);
    await assert.rejects(log(-1, -1, 'stdout', 'text'), /try number/);
    await assert.rejects(log(-1, 1, 'other', 'text'), /stream/);
    await assert.rejects(log(-1, 1, 'stdout', 'é'.repeat(524_289)), /1 MiB/);
    await assert.rejects(log(-1, 1, 'stdout', 'text', invalidDate), /timestamp/);
    await assert.rejects(store.listTaskInstanceLogRecords('dag', 'run', 'work', -1, -1), /try number/);
    await assert.rejects(store.listTaskInstanceLogRecords('dag', 'run', 'work', -1, 1, -1), /cursor/);
    await assert.rejects(store.listTaskInstanceLogRecords('dag', 'run', 'work', -1, 1, 0, 0), /page size/);
    await assert.rejects(store.recordTaskInstanceExecutionMetadata({ ...scope, mapIndex: -2 }, metadata), /identity/);
    await assert.rejects(store.recordTaskInstanceExecutionMetadata(scope, metadata, invalidDate), /time/);
    await assert.rejects(store.recordTaskInstanceExecutionMetadata(scope, { ...metadata, unixname: 1 }), /unixname/);
    await assert.rejects(store.recordTaskInstanceExecutionMetadata(scope, { ...metadata, pid: 0 }), /PID/);
  } finally { await store.close(); }
});

test('metadata validates event, heartbeat and scheduling inputs before writing', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const invalidDate = new Date(NaN);
  const event = { asset: asset('test://validation') };
  const heartbeat = { instanceId: 'scheduler', component: 'scheduler', hostname: 'host' };
  const now = new Date();
  try {
    for (const [options, message] of [
      [{ partitionDate: invalidDate }, /partitionDate/], [{ partitionDate: now }, /partitionKey/],
      [{ sourceRegionId: 'loop', sourceRegionIndex: 1 }, /source task/],
      [{ sourceDagId: 'dag' }, /provided together/],
      [{ sourceDagId: 'dag', sourceRunId: 'run', sourceTaskId: 'work', sourceMapIndex: -2 }, /map index/],
      [{ sourceTaskInstanceId: 'invalid' }, /UUID/], [{ timestamp: invalidDate }, /timestamp/],
    ]) await assert.rejects(store.createAssetEvent({ ...event, ...options }), message);
    for (const [options, message] of [
      [{ instanceId: '' }, /instance ID/], [{ component: 'worker' }, /name/],
      [{ hostname: '' }, /hostname/], [{ heartbeatAt: invalidDate }, /time/],
    ]) await assert.rejects(store.heartbeatComponent({ ...heartbeat, ...options }), message);
    await assert.rejects(store.stopComponentHeartbeat(''), /instance ID/);
    await assert.rejects(store.stopComponentHeartbeat('scheduler', invalidDate), /stop time/);
    await assert.rejects(store.claimTaskTriggerForExecution('', 'owner', now, new Date(+now + 1)), /identifier/);
    await assert.rejects(store.claimTaskTriggerForExecution('id', '', now, new Date(+now + 1)), /owner/);
    await assert.rejects(store.claimTaskTriggerForExecution('id', 'owner', invalidDate, now), /dates/);
    await assert.rejects(store.claimTaskTriggerForExecution('id', 'owner', now, now), /expire after/);
    await assert.rejects(store.resolveWaitingDagRunDeadline('dag', 'run', 'name', invalidDate), /deadline time/);
    await assert.rejects(store.resolveWaitingDagRunDeadline('dag', 'run', 'name', null, invalidDate), /resolution time/);
    await assert.rejects(store.listDueDagRunDeadlines('sync', invalidDate), /poll time/);
    await assert.rejects(store.listDueDagRunDeadlines('sync', now, 1, invalidDate), /lease time/);
    await assert.rejects(store.listDueDagRunDeadlines('sync', now, 1, now, undefined, { throughRunId: -1 }), /upper bound/);
    await assert.rejects(store.updatePool('default_pool', { description: 1 }), /description/);
    await assert.rejects(store.updatePool('default_pool', { includeDeferred: 1 }), /includeDeferred/);
    await assert.rejects(store.updateVariable('key', undefined, 1), /descriptions/);
    await assert.rejects(store.updateVariable('key', undefined, undefined, invalidDate), /update time/);
    await assert.rejects(store.appendEventLog({ when: now, event: 'review', logicalDate: invalidDate }), /logical date/);
    await assert.rejects(store.appendEventLog({ when: now, event: 'review', extra: {} }), /extra/);
  } finally { await store.close(); }
});

test('workload payload staging validates chunk coordinates and checksums', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const upload = '12345678-1234-4234-9234-123456789abc';
  const checksum = '0'.repeat(64);
  try {
    await assert.rejects(store.stageTaskWorkloadInputPayloadChunk('invalid', 0, 1, checksum, 'YQ=='), /UUID/);
    await assert.rejects(store.stageTaskWorkloadInputPayloadChunk(upload, 1, 1, checksum, 'YQ=='), /index and count/);
    await assert.rejects(store.stageTaskWorkloadInputPayloadChunk(upload, 0, 0, checksum, 'YQ=='), /index and count/);
    await assert.rejects(store.stageTaskWorkloadInputPayloadChunk(upload, 0, 1, 'bad', 'YQ=='), /checksum/);
    await assert.rejects(store.stageTaskWorkloadInputPayloadChunk(upload, 0, 1, checksum, '!'), /chunk is invalid/);
    await assert.rejects(store.getTaskWorkloadInputPayloadChunk('workload', 'worker', -1), /chunk index/);
    await assert.rejects(store.getTaskWorkloadInputPayloadChunk('workload', 'worker', 0, new Date(NaN)), /check time/);
  } finally { await store.close(); }
});

test('invalid clear-on-success settings leave task mutations atomic', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const key = 'AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS';
  const previous = process.env[key];
  try {
    const dag = new DAG({ dagId: 'state_setting', tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instance = await store.getTaskInstance(dag.dagId, 'run', 'work');
    await store.patchTaskInstances([], [instance], { newState: 'failed' });
    process.env[key] = 'invalid';
    const failed = await store.getTaskInstance(dag.dagId, 'run', 'work');
    await assert.rejects(store.patchTaskInstances([], [failed], { newState: 'success' }), /CLEAR_ON_SUCCESS/);
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'failed');
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await store.close();
  }
});

test('metadata keys count Unicode characters and reject invalid writes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const scope = ['key_bounds', 'run', 'work'];
  const key = '🧭'.repeat(512);
  const record = { dagId: scope[0], runId: scope[1], taskId: scope[2], mapIndex: -1,
    tryNumber: 1, value: 'value', createdAt: new Date() };
  try {
    await new LocalExecutor({ metadataStore: store }).run(new DAG({
      dagId: scope[0], tasks: [task(scope[2], () => 1)],
    }), { runId: scope[1] });
    assert.equal(await store.createXComRecord({ ...record, key }), true);
    assert.equal((await store.getXComRecord(...scope, key)).value, 'value');
    assert.equal(await store.setTaskStateStoreEntry(...scope, -1, key, 'checkpoint', null), true);
    assert.equal((await store.getTaskStateStoreEntry(...scope, -1, key)).value, 'checkpoint');
    for (const invalid of ['', key + 'x', 42]) {
      await assert.rejects(store.createXComRecord({ ...record, key: invalid }), /XCom key/);
      await assert.rejects(store.setTaskStateStoreEntry(...scope, -1, invalid, 'value'), /state store key/i);
    }
  } finally { await store.close(); }
});
