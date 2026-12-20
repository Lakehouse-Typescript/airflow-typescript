import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore } from '../dist/index.js';

test('metadata writes reject invalid times', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const invalid = new Date(NaN);
  const scope = { dagId: 'dag', runId: 'run', taskId: 'task', mapIndex: -1, tryNumber: 1 };
  const upload = '00000000-0000-4000-8000-000000000001';
  const hash = 'a'.repeat(64);
  try {
    const cases = [
      [() => store.getActiveTaskWorkloadScope('work', 'worker', invalid), /workload check time/],
      [() => store.saveTaskWorkloadPayloadChunk('work', 'worker', upload, 0, 1, hash, 'YQ==', invalid), /chunk time/],
      [() => store.stageTaskWorkloadInputPayloadChunk(upload, 0, 1, hash, 'YQ==', invalid), /chunk time/],
      [() => store.clearDagRunToLatestVersion('dag', 'run', [], invalid), /clear time/],
      [() => store.clearDagRunPartitionFields('dag', ['run'], invalid), /partition clear time/],
      [() => store.saveTaskWorkloadXCom('work', 'worker', 'key', 1, invalid), /XCom write time/],
      [() => store.hasWatcherAssetStateStoreEntry('watcher', 'owner', 'key', invalid), /watcher state-store time/],
      [() => store.saveTaskWorkloadTaskStateStoreEntry('work', 'worker', 'key', 1, null, invalid), /write time/],
      [() => store.deleteTaskWorkloadTaskStateStoreEntry('work', 'worker', 'key', invalid), /delete time/],
      [() => store.claimQueuedDagRun('dag', 'run', invalid), /run start time/],
      [() => store.deferTaskInstance({ ...scope, state: 'deferred' }, { state: 'deferred' },
        { type: 'example', args: {} }, invalid), /trigger timeout date/],
      [() => store.listTaskTriggersForExecution(invalid), /triggerer time/],
      [() => store.renewTaskTriggerLease('trigger', 'worker', invalid), /lease expiry/],
      [() => store.fireTaskTrigger('trigger', 'worker', null, invalid), /trigger fire time/],
      [() => store.listReadyDeferredDagRuns(invalid), /scheduler time/],
      [() => store.saveTaskClientXCom({ ...scope, key: 'key', value: 1 }, invalid), /XCom write time/],
      [() => store.listExpiredTaskStateStoreEntries(invalid), /cleanup time/],
      [() => store.setAssetStateStoreEntry(1, 'key', 1, { kind: 'api' }, invalid), /asset state store update time/i],
      [() => store.createAssetEvent({ asset: asset('test://event'), timestamp: invalid }), /asset event timestamp/i],
      [() => store.appendEventLog({ event: 'test', when: invalid }), /event log when/i],
      [() => store.planEmptyDagRunDeadlines([], invalid), /deadline plan time/],
      [() => store.renewDagRunDeadlineLease('dag', 'run', 'alert', 'worker', invalid), /lease expiration/],
      [() => store.finishDagRunDeadline('dag', 'run', 'alert', 'worker', invalid), /completion time/],
      [() => store.retryDagRunDeadline('dag', 'run', 'alert', 'worker', invalid, {}), /retry time/],
      [() => store.releaseDagRunDeadline('dag', 'run', 'alert', 'worker', invalid), /release time/],
    ];
    for (const [operation, message] of cases) await assert.rejects(operation, new RegExp(message.source, 'i'));
  } finally { await store.close(); }
});

test('metadata entry points validate identities, keys and write options', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const scope = { dagId: 'dag', runId: 'run', taskId: 'task', mapIndex: -1, tryNumber: 1 };
  const upload = '00000000-0000-4000-8000-000000000001';
  const hash = 'a'.repeat(64);
  try {
    const cases = [
      [() => store.clearDagRunToLatestVersion('dag', 'run', [{ taskId: 'task', retries: -1, poolSlots: 1 }]), /retry and pool/],
      [() => store.claimDagRunExecutionLease('dag', 'run', 'queued', 0), /lease duration/],
      [() => store.renewDagRunExecutionLease('dag', 'run', 'token', 0), /lease duration/],
      [() => store.tryClaimTaskSlots(scope, {}, 0), /slot claim duration/],
      [() => store.getTaskWorkloadResultChunk('work', -1), /chunk index/],
      [() => store.stageTaskWorkloadInputPayloadChunk(upload, 1, 1, hash, 'YQ=='), /index and count/],
      [() => store.stageTaskWorkloadInputPayloadChunk(upload, 0, 1, 'bad', 'YQ=='), /checksum/],
      [() => store.finishTaskWorkload('work', 'worker', 'succeeded', ''), /payload must not be empty/],
      [() => store.recordTaskInstanceRetry(scope, { state: 'failed', tryNumber: 1 },
        scope, { state: 'up_for_retry', tryNumber: 1 }), /finalize one try/],
      [() => store.recordTaskInstanceRenderedFields({ ...scope, tryNumber: 0 }, {}), /rendered fields/i],
      [() => store.deferTaskInstance({ ...scope, state: 'success' }, { state: 'deferred' },
        { type: 'example', args: {} }, null), /matching deferred/],
      [() => store.getXComRecord('dag', 'run', 'task', 'key', -2), /XCom map index/],
      [() => store.deleteXComRecord('dag', 'run', 'task', 'key', -2), /XCom map index/],
      [() => store.saveTaskClientXCom({ ...scope, key: 'key', mapIndex: -2 }), /XCom map index/],
      [() => store.saveTaskWorkloadXCom('work', 'worker', 'key', 1, new Date(), { ...scope, mapIndex: -2 }), /XCom map index/],
      [() => store.listTaskStateStoreEntries('dag', 'run', 'task', -2), /state store map index/],
      [() => store.hasTaskStateStoreEntry('dag', 'run', 'task', -2, 'key'), /state store map index/],
      [() => store.setTaskStateStoreEntry('dag', 'run', 'task', -2, 'key', 1), /state store map index/],
      [() => store.deleteTaskStateStoreEntry('dag', 'run', 'task', -2, 'key'), /state store map index/],
      [() => store.clearTaskStateStore('dag', 'run', 'task', -2), /state store map index/],
      [() => store.hasTaskInstance('dag', 'run', 'task', -2), /map index/],
      [() => store.getTaskInstanceAttempt('dag', 'run', 'task', -1, -1), /try number/],
      [() => store.getAssetStateStoreEntry(1, ''), /asset state store key/i],
      [() => store.createAssetEvent({ asset: asset('test://event'), eventId: '' }), /event ID/],
      [() => store.listAssetEventRecords(1, { orderBy: [] }), /order_by/],
      [() => store.listAssetEventRecords(1, { orderBy: [1] }), /fields must be strings/],
      [() => store.listEventLogs({ orderBy: Array(11).fill('id') }), /10 parameters/],
      [() => store.listEventLogs({ orderBy: ['unknown'] }), /unsupported event log field/],
      [() => store.planDagRunDeadlines({ dagId: 'dag', runId: 'run' }, 'invalid', []), /date and deadlines/],
      [() => store.listEventLogs({ limit: -1 }), /limit must be a safe integer/],
      [() => store.listComponentHeartbeats('unknown'), /heartbeat name/],
    ];
    for (const [operation, message] of cases) await assert.rejects(operation, new RegExp(message.source, 'i'));
  } finally { await store.close(); }
});
