import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore } from '../dist/index.js';

test('metadata validates execution records and chunked results', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const scope = { dagId: 'dag', runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 1 };
  const upload = '00000000-0000-4000-8000-000000000001';
  const now = new Date();
  try {
    for (const [metadata, message] of [
      [null, /must be an object/], [[], /must be an object/],
      [{ hostname: 'host', unixname: 1, pid: 1 }, /unixname/],
      [{ hostname: 'host', unixname: null, pid: 0 }, /PID/],
    ]) await assert.rejects(store.recordTaskInstanceExecutionMetadata(scope, metadata, now), message);
    await assert.rejects(store.recordTaskInstanceExecutionMetadata(scope, { hostname: 'host', unixname: null, pid: 1 },
      new Date(NaN)), /metadata time/);
    const finish = (state, payload, reference) => store.finishTaskWorkload('work', 'worker', state, payload, now, reference);
    await assert.rejects(finish('cancelled', 'data'), /empty result payload/);
    await assert.rejects(finish('cancelled', '', { uploadId: upload }), /cannot have a result upload/);
    await assert.rejects(finish('succeeded', 'data', {}), /inline payload/);
    await assert.rejects(finish('succeeded', null, null), /upload reference/);
    await assert.rejects(finish('succeeded', null, { uploadId: 'bad' }), /UUID/);
    await assert.rejects(finish('succeeded', null, { uploadId: upload, chunkCount: 0 }), /chunk count/);
    await assert.rejects(finish('succeeded', null, { uploadId: upload, chunkCount: 1, payloadSha256: 'bad' }), /checksum/);
    await assert.rejects(store.finishTaskWorkload('work', 'worker', 'failed', 'data', new Date(NaN)), /lease dates/);
    await assert.rejects(store.saveTaskClientXCom({ ...scope, key: 'value', value: 1n }), /JSON serializable/);
    await assert.rejects(store.saveTaskClientXCom({ ...scope, mapIndex: -2, key: 'value', value: 1 }), /map index/);
  } finally { await store.close(); }
});
