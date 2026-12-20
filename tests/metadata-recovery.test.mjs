import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createSqliteMetadataStore } from '../dist/index.js';
import { encodeExecutionPayload, executionPayloadSha256 } from '../dist/executor/execution-api.js';

test('metadata initialization can retry after a failed connection', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const connection = store.db.connection;
  const unavailable = new Error('Connection unavailable');
  try {
    store.db.connection = () => ({ async execute() { throw unavailable; } });
    const attempts = await Promise.allSettled([store.initialize(), store.initialize()]);
    assert.ok(attempts.every((entry) => entry.status === 'rejected' && entry.reason === unavailable));
    store.db.connection = connection;
    await store.initialize();
    assert.equal((await store.db.selectFrom('dags').selectAll().execute()).length, 0);
  } finally {
    store.db.connection = connection;
    await store.close();
  }
});

test('expired staged payload cleanup retries after a storage failure', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const remove = store.db.deleteFrom;
  const oldId = randomUUID();
  const newId = randomUUID();
  const payload = encodeExecutionPayload({ value: 1 });
  const hash = executionPayloadSha256(payload);
  const now = new Date();
  try {
    assert.equal(await store.stageTaskWorkloadInputPayloadChunk(oldId, 0, 1, hash, payload,
      new Date(+now - 8 * 24 * 60 * 60 * 1000)), 'written');
    let failures = 0;
    store.db.deleteFrom = function (table) {
      if (table === 'task_workload_payload_chunks' && failures++ === 0) throw new Error('Cleanup unavailable');
      return remove.call(this, table);
    };
    await assert.rejects(store.stageTaskWorkloadInputPayloadChunk(newId, 0, 1, hash, payload, now), /Cleanup unavailable/);
    assert.equal(await store.stageTaskWorkloadInputPayloadChunk(newId, 0, 1, hash, payload, now), 'written');
    const rows = await store.db.selectFrom('task_workload_payload_chunks').select('upload_id').execute();
    assert.deepEqual(rows, [{ upload_id: newId }]);
    assert.equal(failures, 2);
  } finally {
    store.db.deleteFrom = remove;
    await store.close();
  }
});
