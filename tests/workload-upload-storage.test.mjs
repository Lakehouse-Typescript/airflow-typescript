import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { encodeExecutionPayload, executionPayloadSha256 } from '../dist/executor/execution-api.js';

test('workload payload storage checks lease ownership and upload integrity', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const workloadId = randomUUID();
  const uploadId = randomUUID();
  const value = { message: 'ready' };
  const payload = encodeExecutionPayload(value);
  const hash = executionPayloadSha256(payload);
  const now = new Date();
  const read = (worker = 'worker', time = now) => store.getTaskWorkloadPayloadUpload(workloadId, worker, uploadId, time);
  const decode = () => store.decodeTaskWorkloadPayloadUpload(workloadId, 'worker', uploadId, now);
  const update = (fields) => store.db.updateTable('task_workload_payload_chunks').set(fields)
    .where('upload_id', '=', uploadId).execute();
  try {
    await new LocalExecutor({ metadataStore: store }).run(
      new DAG({ dagId: 'upload', tasks: [task('work', () => 1)] }), { runId: 'run' },
    );
    assert.equal(await store.stageTaskWorkloadInputPayloadChunk(uploadId, 0, 1, hash, payload), 'written');
    await store.enqueueTaskWorkload({
      workloadId, dagId: 'upload', runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 1,
      bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: '',
      payloadUploadId: uploadId, payloadChunkCount: 1, payloadSha256: hash,
    });
    assert.equal(await read(), null);
    await store.claimNextTaskWorkload('worker', 'default', now, new Date(+now + 60_000));
    assert.equal(await read(), payload);
    assert.deepEqual(await decode(), { value });
    assert.equal(await read('other'), null);
    assert.equal(await read('worker', new Date(+now + 61_000)), null);
    await update({ payload_chunk: encodeExecutionPayload({ message: 'changed' }) });
    assert.equal(await read(), null);
    assert.equal(await decode(), null);
    await update({ payload_chunk: payload, chunk_index: 1 });
    assert.equal(await decode(), null);
    await update({ chunk_index: 0 });
    assert.deepEqual(await decode(), { value });
    await assert.rejects(read('worker', new Date(NaN)), /valid Date/);
    await assert.rejects(store.decodeTaskWorkloadPayloadUpload(workloadId, 'worker', uploadId, new Date(NaN)), /valid Date/);
  } finally { await store.close(); }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} accepts repeated chunks and rejects conflicting uploads`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'chunks_' + randomUUID();
    const workloadId = randomUUID();
    const inputId = randomUUID();
    const stagedId = randomUUID();
    const resultId = randomUUID();
    const payload = encodeExecutionPayload({ value: 1 });
    const other = encodeExecutionPayload({ value: 2 });
    const hash = executionPayloadSha256(payload);
    const otherHash = executionPayloadSha256(other);
    const now = new Date();
    try {
      await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId, tasks: [task('work', () => 1)] }),
        { runId: 'run' });
      const stage = (count, checksum, chunk) => store.stageTaskWorkloadInputPayloadChunk(inputId, 0, count, checksum, chunk, now);
      assert.equal(await stage(1, hash, payload), 'written');
      assert.equal(await stage(1, hash, payload), 'written');
      assert.equal(await stage(1, otherHash, other), 'conflict');
      assert.equal(await stage(1, hash, other), 'conflict');
      assert.equal(await store.stageTaskWorkloadInputPayloadChunk(stagedId, 0, 1, hash, payload, now), 'written');
      await store.enqueueTaskWorkload({ workloadId, dagId, runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 1,
        bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: '',
        payloadUploadId: inputId, payloadChunkCount: 1, payloadSha256: hash });
      await store.claimNextTaskWorkload('worker', 'default', now, new Date(+now + 60_000));
      const save = (id, count, checksum, chunk, worker = 'worker') =>
        store.saveTaskWorkloadPayloadChunk(workloadId, worker, id, 0, count, checksum, chunk, now);
      assert.equal(await save(resultId, 1, hash, payload, 'other'), 'lease_inactive');
      assert.equal(await save(stagedId, 1, hash, payload), 'conflict');
      assert.equal(await save(resultId, 1, hash, payload), 'written');
      assert.equal(await save(resultId, 1, hash, payload), 'written');
      assert.equal(await save(resultId, 1, otherHash, other), 'conflict');
      assert.equal(await save(resultId, 1, hash, other), 'conflict');
    } finally {
      try {
        await store.db.deleteFrom('task_workload_payload_chunks').where('upload_id', '=', stagedId).execute();
        await store.deleteDagDefinition(dagId);
      } finally { await store.close(); }
    }
  });
}
