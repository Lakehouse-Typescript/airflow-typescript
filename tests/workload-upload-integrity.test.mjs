import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { encodeExecutionPayload, executionPayloadSha256 } from '../dist/executor/execution-api.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} rejects a damaged staged workload upload and accepts the repaired data`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'upload_integrity_' + randomUUID();
    const uploadId = randomUUID();
    const workloadId = randomUUID();
    const payload = encodeExecutionPayload({ value: 42 });
    const payloadSha256 = executionPayloadSha256(payload);
    const input = { workloadId, dagId, runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 1,
      bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: '', payloadUploadId: uploadId,
      payloadChunkCount: 1, payloadSha256 };
    const updateChunk = (payloadChunk) => store.db.updateTable('task_workload_payload_chunks')
      .set({ payload_chunk: payloadChunk }).where('upload_id', '=', uploadId).execute();
    try {
      const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(await store.stageTaskWorkloadInputPayloadChunk(uploadId, 0, 1, payloadSha256, payload), 'written');
      await updateChunk('');
      await assert.rejects(store.enqueueTaskWorkload(input), /incomplete or invalid/);
      assert.equal(await store.getTaskWorkload(workloadId), null);
      await updateChunk(payload);
      assert.equal((await store.enqueueTaskWorkload(input)).state, 'queued');
    } finally {
      try {
        await store.db.deleteFrom('task_workload_payload_chunks').where('upload_id', '=', uploadId).execute();
        await store.deleteDagDefinition(dagId);
      } finally { await store.close(); }
    }
  });
}
