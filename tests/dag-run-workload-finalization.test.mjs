import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { encodeExecutionPayload, executionPayloadSha256 } from '../dist/executor/execution-api.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} finalization fences queued, active and expired workloads`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagIds = [];
    try {
      for (const state of ['queued', 'running', 'cancelling', 'expired']) {
        const dagId = 'finalize_' + randomUUID();
        const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
        await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
        dagIds.push(dagId);
        await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
          .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
        const instance = await store.getTaskInstance(dagId, 'run', 'work');
        await store.saveTaskInstance({ ...instance, state: state === 'queued' ? 'queued' : 'running', endDate: null });
        const workloadId = randomUUID();
        const queue = 'finalize_' + randomUUID();
        const payload = encodeExecutionPayload({ state });
        const hash = executionPayloadSha256(payload);
        const uploadId = randomUUID();
        assert.equal(await store.stageTaskWorkloadInputPayloadChunk(uploadId, 0, 1, hash, payload), 'written');
        await store.enqueueTaskWorkload({ workloadId, dagId, runId: 'run', taskId: 'work', mapIndex: -1,
          tryNumber: instance.tryNumber, queue, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: '',
          payloadUploadId: uploadId, payloadChunkCount: 1, payloadSha256: hash });
        if (state !== 'queued') {
          const now = new Date();
          await store.claimNextTaskWorkload('worker', queue, now, new Date(+now + 60_000));
          if (state === 'cancelling') assert.equal(await store.cancelTaskWorkload(workloadId), 'cancelling');
          if (state === 'expired') {
            assert.equal(await store.saveTaskWorkloadPayloadChunk(workloadId, 'worker', randomUUID(), 0, 1, hash, payload), 'written');
            await store.db.updateTable('task_workloads').set({ lease_expires_at: '2000-01-01T00:00:00.000Z' })
              .where('workload_id', '=', workloadId).execute();
          }
        }
        const definitions = dag.toDefinition().tasks;
        if (state === 'expired') {
          assert.equal(await store.setDagRunState(dagId, 'run', 'failed', definitions), 'conflict');
          assert.equal((await store.getDagRun(dagId, 'run')).state, 'running');
          assert.equal((await store.getTaskInstance(dagId, 'run', 'work')).state, 'running');
        }
        assert.equal(await store.setDagRunState(dagId, 'run', 'failed', definitions, new Date(),
          { timedOut: state === 'expired' || state === 'cancelling' }), 'updated');
        assert.equal((await store.getDagRun(dagId, 'run')).state, 'failed');
        assert.equal((await store.getTaskWorkload(workloadId)).state,
          state === 'queued' || state === 'expired' ? 'cancelled' : 'cancelling');
        assert.equal((await store.getTaskInstance(dagId, 'run', 'work')).state,
          state === 'running' ? 'failed' : 'skipped');
        if (state === 'queued' || state === 'expired') {
          const chunks = await store.db.selectFrom('task_workload_payload_chunks').selectAll()
            .where('workload_id', '=', workloadId).execute();
          assert.deepEqual(chunks, []);
        }
      }
    } finally {
      try { for (const dagId of dagIds) await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
