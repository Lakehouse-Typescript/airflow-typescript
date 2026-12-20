import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { CompiledQuery } from 'kysely';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { encodeExecutionPayload, executionPayloadSha256 } from '../dist/executor/execution-api.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} workload submissions and completions are repeatable`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const other = dialect === 'sqlite' ? store : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'workload_repeat_' + randomUUID();
    const queue = 'queue_' + randomUUID();
    const input = (workloadId, payload = 'input') => ({ workloadId, dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, queue, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload });
    try {
      await new LocalExecutor({ metadataStore: store }).run(
        new DAG({ dagId, tasks: [task('work', () => 1)] }), { runId: 'run' },
      );
      await other.initialize();
      const same = input(randomUUID());
      const repeated = await Promise.all([store.enqueueTaskWorkload(same), other.enqueueTaskWorkload(same)]);
      assert.equal(repeated[0].workloadId, repeated[1].workloadId);

      const id = randomUUID();
      const competing = await Promise.allSettled([
        store.enqueueTaskWorkload(input(id, 'first')), other.enqueueTaskWorkload(input(id, 'second')),
      ]);
      assert.equal(competing.filter((entry) => entry.status === 'fulfilled').length, 1);
      assert.match(competing.find((entry) => entry.status === 'rejected').reason.message, /conflicts/);

      const now = new Date();
      const expiry = new Date(+now + 60_000);
      const first = await store.claimNextTaskWorkload('worker', queue, now, expiry);
      assert.ok(first);
      assert.equal(await store.finishTaskWorkloadWithState(first.workloadId, 'worker', 'succeeded', 'result', now), 'succeeded');
      assert.equal(await store.finishTaskWorkloadWithState(first.workloadId, 'worker', 'succeeded', 'result', now), 'succeeded');
      assert.equal(await store.finishTaskWorkloadWithState(first.workloadId, 'worker', 'succeeded', 'changed', now), null);

      const second = await store.claimNextTaskWorkload('worker', queue, now, expiry);
      assert.ok(second);
      const uploadId = randomUUID();
      const payload = encodeExecutionPayload({ value: 'result' });
      const payloadSha256 = executionPayloadSha256(payload);
      const upload = { uploadId, chunkCount: 1, payloadSha256 };
      assert.equal(await store.finishTaskWorkloadWithState(second.workloadId, 'worker', 'succeeded', null, now, upload), null);
      assert.equal(await store.saveTaskWorkloadPayloadChunk(second.workloadId, 'worker', uploadId, 0, 1, payloadSha256, payload, now), 'written');
      assert.equal(await store.finishTaskWorkloadWithState(second.workloadId, 'worker', 'succeeded', null, now, upload), 'succeeded');
      assert.equal(await store.finishTaskWorkloadWithState(second.workloadId, 'worker', 'succeeded', null, now, upload), 'succeeded');
      assert.equal(await store.finishTaskWorkloadWithState(second.workloadId, 'worker', 'failed', null, now, upload), null);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally {
        if (other !== store) await other.close();
        await store.close();
      }
    }
  });
}

test('completion observes a competing result after conditional writes miss', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const sql = (statement) => store.db.executeQuery(CompiledQuery.raw(statement));
  const dag = new DAG({ dagId: 'completion_race', tasks: [task('work', () => 1)] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await sql('CREATE TEMP TABLE completion_attempts (count INTEGER NOT NULL)');
    for (const outcome of ['same', 'different', 'cancelled', 'removed']) {
      const workloadId = randomUUID();
      await store.enqueueTaskWorkload({ workloadId, dagId: dag.dagId, runId: 'run', taskId: 'work',
        mapIndex: -1, tryNumber: 1, queue: 'default', bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'input' });
      const now = new Date();
      assert.ok(await store.claimNextTaskWorkload('worker', 'default', now, new Date(+now + 60_000)));
      await sql('DELETE FROM completion_attempts');
      await sql('INSERT INTO completion_attempts VALUES (0)');
      const competingWrite = outcome === 'removed'
        ? 'DELETE FROM task_workloads WHERE workload_id = OLD.workload_id'
        : `UPDATE task_workloads SET state = '${outcome === 'cancelled' ? 'cancelled' : 'succeeded'}',
            result_payload = '${outcome === 'same' ? 'result' : outcome === 'different' ? 'changed' : ''}',
            worker_id = NULL, lease_expires_at = NULL WHERE workload_id = OLD.workload_id`;
      await sql(`CREATE TEMP TRIGGER competing_completion BEFORE UPDATE OF state ON task_workloads
        BEGIN
          UPDATE completion_attempts SET count = count + 1;
          SELECT CASE WHEN (SELECT count FROM completion_attempts) = 1 THEN RAISE(IGNORE) END;
          ${competingWrite};
          SELECT RAISE(IGNORE);
        END`);
      assert.equal(await store.finishTaskWorkloadWithState(workloadId, 'worker', 'succeeded', 'result', now),
        outcome === 'same' ? 'succeeded' : null, outcome);
      assert.equal((await sql('SELECT count FROM completion_attempts')).rows[0].count, 2);
      await sql('DROP TRIGGER competing_completion');
    }
  } finally { await store.close(); }
});
