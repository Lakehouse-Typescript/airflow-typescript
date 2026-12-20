import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} selects and claims triggers using large queue lists`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'trigger_queues_' + randomUUID();
    const wait = (id, queue) => task(id, (context) => context.defer({ type: 'example.wait', args: {} }), { queue });
    const dag = new DAG({ dagId, tasks: [wait('first', 'fast'), wait('second', 'slow')] });
    const queues = [...Array.from({ length: 101 }, (_, index) => 'other_' + index), 'fast'];
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      const triggers = (await store.listTaskTriggersForExecution(new Date(), 1000)).filter((item) => item.dagId === dagId);
      const first = triggers.find((item) => item.taskId === 'first').triggerId;
      const second = triggers.find((item) => item.taskId === 'second').triggerId;
      const selected = await store.listTaskTriggersForExecution(new Date(), 1000, undefined, queues);
      assert.deepEqual(selected.filter((item) => item.dagId === dagId).map((item) => item.triggerId), [first]);
      const now = new Date();
      const expires = new Date(now.getTime() + 60_000);
      assert.equal(await store.claimTaskTriggerForExecution(second, 'worker', now, expires, 'worker', undefined, queues), null);
      assert.equal((await store.claimTaskTriggerForExecution(first, 'worker', now, expires, 'worker', undefined, queues)).triggerId, first);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
