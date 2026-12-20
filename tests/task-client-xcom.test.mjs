import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} task clients read mapped and prior-run XCom values`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'client_xcom_' + randomUUID();
    const source = task('source', () => 'source');
    const mapped = task('mapped', (_, args) => args.value).expand({ value: [4, 5, 6] });
    const reader = task('reader', async ({ client, logicalDate }) => {
      const day = logicalDate?.getUTCDate() ?? 0;
      const prior = await client.getXCom({ key: 'checkpoint', taskId: 'source', includePriorDates: true });
      const all = await client.getXCom({ key: 'return_value', taskId: 'mapped', mapIndex: null });
      const one = await client.getXCom({ key: 'return_value', taskId: 'mapped', mapIndex: 1 });
      const previousMap = await client.getXCom({ key: 'mapped_checkpoint', taskId: 'mapped',
        mapIndex: null, includePriorDates: true });
      assert.equal(await client.getXCom({ key: 'missing', taskId: 'source', includePriorDates: true }), null);
      assert.equal(await client.getXCom({ key: 'checkpoint', taskId: 'source', runId: 'missing',
        includePriorDates: true }), null);
      await assert.rejects(client.setXCom({ key: 'x', taskId: 'missing', value: 1 }), /not found/);
      await assert.rejects(client.getXCom({ key: 'x', mapIndex: -2 }), /map index/);
      await assert.rejects(client.getXCom({ key: 'x', regionIndex: 1, regionId: null }), /region/);
      await client.setXCom({ key: 'checkpoint', taskId: 'source', value: day });
      for (const index of [0, 1, 2]) {
        await client.setXCom({ key: 'mapped_checkpoint', taskId: 'mapped', mapIndex: index, value: day + index });
      }
      return { prior, all, one, previousMap };
    }).dependsOn(source, mapped);
    const dag = new DAG({ dagId, tasks: [source, mapped, reader] });
    const executor = new LocalExecutor({ metadataStore: store });
    try {
      for (const day of [1, 2, 3, 0]) {
        const result = await executor.run(dag, {
          runId: 'run_' + day, logicalDate: day === 0 ? null : new Date(Date.UTC(2026, 0, day)),
        });
        const instance = result.taskInstances.find((item) => item.taskId === 'reader');
        assert.equal(result.dagRun.state, 'success', JSON.stringify(instance.error));
        assert.deepEqual(instance.result, {
          prior: day > 1 ? day - 1 : null, all: [4, 5, 6], one: 5,
          previousMap: day > 1 ? [day - 1, day, day + 1] : null,
        });
      }
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
