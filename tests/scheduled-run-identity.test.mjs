import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

const date = (day) => new Date('2026-01-0' + day + 'T00:00:00Z');
for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} deduplicates scheduled runs by their scheduling identity`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = [];
    try {
      for (const [first, duplicate, different] of [
        [{ partitionDate: date(1), partitionKey: null }, { partitionDate: date(1) }, { partitionDate: date(2) }],
        [{ partitionDate: null, partitionKey: 'day' }, { partitionDate: date(1), partitionKey: 'day' },
          { partitionKey: 'other' }],
        [{ partitionKey: 'day' }, { partitionKey: 'day' }, { partitionKey: 'other' }],
        [{ logicalDate: date(1) }, { logicalDate: date(1) }, { logicalDate: date(2), runAfter: date(3) }],
        [{ logicalDate: null }, { logicalDate: null }, { logicalDate: null, runAfter: date(3) }],
      ]) {
        const dagId = 'schedule_' + randomUUID();
        ids.push(dagId);
        const dag = new DAG({ dagId, isPausedUponCreation: false, tasks: [task('work', () => 1)] });
        await store.saveDagDefinition(dag.toDefinition());
        const base = { dagId, runId: 'first', runType: 'scheduled', state: 'queued', queuedAt: date(2),
          logicalDate: date(1), partitionKey: null, partitionDate: null, dataIntervalStart: null,
          dataIntervalEnd: null, runAfter: date(2), startDate: null, endDate: null };
        const create = (run, assetIds = []) => store.tryCreateScheduledDagRun(run, {
          type: 'dag_run_state', dagId, runId: run.runId, state: 'queued', timestamp: date(3),
        }, {}, 10, assetIds);
        assert.equal(await create({ ...base, ...first }), true);
        assert.equal(await create({ ...base, ...duplicate, runId: 'duplicate' }), false);
        const next = { ...base, ...different, runId: 'next' };
        assert.equal(await create(next, ['missing-event']), false);
        await assert.rejects(create({ ...next, runId: 'first' }), /existing run ID/);
        assert.equal(await create(next), true);
        assert.equal((await store.listDagRuns(dagId)).length, 2);
      }
    } finally {
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}
