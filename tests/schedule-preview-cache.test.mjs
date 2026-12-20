import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, CronDataIntervalTimetable, DAG, task } from '../dist/index.js';

test('schedule previews read legacy values and replace invalid or future caches', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({
    dagId: 'preview_cache', schedule: new CronDataIntervalTimetable('0 0 * * *'), catchup: true,
    startDate: new Date('2026-01-01T00:00:00Z'), isPausedUponCreation: false,
    tasks: [task('work', () => 1)],
  });
  const now = new Date('2026-01-04T12:00:00Z');
  const update = (value) => store.db.updateTable('dags').set({ next_run_info_json: value })
    .where('dag_id', '=', dag.dagId).execute();
  const read = () => store.db.selectFrom('dags').select('next_run_info_json')
    .where('dag_id', '=', dag.dagId).executeTakeFirstOrThrow();
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const initial = (await store.getDagDefinitionRecord(dag.dagId)).nextRunInfo;
    assert.equal(initial.runAfter.toISOString(), '2026-01-02T00:00:00.000Z');
    const legacy = {
      logicalDate: '2026-01-01T00:00:00.000Z',
      dataInterval: { start: '2026-01-01T00:00:00.000Z', end: '2026-01-02T00:00:00.000Z' },
      runAfter: '2026-01-02T00:00:00.000Z',
    };
    await update(JSON.stringify(legacy));
    assert.equal((await store.getDagDefinitionRecord(dag.dagId)).nextRunInfo.runAfter.toISOString(), legacy.runAfter);
    for (const invalid of ['{', JSON.stringify({ value: { runAfter: 'invalid' } }),
      JSON.stringify({ ...legacy, calculatedAt: '2027-01-01T00:00:00Z', runAfter: '2026-01-03T00:00:00Z' })]) {
      await update(invalid);
      await store.refreshDagSchedulePreview(dag, now);
      const cached = JSON.parse((await read()).next_run_info_json).value;
      assert.equal(cached.runAfter, legacy.runAfter);
      assert.equal(cached.calculatedAt, now.toISOString());
      assert.equal((await store.getDagDefinitionRecord(dag.dagId)).nextRunInfo.logicalDate.toISOString(), legacy.logicalDate);
    }
  } finally {
    await store.close();
  }
});
