import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  asset, assetAlias, AssetAndTimeSchedule, AssetOrTimeSchedule, createPostgresMetadataStore,
  createSqliteMetadataStore, CronDataIntervalTimetable, DAG, LocalExecutor, task,
} from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} filters combined schedules and latest run dates`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const prefix = 'schedule_' + randomUUID();
    const source = asset('test://' + prefix, { name: 'ledger' }).and(assetAlias('updates'));
    const timetable = () => new CronDataIntervalTimetable('@daily');
    const schedules = [
      new AssetAndTimeSchedule({ assets: source, timetable: timetable() }),
      new AssetOrTimeSchedule({ assets: source, timetable: timetable() }),
      source,
      null,
    ];
    const dags = schedules.map((schedule, index) => new DAG({
      dagId: prefix + '_' + index, isPausedUponCreation: false, schedule, tasks: [task('work', () => 1)],
    }));
    const definitions = async (options) => (await store.listDagDefinitions({ dagIdPrefixPattern: prefix, ...options }))
      .items.map((record) => record.definition.dagId).sort();
    try {
      for (const dag of dags) await store.saveDagDefinition(dag.toDefinition());
      assert.deepEqual(await definitions({ timetableTypes: ['AssetAndTimeSchedule'] }), [dags[0].dagId]);
      assert.deepEqual(await definitions({ timetableTypes: ['AssetOrTimeSchedule'] }), [dags[1].dagId]);
      assert.deepEqual(await definitions({ timetableTypes: ['AssetTriggeredTimetable'] }), [dags[2].dagId]);
      assert.deepEqual(await definitions({ timetableTypes: ['NullTimetable'] }), [dags[3].dagId]);
      assert.deepEqual(await definitions({ assetDependency: 'updates' }), dags.slice(0, 3).map((dag) => dag.dagId));
      assert.deepEqual(await definitions({ assetDependency: 'ledger' }), dags.slice(0, 3).map((dag) => dag.dagId));
      await new LocalExecutor({ metadataStore: store }).run(dags[0], { runId: 'finished' });
      await createManualDagRun(store, { dagId: dags[1].dagId, runId: 'queued', logicalDate: null, triggeredBy: 'cli' });
      const finished = await store.getDagRun(dags[0].dagId, 'finished');
      assert.ok(finished.startDate && finished.endDate);
      assert.deepEqual(await definitions({ dagRunStartDateGte: finished.startDate,
        dagRunStartDateLte: finished.startDate, dagRunEndDateGte: finished.endDate,
        dagRunEndDateLte: finished.endDate }), [dags[0].dagId]);
      assert.deepEqual(await definitions({ dagRunStartDateGt: finished.startDate }), []);
      assert.deepEqual(await definitions({ dagRunEndDateLt: finished.endDate }), []);
      assert.deepEqual(await definitions({ dagRunStartDateGte: new Date(0) }), [dags[0].dagId]);
      const changed = await store.setDagSchedulingStateForFilter('draining', {
        dagIdPattern: dags[0].dagId + '|' + dags[2].dagId,
      });
      assert.deepEqual(changed.items.map((record) => record.definition.dagId), [dags[0].dagId, dags[2].dagId]);
      const none = await store.setDagSchedulingStateForFilter('paused', { dagIdPrefixPattern: '___' });
      assert.equal(none.totalEntries, 0);
      assert.equal((await store.getDagDefinitionRecord(dags[1].dagId)).schedulingState, 'active');
    } finally {
      try { for (const dag of dags) await store.deleteDagDefinition(dag.dagId); } finally { await store.close(); }
    }
  });
}
