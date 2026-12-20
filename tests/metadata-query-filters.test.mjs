import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { asset, createPostgresMetadataStore, createSqliteMetadataStore, CronPartitionTimetable, DAG, LocalExecutor, task }
  from '../dist/index.js';

const date = (day) => new Date(`2026-01-0${day}T00:00:00Z`);

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} filters and pages DAG definitions and run records`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const prefix = 'queries_' + randomUUID();
    const ids = ['alpha', 'beta', 'gamma'].map((name) => prefix + '_' + name);
    const ledger = asset('test://ledger', { name: 'ledger' });
    const dags = [
      new DAG({ dagId: ids[0], dagDisplayName: 'Daily Ledger', owner: ['Finance'], tags: ['daily', 'finance'],
        isPausedUponCreation: false, schedule: '@daily', tasks: [task('work', () => 1)] }),
      new DAG({ dagId: ids[1], dagDisplayName: 'Ledger Consumer', owner: ['Analytics'], tags: ['daily'],
        isPausedUponCreation: true, schedule: ledger, tasks: [task('work', () => 1)] }),
      new DAG({ dagId: ids[2], dagDisplayName: 'Partition Ledger', tags: ['finance'],
        isPausedUponCreation: false, schedule: new CronPartitionTimetable('@daily'), tasks: [task('work', () => 1)] }),
    ];
    const executor = new LocalExecutor({ metadataStore: store });
    const defs = async (options, user) => (await store.listDagDefinitions({ dagIdPrefixPattern: prefix, ...options }, user))
      .items.map((record) => record.definition.dagId).sort();
    const runs = (options) => store.listDagRunBatchRecords({ dagIds: ids, ...options });
    try {
      await executor.run(dags[0], { runId: 'first', logicalDate: date(1), runAfter: date(1),
        triggeringUserName: 'user03@example.test', params: { region: 'eu' } });
      await executor.run(dags[0], { runId: 'second', logicalDate: date(2), runAfter: date(2),
        triggeringUserName: 'user06@example.test', params: { region: 'us' } });
      await store.saveDagDefinition(dags[1].toDefinition());
      await executor.run(dags[2], { runId: 'partition', logicalDate: date(3), runAfter: date(3),
        partitionKey: '2026-01-03', partitionDate: date(3) });
      await store.addDagFavorite('reader', ids[0]);
      await store.setDagSchedulingState(ids[2], 'draining');
      assert.deepEqual(await defs({ isFavorite: true }, 'reader'), [ids[0]]);
      assert.deepEqual(await defs({ isFavorite: false }, 'reader'), [ids[1], ids[2]]);
      assert.deepEqual(await defs({ isFavorite: true }), []);
      assert.deepEqual(await defs({ tags: ['daily', 'finance'], tagsMatchMode: 'all' }), [ids[0]]);
      assert.deepEqual(await defs({ tags: ['daily', 'finance'], tagsMatchMode: 'any' }), ids);
      assert.deepEqual(await defs({ owners: ['finance'] }), [ids[0]]);
      assert.deepEqual(await defs({ paused: true }), [ids[1]]);
      assert.deepEqual(await defs({ schedulingState: 'draining' }), [ids[2]]);
      assert.deepEqual(await defs({ hasAssetSchedule: true, assetDependency: 'ledger' }), [ids[1]]);
      assert.deepEqual(await defs({ isScheduled: true }), ids);
      assert.deepEqual(await defs({ isScheduled: false }), []);
      assert.deepEqual(await defs({ timetableTypes: ['CronPartitionTimetable'] }), [ids[2]]);
      assert.deepEqual(await defs({ dagDisplayNamePattern: 'daily', dagDisplayNamePrefixPattern: 'Daily' }), [ids[0]]);
      assert.deepEqual(await defs({ dagRunStates: [null] }), [ids[1]]);
      assert.deepEqual(await defs({ lastDagRunState: 'success', orderBy: ['-last_run_start_date'] }), [ids[0], ids[2]]);
      const latest = new Map([
        [ids[0], await store.getDagRun(ids[0], 'second')],
        [ids[2], await store.getDagRun(ids[2], 'partition')],
      ]);
      const sortValue = {
        next_dagrun: (item) => item.nextRunInfo?.logicalDate?.getTime() ?? null,
        last_run_state: (item) => latest.get(item.definition.dagId)?.state ?? null,
        last_run_start_date: (item) => latest.get(item.definition.dagId)?.startDate?.getTime() ?? null,
      };
      for (const field of Object.keys(sortValue)) {
        for (const direction of ['', '-']) {
          const page = await store.listDagDefinitions({ dagIdPrefixPattern: prefix, orderBy: [direction + field] });
          assert.equal(page.totalEntries, 3);
          const expected = [...page.items].sort((a, b) => {
            const left = sortValue[field](a);
            const right = sortValue[field](b);
            const comparison = typeof left === 'number' && typeof right === 'number'
              ? left - right : String(left ?? '').localeCompare(String(right ?? ''));
            return (direction ? -comparison : comparison) || a.definition.dagId.localeCompare(b.definition.dagId);
          });
          assert.deepEqual(page.items.map((item) => item.definition.dagId), expected.map((item) => item.definition.dagId), field);
        }
      }
      assert.deepEqual(await defs({ dagRunStartDateGte: new Date('1970-01-01'),
        dagRunEndDateLt: new Date('2100-01-01'), orderBy: ['dag_display_name'] }), [ids[0], ids[2]]);
      const filtered = await runs({ triggeringUserNamePrefixPattern: 'user03', runIdPattern: 'fir',
        logicalDateGte: date(1), logicalDateLt: date(2), confContains: 'eu', states: ['success'], runTypes: ['manual'] });
      assert.deepEqual(filtered.items.map((item) => item.dagRun.runId), ['first']);
      assert.equal((await runs({ partitionKey: '2026-01-03', partitionDateGte: date(3),
        partitionDateLt: new Date('2026-01-04') })).totalEntries, 1);
      assert.equal((await runs({ dagIdPattern: 'alpha|gamma', runIdPrefixPattern: 'p',
        runAfterGt: date(2), runAfterLte: date(3) })).totalEntries, 1);
      assert.equal((await runs({ bundleVersion: null, dagVersions: [1], updatedAtGte: new Date('1970-01-01'),
        updatedAtLt: new Date('2100-01-01') })).totalEntries, 3);
      assert.equal((await runs({ orderByType: 'get', durationGte: 0, durationLt: 1000,
        startDateGte: new Date('1970-01-01'), endDateLte: new Date('2100-01-01') })).totalEntries, 3);
      const options = { cursor: '', pageLimit: 1, orderBy: ['-logical_date', 'run_id'], orderByType: 'get' };
      const first = await runs(options);
      const second = await runs({ ...options, cursor: first.nextCursor });
      const back = await runs({ ...options, cursor: second.previousCursor });
      assert.deepEqual(back.items.map((item) => item.dagRun.runId), first.items.map((item) => item.dagRun.runId));
      for (const invalid of [{ pageLimit: -1 }, { tagsMatchMode: 'bad' }, { states: ['bad'] },
        { runTypes: ['bad'] }, { dagVersions: [0] }, { durationGt: Infinity }, { logicalDateGt: new Date(NaN) }]) {
        await assert.rejects(runs(invalid));
      }
      for (const invalid of [{ tagsMatchMode: 'bad' }, { schedulingState: 'bad' }, { dagRunStates: ['bad'] },
        { orderBy: ['bad'] }, { dagRunStartDateGte: new Date(NaN) }]) await assert.rejects(store.listDagDefinitions(invalid));
    } finally {
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}
