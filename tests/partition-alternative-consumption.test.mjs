import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  asset, createPostgresMetadataStore, createSqliteMetadataStore, DAG, FixedKeyMapper, PartitionedAssetTimetable,
  RollupMapper, SchedulerService, SegmentWindow, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} keeps events from incomplete partition alternatives for later runs`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'alternatives_' + randomUUID();
    const [a, b, c] = ['a', 'b', 'c'].map((name) => asset(`test://${dagId}/${name}`));
    const dag = new DAG({ dagId, isPausedUponCreation: false,
      schedule: new PartitionedAssetTimetable({ assets: a.or(b.and(c)) }),
      tasks: [task('work', () => 1)] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    const publish = (item, partitionKey) => store.createAssetEvent({ asset: item, partitionKey });
    const consumed = async () => Promise.all((await store.listDagRuns(dagId)).map(async (run) => ({
      key: run.partitionKey,
      events: (await store.getAssetEventsForDagRun(dagId, run.runId)).map((event) => event.eventId).sort(),
    })));
    try {
      await scheduler.runOnce();
      const first = await publish(a, 'first');
      const waiting = await publish(b, 'first');
      await scheduler.runOnce();
      assert.deepEqual(await consumed(), [{ key: 'first', events: [first.eventId] }]);

      const completing = await publish(c, 'first');
      const ready = [];
      for (const item of [a, b, c]) ready.push(await publish(item, 'second'));
      await scheduler.runOnce();
      await scheduler.runOnce();
      const runs = await consumed();
      assert.equal(runs.length, 3);
      assert.deepEqual(runs.filter((run) => run.key === 'first').map((run) => run.events).sort(),
        [[first.eventId], [waiting.eventId, completing.eventId].sort()].sort());
      assert.deepEqual(runs.find((run) => run.key === 'second').events, ready.map((event) => event.eventId).sort());
    } finally {
      await scheduler.stop();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} keeps a partial rollup when another partition alternative is ready`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'rollup_alternative_' + randomUUID();
    const direct = asset(`test://${dagId}/direct`);
    const rollup = asset(`test://${dagId}/rollup`);
    const dag = new DAG({ dagId, isPausedUponCreation: false, tasks: [task('work', () => 1)],
      schedule: new PartitionedAssetTimetable({
        assets: direct.or(rollup),
        partitionMapperConfig: { [rollup.uri]: new RollupMapper({
          upstreamMapper: new FixedKeyMapper('group'), window: new SegmentWindow(['one', 'two']),
        }) },
      }),
    });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    const consumed = async () => Promise.all((await store.listDagRuns(dagId)).map(async (run) =>
      (await store.getAssetEventsForDagRun(dagId, run.runId)).map((event) => event.eventId).sort()));
    try {
      await scheduler.runOnce();
      const first = await store.createAssetEvent({ asset: direct, partitionKey: 'group' });
      const one = await store.createAssetEvent({ asset: rollup, partitionKey: 'one' });
      await scheduler.runOnce();
      assert.deepEqual(await consumed(), [[first.eventId]]);
      const two = await store.createAssetEvent({ asset: rollup, partitionKey: 'two' });
      await scheduler.runOnce();
      assert.deepEqual((await consumed()).sort(), [[first.eventId], [one.eventId, two.eventId].sort()].sort());
    } finally {
      await scheduler.stop();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
