import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  asset, assetAlias, createPostgresMetadataStore, createSqliteMetadataStore, DAG, PartitionedAssetTimetable,
  SchedulerService, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  for (const catchup of [false, true]) {
    test(`${dialect} retains incomplete asset alternatives with catchup ${catchup}`, {
      skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
      timeout: 60_000,
    }, async () => {
      const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
        : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
      const dagId = 'alternatives_' + randomUUID();
      const [a, b, c] = ['a', 'b', 'c'].map((name) => asset(`test://${dagId}/${name}`));
      const dag = new DAG({ dagId, catchup, isPausedUponCreation: false,
        schedule: a.or(b.and(c)), tasks: [task('work', () => 1)] });
      const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
      const consumed = async () => Promise.all((await store.listDagRuns(dagId)).map(async (run) =>
        (await store.getAssetEventsForDagRun(dagId, run.runId)).map((event) => event.eventId).sort()));
      try {
        await scheduler.runOnce();
        const first = await store.createAssetEvent({ asset: a });
        const waiting = await store.createAssetEvent({ asset: b });
        await scheduler.runOnce();
        assert.deepEqual(await consumed(), [[first.eventId]]);
        const completing = await store.createAssetEvent({ asset: c });
        await scheduler.runOnce();
        assert.deepEqual((await consumed()).sort(), [[first.eventId], [waiting.eventId, completing.eventId].sort()].sort());
        const ready = [];
        for (const item of [a, b, c]) ready.push(await store.createAssetEvent({ asset: item }));
        await scheduler.runOnce();
        assert.deepEqual((await consumed()).sort(), [
          [first.eventId], [waiting.eventId, completing.eventId].sort(), ready.map((event) => event.eventId).sort(),
        ].sort());
      } finally {
        await scheduler.stop();
        try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
      }
    });
  }
}

for (const partitioned of [false, true]) {
  test(`nested alternatives retain each unfinished pair (partitioned: ${partitioned})`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const [a, b, c, d] = ['a', 'b', 'c', 'd'].map((name) => asset('test://pairs/' + name));
    const expression = a.and(b).or(c.and(d));
    const dag = new DAG({ dagId: 'pairs', isPausedUponCreation: false, tasks: [task('work', () => 1)],
      schedule: partitioned ? new PartitionedAssetTimetable({ assets: expression }) : expression });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    const publish = (item) => store.createAssetEvent({ asset: item, ...(partitioned ? { partitionKey: 'day' } : {}) });
    const consumed = async () => Promise.all((await store.listDagRuns(dag.dagId)).map(async (run) =>
      (await store.getAssetEventsForDagRun(dag.dagId, run.runId)).map((event) => event.eventId).sort()));
    try {
      await scheduler.runOnce();
      const first = await publish(a), waiting = await publish(c);
      await scheduler.runOnce();
      assert.deepEqual(await consumed(), []);
      const completesFirst = await publish(b);
      await scheduler.runOnce();
      assert.deepEqual(await consumed(), [[first.eventId, completesFirst.eventId].sort()]);
      const completesSecond = await publish(d);
      await scheduler.runOnce();
      assert.deepEqual((await consumed()).sort(), [
        [first.eventId, completesFirst.eventId].sort(), [waiting.eventId, completesSecond.eventId].sort(),
      ].sort());
    } finally { await scheduler.stop(); await store.close(); }
  });

  test(`an asset and its alias can share one event (partitioned: ${partitioned})`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const output = asset('test://shared/output');
    const expression = output.and(assetAlias('updates'));
    const dag = new DAG({ dagId: 'shared', isPausedUponCreation: false, tasks: [task('work', () => 1)],
      schedule: partitioned ? new PartitionedAssetTimetable({ assets: expression }) : expression });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    try {
      await scheduler.runOnce();
      const event = await store.createAssetEvent({ asset: output, aliases: ['updates'],
        ...(partitioned ? { partitionKey: 'day' } : {}) });
      await scheduler.runOnce();
      const runs = await store.listDagRuns(dag.dagId);
      assert.equal(runs.length, 1);
      assert.deepEqual((await store.getAssetEventsForDagRun(dag.dagId, runs[0].runId)).map((item) => item.eventId), [event.eventId]);
      await scheduler.runOnce();
      assert.equal((await store.listDagRuns(dag.dagId)).length, 1);
    } finally { await scheduler.stop(); await store.close(); }
  });
}
