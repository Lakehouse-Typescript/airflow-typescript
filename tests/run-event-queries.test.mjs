import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  AirflowApiServer, asset, createPostgresMetadataStore, createSqliteMetadataStore, DAG, FanOutMapper,
  FixedKeyMapper, IdentityMapper, LocalExecutor, PartitionedAssetTimetable, SchedulerService, SegmentWindow, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} queries run events and consumed assets`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const id = 'events_' + randomUUID();
    const output = asset('test://' + id, { name: 'ledger_' + id });
    const producer = new DAG({ dagId: id + '_producer', tasks: [task('publish', () => 42, { outlets: [output] })] });
    const consumer = new DAG({ dagId: id + '_consumer', schedule: output, isPausedUponCreation: false,
      tasks: [task('read', () => 'ok')] });
    const scheduler = new SchedulerService({ dags: [consumer], metadataStore: store });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const get = async (path, status = 200) => {
      const response = await api.app.inject({ method: 'GET', url: '/api/v2/' + path,
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, status, response.body);
      return response.json();
    };
    try {
      await scheduler.runOnce();
      await new LocalExecutor({ metadataStore: store }).run(producer, { runId: 'manual' });
      await scheduler.runOnce();
      await scheduler.stop();
      const runs = await store.listDagRuns(consumer.dagId);
      assert.equal(runs.length, 1);
      const run = runs[0];
      const events = await store.listDagRunEvents(producer.dagId, 'manual');
      assert.deepEqual(events.map((event) => event.state), ['queued', 'running', 'success']);
      assert.ok(events.every((event) => event.timestamp instanceof Date && Object.isFrozen(event)));
      const taskEvents = await store.listTaskInstanceEvents(producer.dagId, 'manual', 'publish');
      assert.equal(taskEvents.at(-1).state, 'success');
      assert.equal(taskEvents.at(-1).error, null);
      assert.deepEqual(await store.listTaskInstanceEvents(producer.dagId, 'manual', 'missing'), []);
      const consumed = await store.getAssetEventRecordsForDagRun(consumer.dagId, run.runId);
      assert.equal(consumed.length, 1);
      const refs = await store.getAssetEventDagRunReferences([consumed[0].eventId, consumed[0].eventId]);
      assert.equal(refs.get(consumed[0].eventId)[0].runId, run.runId);
      assert.equal((await store.getAssetEventDagRunReferences([])).size, 0);
      const path = `dags/${consumer.dagId}/dagRuns/${encodeURIComponent(run.runId)}/upstreamAssetEvents`;
      const response = await get(path);
      assert.equal(response.total_entries, 1);
      assert.equal(response.asset_events[0].source_dag_id, producer.dagId);
      await get(`dags/${consumer.dagId}/dagRuns/missing/upstreamAssetEvents`, 404);
      const query = (options) => store.listDagRunBatchRecords({ dagIds: [consumer.dagId], ...options });
      assert.equal((await query({ consumingAssetPattern: 'ledger_' + id })).totalEntries, 1);
      assert.equal((await query({ consumingAssetPattern: 'missing%' })).totalEntries, 0);
      assert.equal((await query({ dagIdPrefixPattern: '~~~', runIdPattern: '~', partitionKeyPattern: '' })).totalEntries, 1);
      assert.equal((await query({ orderBy: 'dag_run_id', orderByType: 'get', endDateLt: new Date('1970-01-01') })).totalEntries, 0);
      for (const invalid of [
        { pageOffset: -1 }, { dagIds: [1] }, { teams: [1] }, { tags: [1] }, { bundleVersion: 1 },
        { consumingAssetPattern: 1 }, { confContains: 1 }, { updatedAtLt: new Date(NaN) },
        { startDateGte: new Date(NaN) }, { orderBy: 'duration' },
        { orderBy: Array(11).fill('id'), orderByType: 'get' }, { partitionKey: '' },
      ]) await assert.rejects(query(invalid), undefined, JSON.stringify(invalid));
    } finally {
      await scheduler.stop();
      await api.close();
      try { await store.deleteDagDefinition(consumer.dagId); await store.deleteDagDefinition(producer.dagId); }
      finally { await store.close(); }
    }
  });
}

test('asset events show every scheduled run and include consuming tasks', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const source = asset('test://reference/orders', { name: 'orders' });
  const producer = new DAG({ dagId: 'producer', tasks: [task('publish', () => 1, { outlets: [source] })] });
  const consumers = ['z_consumer', 'a_partitioned', 'm_consumer'].map((dagId, index) => new DAG({
    dagId, isPausedUponCreation: false, maxActiveRuns: 10, batchAssetEvents: false,
    schedule: index === 1 ? new PartitionedAssetTimetable({ assets: source }) : source,
    tasks: [task('read', () => 1, { inlets: [source] })],
  }));
  const scheduler = new SchedulerService({ dags: consumers, metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    await scheduler.runOnce();
    await store.saveDagDefinition(producer.toDefinition());
    const event = await store.createAssetEvent({ asset: source });
    const another = await store.createAssetEvent({ asset: source });
    const partition = await store.createAssetEvent({ asset: source, partitionKey: 'day' });
    await scheduler.runOnce();
    await scheduler.stop();
    const references = await store.getAssetEventDagRunReferences([another.eventId, partition.eventId, event.eventId]);
    assert.deepEqual([...references.keys()], [event.eventId, another.eventId, partition.eventId].sort((a, b) => a.localeCompare(b)));
    for (const eventId of [event.eventId, another.eventId]) {
      const runs = references.get(eventId);
      assert.deepEqual(runs.map((run) => run.dagId), ['m_consumer', 'z_consumer']);
      assert.ok(runs.every((run) => run.state === 'success'));
    }
    assert.deepEqual(references.get(partition.eventId).map((run) => run.dagId), ['a_partitioned']);
    const id = (await store.getAssetRecordByUri(source.uri)).assetId;
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/assets/' + id,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, 200, response.body);
    const details = response.json();
    assert.deepEqual(details.consuming_tasks.map(({ dag_id, task_id }) => [dag_id, task_id]),
      [['a_partitioned', 'read'], ['m_consumer', 'read'], ['z_consumer', 'read']]);
    assert.deepEqual(details.producing_tasks.map(({ dag_id, task_id }) => [dag_id, task_id]), [['producer', 'publish']]);
    assert.deepEqual(details.scheduled_dags.map(({ dag_id }) => dag_id), ['a_partitioned', 'm_consumer', 'z_consumer']);
  } finally {
    await scheduler.stop();
    await api.close();
    await store.close();
  }
});

test('one partition event can be referenced by multiple runs of a fan-out DAG', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const source = asset('test://fanout-reference');
  const dag = new DAG({ dagId: 'fanout_reference', isPausedUponCreation: false, maxActiveRuns: 10,
    schedule: new PartitionedAssetTimetable({ assets: source, defaultPartitionMapper: new FanOutMapper({
      upstreamMapper: new FixedKeyMapper('all'), window: new SegmentWindow(['one', 'two']),
      downstreamMapper: new IdentityMapper(),
    }) }), tasks: [task('work', ({ partitionKey }) => partitionKey)] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: (error) => { throw error; } });
  try {
    await scheduler.runOnce();
    const event = await store.createAssetEvent({ asset: source, partitionKey: 'all' });
    await scheduler.runOnce();
    const runs = await store.listDagRuns(dag.dagId);
    assert.deepEqual(runs.map((run) => run.partitionKey).sort(), ['one', 'two']);
    const references = await store.getAssetEventDagRunReferences([event.eventId]);
    const refs = references.get(event.eventId);
    assert.deepEqual(refs.map((run) => run.runId), runs.map((run) => run.runId).sort((a, b) => a.localeCompare(b)));
    assert.deepEqual(refs.map((run) => run.partitionKey).sort(), ['one', 'two']);
    for (const run of runs) {
      assert.deepEqual((await store.getAssetEventRecordsForDagRun(dag.dagId, run.runId)).map((item) => item.eventId), [event.eventId]);
    }
  } finally { await scheduler.stop(); await store.close(); }
});
