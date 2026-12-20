import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, assetAlias, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { createTaskContext, getCurrentContext } from '../dist/context.js';

test('task outlets publish partitioned and aliased events with normalized extras', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const orders = asset('test://orders');
  const actual = asset('test://actual');
  const first = assetAlias('first');
  const second = assetAlias('second');
  const dag = new DAG({ dagId: 'outlets', tasks: [task('publish', ({ outletEvents }) => {
    outletEvents.set(orders, { fallback: true });
    assert.deepEqual(outletEvents.get(orders.uri), { fallback: true });
    outletEvents.addPartitions(orders, ['one', 'two', 'one'], { nested: { a: 1, b: [2] } });
    outletEvents.addPartitions(orders.uri, 'three');
    outletEvents.add(first, actual, { nested: { a: 1, b: [2] } });
    outletEvents.add(second.name, actual, { nested: { b: [2], a: 1 } });
    assert.throws(() => outletEvents.get('test://missing'), /does not declare/);
    assert.throws(() => outletEvents.set(actual, {}), /does not declare/);
    assert.throws(() => outletEvents.add('missing', actual), /does not declare/);
    assert.throws(() => outletEvents.add(first, 'test://actual'), /concrete Asset/);
    assert.throws(() => outletEvents.addPartitions(actual, 'one'), /does not declare/);
    assert.throws(() => outletEvents.addPartitions(orders, null), /partition key/);
    assert.throws(() => outletEvents.addPartitions(orders, ['']), /Partition keys/);
    return 'published';
  }, { outlets: [orders, first, second] })] });
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances));
    const events = (await store.listAssetEventRecords(undefined, { sourceDagId: 'outlets' })).items;
    assert.equal(events.length, 4);
    const partitions = events.filter((event) => event.asset.uri === orders.uri);
    assert.deepEqual(partitions.map((event) => event.partitionKey).sort(), ['one', 'three', 'two']);
    assert.deepEqual(partitions.find((event) => event.partitionKey === 'three').extra, { fallback: true });
    const [aliased] = await store.listAssetEventsForAliases(['first', 'second']);
    assert.equal(aliased.asset.uri, actual.uri);
    assert.deepEqual([...aliased.aliases].sort(), ['first', 'second']);
    assert.deepEqual(aliased.extra, { nested: { a: 1, b: [2] } });
  } finally { await store.close(); }
});

for (const persisted of [false, true]) {
  test(`task inlets resolve aliases and deduplicate events (persisted: ${persisted})`, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : null;
    const actual = asset('test://actual');
    const other = asset('test://other');
    const alias = assetAlias('latest');
    const publish = task('publish', ({ outletEvents }) => {
      outletEvents.add(alias, actual, { rows: 2 });
    }, { outlets: [alias] });
    const unrelated = task('unrelated', () => 1, { outlets: [other] });
    const readAlias = task('read_alias', ({ inletEvents }) => {
      const [event] = inletEvents[alias.name];
      return { uri: event.asset.uri, extra: event.extra, count: inletEvents[alias.name].length,
        unrelated: inletEvents[other.uri]?.length ?? 0 };
    }, { inlets: [alias] }).dependsOn(publish, unrelated);
    const readBoth = task('read_both', ({ inletEvents }) => ({
      byUri: inletEvents[actual.uri].map((event) => event.eventId),
      byAlias: inletEvents[alias.name].map((event) => event.eventId),
    }), { inlets: [actual, alias] }).dependsOn(publish, unrelated);
    try {
      const dag = new DAG({ dagId: 'inlet_aliases', tasks: [publish, unrelated, readAlias, readBoth] });
      const result = await new LocalExecutor(store ? { metadataStore: store } : {}).run(dag, { runId: 'run' });
      assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances));
      const instances = Object.fromEntries(result.taskInstances.map((instance) => [instance.taskId, instance]));
      assert.deepEqual(instances.read_alias.result, { uri: actual.uri, extra: { rows: 2 }, count: 1, unrelated: 0 });
      assert.equal(instances.read_both.result.byUri.length, 1);
      assert.deepEqual(instances.read_both.result.byUri, instances.read_both.result.byAlias);
    } finally { await store?.close(); }
  });
}

test('task contexts without a metadata runtime use the current run cache', async () => {
  assert.throws(getCurrentContext, /no active task context/);
  const options = {
    dagId: 'local', runId: 'run', mapIndex: -1, tryNumber: 1, logicalDate: null,
    partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
    dagRun: {}, taskInstance: {}, params: {}, xcomValues: new Map(), mappedTaskLengths: new Map(),
  };
  const source = createTaskContext({ ...options, taskId: 'source' });
  assert.throws(() => source.xcom.push('', 1), /keys/);
  source.xcom.push('value', { count: 1 });
  const { client, xcom } = createTaskContext({ ...options, taskId: 'reader' });
  assert.deepEqual(await client.getXCom({ key: 'value', taskId: 'source' }), { count: 1 });
  assert.equal(await client.getXCom({ key: 'missing', taskId: 'source' }), null);
  await assert.rejects(client.getXCom({ key: 'value', taskId: 'source', runId: 'other' }), /metadata-backed/);
  await assert.rejects(client.getXCom({ key: 'missing', taskId: 'source', includePriorDates: true }), /metadata-backed/);
  await assert.rejects(client.setXCom({ key: 'value', taskId: 'source', value: 2 }), /metadata-backed/);
  await assert.rejects(xcom.pushAsync('', 1), /keys/);
  await client.setXCom({ key: 'local', value: 2 });
  assert.equal(xcom.pull('reader', 'local'), 2);
});
