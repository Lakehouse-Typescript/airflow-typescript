import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';
import {
  asset, ChainMapper, createPostgresMetadataStore, createSqliteMetadataStore, DAG, FanOutMapper,
  FixedKeyMapper, IdentityMapper, loadAirflowPluginsFromConfig, PartitionedAssetTimetable,
  registerPartitionMapper, RollupMapper, SchedulerService, SegmentWindow, task,
} from '../dist/index.js';
import { deserializePartitionMapper, serializePartitionMapper } from '../dist/partition-mappers/base.js';
import { deserializeTimetable } from '../dist/timetable/serialization.js';
import { RegionalMapper, partitionMapperFactories } from './fixtures/custom-partition-mapper.mjs';

const execute = promisify(execFile);
const mapper = () => new RegionalMapper('eu');
const rollup = () => new RollupMapper({ upstreamMapper: mapper(), window: new SegmentWindow(['a', 'b']) });

test('custom partition mappers round-trip in composite mappers', () => {
  registerPartitionMapper('example.regional.v1', partitionMapperFactories['example.regional.v1']);
  const composites = [
    rollup(),
    new FanOutMapper({
      upstreamMapper: new FixedKeyMapper('all'), window: new SegmentWindow(['a', 'b']), downstreamMapper: mapper(),
    }),
    new ChainMapper([mapper(), new IdentityMapper()]),
  ];
  for (const composite of composites) {
    const definition = JSON.parse(JSON.stringify(serializePartitionMapper(composite)));
    const restored = deserializePartitionMapper(definition);
    assert.deepEqual(serializePartitionMapper(restored), definition);
    const key = composite instanceof FanOutMapper ? 'all' : 'eu::a';
    assert.deepEqual(restored.mapPartitionKey(key), composite.mapPartitionKey(key));
  }
  const restored = deserializePartitionMapper(serializePartitionMapper(rollup()));
  assert.deepEqual(restored.expectedUpstreamKeys('all'), ['eu::a', 'eu::b']);
});

test('custom partition mapper factories validate types and data', () => {
  assert.throws(() => registerPartitionMapper('bad name', () => null), /Partition mapper type/);
  assert.throws(() => registerPartitionMapper('example.regional.v1', () => null), /already registered/);
  assert.throws(() => deserializePartitionMapper({ type: 'custom', name: 'missing', data: {} }), /not registered/);
  assert.throws(() => deserializePartitionMapper({ type: 'custom', name: 'example.regional.v1', data: [] }),
    /JSON object/);
  assert.throws(() => serializePartitionMapper({ type: 'invalid', serialize: () => ({ bad: Infinity }) }),
    /finite numbers/);
  registerPartitionMapper('invalid.mapper', () => ({}));
  assert.throws(() => deserializePartitionMapper({ type: 'custom', name: 'invalid.mapper', data: {} }), /matching/);
});

test('a separate process restores nested mappers from provider configuration', async () => {
  const entry = new URL('../dist/index.js', import.meta.url).href;
  const serialization = new URL('../dist/partition-mappers/base.js', import.meta.url).href;
  const config = fileURLToPath(new URL('./fixtures/custom-partition-mapper.mjs', import.meta.url));
  const definition = JSON.stringify(serializePartitionMapper(rollup()));
  const script = `
    import { loadAirflowPluginsFromConfig } from ${JSON.stringify(entry)};
    import { deserializePartitionMapper } from ${JSON.stringify(serialization)};
    await loadAirflowPluginsFromConfig(process.env.CONFIG);
    const mapper = deserializePartitionMapper(JSON.parse(process.env.DEFINITION));
    process.stdout.write(JSON.stringify(mapper.expectedUpstreamKeys('all')));
  `;
  const { stdout } = await execute(process.execPath, ['--input-type=module', '-e', script], {
    env: { ...process.env, CONFIG: config, DEFINITION: definition },
  });
  assert.deepEqual(JSON.parse(stdout), ['eu::a', 'eu::b']);
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} waits for custom rollup keys across scheduler restarts`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 60_000,
  }, async () => {
    await loadAirflowPluginsFromConfig(fileURLToPath(new URL('./fixtures/custom-partition-mapper.mjs', import.meta.url)));
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'rollup_' + randomUUID();
    const source = asset('test://' + dagId);
    const makeDag = () => new DAG({
      dagId, catchup: true, isPausedUponCreation: false,
      schedule: new PartitionedAssetTimetable({ assets: source, defaultPartitionMapper: rollup() }),
      tasks: [task('work', ({ partitionKey }) => partitionKey)],
    });
    const first = new SchedulerService({ dags: [makeDag()], metadataStore: store });
    let second;
    try {
      await first.runOnce();
      await store.createAssetEvent({ asset: source, partitionKey: 'eu::a' });
      await first.runOnce();
      assert.equal((await store.listDagRuns(dagId)).length, 0);
      await first.stop();
      await store.createAssetEvent({ asset: source, partitionKey: 'eu::b' });
      const definition = await store.getDagDefinition(dagId);
      const restored = deserializeTimetableFromDefinition(definition);
      const dag = new DAG({ dagId, catchup: true, isPausedUponCreation: false, schedule: restored,
        tasks: [task('work', ({ partitionKey }) => partitionKey)] });
      second = new SchedulerService({ dags: [dag], metadataStore: store });
      await second.runOnce();
      await second.stop();
      const runs = await store.listDagRuns(dagId);
      assert.equal(runs.length, 1);
      assert.equal(runs[0].partitionKey, 'all');
      assert.equal(runs[0].state, 'success');
    } finally {
      await first.stop();
      await second?.stop();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}

function deserializeTimetableFromDefinition(definition) {
  return deserializeTimetable(definition.timetableDefinition, definition.assetScheduleDefinition);
}
