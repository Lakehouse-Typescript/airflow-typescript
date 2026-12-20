import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, mkdir, rm, writeFile, readdir, chmod } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  DAG, createPostgresMetadataStore, createSqliteMetadataStore, DagDirectorySource, DagProcessorService,
  loadAirflowPluginsFromConfig, planBackfillRuns, registerTimetable, task,
} from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';
import { deserializeTimetable, serializeTimetable } from '../dist/timetable/serialization.js';
import { serializeCustomTimetable } from '../dist/timetable/custom.js';
import { IntervalTimetable, timetableFactories } from './fixtures/custom-timetable.mjs';

const execute = promisify(execFile);
const date = (hour) => new Date(Date.UTC(2026, 0, 1, hour));

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('custom timetables round-trip and plan backfills', () => {
  registerTimetable('example.interval.v1', timetableFactories['example.interval.v1']);
  const dag = new DAG({ dagId: 'custom', schedule: new IntervalTimetable(3_600_000), startDate: date(0),
    tasks: [task('work', () => 1)] });
  const definition = JSON.parse(JSON.stringify(dag.toDefinition()));
  assert.deepEqual(definition.timetableDefinition, {
    type: 'custom', name: 'example.interval.v1', data: { intervalMs: 3_600_000 },
  });
  const restored = deserializeDAGDefinition(definition);
  assert.ok(restored.timetable instanceof IntervalTimetable);
  assert.deepEqual(restored.toDefinition().timetableDefinition, definition.timetableDefinition);
  assert.deepEqual(planBackfillRuns(definition, date(0), date(2), false, date(10))
    .map((run) => run.logicalDate.toISOString()), [date(0), date(1), date(2)].map((d) => d.toISOString()));
});

test('custom timetable serialization and registration validate their inputs', () => {
  registerTimetable('example.interval.v1', timetableFactories['example.interval.v1']);
  assert.throws(() => serializeCustomTimetable({
    timetableType: 'partitioned', description: 'partitioned', periodic: true, partitioned: true,
    nextRunInfo() {}, serialize: () => ({}),
  }), /iterPartitionRunInfos/);
  assert.throws(() => serializeTimetable({ description: 'unknown', periodic: true, nextRunInfo() {} }),
    /timetableType and serialize/);
  assert.throws(() => registerTimetable('bad type', () => null), /Timetable type/);
  assert.throws(() => registerTimetable('example.interval.v1', () => null), /already registered/);
  assert.throws(() => deserializeTimetable({ type: 'custom', name: 'missing', data: {} }), /not registered/);
  assert.throws(() => deserializeTimetable({ type: 'custom', name: 'example.interval.v1', data: [] }), /JSON object/);
  assert.throws(() => serializeTimetable({ ...new IntervalTimetable(1), serialize: () => ({ value: NaN }) }),
    /finite numbers/);
  registerTimetable('invalid.factory', () => ({}));
  assert.throws(() => deserializeTimetable({ type: 'custom', name: 'invalid.factory', data: {} }), /matching/);
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} filters persisted DAGs by custom timetable type`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'custom_' + randomUUID();
    const dag = new DAG({ dagId, schedule: new IntervalTimetable(3_600_000), tasks: [task('work', () => 1)] });
    try {
      await store.saveDagDefinition(dag.toDefinition());
      const page = await store.listDagDefinitions({ timetableTypes: ['example.interval.v1'] });
      assert.ok(page.items.some((record) => record.definition.dagId === dagId));
      const other = await store.listDagDefinitions({ timetableTypes: ['another.type'] });
      assert.ok(!other.items.some((record) => record.definition.dagId === dagId));
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}

test('separate schedulers restore a custom timetable from provider configuration', { timeout: 120_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-custom-timetable-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const database = join(directory, 'metadata.db');
  const config = new URL('./fixtures/custom-timetable.mjs', import.meta.url).href;
  const entry = new URL('../dist/index.js', import.meta.url).href;
  const store = createSqliteMetadataStore(database);
  let processor;
  let cli;
  let cliExit;
  let cliErrors = '';
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(entry)};
      import { IntervalTimetable } from ${JSON.stringify(config)};
      export const dag = new DAG({
        dagId: 'custom_scheduled', schedule: new IntervalTimetable(3600000),
        startDate: new Date('2026-01-01T00:00:00Z'), isPausedUponCreation: false,
        tasks: [task('work', () => 'done')],
      });
    `);
    processor = new DagProcessorService({
      dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: cache }), metadataStore: store,
    });
    await processor.runOnce();
    const script = `
      import { createSqliteMetadataStore, loadAirflowPluginsFromConfig, ProcessTaskRunner, SchedulerService }
        from ${JSON.stringify(entry)};
      await loadAirflowPluginsFromConfig(process.env.PROVIDER_FILE);
      const store = createSqliteMetadataStore(process.env.DB_FILE);
      const scheduler = new SchedulerService({
        metadataStore: store, useSerializedDagDefinitions: true, bundleCacheDir: process.env.BUNDLE_CACHE,
        taskRunner: new ProcessTaskRunner({ providerConfigPath: process.env.PROVIDER_FILE }),
      });
      try {
        await scheduler.runOnce(new Date('2026-01-01T01:01:00Z'));
        await scheduler.stop();
        const runs = await store.listDagRuns('custom_scheduled');
        if (runs.length !== 1 || runs[0].state !== 'success') throw new Error(JSON.stringify(runs));
      } finally {
        await scheduler.stop();
        await store.close();
      }
    `;
    const providerFile = fileURLToPath(config);
    const schedulerFile = join(directory, 'scheduler.mjs');
    await writeFile(schedulerFile, script);
    await execute(process.execPath, [schedulerFile], {
      env: { ...process.env, PROVIDER_FILE: providerFile, DB_FILE: database, BUNDLE_CACHE: cache },
    });
    assert.equal((await store.getDagDefinition('custom_scheduled')).timetableDefinition.name,
      'example.interval.v1');
    const cliFile = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
    cli = spawn(process.execPath, [cliFile, 'scheduler', '--database', 'sqlite:' + database,
      '--provider-config', providerFile, '--bundle-cache-dir', cache, '--api-url', 'http://127.0.0.1:1',
      '--api-token', 'test', '--execution-api-request-timeout', '1000', '--poll-interval', '100',
      '--shutdown-grace-period', '1000'], { stdio: ['ignore', 'ignore', 'pipe'] });
    cliExit = once(cli, 'exit');
    cli.stderr.on('data', (chunk) => { cliErrors += chunk; });
    const deadline = Date.now() + 60_000;
    while ((await store.listDagRuns('custom_scheduled')).length < 2) {
      if (cli.exitCode !== null || Date.now() > deadline) {
        throw new Error('CLI scheduler did not restore the timetable: ' + cliErrors);
      }
      await delay(50);
    }
    await loadAirflowPluginsFromConfig(providerFile);
  } finally {
    if (cli !== undefined && cli.exitCode === null) cli.kill('SIGTERM');
    await cliExit;
    await processor?.stop();
    await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('custom timetables require both a type and a callable serializer', () => {
  const timetable = { description: 'custom', periodic: true, nextRunInfo() {} };
  assert.throws(() => serializeCustomTimetable({ ...timetable, timetableType: 'example.partial' }),
    /timetableType and serialize/);
  assert.throws(() => serializeCustomTimetable({ ...timetable, serialize: () => ({}) }),
    /timetableType and serialize/);
  assert.throws(() => serializeCustomTimetable({ ...timetable, timetableType: 'example.partial', serialize: null }),
    /serialize must be a function/);
});
