import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DagDirectorySource, DagProcessorService,
  ProcessTaskRunner, SchedulerService, TriggererService,
} from '../dist/index.js';
import { createPinnedDeadlineResolver } from '../dist/deadline-callback-resolver.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('scheduler and standalone triggerer run deadlines from the pinned bundle', { timeout: 120_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-deadline-'));
  const root = join(directory, 'dags');
  const output = join(directory, 'callbacks.log');
  const cache = join(directory, 'cache');
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const processor = new DagProcessorService({ metadataStore: store,
    dagSource: new DagDirectorySource({ rootDir: root, bundleName: 'deadlines', bundleCacheDir: cache }) });
  const errors = [];
  let scheduler, triggerer;
  const source = (version) => `
    import { appendFile } from 'node:fs/promises';
    import { AsyncCallback, DAG, DeadlineAlert, DeadlineReference, SyncCallback, task }
      from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
    const record = async ({ context, tag }) => appendFile(${JSON.stringify(output)}, JSON.stringify({
      version: ${JSON.stringify(version)}, tag, name: context.deadline.name, run: context.dag_run.runId,
    }) + '\\n');
    const reference = DeadlineReference.FIXED_DATETIME(new Date(0));
    const deadline = [
      new DeadlineAlert({ name: 'sync', reference, intervalMs: 0, callback: new SyncCallback(record, { kwargs: { tag: 's' } }) }),
      new DeadlineAlert({ name: 'async', reference, intervalMs: 0, callback: new AsyncCallback(record, { kwargs: { tag: 'a' } }) }),
      new DeadlineAlert({ name: 'logical', reference: DeadlineReference.DAGRUN_LOGICAL_DATE, intervalMs: 0,
        callback: new SyncCallback(record) }),
      new DeadlineAlert({ name: 'average', reference: DeadlineReference.AVERAGE_RUNTIME({ maxRuns: 2, minRuns: 2 }),
        intervalMs: 0, callback: new SyncCallback(record) }),
    ];
    export const dag = new DAG({ dagId: 'pinned_deadlines', isPausedUponCreation: false,
      tasks: [task('work', () => 1)], deadline });`;
  const states = async () => Object.fromEntries((await store.db.selectFrom('dag_run_deadlines')
    .select(['deadline_name', 'state']).where('dag_id', '=', 'pinned_deadlines').execute())
    .map((row) => [row.deadline_name, row.state]));
  const waitFor = async (name, state) => {
    for (let attempt = 0; attempt < 500; attempt++) {
      if ((await states())[name] === state) return;
      await delay(50);
    }
    assert.fail(name + ' did not reach ' + state + ': ' + JSON.stringify({ states: await states(), errors }));
  };
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), source('first'));
    await processor.runOnce();
    assert.deepEqual((await store.listDagImportErrors()).items, []);
    assert.equal((await store.getDagDefinitionRecord('pinned_deadlines'))?.definition.deadline?.length, 4);
    const created = await api.app.inject({ method: 'POST', url: '/api/v2/dags/pinned_deadlines/dagRuns',
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null } });
    assert.equal(created.statusCode, 200, created.body);
    await writeFile(join(root, 'dag.mjs'), source('second'));
    await processor.runOnce();
    scheduler = new SchedulerService({ metadataStore: store, useSerializedDagDefinitions: true, bundleCacheDir: cache,
      embeddedTriggerer: false, taskRunner: new ProcessTaskRunner(), onError: (error) => errors.push(error.message) });
    await scheduler.runOnce();
    assert.equal(Object.keys(await states()).length, 4, JSON.stringify(errors));
    await waitFor('sync', 'delivered');
    await scheduler.runOnce();
    await waitFor('average', 'skipped');
    assert.equal((await states()).logical, 'skipped');
    const resolver = createPinnedDeadlineResolver({ metadataStore: store, bundleCacheDir: join(directory, 'trigger-cache') });
    assert.equal(await resolver({ dagId: 'missing', runId: 'missing', name: 'async' }), null);
    triggerer = new TriggererService({ metadataStore: store, bundleCacheDir: join(directory, 'trigger-cache'),
      onError: (error) => errors.push(error.message) });
    await triggerer.runOnce();
    await waitFor('async', 'delivered');
    const records = (await readFile(output, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.deepEqual(records.sort((a, b) => a.name.localeCompare(b.name)), [
      { version: 'first', tag: 'a', name: 'async', run: 'run' },
      { version: 'first', tag: 's', name: 'sync', run: 'run' },
    ]);
    assert.deepEqual(errors, []);
  } finally {
    await scheduler?.stop();
    await triggerer?.stop();
    await processor.stop();
    await api.close();
    await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
