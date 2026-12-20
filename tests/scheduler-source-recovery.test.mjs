import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { chmod, mkdir, mkdtemp, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, DagDirectorySource, SchedulerService, task,
} from '../dist/index.js';

const day = (number) => new Date(`2026-01-${String(number).padStart(2, '0')}T01:00:00Z`);
const snapshot = (dags, root) => ({
  sourceRoot: root,
  filePaths: dags.map((dag) => `${root}/${dag.dagId}.ts`),
  dags: dags.map((dag) => ({ dag, sourceFile: `${root}/${dag.dagId}.ts`, parsedAt: day(1) })),
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} keeps the last published DAGs running through source failures`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['old_', 'new_'].map((prefix) => prefix + randomUUID());
    const dags = ids.map((dagId) => new DAG({
      dagId, schedule: '@daily', startDate: day(1), catchup: true,
      isPausedUponCreation: false, tasks: [task('work', () => 'done')],
    }));
    const root = '/virtual/' + ids[0];
    let mode = 'offline';
    const errors = [];
    const source = {
      async load() {
        if (mode === 'offline') throw new Error('Source unavailable');
        if (mode === 'duplicate') return snapshot([dags[0], dags[0]], root);
        return snapshot([mode === 'new' ? dags[1] : dags[0]], root);
      },
    };
    const scheduler = new SchedulerService({
      dags: [dags[1]], dagSource: source, metadataStore: store, onError: (error) => errors.push(error.message),
    });
    let watcherSyncs = 0;
    const syncWatchers = store.syncRegisteredAssetWatcherDefinitions;
    store.syncRegisteredAssetWatcherDefinitions = async function (...args) {
      watcherSyncs += 1;
      return await syncWatchers.apply(this, args);
    };
    try {
      await scheduler.runOnce(day(1));
      await scheduler.runOnce(day(1));
      assert.deepEqual(scheduler.dags, []);
      assert.equal(watcherSyncs, 0);
      assert.equal(await store.getLastAutomatedDagRun(ids[1]), null);
      assert.deepEqual(errors, ['Source unavailable']);
      mode = 'old';
      await scheduler.runOnce(day(1));
      assert.deepEqual(scheduler.dags, [dags[0]]);
      mode = 'offline';
      await scheduler.runOnce(day(2));
      assert.equal(watcherSyncs, 1);
      assert.equal((await store.getLastAutomatedDagRun(ids[0])).dagRun.logicalDate.toISOString(),
        '2026-01-02T00:00:00.000Z');
      mode = 'duplicate';
      await scheduler.runOnce(day(3));
      assert.deepEqual(scheduler.dags, [dags[0]]);
      assert.equal((await store.getLastAutomatedDagRun(ids[0])).dagRun.logicalDate.toISOString(),
        '2026-01-03T00:00:00.000Z');
      mode = 'new';
      await scheduler.runOnce(day(4));
      assert.deepEqual(scheduler.dags, [dags[1]]);
      assert.ok(await store.getLastAutomatedDagRun(ids[1]));
      assert.deepEqual(errors, [
        'Source unavailable', 'Source unavailable', `DAG source returned duplicate DAG ID "${ids[0]}".`,
      ]);
      await scheduler.stop();
      for (const id of ids) assert.equal((await store.getLastAutomatedDagRun(id)).dagRun.state, 'success');
    } finally {
      await scheduler.stop();
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });

  test(`${dialect} retains published DAGs when saving a replacement fails`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['old_', 'new_'].map((prefix) => prefix + randomUUID());
    const dags = ids.map((dagId) => new DAG({ dagId, tasks: [task('work', () => 'done')] }));
    let selected = dags[0];
    const scheduler = new SchedulerService({
      dagSource: { async load() { return snapshot([selected], '/virtual/' + ids[0]); } },
      metadataStore: store,
    });
    const save = store.saveDagDefinition;
    const syncWatchers = store.syncRegisteredAssetWatcherDefinitions;
    try {
      await scheduler.runOnce();
      selected = dags[1];
      store.saveDagDefinition = async () => { throw new Error('Database unavailable'); };
      await assert.rejects(scheduler.runOnce(), /Database unavailable/);
      assert.deepEqual(scheduler.dags, [dags[0]]);
      store.saveDagDefinition = save;
      store.syncRegisteredAssetWatcherDefinitions = async () => { throw new Error('Watcher storage unavailable'); };
      await assert.rejects(scheduler.runOnce(), /Watcher storage unavailable/);
      assert.deepEqual(scheduler.dags, [dags[0]]);
      store.syncRegisteredAssetWatcherDefinitions = syncWatchers;
      await scheduler.runOnce();
      assert.deepEqual(scheduler.dags, [dags[1]]);
    } finally {
      store.saveDagDefinition = save;
      store.syncRegisteredAssetWatcherDefinitions = syncWatchers;
      await scheduler.stop();
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}

async function makeDirectoriesWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeDirectoriesWritable(join(directory, entry.name));
  }
}

test('directory refresh retains pinned bundles and retries file requests', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-source-recovery-'));
  const root = join(directory, 'dags');
  const offline = join(directory, 'offline');
  const store = createSqliteMetadataStore(':memory:');
  const entry = new URL('../dist/index.js', import.meta.url).href;
  const sourceText = (version) => `
    import { DAG, task } from ${JSON.stringify(entry)};
    export const dag = new DAG({
      dagId: 'source_recovery', schedule: '@daily', catchup: true,
      isPausedUponCreation: false, startDate: new Date('2026-01-01T00:00:00Z'),
      tasks: [task('work', () => ${JSON.stringify(version)})],
    });
  `;
  const errors = [];
  const scheduler = new SchedulerService({
    dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }),
    metadataStore: store, onError: (error) => errors.push(error),
  });
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), sourceText('v1'));
    await scheduler.runOnce(day(2));
    const first = await store.getLastAutomatedDagRun('source_recovery');
    await store.enqueueDagFileReparseRequest('dags-folder', 'dag.mjs');
    await rename(root, offline);
    await scheduler.runOnce(day(3));
    const during = await store.getLastAutomatedDagRun('source_recovery');
    assert.equal(during.dagRun.bundleVersion, first.dagRun.bundleVersion);
    assert.equal((await store.listDagFileReparseRequests('dags-folder')).length, 1);
    assert.equal(errors.length, 1);
    await rename(offline, root);
    await writeFile(join(root, 'dag.mjs'), sourceText('v2'));
    const syncWarnings = store.syncDagSourceWarnings;
    try {
      store.syncDagSourceWarnings = async () => { throw new Error('Warning storage unavailable'); };
      await assert.rejects(scheduler.runOnce(day(4)), /Warning storage unavailable/);
      assert.equal((await store.listDagFileReparseRequests('dags-folder')).length, 1);
    } finally {
      store.syncDagSourceWarnings = syncWarnings;
    }
    await scheduler.runOnce(day(4));
    const after = await store.getLastAutomatedDagRun('source_recovery');
    assert.notEqual(after.dagRun.bundleVersion, first.dagRun.bundleVersion);
    assert.equal((await store.listDagFileReparseRequests('dags-folder')).length, 0);
    await scheduler.stop();
    const result = async (run) => (await store.listTaskInstances('source_recovery', run.dagRun.runId))[0].result;
    assert.equal(await result(first), 'v1');
    assert.equal(await result(during), 'v1');
    assert.equal(await result(after), 'v2');
  } finally {
    await scheduler.stop();
    await store.close();
    await makeDirectoriesWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
