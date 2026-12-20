import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  asset, AssetWatcher, createPostgresMetadataStore, createSqliteMetadataStore,
  DAG, DagProcessorService, eventTrigger, SchedulerService, task, TriggerRegistry,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} keeps independent bundle metadata and watchers during refresh`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID();
    const ids = ['a_', 'b_', 'static_'].map((prefix) => prefix + suffix);
    const names = ['bundle_a_', 'bundle_b_'].map((prefix) => prefix + suffix);
    const uris = ['a', 'b'].map((name) => `test://${suffix}/${name}`);
    const now = new Date('2026-01-01T00:00:00Z');
    const makeDag = (id, uri) => new DAG({
      dagId: id, tasks: [task('work', () => 1, {
        outlets: [asset(uri, { watchers: [new AssetWatcher('watch', eventTrigger('test', { uri }))] })],
      })],
    });
    const dags = [makeDag(ids[0], uris[0]), makeDag(ids[1], uris[1])];
    let includeA = true;
    const sources = names.map((name, index) => ({
      bundleName: name,
      async load() {
        const present = index !== 0 || includeA;
        const root = '/virtual/' + name;
        const version = (index === 0 && !includeA ? 'c' : index === 0 ? 'a' : 'b').repeat(64);
        return {
          sourceRoot: root,
          filePaths: present ? [root + '/dag.ts'] : [],
          dags: present ? [{ dag: dags[index], sourceFile: root + '/dag.ts', parsedAt: now,
            bundleName: name, bundleVersion: version }] : [],
          warnings: present ? [{ dagId: ids[index], warningType: 'runtime varying value', message: 'Review ' + name }] : [],
          bundle: { bundleName: name, bundleVersion: version, archive: 'archive-' + version },
        };
      },
    }));
    const processors = sources.map((dagSource) => new DagProcessorService({ dagSource, metadataStore: store }));
    const registry = new TriggerRegistry().registerEvent('test', () => ({
      async *run(signal) {
        if (!signal.aborted) await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      },
    }));
    const scheduler = new SchedulerService({
      dags: [new DAG({ dagId: ids[2], tasks: [task('work', () => 1)] })], metadataStore: store,
      triggerRegistry: registry,
    });
    const sourceScheduler = new SchedulerService({ dagSource: sources[0], metadataStore: store, triggerRegistry: registry });
    const watchers = async () => (await store.db.selectFrom('asset_watchers')
      .select('asset_uri').where('asset_uri', 'in', uris).execute()).map((row) => row.asset_uri).sort();
    const warnings = async () => (await store.db.selectFrom('dag_warning')
      .select('dag_id').where('dag_id', 'in', ids.slice(0, 2))
      .where('warning_type', '=', 'runtime varying value').execute()).map((row) => row.dag_id).sort();
    try {
      await Promise.all(processors.map((processor) => processor.runOnce(now)));
      await processors[0].runOnce(now);
      await scheduler.runOnce(now);
      await sourceScheduler.runOnce(now);
      for (const name of names) assert.equal((await store.getDagBundle(name)).active, true);
      assert.deepEqual(await watchers(), [...uris].sort());
      assert.deepEqual(await warnings(), ids.slice(0, 2).sort());
      includeA = false;
      await sourceScheduler.runOnce(now);
      assert.equal((await store.getDagBundle(names[1])).active, true);
      assert.deepEqual(await watchers(), [uris[1]]);
      assert.deepEqual(await warnings(), [ids[1]]);
    } finally {
      await scheduler.stop();
      await sourceScheduler.stop();
      await Promise.all(processors.map((processor) => processor.stop()));
      try {
        for (const id of ids) await store.deleteDagDefinition(id);
        await store.db.deleteFrom('dag_bundle_versions').where('bundle_name', 'in', names).execute();
        await store.db.deleteFrom('dag_bundles').where('name', 'in', names).execute();
        await store.syncRegisteredAssetWatcherDefinitions();
      } finally { await store.close(); }
    }
  });
}
