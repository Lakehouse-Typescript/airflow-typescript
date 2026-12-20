import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, DagProcessorService,
  DagSourceConflictError, LocalExecutor, SchedulerService, task,
} from '../dist/index.js';

const now = new Date('2026-01-01T01:00:00Z');
const makeDag = (dagId, scheduled = false) => new DAG({
  dagId, tasks: [task('work', () => 'done')],
  ...(scheduled ? { schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'), isPausedUponCreation: false } : {}),
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} validates source identity before activating a bundle`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'identity_' + randomUUID();
    const bundleName = 'bundle_' + dagId;
    const dag = makeDag(dagId);
    const source = {
      bundleName,
      async load() {
        return {
          sourceRoot: '/virtual', filePaths: ['/virtual/dag.ts'],
          dags: [{ dag, sourceFile: '/virtual/dag.ts', parsedAt: now, bundleName: 'different' }],
          bundle: { bundleName, bundleVersion: 'a'.repeat(64), archive: 'archive' },
        };
      },
    };
    const processor = new DagProcessorService({ dagSource: source, metadataStore: store });
    try {
      await assert.rejects(processor.runOnce(now), /versions must match/);
      assert.equal(await store.getDagBundle(bundleName), null);
      assert.equal(await store.getDagDefinitionRecord(dagId), null);
    } finally {
      await processor.stop();
      await store.close();
    }
  });

  test(`${dialect} isolates unbundled sources sharing a root and releases stale metadata`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'scope_' + randomUUID();
    const bundleName = 'bundle_' + dagId;
    const root = '/virtual/' + dagId;
    const dag = makeDag(dagId);
    const bundle = { bundleName, bundleVersion: 'a'.repeat(64), archive: 'archive' };
    try {
      await store.saveDagBundleSnapshot(bundle, now);
      await store.saveDagDefinition(dag.toDefinition(), now, {
        root, file: root + '/dag.ts', bundleName, bundleVersion: bundle.bundleVersion,
      });
      await store.syncDagSourceWarnings([{ dagId, warningType: 'runtime varying value', message: 'Review bundle' }], now,
        { sourceRoot: root, bundleName });
      await store.syncDagSourceDefinitions(root, [], []);
      await store.syncDagSourceWarnings([], now, { sourceRoot: root });
      assert.equal((await store.getDagDefinitionRecord(dagId)).isStale, false);
      const warnings = await store.db.selectFrom('dag_warning').select('message').where('dag_id', '=', dagId)
        .where('warning_type', '=', 'runtime varying value').execute();
      assert.deepEqual(warnings.map((row) => row.message), ['Review bundle']);

      await store.syncDagSourceDefinitions(root, [], [], bundleName);
      await store.saveDagDefinition(dag.toDefinition(), now);
      const local = await store.getDagDefinitionRecord(dagId);
      assert.equal(local.isStale, false);
      assert.equal(local.sourceRoot, null);
      assert.equal(local.sourceFile, null);
      assert.equal(local.bundleName, null);
      await store.saveDagDefinition(dag.toDefinition(), now);
    } finally {
      try {
        await store.deleteDagDefinition(dagId);
        await store.db.deleteFrom('dag_bundle_versions').where('bundle_name', '=', bundleName).execute();
        await store.db.deleteFrom('dag_bundles').where('name', '=', bundleName).execute();
      } finally { await store.close(); }
    }
  });

  test(`${dialect} serializes competing claims and rechecks cached ownership`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'race_' + randomUUID();
    const names = ['first_', 'second_'].map((prefix) => prefix + dagId);
    const roots = names.map((name) => '/virtual/' + name);
    const dag = makeDag(dagId);
    const sources = roots.map((root, index) => ({
      bundleName: names[index],
      async load() {
        return {
          sourceRoot: root, filePaths: [root + '/dag.ts'],
          dags: [{ dag, sourceFile: root + '/dag.ts', parsedAt: now }],
          bundle: { bundleName: names[index], bundleVersion: String(index + 1).repeat(64), archive: 'archive' },
        };
      },
    }));
    const errors = [[], []];
    const processors = sources.map((dagSource, index) => new DagProcessorService({
      dagSource, metadataStore: store, onError: (error) => errors[index].push(error),
    }));
    const schedulerErrors = [];
    const schedulers = sources.map((dagSource) => new SchedulerService({
      dagSource, metadataStore: store, onError: (error) => schedulerErrors.push(error),
    }));
    try {
      await store.initialize();
      await Promise.all(processors.map((processor) => processor.runOnce(now)));
      const owner = names.indexOf((await store.getDagDefinitionRecord(dagId)).bundleName);
      assert.ok(owner === 0 || owner === 1);
      assert.equal(errors[owner].length, 0);
      assert.equal(errors[1 - owner].length, 1);
      assert.ok(errors[1 - owner][0] instanceof DagSourceConflictError);
      await schedulers[owner].runOnce(now);
      assert.deepEqual(schedulers[owner].dags, [dag]);

      await store.syncDagSourceDefinitions(roots[owner], [], [], names[owner]);
      await processors[1 - owner].runOnce(now);
      assert.equal((await store.getDagDefinitionRecord(dagId)).bundleName, names[1 - owner]);
      await processors[owner].runOnce(now);
      await schedulers[owner].runOnce(now);
      assert.equal(errors[owner].length, 1);
      assert.deepEqual(schedulers[owner].dags, []);
      assert.ok(schedulerErrors.some((error) => error instanceof DagSourceConflictError));
      assert.equal((await store.getDagDefinitionRecord(dagId)).bundleName, names[1 - owner]);
    } finally {
      await Promise.all([...processors, ...schedulers].map((service) => service.stop()));
      try {
        await store.deleteDagDefinition(dagId);
        await store.db.deleteFrom('dag_bundle_versions').where('bundle_name', 'in', names).execute();
        await store.db.deleteFrom('dag_bundles').where('name', 'in', names).execute();
      } finally { await store.close(); }
    }
  });

  test(`${dialect} preserves the first active DAG owner and recovers after release`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID();
    const [sharedId, uniqueId] = ['shared_', 'unique_'].map((prefix) => prefix + suffix);
    const names = ['owner_', 'claimant_'].map((prefix) => prefix + suffix);
    const shared = makeDag(sharedId, true);
    const unique = makeDag(uniqueId);
    let ownerPresent = true;
    const sources = names.map((name, index) => ({
      bundleName: name,
      async load() {
        const root = '/virtual/' + name;
        const dags = index === 0 ? (ownerPresent ? [shared] : []) : [shared, unique];
        const version = (index === 0 && !ownerPresent ? 'c' : index === 0 ? 'a' : 'b').repeat(64);
        return {
          sourceRoot: root, filePaths: dags.map((dag) => `${root}/${dag.dagId}.ts`),
          dags: dags.map((dag) => ({ dag, sourceFile: `${root}/${dag.dagId}.ts`, parsedAt: now })),
          bundle: { bundleName: name, bundleVersion: version, archive: 'archive-' + version },
        };
      },
    }));
    const errors = [];
    const processors = sources.map((dagSource) => new DagProcessorService({
      dagSource, metadataStore: store, onError: (error) => errors.push(error),
    }));
    const schedulerErrors = [];
    const scheduler = new SchedulerService({
      dagSource: sources[1], metadataStore: store, onError: (error) => schedulerErrors.push(error),
    });
    const staticScheduler = new SchedulerService({
      dags: [shared, unique], metadataStore: store, onError: (error) => schedulerErrors.push(error),
    });
    try {
      await processors[0].runOnce(now);
      await processors[1].runOnce(now);
      await processors[1].runOnce(now);
      const original = await store.getDagDefinitionRecord(sharedId);
      assert.equal(original.bundleName, names[0]);
      assert.equal(original.bundleVersion, 'a'.repeat(64));
      assert.equal((await store.getDagDefinitionRecord(uniqueId)).bundleName, names[1]);
      assert.equal(errors.length, 1);
      assert.ok(errors[0] instanceof DagSourceConflictError);
      let importErrors = (await store.listDagImportErrors({ bundleName: names[1] })).items;
      assert.equal(importErrors.length, 1);
      assert.match(importErrors[0].stackTrace, /cannot be published/);

      await scheduler.runOnce(now);
      assert.deepEqual(scheduler.dags.map((dag) => dag.dagId), [uniqueId]);
      assert.equal(await store.getLastAutomatedDagRun(sharedId), null);
      await staticScheduler.runOnce(now);
      assert.deepEqual(staticScheduler.dags, []);
      assert.equal(await store.getLastAutomatedDagRun(sharedId), null);
      assert.equal((await store.getDagDefinitionRecord(sharedId)).bundleName, names[0]);
      assert.equal(schedulerErrors.filter((error) => error instanceof DagSourceConflictError).length, 3);

      const result = await new LocalExecutor({ metadataStore: store }).run(shared, { runId: 'manual_' + suffix });
      assert.equal(result.dagRun.state, 'success');
      const afterManual = await store.getDagDefinitionRecord(sharedId);
      assert.equal(afterManual.bundleName, original.bundleName);
      assert.equal(afterManual.sourceRoot, original.sourceRoot);
      assert.equal(afterManual.versionNumber, original.versionNumber);
      const getRecord = store.getDagDefinitionRecord;
      store.getDagDefinitionRecord = async () => null;
      try {
        const raced = await new LocalExecutor({ metadataStore: store }).run(shared, { runId: 'raced_' + suffix });
        assert.equal(raced.dagRun.state, 'success');
      } finally {
        store.getDagDefinitionRecord = getRecord;
      }
      assert.equal((await store.getDagDefinitionRecord(sharedId)).bundleName, names[0]);

      ownerPresent = false;
      await processors[0].runOnce(now);
      assert.equal((await store.getDagDefinitionRecord(sharedId)).isStale, true);
      await processors[1].runOnce(now);
      assert.equal((await store.getDagDefinitionRecord(sharedId)).bundleName, names[1]);
      importErrors = (await store.listDagImportErrors({ bundleName: names[1] })).items;
      assert.deepEqual(importErrors, []);
      await scheduler.runOnce(now);
      assert.deepEqual(scheduler.dags.map((dag) => dag.dagId), [sharedId, uniqueId]);
      await staticScheduler.runOnce(now);
      assert.equal((await store.getDagDefinitionRecord(sharedId)).bundleName, names[1]);
    } finally {
      await scheduler.stop();
      await staticScheduler.stop();
      await Promise.all(processors.map((processor) => processor.stop()));
      try {
        for (const id of [sharedId, uniqueId]) await store.deleteDagDefinition(id);
        await store.db.deleteFrom('dag_bundle_versions').where('bundle_name', 'in', names).execute();
        await store.db.deleteFrom('dag_bundles').where('name', 'in', names).execute();
      } finally { await store.close(); }
    }
  });
}
