import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { renderTaskInstanceFields } from '../dist/task-render-service.js';

test('task rendering validates versions and missing template extensions', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const getVersion = store.getDagVersion.bind(store);
  const getVersionById = store.getDagVersionById.bind(store);
  try {
    const work = task('work', (_, args) => args.message, { templateFields: ['message'] })
      .partial({ message: '{{ ds }}' });
    const dag = new DAG({ dagId: 'render_versions', tasks: [work] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run', logicalDate: new Date('2026-01-01') });
    const definition = await store.getDagDefinitionRecord(dag.dagId);
    const run = await store.getDagRunRecord(dag.dagId, 'run');
    const instance = await store.getTaskInstance(dag.dagId, 'run', 'work');
    const version = await getVersion(dag.dagId, definition.versionNumber);
    assert.deepEqual(await renderTaskInstanceFields(store, definition, run, instance, undefined, false),
      { message: '2026-01-01' });
    await assert.rejects(renderTaskInstanceFields(store, definition, run, { ...instance, taskId: 'missing' }), /task is absent/);
    store.getDagVersion = async () => null;
    store.getDagVersionById = async () => null;
    await assert.rejects(renderTaskInstanceFields(store, definition, run, instance), /version is unavailable/);
    for (const flag of ['hasUserDefinedMacros', 'hasUserDefinedFilters']) {
      const withoutBundle = { ...version, bundleName: null, bundleVersion: null,
        versionData: { ...version.versionData, [flag]: true } };
      store.getDagVersion = async () => withoutBundle;
      store.getDagVersionById = async () => withoutBundle;
      await assert.rejects(renderTaskInstanceFields(store, definition, run, instance), /template extensions/);
    }
  } finally {
    store.getDagVersion = getVersion;
    store.getDagVersionById = getVersionById;
    await store.close();
  }
});
