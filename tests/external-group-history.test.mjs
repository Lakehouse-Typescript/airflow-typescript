import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DagBuilder, LocalExecutor } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} resolves external groups using each run's pinned definition`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'external_groups_' + randomUUID();
    const dates = [1, 2].map((day) => `2026-01-0${day}T00:00:00.000Z`);
    const make = (version) => {
      const builder = new DagBuilder(dagId);
      const group = builder.taskGroup('outer');
      group.task('direct', () => version)();
      group.taskGroup('inner').task('work' + version, () => version)();
      return builder.build();
    };
    const query = (taskGroupId, logicalDates = dates) => store.getExternalTaskStates({ dagId, logicalDates, taskGroupId });
    try {
      const executor = new LocalExecutor({ metadataStore: store });
      for (let i = 0; i < dates.length; i++) {
        await executor.run(make(i + 1), { runId: 'run_' + i, logicalDate: new Date(dates[i]) });
      }
      const outer = await query('outer');
      assert.equal(outer.dagExists, true);
      assert.deepEqual(outer.missingTargets, []);
      assert.deepEqual(outer.runs.map((run) => [...run.targetTaskIds].sort()), [
        ['outer.direct', 'outer.inner.work1'], ['outer.direct', 'outer.inner.work2'],
      ]);
      assert.ok(outer.runs.every((run) => run.tasks.length === 2 && run.tasks.every((task) => task.state === 'success')));
      const oldGroup = await query('outer.inner', [dates[0]]);
      assert.deepEqual(oldGroup.runs[0].tasks.map((task) => task.taskId), ['outer.inner.work1']);
      const absent = await query('missing');
      assert.deepEqual(absent.missingTargets, ['missing']);
      assert.ok(absent.runs.every((run) => run.tasks.length === 0));
      const selected = await store.getExternalTaskStates({ dagId, logicalDates: dates,
        taskIds: ['outer.direct', 'missing'] });
      assert.deepEqual(selected.missingTargets, ['missing']);
      assert.ok(selected.runs.every((run) => run.tasks.length === 1));
      assert.deepEqual((await query('outer', ['2020-01-01T00:00:00Z'])).runs, []);
      assert.equal((await store.getExternalTaskStates({ dagId: 'missing', logicalDates: dates })).dagExists, false);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
