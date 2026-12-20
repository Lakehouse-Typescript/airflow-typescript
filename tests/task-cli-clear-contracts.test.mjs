import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';
import { applyTaskCliClear, planTaskCliClear, previewTaskCliClear } from '../dist/task-cli-clear.js';

const options = (dag, extra = {}) => ({ dag, dagRegex: false, bundleNames: [], onlyFailed: false,
  onlyRunning: false, upstream: false, downstream: false, ...extra });

test('CLI clear previews and supersedes later loop iterations when a gate is selected', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const loop = taskGroup('loop', () => task('work', ({ loop }) => loop.index))
      .loop({ maxIterations: 3, until: ({ index }) => index === 3 });
    const dag = new DAG({ dagId: 'cli_loop', tasks: [loop] });
    assert.equal((await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' })).dagRun.state, 'success');
    const gate = dag.toDefinition().taskGroups.find((group) => group.groupId === 'loop').loop.gateTaskId;
    const selection = options(dag.dagId, { taskRegex: '^' + gate.replaceAll('.', '\\.') + '$' });
    const selected = await planTaskCliClear(store, selection);
    assert.deepEqual(selected.map(({ instance }) => instance.regionIndex).sort(), [1, 2, 3]);
    const preview = await previewTaskCliClear(store, selected, selection);
    assert.deepEqual(preview.filter((entry) => entry.forksLoop).map(({ instance }) => instance.regionIndex), [1]);
    assert.deepEqual(preview.filter((entry) => entry.action === 'supersede')
      .map(({ instance }) => instance.regionIndex).sort(), [2, 2, 3, 3]);
    const result = await applyTaskCliClear(store, selected, selection, false);
    assert.equal(result.state, 'cleared');
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'queued');
    assert.ok((await store.listTaskInstances(dag.dagId, 'run')).every((item) => item.regionIndex === 1));
  } finally { await store.close(); }
});

test('CLI clear filters runs and states and validates selections', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const dag = new DAG({ dagId: 'cli_filter', tasks: [task('work', () => { throw new Error('failed'); })] });
    const executor = new LocalExecutor({ metadataStore: store });
    for (const date of ['2026-01-01', '2026-01-02']) {
      await executor.run(dag, { runId: date, logicalDate: new Date(date) });
    }
    const selection = options('^cli_filter$', { dagRegex: true, onlyFailed: true, startDate: '2026-01-02', endDate: '2026-01-02' });
    const selected = await planTaskCliClear(store, selection);
    assert.deepEqual(selected.map(({ instance }) => [instance.runId, instance.state]), [['2026-01-02', 'failed']]);
    assert.deepEqual((await previewTaskCliClear(store, selected, selection)).map(({ action, forksLoop }) => [action, forksLoop]),
      [['clear', false]]);
    await assert.rejects(planTaskCliClear(store, options('missing')), /not found/);
    await assert.rejects(planTaskCliClear(store, options(dag.dagId, { bundleNames: ['missing'] })), /No DAGs match/);
    await assert.rejects(planTaskCliClear(store, options(dag.dagId, { onlyFailed: true, onlyRunning: true })), /either/);
    await assert.rejects(planTaskCliClear(store, options(dag.dagId, { startDate: '2026-01-02', endDate: '2026-01-01' })), /at or after/);
  } finally { await store.close(); }
});
