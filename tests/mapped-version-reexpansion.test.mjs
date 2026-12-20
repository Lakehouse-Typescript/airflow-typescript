import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, task } from '../dist/index.js';

test('a newer DAG version restores removed mapped instances when the source grows', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const batches = [[1, 2, 3], [9], [4, 5, 6, 7]];
  const makeDag = (description) => {
    const source = task('source', () => batches.shift());
    const mapped = task('mapped', (_, { value }) => value * 2).expand({ value: source.output });
    return new DAG({ dagId: 'reexpand', description, tasks: [source, mapped] });
  };
  const clear = async (filter, latest = false) => {
    const instances = (await store.listTaskInstances('reexpand', 'run')).filter(filter);
    const result = await store.clearTaskInstances(instances.map((item) => ({
      dagId: item.dagId, runId: item.runId, taskId: item.taskId, mapIndex: item.mapIndex, maxTries: item.maxTries,
    })), { runOnLatestVersion: latest });
    assert.equal(result.state, 'cleared');
  };
  const execute = async (dag) => {
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    try { await scheduler.runOnce(); } finally { await scheduler.stop(); }
    assert.equal((await store.getDagRun('reexpand', 'run')).state, 'success');
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(makeDag('first'), { runId: 'run' });
    await clear(() => true);
    await execute(makeDag('first'));
    const removed = await store.getTaskInstance('reexpand', 'run', 'mapped', 1);
    assert.equal(removed.state, 'removed');

    const latest = makeDag('second');
    await store.saveDagDefinition(latest.toDefinition());
    await clear((item) => item.taskId === 'source' || item.mapIndex === 0, true);
    assert.equal((await store.getTaskInstance('reexpand', 'run', 'mapped', 1)).dagVersionId, removed.dagVersionId);
    await execute(latest);
    const mapped = (await store.listTaskInstances('reexpand', 'run')).filter((item) => item.taskId === 'mapped')
      .sort((a, b) => a.mapIndex - b.mapIndex);
    assert.deepEqual(mapped.map((item) => [item.mapIndex, item.state, item.result]), [
      [0, 'success', 8], [1, 'success', 10], [2, 'success', 12], [3, 'success', 14],
    ]);
    assert.ok(mapped.every((item) => item.dagVersionId !== removed.dagVersionId));
  } finally { await store.close(); }
});
