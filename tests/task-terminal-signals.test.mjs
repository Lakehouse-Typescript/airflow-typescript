import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, failTask, LocalExecutor, sensor, skipTask, task } from '../dist/index.js';

for (const persisted of [false, true]) {
  test(`terminal task signals stop retries and clear partial results (stored: ${persisted})`, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : undefined;
    const calls = [];
    const callbacks = [];
    const run = (id, signal) => (context) => {
      calls.push(id);
      context.xcom.push('partial', id);
      if (signal === 'skip') skipTask('Nothing to process');
      if (signal === 'fatal') failTask('Invalid input');
      const error = new Error('Remote failure');
      error.name = 'TaskFailedError';
      throw error;
    };
    const options = (id) => ({ retries: 3, retryDelayMs: 0,
      onSkippedCallback: () => callbacks.push([id, 'skipped']),
      onFailureCallback: () => callbacks.push([id, 'failed']),
      onRetryCallback: () => callbacks.push([id, 'retry']),
    });
    const dag = new DAG({ dagId: 'terminal_signals', tasks: [
      task('skip', run('skip', 'skip'), options('skip')),
      task('fatal', run('fatal', 'fatal'), options('fatal')),
      task('remote', run('remote', 'remote'), options('remote')),
      sensor('sensor_skip', run('sensor_skip', 'skip'), options('sensor_skip')),
      sensor('sensor_fatal', run('sensor_fatal', 'fatal'), options('sensor_fatal')),
    ] });
    try {
      const result = await new LocalExecutor(store ? { metadataStore: store } : {}).run(dag, { runId: 'run' });
      const instances = new Map(result.taskInstances.map((instance) => [instance.taskId, instance]));
      assert.equal(result.dagRun.state, 'failed');
      for (const [id, state, message] of [
        ['skip', 'skipped', null], ['fatal', 'failed', 'Invalid input'], ['remote', 'failed', 'Remote failure'],
        ['sensor_skip', 'skipped', null], ['sensor_fatal', 'failed', 'Invalid input'],
      ]) {
        const instance = instances.get(id);
        assert.equal(instance.state, state, id);
        assert.equal(instance.error?.message ?? null, message, id);
        assert.equal(calls.filter((call) => call === id).length, 1, id);
        assert.deepEqual(callbacks.filter(([taskId]) => taskId === id), [[id, state]], id);
        if (store) assert.equal(await store.getXCom(dag.dagId, 'run', id, 'partial', -1), undefined, id);
      }
    } finally { await store?.close(); }
  });
}
