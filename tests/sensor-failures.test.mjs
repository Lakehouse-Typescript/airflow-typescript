import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, failTask, sensor, skipTask } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';
import { LoopNonConvergenceError } from '../dist/loops.js';

test('sensor failure options validate and survive serialization', () => {
  for (const key of ['silentFail', 'neverFail']) {
    for (const value of [null, 1, 'true']) {
      assert.throws(() => sensor('invalid', () => true, { [key]: value }), TypeError);
    }
  }
  assert.throws(() => sensor('invalid', () => true, { softFail: true, neverFail: true }), /mutually exclusive/);
  const dag = new DAG({ dagId: 'options', tasks: [sensor('wait', () => true, { silentFail: true, neverFail: true })] });
  const definition = JSON.parse(JSON.stringify(dag.toDefinition()));
  const restored = deserializeDAGDefinition(definition).toDefinition();
  assert.equal(restored.tasks[0].sensor.silentFail, true);
  assert.equal(restored.tasks[0].sensor.neverFail, true);
  delete definition.tasks[0].sensor.silentFail;
  delete definition.tasks[0].sensor.neverFail;
  const legacy = deserializeDAGDefinition(definition).toDefinition().tasks[0].sensor;
  assert.equal(legacy.silentFail, false);
  assert.equal(legacy.neverFail, false);
});

for (const mode of ['poke', 'reschedule']) {
  test(`${mode} sensor handles poke errors and timeouts`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const calls = new Map();
    const skipped = [];
    const make = (id, fn, options = {}) => sensor(id, () => {
      const count = (calls.get(id) ?? 0) + 1;
      calls.set(id, count);
      return fn(count);
    }, { mode, pokeIntervalMs: 1, timeoutMs: 5000, retries: 0,
      onSkippedCallback: () => { skipped.push(id); }, ...options });
    const ordinary = () => { throw new Error('temporary'); };
    const fatal = () => failTask('fatal');
    const dag = new DAG({ dagId: 'sensor_failures', tasks: [
      make('silent', (count) => { if (count === 1) ordinary(); return true; }, { silentFail: true }),
      make('silent_wins', (count) => { if (count === 1) ordinary(); return true; }, { silentFail: true, neverFail: true }),
      make('never', ordinary, { neverFail: true, retries: 2 }),
      make('soft_fatal', fatal, { softFail: true, retries: 2 }),
      make('never_fatal', fatal, { neverFail: true }),
      make('fatal', fatal, { silentFail: true, retries: 2 }),
      make('explicit_skip', () => skipTask(), { silentFail: true }),
      make('timeout', () => false, { neverFail: true, timeoutMs: 0 }),
      make('soft_timeout', () => false, { softFail: true, timeoutMs: 0 }),
      make('bad_result', () => 'invalid', { silentFail: true }),
    ] });
    try {
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      const states = Object.fromEntries(result.taskInstances.map((item) => [item.taskId, item.state]));
      assert.deepEqual(states, {
        silent: 'success', silent_wins: 'success', never: 'skipped', soft_fatal: 'skipped',
        never_fatal: 'skipped', fatal: 'failed', explicit_skip: 'skipped', timeout: 'failed',
        soft_timeout: 'skipped', bad_result: 'failed',
      });
      assert.equal(calls.get('silent'), 2);
      assert.equal(calls.get('silent_wins'), 2);
      assert.equal(calls.get('never'), 1);
      assert.equal(calls.get('fatal'), 1);
      assert.deepEqual(skipped.sort(), ['explicit_skip', 'never', 'never_fatal', 'soft_fatal', 'soft_timeout']);
      const logs = await store.listTaskInstanceLogRecords(dag.dagId, 'run', 'silent', -1, 1);
      assert.ok(logs.items.some((entry) => entry.stream === 'stderr' && entry.content.includes('temporary')));
    } finally {
      await store.close();
    }
  });
}

test('a resumed sensor invokes its skipped callback when its timeout has elapsed', async () => {
  const store = createSqliteMetadataStore(':memory:');
  let skipped = 0;
  let pokes = 0;
  const dag = new DAG({ dagId: 'resumed_timeout', tasks: [sensor('wait', () => { pokes += 1; return true; }, {
    mode: 'reschedule', timeoutMs: 1000, softFail: true, onSkippedCallback: () => { skipped += 1; },
  })] });
  const executor = new LocalExecutor({ metadataStore: store });
  try {
    await executor.run(dag, { runId: 'run' });
    const past = new Date(Date.now() - 60_000).toISOString();
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    await store.db.updateTable('task_instances').set({ state: 'up_for_reschedule', start_date: past,
      end_date: null, next_run_at: past }).where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    const record = await store.getDagRunRecord(dag.dagId, 'run');
    const result = await executor.resumePersisted(dag, record, []);
    assert.equal(result.taskInstances[0].state, 'skipped');
    assert.equal(pokes, 1);
    assert.equal(skipped, 1);
  } finally {
    await store.close();
  }
});

test('sensors stop retrying when a nested loop fails to converge', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const calls = [];
  const make = (id, remote) => sensor(id, ({ xcom }) => {
    calls.push(id);
    xcom.push('partial', 'discard');
    const error = new LoopNonConvergenceError('nested', 2, 'still running');
    if (remote) {
      const restored = new Error(error.message);
      restored.name = error.name;
      throw restored;
    }
    throw error;
  }, { retries: 2, retryDelayMs: 0, onRetryCallback: () => assert.fail('Unexpected retry') });
  const dag = new DAG({ dagId: 'nested_loop_failure', tasks: [make('local', false), make('remote', true)] });
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.deepEqual(calls.sort(), ['local', 'remote']);
    for (const instance of result.taskInstances) {
      assert.equal(instance.state, 'failed');
      assert.equal(instance.error.name, 'LoopNonConvergenceError');
      assert.equal(instance.tryNumber, 1);
      assert.equal(await store.getXCom(dag.dagId, 'run', instance.taskId, 'partial'), undefined);
    }
  } finally { await store.close(); }
});
