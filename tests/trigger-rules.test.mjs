import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { evaluateTriggerRule } from '../dist/trigger-rules.js';

const cases = [
  ['all_success', ['success', 'removed'], [], 'ready'],
  ['all_success', ['running', 'failed'], [], 'upstream_failed'],
  ['all_success', ['running', 'skipped'], [], 'skipped'],
  ['all_failed', ['failed', 'upstream_failed', 'removed'], [], 'ready'],
  ['all_failed', ['running', 'success'], [], 'skipped'],
  ['all_done', ['failed', 'skipped'], [], 'ready'],
  ['all_done', ['success', 'deferred'], [], 'waiting'],
  ['all_done_setup_success', ['success', 'failed'], ['success'], 'ready'],
  ['all_done_setup_success', ['success', 'skipped'], ['skipped'], 'skipped'],
  ['all_done_setup_success', ['success', 'failed'], ['failed'], 'upstream_failed'],
  ['all_done_setup_success', ['running', 'failed'], ['failed'], 'waiting'],
  ['all_done_min_one_success', ['success', 'failed'], [], 'ready'],
  ['all_done_min_one_success', ['success', 'running'], [], 'waiting'],
  ['all_done_min_one_success', ['success', 'skipped'], [], 'skipped'],
  ['all_done_min_one_success', ['failed', 'removed'], [], 'upstream_failed'],
  ['all_skipped', ['skipped', 'skipped'], [], 'ready'],
  ['all_skipped', ['running', 'failed'], [], 'skipped'],
  ['one_failed', ['running', 'upstream_failed'], [], 'ready'],
  ['one_failed', ['success', 'skipped'], [], 'skipped'],
  ['one_success', ['running', 'success'], [], 'ready'],
  ['one_success', ['skipped', 'skipped'], [], 'skipped'],
  ['one_success', ['failed', 'skipped'], [], 'upstream_failed'],
  ['one_done', ['running', 'failed'], [], 'ready'],
  ['one_done', ['upstream_failed', 'skipped'], [], 'skipped'],
  ['none_failed', ['skipped', 'removed'], [], 'ready'],
  ['none_failed', ['running', 'upstream_failed'], [], 'upstream_failed'],
  ['none_failed_min_one_success', ['success', 'failed'], [], 'upstream_failed'],
  ['none_failed_min_one_success', ['skipped', 'skipped'], [], 'skipped'],
  ['none_failed_min_one_success', ['removed', 'skipped'], [], 'upstream_failed'],
  ['none_failed_min_one_success', ['success', 'skipped'], [], 'ready'],
  ['none_skipped', ['failed', 'skipped'], [], 'skipped'],
  ['none_skipped', ['success', 'running'], [], 'waiting'],
  ['none_skipped', ['failed', 'removed'], [], 'ready'],
  ['always', ['running', 'failed'], [], 'ready'],
];

test('trigger decisions cover terminal and in-flight upstream states', () => {
  for (const [rule, states, setups, expected] of cases) {
    assert.equal(evaluateTriggerRule(rule, states, setups), expected, `${rule}: ${states}`);
    assert.equal(evaluateTriggerRule(rule, [], []), 'ready', `${rule}: root task`);
  }
});

test('teardown runs after failed work when its setup succeeded', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const setup = task('setup', () => 'allocated').asSetup();
    const work = task('work', () => { throw new Error('work failed'); }).dependsOn(setup);
    const teardown = task('teardown', () => 'released').dependsOn(work).asTeardown({ setups: setup });
    const dag = new DAG({ dagId: 'cleanup', tasks: [setup, work, teardown] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'failed');
    assert.equal(result.taskInstances.find((instance) => instance.taskId === 'teardown')?.result, 'released');
  } finally {
    await store.close();
  }
});

test('failed setup prevents work and teardown from running', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const setup = task('setup', () => { throw new Error('allocation failed'); }).asSetup();
    const work = task('work', () => assert.fail('work must not run')).dependsOn(setup);
    const teardown = task('teardown', () => assert.fail('teardown must not run'))
      .dependsOn(work).asTeardown({ setups: setup });
    const dag = new DAG({ dagId: 'failed_setup', tasks: [setup, work, teardown] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'failed');
    assert.equal(result.taskInstances.find((instance) => instance.taskId === 'work')?.state, 'upstream_failed');
    assert.equal(result.taskInstances.find((instance) => instance.taskId === 'teardown')?.state, 'upstream_failed');
  } finally {
    await store.close();
  }
});
