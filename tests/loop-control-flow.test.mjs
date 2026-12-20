import assert from 'node:assert/strict';
import test from 'node:test';
import { branch, createSqliteMetadataStore, DAG, LocalExecutor, shortCircuit, task, taskGroup }
  from '../dist/index.js';

test('branches choose a different path in each loop iteration', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const loop = taskGroup('route', () => {
      const choose = branch('choose', ({ loop }) => loop.index === 1 ? 'route.left' : 'route.right');
      const left = task('left', () => 'left').dependsOn(choose);
      const right = task('right', () => 'right').dependsOn(choose);
      return task('join', ({ xcom }) => xcom.pull('route.left') ?? xcom.pull('route.right'),
        { triggerRule: 'none_failed_min_one_success' }).dependsOn(left, right);
    }).loop({ maxIterations: 2 });
    const report = task('report', ({ xcom }) => xcom.pull('route.join')).dependsOn(loop);
    const result = await new LocalExecutor({ metadataStore: store })
      .run(new DAG({ dagId: 'loop_branch', tasks: [loop, report] }), { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.deepEqual(result.taskInstances.find((item) => item.taskId === 'report').result, ['left', 'right']);
    for (const [id, states] of [['left', ['success', 'skipped']], ['right', ['skipped', 'success']]]) {
      assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'route.' + id)
        .map((item) => item.state), states);
    }
  } finally { await store.close(); }
});

for (const ignoreDownstreamTriggerRules of [false, true]) {
  test(`short circuits stay scoped to loop iterations (ignore rules: ${ignoreDownstreamTriggerRules})`,
    { timeout: 15_000 }, async () => {
      const store = createSqliteMetadataStore(':memory:');
      try {
        const loop = taskGroup('loop', () => {
          const gate = shortCircuit('gate', ({ loop }) => loop.index === 1, { ignoreDownstreamTriggerRules });
          const direct = task('direct', () => 'direct', { triggerRule: 'all_done' }).dependsOn(gate);
          return task('indirect', () => 'indirect', { triggerRule: 'all_done' }).dependsOn(direct);
        }).loop({ maxIterations: 2 });
        const result = await new LocalExecutor({ metadataStore: store })
          .run(new DAG({ dagId: 'loop_short_circuit', tasks: [loop] }), { runId: 'run' });
        assert.equal(result.dagRun.state, 'success');
        for (const [id, states] of [
          ['direct', ['success', 'skipped']],
          ['indirect', ['success', ignoreDownstreamTriggerRules ? 'skipped' : 'success']],
        ]) {
          assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'loop.' + id)
            .map((item) => item.state), states);
        }
      } finally { await store.close(); }
    });
}

test('selected branches can converge on a shared downstream task', async () => {
  const choose = branch('choose', () => ['left', 'right']);
  const left = task('left', () => 1).dependsOn(choose);
  const right = task('right', () => 2).dependsOn(choose);
  const omitted = task('omitted', () => 3).dependsOn(choose);
  const join = task('join', () => 'joined', { triggerRule: 'none_failed_min_one_success' })
    .dependsOn(left, right, omitted);
  const result = await new LocalExecutor().run(new DAG({ dagId: 'converging_branches', tasks: [choose, left, right, omitted, join] }));
  assert.equal(result.dagRun.state, 'success');
  assert.deepEqual(result.taskInstances.map(({ taskId, state }) => [taskId, state]), [
    ['choose', 'success'], ['left', 'success'], ['right', 'success'], ['omitted', 'skipped'], ['join', 'success'],
  ]);
});
