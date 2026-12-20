import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, skipTask, task, taskGroup } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';
import { getTaskInstanceDependencies } from '../dist/task-dependencies.js';

test('teardown diagnostics wait for the latest loop iteration to finish', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const setup = task('setup', () => 'ready').asSetup();
  const loop = taskGroup('loop', () => task('work', ({ loop }) => loop.index).dependsOn(setup))
    .loop({ maxIterations: 2 });
  const cleanup = task('cleanup', () => 'done').dependsOn(loop).asTeardown({ setups: setup });
  const dag = new DAG({ dagId: 'loop_cleanup', tasks: [setup, loop, cleanup] });
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    const definition = await store.getDagDefinitionRecord(dag.dagId);
    const persisted = await store.getDagRunRecord(dag.dagId, 'run');
    const run = { ...persisted, dagRun: { ...persisted.dagRun, state: 'running' } };
    const instances = await store.listTaskInstances(dag.dagId, 'run');
    const target = { ...instances.find((item) => item.taskId === 'cleanup'), state: 'none' };
    const last = instances.filter((item) => item.taskId === 'loop.work').at(-1);
    assert.equal(last.regionIndex, 2);
    const triggerReason = async () => (await getTaskInstanceDependencies(store, definition, run, target))
      .find((item) => item.name === 'Trigger Rule')?.reason;
    assert.equal(await triggerReason(), undefined);
    await store.saveTaskInstance({ ...last, state: 'running', endDate: null });
    assert.match(await triggerReason(), /waiting.*loop\.work=\[none\]/i);
    await store.saveTaskInstance(last);
    assert.equal(await triggerReason(), undefined);
  } finally { await store.close(); }
});

for (const failure of ['none', 'setup', 'work', 'second_setup']) {
  test(`an external teardown follows a loop setup (${failure})`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const events = [];
    let setup;
    const loop = taskGroup('loop', () => {
      setup = task('setup', ({ loop }) => {
        events.push('setup' + loop.index);
        if (failure === 'setup' || (failure === 'second_setup' && loop.index === 2)) throw new Error('setup failed');
        return loop.index;
      }).asSetup();
      return task('work', ({ loop }) => {
        events.push('work' + loop.index);
        if (failure === 'work') throw new Error('work failed');
        return 'done';
      }).dependsOn(setup);
    }).loop({ maxIterations: 2 });
    const cleanup = task('cleanup', () => { events.push('cleanup'); return 'released'; }).asTeardown({ setups: setup });
    const dag = new DAG({ dagId: 'loop_setup_' + failure, tasks: [loop, cleanup] });
    try {
      const definition = dag.toDefinition();
      assert.deepEqual(cleanup.teardownSetupTasks.map((item) => item.taskId), ['loop.setup']);
      const restored = deserializeDAGDefinition(structuredClone(definition));
      const restoredCleanup = restored.toDefinition().tasks.find((item) => item.taskId === 'cleanup');
      assert.deepEqual(restoredCleanup.teardownSetupTaskIds, ['loop.setup']);
      assert.deepEqual(restoredCleanup.upstreamTaskIds, [loop.loopDefinition.gateTaskId]);
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(result.taskInstances.find((item) => item.taskId === 'cleanup').state,
        failure === 'setup' ? 'upstream_failed' : 'success');
      assert.equal(result.dagRun.state, failure === 'none' ? 'success' : 'failed');
      const expected = {
        none: ['setup1', 'work1', 'setup2', 'work2', 'cleanup'],
        setup: ['setup1'],
        work: ['setup1', 'work1', 'cleanup'],
        second_setup: ['setup1', 'work1', 'setup2', 'cleanup'],
      };
      assert.deepEqual(events, expected[failure]);
      const run = await store.getDagRunRecord(dag.dagId, 'run');
      const instances = await store.listTaskInstances(dag.dagId, 'run');
      const target = { ...instances.find((item) => item.taskId === 'cleanup'), state: 'none' };
      const dependencies = await getTaskInstanceDependencies(store, definition, run, target);
      if (failure === 'setup') {
        assert.ok(dependencies.some((item) => item.name === 'Trigger Rule' && /upstream_failed/.test(item.reason)));
      } else {
        assert.ok(!dependencies.some((item) => item.name === 'Trigger Rule'), JSON.stringify(dependencies));
      }
    } finally { await store.close(); }
  });
}

for (const persisted of [false, true]) for (const withCleanup of [false, true]) {
  for (const failure of ['none', 'first', 'second', 'skip']) {
    test(`downstream work respects loop setups (${[persisted, withCleanup, failure].join('/')})`, async () => {
      const store = persisted ? createSqliteMetadataStore(':memory:') : undefined;
      const events = [];
      let setup;
      const loop = taskGroup('loop', () => {
        setup = task('setup', ({ loop }) => {
          events.push('setup' + loop.index);
          if (failure === 'skip') skipTask('not needed');
          if ((failure === 'first' && loop.index === 1) || (failure === 'second' && loop.index === 2)) {
            throw new Error('setup failed');
          }
          return 1;
        }).asSetup();
        return task('work', ({ loop }) => { events.push('work' + loop.index); return 1; }).dependsOn(setup);
      }).loop({ maxIterations: 2 });
      const final = task('final', () => { events.push('final'); return 'done'; }).dependsOn(loop);
      const cleanup = withCleanup ? task('cleanup', () => { events.push('cleanup'); })
        .dependsOn(final).asTeardown({ setups: setup }) : undefined;
      const dag = new DAG({ dagId: 'loop_scope', tasks: [loop, final, ...(cleanup ? [cleanup] : [])] });
      try {
        const result = await new LocalExecutor(store ? { metadataStore: store } : {}).run(dag, { runId: 'run' });
        const instances = new Map(result.taskInstances.map((item) => [item.taskId, item]));
        assert.equal(instances.get('final').state,
          failure === 'none' ? 'success' : failure === 'skip' ? 'skipped' : 'upstream_failed');
        if (cleanup) assert.equal(instances.get('cleanup').state,
          failure === 'first' ? 'upstream_failed' : failure === 'skip' ? 'skipped' : 'success');
        assert.equal(events.includes('final'), failure === 'none');
        if (store) {
          const run = await store.getDagRunRecord(dag.dagId, 'run');
          const dependencies = await getTaskInstanceDependencies(store, dag.toDefinition(), run,
            { ...instances.get('final'), state: 'none' });
          assert.equal(dependencies.some((item) => item.name === 'Trigger Rule'), failure !== 'none');
        }
      } finally { await store?.close(); }
    });
  }
}

for (const setupFails of [false, true]) {
  test(`implicit loop setups remain associated with teardown (failure: ${setupFails})`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const events = [];
    let setup;
    const loop = taskGroup('loop', () => {
      setup = task('setup', () => {
        events.push('setup');
        if (setupFails) throw new Error('setup failed');
        return 'ready';
      }).asSetup();
      return task('work', () => { events.push('work'); return 1; }).dependsOn(setup);
    }).loop({ maxIterations: 2 });
    const cleanup = task('cleanup', () => { events.push('cleanup'); }).dependsOn(setup).asTeardown();
    const dag = new DAG({ dagId: 'implicit_setup', tasks: [loop, cleanup] });
    try {
      assert.deepEqual(cleanup.teardownSetupTasks.map((item) => item.taskId), ['loop.setup']);
      const restored = deserializeDAGDefinition(structuredClone(dag.toDefinition())).toDefinition();
      assert.deepEqual(restored.tasks.find((item) => item.taskId === 'cleanup').teardownSetupTaskIds, ['loop.setup']);
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(result.taskInstances.find((item) => item.taskId === 'cleanup').state,
        setupFails ? 'upstream_failed' : 'success');
      assert.equal(events.includes('cleanup'), !setupFails);
    } finally { await store.close(); }
  });
}

for (const failures of [[], ['a'], ['b'], ['a', 'b']]) {
  test(`an external teardown handles multiple loop setups (failed: ${failures.join(',')})`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const events = [], setups = {};
    const groups = ['a', 'b'].map((name) => taskGroup(name, () => {
      setups[name] = task('setup', ({ loop }) => {
        events.push(name + '.setup' + loop.index);
        if (failures.includes(name)) throw new Error(name + ' failed');
        return loop.index;
      }).asSetup();
      return task('work', ({ loop }) => { events.push(name + '.work' + loop.index); return 1; }).dependsOn(setups[name]);
    }).loop({ maxIterations: 2 }));
    const cleanup = task('cleanup', () => { events.push('cleanup'); return 'done'; })
      .asTeardown({ setups: [setups.a, setups.b] });
    const dag = new DAG({ dagId: 'multiple_setups', tasks: [...groups, cleanup] });
    try {
      const definition = dag.toDefinition();
      const restored = deserializeDAGDefinition(structuredClone(definition)).toDefinition();
      assert.deepEqual(restored.tasks.find((item) => item.taskId === 'cleanup').teardownSetupTaskIds, ['a.setup', 'b.setup']);
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(result.dagRun.state, failures.length ? 'failed' : 'success');
      assert.equal(result.taskInstances.find((item) => item.taskId === 'cleanup').state,
        failures.length === 2 ? 'upstream_failed' : 'success');
      assert.equal(events.includes('cleanup'), failures.length !== 2);
      if (failures.length !== 2) assert.equal(events.at(-1), 'cleanup');
      const run = await store.getDagRunRecord(dag.dagId, 'run');
      const instances = await store.listTaskInstances(dag.dagId, 'run');
      const target = { ...instances.find((item) => item.taskId === 'cleanup'), state: 'none' };
      const dependencies = await getTaskInstanceDependencies(store, definition, run, target);
      assert.equal(dependencies.some((item) => item.name === 'Trigger Rule'), failures.length === 2);
    } finally { await store.close(); }
  });
}
