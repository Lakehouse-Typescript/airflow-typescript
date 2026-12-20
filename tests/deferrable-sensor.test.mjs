import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  createPollingSensorTrigger, createSqliteMetadataStore, DAG, deferrableSensor, LocalExecutor,
  SchedulerService, TriggerRegistry,
} from '../dist/index.js';

test('a deferrable sensor polls with its saved configuration and resumes', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const configuration = { location: { bucket: 'reports' } };
  let initialPokes = 0, triggerPokes = 0;
  const wait = deferrableSensor('wait', (_context, args) => {
    initialPokes++;
    assert.deepEqual(args, { day: '2026-01-01' });
    return false;
  }, { pokeIntervalMs: 1, timeoutMs: 15_000 }, 'test.poll', configuration).partial({ day: '2026-01-01' });
  configuration.location.bucket = 'changed';
  const registry = new TriggerRegistry().register('test.poll', createPollingSensorTrigger('test.poll',
    (_context, args, saved, signal) => {
      assert.deepEqual(args, { day: '2026-01-01' });
      assert.deepEqual(saved, { location: { bucket: 'reports' } });
      assert.equal(signal.aborted, false);
      return ++triggerPokes === 2;
    }));
  const dag = new DAG({ dagId: 'deferrable_poll', tasks: [wait] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, triggerRegistry: registry });
  try {
    const initial = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(initial.taskInstances[0].state, 'deferred');
    let run;
    const deadline = Date.now() + 15_000;
    do {
      await scheduler.runOnce();
      run = await store.getDagRun(dag.dagId, 'run');
      if (['success', 'failed'].includes(run.state)) break;
      await delay(10);
    } while (Date.now() < deadline);
    assert.equal(run.state, 'success');
    assert.equal(initialPokes, 1);
    assert.equal(triggerPokes, 2);
  } finally {
    await scheduler.stop();
    await store.close();
  }
});

test('polling triggers validate inputs and honor cancellation', async () => {
  assert.throws(() => createPollingSensorTrigger('test.poll', undefined), /poke function/);
  const factory = createPollingSensorTrigger('test.poll', () => true);
  const args = { arguments: {}, configuration: null, pokeIntervalMs: 1 };
  assert.throws(() => factory(args), /connection context/);
  assert.throws(() => factory({ ...args, pokeIntervalMs: 0 }, {}), /interval/);
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(factory(args, {}).run(controller.signal), { name: 'AbortError' });
});

test('a deferrable sensor succeeds immediately when ready', async () => {
  const dag = new DAG({ dagId: 'already_ready', tasks: [
    deferrableSensor('ready', () => true, { timeoutMs: 1000 }, 'test.poll'),
  ] });
  const result = await new LocalExecutor().run(dag);
  assert.equal(result.taskInstances[0].state, 'success');
});
