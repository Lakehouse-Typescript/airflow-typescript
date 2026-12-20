import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, RetryDecision, sensor, task } from '../dist/index.js';

for (const persisted of [false, true]) {
  test(`retry decisions bound task and sensor rescheduling (${persisted ? 'stored' : 'local'})`, {
    timeout: 30_000,
  }, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : null;
    const executor = new LocalExecutor(store ? { metadataStore: store } : {});
    try {
      for (const kind of ['task', 'sensor']) {
        for (const scenario of ['reschedule', 'count_limit', 'time_limit', 'fail', 'invalid', 'throws']) {
          let calls = 0;
          const work = () => {
            calls++;
            if (scenario === 'reschedule' && calls === 3 || ['invalid', 'throws'].includes(scenario) && calls === 2) {
              return true;
            }
            throw new Error('not ready');
          };
          const retryPolicy = { evaluate() {
            if (scenario === 'fail') return RetryDecision.fail('Stop');
            if (scenario === 'invalid') return {};
            if (scenario === 'throws') throw new Error('policy unavailable');
            return RetryDecision.reschedule({
              delayMs: scenario === 'time_limit' ? 10 : 0,
              maxReschedules: scenario === 'count_limit' ? 1 : 5,
              ...(scenario === 'time_limit' ? { rescheduleTimeoutMs: 1 } : {}),
              reason: 'Wait',
            });
          } };
          const options = { retries: 1, retryDelayMs: 0, retryPolicy };
          const node = kind === 'task' ? task('work', work, options)
            : sensor('work', work, { ...options, mode: 'poke', timeoutMs: 5000, pokeIntervalMs: 1 });
          const result = await executor.run(new DAG({ dagId: kind + '_' + scenario, tasks: [node] }), { runId: 'run' });
          const instance = result.taskInstances[0];
          const successful = ['reschedule', 'invalid', 'throws'].includes(scenario);
          assert.equal(instance.state, successful ? 'success' : 'failed', kind + '/' + scenario);
          assert.equal(calls, scenario === 'reschedule' ? 3 : scenario === 'fail' ? 1 : scenario === 'time_limit' ||
            scenario === 'count_limit' ? 4 : 2, kind + '/' + scenario);
          if (scenario === 'count_limit' || scenario === 'time_limit') {
            assert.match(instance.retryReason, /Reschedule limit reached/);
          }
          if (scenario === 'fail') assert.equal(instance.retryReason, 'Stop');
        }
      }
    } finally { await store?.close(); }
  });
}

for (const kind of ['task', 'sensor']) {
  test(`${kind} waits until its rescheduled attempt is due`, async () => {
    let calls = 0;
    const work = () => {
      if (++calls === 1) throw new Error('Try again later.');
      return true;
    };
    const retryPolicy = { evaluate: () => RetryDecision.reschedule({ delayMs: 80, maxReschedules: 1 }) };
    const node = kind === 'task'
      ? task('work', work, { retryPolicy })
      : sensor('work', work, { retryPolicy, mode: 'reschedule', timeoutMs: 5_000 });
    const result = await new LocalExecutor().run(new DAG({ dagId: 'reschedule_' + kind, tasks: [node] }));
    assert.equal(result.taskInstances[0].state, 'success');
    assert.equal(calls, 2);
    const events = result.events.filter((event) => event.type === 'task_instance_state');
    const rescheduled = events.findIndex((event) => event.state === 'up_for_reschedule');
    assert.ok(rescheduled >= 0);
    const scheduled = events.slice(rescheduled + 1).find((event) => event.state === 'scheduled');
    assert.ok(scheduled);
    assert.ok(scheduled.timestamp.getTime() - events[rescheduled].timestamp.getTime() >= 60);
  });
}
