import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, LocalExecutor, RetryDecision, sensor, task } from '../dist/index.js';

for (const kind of ['task', 'sensor']) {
  for (const action of ['retry', 'reschedule']) {
    test(`cancelling a local ${kind} interrupts its ${action} delay`, { timeout: 10_000 }, async () => {
      const executor = new LocalExecutor();
      const reason = new Error('Run cancelled during backoff');
      let attempts = 0, timer, cancelled;
      const work = () => { attempts++; throw new Error('Try again'); };
      const retryPolicy = { evaluate() {
        timer = setTimeout(() => { cancelled = executor.cancelDagRun('backoff', 'run', reason); }, 25);
        return action === 'retry' ? RetryDecision.retry({ delayMs: 60_000 })
          : RetryDecision.reschedule({ delayMs: 60_000, maxReschedules: 1 });
      } };
      const options = { retries: 1, retryPolicy };
      const node = kind === 'task' ? task('work', work, options)
        : sensor('work', work, { ...options, mode: 'poke', timeoutMs: 120_000 });
      try {
        await assert.rejects(executor.run(new DAG({ dagId: 'backoff', tasks: [node] }), { runId: 'run' }),
          (error) => error === reason);
        assert.equal(cancelled, true);
        assert.equal(attempts, 1);
      } finally { clearTimeout(timer); }
    });
  }
}
