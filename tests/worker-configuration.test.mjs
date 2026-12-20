import assert from 'node:assert/strict';
import test from 'node:test';
import { TaskWorkerService } from '../dist/index.js';

test('task worker validates configuration and restarts its polling loop', async () => {
  const options = { apiUrl: 'http://localhost', executionApiToken: 'test', pollIntervalMs: 25 };
  for (const [change, error] of [
    [{ apiUrl: 'file:///tmp/worker' }, /HTTP or HTTPS/], [{ executionApiToken: ' ' }, /token/],
    [{ workerId: '' }, /Worker ID/], [{ workerId: 'x'.repeat(251) }, /Worker ID/],
    [{ maxConcurrency: 0 }, /concurrency/], [{ maxConcurrency: 1.5 }, /concurrency/],
    [{ pollIntervalMs: 24 }, /polling interval/], [{ pollIntervalMs: 60001 }, /polling interval/],
    [{ shutdownGracePeriodMs: -1 }, /shutdownGracePeriodMs/], [{ shutdownGracePeriodMs: 2147483648 }, /shutdownGracePeriodMs/],
    [{ queue: '' }, /queue/], [{ executorName: '' }, /executor name/],
  ]) assert.throws(() => new TaskWorkerService({ ...options, ...change }), error);
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async () => new Response(null, { status: 204 });
  const worker = new TaskWorkerService({ ...options, shutdownGracePeriodMs: 0 });
  try {
    worker.start();
    assert.throws(() => worker.start(), /already running/);
    await worker.stop();
    worker.start();
    await worker.stop();
  } finally { await worker.stop(); globalThis.fetch = originalFetch; }
});
