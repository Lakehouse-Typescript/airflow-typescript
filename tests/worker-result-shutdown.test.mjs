import assert from 'node:assert/strict';
import test from 'node:test';
import { TaskWorkerService } from '../dist/index.js';
import { keepEventLoopAliveForTest } from './helpers/keep-event-loop-alive.mjs';

function deferred() {
  let resolve, reject;
  const promise = new Promise((done, fail) => { resolve = done; reject = fail; });
  return { promise, resolve, reject };
}

function waitForAbort(signal) {
  return new Promise((_resolve, reject) => {
    if (signal.aborted) reject(signal.reason);
    else signal.addEventListener('abort', () => reject(signal.reason), { once: true });
  });
}

for (const cancelled of [false, true]) {
  test(`shutdown requeues a ${cancelled ? 'cancelled' : 'completed'} workload while its result is in flight`, {
    timeout: 10_000,
  }, async () => {
    const releaseKeepAlive = keepEventLoopAliveForTest();
    const originalFetch = globalThis.fetch;
    const resultStarted = deferred();
    const resultFailure = deferred();
    const results = [], releases = [], metrics = [];
    let claimed = false;
    globalThis.fetch = async (input, options) => {
      const path = new URL(input).pathname;
      if (path.endsWith('/claim')) {
        if (claimed || path.endsWith('/connection-tests/claim')) return new Response(null, { status: 204 });
        claimed = true;
        return Response.json({
          workload: { workloadId: 'work', dagId: 'dag', taskId: 'task', payload: '',
            payloadUploadId: cancelled ? 'upload' : null, payloadChunkCount: cancelled ? 1 : null,
            payloadSha256: cancelled ? 'a'.repeat(64) : null },
          bundle: { bundleName: 'bundle' }, leaseToken: 'first', leaseDurationMs: 1800,
        });
      }
      if (path.endsWith('/heartbeat')) {
        return Response.json({ leaseToken: 'second', leaseExpiresAt: new Date(Date.now() + 1800).toISOString(),
          cancelRequested: true });
      }
      if (path.endsWith('/payload/chunks/0')) return await waitForAbort(options.signal);
      if (path.endsWith('/result')) {
        results.push(JSON.parse(options.body));
        resultStarted.resolve();
        if (cancelled) return await resultFailure.promise;
        return await waitForAbort(options.signal);
      }
      if (path.endsWith('/release')) {
        releases.push(options.headers.authorization);
        return new Response(null, { status: 204 });
      }
      throw new Error('Unexpected request ' + path);
    };
    const worker = new TaskWorkerService({ apiUrl: 'http://localhost', executionApiToken: 'worker',
      maxConcurrency: 1, shutdownGracePeriodMs: 0, onError() {},
      metrics: { increment: (name) => metrics.push(name), gauge() {}, timing() {} } });
    try {
      await worker.runOnce();
      await resultStarted.promise;
      const stopped = worker.stop();
      if (cancelled) resultFailure.reject(new Error('Result delivery interrupted'));
      await stopped;
      assert.equal(results.length, 1);
      if (cancelled) assert.equal(results[0].state, 'cancelled');
      assert.deepEqual(releases, [cancelled ? 'Bearer second' : 'Bearer first']);
      assert.ok(metrics.includes('worker.workloads.requeued'));
    } finally {
      releaseKeepAlive();
      resultFailure.resolve(new Response(null, { status: 204 }));
      await worker.stop();
      globalThis.fetch = originalFetch;
    }
  });
}
