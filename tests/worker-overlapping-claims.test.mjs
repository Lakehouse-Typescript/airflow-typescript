import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { TaskWorkerService } from '../dist/index.js';
import { decodeExecutionPayload } from '../dist/executor/execution-api.js';

for (const attempts of [2, 3]) {
  test(`replacement claim ${attempts} waits for earlier attempts to stop`, { timeout: 10_000 }, async () => {
    const originalFetch = globalThis.fetch;
    const results = [], metrics = [];
    let startDownload, abortDownload, releaseDownload, claims = 0;
    const downloading = new Promise((resolve) => { startDownload = resolve; });
    const aborted = new Promise((resolve) => { abortDownload = resolve; });
    const released = new Promise((resolve) => { releaseDownload = resolve; });
    const empty = () => new Response(null, { status: 204 });
    globalThis.fetch = async (input, options) => {
      const path = new URL(input).pathname;
      if (path.endsWith('/workloads/claim')) {
        if (++claims > attempts) return empty();
        if (claims === 2) await downloading;
        if (claims === 3) await aborted;
        const first = claims === 1;
        return Response.json({
          workload: { workloadId: 'work', dagId: 'dag', taskId: 'task', payload: '',
            payloadUploadId: first ? 'upload' : null, payloadChunkCount: first ? 1 : null,
            payloadSha256: first ? 'a'.repeat(64) : null },
          bundle: { bundleName: 'bundle' }, leaseToken: 'attempt-' + claims, leaseDurationMs: 60_000,
        });
      }
      if (path.endsWith('/connection-tests/claim')) return empty();
      if (path.endsWith('/payload/chunks/0')) {
        startDownload();
        return await new Promise((_resolve, reject) => {
          const onAbort = () => {
            abortDownload();
            void released.then(() => reject(options.signal.reason));
          };
          if (options.signal.aborted) onAbort();
          else options.signal.addEventListener('abort', onAbort, { once: true });
        });
      }
      if (path.endsWith('/result')) {
        results.push({ token: options.headers.authorization, body: JSON.parse(options.body) });
        return empty();
      }
      throw new Error('Unexpected request ' + path);
    };
    const worker = new TaskWorkerService({
      apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 3,
      metrics: { increment: (name) => metrics.push(name), gauge() {}, timing() {} },
    });
    try {
      await worker.runOnce();
      await aborted;
      await delay(10);
      assert.deepEqual(results, []);
      releaseDownload();
      const deadline = Date.now() + 5_000;
      while (results.length === 0 && Date.now() < deadline) await delay(10);
      await worker.stop();
      assert.equal(results.length, 1);
      assert.equal(results[0].token, 'Bearer attempt-' + attempts);
      assert.equal(results[0].body.state, 'failed');
      assert.match(decodeExecutionPayload(results[0].body.result_payload).error.message, /invalid inline payload/);
      assert.equal(metrics.filter((name) => name === 'worker.workloads.abandoned').length, attempts - 1);
    } finally {
      releaseDownload();
      await worker.stop();
      globalThis.fetch = originalFetch;
    }
  });
}
