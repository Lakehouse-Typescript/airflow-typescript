import assert from 'node:assert/strict';
import test from 'node:test';
import { DagDirectorySource, ProcessTaskRunner, TaskWorkerService } from '../dist/index.js';
import { encodeExecutionPayload } from '../dist/executor/execution-api.js';
import { keepEventLoopAliveForTest } from './helpers/keep-event-loop-alive.mjs';

test('cancellation during a chunked result upload reports the cancelled workload', { timeout: 15_000 }, async () => {
  const releaseKeepAlive = keepEventLoopAliveForTest();
  const originalFetch = globalThis.fetch;
  const load = DagDirectorySource.prototype.loadVersion;
  const run = ProcessTaskRunner.prototype.run;
  let claimed = false, uploading = false, finish;
  const finished = new Promise((resolve) => { finish = resolve; });
  const results = [], errors = [];
  let worker;
  try {
    DagDirectorySource.prototype.loadVersion = async () => ({ dags: [{ dag: {
      dagId: 'dag', tasks: [{ taskId: 'task', outlets: [] }],
    } }] });
    ProcessTaskRunner.prototype.run = async () => 'x'.repeat(12 * 1024 * 1024);
    globalThis.fetch = async (input, options) => {
      const path = new URL(input).pathname;
      if (path.endsWith('/claim')) {
        if (claimed || path.endsWith('/connection-tests/claim')) return new Response(null, { status: 204 });
        claimed = true;
        return Response.json({ workload: { workloadId: 'work', dagId: 'dag', taskId: 'task',
          payload: encodeExecutionPayload({ kind: 'task', context: { xcomValues: [], mappedTaskLengths: [] }, arguments_: {} }),
          payloadUploadId: null, payloadChunkCount: null, payloadSha256: null },
        bundle: { bundleName: 'bundle' }, leaseToken: 'first', leaseDurationMs: 1800 });
      }
      if (path.endsWith('/payload-chunks')) {
        uploading = true;
        return await new Promise((_resolve, reject) => {
          if (options.signal.aborted) reject(options.signal.reason);
          else options.signal.addEventListener('abort', () => reject(options.signal.reason), { once: true });
        });
      }
      if (path.endsWith('/heartbeat')) return Response.json({ leaseToken: 'second',
        leaseExpiresAt: new Date(Date.now() + 1800).toISOString(), cancelRequested: uploading });
      if (path.endsWith('/result')) {
        results.push({ token: options.headers.authorization, body: JSON.parse(options.body) });
        finish();
        return new Response(null, { status: 204 });
      }
      throw new Error('Unexpected request ' + path);
    };
    worker = new TaskWorkerService({ apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 1,
      onError: (error) => errors.push(error) });
    await worker.runOnce();
    await finished;
    await worker.stop();
    assert.equal(uploading, true);
    assert.deepEqual(results, [{ token: 'Bearer second', body: { state: 'cancelled', result_payload: '' } }]);
    assert.deepEqual(errors, []);
  } finally {
    releaseKeepAlive();
    await worker?.stop();
    globalThis.fetch = originalFetch;
    DagDirectorySource.prototype.loadVersion = load;
    ProcessTaskRunner.prototype.run = run;
  }
});
