import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { TaskWorkerService } from '../dist/index.js';
import { decodeExecutionPayload } from '../dist/executor/execution-api.js';

const json = (body, status = 200) => new Response(JSON.stringify(body), { status });
const empty = (status = 204) => new Response(null, { status });

async function until(check) {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(10);
  }
  throw new Error('Timed out waiting for the task worker.');
}

async function scenario(mode) {
  const originalFetch = globalThis.fetch;
  const heartbeats = [], results = [], errors = [], counts = [];
  let claimed = false, chunks = 0;
  globalThis.fetch = async (input, options) => {
    const path = new URL(input).pathname;
    if (path.endsWith('/claim')) {
      if (!path.endsWith('/workloads/claim') || claimed) return empty();
      claimed = true;
      return json({ workload: { workloadId: 'work', dagId: 'dag', taskId: 'task', payload: '',
        payloadUploadId: 'upload', payloadChunkCount: 1, payloadSha256: 'a'.repeat(64) },
      bundle: { bundleName: 'bundle' }, leaseToken: 'first', leaseDurationMs: 1800 });
    }
    if (path.endsWith('/heartbeat')) {
      heartbeats.push(options.headers.authorization);
      if (mode === 'conflict') return empty(409);
      if (mode === 'invalid') return json({ leaseToken: '', leaseExpiresAt: 'invalid', cancelRequested: false });
      if (mode === 'invalid-date') return json({ leaseToken: 'second', leaseExpiresAt: 'invalid', cancelRequested: false });
      if ((mode === 'retry' || mode === 'retry-reporting') && heartbeats.length === 1) return empty(503);
      return json({ leaseToken: 'second', leaseExpiresAt: new Date(Date.now() + 1800).toISOString(), cancelRequested: true });
    }
    if (path.endsWith('/payload/chunks/0')) {
      chunks++;
      if (mode === 'unauthorized') return empty(401);
      if (mode === 'chunk-retry') {
        if (chunks === 1) return empty(503);
        return json({ chunkIndex: 1, chunkCount: 1, payloadSha256: 'a'.repeat(64), payloadChunk: 'AAAA' });
      }
      return await new Promise((_resolve, reject) => {
        const signal = options.signal;
        if (signal.aborted) reject(signal.reason);
        else signal.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
    }
    if (path.endsWith('/result')) {
      results.push({ token: options.headers.authorization, body: JSON.parse(options.body) });
      if (results.length === 1 && mode === 'cancel-conflict') return empty(409);
      if (results.length === 1 && mode === 'cancel-retry') return empty(503);
      return empty();
    }
    throw new Error('Unexpected request ' + path);
  };
  const metrics = { increment: (name) => counts.push(name), gauge() {}, timing() {} };
  const worker = new TaskWorkerService({ apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 1,
    metrics, onError: (error) => {
      errors.push(error);
      if (mode === 'retry-reporting' || mode === 'cancel-retry') throw new Error('Reporting unavailable');
    } });
  try {
    await worker.runOnce();
    await until(() => counts.some((name) => ['worker.workloads.abandoned', 'worker.workloads.cancelled',
      'worker.workloads.failed'].includes(name)));
    await worker.stop();
    return { heartbeats, results, errors, counts, chunks };
  } finally {
    await worker.stop();
    globalThis.fetch = originalFetch;
  }
}

test('task workers abandon rejected and invalid heartbeat leases', { timeout: 20_000 }, async () => {
  for (const mode of ['conflict', 'invalid', 'invalid-date', 'unauthorized']) {
    const result = await scenario(mode);
    assert.equal(result.results.length, 0, mode);
    assert.ok(result.counts.includes('worker.workloads.abandoned'), mode);
    assert.equal(result.errors.length, mode === 'unauthorized' ? 0 : 1, mode);
  }
});

test('task workers renew leases through transient failures and deliver cancellation', { timeout: 15_000 }, async () => {
  for (const mode of ['cancel', 'retry', 'retry-reporting']) {
    const result = await scenario(mode);
    assert.equal(result.heartbeats.length, mode === 'cancel' ? 1 : 2);
    assert.equal(result.errors.length, mode === 'cancel' ? 0 : 1);
    assert.deepEqual(result.results, [{ token: 'Bearer second', body: { state: 'cancelled', result_payload: '' } }]);
    assert.ok(result.counts.includes('worker.workloads.cancelled'));
  }
});

test('a cancellation rejected by the API abandons the workload', { timeout: 10_000 }, async () => {
  const result = await scenario('cancel-conflict');
  assert.deepEqual(result.results, [{ token: 'Bearer second', body: { state: 'cancelled', result_payload: '' } }]);
  assert.ok(result.counts.includes('worker.workloads.abandoned'));
  assert.equal(result.counts.includes('worker.workloads.cancelled'), false);
});

test('a cancelled result retries transient failures without losing cancellation', { timeout: 10_000 }, async () => {
  const result = await scenario('cancel-retry');
  assert.equal(result.results.length, 2);
  assert.deepEqual(result.results[0], result.results[1]);
  assert.equal(result.results[1].body.state, 'cancelled');
  assert.equal(result.errors.length, 1);
  assert.ok(result.counts.includes('worker.workloads.cancelled'));
});

test('task workers retry transient chunk downloads and report inconsistent chunks', { timeout: 15_000 }, async () => {
  const result = await scenario('chunk-retry');
  assert.equal(result.chunks, 2);
  assert.equal(result.errors.length, 1);
  assert.equal(result.results[0].body.state, 'failed');
  assert.match(decodeExecutionPayload(result.results[0].body.result_payload).error.message, /inconsistent input/);
});
