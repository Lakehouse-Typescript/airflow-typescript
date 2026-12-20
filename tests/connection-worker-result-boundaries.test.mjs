import assert from 'node:assert/strict';
import test from 'node:test';
import { TaskWorkerService } from '../dist/index.js';

const json = (body) => new Response(JSON.stringify(body), { status: 200 });
const empty = (status = 204) => new Response(null, { status });
const claim = () => json({
  connectionTest: { requestId: 'request', connection: { connectionId: 'example', connType: 'example' } },
  leaseToken: 'lease', leaseDurationMs: 60_000,
});

test('connection results retry when error reporting fails', { timeout: 10_000 }, async () => {
  const fetch = globalThis.fetch;
  const errors = [];
  let results = 0;
  let complete;
  const finished = new Promise((resolve) => { complete = resolve; });
  globalThis.fetch = async (input) => {
    const path = new URL(input).pathname;
    if (path.endsWith('/connection-tests/claim')) return claim();
    if (path.endsWith('/workloads/claim')) return empty();
    if (path.endsWith('/result')) {
      if (++results === 1) return empty(503);
      complete();
      return empty();
    }
    throw new Error('Unexpected request ' + path);
  };
  const worker = new TaskWorkerService({
    apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 1,
    connectionTestProviders: [{ connectionTypes: ['example'], testConnection: () => 'Connected' }],
    onError(error) { errors.push(error); throw new Error('Reporting unavailable'); },
  });
  try {
    await worker.runOnce();
    await finished;
    await worker.stop();
    assert.equal(results, 2);
    assert.equal(errors.length, 1);
    assert.equal(errors[0].status, 503);
  } finally {
    await worker.stop();
    globalThis.fetch = fetch;
  }
});

test('a rejected connection result is reported without retrying', { timeout: 10_000 }, async () => {
  const fetch = globalThis.fetch;
  const errors = [];
  let results = 0;
  let reported;
  const finished = new Promise((resolve) => { reported = resolve; });
  globalThis.fetch = async (input) => {
    const path = new URL(input).pathname;
    if (path.endsWith('/connection-tests/claim')) return claim();
    if (path.endsWith('/workloads/claim')) return empty();
    if (path.endsWith('/result')) { results++; return empty(400); }
    throw new Error('Unexpected request ' + path);
  };
  const worker = new TaskWorkerService({
    apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 1,
    connectionTestProviders: [{ connectionTypes: ['example'], testConnection: () => 'Connected' }],
    onError(error) { errors.push(error); reported(); },
  });
  try {
    await worker.runOnce();
    await finished;
    await worker.stop();
    assert.equal(results, 1);
    assert.equal(errors[0].status, 400);
  } finally {
    await worker.stop();
    globalThis.fetch = fetch;
  }
});

test('shutdown releases a connection test while its result is in flight', { timeout: 10_000 }, async () => {
  const fetch = globalThis.fetch;
  const releases = [];
  const errors = [];
  let started;
  const resultStarted = new Promise((resolve) => { started = resolve; });
  globalThis.fetch = async (input, options) => {
    const path = new URL(input).pathname;
    if (path.endsWith('/connection-tests/claim')) return claim();
    if (path.endsWith('/workloads/claim')) return empty();
    if (path.endsWith('/result')) {
      return await new Promise((_resolve, reject) => {
        const abort = () => reject(options.signal.reason);
        if (options.signal.aborted) abort();
        else options.signal.addEventListener('abort', abort, { once: true });
        started();
      });
    }
    if (path.endsWith('/release')) {
      releases.push(options.headers.authorization);
      return empty(releases.length === 1 ? 503 : 204);
    }
    throw new Error('Unexpected request ' + path);
  };
  const worker = new TaskWorkerService({
    apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 1, shutdownGracePeriodMs: 0,
    connectionTestProviders: [{ connectionTypes: ['example'], testConnection: () => 'Connected' }],
    onError: (error) => errors.push(error),
  });
  try {
    await worker.runOnce();
    await resultStarted;
    await worker.stop();
    assert.deepEqual(releases, ['Bearer lease', 'Bearer lease']);
    assert.deepEqual(errors, []);
  } finally {
    await worker.stop();
    globalThis.fetch = fetch;
  }
});
