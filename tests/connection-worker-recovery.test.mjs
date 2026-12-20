import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { TaskWorkerService } from '../dist/index.js';

const json = (body, status = 200) => new Response(JSON.stringify(body), { status });
const empty = (status = 204) => new Response(null, { status });

async function until(check) {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(10);
  }
  throw new Error('Timed out waiting for the connection worker.');
}

async function scenario(heartbeatMode, resultMode = 'success') {
  const originalFetch = globalThis.fetch;
  const heartbeats = [], results = [], errors = [];
  let claimed = false, release, aborted = false;
  const provider = {
    connectionTypes: ['example'],
    testConnection(_connection, { signal }) {
      if (heartbeatMode === 'none') return 'Connected';
      return new Promise((resolve) => {
        release = () => resolve('Connected');
        signal.addEventListener('abort', () => { aborted = true; resolve('Aborted'); }, { once: true });
      });
    },
  };
  globalThis.fetch = async (input, options) => {
    const path = new URL(input).pathname;
    if (path.endsWith('/connection-tests/claim')) {
      if (claimed) return empty();
      claimed = true;
      return json({ connectionTest: { requestId: 'request', connection: { connectionId: 'example', connType: 'example' } },
        leaseToken: 'first', leaseDurationMs: 3000 });
    }
    if (path.endsWith('/heartbeat')) {
      heartbeats.push(options.headers.authorization);
      if (heartbeatMode === 'conflict') return empty(409);
      if (heartbeatMode === 'invalid') return json({ leaseToken: '', leaseExpiresAt: 'invalid' });
      if (heartbeatMode === 'invalid-date') return json({ leaseToken: 'second', leaseExpiresAt: 'invalid' });
      if (heartbeatMode === 'unsupported') {
        setImmediate(() => release?.());
        return empty(404);
      }
      if (heartbeatMode === 'retry' && heartbeats.length === 1) return empty(503);
      setImmediate(() => release?.());
      return json({ leaseToken: 'second', leaseExpiresAt: new Date(Date.now() + 3000).toISOString() });
    }
    if (path.endsWith('/result')) {
      results.push({ token: options.headers.authorization, body: JSON.parse(options.body) });
      if (resultMode === 'conflict') return empty(409);
      if (resultMode === 'retry' && results.length === 1) return empty(503);
      return empty();
    }
    if (path.endsWith('/claim')) return empty();
    throw new Error('Unexpected request ' + path);
  };
  const worker = new TaskWorkerService({ apiUrl: 'http://localhost', executionApiToken: 'worker',
    maxConcurrency: 1, connectionTestProviders: [provider], onError: (error) => errors.push(error) });
  try {
    await worker.runOnce();
    if (['conflict', 'invalid', 'invalid-date'].includes(heartbeatMode)) await until(() => aborted);
    else await until(() => results.length >= (resultMode === 'retry' || resultMode === 'conflict' ? 2 : 1));
    await worker.stop();
    return { heartbeats, results, errors, aborted };
  } finally {
    release?.();
    await worker.stop();
    globalThis.fetch = originalFetch;
  }
}

test('connection workers abandon invalid and rejected leases', { timeout: 20_000 }, async () => {
  for (const mode of ['conflict', 'invalid', 'invalid-date']) {
    const result = await scenario(mode);
    assert.equal(result.aborted, true);
    assert.equal(result.heartbeats.length, 1);
    assert.equal(result.results.length, 0);
    assert.equal(result.errors.length, 1);
  }
});

test('connection workers recover heartbeat and result delivery failures', { timeout: 20_000 }, async () => {
  const unsupported = await scenario('unsupported');
  assert.equal(unsupported.results[0].token, 'Bearer first');
  assert.equal(unsupported.errors.length, 0);
  const renewed = await scenario('retry');
  assert.deepEqual(renewed.heartbeats, ['Bearer first', 'Bearer first']);
  assert.equal(renewed.results[0].token, 'Bearer second');
  assert.equal(renewed.results[0].body.status, true);
  assert.equal(renewed.errors.length, 1);
  const retried = await scenario('none', 'retry');
  assert.deepEqual(retried.results[0], retried.results[1]);
  assert.equal(retried.errors.length, 1);
  const rejected = await scenario('none', 'conflict');
  assert.equal(rejected.results.length, 2);
});
