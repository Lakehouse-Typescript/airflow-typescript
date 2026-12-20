import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import test from 'node:test';
import { TaskWorkerService } from '../dist/index.js';
import { decodeExecutionPayload } from '../dist/executor/execution-api.js';
import { keepEventLoopAliveForTest } from './helpers/keep-event-loop-alive.mjs';

const json = (response, body) => {
  response.writeHead(200, { 'content-type': 'application/json' });
  response.end(JSON.stringify(body));
};

async function startServer(handler) {
  const server = createServer((request, response) => {
    Promise.resolve(handler(request, response)).catch((error) => {
      if (!response.headersSent) response.writeHead(500);
      response.end(String(error));
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    async close() {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

const claim = (workload, leaseDurationMs = 60_000) => ({
  workload: { workloadId: 'work', dagId: 'dag', taskId: 'task', payload: '', payloadUploadId: null,
    payloadChunkCount: null, payloadSha256: null, ...workload },
  bundle: { bundleName: 'bundle' }, leaseToken: 'first', leaseDurationMs,
});

for (const mode of ['rotated', 'cancelled']) {
  test(`a result in flight follows a ${mode} lease`, { timeout: 15_000 }, async () => {
    const originalFetch = globalThis.fetch;
    const releaseKeepAlive = keepEventLoopAliveForTest();
    const results = [], errors = [];
    let claimed = false, pendingResult, completed;
    const finished = new Promise((resolve) => { completed = resolve; });
    globalThis.fetch = async (input, options) => {
      const path = new URL(input).pathname;
      if (path.endsWith('/claim')) {
        if (claimed || path.endsWith('/connection-tests/claim')) return new Response(null, { status: 204 });
        claimed = true;
        return Response.json(claim({}, 1800));
      }
      if (path.endsWith('/heartbeat')) {
        if (pendingResult && mode === 'rotated') setImmediate(() => pendingResult(new Response(null, { status: 401 })));
        return Response.json({ leaseToken: pendingResult ? 'second' : 'first',
          leaseExpiresAt: new Date(Date.now() + 1800).toISOString(),
          cancelRequested: Boolean(pendingResult) && mode === 'cancelled' });
      }
      if (path.endsWith('/result')) {
        results.push({ token: options.headers.authorization, body: JSON.parse(options.body) });
        if (results.length === 1) {
          return await new Promise((resolve, reject) => {
            pendingResult = resolve;
            if (options.signal.aborted) reject(options.signal.reason);
            else options.signal.addEventListener('abort', () => reject(options.signal.reason), { once: true });
          });
        }
        completed();
        return new Response(null, { status: 204 });
      }
      throw new Error('Unexpected request ' + path);
    };
    const worker = new TaskWorkerService({ apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 1,
      onError: (error) => errors.push(error) });
    try {
      await worker.runOnce();
      await finished;
      await worker.stop();
      assert.deepEqual(results.map((item) => item.token), ['Bearer first', 'Bearer second']);
      if (mode === 'rotated') assert.deepEqual(results[1].body, results[0].body);
      else {
        assert.equal(results[1].body.state, 'cancelled');
        assert.equal(results[1].body.result_payload, '');
      }
      assert.deepEqual(errors, []);
    } finally {
      releaseKeepAlive();
      await worker.stop();
      globalThis.fetch = originalFetch;
    }
  });
}

test('worker retries result delivery and reports invalid payloads', { timeout: 15_000 }, async () => {
  for (const chunked of [false, true]) {
    const results = [];
    const errors = [];
    const server = await startServer(async (request, response) => {
      if (request.url.endsWith('/claim')) return json(response, claim(chunked
        ? { payloadUploadId: 'upload', payloadChunkCount: 0, payloadSha256: 'a'.repeat(64) } : {}));
      if (request.url.endsWith('/result')) {
        let body = '';
        for await (const part of request) body += part;
        results.push(JSON.parse(body));
        response.writeHead(results.length === 1 ? 503 : 204).end();
        return;
      }
      response.writeHead(404).end();
    });
    const worker = new TaskWorkerService({ apiUrl: server.url, executionApiToken: 'worker', maxConcurrency: 1,
      onError: (error) => { errors.push(error); throw new Error('Reporting unavailable'); } });
    try {
      await worker.runOnce();
      await worker.stop();
      assert.equal(results.length, 2);
      assert.deepEqual(results[0], results[1]);
      assert.equal(results[1].state, 'failed');
      const reply = decodeExecutionPayload(results[1].result_payload);
      assert.equal(reply.ok, false);
      assert.match(reply.error.message, chunked ? /chunked payload reference/ : /inline payload/);
      assert.equal(errors.length, 1);
    } finally { await worker.stop(); await server.close(); }
  }
});

test('worker renews a chunk lease before retrying a conflicting download', { timeout: 10_000 }, async () => {
  const paths = [];
  const results = [];
  let chunks = 0;
  const server = await startServer(async (request, response) => {
    paths.push([request.url, request.headers.authorization]);
    if (request.url.endsWith('/claim')) return json(response, claim({
      payloadUploadId: 'upload', payloadChunkCount: 1, payloadSha256: 'a'.repeat(64),
    }));
    if (request.url.endsWith('/heartbeat')) return json(response, {
      leaseToken: 'second', leaseExpiresAt: new Date(Date.now() + 60_000).toISOString(), cancelRequested: false,
    });
    if (request.url.endsWith('/payload/chunks/0')) {
      if (++chunks === 1) return response.writeHead(409).end();
      return json(response, { chunkIndex: 1, chunkCount: 1, payloadSha256: 'a'.repeat(64), payloadChunk: 'AAAA' });
    }
    if (request.url.endsWith('/result')) {
      let body = '';
      for await (const part of request) body += part;
      results.push(JSON.parse(body));
      return response.writeHead(204).end();
    }
    response.writeHead(404).end();
  });
  const worker = new TaskWorkerService({ apiUrl: server.url, executionApiToken: 'worker', maxConcurrency: 1 });
  try {
    await worker.runOnce();
    await worker.stop();
    assert.equal(chunks, 2);
    assert.equal(paths.filter(([path]) => path.endsWith('/heartbeat')).length, 1);
    assert.equal(paths.at(-1)[1], 'Bearer second');
    assert.match(decodeExecutionPayload(results[0].result_payload).error.message, /inconsistent input/);
  } finally { await worker.stop(); await server.close(); }
});

test('worker abandons a workload when its heartbeat loses the lease', { timeout: 10_000 }, async () => {
  let heartbeatReached;
  const heartbeat = new Promise((resolve) => { heartbeatReached = resolve; });
  const results = [];
  const errors = [];
  const server = await startServer((request, response) => {
    if (request.url.endsWith('/claim')) return json(response, claim({
      payloadUploadId: 'upload', payloadChunkCount: 1, payloadSha256: 'a'.repeat(64),
    }, 1_500));
    if (request.url.endsWith('/payload/chunks/0')) return;
    if (request.url.endsWith('/heartbeat')) {
      response.writeHead(409).end();
      heartbeatReached();
      return;
    }
    if (request.url.endsWith('/result')) results.push(request.url);
    response.writeHead(404).end();
  });
  const worker = new TaskWorkerService({ apiUrl: server.url, executionApiToken: 'worker', maxConcurrency: 1,
    onError: (error) => errors.push(error) });
  try {
    await worker.runOnce();
    await heartbeat;
    await worker.stop();
    assert.equal(results.length, 0);
    assert.ok(errors.some((error) => error.status === 409));
  } finally { await worker.stop(); await server.close(); }
});

test('worker reports a transfer failure and stops submitting after lease rejection', { timeout: 30_000 }, async () => {
  for (const status of [413, 401, 409]) {
    const results = [], errors = [];
    const server = await startServer(async (request, response) => {
      if (request.url.endsWith('/claim')) return json(response, claim({}));
      if (request.url.endsWith('/result')) {
        let body = '';
        for await (const part of request) body += part;
        results.push(JSON.parse(body));
        return response.writeHead(results.length === 1 ? status : 204).end();
      }
      response.writeHead(404).end();
    });
    const worker = new TaskWorkerService({ apiUrl: server.url, executionApiToken: 'worker', maxConcurrency: 1,
      onError: (error) => { errors.push(error); throw new Error('Reporting unavailable'); } });
    try {
      await worker.runOnce();
      await worker.stop();
      assert.equal(results.length, status === 413 ? 2 : 1);
      if (status === 413) {
        const reply = decodeExecutionPayload(results[1].result_payload);
        assert.equal(results[1].state, 'failed');
        assert.equal(reply.error.name, 'TaskResultTransferError');
        assert.match(reply.error.message, /could not be stored/);
        assert.equal(errors.length, 1);
      }
    } finally { await worker.stop(); await server.close(); }
  }
});
