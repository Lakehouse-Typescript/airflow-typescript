import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import test from 'node:test';
import { encodeExecutionPayload } from '../dist/executor/execution-api.js';
import { registerDagSourceDescriptor } from '../dist/dag-directory.js';
import { DAG, ExecutionApiTaskRunner, task } from '../dist/index.js';

function fixture() {
  const work = task('work', () => 42);
  const dag = new DAG({ dagId: 'test', tasks: [work] });
  registerDagSourceDescriptor(dag, {
    dagId: 'test', sourceRoot: '/unused', bundleCacheDir: '/unused',
    bundleName: 'bundle', bundleVersion: 'a'.repeat(64),
  });
  const context = {
    dagId: 'test', runId: 'run', taskId: 'work', tryNumber: 1, mapIndex: -1,
    xcomValues: new Map(), mappedTaskLengths: new Map(),
  };
  return { work, context };
}

async function listen(handler) {
  const server = createServer(handler);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    async close() {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

test('stalled submission and response bodies are retried with the same workload ID', { timeout: 15_000 }, async () => {
  const submissions = [];
  let polls = 0;
  const result = encodeExecutionPayload({
    ok: true, result: { type: 'value', value: 42 },
    changes: { xcomEntries: [], templateVariables: [], outletEventExtras: [], outletAliasEvents: [], outletPartitionEvents: [] },
  });
  const server = await listen(async (request, response) => {
    if (request.method === 'POST') {
      let body = '';
      for await (const chunk of request) body += chunk;
      submissions.push(JSON.parse(body).workloadId);
      if (submissions.length === 1) {
        response.writeHead(202, { 'content-type': 'application/json' });
        response.write('{');
        return;
      }
      response.writeHead(202, { 'content-type': 'application/json' }).end('{}');
    } else {
      if (++polls === 1) return;
      response.writeHead(200, { 'content-type': 'application/json' })
        .end(JSON.stringify({ state: 'succeeded', resultPayload: result }));
    }
  });
  try {
    const runner = new ExecutionApiTaskRunner({ apiUrl: server.url, requestTimeoutMs: 1_000, pollIntervalMs: 25 });
    const { work, context } = fixture();
    assert.equal(await runner.run(work, context, {}), 42);
    assert.ok(submissions.length >= 2);
    assert.equal(new Set(submissions).size, 1);
    assert.ok(polls >= 2);
  } finally {
    await server.close();
  }
});

test('caller cancellation fences an in-flight submission without retrying it', { timeout: 5_000 }, async () => {
  let arrived, requests = 0, cancelled = 0;
  const ready = new Promise((resolve) => { arrived = resolve; });
  const server = await listen(async (request, response) => {
    if (request.url.endsWith('/cancel')) {
      for await (const _chunk of request) {}
      cancelled++;
      response.writeHead(200, { 'content-type': 'application/json' }).end('{"state":"cancelled"}');
    } else {
      requests++;
      arrived();
    }
  });
  try {
    const runner = new ExecutionApiTaskRunner({ apiUrl: server.url, requestTimeoutMs: 2_000, pollIntervalMs: 25 });
    const { work, context } = fixture();
    const controller = new AbortController();
    const running = runner.run(work, context, {}, controller.signal);
    await ready;
    controller.abort();
    await assert.rejects(running, { name: 'AbortError' });
    assert.equal(requests, 1);
    assert.equal(cancelled, 1);
  } finally {
    await server.close();
  }
});

test('request timeout validates its range', () => {
  for (const requestTimeoutMs of [0, -1, 0.5, NaN, Infinity, 2_147_483_648]) {
    assert.throws(() => new ExecutionApiTaskRunner({ apiUrl: 'http://localhost', requestTimeoutMs }), RangeError);
  }
  assert.equal(new ExecutionApiTaskRunner({ apiUrl: 'http://localhost' }).requestTimeoutMs, 30_000);
});

test('cancellation waits for the worker acknowledgement', { timeout: 5_000 }, async () => {
  let polling, secondCancel, unblock, cancellations = 0;
  const polled = new Promise((resolve) => { polling = resolve; });
  const cancelPending = new Promise((resolve) => { secondCancel = resolve; });
  const gate = new Promise((resolve) => { unblock = resolve; });
  const server = await listen(async (request, response) => {
    if (request.url.endsWith('/cancel')) {
      for await (const _chunk of request) {}
      if (++cancellations === 2) {
        secondCancel();
        await gate;
      }
      response.writeHead(200, { 'content-type': 'application/json' })
        .end(JSON.stringify({ state: cancellations === 1 ? 'cancelling' : 'cancelled' }));
    } else if (request.method === 'POST') {
      response.writeHead(202, { 'content-type': 'application/json' }).end('{}');
    } else {
      polling();
    }
  });
  try {
    const runner = new ExecutionApiTaskRunner({ apiUrl: server.url, requestTimeoutMs: 2_000, pollIntervalMs: 25 });
    const { work, context } = fixture();
    const controller = new AbortController();
    let settled = false;
    const running = runner.run(work, context, {}, controller.signal).finally(() => { settled = true; });
    const rejected = assert.rejects(running, { name: 'AbortError' });
    await polled;
    controller.abort();
    await cancelPending;
    assert.equal(settled, false);
    unblock();
    await rejected;
    assert.equal(cancellations, 2);
  } finally {
    unblock();
    await server.close();
  }
});

test('unconfirmed cancellation fences the run', { timeout: 5_000 }, async () => {
  let polling;
  const polled = new Promise((resolve) => { polling = resolve; });
  const server = await listen((request, response) => {
    if (request.url.endsWith('/cancel')) response.writeHead(503).end();
    else if (request.method === 'POST') response.writeHead(202, { 'content-type': 'application/json' }).end('{}');
    else polling();
  });
  try {
    const runner = new ExecutionApiTaskRunner({ apiUrl: server.url, requestTimeoutMs: 100, pollIntervalMs: 25 });
    const { work, context } = fixture();
    const controller = new AbortController();
    const running = runner.run(work, context, {}, controller.signal);
    const rejected = assert.rejects(running, { name: 'DagRunLeaseLostError' });
    await polled;
    controller.abort();
    await rejected;
  } finally {
    await server.close();
  }
});
