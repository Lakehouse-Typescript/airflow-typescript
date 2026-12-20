import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, ExecutionApiTaskRunner, task } from '../dist/index.js';
import { registerDagSourceDescriptor } from '../dist/dag-directory.js';
import { encodeExecutionPayload, executionPayloadSha256 } from '../dist/executor/execution-api.js';

const changes = { xcomEntries: [], templateVariables: [], outletEventExtras: [],
  outletAliasEvents: [], outletPartitionEvents: [] };

function fixture() {
  const work = task('work', () => 42);
  const dag = new DAG({ dagId: 'responses', tasks: [work] });
  registerDagSourceDescriptor(dag, { dagId: dag.dagId, sourceRoot: '/unused', bundleCacheDir: '/unused',
    bundleName: 'bundle', bundleVersion: 'a'.repeat(64) });
  const context = { dagId: dag.dagId, runId: 'run', taskId: work.taskId, tryNumber: 1, mapIndex: -1,
    xcomValues: new Map(), mappedTaskLengths: new Map() };
  return { dag, work, context };
}

const json = (body, status = 200) => Response.json(body, { status });
const success = (value) => encodeExecutionPayload({ ok: true, result: { type: 'value', value }, changes });
const failure = () => encodeExecutionPayload({ ok: false, error: { name: 'RangeError', message: 'worker failed' }, changes });

test('execution runner validates configuration and task ownership before submitting', async (t) => {
  const fetch = t.mock.method(globalThis, 'fetch', () => { throw new Error('Unexpected request'); });
  assert.throws(() => new ExecutionApiTaskRunner({ apiUrl: 'file:///tmp/api' }), /HTTP or HTTPS/);
  for (const pollIntervalMs of [0, 24, 60_001, 25.5, NaN]) {
    assert.throws(() => new ExecutionApiTaskRunner({ apiUrl: 'https://example.com', pollIntervalMs }), /polling interval/);
  }
  for (const executorName of ['', ' ', 'x'.repeat(251)]) {
    assert.throws(() => new ExecutionApiTaskRunner({ apiUrl: 'https://example.com', executorName }), /executor name/);
  }
  const runner = new ExecutionApiTaskRunner({ apiUrl: 'http://localhost' });
  const { dag, work, context } = fixture();
  const plain = task('plain', () => 1);
  await assert.rejects(runner.run(plain, context, {}), /DagDirectorySource/);
  await assert.rejects(runner.run(work, { ...context, dagId: 'other' }, {}), /same DAG/);
  await assert.rejects(runner.runDagCallbacks(dag, plain, 'success', context), /belong to the supplied DAG/);
  assert.equal(fetch.mock.callCount(), 0);
});

test('execution runner verifies terminal results and cancels inconsistent workloads', async (t) => {
  const { work, context } = fixture();
  const runner = new ExecutionApiTaskRunner({ apiUrl: 'http://localhost', apiToken: 'token', pollIntervalMs: 25 });
  const payload = success(42);
  const digest = executionPayloadSha256(payload);
  const scenarios = [
    { record: { state: 'succeeded', resultPayload: payload }, value: 42 },
    { record: { state: 'cancelled' }, error: { name: 'TaskExecutionCancelledError' }, cancelled: false },
    { record: { state: 'succeeded', resultPayload: null, resultUploadId: 'upload', resultChunkCount: 1,
      resultPayloadSha256: digest }, chunk: { chunkIndex: 0, chunkCount: 1, payloadSha256: digest, payloadChunk: payload }, value: 42 },
    { record: { state: 'failed', resultPayload: failure() }, error: /worker failed/, cancelled: false },
    { record: { state: 'succeeded', resultPayload: '' }, error: /empty result payload/, cancelled: true },
    { record: { state: 'succeeded', resultPayload: null, resultUploadId: null, resultChunkCount: null,
      resultPayloadSha256: null }, error: /without a result payload/, cancelled: true },
    { record: { state: 'succeeded', resultPayload: null, resultUploadId: 'upload', resultChunkCount: 1,
      resultPayloadSha256: digest }, chunk: { chunkIndex: 1, chunkCount: 1, payloadSha256: digest, payloadChunk: payload },
      error: /inconsistent result chunks/, cancelled: true },
    { record: { state: 'failed', resultPayload: payload }, error: /success result with failed state/, cancelled: true },
    { record: { state: 'succeeded', resultPayload: failure() }, error: /failure result with success state/, cancelled: true },
  ];
  let scenario, requests;
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    assert.equal(options.headers.authorization, 'Bearer token');
    const path = url.pathname;
    requests.push(path);
    if (path.endsWith('/cancel')) return json({ state: 'cancelled' });
    if (path.includes('/result/chunks/')) return json(scenario.chunk);
    if (options.method === 'POST') return json({});
    return json(scenario.record);
  });
  for (scenario of scenarios) {
    requests = [];
    if (scenario.error) await assert.rejects(runner.run(work, context, {}), scenario.error);
    else assert.equal(await runner.run(work, context, {}), scenario.value);
    assert.equal(requests.some((path) => path.endsWith('/cancel')), scenario.cancelled ?? false);
  }
});

test('execution runner handles rejected submissions and polling failures', async (t) => {
  const { work, context } = fixture();
  const runner = new ExecutionApiTaskRunner({ apiUrl: 'http://localhost', pollIntervalMs: 25 });
  let phase, requests;
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    requests.push({ path: url.pathname, method: options.method ?? 'GET' });
    if (url.pathname.endsWith('/cancel')) return json({ state: 'cancelled' });
    if (options.method === 'POST') {
      return phase === 'submit' ? json({ message: 'Invalid workload' }, 400) : json({});
    }
    return json({ message: 'Workload unavailable' }, 404);
  });
  for (phase of ['submit', 'poll']) {
    requests = [];
    await assert.rejects(runner.run(work, context, {}),
      phase === 'submit' ? /400.*Invalid workload/ : /404.*Workload unavailable/);
    assert.equal(requests.length, phase === 'submit' ? 1 : 3);
    assert.equal(requests.filter(({ path }) => path.endsWith('/cancel')).length, phase === 'submit' ? 0 : 1);
  }
});

test('execution runner validates rendered indexes and retry policy results', async (t) => {
  const { work, context } = fixture();
  const runner = new ExecutionApiTaskRunner({ apiUrl: 'http://localhost' });
  let value;
  t.mock.method(globalThis, 'fetch', async (_url, options) => options.method === 'POST' ? json({})
    : json({ state: 'succeeded', resultPayload: success(value) }));
  value = 12;
  await assert.rejects(runner.renderMapIndex(work, context, {}), /invalid map index/);
  value = null;
  assert.equal(await runner.renderMapIndex(work, context, {}), null);
  value = { action: 'unknown' };
  await assert.rejects(runner.runRetryPolicy(work, new Error('failed'), 1, 2, context), /retry policy result is invalid/);
  value = { action: 'retry', delayMs: 50, maxReschedules: null, rescheduleTimeoutMs: null, reason: 'temporary' };
  const decision = await runner.runRetryPolicy(work, new Error('failed'), 1, 2, context);
  assert.equal(decision.action, 'retry');
  assert.equal(decision.delayMs, 50);
});

test('execution runner propagates worker errors from callbacks and policies', async (t) => {
  const { dag, work, context } = fixture();
  const runner = new ExecutionApiTaskRunner({ apiUrl: 'http://localhost', pollIntervalMs: 25 });
  const requests = [];
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    requests.push(url.pathname);
    return options.method === 'POST' ? json({})
      : json({ state: 'failed', resultPayload: failure() });
  });
  for (const call of [
    () => runner.runTaskCallbacks(work, 'failure', context),
    () => runner.runDagCallbacks(dag, work, 'failure', context),
    () => runner.runRetryPolicy(work, new Error('retry'), 1, 2, context),
    () => runner.renderMapIndex(work, context, {}),
  ]) {
    requests.length = 0;
    await assert.rejects(call(), { name: 'RangeError', message: 'worker failed' });
    assert.equal(requests.some((path) => path.endsWith('/cancel')), false);
  }
});

test('execution runner cancels a workload when polling is interrupted', async (t) => {
  const { work, context } = fixture();
  const runner = new ExecutionApiTaskRunner({ apiUrl: 'http://localhost', pollIntervalMs: 1000 });
  const controller = new AbortController();
  const reason = new Error('Run stopped');
  const requests = [];
  let timer;
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    requests.push(url.pathname);
    if (url.pathname.endsWith('/cancel')) return json({ state: 'cancelled' });
    if (options.method === 'POST') return json({});
    timer = setTimeout(() => controller.abort(reason), 10);
    return json({ state: 'running' });
  });
  try {
    await assert.rejects(runner.run(work, context, {}, controller.signal), (error) => error === reason);
    assert.equal(requests.filter((path) => path.endsWith('/cancel')).length, 1);
  } finally { clearTimeout(timer); }
});

test('execution runner cancels when a response arrives after the caller aborts', async (t) => {
  const { work, context } = fixture();
  const runner = new ExecutionApiTaskRunner({ apiUrl: 'http://localhost', pollIntervalMs: 25 });
  const payload = success(42);
  const digest = executionPayloadSha256(payload);
  let phase, controller, requests;
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    requests.push(url.pathname);
    if (url.pathname.endsWith('/cancel')) return json({ state: 'cancelled' });
    if (options.method === 'POST') {
      if (phase === 'submit') controller.abort(reason);
      return json({});
    }
    if (phase !== 'submit') controller.abort(reason);
    return phase === 'chunks'
      ? json({ state: 'succeeded', resultPayload: null, resultUploadId: 'upload',
        resultChunkCount: 1, resultPayloadSha256: digest })
      : json({ state: 'running' });
  });
  const reason = new Error('Run stopped');
  for (phase of ['submit', 'poll', 'chunks']) {
    controller = new AbortController();
    requests = [];
    await assert.rejects(runner.run(work, context, {}, controller.signal), (error) => error === reason);
    assert.equal(requests.filter((path) => path.endsWith('/cancel')).length, 1);
    assert.equal(requests.some((path) => path.includes('/result/chunks/')), false);
  }
});
