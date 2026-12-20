import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DagDirectorySource, TaskWorkerService } from '../dist/index.js';
import { decodeExecutionPayload, encodeExecutionPayload } from '../dist/executor/execution-api.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('workers report workloads whose DAG or task is absent from the pinned bundle', { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-identity-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const originalFetch = globalThis.fetch;
  let worker;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const dag = new DAG({ dagId: 'present', tasks: [task('present_task', () => 1)] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleName: 'fixture', bundleCacheDir: cache }).load();
    assert.deepEqual(snapshot.importErrors, []);
    const claims = [
      { workloadId: 'missing_dag', dagId: 'missing', taskId: 'present_task' },
      { workloadId: 'missing_task', dagId: 'present', taskId: 'missing' },
    ];
    const results = new Map();
    let next = 0;
    globalThis.fetch = async (input, options) => {
      const path = new URL(input).pathname;
      if (path.endsWith('/workloads/claim')) {
        const workload = claims[next++];
        return workload === undefined ? new Response(null, { status: 204 }) : Response.json({
          workload: { ...workload, payload: encodeExecutionPayload({ kind: 'task', context: {}, arguments_: {} }),
            payloadUploadId: null, payloadChunkCount: null, payloadSha256: null },
          bundle: snapshot.bundle, leaseToken: 'lease', leaseDurationMs: 60_000,
        });
      }
      if (path.endsWith('/result')) {
        const id = path.split('/').at(-2);
        results.set(id, JSON.parse(options.body));
        return new Response(null, { status: 204 });
      }
      if (path.endsWith('/connection-tests/claim')) return new Response(null, { status: 204 });
      throw new Error('Unexpected request ' + path);
    };
    worker = new TaskWorkerService({ apiUrl: 'http://localhost', executionApiToken: 'worker',
      bundleRoot: root, bundleCacheDir: cache, maxConcurrency: 2 });
    await worker.runOnce();
    await worker.stop();
    assert.equal(results.size, 2);
    for (const [id, expected] of [['missing_dag', /DAG "missing" is missing from its pinned bundle/],
      ['missing_task', /Task "missing" is missing from DAG "present"/]]) {
      const result = results.get(id);
      assert.equal(result.state, 'failed');
      const reply = decodeExecutionPayload(result.result_payload);
      assert.equal(reply.ok, false);
      assert.match(reply.error.message, expected);
    }
  } finally {
    await worker?.stop();
    globalThis.fetch = originalFetch;
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('workers reject invalid task and connection claim durations', async () => {
  const originalFetch = globalThis.fetch;
  try {
    for (const kind of ['task', 'connection']) {
      globalThis.fetch = async (input) => {
        const path = new URL(input).pathname;
        if (kind === 'connection' && path.endsWith('/workloads/claim')) return new Response(null, { status: 204 });
        return Response.json({ leaseDurationMs: 0 });
      };
      const worker = new TaskWorkerService({ apiUrl: 'http://localhost', executionApiToken: 'worker' });
      try {
        await assert.rejects(worker.runOnce(), /invalid lease duration/);
      } finally {
        await worker.stop();
      }
    }
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('workers retain recently used bundle sources and evict the oldest source', async () => {
  const originalFetch = globalThis.fetch;
  const originalLoadVersion = DagDirectorySource.prototype.loadVersion;
  const sources = new Map();
  const bundleNames = [
    ...Array.from({ length: 16 }, (_, index) => `bundle_${index}`),
    'bundle_0', 'bundle_16', 'bundle_1', 'bundle_3',
  ];
  const results = new Map();
  let next = 0;
  let finish;
  let worker;
  try {
    DagDirectorySource.prototype.loadVersion = async function (bundle) {
      const history = sources.get(bundle.bundleName) ?? [];
      history.push(this);
      sources.set(bundle.bundleName, history);
      return { dags: [] };
    };
    globalThis.fetch = async (input, options) => {
      const path = new URL(input).pathname;
      if (path.endsWith('/workloads/claim')) {
        const bundleName = bundleNames[next];
        if (bundleName === undefined) return new Response(null, { status: 204 });
        const workloadId = `workload_${next++}`;
        return Response.json({
          workload: { workloadId, dagId: 'missing', taskId: 'task',
            payload: encodeExecutionPayload({ kind: 'task', context: {}, arguments_: {} }),
            payloadUploadId: null, payloadChunkCount: null, payloadSha256: null },
          bundle: { bundleName, bundleVersion: 'version', archive: '' },
          leaseToken: 'lease', leaseDurationMs: 60_000,
        });
      }
      if (path.endsWith('/result')) {
        results.set(path.split('/').at(-2), JSON.parse(options.body));
        finish();
        return new Response(null, { status: 204 });
      }
      if (path.endsWith('/connection-tests/claim')) return new Response(null, { status: 204 });
      throw new Error('Unexpected request ' + path);
    };
    worker = new TaskWorkerService({ apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 1 });
    for (const _ of bundleNames) {
      const completed = new Promise((resolve) => { finish = resolve; });
      await worker.runOnce();
      await completed;
      await new Promise((resolve) => setImmediate(resolve));
    }
    assert.equal(results.size, bundleNames.length);
    assert.equal(sources.get('bundle_0')[0], sources.get('bundle_0')[1]);
    assert.notEqual(sources.get('bundle_1')[0], sources.get('bundle_1')[1]);
    assert.equal(sources.get('bundle_3')[0], sources.get('bundle_3')[1]);
  } finally {
    await worker?.stop();
    DagDirectorySource.prototype.loadVersion = originalLoadVersion;
    globalThis.fetch = originalFetch;
  }
});
