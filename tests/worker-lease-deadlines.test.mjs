import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { TaskWorkerService } from '../dist/index.js';

const json = (body) => new Response(JSON.stringify(body), { status: 200 });
const empty = (status = 204) => new Response(null, { status });
const untilAborted = (signal) => new Promise((_resolve, reject) => {
  if (signal.aborted) reject(signal.reason);
  else signal.addEventListener('abort', () => reject(signal.reason), { once: true });
});

for (const kind of ['task', 'connection']) {
  for (const mode of ['stalled', 'rejected']) {
    test(`${kind} handles a ${mode} heartbeat`, { timeout: 8_000 }, async () => {
      const originalFetch = globalThis.fetch;
      const metrics = [];
      const requests = [];
      const results = [];
      let claimed = false;
      let reports = 0;
      globalThis.fetch = async (input, options) => {
        const path = new URL(input).pathname;
        requests.push(path);
        if (path.endsWith('/claim')) {
          const connectionClaim = path.endsWith('/connection-tests/claim');
          if (claimed || connectionClaim !== (kind === 'connection')) return empty();
          claimed = true;
          return kind === 'task'
            ? json({ workload: { workloadId: 'work', dagId: 'dag', taskId: 'task', payload: '',
              payloadUploadId: 'upload', payloadChunkCount: 1, payloadSha256: 'a'.repeat(64) },
            bundle: { bundleName: 'bundle' }, leaseToken: 'lease', leaseDurationMs: 900 })
            : json({ connectionTest: { requestId: 'request', connection: { connectionId: 'example', connType: 'example' } },
              leaseToken: 'lease', leaseDurationMs: 900 });
        }
        if (path.endsWith('/heartbeat')) {
          if (mode === 'stalled') return await untilAborted(options.signal);
          return empty(reports === 0 ? 503 : 409);
        }
        if (path.endsWith('/payload/chunks/0')) return await untilAborted(options.signal);
        if (path.endsWith('/result')) {
          results.push(JSON.parse(options.body));
          return empty();
        }
        throw new Error('Unexpected request ' + path);
      };
      const worker = new TaskWorkerService({
        apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 1,
        connectionTestProviders: [{ connectionTypes: ['example'],
          async testConnection(_connection, { signal }) {
            try { await untilAborted(signal); } catch { return 'Stopped'; }
          } }],
        metrics: { increment: (name) => metrics.push(name), gauge() {}, timing() {} },
        onError() { reports++; throw new Error('Reporting unavailable'); },
      });
      try {
        await worker.runOnce();
        const deadline = Date.now() + 5_000;
        const abandoned = kind === 'task' ? 'worker.workloads.abandoned' : 'worker.connection_tests.abandoned';
        const timedOut = 'worker.connection_tests.failed';
        while (!metrics.includes(abandoned) && !(kind === 'connection' && mode === 'stalled' && metrics.includes(timedOut)) &&
          Date.now() < deadline) await delay(10);
        if (kind === 'connection' && mode === 'stalled' && metrics.includes(timedOut)) {
          await worker.stop();
          assert.deepEqual(results, [{ status: false, message: 'Connection test timed out.' }]);
        } else {
          assert.ok(metrics.includes(abandoned), metrics.join(', '));
          assert.deepEqual(results, []);
        }
        assert.ok(requests.some((path) => path.endsWith('/heartbeat')));
        if (mode === 'stalled') assert.ok(reports <= 1);
        else assert.equal(reports, 2);
      } finally {
        await worker.stop();
        globalThis.fetch = originalFetch;
      }
    });
  }
}

for (const kind of ['task', 'connection']) {
  test(`${kind} verifies a lease when the claim response arrives late`, { timeout: 30_000 }, async () => {
    const originalFetch = globalThis.fetch;
    try {
      for (const outcome of ['renewed', 'rejected']) {
        const requests = [];
        const results = [];
        const metrics = [];
        let claimed = false, providerCalls = 0;
        globalThis.fetch = async (input, options) => {
          const path = new URL(input).pathname;
          if (path.endsWith('/claim')) {
            const connection = path.endsWith('/connection-tests/claim');
            if (claimed || connection !== (kind === 'connection')) return empty();
            claimed = true;
            await delay(1_200);
            return kind === 'task'
              ? json({ workload: { workloadId: 'work', dagId: 'dag', taskId: 'task', payload: '',
                payloadUploadId: null, payloadChunkCount: null, payloadSha256: null },
              bundle: { bundleName: 'bundle' }, leaseToken: 'first', leaseDurationMs: 1_000 })
              : json({ connectionTest: { requestId: 'request', connection: { connectionId: 'example', connType: 'example' } },
                leaseToken: 'first', leaseDurationMs: 1_000 });
          }
          requests.push([path, options.headers.authorization]);
          if (path.endsWith('/heartbeat')) return outcome === 'rejected' ? empty(409)
            : json({ leaseToken: 'second', leaseExpiresAt: new Date(Date.now() + 1_000).toISOString(), cancelRequested: false });
          if (path.endsWith('/result')) {
            results.push(JSON.parse(options.body));
            return empty();
          }
          throw new Error('Unexpected request ' + path);
        };
        const worker = new TaskWorkerService({ apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 1,
          connectionTestProviders: [{ connectionTypes: ['example'], testConnection() { providerCalls++; return 'Connected'; } }],
          metrics: { increment: (name) => metrics.push(name), gauge() {}, timing() {} }, onError() {} });
        try {
          await worker.runOnce();
          await worker.stop();
          assert.ok(requests[0][0].endsWith('/heartbeat'));
          assert.equal(requests[0][1], 'Bearer first');
          if (outcome === 'rejected') {
            assert.deepEqual(results, []);
            assert.ok(metrics.includes(kind === 'task' ? 'worker.workloads.abandoned' : 'worker.connection_tests.abandoned'));
          } else {
            assert.equal(requests.at(-1)[1], 'Bearer second');
            if (kind === 'task') assert.equal(results[0].state, 'failed');
            else assert.deepEqual(results, [{ status: false, message: 'Connection test timed out.' }]);
          }
          assert.equal(providerCalls, 0);
        } finally { await worker.stop(); }
      }
    } finally { globalThis.fetch = originalFetch; }
  });
}

for (const kind of ['task', 'connection']) {
  test(`${kind} abandons a lease when a renewal arrives after its safe deadline`, async () => {
    const originalFetch = globalThis.fetch;
    const originalNow = Object.getOwnPropertyDescriptor(performance, 'now');
    const now = performance.now.bind(performance);
    const metrics = [], results = [], requests = [];
    let elapsed = 0, claimed = false;
    Object.defineProperty(performance, 'now', { configurable: true, value: () => now() + elapsed });
    globalThis.fetch = async (input) => {
      const path = new URL(input).pathname;
      requests.push(path);
      if (path.endsWith('/claim')) {
        const connection = path.endsWith('/connection-tests/claim');
        if (claimed || connection !== (kind === 'connection')) return empty();
        claimed = true;
        elapsed += 2_000;
        return kind === 'task'
          ? json({ workload: { workloadId: 'work', dagId: 'dag', taskId: 'task', payload: '',
            payloadUploadId: null, payloadChunkCount: null, payloadSha256: null },
            bundle: { bundleName: 'bundle' }, leaseToken: 'first', leaseDurationMs: 1_000 })
          : json({ connectionTest: { requestId: 'request', connection: { connectionId: 'example', connType: 'example' } },
            leaseToken: 'first', leaseDurationMs: 1_000 });
      }
      if (path.endsWith('/heartbeat')) {
        elapsed += 2_000;
        return json({ leaseToken: 'second', leaseExpiresAt: new Date(Date.now() + 1_000).toISOString(), cancelRequested: false });
      }
      if (path.endsWith('/result')) { results.push(path); return empty(); }
      throw new Error('Unexpected request ' + path);
    };
    const worker = new TaskWorkerService({ apiUrl: 'http://localhost', executionApiToken: 'worker', maxConcurrency: 1,
      connectionTestProviders: [{ connectionTypes: ['example'], testConnection() { assert.fail('provider ran'); } }],
      metrics: { increment: (name) => metrics.push(name), gauge() {}, timing() {} }, onError() {} });
    try {
      await worker.runOnce();
      await worker.stop();
      assert.ok(requests.some((path) => path.endsWith('/heartbeat')));
      assert.deepEqual(results, []);
      assert.ok(metrics.includes(kind === 'task' ? 'worker.workloads.abandoned' : 'worker.connection_tests.abandoned'));
    } finally {
      await worker.stop();
      globalThis.fetch = originalFetch;
      if (originalNow) Object.defineProperty(performance, 'now', originalNow);
      else delete performance.now;
    }
  });
}
