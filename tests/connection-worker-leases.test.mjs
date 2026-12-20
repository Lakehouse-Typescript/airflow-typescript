import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, TaskWorkerService } from '../dist/index.js';

async function until(check, timeout = 15_000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    const result = await check();
    if (result) return result;
    await delay(20);
  }
  throw new Error('Timed out waiting for the connection test.');
}

test('connection workers renew leases, requeue on shutdown, and report timeouts', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker',
    taskWorkloadLeaseDurationMs: 3000, logger: false });
  const renew = store.renewConnectionTestLease;
  let renewals = 0;
  store.renewConnectionTestLease = async function (...args) {
    const result = await renew.apply(this, args);
    if (result) renewals++;
    return result;
  };
  const entered = new Set();
  let finish;
  const gate = new Promise((resolve) => { finish = resolve; });
  const provider = { connectionTypes: ['example'], async testConnection(connection, { signal }) {
    entered.add(connection.id);
    if (connection.id === 'renew') { await gate; return 'Connected'; }
    await new Promise((resolve, reject) => {
      if (signal.aborted) reject(signal.reason);
      else signal.addEventListener('abort', () => reject(signal.reason), { once: true });
    });
    return 'Connected';
  } };
  const hashes = Object.fromEntries(['renew', 'requeue', 'timeout'].map((id) => [id, randomBytes(32).toString('hex')]));
  const enqueue = (id) => store.enqueueConnectionTestRequest({ connectionId: id, connType: 'example' }, hashes[id], false);
  const state = async (id) => (await store.getConnectionTestRequest(hashes[id]))?.state;
  let worker, replacement;
  try {
    const apiUrl = await api.app.listen({ host: '127.0.0.1', port: 0 });
    const options = { apiUrl, executionApiToken: 'worker', pollIntervalMs: 25, shutdownGracePeriodMs: 0 };
    worker = new TaskWorkerService({ ...options, connectionTestProviders: [provider] });
    worker.start();
    await enqueue('renew');
    await until(() => entered.has('renew') && renewals > 0);
    finish();
    await until(async () => await state('renew') === 'success');
    await enqueue('requeue');
    await until(() => entered.has('requeue'));
    await worker.stop();
    assert.equal(await state('requeue'), 'queued');
    replacement = new TaskWorkerService({ ...options, connectionTestProviders: [{
      connectionTypes: ['example'], testConnection: () => 'Recovered',
    }] });
    replacement.start();
    await until(async () => await state('requeue') === 'success');
    await replacement.stop();
    worker.start();
    await enqueue('timeout');
    await until(async () => await state('timeout') === 'failed');
    assert.match((await store.getConnectionTestRequest(hashes.timeout)).resultMessage, /timed out/);
  } finally {
    finish();
    await worker?.stop();
    await replacement?.stop();
    store.renewConnectionTestLease = renew;
    await api.close();
    await store.close();
  }
});
