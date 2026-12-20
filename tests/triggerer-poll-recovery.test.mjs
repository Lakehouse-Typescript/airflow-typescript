import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, TriggererService } from '../dist/index.js';

test('the triggerer resumes polling after a heartbeat failure', { timeout: 10_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const heartbeat = store.heartbeatComponent.bind(store);
  const errors = [], metrics = [];
  let calls = 0, recovered;
  const recovery = new Promise((resolve) => { recovered = resolve; });
  store.heartbeatComponent = async (...args) => {
    if (++calls === 1) throw new Error('Metadata temporarily unavailable');
    const result = await heartbeat(...args);
    recovered();
    return result;
  };
  const recorder = Object.fromEntries(['increment', 'decrement', 'gauge', 'timing', 'close']
    .map((method) => [method, (...args) => metrics.push([method, ...args])]));
  const triggerer = new TriggererService({ metadataStore: store, pollIntervalMs: 10,
    pollAsyncDeadlineCallbacks: false, metrics: recorder, onError: (error) => errors.push(error.message) });
  try {
    triggerer.start();
    await recovery;
    await triggerer.stop();
    assert.deepEqual(errors, ['Metadata temporarily unavailable']);
    assert.ok(calls >= 2);
    assert.equal(metrics.filter(([method, name]) => method === 'increment' && name === 'triggerer.loop_failures').length, 1);
    assert.ok(metrics.some(([method, name]) => method === 'increment' && name === 'triggerer_heartbeat'));
    assert.equal(triggerer.isRunning, false);
  } finally {
    await triggerer.stop();
    await store.close();
  }
});

test('team triggerers validate their team before polling', async () => {
  const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  const store = createSqliteMetadataStore(':memory:');
  const missing = new TriggererService({ metadataStore: store, teamName: 'missing' });
  let valid;
  try {
    await store.syncTeams(['data']);
    await assert.rejects(missing.initialize(), /Team "missing" does not exist/);
    await assert.rejects(missing.runOnce(), /Team "missing" does not exist/);
    valid = new TriggererService({ metadataStore: store, teamName: 'data', pollAsyncDeadlineCallbacks: false });
    await valid.initialize();
    await valid.runOnce();
  } finally {
    await missing.stop();
    await valid?.stop();
    await store.close();
    if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
  }
});
