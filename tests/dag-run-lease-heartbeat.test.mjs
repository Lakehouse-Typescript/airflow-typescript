import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';
import { DagRunLeaseLostError, startLeaseHeartbeat } from '../dist/dag-run-lease.js';

test('lease heartbeats retry transient errors and stop when ownership is lost', { timeout: 10_000 }, async () => {
  const controller = new AbortController();
  const lease = { expiresAtMs: Date.now() + 4_000 };
  const errors = [];
  let renewals = 0;
  let lost = 0;
  const heartbeat = startLeaseHeartbeat(controller, lease, async () => {
    renewals++;
    if (renewals === 1) throw new Error('temporary failure');
    return renewals === 2;
  }, (error) => { errors.push(error.message); throw new Error('reporting failed'); }, 3_000, () => { lost++; });
  try {
    for (let attempt = 0; attempt < 60 && !controller.signal.aborted; attempt++) await delay(100);
    assert.equal(controller.signal.aborted, true);
    assert.ok(controller.signal.reason instanceof DagRunLeaseLostError);
    assert.equal(renewals, 3);
    assert.equal(lost, 1);
    assert.deepEqual(errors, ['temporary failure']);
    assert.ok(lease.expiresAtMs > Date.now());
  } finally { await heartbeat.stop(); }
});

test('lease heartbeats expire and wait for in-flight renewals when stopped', { timeout: 10_000 }, async () => {
  const expired = new AbortController();
  const first = startLeaseHeartbeat(expired, { expiresAtMs: Date.now() - 1 }, async () => true, () => {}, 500);
  await delay(20);
  assert.ok(expired.signal.reason instanceof DagRunLeaseLostError);
  await first.stop();

  let start, finish;
  const started = new Promise((resolve) => { start = resolve; });
  const pending = new Promise((resolve) => { finish = resolve; });
  const controller = new AbortController();
  const second = startLeaseHeartbeat(controller, { expiresAtMs: Date.now() + 2_000 }, async () => {
    start();
    return await pending;
  }, () => {}, 1_000);
  try {
    await Promise.all([started, delay(400)]);
    let stopped = false;
    const stopping = second.stop().then(() => { stopped = true; });
    await delay(10);
    assert.equal(stopped, false);
    finish(true);
    await stopping;
    assert.equal(controller.signal.aborted, false);
  } finally { finish(true); await second.stop(); }
});

test('lease deadlines follow extensions and expire after a failed renewal', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_000 });
  const controller = new AbortController();
  const lease = { expiresAtMs: 1_100 };
  const heartbeat = startLeaseHeartbeat(controller, lease, async () => true, assert.fail, 1_000);
  try {
    lease.expiresAtMs = 1_200;
    t.mock.timers.tick(100);
    assert.equal(controller.signal.aborted, false);
    t.mock.timers.tick(100);
    assert.ok(controller.signal.reason instanceof DagRunLeaseLostError);
  } finally { await heartbeat.stop(); }

  const next = new AbortController();
  const nextLease = { expiresAtMs: Date.now() + 1_000 };
  const errors = [];
  const retrying = startLeaseHeartbeat(next, nextLease, async () => {
    nextLease.expiresAtMs = Date.now() - 1;
    throw new Error('Renewal unavailable');
  }, (error) => errors.push(error.message), 1_000);
  try {
    t.mock.timers.tick(333);
    await nextTurn();
    assert.ok(next.signal.reason instanceof DagRunLeaseLostError);
    assert.deepEqual(errors, ['Renewal unavailable']);
  } finally { await retrying.stop(); }
});

test('a renewal received after its safe deadline cannot keep the lease alive', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_000 });
  const controller = new AbortController();
  let finish, started = false;
  const response = new Promise((resolve) => { finish = resolve; });
  const heartbeat = startLeaseHeartbeat(controller, { expiresAtMs: 2_000 }, async () => {
    started = true;
    return await response;
  }, assert.fail, 1_000);
  try {
    t.mock.timers.tick(333);
    await nextTurn();
    assert.equal(started, true);
    t.mock.timers.setTime(2_500);
    finish(true);
    await nextTurn();
    assert.ok(controller.signal.reason instanceof DagRunLeaseLostError);
  } finally {
    finish(true);
    await heartbeat.stop();
  }
});
