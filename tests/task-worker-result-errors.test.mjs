import assert from 'node:assert/strict';
import test from 'node:test';
import { runInNewContext } from 'node:vm';
import { PokeReturnValue, TaskFailedError, TaskInstanceLostError, TaskSkippedError, timeTrigger } from '../dist/index.js';
import {
  hydrateTaskWorkerError, hydrateTaskWorkerResult, serializeTaskWorkerError, serializeTaskWorkerResult,
} from '../dist/executor/task-runner.js';
import { getRemoteTaskErrorClassNames } from '../dist/retry-policy.js';
import { TaskDeferralSignal } from '../dist/triggers.js';

test('worker results preserve sensor responses and ordinary values', () => {
  const response = new PokeReturnValue(false, { pending: 2 });
  const restored = hydrateTaskWorkerResult(serializeTaskWorkerResult(response));
  assert.ok(restored instanceof PokeReturnValue);
  assert.equal(restored.isDone, false);
  assert.deepEqual(restored.xcomValue, { pending: 2 });
  const otherRealm = runInNewContext('new (class PokeReturnValue { constructor() { this.isDone = true; this.xcomValue = 3; } })()');
  assert.deepEqual(serializeTaskWorkerResult(otherRealm), { type: 'poke_return_value', isDone: true, xcomValue: 3 });
  assert.deepEqual(hydrateTaskWorkerResult(serializeTaskWorkerResult({ rows: 1 })), { rows: 1 });
});

test('worker errors restore task control signals and deferral timeouts', () => {
  for (const error of [
    new TaskSkippedError('nothing to do'),
    new TaskFailedError('upstream failed'),
    new TaskInstanceLostError('worker lost'),
    new TaskDeferralSignal(timeTrigger('2026-12-17T12:00:00Z')),
    new TaskDeferralSignal(timeTrigger('2026-12-17T12:00:00Z'), {
      timeoutMs: 5000, timeoutError: { name: 'SensorTimeout', message: 'too late' },
    }),
  ]) {
    const restored = hydrateTaskWorkerError(serializeTaskWorkerError(error));
    assert.ok(restored instanceof error.constructor);
    assert.equal(restored.message, error.message);
    assert.equal(restored.stack, error.stack);
    if (error instanceof TaskDeferralSignal) {
      assert.deepEqual(restored.specification, error.specification);
      assert.equal(restored.timeoutMs, error.timeoutMs);
      assert.deepEqual(restored.timeoutError, error.timeoutError);
    }
  }
});

test('worker errors retain retry class names and serializable properties', () => {
  class UpstreamError extends Error {}
  const error = new UpstreamError('offline');
  error.name = 'UpstreamError';
  error.details = { status: 503 };
  error.circular = error;
  const restored = hydrateTaskWorkerError(serializeTaskWorkerError(error));
  assert.equal(restored.name, 'UpstreamError');
  assert.deepEqual(restored.details, { status: 503 });
  assert.equal(restored.circular, undefined);
  assert.ok(getRemoteTaskErrorClassNames(restored).includes('UpstreamError'));
  assert.equal(hydrateTaskWorkerError(serializeTaskWorkerError('offline')).message, 'offline');
});
