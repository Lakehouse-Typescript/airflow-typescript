import assert from 'node:assert/strict';
import test from 'node:test';
import { hydrateTaskWorkerError, serializeTaskWorkerError } from '../dist/executor/task-runner.js';

test('worker errors retain built-in types for custom retry policies', () => {
  for (const ErrorType of [Error, EvalError, RangeError, ReferenceError, SyntaxError, TypeError, URIError]) {
    const original = new ErrorType('unavailable');
    const restored = hydrateTaskWorkerError(serializeTaskWorkerError(original));
    assert.ok(restored instanceof ErrorType, ErrorType.name);
    assert.equal(restored.name, original.name);
    assert.equal(restored.message, original.message);
    assert.equal(restored.stack, original.stack);
  }

  class CapacityError extends RangeError {}
  const custom = new CapacityError('full');
  custom.name = 'CapacityError';
  const restored = hydrateTaskWorkerError(serializeTaskWorkerError(custom));
  assert.ok(restored instanceof RangeError);
  assert.equal(restored.name, 'CapacityError');

  const renamed = new Error('renamed');
  renamed.name = 'RangeError';
  assert.equal(hydrateTaskWorkerError(serializeTaskWorkerError(renamed)) instanceof RangeError, false);
});
