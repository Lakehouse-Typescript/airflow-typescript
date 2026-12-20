import assert from 'node:assert/strict';
import test from 'node:test';
import '../dist/triggerer-service.js';
import {
  AssetTriggerEvent, cloneJsonValue, defaultTriggerRegistry, eventTrigger, normalizeTriggerSpecification,
  registerEventTrigger, TaskDeferralSignal, timeTrigger, TriggerRegistry,
} from '../dist/triggers.js';

test('trigger factories validate registrations, specifications and JSON values', async () => {
  const registry = new TriggerRegistry();
  const spec = { type: 'example', args: {} };
  const event = eventTrigger('example');
  assert.throws(() => registry.register('bad name', () => ({})), /Trigger type/);
  assert.throws(() => registry.register('example', null), /factory/);
  assert.throws(() => registry.registerEvent('example', null), /factory/);
  assert.throws(() => registry.create(spec), /not registered/);
  assert.throws(() => registry.createEvent(event), /not registered/);
  registry.register('example', () => ({})).registerEvent('example', () => null);
  assert.throws(() => registry.create(spec), /run method/);
  assert.throws(() => registry.createEvent(event), /run method/);
  registerEventTrigger('example.valid', () => ({ async *run() { yield { ready: true }; } }));
  assert.deepEqual(await Array.fromAsync(defaultTriggerRegistry.createEvent(eventTrigger('example.valid')).run(
    new AbortController().signal)), [{ ready: true }]);
  assert.throws(() => normalizeTriggerSpecification(null), /specification/);
  assert.throws(() => normalizeTriggerSpecification({ type: 'example', args: [] }), /JSON object/);
  assert.throws(() => normalizeTriggerSpecification({ type: 'example', args: new Date() }), /plain JSON object/);
  assert.throws(() => registry.createEvent(spec), /event-driven/);
  assert.throws(() => timeTrigger('invalid'), /valid/);
  assert.throws(() => defaultTriggerRegistry.create({ type: 'time', args: { fireAt: 'invalid' } }), /valid ISO/);
  const cycle = {}; cycle.self = cycle;
  for (const [value, message] of [[cycle, /cycle/], [NaN, /finite/], [undefined, /serializable/],
    [{ nested: new Date() }, /plain JSON/]]) assert.throws(() => cloneJsonValue(value, 'value'), message);
  const payload = { entries: [1] };
  const asset = new AssetTriggerEvent(payload, { partitionKey: 'day_1' });
  payload.entries.push(2);
  assert.deepEqual(asset.payload, { entries: [1] });
  assert.equal(asset.partitionKey, 'day_1');
  assert.ok(Object.isFrozen(asset));
  assert.throws(() => new TaskDeferralSignal(timeTrigger(new Date()), { timeoutMs: 0 }), /timeoutMs/);
  assert.throws(() => new TaskDeferralSignal(timeTrigger(new Date()), { timeoutError: { name: 'Error', message: 'timeout' } }),
    /timeout error/);
  assert.deepEqual(new TaskDeferralSignal(timeTrigger(new Date()), {
    timeoutMs: 10, timeoutError: { name: 'Timeout', message: 'Wait' },
  }).timeoutError, { name: 'Timeout', message: 'Wait', stack: null });
});

test('human input triggers return defaults and cancel waiting requests', async () => {
  const create = (requestIndex, request) => defaultTriggerRegistry.create({
    type: 'airflow_typescript.hitl_wait', args: { requestIndex, request },
  });
  const signal = new AbortController().signal;
  await assert.rejects(create(0, {}).run(signal), /positive integer/);
  assert.deepEqual(await create(1, { responseTimeoutMs: 1, defaults: ['approve'] }).run(signal), {
    kind: 'hitl_timeout', requestIndex: 1, response: { chosenOptions: ['approve'], paramsInput: {},
      respondedAt: null, respondedByUser: null, timedOut: true },
  });
  assert.deepEqual(await create(2, { responseTimeoutMs: 1 }).run(signal), {
    kind: 'hitl_timeout', requestIndex: 2, error: 'HITL response timed out.',
  });
  const controller = new AbortController();
  const waiting = create(3, {}).run(controller.signal);
  controller.abort();
  await assert.rejects(waiting, { name: 'AbortError', message: /cancelled/ });
  await assert.rejects(create(4, {}).run(controller.signal), { name: 'AbortError', message: /cancelled/ });
});
