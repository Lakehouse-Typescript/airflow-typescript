import assert from 'node:assert/strict';
import test from 'node:test';
import {
  cloneJsonRecord, findHITLReservedSerializationKey, isHITLResponse, isHITLResumeEvent,
  normalizeHITLRequest, validateHITLParamsInput,
} from '../dist/hitl.js';

const request = { subject: 'Review', options: ['approve', 'reject'] };

test('human input requests validate each field and retain independent snapshots', () => {
  for (const [input, error] of [
    [null, /object/], [[], /object/], [{ ...request, subject: ' ' }, /subject/],
    [{ ...request, options: [] }, /options/], [{ ...request, options: [' '] }, /options/],
    [{ ...request, options: ['a', 'a'] }, /unique/], [{ ...request, body: 4 }, /body/],
    [{ ...request, defaults: ['unknown'] }, /defaults/], [{ ...request, multiple: 'yes' }, /multiple/],
    [{ ...request, responseTimeoutMs: 0 }, /responseTimeoutMs/],
    [{ ...request, responseTimeoutMs: 1.5 }, /responseTimeoutMs/],
    [{ ...request, params: [] }, /plain JSON object/],
    [{ ...request, assignedUsers: [{ id: 'u', name: '' }] }, /assignedUsers/],
  ]) assert.throws(() => normalizeHITLRequest(input), error);

  const input = { ...request, options: [...request.options], body: null, defaults: ['reject'],
    multiple: true, params: { detail: { items: [1] } }, assignedUsers: [{ id: 'u', name: 'User' }],
    responseTimeoutMs: 100 };
  const normalized = normalizeHITLRequest(input);
  input.options.push('later');
  input.defaults[0] = 'approve';
  input.params.detail.items.push(2);
  input.assignedUsers[0].name = 'Changed';
  assert.deepEqual(normalized, { ...request, body: null, defaults: ['reject'], multiple: true,
    params: { detail: { items: [1] } }, assignedUsers: [{ id: 'u', name: 'User' }], responseTimeoutMs: 100 });
  for (const value of [normalized, normalized.options, normalized.defaults, normalized.params,
    normalized.assignedUsers, normalized.assignedUsers[0]]) assert.ok(Object.isFrozen(value));
  assert.deepEqual(normalizeHITLRequest(request), { ...request, multiple: false,
    params: {}, assignedUsers: [], responseTimeoutMs: null });
  assert.equal(normalizeHITLRequest({ ...request, defaults: null }).defaults, null);
});

test('human input response contracts validate schemas and locate nested reserved keys', () => {
  const response = { chosenOptions: ['approve'], paramsInput: {}, respondedAt: null, respondedByUser: null, timedOut: true };
  assert.equal(isHITLResponse(response), true);
  for (const invalid of [null, [], { ...response, chosenOptions: null }, { ...response, paramsInput: [] },
    { ...response, respondedAt: 1 }, { ...response, respondedByUser: 1 }, { ...response, timedOut: 1 }]) {
    assert.equal(isHITLResponse(invalid), false);
  }
  assert.equal(isHITLResumeEvent({ kind: 'hitl_resume', responses: [] }), true);
  assert.equal(isHITLResumeEvent({ kind: 'hitl_resume', responses: null }), false);
  assert.equal(isHITLResumeEvent(new Date()), false);
  assert.throws(() => cloneJsonRecord(new Date(), 'params'), /plain JSON object/);
  assert.throws(() => cloneJsonRecord({ toJSON: () => 42 }, 'params'), /plain JSON object/);
  assert.equal(findHITLReservedSerializationKey({ items: [{ safe: 1 }, { __type: 'x' }] }),
    'params_input.items[1].__type');
  assert.equal(findHITLReservedSerializationKey({ items: [null, 1, { safe: true }] }), null);

  const params = { count: { value: 1, schema: { type: 'integer', minimum: 1 } }, note: '' };
  validateHITLParamsInput(params, { count: 2, note: 'ready' });
  validateHITLParamsInput(params, {});
  assert.throws(() => validateHITLParamsInput(params, { count: 1 }), /does not match/);
  assert.throws(() => validateHITLParamsInput(params, { count: 0, note: '' }), /count.*invalid/);
});
