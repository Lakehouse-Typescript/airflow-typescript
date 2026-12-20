import assert from 'node:assert/strict';
import test from 'node:test';
import {
  evaluateExternalTaskStates, normalizeExternalTaskStateCriteria, normalizeExternalTaskStateQuery,
} from '../dist/external-task-states.js';

test('external state queries validate and deduplicate selectors', () => {
  const date = '2026-01-01T00:00:00.000Z';
  const query = { dagId: 'upstream', logicalDates: [date, date], taskIds: ['work', 'work'] };
  assert.deepEqual(normalizeExternalTaskStateQuery(query),
    { dagId: 'upstream', logicalDates: [date], taskIds: ['work'] });
  for (const value of [null, [], { ...query, dagId: '' }, { ...query, logicalDates: [] },
    { ...query, logicalDates: Array(501).fill(date) }, { ...query, logicalDates: ['invalid'] },
    { ...query, taskIds: 'work' }, { ...query, taskIds: Array(1001).fill('work') },
    { ...query, taskIds: [''] }, { ...query, taskGroupId: 'group' }]) {
    assert.throws(() => normalizeExternalTaskStateQuery(value), TypeError);
  }
  assert.deepEqual(normalizeExternalTaskStateCriteria({ allowedStates: [] }, true),
    { allowedStates: ['success'], failedStates: [], skippedStates: [], checkExistence: false });
  for (const value of [null, [], { allowedStates: ['bad'] }, { failedStates: ['success'] },
    { skippedStates: ['failed'], failedStates: ['failed'] }, { checkExistence: 1 }]) {
    assert.throws(() => normalizeExternalTaskStateCriteria(value, true), TypeError);
  }
  assert.throws(() => normalizeExternalTaskStateCriteria({ allowedStates: ['scheduled'] }, false), TypeError);
});

test('external state evaluation handles missing, removed, and mixed targets', () => {
  const date = '2026-01-01T00:00:00.000Z';
  const query = { dagId: 'upstream', logicalDates: [date], taskIds: ['work'] };
  const criteria = normalizeExternalTaskStateCriteria({
    failedStates: ['failed'], skippedStates: ['skipped'], checkExistence: true,
  }, true);
  const run = { runId: 'run', logicalDate: date, state: 'success', targetTaskIds: ['work'], tasks: [] };
  const snapshot = (runs, extra = {}) => ({ dagExists: true, missingTargets: [], runs, ...extra });
  const evaluate = (value, selection = query, rules = criteria) => evaluateExternalTaskStates(selection, rules, value);
  assert.equal(evaluate(snapshot([], { dagExists: false })), 'missing');
  assert.equal(evaluate(snapshot([], { missingTargets: ['work'] })), 'missing');
  assert.equal(evaluate(snapshot([], { dagExists: false }), query, { ...criteria, checkExistence: false }), 'waiting');
  assert.equal(evaluate(snapshot([{ ...run, logicalDate: 'other' }])), 'waiting');
  assert.equal(evaluate(snapshot([run])), 'waiting');
  assert.equal(evaluate(snapshot([{ ...run, tasks: [{ taskId: 'work', state: 'removed' }] }])), 'waiting');
  const tasks = (states) => states.map((state, mapIndex) => ({ taskId: 'work', mapIndex, state }));
  assert.equal(evaluate(snapshot([{ ...run, tasks: tasks(['success']) }])), 'success');
  assert.equal(evaluate(snapshot([{ ...run, tasks: tasks(['skipped', 'failed']) }])), 'failed');
  assert.equal(evaluate(snapshot([{ ...run, tasks: tasks(['skipped']) }])), 'skipped');
  assert.equal(evaluate(snapshot([{ ...run, state: 'success' }]), { dagId: 'upstream', logicalDates: [date] }),
    'success');
});
