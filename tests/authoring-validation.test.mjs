import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, PokeReturnValue, sensor, shortCircuit, task, taskGroup } from '../dist/index.js';
import { Task } from '../dist/task.js';

test('DAG configuration validates metadata, limits and template extensions', () => {
  const make = (options) => new DAG({ dagId: 'validation', tasks: [task('work', () => 1)], ...options });
  for (const [options, message] of [
    [{ description: 7 }, /description/], [{ docMd: {} }, /docMd/],
    [{ dagDisplayName: ' ' }, /dagDisplayName/], [{ teamName: '' }, /teamName/],
    [{ owner: [7] }, /owner/], [{ owner: 'x'.repeat(501) }, /owner/],
    [{ ownerLinks: [] }, /ownerLinks/], [{ ownerLinks: { '': 'url' } }, /ownerLinks/],
    [{ tags: ['x'.repeat(101)] }, /tags/], [{ tags: [3] }, /tags/],
    [{ dagRunTimeoutMs: -1 }, /dagRunTimeoutMs/], [{ isPausedUponCreation: 1 }, /isPausedUponCreation/],
    [{ renderTemplateAsNativeObj: 1 }, /renderTemplateAsNativeObj/],
    [{ templateSearchPath: [''] }, /templateSearchPath/], [{ defaultArgs: [] }, /defaultArgs/],
    [{ userDefinedMacros: [] }, /userDefinedMacros/], [{ userDefinedMacros: new Date() }, /plain object/],
    [{ userDefinedFilters: { invalid: 3 } }, /userDefinedFilters/],
    [{ batchAssetEvents: true }, /batchAssetEvents/], [{ disableBundleVersioning: 'yes' }, /disableBundleVersioning/],
    [{ rerunWithLatestVersion: 1 }, /rerunWithLatestVersion/], [{ allowedRunTypes: ['bad'] }, /allowedRunTypes/],
    [{ timezone: '' }, /timezone/], [{ timezone: 'Not\/AZone' }, /timezone/],
    [{ startDate: 'today' }, /startDate/], [{ startDate: new Date(2), endDate: new Date(1) }, /startDate/],
    [{ catchup: 'yes' }, /catchup/], [{ failFast: 1 }, /failFast/],
    [{ maxActiveRuns: 0 }, /maxActiveRuns/], [{ maxActiveTasks: 0 }, /maxActiveTasks/],
    [{ maxConsecutiveFailedDagRuns: -1 }, /maxConsecutiveFailedDagRuns/],
  ]) assert.throws(() => make(options), message, JSON.stringify(options));
  const dag = make({ owner: [' User03, User06 ', 'User03'], tags: 'daily', ownerLinks: { User03: 'https://example.test' },
    templateSearchPath: './templates', userDefinedMacros: { answer: 42 }, userDefinedFilters: { upper: String },
    allowedRunTypes: ['manual', 'manual'] });
  assert.deepEqual(dag.owners, ['User03', 'User06']);
  assert.deepEqual(dag.tags, ['daily']);
  assert.deepEqual(dag.allowedRunTypes, ['manual']);
  assert.deepEqual(dag.templateSearchPath, ['./templates']);
});

test('task configuration validates limits and runtime options', () => {
  for (const [options, message] of [
    [{ taskDisplayName: '' }, /taskDisplayName/], [{ operatorName: ' ' }, /operatorName/],
    [{ owner: '' }, /owner/], [{ retries: -1 }, /retries/], [{ retryDelayMs: -1 }, /retryDelayMs/],
    [{ retryExponentialBackoff: Infinity }, /retryExponentialBackoff/], [{ maxRetryDelayMs: -1 }, /maxRetryDelayMs/],
    [{ retryPolicy: {} }, /retryPolicy/], [{ executionTimeoutMs: -1 }, /executionTimeoutMs/],
    [{ dependsOnPast: 1 }, /dependsOnPast/], [{ waitForDownstream: 1 }, /waitForDownstream/],
    [{ ignoreFirstDependsOnPast: 1 }, /ignoreFirstDependsOnPast/], [{ onFailureFailDagRun: 1 }, /onFailureFailDagRun/],
    [{ doXcomPush: 1 }, /doXcomPush/], [{ multipleOutputs: 1 }, /multipleOutputs/],
    [{ setup: true, teardown: true }, /teardown/], [{ returnsDagResult: 1 }, /booleans/],
    [{ executor: '' }, /executor/], [{ queue: '' }, /queue/], [{ pool: '' }, /pool/],
    [{ poolSlots: 0 }, /poolSlots/], [{ maxActiveTisPerDag: 0 }, /maxActiveTisPerDag/],
    [{ maxActiveTisPerDagRun: 0 }, /maxActiveTisPerDagRun/], [{ priorityWeight: 2 ** 31 }, /priorityWeight/],
    [{ weightRule: 'bad' }, /weight rule/], [{ triggerRule: 'bad' }, /trigger rule/],
    [{ inlets: [{}] }, /inlets/], [{ outlets: {} }, /outlets/],
    [{ templateFields: 'value' }, /templateFields/], [{ templateFields: ['value', 'value'] }, /repeat/],
    [{ mapIndexTemplate: 1 }, /mapIndexTemplate/], [{ onExecuteCallback: 1 }, /onExecuteCallback/],
  ]) assert.throws(() => task('work', () => 1, options), message, JSON.stringify(options));
  assert.throws(() => new Task('work', null), /callable/);
  assert.throws(() => new PokeReturnValue(1), /isDone/);
  assert.throws(() => shortCircuit('check', () => true, { ignoreDownstreamTriggerRules: 1 }), /boolean/);
  for (const [options, message] of [
    [{ pokeIntervalMs: 0 }, /pokeIntervalMs/], [{ timeoutMs: -1 }, /timeoutMs/],
    [{ mode: 'bad' }, /mode/], [{ maxWaitMs: 0 }, /maxWaitMs/],
    [{ softFail: true, neverFail: true }, /mutually exclusive/],
  ]) assert.throws(() => sensor('check', () => true, options), message, JSON.stringify(options));
});

test('mapping and teardown reject conflicting definitions', () => {
  const source = task('source', () => [1]);
  const mapped = task('mapped', () => 1).expand({ value: [1] });
  assert.throws(() => mapped.partial({ value: 2 }), /mapped arguments/);
  assert.throws(() => mapped.expand({ other: [1] }), /mapped arguments/);
  assert.throws(() => task('partial', () => 1).partial({ value: 1 }).partial({ value: 2 }), /already partial/);
  assert.throws(() => task('both', () => 1).partial({ value: 1 }).expand({ value: [2] }), /partial and mapped/);
  assert.throws(() => task('invalid', () => 1).expand({}), /at least one/);
  assert.throws(() => task('invalid', () => 1).expand({ value: 3 }), /array, object/);
  assert.throws(() => task('invalid', () => 1).expand({ taskId: [1] }), /reserved/);
  assert.throws(() => task('invalid', () => 1).expandKwargs([3]), /plain object/);
  assert.throws(() => task('both', () => 1).partial({ value: 1 }).expandKwargs([{ value: 2 }]), /partial and mapped/);
  assert.throws(() => task('invalid', () => 1).expandKwargs({}), /requires an array/);
  assert.throws(() => task('always', () => 1, { triggerRule: 'always' }).expandKwargs(source.output), /always/);
  const setup = task('setup', () => 1).asSetup();
  assert.throws(() => setup.asTeardown(), /both/);
  const teardown = task('cleanup', () => 1);
  assert.throws(() => teardown.asTeardown({ setups: [] }), /at least one/);
  assert.throws(() => teardown.asTeardown({ setups: [1] }), /Task instances/);
  assert.throws(() => teardown.asTeardown({ setups: [teardown] }), /own setup/);
  teardown.asTeardown({ setups: setup, onFailureFailDagRun: true });
  assert.throws(() => teardown.asSetup(), /both/);
  assert.deepEqual(teardown.teardownSetupTasks, [setup]);
  const group = taskGroup('group', () => task('child', () => 1));
  assert.throws(() => group.tasks[0].dependsOn(group), /contains it/);
  assert.throws(() => task('invalid', () => 1).dependsOn(3), /dependencies/);
  assert.throws(() => task('cycle', () => 1).dependsOn(source).dependsOn(source).dependsOn(null), /dependencies/);
});
