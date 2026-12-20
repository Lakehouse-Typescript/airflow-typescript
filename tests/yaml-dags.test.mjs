import assert from 'node:assert/strict';
import { mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  createSqliteMetadataStore, LocalExecutor, parseYamlDags, registerYamlDagOperator,
  registerYamlDagTaskHandler, registerTimetable, Task,
} from '../dist/index.js';
import { compileYamlDagValue, staticYamlDagValue, yamlDagValueMarkers } from '../dist/yaml-dag-values.js';
import { yamlDagOptions, yamlTaskOptions } from '../dist/yaml-dag-options.js';
import { IntervalTimetable, timetableFactories } from './fixtures/custom-timetable.mjs';

test('YAML value markers reject malformed templates and XCom references', () => {
  const compile = (value, mode = 'operator') => compileYamlDagValue(value, '/tmp', new Set(), mode);
  assert.throws(() => compile({ $t: 1 }), /template must be a string/);
  assert.throws(() => compile({ $x: { task: 'work', extra: true } }), /only task and key/);
  assert.throws(() => compile({ $t: 'value' }, 'run'), /Templates are not supported/);
  assert.throws(() => staticYamlDagValue(compile({ $t: '{{ value }}' })), /runtime value/);
});

const schema = 'https://airflow.apache.org/schemas/dag/2026-10-30.json';
const document = (fields = {}) => ({ $schema: schema, dag_id: 'yaml_example', ...fields });
const parse = (fields, file = '/tmp/dag.yaml') => parseYamlDags(file, JSON.stringify(document(fields)));

test('YAML DAGs resolve templates, files, XComs and inherited task options', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-yaml-'));
  const store = createSqliteMetadataStore(':memory:');
  try {
    await writeFile(join(directory, 'message.txt'), 'hello');
    await writeFile(join(directory, 'template.txt'), 'day={{ ds }}');
    registerYamlDagTaskHandler('yaml_example', 'produce', (_, args) => args.payload);
    registerYamlDagTaskHandler('yaml_example', 'consume', (_, args) => args);
    registerYamlDagOperator('ExampleOperator', {
      templateFields: ['value', 'nested'], requiredFields: ['value'],
      create: (id, options) => new Task(id, (_, args) => args, options),
    });
    const dags = parse({
      start_date: '2024-01-01', timezone: 'UTC', description: 'YAML example', tags: ['finance'],
      default_args: { retries: 1, retry_delay: '2s', params: { base: 1 } },
      params: { region: 'eu' }, template_searchpath: ['templates'],
      schedule: { uses: 'CronTriggerTimetable', with: { cron: '0 0 * * *', run_immediately: false } },
      templates: { base: { retries: 2, with: { value: 'default' } }, child: { extends: 'base', with: { nested: [1] } } },
      tasks: [
        { id: 'produce', run: { payload: { $const: { '$literal': 'value' } } } },
        { id: 'consume', run: { payload: { $x: 'produce' }, source: { $file: 'message.txt' } } },
        { id: 'operator', uses: 'ExampleOperator', extends: 'child', with: {
          value: { $xcom: { task: 'produce' } },
          nested: [{ $template: { $file: 'template.txt' } }, { $t: '{{ params.region }}' }, { $f: 'message.txt' }],
        } },
        { id: 'shell', uses: 'BashOperator', with: { bash_command: { $t: "printf '%s' '{{ params.region }}'" } } },
        { id: 'end', uses: 'EmptyOperator', needs: ['consume', 'operator', 'shell'] },
      ],
    }, join(directory, 'dag.yaml'));
    assert.equal(dags.length, 1);
    const result = await new LocalExecutor({ metadataStore: store }).run(dags[0], {
      runId: 'run', logicalDate: new Date('2024-02-29T00:00:00Z'),
    });
    assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances));
    const byId = Object.fromEntries(result.taskInstances.map((item) => [item.taskId, item]));
    assert.deepEqual(byId.consume.result, { payload: { '$literal': 'value' }, source: 'hello' });
    assert.deepEqual(byId.operator.result, { value: { '$literal': 'value' }, nested: ['day=2024-02-29', 'eu', 'hello'] });
    assert.equal(byId.shell.result, 'eu');
    assert.equal(dags[0].tasks.find((item) => item.taskId === 'operator').retries, 2);
  } finally { await store.close(); await rm(directory, { recursive: true, force: true }); }
});

test('YAML operators distinguish missing XCom keys from optional outputs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  registerYamlDagTaskHandler('yaml_xcom_keys', 'single', () => 'value');
  registerYamlDagTaskHandler('yaml_xcom_keys', 'multiple', () => ({ available: 42 }));
  registerYamlDagOperator('ValueOperator', {
    templateFields: ['value'],
    create: (id, options) => new Task(id, (_, args) => args.value, options),
  });
  const [dag] = parseYamlDags('/tmp/dag.yaml', JSON.stringify({
    $schema: schema, dag_id: 'yaml_xcom_keys', tasks: [
      { id: 'single', run: {} },
      { id: 'multiple', run: {}, multiple_outputs: true },
      { id: 'present', uses: 'ValueOperator', with: { value: { $x: { task: 'multiple', key: 'available' } } } },
      { id: 'optional', uses: 'ValueOperator', with: { value: { $x: { task: 'multiple', key: 'missing' } } } },
      { id: 'missing', uses: 'ValueOperator', with: { value: { $x: { task: 'single', key: 'missing' } } } },
    ],
  }));
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instances = new Map(result.taskInstances.map((instance) => [instance.taskId, instance]));
    assert.equal(instances.get('present').result, 42);
    assert.equal(instances.get('optional').result, null);
    assert.equal(instances.get('missing').state, 'failed');
    assert.match(instances.get('missing').error.message, /XCom "missing" was not found for task "single"/);
  } finally { await store.close(); }
});

test('YAML schedules and task options cover supported forms', () => {
  const schedules = [
    null, '@daily', { uses: 'CronDataIntervalTimetable', with: { cron: '0 0 * * *' } },
    { uses: 'CronTriggerTimetable', with: { cron: '0 * * * *', interval: '1h', run_immediately: '5m' } },
    { uses: 'MultipleCronTriggerTimetable', with: { crons: ['0 0 * * *', '0 12 * * *'], interval: 'PT1H' } },
    { uses: 'CronPartitionTimetable', with: { cron: '0 0 * * *', run_offset: 1, key_format: '%Y-%m-%d' } },
    { uses: 'DeltaTriggerTimetable', with: { delta: 'P1D', interval: '1h' } },
    { uses: 'DeltaDataIntervalTimetable', with: { delta: '1d' } },
    { uses: 'EventsTimetable', with: { event_dates: ['2024-01-01T00:00:00Z'], description: 'events' } },
    ...['OnceTimetable', 'ContinuousTimetable', 'PartitionedAtRuntime'].map((uses) => ({ uses })),
  ];
  for (const schedule of schedules) {
    assert.doesNotThrow(() => yamlDagOptions({ schedule, timezone: 'UTC' }, '/tmp'));
  }
  assert.deepEqual(yamlTaskOptions({
    retries: 2, retry_delay: 'PT1.25S', max_retry_delay: null, execution_timeout: 3,
    retry_exponential_backoff: true, start_date: '2024-01-01', end_date: null, pool_slots: 2,
  }, 'UTC'), {
    retries: 2, retryDelayMs: 1250, maxRetryDelayMs: null, executionTimeoutMs: 3000,
    retryExponentialBackoff: 2, startDate: new Date('2024-01-01T00:00:00Z'), endDate: null, poolSlots: 2,
  });
  for (const schedule of [
    [], { uses: '' }, { uses: 'CronTriggerTimetable', with: [] },
    { uses: 'CronTriggerTimetable', with: { cron: 'x', extra: 1 } },
    { uses: 'MultipleCronTriggerTimetable', with: { crons: 'x' } },
    { uses: 'CronPartitionTimetable', with: { cron: 'x', run_offset: 'x' } },
    { uses: 'EventsTimetable', with: { event_dates: 'x' } },
  ]) assert.throws(() => yamlDagOptions({ schedule }, '/tmp'));
  assert.throws(() => yamlDagOptions({ default_args: { needs: [] } }, '/tmp'));
  assert.throws(() => yamlDagOptions({ unsupported_option: true }, '/tmp'), /Unsupported DAG argument/);
  assert.throws(() => yamlDagOptions({ template_searchpath: [1] }, '/tmp'));
  assert.throws(() => yamlTaskOptions({ retry_exponential_backoff: 'yes' }, 'UTC'));
  assert.throws(() => yamlTaskOptions({ unknown: 1 }, 'UTC'));
  assert.throws(() => yamlTaskOptions({ retries: { $x: 'a' } }, 'UTC'));
});

test('YAML schedules resolve registered timetables and DAG timeouts', () => {
  registerTimetable('example.interval.v1', timetableFactories['example.interval.v1']);
  const [dag] = parse({ schedule: { uses: 'example.interval.v1', with: { intervalMs: 60_000 } },
    dagrun_timeout: '5m', tasks: [{ id: 'work', uses: 'EmptyOperator' }] });
  assert.ok(dag.timetable instanceof IntervalTimetable);
  assert.equal(dag.toDefinition().dagRunTimeoutMs, 300_000);
  assert.equal(yamlDagOptions({ dagrun_timeout: null }, '/tmp').dagRunTimeoutMs, null);
  assert.throws(() => yamlDagOptions({ schedule: { uses: 'unregistered.timetable' } }, '/tmp'), /not registered/);
});

test('YAML parsing reports invalid documents, dependencies and markers', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-yaml-invalid-'));
  try {
    await writeFile(join(directory, 'outside.txt'), 'inside');
    await symlink('/etc/hosts', join(directory, 'outside-link'));
    const file = join(directory, 'dag.yaml');
    assert.deepEqual(parseYamlDags(file, '---\n---\n'), []);
    assert.throws(() => parseYamlDags(file, 'a: 1\na: 2'), /document 1/);
    assert.throws(() => parseYamlDags(file, 'a: &a [*a]'), /aliases/);
    assert.throws(() => parseYamlDags(file, '1: value'), /keys/);
    assert.throws(() => parseYamlDags(file, 'x: 999999999999999999999'), /safe integer/);
    assert.throws(() => parseYamlDags(file, JSON.stringify({ dag_id: 'x' })), /schema/);
    const cases = [
      [{ tasks: {} }, /tasks must/], [{ templates: [] }, /templates must/],
      [{ tasks: [1] }, /task must/],
      [{ tasks: [{ id: 'a' }, { id: 'a' }] }, /Duplicate task/],
      [{ tasks: [{ id: 'a', uses: 'EmptyOperator', run: {} }] }, /both uses and run/],
      [{ tasks: [{ id: 'a', with: [] }] }, /with must/],
      [{ tasks: [{ id: 'a', run: [] }] }, /inputs must/],
      [{ tasks: [{ id: 'a', run: {}, with: { x: 1 } }] }, /place its inputs/],
      [{ tasks: [{ id: 'a', needs: ['missing'] }] }, /unknown task/],
      [{ tasks: [{ id: 'a', needs: ['b'] }, { id: 'b', needs: ['a'] }] }, /Dependency cycle/],
      [{ tasks: [{ id: 'a', needs: 1 }] }, /needs must/],
      [{ tasks: [{ id: 'a', run: { params: 1 } }] }, /reserved run argument/],
      [{ tasks: [{ id: 'a', extends: 'missing' }] }, /Unknown template/],
      [{ templates: { a: { extends: 'a' } }, tasks: [{ id: 'a', extends: 'a' }] }, /Template cycle/],
      [{ tasks: [{ id: 'a', uses: 'Missing' }] }, /not registered/],
      [{ tasks: [{ id: 'a', uses: 'BashOperator' }] }, /Missing required/],
      [{ tasks: [{ id: 'a', run: { value: { $t: 'x' } } }] }, /Templates are not supported/],
      [{ tasks: [{ id: 'a', run: { value: { nested: { $x: 'b' } } } }] }, /top-level XCom/],
      [{ tasks: [{ id: 'a', run: { value: { $file: 'outside-link' } } }] }, /within the YAML/],
      [{ tasks: [{ id: 'a', run: { value: { $x: 'a', extra: 1 } } }] }, /only key/],
    ];
    for (const [fields, pattern] of cases) assert.throws(() => parse(fields, file), pattern);
    const repeated = JSON.stringify(document()) + '\n---\n' + JSON.stringify(document());
    assert.throws(() => parseYamlDags(file, repeated), /Duplicate DAG ID/);
    assert.throws(() => registerYamlDagOperator('EmptyOperator', { templateFields: [], create() {} }), /already registered/);
    assert.throws(() => registerYamlDagTaskHandler('', 'x', () => 1), TypeError);
    assert.throws(() => compileYamlDagValue({ $x: { task: '', key: 'x' } }, directory, new Set(), 'operator'), /XCom/);
    assert.throws(() => compileYamlDagValue({ $f: '/etc/hosts' }, directory, new Set(), 'operator'), /relative/);
    assert.throws(() => compileYamlDagValue({ $unknown: 1 }, directory, new Set(), 'operator'), /Unknown/);
    const value = compileYamlDagValue({ a: [1, { $const: 'literal' }] }, directory, new Set(), 'operator');
    assert.deepEqual(staticYamlDagValue(value), { a: [1, 'literal'] });
    assert.deepEqual(yamlDagValueMarkers(value), { marked: false, rendered: false });
  } finally { await rm(directory, { recursive: true, force: true }); }
});
