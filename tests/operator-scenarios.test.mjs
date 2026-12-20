import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DAG, DeltaDataIntervalTimetable, latestOnlyOperator,
  LocalExecutor, parseYamlDags, task,
} from '../dist/index.js';
import { externalYamlSensors } from '../dist/external-task-yaml-sensor.js';
import { createTaskExtraLinkProviderMap, normalizeTaskExtraLinkNames } from '../dist/task-extra-links.js';

test('task links use run context and retain unavailable providers as empty links', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const providers = [
    { name: 'details', getLink: ({ dagRun, dagRunConf, taskInstance }) =>
      `https://example.test/${dagRun.runId}/${taskInstance.taskId}/${taskInstance.tryNumber}?region=${dagRunConf.region}` },
    { name: 'unavailable', getLink: () => null },
    { name: 'broken', getLink: () => { throw new Error('unavailable'); } },
    { name: 'invalid', getLink: () => 42 },
  ];
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false, taskExtraLinkProviders: providers });
  try {
    const work = task('work', () => 1, { extraLinks: [...providers.map((item) => item.name), 'missing'] });
    const dag = new DAG({ dagId: 'links', tasks: [work] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run', params: { region: 'eu' } });
    const request = (path) => api.app.inject({ method: 'GET', url: '/api/v2/dags/links/dagRuns/run/taskInstances/' + path,
      headers: { authorization: 'Bearer test' } });
    const response = await request('work/links?try_number=3');
    assert.equal(response.statusCode, 200, response.body);
    assert.deepEqual(response.json(), { extra_links: {
      details: 'https://example.test/run/work/3?region=eu', unavailable: null, broken: null, invalid: null, missing: null,
    }, total_entries: 5 });
    assert.equal((await request('missing/links')).statusCode, 404);
    assert.throws(() => normalizeTaskExtraLinkNames(['same', 'same']), /more than once/);
    assert.throws(() => normalizeTaskExtraLinkNames([' ']), /1 through 250/);
    assert.throws(() => normalizeTaskExtraLinkNames(null), /array/);
    for (const invalid of [null, [null], [{ name: '' }], [{ name: 'missing' }], [providers[0], providers[0]]]) {
      assert.throws(() => createTaskExtraLinkProviderMap(invalid));
    }
  } finally { await api.close(); await store.close(); }
});

test('latest-only routes manual and current runs while skipping old intervals', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const hour = 3_600_000;
  const boundary = Math.floor(Date.now() / hour) * hour;
  const latest = latestOnlyOperator('latest');
  const downstream = task('downstream', () => 'ran').dependsOn(latest);
  const dag = new DAG({ dagId: 'latest', schedule: new DeltaDataIntervalTimetable(hour), tasks: [latest, downstream] });
  const executor = new LocalExecutor({ metadataStore: store });
  const scheduled = (runId, end) => executor.run(dag, { runId, runType: 'scheduled',
    logicalDate: new Date(end - hour), runAfter: new Date(end),
    dataInterval: { start: new Date(end - hour), end: new Date(end) } });
  try {
    const old = await scheduled('old', boundary - 3 * hour);
    assert.equal(old.taskInstances.find((item) => item.taskId === 'downstream').state, 'skipped');
    const current = await scheduled('current', boundary);
    assert.equal(current.taskInstances.find((item) => item.taskId === 'downstream').state, 'success');
    const manual = await executor.run(dag, { runId: 'manual' });
    assert.equal(manual.taskInstances.find((item) => item.taskId === 'downstream').state, 'success');
    const noSchedule = latestOnlyOperator('latest');
    const noScheduleDag = new DAG({ dagId: 'no_schedule', tasks: [noSchedule, task('next', () => 1).dependsOn(noSchedule)] });
    assert.equal((await executor.run(noScheduleDag, { runId: 'run', runType: 'scheduled' })).dagRun.state, 'success');
  } finally { await store.close(); }
});

test('YAML external sensors accept signed durations and validate their settings', async () => {
  const schema = 'https://airflow.apache.org/schemas/dag/2026-10-30.json';
  const parse = (settings) => parseYamlDags('/tmp/sensors.yaml', JSON.stringify({ $schema: schema, dag_id: 'yaml_sensors',
    tasks: [{ id: 'wait', uses: 'ExternalTaskSensor', with: { external_dag_id: 'source', ...settings } }] }))[0];
  const store = createSqliteMetadataStore(':memory:');
  const date = new Date('2026-01-01T00:00:00Z');
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    await executor.run(new DAG({ dagId: 'source', tasks: [task('done', () => 1)] }), { runId: 'source', logicalDate: date });
    for (const [index, delta] of ['+1h', '-1h', 3600].entries()) {
      const dag = parse({ external_task_id: 'done', execution_delta: delta, deferrable: false,
        allowed_states: ['success'], check_existence: true, poke_interval: '1s', timeout: '10s' });
      const logicalDate = new Date(date.getTime() + (index === 1 ? -1 : 1) * 3_600_000);
      const result = await executor.run(dag, { runId: 'run_' + index, logicalDate });
      assert.equal(result.taskInstances[0].state, 'success', JSON.stringify(result.taskInstances[0].error));
    }
    const create = (settings) => externalYamlSensors.ExternalTaskSensor.create('wait', {}, settings);
    assert.throws(() => create({ unknown: true }), /Unsupported/);
    assert.throws(() => create({ execution_delta: {} }), /duration/);
    assert.throws(() => create({ execution_delta: 0.0001 }), /seconds/);
    assert.throws(() => create({ allowed_states: ['bad'] }), /valid/);
  } finally { await store.close(); }
});
