import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DAG, Param, planBackfillRuns, task,
} from '../dist/index.js';
import { generateTimetableRunId } from '../dist/timetable/run-id.js';

const date = (day) => new Date(Date.UTC(2026, 0, day));

test('backfill creation reports empty windows and conflicting runs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (dagId, from, to, status) => {
    const response = await api.app.inject({
      method: 'POST', url: '/api/v2/backfills', headers: { authorization: 'Bearer test' },
      payload: { dag_id: dagId, from_date: (from instanceof Date ? from : date(from)).toISOString(),
        to_date: (to instanceof Date ? to : date(to)).toISOString() },
    });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    const dag = new DAG({ dagId: 'backfill_conflict', schedule: '@daily', startDate: date(3),
      tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    assert.match((await request(dag.dagId, new Date(+date(1) + 3_600_000), new Date(+date(1) + 7_200_000), 422)).detail, /No runs/);

    const [planned] = planBackfillRuns(dag.toDefinition(), date(3), date(3), false, date(20));
    const runId = generateTimetableRunId(dag.timetable, 'backfill', planned);
    const queuedAt = date(10);
    await store.createDagRun({
      dagId: dag.dagId, runId, runType: 'backfill', state: 'failed', queuedAt,
      logicalDate: date(9), partitionKey: null, partitionDate: null, dataIntervalStart: null,
      dataIntervalEnd: null, runAfter: queuedAt, startDate: null, endDate: queuedAt,
    }, { type: 'dag_run_state', dagId: dag.dagId, runId, state: 'failed', timestamp: queuedAt }, {});
    assert.match((await request(dag.dagId, 3, 3, 409)).detail, /already exists/);
    assert.equal((await store.listBackfills(dag.dagId)).totalEntries, 0);

    const created = await request(dag.dagId, 4, 4, 200);
    assert.equal((await store.getBackfillRecord(created.id)).state, 'active');
    assert.match((await request(dag.dagId, 5, 5, 409)).detail, /Another backfill is already active/);
  } finally { await api.close(); await store.close(); }
});

test('backfill pause reports state changes and resources removed during the request', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, status = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  const getBackfill = store.getBackfillRecord.bind(store);
  const setPaused = store.setBackfillPaused.bind(store);
  const getDag = store.getDagDefinitionRecord.bind(store);
  try {
    const dag = new DAG({ dagId: 'backfill_pause', schedule: '@daily', startDate: date(1),
      tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    const created = await request('POST', 'backfills', { dag_id: dag.dagId,
      from_date: date(3).toISOString(), to_date: date(3).toISOString() });
    const path = 'backfills/' + created.id;
    await request('PUT', 'backfills/invalid/pause', undefined, 400);
    await request('PUT', 'backfills/99999/pause', undefined, 404);
    store.setBackfillPaused = async () => false;
    assert.match((await request('PUT', path + '/pause', undefined, 409)).detail, /changed state/);
    store.setBackfillPaused = setPaused;
    let reads = 0;
    store.getBackfillRecord = async (...args) => ++reads <= 2 ? getBackfill(...args) : null;
    await request('PUT', path + '/pause', undefined, 404);
    store.getBackfillRecord = getBackfill;
    store.getDagDefinitionRecord = async () => null;
    await request('PUT', path + '/unpause', undefined, 404);
    store.getDagDefinitionRecord = getDag;
    await store.cancelBackfill(created.id);
    assert.match((await request('PUT', path + '/pause', undefined, 409)).detail, /Only active/);
  } finally {
    store.getBackfillRecord = getBackfill;
    store.setBackfillPaused = setPaused;
    store.getDagDefinitionRecord = getDag;
    await api.close();
    await store.close();
  }
});

test('backfill requests validate DAG parameters according to the configuration', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const setting = 'AIRFLOW__CORE__DAG_RUN_CONF_OVERRIDES_PARAMS';
  const previous = process.env[setting];
  const request = async (path, count, status) => {
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, payload: { dag_id: 'params',
        from_date: date(3).toISOString(), to_date: date(3).toISOString(), dag_run_conf: { count } } });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    const dag = new DAG({ dagId: 'params', schedule: '@daily', startDate: date(1),
      params: { count: new Param(1, { type: 'integer', minimum: 1 }) }, tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    process.env[setting] = 'true';
    for (const path of ['backfills/dry_run', 'backfills']) {
      assert.match((await request(path, 0, 400)).detail, /count.*invalid/);
    }
    assert.equal((await request('backfills/dry_run', 2, 200)).total_entries, 1);
    assert.equal((await store.listBackfills(dag.dagId)).totalEntries, 0);
    process.env[setting] = 'false';
    const created = await request('backfills', 0, 200);
    assert.deepEqual((await store.getBackfillRecord(created.id)).dagRunConf, { count: 0 });
  } finally {
    if (previous === undefined) delete process.env[setting]; else process.env[setting] = previous;
    await api.close(); await store.close();
  }
});
