import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { decryptFernetValue, encryptFernetValue, requireFernetKey } from '../dist/storage/fernet.js';

const day = (n) => new Date(Date.UTC(2026, 0, n));

test('batch run and task queries filter, sort and paginate stored executions', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (path, payload, status = 200) => {
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, payload });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    for (const [dagId, tags] of [['alpha', ['finance', 'daily']], ['beta', ['daily']]]) {
      const dag = new DAG({ dagId, tags, tasks: [task('first', () => 1), task('second', () => 2)] });
      for (const n of [1, 2, 3]) {
        await executor.run(dag, { runId: 'run_' + n, logicalDate: day(n), runAfter: day(n),
          params: { region: n === 1 ? 'eu' : 'us' } });
      }
    }
    const runs = 'dags/~/dagRuns/list';
    const tasks = 'dags/~/dagRuns/~/taskInstances/list';
    const page = await request(runs, { dag_ids: ['alpha'], states: ['success'], order_by: '-logical_date',
      page_limit: 2, logical_date_gte: day(2).toISOString() });
    assert.equal(page.total_entries, 2);
    assert.deepEqual(page.dag_runs.map((run) => run.dag_run_id), ['run_3', 'run_2']);
    const taskPage = await request(tasks, { dag_ids: ['alpha'], dag_run_ids: ['run_2'], task_ids: ['first'],
      state: ['success'], page_limit: 1, pool: ['default_pool'] });
    assert.equal(taskPage.total_entries, 1);
    assert.equal(taskPage.task_instances[0].task_id, 'first');
    assert.equal((await request(tasks, { dag_ids: ['alpha'], page_limit: 0 })).total_entries, 6);
    assert.equal((await request(tasks, { dag_ids: ['missing'], page_limit: 1 })).total_entries, 0);
    await request(runs, { order_by: 'duration' }, 400);
    await request(tasks, { order_by: 'unknown' }, 400);

    const first = await store.listDagRunBatchRecords({ cursor: '', pageLimit: 2, orderBy: '-logical_date' });
    assert.equal(first.totalEntries, 6);
    assert.ok(first.nextCursor);
    const next = await store.listDagRunBatchRecords({ cursor: first.nextCursor, pageLimit: 2, orderBy: '-logical_date' });
    assert.ok(next.previousCursor);
    const previous = await store.listDagRunBatchRecords({ cursor: next.previousCursor, pageLimit: 2, orderBy: '-logical_date' });
    assert.deepEqual(previous.items.map((r) => [r.dagRun.dagId, r.dagRun.runId]),
      first.items.map((r) => [r.dagRun.dagId, r.dagRun.runId]));
    assert.equal((await store.listDagRunBatchRecords({ tags: ['finance', 'daily'], tagsMatchMode: 'all',
      dagIdPrefixPattern: 'alp', runIdPattern: 'run_', bundleVersion: null })).totalEntries, 3);
    assert.equal((await store.listDagRunBatchRecords({ tags: ['finance', 'daily'], tagsMatchMode: 'any',
      confContains: 'us', runAfterGte: day(2), runAfterLt: day(4), orderByType: 'get', orderBy: 'duration' })).totalEntries, 4);
    assert.equal((await store.listDagRunBatchRecords({ states: [null, 'success'], runTypes: ['manual', null],
      dagVersions: [1], updatedAtGte: new Date(0), pageLimit: 1 })).totalEntries, 6);
    await assert.rejects(store.listDagRunBatchRecords({ cursor: 'invalid!', pageLimit: 2 }), /cursor/);
    await assert.rejects(store.listDagRunBatchRecords({ orderBy: 'unknown' }), /order_by/);
  } finally { await api.close(); await store.close(); }
});

test('clearing a run can adopt the latest DAG version', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const original = new DAG({ dagId: 'versions', tasks: [task('work', () => 1)] });
  const updated = new DAG({ dagId: 'versions', tasks: [task('work', () => 2), task('new', () => 3)] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(original, { runId: 'run' });
    await store.saveDagDefinition(updated.toDefinition());
    assert.equal(await store.clearDagRunToLatestVersion('versions', 'missing', updated.toDefinition().tasks), 'not_found');
    assert.equal(await store.clearDagRunToLatestVersion('versions', 'run', original.toDefinition().tasks), 'conflict');
    assert.equal(await store.clearDagRunToLatestVersion('versions', 'run', updated.toDefinition().tasks), 'cleared');
    assert.equal((await store.getDagRun('versions', 'run')).state, 'queued');
    assert.equal((await store.getTaskInstance('versions', 'run', 'new', -1)).state, 'none');
    assert.equal(await store.clearDagRunToLatestVersion('versions', 'run', updated.toDefinition().tasks), 'unchanged');
    await assert.rejects(store.clearDagRunToLatestVersion('versions', 'run', [updated.toDefinition().tasks[0],
      updated.toDefinition().tasks[0]]), /unique/);
  } finally { await store.close(); }
});

test('unversioned queued runs refresh unfinished tasks after a DAG update', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const original = new DAG({ dagId: 'unversioned', disableBundleVersioning: true, tasks: [task('work', () => 1)] });
  const updated = new DAG({ dagId: 'unversioned', disableBundleVersioning: true,
    tasks: [task('work', () => 2), task('new', () => 3)] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(original, { runId: 'run' });
    const instance = await store.getTaskInstance('unversioned', 'run', 'work', -1);
    await store.clearTaskInstances([{ dagId: 'unversioned', runId: 'run', taskId: 'work', mapIndex: -1, maxTries: 1 }]);
    await store.saveDagDefinition(updated.toDefinition());
    await store.refreshUnversionedDagRunVersions();
    const refreshed = await store.getTaskInstance('unversioned', 'run', 'work', -1);
    assert.ok(refreshed.dagVersionId !== instance.dagVersionId);
    assert.equal(refreshed.state, 'none');
  } finally { await store.close(); }
});

test('Fernet rotation preserves stored variables and connection secrets', async () => {
  const key = 'AIRFLOW__CORE__FERNET_KEY';
  const previous = process.env[key];
  const oldKey = randomBytes(32).toString('base64url');
  const newKey = randomBytes(32).toString('base64url');
  const store = createSqliteMetadataStore(':memory:');
  try {
    delete process.env[key];
    assert.equal(encryptFernetValue('plain').encrypted, false);
    assert.throws(requireFernetKey, /Configure/);
    process.env[key] = 'invalid';
    assert.throws(() => encryptFernetValue('plain'), /32 bytes/);
    process.env[key] = oldKey;
    const token = encryptFernetValue('secret').value;
    assert.equal(decryptFernetValue(token), 'secret');
    assert.throws(() => decryptFernetValue('invalid!'), /valid Fernet/);
    await store.setVariable('secret', 'variable-value');
    await store.createConnection({ connectionId: 'db', connType: 'postgres', password: 'password-value',
      extra: { token: 'extra-value' } });
    const before = await store.db.selectFrom('variables').select('value').where('variable_key', '=', 'secret').executeTakeFirstOrThrow();
    process.env[key] = newKey + ',' + oldKey;
    assert.deepEqual(await store.rotateFernetKey(true), { variables: 1, connections: 1, triggerArguments: 0, connectionTests: 0 });
    assert.equal((await store.db.selectFrom('variables').select('value').where('variable_key', '=', 'secret').executeTakeFirstOrThrow()).value, before.value);
    assert.deepEqual(await store.rotateFernetKey(), { variables: 1, connections: 1, triggerArguments: 0, connectionTests: 0 });
    process.env[key] = newKey;
    assert.equal((await store.getVariable('secret')).value, 'variable-value');
    const connection = await store.getConnection('db');
    assert.equal(connection.password, 'password-value');
    assert.deepEqual(connection.extra, { token: 'extra-value' });
    assert.throws(() => decryptFernetValue(token), /could not be decrypted/);
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await store.close();
  }
});
