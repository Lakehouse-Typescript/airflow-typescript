import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('disconnecting a DAG run stream stops polling', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const controller = new AbortController();
  const readRun = store.getDagRunRecord.bind(store);
  let reads = 0;
  try {
    const dag = new DAG({ dagId: 'disconnect', tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    store.getDagRunRecord = async (...args) => { reads++; return readRun(...args); };
    const url = await api.app.listen({ host: '127.0.0.1', port: 0 });
    const closed = new Promise((resolve) => {
      api.app.server.once('request', (_request, response) => response.once('close', resolve));
    });
    const response = await fetch(`${url}/api/v2/dags/disconnect/dagRuns/run/wait?interval=0.2`, {
      headers: { authorization: 'Bearer test' }, signal: controller.signal,
    });
    assert.equal(response.status, 200);
    const first = await response.body.getReader().read();
    assert.deepEqual(JSON.parse(new TextDecoder().decode(first.value).trim()), { state: 'running' });
    controller.abort();
    await closed;
    await delay(350);
    assert.equal(reads, 1);
  } finally {
    controller.abort();
    store.getDagRunRecord = readRun;
    api.app.server.closeAllConnections();
    await api.close(); await store.close();
  }
});
