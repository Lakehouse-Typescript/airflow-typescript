import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task,
} from '../dist/index.js';
import { TeamXComAccessError } from '../dist/storage/metadata-store.js';

test('task and workload XCom access follows DAG team ownership', async () => {
  const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const definitions = [
    ['alpha_source', 'alpha'], ['alpha_target', 'alpha'], ['beta_target', 'beta'],
    ['global_source', null], ['global_target', null],
  ];
  const scope = (dagId) => ({ dagId, runId: 'run', taskId: 'work', mapIndex: -1 });
  const read = (requester, target, key = 'return_value') =>
    store.getTaskClientXCom({ ...scope(target), key, includePriorDates: false }, requester);
  const write = (requester, target, key = 'shared') =>
    store.saveTaskClientXCom({ ...scope(target), key, value: requester }, new Date(), undefined, requester);
  try {
    await store.syncTeams(['alpha', 'beta']);
    for (const [dagId, teamName] of definitions) {
      const dag = new DAG({ dagId, isPausedUponCreation: false, tasks: [task('work', () => dagId)] });
      const bundleName = 'bundle_' + dagId;
      const bundleVersion = 'a'.repeat(64);
      const root = '/virtual/' + bundleName;
      const source = { root, file: root + '/dag.ts', bundleName, bundleVersion };
      const snapshot = { bundleName, bundleVersion, archive: 'snapshot',
        ...(teamName === null ? {} : { teamName }) };
      await store.saveDagDefinition(dag.toDefinition(), new Date(), source, snapshot);
      const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/' + dagId + '/dagRuns',
        headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null } });
      assert.equal(response.statusCode, 200, response.body);
      const result = await new LocalExecutor({ metadataStore: store })
        .runPersisted(dag, await store.getDagRunRecord(dagId, 'run'));
      assert.equal(result.dagRun.state, 'success');
    }

    assert.equal(await read('alpha_source', 'alpha_target'), 'alpha_target');
    assert.equal(await read('alpha_source', 'global_target'), 'global_target');
    assert.equal(await read('global_source', 'global_target'), 'global_target');
    await assert.rejects(read('alpha_source', 'beta_target'), TeamXComAccessError);
    await assert.rejects(read('global_source', 'alpha_target'), TeamXComAccessError);
    await assert.rejects(read('missing', 'global_target'), TeamXComAccessError);

    assert.equal(await write('alpha_source', 'alpha_source'), true);
    assert.equal(await write('alpha_source', 'alpha_target'), true);
    assert.equal(await write('global_source', 'global_target'), true);
    assert.equal(await read('alpha_source', 'alpha_target', 'shared'), 'alpha_source');
    await assert.rejects(write('alpha_source', 'beta_target'), TeamXComAccessError);
    await assert.rejects(write('alpha_source', 'global_target'), TeamXComAccessError);
    await assert.rejects(write('global_source', 'alpha_target'), TeamXComAccessError);
    await assert.rejects(write('missing', 'global_target'), TeamXComAccessError);
    await assert.rejects(write('alpha_source', 'missing'), TeamXComAccessError);

    const workloadId = randomUUID();
    await store.enqueueTaskWorkload({ workloadId, ...scope('alpha_source'), tryNumber: 1,
      bundleName: 'bundle_alpha_source', bundleVersion: 'a'.repeat(64), payload: 'payload' });
    const now = new Date();
    await store.claimNextTaskWorkload('worker', 'default', now, new Date(+now + 60_000));
    assert.equal(await store.saveTaskWorkloadXCom(workloadId, 'other', 'remote', 1, now, scope('alpha_target')), 'lease_inactive');
    assert.equal(await store.saveTaskWorkloadXCom(workloadId, 'worker', 'remote', 1, now, scope('alpha_target')), 'written');
    assert.equal(await read('alpha_source', 'alpha_target', 'remote'), 1);
    await assert.rejects(store.saveTaskWorkloadXCom(workloadId, 'worker', 'remote', 2, now, scope('beta_target')), TeamXComAccessError);
    assert.equal(await read('beta_target', 'beta_target', 'remote'), null);
  } finally {
    await api.close();
    await store.close();
    if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
  }
});
