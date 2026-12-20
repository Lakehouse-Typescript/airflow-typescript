import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { Migrator } from 'kysely/migration';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';
import { encodeExecutionPayload, executionPayloadSha256 } from '../dist/executor/execution-api.js';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} retains replaced loop history and forks only when the gate is cleared`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 90_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'loop_history_' + randomUUID();
    let stopAt = 3;
    const calls = [];
    const loop = taskGroup('loop', () => task('work', ({ loop }) => {
      calls.push(loop.index);
      return loop.index;
    })).loop({ maxIterations: 3, until: ({ index }) => index >= stopAt });
    const dag = new DAG({ dagId, tasks: [loop] });
    const gate = dag.toDefinition().taskGroups.find((group) => group.groupId === 'loop').loop.gateTaskId;
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const executor = new LocalExecutor({ metadataStore: store });
    const request = (method, path, payload) => api.app.inject({
      method, url: '/api/v2/dags/' + dagId + path, headers: { authorization: 'Bearer test' },
      ...(payload === undefined ? {} : { payload }),
    });
    const list = () => store.listTaskInstances(dagId, 'run');
    const id = async (taskId, index) => {
      const response = await request('GET', '/dagRuns/run/taskInstances?limit=100');
      assert.equal(response.statusCode, 200, response.body);
      return response.json().task_instances.find((item) =>
        item.task_id === taskId && item.region_index === index).id;
    };
    const clear = async (taskId, index, includeLater = true, includeDownstream = false) => {
      const response = await request('POST', '/clearTaskInstances', {
        dag_run_id: 'run', task_instance_ids: [await id(taskId, index)],
        include_later_loop_iterations: includeLater, include_downstream: includeDownstream,
        only_failed: false, dry_run: false,
      });
      assert.equal(response.statusCode, 200, response.body);
    };
    const resume = async () => {
      const record = await store.getDagRunRecord(dagId, 'run');
      const result = await executor.runPersisted(dag, record);
      assert.equal(result?.dagRun.state, 'success');
    };
    try {
      assert.equal((await executor.run(dag, { runId: 'run' })).dagRun.state, 'success');
      const original = (await list()).find((item) => item.taskId === 'loop.work' && item.regionIndex === 2);
      await store.appendTaskInstanceLog(dagId, 'run', original.taskId, -1, original.tryNumber,
        'stdout', 'original iteration', new Date(), original.regionId, 2);

      const workload = {
        workloadId: randomUUID(), dagId, runId: 'run', taskId: original.taskId, mapIndex: -1,
        regionId: original.regionId, regionIndex: 2, tryNumber: original.tryNumber,
        queue: dagId, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload',
      };
      await store.enqueueTaskWorkload(workload);
      const now = new Date();
      await store.claimNextTaskWorkload('worker', dagId, now, new Date(now.getTime() + 60_000));
      const blocked = await request('POST', '/clearTaskInstances', {
        dag_run_id: 'run', task_instance_ids: [await id(gate, 1)], only_failed: false, dry_run: false,
      });
      assert.equal(blocked.statusCode, 409, blocked.body);
      assert.equal((await store.getTaskWorkload(workload.workloadId)).state, 'running');
      assert.ok(await store.getTaskInstance(dagId, 'run', original.taskId, -1, original.regionId, 2));
      await store.cancelTaskWorkload(workload.workloadId);
      assert.equal(await store.finishTaskWorkload(workload.workloadId, 'worker', 'cancelled', ''), true);

      await clear('loop.work', 1);
      await resume();
      assert.deepEqual(calls, [1, 2, 3, 1]);
      assert.equal((await list()).filter((item) => item.taskId === 'loop.work').length, 3);
      assert.equal((await store.listTaskLoopTrajectories(dagId, 'run')).length, 1);

      stopAt = 1;
      await clear(gate, 1, false);
      await resume();
      assert.equal((await list()).filter((item) => item.taskId === 'loop.work').length, 3);
      assert.equal((await store.listTaskLoopTrajectories(dagId, 'run')).length, 1);
      const uploadId = randomUUID();
      const payload = encodeExecutionPayload({ iteration: 2 });
      const hash = executionPayloadSha256(payload);
      const queued = { ...workload, workloadId: randomUUID(), payload: '',
        payloadUploadId: uploadId, payloadChunkCount: 1, payloadSha256: hash };
      assert.equal(await store.stageTaskWorkloadInputPayloadChunk(uploadId, 0, 1, hash, payload), 'written');
      assert.equal((await store.enqueueTaskWorkload(queued)).state, 'queued');
      await clear(gate, 1);
      assert.equal((await store.getTaskWorkload(queued.workloadId)).state, 'cancelled');
      assert.equal((await store.db.selectFrom('task_workload_payload_chunks').selectAll()
        .where('workload_id', '=', queued.workloadId).execute()).length, 0);
      await resume();
      assert.deepEqual(calls, [1, 2, 3, 1]);
      assert.deepEqual((await store.listTaskXComValues(dagId, 'run', 'loop.work')).map((item) => item.value), [1]);
      assert.equal(await store.getTaskInstance(dagId, 'run', original.taskId, -1, original.regionId, 2), null);
      assert.equal((await store.getTaskInstance(dagId, 'run', original.taskId, -1, original.regionId, 2, true)).state, 'success');
      await assert.rejects(store.saveTaskInstance(original), /replaced loop iteration/);
      assert.equal((await store.getXCom(dagId, 'run', original.taskId, 'return_value', -1, original.regionId, 2)), 2);
      assert.ok((await store.listXComRecords(dagId, 'run')).every((item) => item.regionIndex !== 2));
      assert.ok((await store.listTaskInstancesBatch({ dagIds: [dagId], dagRunIds: ['run'] }))
        .every((item) => item.regionIndex !== 2 && item.regionIndex !== 3));
      const history = await request('GET', `/dagRuns/run/taskInstances/loop.work/tries?region_id=${original.regionId}&region_index=2`);
      assert.equal(history.statusCode, 200, history.body);
      assert.ok(history.json().total_entries > 0);
      const logs = await request('GET', `/dagRuns/run/taskInstances/loop.work/logs/${original.tryNumber}?region_id=${original.regionId}&region_index=2`);
      assert.equal(logs.statusCode, 200, logs.body);
      assert.match(logs.body, /original iteration/);

      stopAt = 2;
      await clear(gate, 1);
      await resume();
      const replacement = (await list()).find((item) => item.taskId === 'loop.work' && item.regionIndex === 2);
      assert.notEqual(replacement.regionId, original.regionId);
      assert.deepEqual((await store.listTaskXComValues(dagId, 'run', 'loop.work')).map((item) => item.value), [1, 2]);
      assert.deepEqual(calls, [1, 2, 3, 1, 2]);

      stopAt = 3;
      await clear(gate, 1);
      await resume();
      const current = (await list()).filter((item) => item.taskId === 'loop.work');
      assert.equal(current.length, 3);
      assert.notEqual(current.find((item) => item.regionIndex === 2).regionId, replacement.regionId);
      assert.deepEqual((await store.listTaskXComValues(dagId, 'run', 'loop.work')).map((item) => item.value), [1, 2, 3]);
      assert.equal((await store.getTaskInstance(dagId, 'run', original.taskId, -1, original.regionId, 2, true)).state, 'success');

      stopAt = 2;
      await clear('loop.work', 2, true, true);
      await resume();
      assert.deepEqual((await store.listTaskXComValues(dagId, 'run', 'loop.work')).map((item) => item.value), [1, 2]);

      if (dialect === 'sqlite') {
        const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
        const down = await migrator.migrateTo('20261215_0058_dag_run_history_index');
        assert.equal(down.error, undefined);
        const up = await migrator.migrateToLatest();
        assert.equal(up.error, undefined);
        assert.equal(await store.getTaskInstance(dagId, 'run', original.taskId, -1, original.regionId, 2, true), null);
        assert.deepEqual((await store.listTaskXComValues(dagId, 'run', 'loop.work')).map((item) => item.value), [1, 2]);
      }
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await api.close(); await store.close(); }
    }
  });
}
