import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, task, taskGroup, timeTrigger,
} from '../dist/index.js';

function loopDag(waitForRestart) {
  const source = task('source', (_, { value }) => value).expand({ value: [2, 3] });
  const scalar = task('scalar', () => [4]);
  const loop = taskGroup('loop', () => {
    const local = task('local', ({ loop }) => [loop.index]);
    const mapped = task('mapped', (_, args) => [args.outside, args.inside, args.scalar])
      .expand({ outside: source.output, inside: local.output, scalar: scalar.output });
    return task('finish', (context) => {
      if (waitForRestart && context.loop.index === 1 && context.triggerEvent === undefined) {
        context.defer(timeTrigger(new Date(0)));
      }
      return context.xcom.pull('loop.mapped');
    }).dependsOn(mapped);
  }).loop({ maxIterations: 2 });
  const report = task('report', ({ xcom }) => xcom.pull('loop.mapped')).dependsOn(loop);
  return new DAG({ dagId: 'loop_mapping', tasks: [source, scalar, loop, report] });
}

const expected = [
  [[2, 1, 4], [3, 1, 4]],
  [[2, 2, 4], [3, 2, 4]],
];

test('loop mapping resolves both global and iteration-scoped outputs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(loopDag(false), { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.deepEqual(result.taskInstances.find((item) => item.taskId === 'report').result, expected);
  } finally {
    await store.close();
  }
});

test('empty mapped outputs retain their loop iterations in XCom reads', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const loop = taskGroup('loop', () => {
      const values = task('values', ({ loop }) => loop.index === 1 ? [] : [7, 8]);
      const mapped = task('mapped', (_, { value }) => value).expand({ value: values.output });
      return task('finish', ({ xcom }) => xcom.pull('loop.mapped'), { triggerRule: 'all_done' })
        .dependsOn(mapped);
    }).loop({ maxIterations: 2 });
    const report = task('report', ({ xcom }) => ({
      mapped: xcom.pull('loop.mapped'), finished: xcom.pull('loop.finish'),
    })).dependsOn(loop);
    const result = await new LocalExecutor({ metadataStore: store })
      .run(new DAG({ dagId: 'empty_loop_mapping', tasks: [loop, report] }), { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.deepEqual(result.taskInstances.find((item) => item.taskId === 'report').result, {
      mapped: [[], [7, 8]], finished: [[], [7, 8]],
    });
  } finally {
    await store.close();
  }
});

test('loop mapping restores scoped arguments after a deferred task resumes', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = loopDag(true);
  const first = new SchedulerService({ dags: [dag], metadataStore: store });
  const replacement = new SchedulerService({ dags: [dag], metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const until = async (predicate) => {
    for (let attempt = 0; attempt < 1000; attempt++) {
      if (await predicate()) return;
      await delay(10);
    }
    throw new Error('Timed out waiting for task state.');
  };
  try {
    await first.runOnce();
    const response = await api.app.inject({
      method: 'POST', url: '/api/v2/dags/loop_mapping/dagRuns',
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null },
    });
    assert.equal(response.statusCode, 200, response.body);
    await first.runOnce();
    await until(async () => (await store.listTaskInstances('loop_mapping', 'run'))
      .some((item) => item.taskId === 'loop.finish' && item.state === 'deferred'));
    await first.triggerer.runOnce();
    await until(async () => (await store.db.selectFrom('task_triggers').select('state')
      .where('dag_id', '=', 'loop_mapping').executeTakeFirst())?.state === 'fired');
    await first.stop();
    await replacement.runOnce();
    await replacement.stop();
    assert.equal((await store.getDagRun('loop_mapping', 'run')).state, 'success');
    const instances = await store.listTaskInstances('loop_mapping', 'run');
    assert.deepEqual(instances.find((item) => item.taskId === 'report').result, expected);
    assert.deepEqual(instances.filter((item) => item.taskId === 'loop.finish')
      .map((item) => item.result), expected);
  } finally {
    await Promise.all([first.stop(), replacement.stop()]);
    await api.close();
    await store.close();
  }
});
