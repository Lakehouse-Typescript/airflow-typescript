import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, sensor, task,
} from '../dist/index.js';

const limits = { maxActiveTasks: 4, maxActiveTisPerDag: 1, maxActiveTisPerDagRun: null };

for (const dialect of ['sqlite', 'postgres']) {
  test(`independent ${dialect} connections serialize slot claims and fence expired owners`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-claims-'));
    const filename = join(directory, 'metadata.db');
    const connect = () => dialect === 'sqlite'
      ? createSqliteMetadataStore(filename)
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const first = connect();
    const second = connect();
    const dagId = 'claims_' + randomUUID();
    const pool = 'pool_' + randomUUID();
    try {
      await Promise.all([first.initialize(), second.initialize()]);
      await first.tryCreatePool({ poolName: pool, slots: 4, description: '', includeDeferred: false });
      const dag = new DAG({ dagId, tasks: [task('work', () => 1, { pool })] });
      for (const runId of ['a', 'b']) await new LocalExecutor({ metadataStore: first }).run(dag, { runId });
      await first.db.updateTable('task_instances').set({ state: 'scheduled' }).where('dag_id', '=', dagId).execute();
      const a = await first.getTaskInstance(dagId, 'a', 'work', -1);
      const b = await second.getTaskInstance(dagId, 'b', 'work', -1);
      const claims = await Promise.all([
        first.tryClaimTaskSlots(a, limits),
        second.tryClaimTaskSlots(b, limits),
      ]);
      assert.equal(claims.filter(Boolean).length, 1);
      const winner = claims[0] ? a : b;
      const loser = claims[0] ? b : a;
      const token = claims.find(Boolean);
      assert.equal((await first.getPoolRecord(pool)).queuedSlots, 1);
      const event = (instance, state) => ({
        type: 'task_instance_state', dagId, runId: instance.runId, taskId: 'work',
        state, tryNumber: 1, timestamp: new Date(), error: null,
      });
      await first.recordTaskInstanceState({ ...winner, state: 'queued', tryNumber: 1 }, event(winner, 'queued'), [], token);
      assert.equal((await first.getPoolRecord(pool)).queuedSlots, 1);
      await first.db.updateTable('task_slot_claims').set({ expires_at: '2000-01-01T00:00:00.000Z' })
        .where('token', '=', token).execute();
      const next = await second.tryClaimTaskSlots(loser, limits);
      assert.ok(next);
      assert.equal((await first.getTaskInstance(dagId, winner.runId, 'work', -1)).state, 'scheduled');
      await assert.rejects(
        first.recordTaskInstanceState({ ...winner, state: 'running', tryNumber: 1 }, event(winner, 'running'), [], token),
        /claim has expired/,
      );
      await second.recordTaskInstanceState({ ...loser, state: 'queued', tryNumber: 1 }, event(loser, 'queued'), [], next);
      await second.recordTaskInstanceState({ ...loser, state: 'running', tryNumber: 1 }, event(loser, 'running'), [], next);
      assert.equal(await first.tryClaimTaskSlots(winner, limits), null);
      await second.recordTaskInstanceState({ ...loser, state: 'success', tryNumber: 1 }, event(loser, 'success'));
      const final = await first.tryClaimTaskSlots(winner, limits);
      assert.ok(final);
      await first.releaseTaskSlotClaim(final);
    } finally {
      try {
        await first.deleteDagDefinition(dagId);
        await first.deletePool(pool);
      } finally {
        await second.close();
        await first.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });

  test(`independent ${dialect} executors share pool capacity`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-pool-'));
    const connect = () => dialect === 'sqlite'
      ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const first = connect();
    const second = connect();
    const dagId = 'pool_claims_' + randomUUID();
    const otherDagId = dagId + '_other';
    const pool = 'pool_' + randomUUID();
    let active = 0;
    let peak = 0;
    try {
      await Promise.all([first.initialize(), second.initialize()]);
      await first.tryCreatePool({ poolName: pool, slots: 1, description: '', includeDeferred: false });
      const work = async () => {
        peak = Math.max(peak, ++active);
        await delay(50);
        active -= 1;
      };
      const dag = new DAG({ dagId, tasks: [task('work', work, { pool })] });
      const otherDag = new DAG({ dagId: otherDagId, tasks: [task('other', work, { pool })] });
      const results = await Promise.all([
        new LocalExecutor({ metadataStore: first }).run(dag, { runId: 'a' }),
        new LocalExecutor({ metadataStore: second }).run(otherDag, { runId: 'b' }),
      ]);
      assert.ok(results.every((result) => result.dagRun.state === 'success'));
      assert.equal(peak, 1);
    } finally {
      try {
        await first.deleteDagDefinition(dagId);
        await first.deleteDagDefinition(otherDagId);
        await first.deletePool(pool);
      } finally {
        await second.close();
        await first.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}

for (const kind of ['task', 'sensor']) for (const stage of ['queued', 'running']) {
  test(`a ${kind} retries admission when its claim expires before ${stage}`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const record = store.recordTaskInstanceState.bind(store);
    let expired = false;
    let calls = 0;
    store.recordTaskInstanceState = async (instance, event, assets, token) => {
      if (!expired && event.state === stage && token) {
        expired = true;
        await store.db.updateTable('task_slot_claims').set({ expires_at: '2000-01-01T00:00:00.000Z' })
          .where('token', '=', token).execute();
      }
      return record(instance, event, assets, token);
    };
    try {
      const work = kind === 'sensor'
        ? sensor('work', () => { calls += 1; return true; })
        : task('work', () => { calls += 1; return 1; });
      const result = await new LocalExecutor({ metadataStore: store })
        .run(new DAG({ dagId: 'expiry_' + kind, tasks: [work] }), { runId: 'run' });
      assert.equal(result.dagRun.state, 'success');
      assert.equal(calls, 1);
      assert.ok(expired);
    } finally {
      await store.close();
    }
  });
}
