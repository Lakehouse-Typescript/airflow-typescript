import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task, TeamOwnershipConflictError } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('task admission checks pool ownership and reports team lookup failures', { timeout: 30_000 }, async () => {
  const setting = 'AIRFLOW__CORE__MULTI_TEAM';
  const previous = process.env[setting];
  process.env[setting] = 'true';
  try {
    for (const failure of ['different team', 'lookup failed']) {
      const store = createSqliteMetadataStore(':memory:');
      let calls = 0, poolRead = false;
      const readPool = store.getPool.bind(store);
      const readTeam = store.getDagTeamName.bind(store);
      try {
        await store.syncTeams(['alpha', 'bravo']);
        await store.tryCreatePool({ poolName: 'shared', slots: 1, description: null, includeDeferred: false, teamName: 'bravo' });
        const dag = new DAG({ dagId: 'owned', isPausedUponCreation: false,
          tasks: [task('work', () => { calls++; }, { pool: 'shared' })] });
        const bundle = { bundleName: 'owned_bundle', bundleVersion: 'a'.repeat(64), archive: 'archive', teamName: 'alpha' };
        await store.saveDagDefinition(dag.toDefinition(), new Date(), {
          root: '/virtual', file: '/virtual/dag.ts', bundleName: bundle.bundleName, bundleVersion: bundle.bundleVersion,
        }, bundle);
        const { record } = await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
        store.getPool = async (name) => { const pool = await readPool(name); poolRead = true; return pool; };
        store.getDagTeamName = async (id) => {
          if (poolRead && failure === 'lookup failed') throw new Error('Team lookup unavailable');
          return await readTeam(id);
        };
        const result = await new LocalExecutor({ metadataStore: store }).runPersisted(dag, record);
        assert.equal(result.dagRun.state, 'failed');
        assert.equal(result.taskInstances[0].state, 'failed');
        assert.match(result.taskInstances[0].error.message,
          failure === 'different team' ? /pool owned by another team/ : /Team lookup unavailable/);
        assert.equal(calls, 0);
        assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
      } finally { await store.close(); }
    }

    const store = createSqliteMetadataStore(':memory:');
    const executor = new LocalExecutor({ metadataStore: store });
    let running;
    try {
      await store.syncTeams(['alpha', 'bravo']);
      await assert.rejects(store.updatePool('default_pool_alpha', { teamName: 'bravo' }), TeamOwnershipConflictError);
      await store.tryCreatePool({ poolName: 'shared', slots: 1, description: null, includeDeferred: false, teamName: 'alpha' });
      assert.equal(await store.updatePool('shared', { teamName: 'bravo' }), true);
      await store.updatePool('shared', { slots: 0 });
      const dag = new DAG({ dagId: 'pool_in_use', isPausedUponCreation: false,
        tasks: [task('work', () => 1, { pool: 'shared' })] });
      const bundle = { bundleName: 'pool_bundle', bundleVersion: 'b'.repeat(64), archive: 'archive', teamName: 'bravo' };
      await store.saveDagDefinition(dag.toDefinition(), new Date(), {
        root: '/virtual', file: '/virtual/dag.ts', bundleName: bundle.bundleName, bundleVersion: bundle.bundleVersion,
      }, bundle);
      const { record } = await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
      running = executor.runPersisted(dag, record);
      const deadline = Date.now() + 10_000;
      while ((await store.getTaskInstance(dag.dagId, 'run', 'work'))?.state !== 'scheduled' && Date.now() < deadline) {
        await delay(10);
      }
      assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work'))?.state, 'scheduled');
      await assert.rejects(store.updatePool('shared', { teamName: 'alpha' }), TeamOwnershipConflictError);
      assert.equal((await store.getPool('shared')).teamName, 'bravo');
      await store.updatePool('shared', { slots: 1 });
      assert.equal((await running).dagRun.state, 'success');
    } finally {
      executor.cancelDagRun('pool_in_use', 'run');
      await running?.catch(() => {});
      await store.close();
    }
  } finally {
    if (previous === undefined) delete process.env[setting]; else process.env[setting] = previous;
  }
});
