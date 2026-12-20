import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

function latch() {
  let release;
  const promise = new Promise((resolve) => { release = resolve; });
  return { promise, release };
}

for (const lookup of ['team', 'active tasks']) {
  test(`admission rechecks reservations when a task finishes during the ${lookup} lookup`,
    { timeout: 15_000 }, async () => {
      const setting = 'AIRFLOW__CORE__MULTI_TEAM';
      const previous = process.env[setting];
      process.env[setting] = 'true';
      const store = createSqliteMetadataStore(':memory:');
      const executor = new LocalExecutor({ metadataStore: store, maxConcurrency: 2 });
      const firstStarted = latch(), finishFirst = latch(), lookupStarted = latch(), finishLookup = latch();
      let firstRun, secondRun, armed = false, poolRead = false, blocked = false, reads = 0;
      let secondCalls = 0;
      try {
        await store.syncTeams(['alpha']);
        await store.tryCreatePool({ poolName: 'shared', slots: 2, description: null, includeDeferred: false, teamName: 'alpha' });
        const first = new DAG({ dagId: 'first', isPausedUponCreation: false, tasks: [
          task('work', async () => { firstStarted.release(); await finishFirst.promise; return 1; }, { pool: 'shared' }),
        ] });
        const second = new DAG({ dagId: 'second', isPausedUponCreation: false, tasks: [
          task('work', () => { secondCalls++; return 2; }, { pool: 'shared', maxActiveTisPerDag: 1 }),
        ] });
        const records = [];
        for (const [index, dag] of [first, second].entries()) {
          const bundle = { bundleName: 'bundle_' + dag.dagId, bundleVersion: String(index + 1).repeat(64),
            archive: 'archive', teamName: 'alpha' };
          await store.saveDagDefinition(dag.toDefinition(), new Date(), {
            root: '/virtual', file: '/virtual/' + dag.dagId + '.ts',
            bundleName: bundle.bundleName, bundleVersion: bundle.bundleVersion,
          }, bundle);
          records.push((await createManualDagRun(store, {
            dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli',
          })).record);
        }
        firstRun = executor.runPersisted(first, records[0]);
        await Promise.race([firstStarted.promise, firstRun.then(() => { throw new Error('First task did not start.'); })]);
        const getPool = store.getPool.bind(store);
        const getTeam = store.getDagTeamName.bind(store);
        const listActive = store.listActiveTaskInstancesForTask.bind(store);
        store.getPool = async (...args) => {
          const value = await getPool(...args);
          if (armed && args[0] === 'shared') { poolRead = true; if (lookup === 'team') reads++; }
          return value;
        };
        const pause = async () => { blocked = true; lookupStarted.release(); await finishLookup.promise; };
        store.getDagTeamName = async (...args) => {
          const value = await getTeam(...args);
          if (lookup === 'team' && args[0] === 'second' && poolRead && !blocked) await pause();
          return value;
        };
        store.listActiveTaskInstancesForTask = async (...args) => {
          const value = await listActive(...args);
          if (lookup === 'active tasks' && args[0] === 'second') {
            reads++;
            if (!blocked) await pause();
          }
          return value;
        };
        armed = true;
        secondRun = executor.runPersisted(second, records[1]);
        await Promise.race([lookupStarted.promise, secondRun.then(() => { throw new Error('Lookup did not start.'); })]);
        finishFirst.release();
        assert.equal((await firstRun).dagRun.state, 'success');
        finishLookup.release();
        assert.equal((await secondRun).dagRun.state, 'success');
        assert.equal(secondCalls, 1);
        if (lookup === 'team') assert.equal(reads, 1);
        else assert.ok(reads >= 2, 'The changed reservation must invalidate the lookup.');
        assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
      } finally {
        finishFirst.release();
        finishLookup.release();
        executor.cancelDagRun('first', 'run');
        executor.cancelDagRun('second', 'run');
        await Promise.allSettled([firstRun, secondRun]);
        await store.close();
        if (previous === undefined) delete process.env[setting]; else process.env[setting] = previous;
      }
    });
}
