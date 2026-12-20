import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('loop trajectories validate parent relationships and timestamps', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const now = new Date();
  const initial = { dagId: 'loops', runId: 'run', groupId: 'group', regionId: 'first', trajectory: 1,
    forkedFromRegionId: null, resumesFromIndex: null, supersededAt: null, createdAt: now };
  try {
    await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId: 'loops', tasks: [task('work', () => 1)] }),
      { runId: 'run' });
    for (const invalid of [{ regionId: 'a\u001fb' }, { trajectory: 0 }, { forkedFromRegionId: 'parent' },
      { resumesFromIndex: 2 }, { trajectory: 2 }, { trajectory: 2, forkedFromRegionId: 'first', resumesFromIndex: 1 },
      { createdAt: new Date(NaN) }, { supersededAt: new Date(NaN) }]) {
      await assert.rejects(store.saveTaskLoopTrajectory({ ...initial, ...invalid }));
    }
    await store.saveTaskLoopTrajectory(initial);
    const replacement = { ...initial, regionId: 'second', trajectory: 2, forkedFromRegionId: 'first', resumesFromIndex: 2 };
    await store.saveTaskLoopTrajectory(replacement);
    await store.saveTaskLoopTrajectory({ ...initial, supersededAt: now });
    const saved = await store.listTaskLoopTrajectories('loops', 'run');
    assert.deepEqual(saved.map((item) => [item.regionId, item.trajectory]), [['first', 1], ['second', 2]]);
    assert.equal(+saved[0].supersededAt, +now);
  } finally { await store.close(); }
});
