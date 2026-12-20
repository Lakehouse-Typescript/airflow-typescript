import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} synchronizes source warnings within their active DAG scope`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID();
    const ids = ['active_', 'stale_', 'other_'].map((prefix) => prefix + suffix);
    const root = '/virtual/' + suffix;
    const otherRoot = root + '/other';
    const time = new Date('2026-01-01T00:00:00Z');
    const later = new Date('2026-01-02T00:00:00Z');
    const warning = (dagId, message = 'Review') => ({ dagId, warningType: 'runtime varying value', message });
    const read = async (dagId) => (await store.listDagWarnings({ dagId, warningType: 'runtime varying value' })).items;
    try {
      for (const [index, dagId] of ids.entries()) {
        const sourceRoot = index === 2 ? otherRoot : root;
        const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
        await store.saveDagDefinition(dag.toDefinition(), time, { root: sourceRoot, file: `${sourceRoot}/${dagId}.ts` });
      }
      await assert.rejects(store.syncDagSourceWarnings(null, time), /array/);
      await assert.rejects(store.syncDagSourceWarnings([], new Date(NaN)), /valid Date/);
      await assert.rejects(store.syncDagSourceWarnings([null], time), /object/);
      await assert.rejects(store.syncDagSourceWarnings([{ ...warning(ids[0]), warningType: 'invalid' }], time), /type/);
      await assert.rejects(store.syncDagSourceWarnings([warning(ids[0], '')], time), /message/);
      await assert.rejects(store.syncDagSourceWarnings([warning(ids[0]), warning(ids[0])], time), /duplicated/);

      await store.syncDagSourceWarnings(ids.map((id) => warning(id)), time, { sourceRoot: root });
      await store.syncDagSourceWarnings([warning(ids[2])], time, { sourceRoot: otherRoot });
      await store.syncDagSourceDefinitions(root, [`${root}/${ids[0]}.ts`], [ids[0]]);
      await store.syncDagSourceWarnings([warning(ids[0]), warning(ids[1])], later, { sourceRoot: root });
      assert.equal((await read(ids[0]))[0].timestamp.getTime(), time.getTime());
      assert.deepEqual(await read(ids[1]), []);
      assert.equal((await read(ids[2]))[0].message, 'Review');

      await store.syncDagSourceWarnings([warning(ids[0], 'Updated')], later, { sourceRoot: root });
      assert.equal((await read(ids[0]))[0].message, 'Updated');
      assert.equal((await read(ids[0]))[0].timestamp.getTime(), time.getTime());
      await store.syncDagSourceWarnings([], later, { sourceRoot: root + '/missing' });
      await store.syncDagSourceWarnings([], later, { sourceRoot: root });
      assert.deepEqual(await read(ids[0]), []);
      assert.equal((await read(ids[2]))[0].message, 'Review');
      if (dialect === 'sqlite') {
        await store.syncDagSourceWarnings([], later);
        assert.deepEqual(await read(ids[2]), []);
      }
    } finally {
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}
