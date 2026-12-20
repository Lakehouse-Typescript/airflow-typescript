import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} filters and orders pools with stable pagination`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const prefix = 'pool_' + randomUUID() + '_';
    const names = ['alpha', 'beta', 'gamma'].map((suffix) => prefix + suffix);
    try {
      for (const poolName of names) {
        assert.equal(await store.tryCreatePool({ poolName, slots: 2, description: null, includeDeferred: false }), true);
      }
      const query = { namePrefixPattern: prefix, namePattern: 'alpha|beta', orderBy: ['-name'] };
      const first = await store.listPools({ ...query, visibleTeamNames: [], limit: 1 });
      assert.equal(first.totalEntries, 2);
      assert.deepEqual(first.items.map((pool) => pool.poolName), [names[1]]);
      const second = await store.listPools({ ...query, visibleTeamNames: ['other'], limit: 1, offset: 1 });
      assert.deepEqual(second.items.map((pool) => pool.poolName), [names[0]]);
      assert.deepEqual((await store.listPools({ namePrefixPattern: prefix, orderBy: ['name'] })).items
        .map((pool) => pool.poolName), names);
      await assert.rejects(store.listPools({ namePattern: 'x'.repeat(2001) }), /Pool name patterns/);
      await assert.rejects(store.listPools({ orderBy: ['slots'] }), /order_by/);
    } finally {
      try { for (const name of names) await store.deletePool(name); } finally { await store.close(); }
    }
  });
}
