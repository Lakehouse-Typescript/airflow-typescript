import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, TeamOwnershipConflictError,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} variable updates preserve or change team ownership explicitly`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const setting = 'AIRFLOW__CORE__MULTI_TEAM';
    const previous = process.env[setting];
    process.env[setting] = 'true';
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID();
    const first = 'first-' + suffix;
    const second = 'second-' + suffix;
    const key = 'variable_' + suffix;
    try {
      await store.syncTeams([first, second]);
      assert.equal((await store.setVariable(key, 'one', null, new Date(), first)).teamName, first);
      assert.equal((await store.setVariable(key, 'two')).teamName, first);
      assert.equal((await store.setVariable(key, 'three', null, new Date(), second)).teamName, second);
      await assert.rejects(store.updateVariable(key, 'stale', undefined, new Date(), first,
        { teamName: first }), TeamOwnershipConflictError);
      assert.equal((await store.getVariable(key)).value, 'three');
      assert.equal((await store.setVariable(key, 'global', null, new Date(), null)).teamName, null);
      assert.equal((await store.updateVariable(key, 'updated', undefined, new Date(), first,
        { teamName: null })).teamName, first);
    } finally {
      try {
        await store.deleteVariable(key);
        await store.deleteTeam(first);
        await store.deleteTeam(second);
      } finally {
        await store.close();
        if (previous === undefined) delete process.env[setting];
        else process.env[setting] = previous;
      }
    }
  });
}
