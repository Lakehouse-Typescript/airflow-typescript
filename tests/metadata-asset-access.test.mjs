import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { asset, createPostgresMetadataStore, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} preserves the DAG when an asset schedule has conflicting access controls`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const id = 'asset_access_' + randomUUID();
    const uri = 'test://' + id;
    const makeDag = (schedule, description) => new DAG({
      dagId: id, description, schedule, tasks: [task('work', () => 1)],
    });
    const restricted = () => asset(uri, { accessControl: { producerTeams: ['finance'], allowGlobal: false } });
    try {
      await store.saveDagDefinition(makeDag(restricted().or(restricted()), 'original').toDefinition());
      for (const conflicting of [
        asset(uri, { accessControl: { producerTeams: ['operations'], allowGlobal: false } }),
        asset(uri, { accessControl: { producerTeams: ['finance'], allowGlobal: true } }),
        asset(uri),
      ]) {
        await assert.rejects(
          store.saveDagDefinition(makeDag(restricted().or(conflicting), 'changed').toDefinition()),
          /Conflicting access controls/,
        );
        assert.equal((await store.getDagDefinitionRecord(id)).definition.description, 'original');
      }
    } finally {
      try { await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}
