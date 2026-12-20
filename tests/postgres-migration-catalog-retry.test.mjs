import assert from 'node:assert/strict';
import test from 'node:test';
import { PostgresDialect } from 'kysely';
import { createPostgresMetadataStore } from '../dist/index.js';

for (const code of ['42P01', '3F000']) {
test(`PostgreSQL migration retries catalog error ${code} within a limit`, {
  skip: !process.env.AIRFLOW_TEST_POSTGRES_URL,
}, async (t) => {
  const original = PostgresDialect.prototype.createIntrospector;
  let failure;
  let remaining;
  let calls;
  t.mock.method(PostgresDialect.prototype, 'createIntrospector', function (db) {
    const introspector = original.call(this, db);
    const getTables = introspector.getTables.bind(introspector);
    introspector.getTables = async (...args) => {
      calls += 1;
      if (remaining > 0) {
        remaining -= 1;
        throw failure;
      }
      return getTables(...args);
    };
    return introspector;
  });

  const store = createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
  try {
    failure = Object.assign(new Error('catalog entry disappeared'), { code });
    remaining = Infinity;
    calls = 0;
    await assert.rejects(store.initialize(), (error) => error === failure);
    assert.equal(calls, 3);

    failure = new Error('connection failed');
    remaining = Infinity;
    calls = 0;
    await assert.rejects(store.initialize(), (error) => error === failure);
    assert.equal(calls, 1);

    failure = Object.assign(new Error('catalog entry disappeared'), { code });
    remaining = 1;
    calls = 0;
    await store.initialize();
    assert.ok(calls > 1);
  } finally { await store.close(); }
});
}
