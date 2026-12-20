import assert from 'node:assert/strict';
import test from 'node:test';
import { MongoClient } from 'mongodb';
import { runWithTaskContext } from '../dist/context.js';
import { BigQueryHook } from '../providers/bigquery/dist/index.js';
import { MongoHook } from '../providers/mongo/dist/index.js';

const connection = (type) => ({
  id: 'provider', type, host: 'localhost', port: null, login: 'user',
  password: 'secret', schema: 'warehouse', extra: null,
});

test('Mongo scoped connections preserve action errors when closing fails', async (t) => {
  const closeError = new Error('close failed');
  const actionError = new Error('action failed');
  let closes = 0;
  let failClose = false;
  t.mock.method(MongoClient.prototype, 'connect', async function () { return this; });
  t.mock.method(MongoClient.prototype, 'close', async () => {
    closes++;
    if (failClose) throw closeError;
  });
  const value = connection('mongo');
  await runWithTaskContext({ client: { async getConnectionOrThrow() { return value; } } }, async () => {
    const hook = new MongoHook({ mongoConnId: value.id });
    assert.equal(await hook.withDatabase((database) => database.databaseName), 'warehouse');
    failClose = true;
    await assert.rejects(hook.withConnection(() => 1), (error) => error === closeError);
    await assert.rejects(hook.withCollection('items', () => { throw actionError; }), (error) => error === actionError);
    assert.equal(closes, 3);
  });
});

test('BigQuery reports incomplete job responses and retains polling options', async () => {
  const value = connection('gcpbigquery');
  value.host = value.login = value.password = value.schema = null;
  await runWithTaskContext({ client: { async getConnection() { return value; } } }, async () => {
    const hook = new BigQueryHook({ gcpConnId: value.id });
    try {
      const client = await hook.getConnection();
      let response;
      let metadata = [{ status: {} }];
      const polls = [];
      client.createQueryJob = async () => [{
        async getQueryResults(options) { polls.push(options); return response; },
        async getMetadata() { return metadata; },
      }];
      response = [[], null];
      await assert.rejects(hook.run('SELECT 1'), /did not return its job status/);
      response = [[], null, { jobComplete: false }];
      await assert.rejects(hook.run('SELECT 1'), /did not return a continuation/);
      response = [[], null, { jobComplete: true }];
      metadata = [{ status: { errorResult: {} } }];
      await assert.rejects(hook.run('SELECT 1'), /BigQuery query failed/);
      let count = 0;
      client.createQueryJob = async () => [{
        async getQueryResults(options) {
          polls.push(options);
          return ++count === 1 ? [[], { pageToken: 'next' }, { jobComplete: false }]
            : [[], null, { jobComplete: true }];
        },
        async getMetadata() { return [{ status: {} }]; },
      }];
      await hook.run('SELECT 1');
      assert.deepEqual(polls.slice(-2), [
        { maxResults: 0, autoPaginate: false },
        { pageToken: 'next', maxResults: 0, autoPaginate: false },
      ]);
    } finally { await hook.close(); }
  });
});
