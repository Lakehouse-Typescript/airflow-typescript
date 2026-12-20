import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { GoogleAuth } from 'google-auth-library';
import { runWithTaskContext } from '../dist/context.js';
import { bigqueryConnectionTestProvider, BigQueryHook } from '../providers/bigquery/dist/index.js';
import { gcsConnectionTestProvider, GCSHook } from '../providers/gcs/dist/index.js';

const connection = (type) => ({ id: 'cloud', type, host: null, schema: null,
  login: null, password: null, port: null, extra: { project_id: 'project' } });

test('Google Cloud checks report missing credentials and use default connections', async (t) => {
  let token = 'access-token';
  t.mock.method(GoogleAuth.prototype, 'getAccessToken', async () => token);
  assert.match(await gcsConnectionTestProvider.testConnection(connection('google_cloud_platform')), /credentials are available/);
  token = null;
  await assert.rejects(gcsConnectionTestProvider.testConnection(connection('google_cloud_platform')), /access token/);

  await runWithTaskContext({ client: { async getConnection() { return null; } } }, async () => {
    for (const hook of [new GCSHook({ gcpConnId: 'missing' }), new BigQueryHook({ gcpConnId: 'missing' })]) {
      const client = await hook.getConnection();
      assert.ok(client);
      assert.equal(await hook.getConnection(), client);
      await hook.close();
    }
  });
});

for (const [name, provider, type] of [
  ['Storage', gcsConnectionTestProvider, 'google_cloud_platform'],
  ['BigQuery', bigqueryConnectionTestProvider, 'gcpbigquery'],
]) {
  test(`${name} checks release abort listeners after cancellation and timeout`, async (t) => {
    const pending = () => new Promise(() => {});
    t.mock.method(name === 'Storage' ? GoogleAuth.prototype : BigQuery.prototype,
      name === 'Storage' ? 'getAccessToken' : 'createQueryJob', pending);
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const controller = new AbortController();
    const cancelled = provider.testConnection(connection(type), { signal: controller.signal });
    assert.equal(getEventListeners(controller.signal, 'abort').length, 1);
    controller.abort();
    await assert.rejects(cancelled, /aborted/);
    assert.equal(getEventListeners(controller.signal, 'abort').length, 0);

    const timeout = new AbortController();
    const timedOut = provider.testConnection(connection(type), { signal: timeout.signal });
    t.mock.timers.tick(10_000);
    await assert.rejects(timedOut, /timed out/);
    assert.equal(getEventListeners(timeout.signal, 'abort').length, 0);
  });
}
