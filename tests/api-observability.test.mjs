import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore } from '../dist/index.js';

test('health, jobs, plugins and configuration expose runtime information', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({
    metadataStore: store, apiToken: 'test', logger: false, componentHealthThresholdMs: 60_000,
    airflowPlugins: [{ name: 'reports', macros: { twice: (n) => n * 2 } }],
    pluginImportErrors: [{ source: 'optional.mjs', error: 'unavailable' }],
    connectionProviders: [{ name: 'example', airflowProvider: {
      packageName: 'example-provider', description: 'Example provider', version: '1.0',
      documentationUrl: 'https://example.com', providerInfo: { connection_types: ['example'] },
    } }],
  });
  const key = 'AIRFLOW__API__EXPOSE_CONFIG';
  const previous = process.env[key];
  const request = async (path, status = 200, headers = {}) => {
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test', ...headers } });
    assert.equal(response.statusCode, status, path + ': ' + response.body.slice(0, 500));
    return response;
  };
  try {
    const now = new Date();
    await store.heartbeatComponent({ instanceId: 'scheduler', component: 'scheduler', hostname: 'host-a', heartbeatAt: now });
    await store.heartbeatComponent({ instanceId: 'triggerer', component: 'triggerer', hostname: 'host-b', heartbeatAt: now });
    await store.heartbeatComponent({ instanceId: 'old', component: 'dag_processor', hostname: 'host-c',
      heartbeatAt: new Date(+now - 120_000) });
    await store.stopComponentHeartbeat('old', now);
    const health = (await request('monitor/health')).json();
    assert.equal(health.metadatabase.status, 'healthy');
    assert.equal(health.scheduler.status, 'healthy');
    assert.equal(health.triggerer.status, 'healthy');
    assert.ok((await request('version')).json().version);
    assert.equal((await request('jobs?job_state=running&is_alive=true&order_by=-start_date')).json().total_entries, 2);
    assert.equal((await request('jobs?job_type=DagProcessorJob&job_state=success')).json().total_entries, 1);
    assert.equal((await request('jobs?hostname=host-a&start_date_gte=' + encodeURIComponent(new Date(+now - 1000).toISOString())))
      .json().total_entries, 1);
    assert.equal((await request('jobs?end_date_gte=' + encodeURIComponent(now.toISOString()))).json().total_entries, 1);
    await request('jobs?order_by=unknown', 400);
    await request('jobs?start_date_gte=invalid', 400);
    assert.equal((await request('plugins')).json().plugins[0].name, 'reports');
    assert.equal((await request('plugins/importErrors')).json().total_entries, 1);
    assert.equal((await request('providers')).json().providers[0].package_name, 'example-provider');
    assert.equal((await request('providers/example-provider')).json().provider_info.name, 'example');
    await request('providers/missing', 404);

    delete process.env[key];
    await request('config', 403);
    process.env[key] = 'non-sensitive-only';
    const config = (await request('config?section=core')).json();
    assert.ok(config.sections.some((section) => section.name === 'core'));
    const text = await request('config/section/core/option/default_timezone', 200, { accept: 'text/plain' });
    assert.match(text.body, /default_timezone/);
    await request('config?section=missing', 404);
    await request('config/section/core/option/missing', 404);
    await request('config', 406, { accept: 'application/xml' });
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await api.close(); await store.close();
  }
});

test('event logs filter and paginate in both directions', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (query, status = 200) => {
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/' + query,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, query + ': ' + response.body);
    return response.json();
  };
  try {
    const logs = [];
    for (let i = 0; i < 6; i++) {
      logs.push(await store.appendEventLog({
        when: new Date(Date.UTC(2026, 0, i + 1)), event: i % 2 ? 'retry' : 'success',
        dagId: 'reports', taskId: 'work', runId: 'run', mapIndex: -1, tryNumber: 1,
        owner: 'operator', ownerDisplayName: 'Operator', extra: JSON.stringify({ index: i }), teamName: 'finance',
      }));
    }
    const first = await request('eventLogs?cursor=&limit=2&order_by=-dttm');
    assert.equal(first.total_entries, 6);
    assert.ok(first.next_cursor);
    const second = await request('eventLogs?cursor=' + encodeURIComponent(first.next_cursor) + '&limit=2&order_by=-dttm');
    assert.ok(second.previous_cursor);
    const previous = await request('eventLogs?cursor=' + encodeURIComponent(second.previous_cursor) + '&limit=2&order_by=-dttm');
    assert.deepEqual(previous.event_logs.map((log) => log.event_log_id), first.event_logs.map((log) => log.event_log_id));
    assert.equal((await request('eventLogs?dag_id=reports&included_events=success&owner_prefix_pattern=oper')).total_entries, 3);
    assert.equal((await request('eventLogs/' + logs[0].eventLogId)).event, 'success');
    await request('eventLogs/99999', 404);
    await request('eventLogs?cursor=bad!', 400);
    await request('eventLogs?cursor=&order_by=extra', 400);
    const legacy = Buffer.from(JSON.stringify({ offset: 2 })).toString('base64url');
    assert.equal((await request('eventLogs?cursor=' + legacy + '&limit=2')).event_logs.length, 2);
  } finally { await api.close(); await store.close(); }
});

test('bulk mutations redact values and bound stored audit context', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const create = async (entities) => {
    const response = await api.app.inject({ method: 'PATCH', url: '/api/v2/variables',
      headers: { authorization: 'Bearer test' }, payload: { actions: [{ action: 'create', entities }] } });
    assert.equal(response.statusCode, 200, response.body);
    assert.equal(response.json().create.success.length, entities.length);
  };
  try {
    await create([{ key: 'small', value: 'example' }]);
    await create(Array.from({ length: 14 }, (_, index) => ({
      key: 'bulk_' + index, value: 'example', description: 'd'.repeat(5_000),
    })));
    const logs = (await store.listEventLogs({ event: 'api_patch_variables' })).items;
    assert.equal(logs.length, 2);
    const contexts = logs.map((log) => JSON.parse(log.extra));
    const small = contexts.find((context) => context.body !== undefined);
    const large = contexts.find((context) => context.request_context !== undefined);
    assert.equal(small.body.actions[0].entities[0].value, '***');
    assert.equal(large.request_context, 'omitted because it exceeded 64000 characters');
    assert.equal(large.status_code, 200);
  } finally { await api.close(); await store.close(); }
});
