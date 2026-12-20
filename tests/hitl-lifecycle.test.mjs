import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, SchedulerService, task } from '../dist/index.js';

async function until(predicate) {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    const result = await predicate();
    if (result) return result;
    await delay(10);
  }
  throw new Error('Timed out waiting for the task state.');
}

test('human input survives successive deferrals and validates responses', { timeout: 40_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const work = task('approve', async ({ requestInput }) => {
    const first = await requestInput({
      subject: 'Release approval', body: 'Review release', options: ['approve', 'reject'],
      defaults: ['reject'], params: { comment: '' },
    });
    const second = await requestInput({
      subject: 'Confirm deployment', options: ['now', 'later'], multiple: true,
    });
    return [first.chosenOptions, first.paramsInput, second.chosenOptions];
  });
  const dag = new DAG({ dagId: 'approval', tasks: [work] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, expected = 200) => {
    const response = await api.app.inject({
      method, url: '/api/v2/' + path, headers: { authorization: 'Bearer test' },
      ...(payload === undefined ? {} : { payload }),
    });
    assert.equal(response.statusCode, expected, method + ' ' + path + ': ' + response.body);
    return response.json();
  };
  const root = 'dags/approval/dagRuns/run';
  const detail = root + '/taskInstances/approve/-1/hitlDetails';
  const waitForRequest = (subject) => until(async () => {
    const record = await store.getHITLDetail('approval', 'run', 'approve');
    return record?.subject === subject && record.respondedAt === null && record;
  });
  try {
    await scheduler.runOnce();
    await request('POST', 'dags/approval/dagRuns', { dag_run_id: 'run', logical_date: null });
    await scheduler.runOnce();
    const first = await waitForRequest('Release approval');
    assert.equal(first.requestIndex, 1);
    assert.deepEqual(first.options, ['approve', 'reject']);
    assert.equal((await request('GET', root + '/hitlDetails?response_received=false&subject_search=Release&order_by=-created_at')).total_entries, 1);
    assert.equal((await request('GET', detail)).subject, 'Release approval');
    assert.equal((await request('GET', detail + '/tries/1')).subject, 'Release approval');
    await request('GET', detail + '/tries/99', undefined, 404);
    await request('PATCH', detail, { chosen_options: ['unknown'] }, 400);
    await request('PATCH', detail, { chosen_options: ['approve', 'reject'] }, 400);
    await request('PATCH', detail, { chosen_options: ['approve'], params_input: { __type__: 'reserved' } }, 400);
    await request('PATCH', detail, {
      chosen_options: ['approve'], request_created_at: '2000-01-01T00:00:00.000Z',
    }, 409);
    const submitted = await request('PATCH', detail, {
      chosen_options: ['approve'], params_input: { comment: 'Ready' },
      request_created_at: first.createdAt.toISOString(),
    });
    assert.deepEqual(submitted.chosen_options, ['approve']);
    await request('PATCH', detail, { chosen_options: ['approve'] }, 409);
    await scheduler.runOnce();
    await waitForRequest('Confirm deployment');
    const respondent = encodeURIComponent(submitted.responded_by.id);
    assert.equal((await request('GET', root + '/hitlDetails?response_received=true&responded_by_user_id=' + respondent)).total_entries, 1);
    await request('PATCH', detail, { chosen_options: ['now', 'later'] });
    await scheduler.runOnce();
    await until(async () => (await store.getDagRun('approval', 'run'))?.state === 'success');
    const instance = await store.getTaskInstance('approval', 'run', 'approve', -1);
    assert.deepEqual(instance.result, [['approve'], { comment: 'Ready' }, ['now', 'later']]);
    const details = await store.listHITLDetails('approval', 'run', { taskId: 'approve' });
    assert.equal(details.totalEntries, 2);
    assert.ok((await store.getHITLTaskInstanceAttempts(details.items)).length >= 1);
  } finally {
    await scheduler.stop();
    await api.close();
    await store.close();
  }
});

test('human input times out with defaults or an error', { timeout: 40_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const work = task('wait', async ({ requestInput }) => {
    const fallback = await requestInput({
      subject: 'Fallback', options: ['yes', 'no'], defaults: ['no'], responseTimeoutMs: 5,
    });
    try {
      await requestInput({ subject: 'No fallback', options: ['yes'], responseTimeoutMs: 5 });
    } catch (error) {
      if (error.name === 'TaskDeferralSignal') throw error;
      return { fallback, error: error.name, message: error.message };
    }
  });
  const dag = new DAG({ dagId: 'timeouts', tasks: [work] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    await scheduler.runOnce();
    const created = await api.app.inject({ method: 'POST', url: '/api/v2/dags/timeouts/dagRuns',
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null } });
    assert.equal(created.statusCode, 200, created.body);
    for (let count = 0; count < 100 && (await store.getDagRun('timeouts', 'run'))?.state !== 'success'; count++) {
      await scheduler.runOnce();
      await scheduler.triggerer.runOnce();
      await delay(10);
    }
    const instance = await store.getTaskInstance('timeouts', 'run', 'wait', -1);
    assert.equal(instance.state, 'success', JSON.stringify(instance));
    assert.equal(instance.result.fallback.timedOut, true);
    assert.deepEqual(instance.result.fallback.chosenOptions, ['no']);
    assert.equal(instance.result.error, 'HITLTimeoutError');
    assert.match(instance.result.message, /timed out/);
  } finally {
    await scheduler.stop();
    await api.close();
    await store.close();
  }
});
