import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, SchedulerService, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} filters human-input requests and respondents before pagination`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 40_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'hitl_filter_' + randomUUID();
    const work = (id, subject, body) => task(id, async ({ requestInput }) => {
      return await requestInput({ subject, body, options: ['yes', 'no'] });
    });
    const dag = new DAG({ dagId, tasks: [
      work('review_alpha', 'Review Alpha', 'Approve invoice'),
      work('review_beta', 'Review Beta', 'Approve shipment'),
      work('confirm', 'Confirm release', 'Release checklist'),
    ] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    try {
      await scheduler.runOnce();
      const created = await api.app.inject({ method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
        headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null } });
      assert.equal(created.statusCode, 200, created.body);
      await scheduler.runOnce();
      let page;
      const deadline = Date.now() + 20_000;
      do {
        page = await store.listHITLDetails(dagId, 'run');
        if (page.totalEntries === 3) break;
        await delay(20);
      } while (Date.now() < deadline);
      assert.equal(page.totalEntries, 3);
      await scheduler.stop();
      await store.submitHITLResponse({ dagId, runId: 'run', taskId: 'review_alpha', mapIndex: -1,
        chosenOptions: ['yes'], paramsInput: {}, respondedByUser: { id: 'user-1', name: 'Reviewer' } });

      const filtered = await store.listHITLDetails('~', '~', {
        dagIdPrefixPattern: dagId, taskIdPrefixPattern: 'review_', subjectSearch: 'Alpha|Beta',
        bodySearch: 'invoice|shipment', states: ['awaiting_input'], orderBy: ['-subject'], limit: 1,
      });
      assert.equal(filtered.totalEntries, 2);
      assert.equal(filtered.items[0].taskId, 'review_beta');
      const second = await store.listHITLDetails(dagId, 'run', { taskIdPattern: 'review_',
        orderBy: ['-subject'], limit: 1, offset: 1 });
      assert.equal(second.items[0].taskId, 'review_alpha');
      const responded = await store.listHITLDetails(dagId, 'run', { responseReceived: true,
        respondedByUserIds: ['user-1'], respondedByUserNames: ['Reviewer'],
        createdAtGte: new Date(Math.min(...page.items.map((item) => item.createdAt.getTime()))),
        orderBy: ['responded_by_user_name'] });
      assert.equal(responded.totalEntries, 1);
      assert.equal(responded.items[0].taskId, 'review_alpha');
      const response = await api.app.inject({ method: 'GET',
        url: `/api/v2/dags/${dagId}/dagRuns/run/hitlDetails?response_received=true&responded_by_user_name=Reviewer&order_by=-created_at`,
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, 200, response.body);
      assert.equal(response.json().hitl_details[0].task_instance.task_id, 'review_alpha');
      await assert.rejects(store.listHITLDetails(dagId, 'run', { regionIndex: 1 }), /region_id/);
      await assert.rejects(store.listHITLDetails(dagId, 'run', { orderBy: ['unknown'] }), /order_by/);
    } finally {
      await scheduler.stop();
      await api.close();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
