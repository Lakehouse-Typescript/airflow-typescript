import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('bulk scheduling changes use the same owner and tag filters as DAG listing', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const dags = [
    new DAG({ dagId: 'filter_alpha', owner: ['Finance Team'], tags: ['daily', 'finance'],
      isPausedUponCreation: false, tasks: [task('work', () => 1)] }),
    new DAG({ dagId: 'filter_beta', owner: ['Analytics'], tags: ['daily'],
      isPausedUponCreation: false, tasks: [task('work', () => 1)] }),
    new DAG({ dagId: 'filter_gamma', owner: ['FINANCE Ops'], tags: ['finance'],
      isPausedUponCreation: true, tasks: [task('work', () => 1)] }),
    new DAG({ dagId: 'filter_unowned', tags: ['finance'], tasks: [task('work', () => 1)] }),
  ];
  const patch = async (query, body, status = 200) => {
    const response = await api.app.inject({ method: 'PATCH', url: '/api/v2/dags?' + query,
      headers: { authorization: 'Bearer test' }, payload: body });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    for (const dag of dags) await store.saveDagDefinition(dag.toDefinition());
    const listed = await store.listDagDefinitions({ dagIdPrefixPattern: 'filter_', owners: ['finance'] });
    assert.deepEqual(listed.items.map((item) => item.definition.dagId), ['filter_alpha', 'filter_gamma']);
    const page = await patch('dag_id_prefix_pattern=filter_&owners=finance&limit=1', { scheduling_state: 'draining' });
    assert.equal(page.total_entries, 2);
    assert.equal(page.dags[0].dag_id, 'filter_alpha');
    assert.equal((await store.getDagDefinitionRecord('filter_gamma')).schedulingState, 'draining');
    assert.equal((await store.getDagDefinitionRecord('filter_beta')).schedulingState, 'active');
    const filtered = await patch('dag_id_prefix_pattern=filter_&owners=finance&tags=daily&paused=false', { is_paused: true });
    assert.deepEqual(filtered.dags.map((item) => item.dag_id), ['filter_alpha']);
    const none = await patch('dag_id_prefix_pattern=filter_&owners=unknown', { is_paused: false });
    assert.equal(none.total_entries, 0);
    await patch('dag_id_prefix_pattern=filter_', { is_paused: true, scheduling_state: 'paused' }, 422);
    await patch('dag_id_prefix_pattern=filter_&update_mask=unknown', { is_paused: true }, 400);
    await patch('dag_id_prefix_pattern=filter_&update_mask=scheduling_state', { is_paused: true }, 422);
    assert.equal((await patch('owners=finance', { is_paused: false })).total_entries, 0);
  } finally { await api.close(); await store.close(); }
});
