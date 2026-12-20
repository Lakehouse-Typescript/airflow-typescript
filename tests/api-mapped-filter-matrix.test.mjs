import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('mapped task filters and ordering respect instance and run metadata', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const mapped = task('mapped', (_, { value }) => value, {
    operatorName: 'ReportOperator', queue: 'reports', mapIndexTemplate: '{{ task.parameters.value }}',
  }).expand({ value: ['alpha', 'beta', 'gamma', 'delta'] });
  const dag = new DAG({ dagId: 'mapped_filters', tasks: [mapped] });
  const get = async (query) => {
    const path = '/api/v2/dags/mapped_filters/dagRuns/run/taskInstances/mapped/listMapped';
    const response = await api.app.inject({ method: 'GET', url: path + '?' + new URLSearchParams(query),
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, 200, JSON.stringify(query) + ': ' + response.body);
    return response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, {
      runId: 'run', logicalDate: new Date('2026-01-02T00:00:00Z'),
      runAfter: new Date('2026-01-03T00:00:00Z'),
      dataInterval: { start: new Date('2026-01-02T00:00:00Z'), end: new Date('2026-01-03T00:00:00Z') },
    });
    for (let index = 0; index < 4; index++) {
      const date = '2026-01-0' + (index + 1) + 'T12:00:00.000Z';
      await store.db.updateTable('task_instances').set({
        state: index === 3 ? 'skipped' : 'success',
        try_number: index + 1,
        start_date: index === 3 ? null : date,
        end_date: index === 3 ? null : date,
        duration_ms: index === 3 ? null : (index + 1) * 1000,
        executor: index === 3 ? 'OtherExecutor' : 'LocalExecutor',
        updated_at: date,
      }).where('dag_id', '=', 'mapped_filters').where('run_id', '=', 'run')
        .where('task_id', '=', 'mapped').where('map_index', '=', index).execute();
    }

    const cases = [
      [{ state: 'success' }, [0, 1, 2]], [{ state: 'skipped' }, [3]],
      [{ pool: 'default_pool' }, [0, 1, 2, 3]], [{ pool: 'missing' }, []],
      [{ pool_name_pattern: 'DEFAULT' }, [0, 1, 2, 3]], [{ pool_name_pattern: 'missing' }, []],
      [{ pool_name_pattern: 'default%pool' }, [0, 1, 2, 3]],
      [{ pool_name_prefix_pattern: 'default' }, [0, 1, 2, 3]], [{ pool_name_prefix_pattern: 'other' }, []],
      [{ queue: 'reports' }, [0, 1, 2, 3]], [{ queue: 'missing' }, []],
      [{ queue_name_pattern: 'REPORT' }, [0, 1, 2, 3]], [{ queue_name_pattern: 'missing' }, []],
      [{ queue_name_pattern: 'r_ports' }, [0, 1, 2, 3]],
      [{ queue_name_prefix_pattern: 'report' }, [0, 1, 2, 3]], [{ queue_name_prefix_pattern: 'other' }, []],
      [{ queue_name_prefix_pattern: 'report!!!' }, [0, 1, 2, 3]],
      [{ executor: 'OtherExecutor' }, [3]], [{ executor: 'missing' }, []],
      [{ version_number: '1' }, [0, 1, 2, 3]], [{ version_number: '99' }, []],
      [{ try_number: '2' }, [1]], [{ try_number: '99' }, []],
      [{ operator: 'ReportOperator' }, [0, 1, 2, 3]], [{ operator: 'missing' }, []],
      [{ operator_name_pattern: 'report' }, [0, 1, 2, 3]], [{ operator_name_pattern: 'missing' }, []],
      [{ operator_name_prefix_pattern: 'Report' }, [0, 1, 2, 3]], [{ operator_name_prefix_pattern: 'Other' }, []],
      [{ map_index: '2' }, [2]], [{ map_index: '99' }, []],
      [{ rendered_map_index_pattern: 'ALPHA' }, [0]], [{ rendered_map_index_pattern: 'missing' }, []],
      [{ rendered_map_index_pattern: 'a_ph%' }, [0]], [{ rendered_map_index_pattern: 'a.ph%' }, []],
      [{ rendered_map_index_prefix_pattern: 'gam' }, [2]], [{ rendered_map_index_prefix_pattern: 'missing' }, []],
      [{ duration_gte: '2', duration_lt: '3' }, [1]],
      [{ start_date_gte: '2026-01-02T12:00:00Z', start_date_lt: '2026-01-04T00:00:00Z' }, [1, 2]],
      [{ updated_at_gt: '2026-01-03T12:00:00Z' }, [3]],
      [{ logical_date_lte: '2026-01-02T00:00:00Z' }, [0, 1, 2, 3]],
      [{ run_after_lt: '2026-01-03T00:00:00Z' }, []],
    ];
    for (const [query, expected] of cases) {
      const page = await get(query);
      assert.equal(page.total_entries, expected.length, JSON.stringify(query));
      assert.deepEqual(page.task_instances.map((item) => item.map_index), expected, JSON.stringify(query));
    }

    for (const field of ['id', 'state', 'duration', 'start_date', 'end_date', 'map_index',
      'try_number', 'logical_date', 'run_after', 'rendered_map_index', 'operator']) {
      for (const descending of [false, true]) {
        const page = await get({ order_by: (descending ? '-' : '') + field });
        assert.equal(page.total_entries, 4);
        assert.equal(new Set(page.task_instances.map((item) => item.map_index)).size, 4);
        const value = (item) => item[field];
        const compare = (left, right) => {
          const a = value(left), b = value(right);
          if (a === b) return 0;
          if (a === null) return -1;
          if (b === null) return 1;
          return a < b ? -1 : 1;
        };
        for (let index = 1; index < page.task_instances.length; index++) {
          const compared = compare(page.task_instances[index - 1], page.task_instances[index]);
          assert.ok(descending ? compared >= 0 : compared <= 0, field + ' ' + descending);
        }
      }
    }
    for (const field of ['data_interval_start', 'data_interval_end']) {
      const ascending = await get({ order_by: field });
      const descending = await get({ order_by: '-' + field });
      assert.deepEqual(ascending.task_instances.map((item) => item.id),
        descending.task_instances.map((item) => item.id).reverse());
    }
  } finally { await api.close(); await store.close(); }
});
