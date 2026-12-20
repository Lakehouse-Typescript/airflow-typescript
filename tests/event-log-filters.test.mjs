import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} combines event log filters and preserves nullable coordinates`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'event_filters_' + randomUUID();
    const day = (value) => new Date(`2026-01-0${value}T00:00:00Z`);
    const rows = [
      { when: day(1), event: 'queued', taskId: 'extract', runId: 'run_a', owner: 'user03',
        ownerDisplayName: 'Sample User 03', teamName: 'data', mapIndex: 0, tryNumber: 1,
        regionId: 'loop_a', regionIndex: 1, taskInstanceId: 'instance_a' },
      { when: day(2), event: 'success', taskId: 'extract', runId: 'run_a', owner: 'user03',
        ownerDisplayName: 'Sample User 03', teamName: 'data', mapIndex: 1, tryNumber: 2,
        regionId: 'loop_b', regionIndex: 2, taskInstanceId: 'instance_b' },
      { when: day(3), event: 'failed', taskId: 'load', runId: 'run_b', owner: 'user06',
        ownerDisplayName: 'Sample User 06', teamName: 'finance' },
    ];
    try {
      const saved = [];
      for (const row of rows) saved.push(await store.appendEventLog({ ...row, dagId }));
      const check = async (options, indexes) => {
        const page = await store.listEventLogs({ dagId, ...options });
        assert.deepEqual(page.items.map((row) => row.eventLogId), indexes.map((index) => saved[index].eventLogId));
        assert.equal(page.totalEntries, indexes.length);
      };
      await check({ includedEvents: ['queued', 'success'], excludedEvents: ['queued'], teams: ['data'] }, [1]);
      await check({ before: day(3), after: new Date(+day(1) - 1) }, [0, 1]);
      await check({ taskInstanceId: 'instance_b', mapIndex: 1, tryNumber: 2, regionId: 'loop_b', regionIndex: 2 }, [1]);
      await check({ mapIndex: null, tryNumber: null, regionId: null, regionIndex: null, owner: 'user06' }, [2]);
      await check({ taskIdPattern: 'EXTR', runIdPrefixPattern: 'run_a', ownerDisplayNamePattern: 'USER 03',
        eventPrefixPattern: 'suc' }, [1]);
      await check({ taskIdPrefixPattern: 'lo', ownerPrefixPattern: 'user06', ownerDisplayNamePrefixPattern: 'Sample User 06',
        eventPattern: 'fail' }, [2]);
      await check({ dagIdPattern: '~', taskIdPattern: 'extract|load', runIdPattern: 'run_b' }, [2]);
      await check({ dagIdPrefixPattern: dagId, includedEvents: [], excludedEvents: [], teams: [] }, [0, 1, 2]);
      await assert.rejects(store.listEventLogs({ regionIndex: 1 }), /region_id/);
      await assert.rejects(store.listEventLogs({ before: new Date(NaN) }), /valid date/);
      await assert.rejects(store.listEventLogs({ orderBy: Array(11).fill('id') }), /order_by|Ordering/);
      await assert.rejects(store.listEventLogs({ orderBy: ['unknown'] }), /order_by/);
    } finally {
      try { await store.db.deleteFrom('event_logs').where('dag_id', '=', dagId).execute(); }
      finally { await store.close(); }
    }
  });
}
