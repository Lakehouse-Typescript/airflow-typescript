import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { encode } from '@msgpack/msgpack';
import { createPostgresMetadataStore, createSqliteMetadataStore } from '../dist/index.js';

const token = (value) => Buffer.from(encode(value)).toString('base64url');
const legacy = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} event log cursors preserve null ordering and reject incompatible tokens`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'event_cursor_' + randomUUID();
    const list = (options) => store.listEventLogs({ dagId, ...options });
    try {
      for (const [index, owner] of [null, 'beta', 'alpha', null, 'beta', 'alpha'].entries()) {
        await store.appendEventLog({ dagId, owner, event: 'state',
          when: new Date(Date.UTC(2026, 0, index + 1)) });
      }
      const missingFields = await list({ owner: null, mapIndex: null, tryNumber: null, regionId: null, regionIndex: null });
      assert.equal(missingFields.totalEntries, 2);
      const named = await list({ owner: 'alpha', mapIndex: null, ownerPrefixPattern: 'al', eventPattern: 'state' });
      assert.equal(named.totalEntries, 2);
      for (const orderBy of [['owner', 'id'], ['-owner', '-dttm'], ['logical_date', '-id']]) {
        const expected = (await list({ orderBy })).items.map((row) => row.eventLogId);
        const pages = [];
        let cursor = '';
        do {
          const page = await list({ orderBy, cursor, limit: 2 });
          pages.push(page);
          cursor = page.nextCursor;
        } while (cursor !== null && pages.length < 10);
        assert.deepEqual(pages.flatMap((page) => page.items.map((row) => row.eventLogId)), expected);
        const previous = await list({ orderBy, cursor: pages[1].previousCursor, limit: 2 });
        assert.deepEqual(previous.items.map((row) => row.eventLogId), expected.slice(0, 2));
      }
      assert.equal((await list({ cursor: legacy({ offset: 2 }), limit: 2 })).items.length, 2);
      assert.equal((await list({ boundedTotalEntries: true })).totalEntriesLimit, 50_000);
      for (const [options, error] of [
        [{ cursor: '', limit: 0 }, /at least 1/], [{ cursor: '', orderBy: ['extra'] }, /extra/],
        [{ cursor: '!' }, /Invalid cursor/], [{ cursor: 'A' }, /Invalid cursor/],
        [{ cursor: Buffer.from('{').toString('base64url') }, /Invalid cursor/], [{ cursor: '_w' }, /Invalid cursor/],
        [{ cursor: legacy({ offset: -1 }) }, /Invalid cursor/], [{ cursor: token(1) }, /structure/],
        [{ cursor: token([]) }, /query shape/], [{ cursor: token([false]) }, /Invalid cursor/],
        [{ cursor: token(['bad', 1]), orderBy: ['dttm'] }, /Invalid cursor/],
        [{ cursor: token([false, 1]), orderBy: ['owner'] }, /Invalid cursor/],
      ]) await assert.rejects(list(options), error);
      await assert.rejects(store.getEventLog(0), /positive safe integer/);
    } finally {
      try { await store.db.deleteFrom('event_logs').where('dag_id', '=', dagId).execute(); }
      finally { await store.close(); }
    }
  });
}
