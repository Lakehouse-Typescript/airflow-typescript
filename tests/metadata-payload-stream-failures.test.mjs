import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore } from '../dist/index.js';
import { encodeExecutionPayload, executionPayloadSha256 } from '../dist/executor/execution-api.js';

test('payload decoding closes streams and preserves storage failures', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const selectFrom = store.db.selectFrom;
  const payload = encodeExecutionPayload({ value: 1 });
  const hash = executionPayloadSha256(payload);
  const first = { chunk_index: 0, chunk_count: 1, payload_sha256: hash, payload_chunk: payload };
  const failure = new Error('Storage unavailable');
  try {
    await store.initialize();
    for (const mode of ['read', 'close', 'inconsistent']) {
      let reads = 0;
      let closed = 0;
      const rows = {
        async next() {
          if (reads++ === 0) return { done: false, value: first };
          if (mode === 'read') throw failure;
          if (mode === 'inconsistent' && reads === 2) {
            return { done: false, value: { ...first, chunk_index: 1, chunk_count: 2 } };
          }
          return { done: true };
        },
        async return() {
          closed++;
          if (mode === 'close') throw failure;
          return { done: true };
        },
      };
      const query = {
        innerJoin() { return this; }, select() { return this; }, where() { return this; },
        orderBy() { return this; }, stream() { return rows; },
      };
      store.db.selectFrom = (table) => {
        assert.equal(table, 'task_workload_payload_chunks as chunk');
        return query;
      };
      const decode = () => store.decodeTaskWorkloadPayloadUpload('work', 'worker', '00000000-0000-4000-8000-000000000001');
      if (mode === 'inconsistent') assert.equal(await decode(), null);
      else await assert.rejects(decode, (error) => error.cause === failure && error.message.includes(mode));
      assert.equal(closed, 1);
    }
  } finally {
    store.db.selectFrom = selectFrom;
    await store.close();
  }
});
