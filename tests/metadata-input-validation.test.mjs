import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore } from '../dist/index.js';

const date = (day) => new Date(Date.UTC(2026, 0, day));

test('event log filters combine patterns, dates and nullable fields', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const entries = [
      { when: date(1), event: 'queued', dagId: 'Orders', taskId: 'load', runId: 'r1',
        owner: 'Operations', ownerDisplayName: 'Team Alpha', teamName: 'finance' },
      { when: date(2), event: 'success', dagId: 'Orders', taskId: 'save', runId: 'r1',
        owner: 'Operations', ownerDisplayName: 'Team Alpha', teamName: 'finance' },
      { when: date(3), event: 'failed', dagId: 'inventory', taskId: 'load', runId: 'r2',
        owner: 'Support', ownerDisplayName: 'Team Beta', teamName: 'ops' },
      { when: date(4), event: 'system' },
    ];
    const rows = [];
    for (const entry of entries) rows.push(await store.appendEventLog(entry));
    const ids = async (options) => (await store.listEventLogs({ ...options, orderBy: ['id'] }))
      .items.map((row) => row.eventLogId);
    assert.deepEqual(await ids({ dagIdPattern: 'orders|inventory', taskIdPattern: 'load',
      ownerDisplayNamePattern: 'team', eventPrefixPattern: 'q|f' }), [rows[0].eventLogId, rows[2].eventLogId]);
    assert.deepEqual(await ids({ dagIdPrefixPattern: 'Ord', ownerPrefixPattern: 'Oper',
      runIdPrefixPattern: 'r1', taskIdPrefixPattern: 's', after: date(1), before: date(3) }), [rows[1].eventLogId]);
    assert.deepEqual(await ids({ ownerDisplayNamePrefixPattern: 'Team B', eventPattern: 'fail' }), [rows[2].eventLogId]);
    assert.deepEqual(await ids({ dagIdPattern: '~|Orders', dagId: null }), [rows[3].eventLogId]);
    assert.deepEqual(await ids({ includedEvents: ['queued', 'success', 'failed'],
      excludedEvents: ['queued'], teams: ['finance'] }), [rows[1].eventLogId]);
    for (const options of [
      { mapIndex: 0.5 }, { tryNumber: NaN }, { regionIndex: 1 }, { regionId: 'r', regionIndex: -2 },
      { before: new Date(NaN) }, { after: 'yesterday' }, { includedEvents: [''] },
      { dagIdPattern: 'a'.repeat(2001) }, { ownerDisplayNamePrefixPattern: 1 },
      { orderBy: ['unknown'] }, { orderBy: Array(11).fill('id') },
    ]) await assert.rejects(store.listEventLogs(options), /safe integer|region|date|filter|pattern|order_by|Ordering/i);
  } finally { await store.close(); }
});

test('workloads, backfills and variables reject invalid metadata before writing', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const workload = { workloadId: 'w', dagId: 'dag', runId: 'run', taskId: 'task', mapIndex: -1,
    tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'data' };
  const backfill = { dagId: 'dag', fromDate: date(1), toDate: date(2) };
  try {
    for (const [input, error] of [
      [null, /object/], [{ ...workload, bundleVersion: 'invalid' }, /SHA-256/],
      [{ ...workload, mapIndex: -2 }, /map index/], [{ ...workload, tryNumber: 0 }, /try number/],
      [{ ...workload, payload: '' }, /payload/], [{ ...workload, payloadUploadId: 'upload' }, /complete reference/],
      [{ ...workload, payload: '', payloadUploadId: '00000000-0000-4000-8000-000000000001', payloadChunkCount: 0,
        payloadSha256: 'a'.repeat(64) }, /chunk count/],
    ]) await assert.rejects(store.enqueueTaskWorkload(input), error);
    await assert.rejects(store.enqueueTaskWorkload(workload, new Date(NaN)), /creation time/);
    for (const [change, error] of [
      [{ dagId: '' }, /DAG ID/], [{ fromDate: new Date(NaN) }, /fromDate/],
      [{ toDate: new Date(NaN) }, /toDate/], [{ fromDate: date(3) }, /at or before/],
      [{ reprocessBehavior: 'always' }, /reprocessBehavior/], [{ runBackwards: 1 }, /runBackwards/],
      [{ runOnLatestVersion: 1 }, /runOnLatestVersion/], [{ drainDag: 1 }, /drainDag/],
    ]) await assert.rejects(store.createBackfill({ ...backfill, ...change }, []), error);
    await assert.rejects(store.createVariable('key', 1), /values must be strings/);
    await assert.rejects(store.createVariable('key', 'value', 'x'.repeat(5001)), /descriptions/);
    await assert.rejects(store.createVariable('key', 'value', null, new Date(NaN)), /update time/);
    assert.equal((await store.listVariables()).totalEntries, 0);
  } finally { await store.close(); }
});
