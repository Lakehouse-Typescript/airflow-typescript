import assert from 'node:assert/strict';
import test from 'node:test';
import { AssetPartitionWaitMonitor } from '../dist/asset-partition-wait-monitor.js';

test('partition warning checks page, wrap, and recheck changed configuration', async () => {
  const key = 'AIRFLOW__SCHEDULER__PENDING_PARTITIONED_DAG_RUN_TIMEOUT';
  const previous = process.env[key];
  const ids = Array.from({ length: 101 }, (_, index) => 'dag_' + String(index).padStart(3, '0'));
  const configure = (values) => { process.env[key] = JSON.stringify(Object.fromEntries(values.map((id) => [id, 30]))); };
  const checked = [], refreshed = [];
  const store = {
    async listUnregisteredDagIds(batch) {
      checked.push([...batch]);
      return batch.filter((id) => id === ids[100]);
    },
    async listPendingPartitionWarningDagIds(configured, cursor, limit) {
      assert.equal(limit, 100);
      return ids.slice(0, 100).filter((id) => configured.includes(id) && (cursor === null || id > cursor)).slice(0, limit);
    },
    async refreshPendingPartitionedDagWarnings(timeouts, now, batch) {
      assert.equal(timeouts[batch[0]], 30);
      refreshed.push({ time: +now, batch: [...batch] });
    },
  };
  const monitor = new AssetPartitionWaitMonitor(store);
  const at = (minute) => new Date(Date.UTC(2026, 0, 1, 0, minute));
  try {
    configure(ids);
    assert.deepEqual(await monitor.check(at(0)), []);
    assert.deepEqual(checked[0], ids.slice(0, 100));
    assert.equal(refreshed[0].batch.length, 100);
    assert.deepEqual(await monitor.check(new Date(+at(0) + 1000)), []);
    assert.equal(checked.length, 1);
    assert.deepEqual(await monitor.check(at(1)), [ids[100]]);
    assert.deepEqual(checked[1], [ids[100]]);
    assert.equal(refreshed[1].batch[0], ids[0]);
    configure(ids.slice(1));
    await monitor.check(at(2));
    configure(ids);
    await monitor.check(at(3));
    assert.deepEqual(checked.at(-1), [ids[0]]);
  } finally {
    if (previous === undefined) delete process.env[key];
    else process.env[key] = previous;
  }
});
