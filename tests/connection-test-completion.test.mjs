import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore } from '../dist/index.js';

test('connection test completion is idempotent and preserves changed ownership', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const now = new Date();
  const expires = new Date(now.getTime() + 60_000);
  const success = { status: true, message: 'Connected' };
  const enqueue = (connectionId, hash) => store.enqueueConnectionTestRequest({ connectionId, connType: 'example' }, hash, true);
  const claim = () => store.claimNextConnectionTestRequest('worker', 'default', now, expires);
  try {
    await assert.rejects(store.finishConnectionTestRequest('', 'worker', success), /identifier/);
    await assert.rejects(store.finishConnectionTestRequest('request', 'worker', { status: 1, message: '' }), /result/);
    await assert.rejects(store.finishConnectionTestRequest('request', 'worker', success, new Date(NaN)), /valid Date/);
    assert.equal(await store.finishConnectionTestRequest('missing', 'worker', success), false);
    await enqueue('new_connection', 'a'.repeat(64));
    const first = await claim();
    assert.equal(await store.finishConnectionTestRequest(first.requestId, 'other', success, now), false);
    assert.equal(await store.finishConnectionTestRequest(first.requestId, 'worker', success, expires), false);
    assert.equal(await store.finishConnectionTestRequest(first.requestId, 'worker', success, now), true);
    assert.equal(await store.finishConnectionTestRequest(first.requestId, 'worker', success, now), true);
    assert.equal(await store.finishConnectionTestRequest(first.requestId, 'worker', { ...success, message: 'Different' }, now), false);
    assert.equal((await store.getConnection('new_connection')).connType, 'example');

    await enqueue('changed', 'b'.repeat(64));
    const second = await claim();
    await store.createConnection({ connectionId: 'changed', connType: 'updated' });
    assert.equal(await store.finishConnectionTestRequest(second.requestId, 'worker', success, now), true);
    const changed = await store.getConnectionTestRequest('b'.repeat(64));
    assert.equal(changed.state, 'failed');
    assert.match(changed.resultMessage, /ownership changed/);
    assert.equal((await store.getConnection('changed')).connType, 'updated');
    assert.equal(await store.finishConnectionTestRequest(second.requestId, 'worker', success, now), true);
    assert.equal(await store.finishConnectionTestRequest(second.requestId, 'worker', { status: false, message: 'Different' }, now), false);
  } finally { await store.close(); }
});
