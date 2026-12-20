import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, DagProcessorService, task } from '../dist/index.js';

const time = new Date('2026-01-01T00:00:00Z');
const dag = new DAG({ dagId: 'processor', tasks: [task('work', () => 1)] });
const snapshot = () => ({
  sourceRoot: '/virtual/processor', filePaths: ['/virtual/processor/dag.ts'], bundle: null,
  dags: [{ dag, sourceFile: '/virtual/processor/dag.ts', parsedAt: time }],
});
function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

test('DAG processor validates timing, coalesces ticks and waits for shutdown', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const entered = deferred(), release = deferred();
  let loads = 0;
  const source = { async load() { loads++; entered.resolve(); await release.promise; return snapshot(); } };
  const processor = new DagProcessorService({ dagSource: source, metadataStore: store, pollIntervalMs: 10 });
  try {
    for (const pollIntervalMs of [0, 9, 60_001, 10.5]) {
      assert.throws(() => new DagProcessorService({ dagSource: source, metadataStore: store, pollIntervalMs }), RangeError);
    }
    await assert.rejects(processor.runOnce(new Date(NaN)), /valid Date/);
    const tick = processor.runOnce(time);
    await entered.promise;
    await processor.runOnce(time);
    assert.equal(loads, 1);
    const stopping = processor.stop();
    assert.equal(processor.stop(), stopping);
    assert.throws(() => processor.start(), /stopping/);
    release.resolve();
    await Promise.all([tick, stopping]);
    assert.equal((await store.getDagDefinitionRecord('processor')).definition.dagId, 'processor');
    assert.equal(processor.isRunning, false);
  } finally { release.resolve(); await processor.stop(); await store.close(); }
});

test('DAG processor reports failures and recovers on a later tick', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const published = deferred();
  const save = store.saveDagDefinition.bind(store);
  store.saveDagDefinition = async (...args) => { const result = await save(...args); published.resolve(); return result; };
  const errors = [];
  let loads = 0;
  const source = { async load() {
    loads++;
    if (loads === 1) throw new Error('Source unavailable');
    return snapshot();
  } };
  const processor = new DagProcessorService({ dagSource: source, metadataStore: store, pollIntervalMs: 10,
    onError: (error) => errors.push(error.message) });
  try {
    processor.start();
    assert.equal(processor.isRunning, true);
    assert.throws(() => processor.start(), /already running/);
    await published.promise;
    await processor.stop();
    assert.deepEqual(errors, ['Source unavailable']);
    assert.ok(await store.getDagDefinitionRecord('processor'));
    const duplicate = new DagProcessorService({ metadataStore: store, dagSource: {
      async load() { const result = snapshot(); result.dags.push(result.dags[0]); return result; },
    } });
    try { await assert.rejects(duplicate.runOnce(time), /duplicate DAG ID/); }
    finally { await duplicate.stop(); }
  } finally { await processor.stop(); await store.close(); }
});

test('DAG processor reports non-error failures through its default reporter', { timeout: 15_000 }, async (t) => {
  const store = createSqliteMetadataStore(':memory:');
  const reported = deferred();
  const messages = [];
  t.mock.method(console, 'error', (...args) => { messages.push(args.join(' ')); reported.resolve(); });
  const processor = new DagProcessorService({ metadataStore: store, pollIntervalMs: 10,
    dagSource: { async load() { throw 'Source unavailable'; } } });
  try {
    processor.start();
    await reported.promise;
    await processor.stop();
    assert.match(messages[0], /dag-processor.*Source unavailable/);
  } finally { await processor.stop(); await store.close(); }
});
