import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { branch, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('fresh SQLite metadata survives reopening', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-metadata-'));
  const filename = join(directory, 'metadata.db');
  try {
    for (let pass = 0; pass < 2; pass += 1) {
      const store = createSqliteMetadataStore(filename);
      try {
        await store.initialize();
        await store.db.selectFrom('asset_watchers')
          .select(['consecutive_failures', 'next_attempt_at'])
          .execute();
      } finally {
        await store.close();
      }
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('persisted retries, branches and XComs work before and after execution', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    let attempts = 0;
    const extract = task('extract', ({ xcom }) => {
      if (++attempts === 1) throw new Error('transient');
      xcom.push('source', 'orders');
      return [12, 18, 25];
    }, { retries: 1, retryDelayMs: 0 });
    const route = branch('route', () => 'sum').dependsOn(extract);
    const sum = task('sum', ({ xcom }) => ({
      total: xcom.pull('extract').reduce((a, b) => a + b, 0),
      source: xcom.pull('extract', 'source'),
    })).dependsOn(route);
    const other = task('other', () => 'unused').dependsOn(route);
    const dag = new DAG({ dagId: 'orders', tasks: [extract, route, sum, other] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.equal(attempts, 2);
    assert.deepEqual(result.taskInstances.find((instance) => instance.taskId === 'sum')?.result,
      { total: 55, source: 'orders' });
    assert.equal(result.taskInstances.find((instance) => instance.taskId === 'other')?.state, 'skipped');
    assert.equal((await store.getDagRun('orders', 'run'))?.state, 'success');
    const logs = await store.listEventLogs({ dagId: 'orders', limit: 100 });
    assert.ok(logs.items.some((entry) => entry.taskId === 'extract' &&
      entry.event === 'scheduled' && entry.tryNumber === null));
    assert.ok(logs.items.some((entry) => entry.taskId === 'other' &&
      entry.event === 'skipped' && entry.tryNumber === null));
  } finally {
    await store.close();
  }
});

test('mapped XCom results are collected in map-index order', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const values = task('values', () => [3, 1, 2]);
    const doubled = task('double', (_, { value }) => value * 2).expand({ value: values.output });
    const collect = task('collect', ({ xcom }) => xcom.pull('double')).dependsOn(doubled);
    const dag = new DAG({ dagId: 'mapped', tasks: [values, doubled, collect] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.deepEqual(result.taskInstances.find((instance) => instance.taskId === 'collect')?.result, [6, 2, 4]);
  } finally {
    await store.close();
  }
});
