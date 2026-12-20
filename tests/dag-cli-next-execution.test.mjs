import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';
import { runDagCli } from '../dist/dag-cli.js';

test('next execution lists scheduled dates and stops at the continuous boundary', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-next-execution-'));
  const file = join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(file);
  const lines = [];
  t.mock.method(console, 'log', (...args) => lines.push(args.join(' ')));
  try {
    for (const [dagId, schedule] of [['daily', '@daily'], ['continuous', '@continuous'], ['manual', null]]) {
      const dag = new DAG({ dagId, schedule, startDate: new Date('2026-01-01T00:00:00Z'),
        tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition());
    }
    const next = async (dagId, ...args) => {
      lines.length = 0;
      await runDagCli(['next-execution', dagId, '--database', 'sqlite:' + file, ...args]);
      return [...lines];
    };
    const days = await next('daily', '--num-executions', '3', '--field', 'run_after');
    assert.equal(days.length, 3);
    assert.ok(days[0] < days[1] && days[1] < days[2]);
    const continuous = await next('continuous', '--num-executions', '5');
    assert.ok(continuous.length >= 1 && continuous.length < 5);
    await assert.rejects(next('manual'), /no time-based schedule/);
  } finally { await store.close(); await rm(directory, { recursive: true, force: true }); }
});
