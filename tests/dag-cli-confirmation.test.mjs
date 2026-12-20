import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

const execute = promisify(execFile);
const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));

test('DAG CLI requires confirmation for noninteractive bulk changes', { timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-confirm-'));
  const file = join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(file);
  const run = (...args) => execute(process.execPath, [cli, 'dags', ...args, '--database', 'sqlite:' + file]);
  const rejected = (args, message) => assert.rejects(run(...args), (error) =>
    error.code === 1 && message.test(error.stderr));
  try {
    for (const dagId of ['report_a', 'report_b']) {
      const dag = new DAG({ dagId, isPausedUponCreation: false, tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition());
    }
    await createManualDagRun(store, { dagId: 'report_a', runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    await rejected(['list', '--output', 'xml'], /--output must be/);
    await rejected(['clear', 'report_a', '--run-id', 'run'], /Use --yes/);
    await rejected(['pause', '^report_', '--treat-dag-id-as-regex'], /Use --yes/);
    assert.equal((await store.getDagRun('report_a', 'run')).state, 'queued');
    assert.equal((await store.getDagDefinitionRecord('report_a')).schedulingState, 'active');
    await run('pause', '^report_', '--treat-dag-id-as-regex', '--yes');
    for (const dagId of ['report_a', 'report_b']) {
      assert.equal((await store.getDagDefinitionRecord(dagId)).schedulingState, 'paused');
    }
    await run('clear', 'report_a', '--run-id', 'run', '--yes');
  } finally {
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});
