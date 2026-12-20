import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { bashTask, createSqliteMetadataStore, DAG, LocalExecutor, mappedTaskGroup, task } from '../dist/index.js';
import { formatDate } from '../dist/templates.js';

test('mapped group index templates resolve group inputs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const group = mappedTaskGroup('files', { name: ['one', 'two'] }, ({ name }) =>
    task('read', (_, args) => args.name, { mapIndexTemplate: '{{ task.parameters.name }}' }).partial({ name }));
  try {
    const result = await new LocalExecutor({ metadataStore: store })
      .run(new DAG({ dagId: 'group_names', tasks: [group] }), { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.deepEqual(result.taskInstances.map((item) => [item.result, item.renderedMapIndex]),
      [['one', 'one'], ['two', 'two']]);
  } finally { await store.close(); }
});

test('bash template files report missing and unreadable paths', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-bash-templates-'));
  const store = createSqliteMetadataStore(':memory:');
  try {
    await mkdir(join(directory, 'directory.sh'));
    await writeFile(join(directory, 'valid.sh'), 'printf "{{ params.message }}"');
    const dag = new DAG({ dagId: 'scripts', templateSearchPath: [directory], params: { message: 'hello' }, tasks: [
      bashTask('valid', { bashCommand: 'valid.sh' }),
      bashTask('missing', { bashCommand: 'missing.sh' }),
      bashTask('directory', { bashCommand: 'directory.sh' }),
    ] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const byId = Object.fromEntries(result.taskInstances.map((item) => [item.taskId, item]));
    assert.equal(byId.valid.result, 'hello');
    assert.match(byId.missing.error.message, /template file not found/i);
    assert.match(byId.directory.error.message, /EISDIR|directory/i);
  } finally { await store.close(); await rm(directory, { recursive: true, force: true }); }
});

test('date formatting accepts valid timestamps and rejects invalid values', () => {
  for (const value of [null, {}, 'invalid', new Date(NaN), Infinity]) {
    assert.equal(formatDate(value, false, 'UTC'), undefined);
  }
  assert.equal(formatDate('2026-01-01T23:30:00Z', false, 'Europe/Berlin'), '2026-01-02');
  assert.equal(formatDate(Date.UTC(2026, 0, 2), true, 'UTC'), '20260102');
});
