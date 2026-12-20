import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { stdin, stderr } from 'node:process';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { runTaskCli } from '../dist/task-cli.js';

test('task clear asks for confirmation and preserves work after cancellation', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-task-confirm-'));
  const file = join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(file);
  const descriptors = [stdin, stderr].map((stream) => Object.getOwnPropertyDescriptor(stream, 'isTTY'));
  const setTty = (value) => {
    for (const stream of [stdin, stderr]) Object.defineProperty(stream, 'isTTY', { value, configurable: true });
  };
  let answer;
  const prompts = [];
  t.mock.method(console, 'log', () => {});
  t.mock.method(console, 'error', () => {});
  t.mock.method(stderr, 'write', (value) => {
    const output = String(value);
    if (output.includes('[y/N]')) {
      prompts.push(output);
      queueMicrotask(() => stdin.emit('data', Buffer.from(answer + '\n')));
    }
    return true;
  });
  const clear = (...args) => runTaskCli(['clear', 'confirm', '--database', 'sqlite:' + file, ...args]);
  const state = async () => (await store.getTaskInstance('confirm', 'run', 'work')).state;
  try {
    await new LocalExecutor({ metadataStore: store }).run(
      new DAG({ dagId: 'confirm', tasks: [task('work', () => 1)] }), { runId: 'run' });
    setTty(false);
    await assert.rejects(clear(), /--yes/);
    assert.equal(await state(), 'success');
    setTty(true);
    answer = 'no';
    await assert.rejects(clear(), /cancelled/);
    assert.equal(await state(), 'success');
    answer = 'yes';
    await clear();
    assert.equal(await state(), 'none');
    await clear('--task-regex', 'missing');
    assert.equal(prompts.length, 2);
  } finally {
    [stdin, stderr].forEach((stream, index) => {
      if (descriptors[index] === undefined) delete stream.isTTY;
      else Object.defineProperty(stream, 'isTTY', descriptors[index]);
    });
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});
