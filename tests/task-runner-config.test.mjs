import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { loadTaskRunners } from '../dist/executor/task-runner-config.js';

test('provider configuration validates task runner definitions', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-runner-config-'));
  try {
    const load = async (name, source) => {
      const path = join(directory, name + '.mjs');
      await writeFile(path, source);
      return loadTaskRunners(path);
    };
    assert.deepEqual(await load('empty', 'export const other = 1;'), {});
    for (const [name, value, message] of [['null', 'null', /object/], ['array', '[]', /object/],
      ['runner', '{ bad: {} }', /run method/], ['name', '{ " ": { run() {} } }', /name/]]) {
      await assert.rejects(load(name, 'export const taskRunners = ' + value + ';'), message);
    }
    const runners = await load('valid', 'export const taskRunners = { example: { run() { return 42; } } };');
    assert.ok(Object.isFrozen(runners));
    assert.equal(runners.example.run(), 42);
    await assert.rejects(loadTaskRunners('  '), /path/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
