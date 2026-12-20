import assert from 'node:assert/strict';
import childProcess from 'node:child_process';
import { EventEmitter } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { saveDagGraph } from '../dist/dag-graph-output.js';
import { externalTaskTrigger } from '../dist/external-task-trigger.js';
import { defaultTriggerRegistry } from '../dist/triggers.js';

test('DAG graph output writes and renders the selected format', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-graph-'));
  const originalPath = process.env.PATH;
  const dot = 'digraph dag { a -> b }';
  try {
    await writeFile(join(directory, 'dot'), `#!${process.execPath}
      let input = '';
      process.stdin.setEncoding('utf8');
      process.stdin.on('data', (chunk) => input += chunk);
      process.stdin.on('end', () => {
        if (input === 'bad') { process.stderr.write('Invalid graph'); process.exitCode = 1; }
        else process.stdout.write(process.argv[2] + ':' + input);
      });`, { mode: 0o755 });
    process.env.PATH = directory;
    await saveDagGraph(dot, join(directory, 'graph.dot'));
    assert.equal(await readFile(join(directory, 'graph.dot'), 'utf8'), dot);
    for (const format of ['svg', 'png', 'pdf']) {
      const path = join(directory, 'graph.' + format);
      await saveDagGraph(dot, path);
      assert.equal(await readFile(path, 'utf8'), '-T' + format + ':' + dot);
    }
    await assert.rejects(saveDagGraph('bad', join(directory, 'bad.svg')), /Invalid graph/);
    await assert.rejects(saveDagGraph(dot, join(directory, 'bad.txt')), /extension/);
    process.env.PATH = join(directory, 'missing');
    await assert.rejects(saveDagGraph(dot, join(directory, 'missing.svg')), /Install Graphviz/);
  } finally {
    if (originalPath === undefined) delete process.env.PATH;
    else process.env.PATH = originalPath;
    await rm(directory, { recursive: true, force: true });
  }
});

test('graph rendering stops when Graphviz exceeds its limits', async (t) => {
  const spawn = childProcess.spawn;
  const setTimeout = globalThis.setTimeout;
  let mode = 'output';
  let kills = 0;
  childProcess.spawn = () => {
    const child = new EventEmitter();
    child.stdout = new EventEmitter();
    child.stderr = new EventEmitter();
    child.stdin = { on() {}, end() {
      if (mode === 'output') queueMicrotask(() => child.stdout.emit('data', Buffer.alloc(32 * 1024 * 1024 + 1)));
    } };
    child.kill = () => { kills++; queueMicrotask(() => child.emit('close', null)); };
    return child;
  };
  syncBuiltinESMExports();
  t.mock.method(globalThis, 'setTimeout', (callback, ms, ...args) =>
    setTimeout(callback, mode === 'timeout' && ms === 30_000 ? 5 : ms, ...args));
  try {
    await assert.rejects(saveDagGraph('digraph {}', 'unused.svg'), /output exceeded/);
    mode = 'timeout';
    await assert.rejects(saveDagGraph('digraph {}', 'unused.svg'), /rendering timeout/);
    assert.equal(kills, 2);
  } finally {
    childProcess.spawn = spawn;
    syncBuiltinESMExports();
  }
});

test('external task triggers poll until the selected tasks reach a terminal state', async () => {
  const date = '2026-01-01T00:00:00.000Z';
  const query = { dagId: 'upstream', logicalDates: [date], taskIds: ['work'] };
  const criteria = { allowedStates: ['success'], failedStates: ['failed'], skippedStates: ['skipped'], checkExistence: true };
  const spec = externalTaskTrigger(query, criteria, 1);
  let reads = 0;
  const snapshot = (state) => ({ dagExists: true, missingTargets: [], runs: [{
    runId: 'run', logicalDate: date, state: 'running', targetTaskIds: ['work'], tasks: [{ taskId: 'work', mapIndex: -1, state }],
  }] });
  const runtime = defaultTriggerRegistry.create(spec, { getExternalTaskStates: async (requested) => {
    assert.deepEqual(requested, query);
    return snapshot(++reads === 1 ? 'running' : 'success');
  } });
  const result = await runtime.run(new AbortController().signal);
  assert.equal(reads, 2);
  assert.equal(result.status, 'success');
  assert.deepEqual(result.runIds, ['run']);
  assert.throws(() => defaultTriggerRegistry.create(spec), /metadata context/);
  assert.throws(() => defaultTriggerRegistry.create({ ...spec, args: { ...spec.args, intervalMs: 0 } }, {
    getExternalTaskStates: async () => snapshot('success'),
  }), /positive polling interval/);
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(runtime.run(controller.signal), { name: 'AbortError' });
});
