import assert from 'node:assert/strict';
import childProcess from 'node:child_process';
import { EventEmitter } from 'node:events';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DagDirectorySource, ProcessTaskRunner } from '../dist/index.js';

async function makeDirectoriesWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeDirectoriesWritable(join(directory, entry.name));
  }
}

test('worker replies delivered after exit are accepted until close', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-ipc-'));
  const root = join(directory, 'dags');
  const originalFork = childProcess.fork;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const dag = new DAG({ dagId: 'ipc', tasks: [task('work', () => 42)] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }).load();
    const task = snapshot.dags[0].dag.tasks[0];
    const context = { taskId: 'work', mapIndex: -1, xcomValues: new Map() };
    let reply = true;
    childProcess.fork = () => {
      const child = new EventEmitter();
      child.kill = () => true;
      child.send = (_request, callback) => {
        callback(null);
        queueMicrotask(() => {
          child.emit('exit', 0, null);
          if (reply) child.emit('message', {
            type: 'task_reply',
            reply: {
              ok: true, result: { type: 'value', value: 42 },
              changes: { xcomEntries: [], templateVariables: [], outletEventExtras: [], outletAliasEvents: [], outletPartitionEvents: [] },
            },
          });
          child.emit('close', 0, null);
        });
      };
      return child;
    };
    syncBuiltinESMExports();
    const runner = new ProcessTaskRunner();
    assert.equal(await runner.run(task, context, {}), 42);
    reply = false;
    await assert.rejects(runner.run(task, context, {}), /exited before replying/);
  } finally {
    childProcess.fork = originalFork;
    syncBuiltinESMExports();
    await makeDirectoriesWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('process workers report IPC and runtime failures and use state fallbacks', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-ipc-errors-'));
  const root = join(directory, 'dags');
  const originalFork = childProcess.fork;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const dag = new DAG({ dagId: 'ipc_errors', tasks: [task('work', () => 42)] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }).load();
    const task = snapshot.dags[0].dag.tasks[0];
    const context = { dagId: 'ipc_errors', runId: 'run', taskId: 'work', mapIndex: -1, xcomValues: new Map() };
    const reply = { type: 'task_reply', reply: { ok: true, result: { type: 'value', value: 42 },
      changes: { xcomEntries: [], templateVariables: [], outletEventExtras: [], outletAliasEvents: [], outletPartitionEvents: [] } } };
    let message, response, output, sendFailure;
    const ipcFailure = new Error('Worker IPC closed');
    childProcess.fork = () => {
      const child = new EventEmitter();
      child.connected = true;
      child.kill = () => { queueMicrotask(() => child.emit('close', null, 'SIGTERM')); return true; };
      child.stdout = new EventEmitter();
      child.stdout.setEncoding = () => {};
      child.send = (request, callback) => {
        if (sendFailure === (request.type === 'runtime_response' ? 'response' : 'request')) {
          callback(ipcFailure);
          return;
        }
        callback(null);
        if (request.type === 'runtime_response') {
          response = request;
          queueMicrotask(() => { child.emit('message', reply); child.emit('close', 0, null); });
        } else {
          queueMicrotask(() => {
            if (output) child.stdout.emit('data', '');
            child.emit('message', message);
            if (message === reply) child.emit('close', 0, null);
          });
        }
      };
      return child;
    };
    syncBuiltinESMExports();
    const run = (options = {}, extra = {}, signal) => new ProcessTaskRunner(options).run(task, { ...context, ...extra }, {}, signal);
    const request = (operation) => ({ type: 'runtime_request', requestId: 'request', request: operation });

    message = { type: 'runtime_request', requestId: 'request', request: { operation: 'external_task_states', query: {} } };
    await assert.rejects(run(), /invalid IPC message/);
    message = request({ operation: 'variable_get', key: 'name' });
    assert.equal(await run(), 42);
    assert.match(response.error.message, /not available/);
    assert.equal(await run({ runtimeApiHandler: async () => { throw 'unavailable'; } }), 42);
    assert.deepEqual(response.error, { name: 'Error', message: 'unavailable' });

    message = request({ operation: 'xcom_pull', taskId: 'previous', key: 'value' });
    assert.equal(await run({}, { taskClientRuntime: {} }), 42);
    assert.match(response.error.message, /XCom runtime/);
    message = request({ operation: 'xcom_push', key: 'value', value: 7 });
    assert.equal(await run({}, { taskClientRuntime: {} }), 42);
    assert.match(response.error.message, /XCom runtime/);
    const scope = { dagId: 'ipc_errors', runId: 'run', taskId: 'previous', mapIndex: -1, key: 'value' };
    message = request({ operation: 'xcom_get', request: { ...scope, includePriorDates: false } });
    assert.equal(await run({}, { taskClientRuntime: {} }), 42);
    assert.match(response.error.message, /XCom reads/);
    assert.equal(await run({}, { taskClientRuntime: { getXCom: async (query) => {
      assert.deepEqual(query, { ...scope, includePriorDates: false });
      return 7;
    } } }), 42);
    assert.equal(response.value, 7);
    message = request({ operation: 'xcom_set', request: { ...scope, value: 8 } });
    assert.equal(await run({}, { taskClientRuntime: {} }), 42);
    assert.match(response.error.message, /XCom writes/);
    let written;
    assert.equal(await run({}, { taskClientRuntime: { setXCom: async (value) => { written = value; } } }), 42);
    assert.deepEqual(written, { ...scope, value: 8 });
    message = request({ operation: 'rendered_fields', fields: { command: 'ready' } });
    assert.equal(await run({}, { taskClientRuntime: {} }), 42);
    assert.match(response.error.message, /Rendered fields storage/);
    let rendered;
    assert.equal(await run({}, { onRenderedFields: async (fields) => { rendered = fields; } }), 42);
    assert.deepEqual(rendered, { command: 'ready' });
    message = request({ operation: 'task_state_has', key: 'cursor' });
    assert.equal(await run({}, { taskClientRuntime: { getTaskStateStoreValue: async () => ({ exists: true }) } }), 42);
    assert.equal(response.value, true);
    message = request({ operation: 'asset_state_has', asset: { kind: 'uri', value: 'test://orders' }, key: 'cursor' });
    assert.equal(await run({}, { taskClientRuntime: { getAssetStateStoreValue: async () => ({ exists: true }) } }), 42);
    assert.equal(response.value, true);

    output = true;
    message = reply;
    await assert.rejects(run({}, { writeTaskLog: async () => { throw new Error('Log unavailable'); } }), /Log unavailable/);
    output = false;
    sendFailure = 'request';
    await assert.rejects(run(), (error) => error === ipcFailure);
    sendFailure = 'response';
    message = request({ operation: 'variable_get', key: 'name' });
    await assert.rejects(run(), (error) => error === ipcFailure);
    sendFailure = undefined;
    const controller = new AbortController();
    controller.abort(new Error('Stopped before start'));
    await assert.rejects(run({}, {}, controller.signal), /Stopped before start/);
  } finally {
    childProcess.fork = originalFork;
    syncBuiltinESMExports();
    await makeDirectoriesWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
