import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { chmod, mkdtemp, mkdir, readdir, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { setTimeout as delay } from 'node:timers/promises';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
const library = new URL('../dist/index.js', import.meta.url).href;

function launch(args, env = {}) {
  const child = spawn(process.execPath, [cli, ...args], {
    env: { ...process.env, AIRFLOW_TS_PROVIDER_CONFIG: '', ...env }, stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '', stderr = '';
  child.stdout.on('data', (chunk) => { stdout += chunk; });
  child.stderr.on('data', (chunk) => { stderr += chunk; });
  const completion = once(child, 'close').then(([code, signal]) => ({ code, signal, stdout, stderr }));
  return { child, completion, output: () => ({ stdout, stderr }) };
}

async function run(args, env) {
  const process = launch(args, env);
  const timer = setTimeout(() => process.child.kill('SIGKILL'), 60_000).unref();
  try { return await process.completion; } finally { clearTimeout(timer); }
}

async function service(args, marker, env, inspect) {
  const process = launch(args, env);
  let timer;
  try {
    const ready = new Promise((resolve, reject) => {
      const check = () => {
        if (process.output().stdout.includes(marker)) resolve();
      };
      process.child.stdout.on('data', check);
      process.completion.then((result) => reject(new Error('Service exited early: ' + JSON.stringify(result))));
      timer = setTimeout(() => reject(new Error('Service did not start: ' + JSON.stringify(process.output()))), 30_000);
    });
    await ready;
    await inspect?.();
    await delay(100);
    process.child.kill('SIGTERM');
    const result = await process.completion;
    assert.equal(result.code, 0, JSON.stringify(result));
    return result;
  } finally {
    clearTimeout(timer);
    if (process.child.exitCode === null && process.child.signalCode === null) process.child.kill('SIGKILL');
  }
}

test('CLI loads configured authentication providers for the API server', { timeout: 90_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-auth-'));
  const config = join(directory, 'providers.mjs');
  const port = await freePort();
  try {
    await writeFile(config, `
      export const authRedirectProvider = {
        getLoginUrl: () => '/identity/login',
        getLogoutUrl: () => '/identity/logout',
      };
      export const authManager = {
        authenticate: (request) => request.headers.authorization === 'Bearer test' ? { username: 'reader' } : null,
        authorizeRequest: () => true,
      };
    `);
    await service(['api-server', '--port', String(port), '--database', 'sqlite:' + join(directory, 'metadata.db'),
      '--provider-config', config], 'API server listening', {
      AIRFLOW_TS_PROVIDER_CONFIG: undefined, AIRFLOW_TS_API_TOKEN: undefined,
    }, async () => {
      const base = 'http://127.0.0.1:' + port;
      const login = await fetch(base + '/api/v2/auth/login', { redirect: 'manual' });
      assert.equal(login.status, 307);
      assert.equal(login.headers.get('location'), '/identity/login');
      const dags = await fetch(base + '/api/v2/dags', { headers: { authorization: 'Bearer test' } });
      assert.equal(dags.status, 200);
    });
  } finally { await rm(directory, { recursive: true, force: true }); }
});

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

async function freePort() {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = server.address().port;
  await new Promise((resolve) => server.close(resolve));
  return port;
}

test('CLI dispatches commands, executes DAGs and reports invalid options', { timeout: 300_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-'));
  const db = 'sqlite:' + join(directory, 'metadata.db');
  const file = join(directory, 'dag.mjs');
  const multiple = join(directory, 'multiple.mjs');
  const empty = join(directory, 'empty.mjs');
  const invalidConfig = join(directory, 'config.mjs');
  const env = { AIRFLOW_TS_PROVIDER_CONFIG: undefined, AIRFLOW_TS_API_TOKEN: undefined, AIRFLOW_TS_EXECUTION_API_TOKEN: undefined };
  try {
    await writeFile(file, `import { DAG, task } from ${JSON.stringify(library)};
      export const dag = new DAG({ dagId: 'sample', tasks: [task('work', () => 42)] });`);
    await writeFile(multiple, `import { DAG, task } from ${JSON.stringify(library)};
      export const one = new DAG({ dagId: 'one', tasks: [task('work', () => 1)] });
      export const two = new DAG({ dagId: 'two', tasks: [task('work', () => { throw Error('failed'); })] });`);
    await writeFile(empty, 'export const value = 1;');
    await writeFile(invalidConfig, 'export const connectionProviders = 1;');
    assert.match((await run(['--help'], env)).stdout, /airflow run/);
    const success = await run(['run', file, '--run-id', 'run', '--database', db], env);
    assert.equal(success.code, 0, success.stderr);
    assert.match(success.stdout, /DAG sample run run: success/);
    const failed = await run(['run', multiple, '--dag-id', 'two', '--database', db], env);
    assert.equal(failed.code, 1);
    assert.match(failed.stderr, /Error: failed/);
    const invalidCommands = [
      [['unknown'], /Unknown command/],
      [['run'], /Provide a DAG/],
      [['run', empty], /contains no DAGs/],
      [['run', multiple], /multiple DAGs/],
      [['run', file, '--dag-id', 'missing'], /No DAG with ID/],
      [['run', file, '--parallelism', '0'], /parallelism/],
      [['run', file, '--bad', 'x'], /Unknown option/],
      [['run', file, '--run-id'], /requires a value/],
      [['run', file, '--run-id', 'a', '--run-id', 'b'], /repeated option/],
      [['api-server', '--provider-config', invalidConfig], /must export arrays/],
      [['run', join(directory, 'dag.yaml')], /Enable YAML DAGs/],
      [['api-server', '--port', '0'], /API port/],
      [['scheduler', '--bundle-name', 'x'], /require a DAG directory/],
      [['scheduler', file, '--task-runner', 'process'], /requires a DAG directory/],
      [['scheduler', file, '--triggerer-mode', 'other'], /triggerer-mode/],
      [['scheduler', file, '--max-active-runs', '0'], /max-active-runs/],
      [['scheduler', file, '--shutdown-grace-period', '-1'], /shutdown-grace-period/],
      [['scheduler', file, '--task-runner', 'other'], /task-runner/],
      [['scheduler', '--task-runner', 'inline'], /Serialized DAG scheduling/],
      [['scheduler', file, '--execution-api-request-timeout', '0'], /execution-api-request-timeout/],
      [['worker'], /Set AIRFLOW_TS_EXECUTION_API_TOKEN/],
      [['triggerer', '--capacity', '0'], /capacity/],
      [['dag-processor', file], /must be a directory/],
      [['state-store', 'wrong'], /state-store clean/],
    ];
    for (let index = 0; index < invalidCommands.length; index += 3) {
      await Promise.all(invalidCommands.slice(index, index + 3).map(async ([args, message]) => {
        const result = await run(args, env);
        assert.equal(result.code, 1, JSON.stringify(args) + ': ' + result.stdout + result.stderr);
        assert.match(result.stderr, message, JSON.stringify(args));
      }));
    }
    assert.match((await run(['triggerer', '--help'], env)).stdout, /Usage:/);
    assert.match((await run(['state-store', 'clean', '--dry-run', '--database', db], env)).stdout, /Nothing to delete/);
    assert.match((await run(['state-store', 'clean', '--database', db], env)).stdout, /Deleted 0/);
    assert.match((await run(['rotate-fernet-key', '--help'], env)).stdout, /Usage:/);
  } finally { await makeWritable(directory); await rm(directory, { recursive: true, force: true }); }
});

test('CLI starts and stops local services', { timeout: 120_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-services-'));
  const root = join(directory, 'dags');
  const db = 'sqlite:' + join(directory, 'metadata.db');
  const env = { AIRFLOW_TS_PROVIDER_CONFIG: undefined, AIRFLOW_TS_API_TOKEN: 'test', AIRFLOW_TS_EXECUTION_API_TOKEN: 'test' };
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `import { DAG, task } from ${JSON.stringify(library)};
      export const dag = new DAG({ dagId: 'service', tasks: [task('work', () => 1)] });`);
    await service(['api-server', '--port', String(await freePort()), '--database', db], 'API server listening', env);
    await service(['dag-processor', root, '--bundle-name', 'sample', '--database', db], 'DAG processor started', env);
    const configured = await service(['dag-processor', '--bundle-name', 'sample', '--database', db],
      'DAG processor started', { ...env, AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST: JSON.stringify([
        { name: 'sample', kwargs: { path: root } }, { name: 'other', kwargs: { path: root } },
      ]) });
    assert.match(configured.stdout, /DAG processor started for bundles: sample\n/);
    await service(['scheduler', root, '--database', db, '--task-runner', 'inline'], 'Scheduler started', env);
    const processScheduler = await service(['scheduler', root, '--database', db, '--task-runner', 'process',
      '--triggerer-mode', 'external', '--triggerer-capacity', '2'], 'Scheduler started', env);
    assert.match(processScheduler.stderr, /embedded triggerers/);
    await service(['triggerer', '--database', db, '--capacity', '2'], 'Triggerer started', env);
    await service(['worker', '--token', 'test', '--api-url', 'http://127.0.0.1:1'], 'Task worker', env);
  } finally { await makeWritable(directory); await rm(directory, { recursive: true, force: true }); }
});

test('service help is available before reading a DAG or connecting to a database', async () => {
  for (const command of ['scheduler', 'worker', 'run', 'state-store', 'dag-processor', 'api-server']) {
    const result = await run([command, command === 'run' ? '-h' : '--help']);
    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.stderr, '');
    assert.ok(result.stdout.startsWith(`Usage: airflow ${command} `));
  }
});
