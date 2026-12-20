import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { execFile } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

const execute = promisify(execFile);
const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));

test('CLI rotates encrypted metadata and cleans expired task state', { timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-maintenance-'));
  const file = join(directory, 'metadata.db');
  const database = 'sqlite:' + file;
  const store = createSqliteMetadataStore(file);
  const key = 'AIRFLOW__CORE__FERNET_KEY';
  const previous = process.env[key];
  const oldKey = randomBytes(32).toString('base64url');
  const newKey = randomBytes(32).toString('base64url');
  const run = (...args) => execute(process.execPath, [cli, ...args, '--database', database], {
    env: { ...process.env, [key]: newKey + ',' + oldKey },
  });
  try {
    process.env[key] = oldKey;
    await store.setVariable('secret', 'value');
    const dag = new DAG({ dagId: 'maintenance', tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.setTaskStateStoreEntry('maintenance', 'run', 'work', -1, 'expired', 1, '2000-01-01T00:00:00Z');
    await store.setTaskStateStoreEntry('maintenance', 'run', 'work', -1, 'active', 2, null);
    assert.match((await run('rotate-fernet-key', '--dry-run')).stdout, /Validated encrypted records[\s\S]*Variables 1/);
    assert.match((await run('rotate-fernet-key', '--yes')).stdout, /Rotated encrypted records/);
    process.env[key] = newKey;
    assert.equal((await store.getVariable('secret')).value, 'value');
    assert.match((await run('state-store', 'clean', '--dry-run')).stdout, /Would delete 1[\s\S]*expired/);
    assert.match((await run('state-store', 'clean')).stdout, /Deleted 1/);
    assert.equal((await store.getTaskStateStoreEntry('maintenance', 'run', 'work', -1, 'active')).value, 2);
    assert.equal(await store.getTaskStateStoreEntry('maintenance', 'run', 'work', -1, 'expired'), null);
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('CLI rejects invalid authentication provider configurations', { timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-provider-'));
  try {
    for (const [index, source] of [
      'export const authRedirectProvider = null;',
      'export const authManager = { authenticate() {} };',
      'export const pluginImportErrors = 1;',
      'export const unrelated = true;',
    ].entries()) {
      const config = join(directory, 'provider_' + index + '.mjs');
      await writeFile(config, source);
      await assert.rejects(execute(process.execPath, [cli, 'api-server', '--provider-config', config], {
        env: { ...process.env, AIRFLOW_TS_PROVIDER_CONFIG: '' },
      }), (error) => {
        assert.match(error.stderr, /must export (arrays|at least one)/);
        return true;
      });
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});
