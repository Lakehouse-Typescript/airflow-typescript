import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';

const execute = promisify(execFile);
const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
const bundleSetting = 'AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST';
const teamSetting = 'AIRFLOW__CORE__MULTI_TEAM';

async function expectFailure(args, message, settings = {}) {
  const env = { ...process.env, AIRFLOW_TS_PROVIDER_CONFIG: undefined, [bundleSetting]: undefined,
    [teamSetting]: 'false', ...settings };
  try {
    await execute(process.execPath, [cli, ...args], { env, timeout: 30_000 });
    assert.fail('Command unexpectedly succeeded: ' + JSON.stringify(args));
  } catch (error) {
    assert.equal(error.code, 1, JSON.stringify(args) + ': ' + error.message);
    assert.match(error.stderr, message, JSON.stringify(args));
  }
}

test('CLI reports bundle ownership and worker option errors', { timeout: 120_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-bundles-'));
  const root = join(directory, 'dags');
  const file = join(directory, 'empty.mjs');
  const database = 'sqlite:' + join(directory, 'metadata.db');
  const previous = process.env[teamSetting];
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  try {
    await mkdir(root);
    await writeFile(file, 'export const value = 1;');
    process.env[teamSetting] = 'true';
    await store.syncTeams(['data', 'other']);
    const dag = new DAG({ dagId: 'owned_dag', tasks: [task('work', () => 1)] });
    const version = 'a'.repeat(64);
    await store.saveDagDefinition(dag.toDefinition(), new Date(),
      { root, file: join(root, 'dag.mjs'), bundleName: 'owned', bundleVersion: version },
      { bundleName: 'owned', bundleVersion: version, archive: 'snapshot', teamName: 'data' });
    if (previous === undefined) delete process.env[teamSetting];
    else process.env[teamSetting] = previous;
    const bundle = (name, team) => JSON.stringify([{ name, kwargs: { path: root }, team_name: team }]);
    const cases = [
      [['scheduler', file, '--bundle-name', 'one'], /require a DAG directory/],
      [['scheduler', file], /does not contain a DAG/],
      [['scheduler', file, '--database', 'postgresql://localhost/example'], /does not contain a DAG/],
      [['scheduler', root, '--parallelism', '0'], /parallelism must be a positive/],
      [['dag-processor', root, '--bundle-name', 'one', '--bundle-name', 'two'], /only one --bundle-name/],
      [['dag-processor', '--team-name', 'data'], /requires a DAG directory/],
      [['dag-processor', '--bundle-name'], /requires a value/],
      [['dag-processor', '--bundle-name', 'one', '--bundle-name', 'one'], /must be unique/],
      [['dag-processor', '--bundle-name', 'missing'], /is not configured/],
      [['dag-processor'], /at least one DAG bundle/, { [bundleSetting]: '[]' }],
      [['dag-processor'], /require core.multi_team/, { [bundleSetting]: bundle('owned', 'data') }],
      [['dag-processor', root, '--poll-interval', '0'], /poll-interval must be an integer/],
      [['dag-processor', '--database', database], /must exist before processing/,
        { [teamSetting]: 'true', [bundleSetting]: bundle('owned', 'missing') }],
      [['dag-processor', '--database', database], /belongs to another team/,
        { [teamSetting]: 'true', [bundleSetting]: bundle('owned', 'other') }],
      [['worker', '--token', 'test', '--parallelism', '0'], /parallelism must be a positive/],
      [['worker', '--token', 'test', '--shutdown-grace-period', '2147483648'], /shutdown-grace-period must be an integer/],
      [['state-store', 'clean', '--dry-run', '--dry-run'], /dry-run.*must not be repeated/],
    ];
    for (let index = 0; index < cases.length; index += 3) {
      await Promise.all(cases.slice(index, index + 3).map(([args, message, settings]) => expectFailure(args, message, settings)));
    }
  } finally {
    if (previous === undefined) delete process.env[teamSetting];
    else process.env[teamSetting] = previous;
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('API server reports invalid provider configuration types', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-provider-'));
  const config = join(directory, 'providers.mjs');
  try {
    await writeFile(config, 'export const authManager = null;');
    await expectFailure(['api-server', '--provider-config', config], /valid authentication providers/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
