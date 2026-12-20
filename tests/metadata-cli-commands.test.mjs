import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { asset, createSqliteMetadataStore, CronTriggerTimetable, DAG, LocalExecutor, task } from '../dist/index.js';
import { runAdminCli } from '../dist/admin-cli.js';
import { runAssetCli } from '../dist/asset-cli.js';
import { runBackfillCli } from '../dist/backfill-cli.js';
import { runCatalogCli } from '../dist/catalog-cli.js';
import { runConnectionCli } from '../dist/connection-cli.js';
import { runDagCli } from '../dist/dag-cli.js';
import { runDatabaseCli } from '../dist/database-cli.js';
import { runTaskCli } from '../dist/task-cli.js';

test('metadata CLI commands manage resources, DAG runs and tasks', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-commands-'));
  const file = join(directory, 'metadata.db');
  const database = 'sqlite:' + file;
  const store = createSqliteMetadataStore(file);
  const source = asset('test://reports', { name: 'reports' });
  const first = task('first', () => 1);
  const second = task('second', () => 2).dependsOn(first);
  const dag = new DAG({
    dagId: 'reports', schedule: new CronTriggerTimetable('@daily'),
    startDate: new Date('2026-01-01T00:00:00Z'), tasks: [first, second], tags: ['finance'],
  });
  const lines = [];
  const previousMultiTeam = process.env.AIRFLOW__CORE__MULTI_TEAM;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  t.mock.method(console, 'log', (...args) => lines.push(args.join(' ')));
  t.mock.method(console, 'error', (...args) => lines.push(args.join(' ')));
  const call = async (fn, args, json = false) => {
    lines.length = 0;
    await fn([...args, '--database', database, ...(json ? ['--output', 'json'] : [])]);
    return json ? JSON.parse(lines.at(-1)) : lines.join('\n');
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.createAssetEvent({ asset: source });
    await store.close();

    assert.match(await call(runDatabaseCli, ['check']), /healthy/);
    assert.match(await call(runDatabaseCli, ['check-migrations', '--migration-wait-timeout', '0']), /current/);
    const admin = (kind) => (args) => runAdminCli(kind, args);
    await call(admin('variables'), ['set', 'config', '{"a":1}', '--json', '--description', 'settings']);
    assert.equal((await call(admin('variables'), ['list', '--show-values'], true))[0].key, 'config');
    assert.match(await call(admin('variables'), ['get', 'config', '--json']), /"a"/);
    const variableFile = join(directory, 'variables.json');
    await call(admin('variables'), ['export', variableFile, '--include-secrets']);
    assert.ok(JSON.parse(await readFile(variableFile, 'utf8')).config);
    await call(admin('variables'), ['delete', 'config', '--yes']);
    await call(admin('variables'), ['import', variableFile, '--action-on-existing-key', 'skip']);
    assert.ok(await call(admin('variables'), ['get', 'config']));
    await call(admin('pools'), ['set', 'batch', '3', 'Batch jobs', '--include-deferred']);
    assert.equal((await call(admin('pools'), ['get', 'batch'], true))[0].slots, 3);
    const poolFile = join(directory, 'pools.json');
    await call(admin('pools'), ['export', poolFile]);
    await call(admin('pools'), ['delete', 'batch', '--yes']);
    await call(admin('pools'), ['import', poolFile]);
    await call(admin('teams'), ['create', 'finance']);
    assert.ok((await call(admin('teams'), ['list'], true)).some((row) => row.name === 'finance'));
    await call(admin('teams'), ['delete', 'finance', '--yes']);

    await call(runConnectionCli, ['add', 'db', '--conn-type', 'example', '--conn-host', 'host', '--conn-extra', '{"region":"eu"}']);
    assert.equal((await call(runConnectionCli, ['get', 'db'], true))[0].conn_id, 'db');
    assert.equal((await call(runConnectionCli, ['list', '--show-values'], true))[0].conn_id, 'db');
    const connectionFile = join(directory, 'connections.json');
    await call(runConnectionCli, ['export', connectionFile, '--include-secrets']);
    await call(runConnectionCli, ['delete', 'db', '--yes']);
    await call(runConnectionCli, ['import', connectionFile]);
    await assert.rejects(call(runConnectionCli, ['add', 'db', '--conn-type', 'example']), /already exists/);

    assert.equal((await call(runDagCli, ['list', '--tags', 'finance'], true))[0].dag_id, 'reports');
    assert.equal((await call(runDagCli, ['details', 'reports'], true))[0].dag_id, 'reports');
    assert.equal((await call(runDagCli, ['show', 'reports'], true))[0].dag_id, 'reports');
    await call(runDagCli, ['show-dependencies'], true);
    await call(runDagCli, ['pause', 'reports']);
    await call(runDagCli, ['unpause', 'reports']);
    assert.equal((await call(runDagCli, ['list-runs', 'reports'], true))[0].dag_run_id, 'run');
    assert.equal(await call(runDagCli, ['state', 'reports', 'run']), 'success');
    await call(runDagCli, ['trigger', 'reports', '--run-id', 'manual', '--logical-date', '2026-01-01T00:00:00Z', '--conf', '{"x":1}'], true);
    await call(runDagCli, ['clear', 'reports', '--run-id', 'run', '--dry-run'], true);
    await call(runDagCli, ['next-execution', 'reports', '--num-executions', '2'], true);
    assert.equal((await call(runTaskCli, ['list', 'reports'], true)).length, 2);
    assert.equal((await call(runTaskCli, ['state', 'reports', 'first', 'run'], true))[0].state, 'success');
    await call(runTaskCli, ['states-for-dag-run', 'reports', 'run'], true);
    await call(runTaskCli, ['failed-deps', 'reports', 'first', 'run']);
    await call(runTaskCli, ['render', 'reports', 'first', 'run'], true);
    await call(runTaskCli, ['clear', 'reports', '--task-regex', 'first', '--downstream', '--dry-run'], true);
    assert.equal((await call(runAssetCli, ['list', '--include-inactive'], true))[0].uri, 'test://reports');
    assert.equal((await call(runAssetCli, ['details', '--uri', 'test://reports'], true))[0].uri, 'test://reports');
    await call(runBackfillCli, ['create', '--dag-id', 'reports', '--from-date', '2026-01-02', '--to-date', '2026-01-03', '--dry-run'], true);

    for (const kind of ['config', 'providers', 'plugins']) {
      lines.length = 0;
      await runCatalogCli(kind, ['list', '--output', 'json']);
      assert.ok(Array.isArray(JSON.parse(lines.at(-1))));
    }
  } finally {
    if (previousMultiTeam === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = previousMultiTeam;
    if (store.db && !store.db.isDestroyed) await store.close().catch(() => undefined);
    await rm(directory, { recursive: true, force: true });
  }
});
