import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task, TriggererService, TriggerRegistry } from '../dist/index.js';

test('trigger connection lookups respect team scope and environment overrides', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const variables = ['AIRFLOW_CONN__DATA___OVERRIDE', 'AIRFLOW_CONN_OVERRIDE', 'AIRFLOW_CONN_INVALID', 'AIRFLOW__CORE__MULTI_TEAM'];
  const previous = variables.map((key) => process.env[key]);
  process.env[variables[0]] = JSON.stringify({ type: 'postgres', host: 'team.example' });
  process.env[variables[1]] = JSON.stringify({ type: 'postgres', host: 'global.example' });
  process.env[variables[2]] = 'not a connection';
  process.env[variables[3]] = 'true';
  const errors = [];
  const registry = new TriggerRegistry().register('lookup', (args, context) => ({
    async run() {
      if (args.id === 'throw') throw 'source failed';
      const connection = await context.getConnectionOrThrow(args.id);
      const state = await context.getDagRunState({ dagId: 'lookup_dag', runId: 'run' });
      const missing = await context.getDagRunState({ dagId: 'missing', runId: 'run' });
      return { host: connection.host, state, missing };
    },
  }));
  const ids = ['stored', 'override', 'foreign', 'invalid', 'throw'];
  const dag = new DAG({ dagId: 'lookup_dag', tasks: ids.map((id) =>
    task(id, (context) => context.defer({ type: 'lookup', args: { id } }))) });
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry, teamName: 'data',
    onError: (error) => errors.push(error) });
  try {
    await store.syncTeams(['data', 'other']);
    await store.createConnection({ connectionId: 'stored', connType: 'postgres', host: 'stored.example', teamName: 'data' });
    await store.createConnection({ connectionId: 'foreign', connType: 'postgres', host: 'private.example', teamName: 'other' });
    const bundle = 'lookup_bundle';
    const version = 'a'.repeat(64);
    await store.saveDagDefinition(dag.toDefinition(), new Date(),
      { root: '/virtual/lookup', file: '/virtual/lookup/dag.ts', bundleName: bundle, bundleVersion: version },
      { bundleName: bundle, bundleVersion: version, archive: 'snapshot', teamName: 'data' });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(await store.getDagTeamName(dag.dagId), 'data');
    await triggerer.runOnce();
    let rows = [];
    const deadline = Date.now() + 15_000;
    do {
      rows = await store.db.selectFrom('task_triggers').selectAll().execute();
      if (rows.length === ids.length && rows.every((row) => ['fired', 'failed'].includes(row.state))) break;
      await delay(20);
    } while (Date.now() < deadline);
    const byId = Object.fromEntries(rows.map((row) => [row.task_id, row]));
    const value = (json) => JSON.parse(json).value;
    assert.equal(value(byId.stored.event_json).host, 'stored.example');
    assert.equal(value(byId.override.event_json).host, 'team.example');
    assert.equal(value(byId.override.event_json).missing, null);
    assert.equal(value(byId.foreign.error_json).name, 'ConnectionNotFoundError');
    assert.match(value(byId.invalid.error_json).message, /environment value.*invalid/i);
    assert.equal(value(byId.throw.error_json).message, 'source failed');
    assert.equal(errors.length, 3);
  } finally {
    await triggerer.stop();
    await store.close();
    variables.forEach((key, index) => {
      if (previous[index] === undefined) delete process.env[key];
      else process.env[key] = previous[index];
    });
  }
});
