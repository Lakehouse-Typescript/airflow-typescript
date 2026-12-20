import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { decryptFernetValue } from '../dist/storage/fernet.js';

test('Fernet rotation covers deferred arguments and queued connection tests atomically', async () => {
  const name = 'AIRFLOW__CORE__FERNET_KEY';
  const previous = process.env[name];
  const oldKey = randomBytes(32).toString('base64url');
  const newKey = randomBytes(32).toString('base64url');
  const store = createSqliteMetadataStore(':memory:');
  const defer = (id) => new DAG({ dagId: id, tasks: [task('wait', (context) =>
    context.defer({ type: 'example.wait', args: { token: 'trigger-secret' } }))] });
  const triggers = () => store.db.selectFrom('task_triggers').select(['dag_id', 'args_json']).orderBy('dag_id').execute();
  const connectionTests = () => store.db.selectFrom('connection_test_requests')
    .select(['connection_payload', 'connection_payload_encrypted']).orderBy('connection_id').execute();
  try {
    delete process.env[name];
    await new LocalExecutor({ metadataStore: store }).run(defer('plain'), { runId: 'run' });
    await store.enqueueConnectionTestRequest({ connectionId: 'plain', connType: 'example' }, 'a'.repeat(64));
    process.env[name] = oldKey;
    await new LocalExecutor({ metadataStore: store }).run(defer('secret'), { runId: 'run' });
    await store.enqueueConnectionTestRequest({ connectionId: 'secret', connType: 'example', password: 'db-secret' }, 'b'.repeat(64));
    await store.setVariable('secret', 'variable-secret');

    const originalTriggers = await triggers();
    const originalTests = await connectionTests();
    const originalVariable = await store.db.selectFrom('variables').select('value').where('variable_key', '=', 'secret').executeTakeFirstOrThrow();
    process.env[name] = newKey + ',' + oldKey;
    const counts = { variables: 1, connections: 0, triggerArguments: 1, connectionTests: 1 };
    assert.deepEqual(await store.rotateFernetKey(true), counts);
    assert.deepEqual(await triggers(), originalTriggers);
    assert.deepEqual(await connectionTests(), originalTests);

    await store.db.updateTable('task_triggers').set({ args_json: '{"value":null}' }).where('dag_id', '=', 'secret').execute();
    await assert.rejects(store.rotateFernetKey(), /Stored task trigger arguments are invalid/);
    assert.deepEqual(await store.db.selectFrom('variables').select('value').where('variable_key', '=', 'secret').executeTakeFirstOrThrow(), originalVariable);
    await store.db.updateTable('task_triggers').set({ args_json: '{' }).where('dag_id', '=', 'secret').execute();
    await assert.rejects(store.rotateFernetKey(true), /Stored task trigger arguments are invalid/);
    await store.db.updateTable('task_triggers').set({ args_json: originalTriggers[1].args_json }).where('dag_id', '=', 'secret').execute();

    assert.deepEqual(await store.rotateFernetKey(), counts);
    process.env[name] = newKey;
    const rotatedTriggers = await triggers();
    const rotatedTests = await connectionTests();
    assert.equal(rotatedTriggers[0].args_json, originalTriggers[0].args_json);
    assert.deepEqual(JSON.parse(decryptFernetValue(JSON.parse(rotatedTriggers[1].args_json).value)).value,
      { token: 'trigger-secret' });
    assert.deepEqual(rotatedTests[0], originalTests[0]);
    assert.equal(rotatedTests[1].connection_payload_encrypted, 1);
    assert.equal(JSON.parse(decryptFernetValue(rotatedTests[1].connection_payload)).value.connection.password, 'db-secret');
    assert.equal((await store.getVariable('secret')).value, 'variable-secret');
    const restored = await store.listTaskTriggersForExecution();
    assert.deepEqual(restored.find((item) => item.dagId === 'secret').specification.args, { token: 'trigger-secret' });
  } finally {
    if (previous === undefined) delete process.env[name];
    else process.env[name] = previous;
    await store.close();
  }
});
