import assert from 'node:assert/strict';
import test from 'node:test';
import { MySqlHook } from '../providers/mysql/dist/index.js';
import { RedisHook, redisConnectionTestProvider } from '../providers/redis/dist/index.js';

for (const [name, Hook, closeMethod] of [['MySQL', MySqlHook, 'end'], ['Redis', RedisHook, 'close']]) {
  test(`${name} hook preserves action errors and reports cleanup failures`, async () => {
    let connections = 0;
    let closes = 0;
    let closeError;
    const client = { async [closeMethod]() { closes++; if (closeError) throw closeError; } };
    class HookWithClient extends Hook {
      async getConnection() { connections++; return client; }
    }
    const hook = new HookWithClient();
    assert.equal(await hook.withConnection(() => 'done'), 'done');
    closeError = new Error('close failed');
    await assert.rejects(hook.withConnection(() => 'done'), (error) => error === closeError);
    const actionError = new Error('action failed');
    await assert.rejects(hook.withConnection(() => { throw actionError; }), (error) => error === actionError);
    await assert.rejects(hook.withConnection(null), /action/);
    assert.equal(connections, 3);
    assert.equal(closes, 3);
  });
}

test('MySQL hook validates options and returns records or an empty first result', async () => {
  for (const options of [{ mysqlConnId: '' }, { mysqlConnId: 'x'.repeat(251) }, { schema: ' ' }, { initCommand: '' }]) {
    assert.throws(() => new MySqlHook(options), TypeError);
  }
  const results = [[{ value: 1 }], [], { affectedRows: 1 }];
  class HookWithClient extends MySqlHook {
    async getConnection() {
      return { async execute() { return [results.shift()]; }, async end() {} };
    }
  }
  const hook = new HookWithClient();
  assert.deepEqual(await hook.getFirst('select 1'), { value: 1 });
  assert.equal(await hook.getFirst('select 1'), null);
  await assert.rejects(hook.getRecords('update table set value = 1'), /did not return records/);
  await assert.rejects(new MySqlHook().getConnection({ id: 'other' }), /does not match/);
});

test('Redis validates startup node configuration before connecting', async () => {
  const connection = { id: 'redis', type: 'redis', host: 'localhost', port: null,
    login: null, password: null, schema: null };
  assert.throws(() => new RedisHook({ redisConnId: '' }), /connection ID/);
  assert.throws(() => new RedisHook({ connectionTimeoutMs: -1 }), /timeout/);
  for (const startup_nodes of [42, 'invalid:', 'node:0']) {
    await assert.rejects(redisConnectionTestProvider.testConnection({
      ...connection, extra: { cluster: true, startup_nodes },
    }), /startup/);
  }
});
