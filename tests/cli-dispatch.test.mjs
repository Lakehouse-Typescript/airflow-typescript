import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';

const execute = promisify(execFile);
const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));

test('CLI dispatches each command family to its help', { timeout: 180_000 }, async () => {
  const commands = ['dags', 'tasks', 'backfill', 'backfills', 'assets', 'config', 'providers',
    'plugins', 'db', 'pools', 'variables', 'teams', 'connections', 'rotate-fernet-key'];
  for (let index = 0; index < commands.length; index += 3) {
    await Promise.all(commands.slice(index, index + 3).map(async (command) => {
      const { stdout, stderr } = await execute(process.execPath, [cli, command, '--help']);
      assert.match(stdout, /usage/i, command);
      assert.equal(stderr, '', command);
    }));
  }
});
