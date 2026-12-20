import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, mkdir, readdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { adminFileFormat, isAdminObject, readAdminFile, writeAdminJson, writeAdminText } from '../dist/admin-cli-files.js';

test('administration files validate formats and write atomically', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-admin-files-'));
  try {
    const json = join(directory, 'values.json');
    const yaml = join(directory, 'values.yaml');
    const env = join(directory, '.env');
    await writeAdminJson(json, { name: 'report', enabled: true });
    assert.deepEqual(await readAdminFile(json, ['json']), { name: 'report', enabled: true });
    assert.equal((await stat(json)).mode & 0o777, 0o600);
    await writeFile(yaml, 'name: report\nenabled: true\n');
    await writeFile(env, 'NAME=report\nMODE="daily"\n');
    assert.deepEqual(await readAdminFile(yaml, ['yaml']), { name: 'report', enabled: true });
    assert.deepEqual(await readAdminFile(env, ['env']), { NAME: 'report', MODE: 'daily' });
    assert.equal(adminFileFormat('VALUES.YML'), 'yaml');
    assert.equal(adminFileFormat('config.env'), 'env');
    assert.equal(adminFileFormat('-'), 'json');
    assert.throws(() => adminFileFormat('values.txt'), /Use a/);
    await assert.rejects(readAdminFile(json, ['yaml']), /does not support/);
    await writeFile(json, '{invalid');
    await assert.rejects(readAdminFile(json, ['json']), /json input is invalid/);
    await writeFile(yaml, 'name: first\nname: second\n');
    await assert.rejects(readAdminFile(yaml, ['yaml']), /yaml input is invalid/);
    const destination = join(directory, 'folder');
    await mkdir(destination);
    await assert.rejects(writeAdminText(destination, 'contents'));
    assert.deepEqual((await readdir(directory)).sort(), ['.env', 'folder', 'values.json', 'values.yaml']);
    assert.equal(await readFile(json, 'utf8'), '{invalid');
    assert.equal(isAdminObject({}), true);
    for (const value of [null, [], 'text', 1]) assert.equal(isAdminObject(value), false);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('administration files support JSON on standard input and output', () => {
  const module = new URL('../dist/admin-cli-files.js', import.meta.url).href;
  const result = spawnSync(process.execPath, ['--input-type=module', '-e',
    `import { readAdminFile, writeAdminJson } from ${JSON.stringify(module)};
     await writeAdminJson('-', await readAdminFile('-', ['json']));`],
  { input: '{"name":"report","count":2}', encoding: 'utf8' });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(JSON.parse(result.stdout), { name: 'report', count: 2 });
});
