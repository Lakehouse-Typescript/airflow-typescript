import assert from 'node:assert/strict';
import { syncBuiltinESMExports } from 'node:module';
import os from 'node:os';
import test from 'node:test';
import { currentTaskExecutionMetadata } from '../dist/executor/task-execution-metadata.js';

test('task metadata falls back to environment when the OS user is unavailable', (t) => {
  const user = process.env.USER;
  const username = process.env.USERNAME;
  const lookup = t.mock.method(os, 'userInfo', () => { throw new Error('User lookup unavailable'); });
  syncBuiltinESMExports();
  try {
    process.env.USER = 'task-user';
    process.env.USERNAME = 'fallback-user';
    assert.equal(currentTaskExecutionMetadata(123).unixname, 'task-user');
    delete process.env.USER;
    assert.equal(currentTaskExecutionMetadata(123).unixname, 'fallback-user');
    delete process.env.USERNAME;
    const metadata = currentTaskExecutionMetadata(123);
    assert.equal(metadata.unixname, null);
    assert.equal(metadata.pid, 123);
    assert.ok(metadata.hostname);
  } finally {
    lookup.mock.restore();
    syncBuiltinESMExports();
    if (user === undefined) delete process.env.USER;
    else process.env.USER = user;
    if (username === undefined) delete process.env.USERNAME;
    else process.env.USERNAME = username;
  }
});
