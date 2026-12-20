import assert from 'node:assert/strict';
import test from 'node:test';
import { getRuntimeVaryingValueMessage as check } from '../dist/runtime-varying-checker.js';

test('the checker follows optional calls from required modules', () => {
  for (const [source, value] of [
    ["new DAG({ dagId: (require('node:crypto')?.randomUUID)() });", "(require('node:crypto')?.randomUUID)()"],
    ["task('work', { value: (require('node:crypto')?.['randomBytes'])(4) });", "(require('node:crypto')?.['randomBytes'])(4)"],
    ["new DAG({ dagId: (require('uuid')?.v4)() });", "(require('uuid')?.v4)()"],
  ]) {
    const message = check(source, 'warning');
    assert.ok(message?.includes('Runtime-varying value: ' + value), source + ': ' + message);
  }
  assert.equal(check("new DAG({ dagId: (require('node:path')?.join)('a', 'b') });", 'warning'), null);
  assert.equal(check("task('work', () => (require('node:crypto')?.randomUUID)());", 'warning'), null);
});

test('the checker follows aliases of optional required module members', () => {
  for (const [source, value] of [
    ["const uuid = require('node:crypto')?.randomUUID; new DAG({ dagId: uuid() });", 'uuid()'],
    ["const bytes = require('node:crypto')?.['randomBytes']; task('work', { value: bytes(4) });", 'bytes(4)'],
  ]) {
    const message = check(source, 'warning');
    assert.ok(message?.includes('Runtime-varying value: ' + value), source + ': ' + message);
  }
});

test('the checker leaves unresolved module and callable expressions alone', () => {
  for (const source of [
    'const tools = require(moduleName); new DAG({ dagId: tools.make() });',
    'const make = require(moduleName)?.make; new DAG({ dagId: make() });',
    'new DAG({ dagId: (require(moduleName)?.make)() });',
    'new DAG({ dagId: (tools?.make)() });',
    'new DAG({ dagId: (enabled ? make : fallback)() });',
  ]) assert.equal(check(source, 'warning'), null, source);
});
