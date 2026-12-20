import assert from 'node:assert/strict';
import test from 'node:test';
import { getRuntimeVaryingValueMessage as check } from '../dist/runtime-varying-checker.js';

test('the checker reports varying DAG and task arguments with source locations', () => {
  const source = [
    "import { randomUUID as uuid } from 'node:crypto';",
    "import * as clock from 'node:perf_hooks';",
    "const suffix = uuid();",
    "const value = Math.random();",
    "new DAG({ dagId: `report_${suffix}`, startDate: new Date() });",
    "task('work', { retries: value > 0 ? 1 : 0 });",
    "new SqlOperator({ sql: String(clock.now()) });",
  ].join('\n');
  const message = check(source, 'warning');
  assert.match(message, /Line 5:/);
  assert.match(message, /Line 6:/);
  assert.match(message, /Line 7:/);
  assert.match(message, /uuid\(\)/);
  assert.match(message, /Math\.random\(\)/);
  assert.match(message, /clock\.now\(\)/);
  assert.equal(check(source, 'error'), message);
  assert.equal(check(source, 'off'), null);
});

test('the checker follows bindings, expressions and module forms', () => {
  const sources = [
    ["const crypto = require('node:crypto'); new DAG({ id: crypto.randomBytes(4) });", 'crypto.randomBytes(4)'],
    ["const { v4: uuid } = require('uuid'); new DAG({ id: uuid() });", 'uuid()'],
    ["new DAG({ id: require('crypto').randomUUID() });", "require('crypto').randomUUID()"],
    ["import { performance } from 'node:perf_hooks'; new DAG({ id: performance.now() });", 'performance.now()'],
    ["import { performance as timer } from 'node:perf_hooks'; new DAG({ id: timer.now() });", 'timer.now()'],
    ["import { webcrypto } from 'node:crypto'; new DAG({ id: webcrypto.randomUUID() });", 'webcrypto.randomUUID()'],
    ["import { webcrypto as wc } from 'node:crypto'; new DAG({ id: wc.randomUUID() });", 'wc.randomUUID()'],
    ["import * as tools from 'node:crypto'; new DAG({ id: tools.randomBytes(4) });", 'tools.randomBytes(4)'],
    ["const tools = require('node:crypto'); new DAG({ id: tools.randomUUID() });", 'tools.randomUUID()'],
    ["const { performance: timer } = require('node:perf_hooks'); new DAG({ id: timer.now() });", 'timer.now()'],
    ["import { nanoid } from 'nanoid'; new DAG({ id: nanoid() });", 'nanoid()'],
    ["import { v7 } from 'uuid'; new DAG({ id: v7() });", 'v7()'],
    ["for (const id of [Math.random()]) { new DAG({ id }); }", 'Math.random()'],
    ["const x = Date.now(); new DAG({ id: [1, x].join('') });", 'Date.now()'],
    ["const x = process.hrtime.bigint(); new DAG({ id: { ...x } });", 'process.hrtime.bigint()'],
    ["const x = Math.random(); new DAG({ id: x && x + 1 });", 'Math.random()'],
    ["const x = Math.random(); new DAG({ id: !x });", 'Math.random()'],
    ["const x = Math.random(); new DAG({ id: x?.value });", 'Math.random()'],
    ["new DAG({ id: new Date(undefined) });", 'new Date(undefined)'],
  ];
  for (const [source, expected] of sources) {
    const message = check(source, 'warning');
    assert.ok(message?.includes(expected), source + ': ' + message);
  }
});

test('stable definitions and runtime task callbacks do not produce warnings', () => {
  for (const source of [
    "new DAG({ dagId: 'stable', startDate: new Date('2024-01-01') });",
    "new DAG({ dagId: 'stable', tasks: [task('work', () => Math.random())] });",
    "const id = Math.random(); function work() { return id; } task('work', work);",
    "const id = 'stable'; for (const x of ['a', 'b']) new DAG({ id: x });",
    "not valid javascript {{{",
  ]) assert.equal(check(source, 'warning'), null);
});

test('the checker follows CommonJS aliases of runtime-varying functions', () => {
  for (const [source, expected] of [
    ["const uuid = require('node:crypto').randomUUID; new DAG({ dagId: uuid() });", 'uuid()'],
    ["const bytes = require('crypto')['randomBytes']; task('work', { value: bytes(4) });", 'bytes(4)'],
    ["const version = require('uuid').v7; new DAG({ dagId: version() });", 'version()'],
  ]) {
    const message = check(source, 'warning');
    assert.ok(message?.includes('Runtime-varying value: ' + expected), source + ': ' + message);
  }
  assert.equal(check("const join = require('node:path').join; new DAG({ dagId: join('a', 'b') });", 'warning'), null);
  assert.equal(check("const uuid = require('crypto').randomUUID; task('work', () => uuid());", 'warning'), null);
});
