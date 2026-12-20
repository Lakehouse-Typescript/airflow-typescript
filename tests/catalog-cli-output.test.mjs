import assert from 'node:assert/strict';
import test from 'node:test';
import { runCatalogCli } from '../dist/catalog-cli.js';

test('config get-value supports plain and structured output', async (t) => {
  const lines = [];
  t.mock.method(console, 'log', (...args) => lines.push(args.join(' ')));
  const previous = process.env.AIRFLOW__CORE__EXECUTOR;
  process.env.AIRFLOW__CORE__EXECUTOR = 'ExampleExecutor';
  try {
    await runCatalogCli('config', ['get-value', 'core', 'executor']);
    assert.deepEqual(lines.splice(0), ['ExampleExecutor']);
    await runCatalogCli('config', ['get-value', 'CORE', 'EXECUTOR', '--output', 'json']);
    assert.deepEqual(JSON.parse(lines.pop()), [
      { section: 'core', option: 'executor', value: 'ExampleExecutor' },
    ]);
    await assert.rejects(runCatalogCli('config', ['get-value', 'core', 'missing']), /was not found/);
  } finally {
    if (previous === undefined) delete process.env.AIRFLOW__CORE__EXECUTOR;
    else process.env.AIRFLOW__CORE__EXECUTOR = previous;
  }
});
