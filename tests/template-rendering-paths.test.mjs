import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { rewriteTemplateResourceExpressions } from '../dist/template-resource-expressions.js';

test('resource rewriting preserves incomplete templates and quoted text', () => {
  for (const source of [
    '{{ var.value[params.key }}',
    '{{ "unterminated var.value.key }}',
    '{% raw %}{{ var.value.key }}',
    '{{ "var.value.key" }}',
  ]) assert.equal(rewriteTemplateResourceExpressions(source), source);
  assert.equal(rewriteTemplateResourceExpressions('{{ var.value[params["key"]] }}'),
    '{{ __airflow_var_value(params["key"]) }}');
});

test('templates render nested values, XCom selections and resource defaults', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-template-paths-'));
  const store = createSqliteMetadataStore(':memory:');
  const first = task('first', () => 'one');
  const second = task('second', () => 'two');
  const render = task('render', (_, args) => args, { templateFields: ['values', 'details', 'fallback', 'empty'] })
    .partial({
      values: ['{{ xcom_pull(["first", "second"]) }}', '{{ ti.xcom_pull("first") }}'],
      details: { label: '{{ "hello" | shout }}', macro: '{{ answer() }}', included: '{% include "fragment.j2" %}' },
      fallback: '{{ var.value.get("missing", "default") }} {{ conn.get("missing", "offline") }}',
      empty: '{{ var.value.get("", "empty") }} {{ conn.get(null, "offline") }}',
    }).dependsOn(first, second);
  const dag = new DAG({ dagId: 'template_paths', tasks: [first, second, render], templateSearchPath: [directory],
    renderTemplateAsNativeObj: true, userDefinedMacros: { answer: () => 42 },
    userDefinedFilters: { shout: (value) => String(value).toUpperCase() } });
  try {
    await writeFile(join(directory, 'fragment.j2'), 'included {{ dag_id }}');
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run', logicalDate: null });
    const instance = result.taskInstances.find((item) => item.taskId === 'render');
    assert.equal(result.dagRun.state, 'success', JSON.stringify(instance.error));
    assert.deepEqual(instance.result, {
      values: [['one', 'two'], 'one'],
      details: { label: 'HELLO', macro: 42, included: 'included template_paths' },
      fallback: 'default offline', empty: 'empty offline',
    });
  } finally {
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('missing template resources fail the task and preserve the error', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    for (const [name, value, message] of [
      ['variable', '{{ var.value.missing }}', /Variable.*missing/i],
      ['connection', '{{ conn.missing.host }}', /Connection.*missing/i],
      ['json', '{{ var.json.invalid }}', /JSON|Unexpected/],
    ]) {
      await store.setVariable('invalid', 'not-json');
      const work = task('work', (_, args) => args.value, { templateFields: ['value'] }).partial({ value });
      const result = await new LocalExecutor({ metadataStore: store }).run(
        new DAG({ dagId: 'missing_' + name, tasks: [work], renderTemplateAsNativeObj: true }), { runId: 'run' },
      );
      assert.equal(result.dagRun.state, 'failed');
      assert.match(result.taskInstances[0].error.message, message);
    }
  } finally { await store.close(); }
});
