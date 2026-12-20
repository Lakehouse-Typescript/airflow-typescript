import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('templates resolve equivalent roots and explicit XCom keys', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-template-roots-'));
  const firstRoot = join(directory, 'first');
  const secondRoot = join(directory, 'second');
  const store = createSqliteMetadataStore(':memory:');
  try {
    await mkdir(firstRoot);
    await mkdir(join(secondRoot, 'nested'), { recursive: true });
    await writeFile(join(secondRoot, 'nested', 'fragment.j2'), 'fragment {% include "child.j2" %}');
    await writeFile(join(secondRoot, 'nested', 'child.j2'), 'child {{ dag_id }}');
    await store.setVariable('present', 'yes');
    const producer = task('first', (context) => { context.xcom.push('custom', 42); return 'default'; });
    const render = task('render', (_, args) => args, { templateFields: ['included', 'secondary', 'selected', 'present'] })
      .partial({
        included: `{% include "${join(firstRoot, 'nested', 'fragment.j2')}" %}`,
        secondary: `{% include "${join(secondRoot, 'nested', 'child.j2')}" %}`,
        selected: '{{ xcom_pull({"task_id": "first", "key": "custom"}) }}',
        present: '{{ var.value.get("present", "missing") }}',
      }).dependsOn(producer);
    const dag = new DAG({ dagId: 'root_fallback', tasks: [producer, render],
      templateSearchPath: [firstRoot, secondRoot], renderTemplateAsNativeObj: true });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instance = result.taskInstances.find((item) => item.taskId === 'render');
    assert.equal(result.dagRun.state, 'success', JSON.stringify(instance.error));
    assert.deepEqual(instance.result, { included: 'fragment child root_fallback', secondary: 'child root_fallback',
      selected: 42, present: 'yes' });
  } finally {
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});
