import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('native template fields parse literal values and positional XCom keys', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const source = task('source', (context) => { context.xcom.push('custom', 42); return 'default'; });
  const render = task('render', (_, args) => args, { templateFields: ['values'] })
    .partial({ values: ['True', 'False', 'None', '23', '{"key":1}', 'plain',
      '{{ xcom_pull("source", "custom") }}'] }).dependsOn(source);
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(
      new DAG({ dagId: 'native_literals', tasks: [source, render], renderTemplateAsNativeObj: true }), { runId: 'run' });
    const instance = result.taskInstances.find((item) => item.taskId === 'render');
    assert.equal(result.dagRun.state, 'success', JSON.stringify(instance.error));
    assert.deepEqual(instance.result.values, [true, false, null, 23, { key: 1 }, 'plain', 42]);
  } finally { await store.close(); }
});
