import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, task } from '../dist/index.js';
import { prepareTaskRenderingInputs } from '../dist/executor/local-executor.js';

test('rendering resolves indexed historical XComs in order and within their region', () => {
  const source = task('source', () => null);
  const mapped = task('mapped', (_, { value }) => value).expand({ value: source.output });
  const dag = new DAG({ dagId: 'render_history', tasks: [source, mapped] });
  const instance = { taskId: 'mapped', runId: 'run', mapIndex: 1 };
  const record = (mapIndex, value, extra = {}) => ({
    taskId: 'source', mapIndex, key: 'return_value', value, ...extra,
  });
  const records = [
    record(4, 'last'), record(0, 'first'), record(2, 'middle'),
    record(1, 'other key', { key: 'checkpoint' }),
    record(1, 'other region', { regionId: 'region', regionIndex: 1 }),
    record(1, 'other task', { taskId: 'other' }),
  ];
  const render = (values) => prepareTaskRenderingInputs(dag, instance, [instance], [], values).arguments_;
  assert.deepEqual(render(records), { value: 'middle' });
  assert.deepEqual(render([...records, record(-1, ['scalar first', 'scalar second'])]), { value: 'scalar second' });
  assert.throws(() => render([]), /must be an array or object/);
});
