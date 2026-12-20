import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';
import {
  FanOutMapper, FixedKeyMapper, IdentityMapper, registerPartitionWindow, RollupMapper, WindowDirection,
} from '../dist/index.js';
import { deserializePartitionMapper, serializePartitionMapper } from '../dist/partition-mappers/base.js';
import { deserializeWindow, serializeWindow } from '../dist/partition-mappers/windows.js';
import { SelectedKeysWindow, partitionWindowFactories } from './fixtures/custom-partition-window.mjs';

const execute = promisify(execFile);

test('custom windows round-trip inside rollups and fan-outs', () => {
  registerPartitionWindow('example.selected-keys.v1', partitionWindowFactories['example.selected-keys.v1']);
  for (const direction of [WindowDirection.FORWARD, WindowDirection.BACKWARD]) {
    const window = new SelectedKeysWindow(['a', 'b'], direction);
    assert.deepEqual(window.toDefinition(), serializeWindow(window));
    const rollup = new RollupMapper({ upstreamMapper: new FixedKeyMapper('all'), window });
    const fanout = new FanOutMapper({
      upstreamMapper: new FixedKeyMapper('all'), window, downstreamMapper: new IdentityMapper(),
    });
    for (const mapper of [rollup, fanout]) {
      const definition = JSON.parse(JSON.stringify(serializePartitionMapper(mapper)));
      const restored = deserializePartitionMapper(definition);
      assert.deepEqual(serializePartitionMapper(restored), definition);
      assert.deepEqual(restored.mapPartitionKey('a'), mapper.mapPartitionKey('a'));
      assert.deepEqual(restored.window.toUpstream('all'), window.toUpstream('all'));
    }
    assert.deepEqual(deserializePartitionMapper(serializePartitionMapper(rollup)).expectedUpstreamKeys('all'),
      window.toUpstream('all'));
  }
});

test('custom window factories validate names, data and direction', () => {
  assert.throws(() => registerPartitionWindow('bad name', () => null), /Partition window type/);
  assert.throws(() => registerPartitionWindow('example.selected-keys.v1', () => null), /already registered/);
  assert.throws(() => deserializeWindow({ type: 'custom', name: 'missing', direction: 'forward', data: {} }),
    /not registered/);
  assert.throws(() => deserializeWindow({
    type: 'custom', name: 'example.selected-keys.v1', direction: 'forward', data: [],
  }), /JSON object/);
  const invalidData = new SelectedKeysWindow(['a']);
  invalidData.serialize = () => ({ value: NaN });
  assert.throws(() => serializeWindow(invalidData), /finite numbers/);
  registerPartitionWindow('invalid.window', () => new SelectedKeysWindow(['a']));
  assert.throws(() => deserializeWindow({ type: 'custom', name: 'invalid.window', direction: 'forward', data: {} }),
    /matching/);
  registerPartitionWindow('wrong.direction', () => {
    const window = new SelectedKeysWindow(['a']);
    window.windowType = 'wrong.direction';
    return window;
  });
  assert.throws(() => deserializeWindow({
    type: 'custom', name: 'wrong.direction', direction: 'backward', data: {},
  }), /matching/);
});

test('a separate process restores custom windows from provider configuration', async () => {
  registerPartitionWindow('example.selected-keys.v1', partitionWindowFactories['example.selected-keys.v1']);
  const window = new SelectedKeysWindow(['a', 'b'], WindowDirection.BACKWARD);
  const entry = new URL('../dist/index.js', import.meta.url).href;
  const windows = new URL('../dist/partition-mappers/windows.js', import.meta.url).href;
  const config = fileURLToPath(new URL('./fixtures/custom-partition-window.mjs', import.meta.url));
  const script = `
    import { loadAirflowPluginsFromConfig } from ${JSON.stringify(entry)};
    import { deserializeWindow } from ${JSON.stringify(windows)};
    await loadAirflowPluginsFromConfig(process.env.CONFIG);
    const window = deserializeWindow(JSON.parse(process.env.DEFINITION));
    process.stdout.write(JSON.stringify(window.toUpstream('all')));
  `;
  const { stdout } = await execute(process.execPath, ['--input-type=module', '-e', script], {
    env: { ...process.env, CONFIG: config, DEFINITION: JSON.stringify(serializeWindow(window)) },
  });
  assert.deepEqual(JSON.parse(stdout), ['b', 'a']);
});
