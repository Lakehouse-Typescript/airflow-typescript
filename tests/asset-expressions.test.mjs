import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, assetAlias, AssetAccessControl, AssetExpression, AssetWatcher, eventTrigger } from '../dist/index.js';
import {
  assetScheduleHasConjunction, deserializeAssetSchedule, getAssetScheduleClauses, getAssetScheduleDefinitions,
  getAssetScheduleReferences, normalizeAssetExtra, normalizeAssetSchedule, serializeAssetReference, serializeAssetSchedule,
} from '../dist/assets.js';

test('asset expressions retain aliases, watchers and alternative scheduling clauses', () => {
  const watcher = (name, source) => new AssetWatcher(name, eventTrigger('poll', { source }));
  const orders = asset('test://orders', { name: 'orders', extra: { region: ['eu'] },
    watchers: [watcher('daily', 'a')], accessControl: { producerTeams: ['finance', 'finance'], consumerTeams: ['analytics'] } });
  const ordersAgain = asset('test://orders', { watchers: [watcher('hourly', 'b')] });
  const payments = asset('test://payments');
  const alias = assetAlias('settled');
  const schedule = orders.or(payments).and(alias.or(ordersAgain));
  const definition = serializeAssetSchedule(schedule);
  assert.deepEqual(serializeAssetSchedule(deserializeAssetSchedule(definition)), definition);
  assert.deepEqual(serializeAssetReference(alias), { type: 'asset_alias', alias: { name: 'settled' } });
  assert.deepEqual(getAssetScheduleReferences(schedule), [
    { type: 'asset', uri: 'test://orders' }, { type: 'asset', uri: 'test://payments' },
    { type: 'asset_alias', name: 'settled' },
  ]);
  assert.equal(getAssetScheduleClauses(schedule).length, 4);
  assert.equal(assetScheduleHasConjunction(schedule), true);
  assert.equal(assetScheduleHasConjunction(orders.or(payments)), false);
  assert.equal(assetScheduleHasConjunction(orders.or(payments.and(alias))), true);
  assert.equal(orders.or(payments).or(alias).operands.length, 3);
  assert.deepEqual(getAssetScheduleDefinitions(schedule)[0].watchers.map((item) => item.name), ['daily', 'hourly']);
  assert.deepEqual(orders.accessControl.toDefinition(), {
    producerTeams: ['finance'], consumerTeams: ['analytics'], allowGlobal: true,
  });
  assert.equal(normalizeAssetSchedule([orders]), orders);
  assert.equal(normalizeAssetSchedule([orders, alias]).operator, 'and');
  assert.throws(() => getAssetScheduleDefinitions(orders.and(asset('test://orders', {
    watchers: [watcher('daily', 'different')],
  }))), /different trigger/);
});

test('asset definitions validate and freeze their inputs', () => {
  const input = { nested: { values: [1, 2] } };
  const normalized = normalizeAssetExtra(input);
  input.nested.values.push(3);
  assert.deepEqual(normalized, { nested: { values: [1, 2] } });
  assert.equal(Object.isFrozen(normalized.nested.values), true);
  for (const value of [null, [], new Date(), { value: Infinity }, { value: 1n }, { value: undefined }]) {
    assert.throws(() => normalizeAssetExtra(value), TypeError);
  }
  assert.throws(() => asset(''), /URI/);
  assert.throws(() => asset('test://a', { name: '' }), /name/);
  assert.throws(() => asset('test://a', { watchers: [{}] }), /watchers/);
  assert.throws(() => assetAlias(' '), /alias/);
  assert.throws(() => new AssetWatcher('', eventTrigger('poll', {})), /watcher name/);
  assert.throws(() => new AssetAccessControl({ producerTeams: ['Invalid'] }), TypeError);
  assert.throws(() => new AssetAccessControl({ allowGlobal: 'yes' }), /boolean/);
  assert.throws(() => normalizeAssetSchedule([]), /non-empty/);
  assert.throws(() => normalizeAssetSchedule([{}]), /Asset or AssetAlias/);
  assert.throws(() => new AssetExpression('and', [asset('test://a')]), /two operands/);
  assert.throws(() => new AssetExpression('xor', []), /operator/);
  assert.throws(() => new AssetExpression('or', [asset('test://a'), {}]), /operands/);
});
