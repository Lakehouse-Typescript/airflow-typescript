import assert from 'node:assert/strict';
import test from 'node:test';
import { redactVariableValue, restoreMaskedVariableValue } from '../dist/variable-redaction.js';

test('variable values preserve ordinary fields when sensitive fields are masked and restored', () => {
  const key = 'AIRFLOW__CORE__HIDE_SENSITIVE_VAR_CONN_FIELDS';
  const previous = process.env[key];
  process.env[key] = 'true';
  try {
    const stored = JSON.stringify({
      region: 'eu', password: 'example-password', entries: [{ api_key: 'example-key', name: 'first' }],
      empty_token: '', optional_secret: null,
    });
    const masked = JSON.parse(redactVariableValue('settings', stored));
    assert.deepEqual(masked, {
      region: 'eu', password: '***', entries: [{ api_key: '***', name: 'first' }],
      empty_token: '', optional_secret: null,
    });
    masked.region = 'us';
    const restored = JSON.parse(restoreMaskedVariableValue('settings', JSON.stringify(masked), stored));
    assert.equal(restored.region, 'us');
    assert.equal(restored.password, 'example-password');
    assert.equal(restored.entries[0].api_key, 'example-key');
    assert.equal(redactVariableValue('api_token', 'example-value'), '***');
    assert.equal(restoreMaskedVariableValue('api_token', '***', 'example-value'), 'example-value');
    assert.equal(redactVariableValue('notes', 'plain text'), 'plain text');
    assert.equal(redactVariableValue('settings', '{"region":"eu"}'), '{"region":"eu"}');
    assert.equal(restoreMaskedVariableValue('settings', 'not JSON ***', stored), 'not JSON ***');
    assert.equal(restoreMaskedVariableValue('settings', '{"name":"new"}', stored), '{"name":"new"}');
    process.env[key] = 'false';
    assert.equal(redactVariableValue('api_token', 'example-value'), 'example-value');
    assert.equal(redactVariableValue('api_token', 'example-value', true), '***');
    assert.equal(restoreMaskedVariableValue('api_token', '***', 'example-value'), '***');
  } finally {
    if (previous === undefined) delete process.env[key];
    else process.env[key] = previous;
  }
});
