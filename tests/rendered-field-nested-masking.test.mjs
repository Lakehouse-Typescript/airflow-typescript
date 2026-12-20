import assert from 'node:assert/strict';
import test from 'node:test';
import { collectTemplateSecrets, sanitizeRenderedFields } from '../dist/rendered-fields.js';

test('nested JSON and plain text are handled when masking rendered fields', () => {
  const shared = { value: 'synthetic-private-value' };
  const secrets = collectTemplateSecrets([
    ['settings', JSON.stringify({ nested: JSON.stringify({ access_token: 'synthetic-token' }),
      display: '[plain text', password: { values: [12345, false] } })],
    ['notes', '{ordinary text'], ['empty', null],
  ], [{ password: shared, metadata: shared }]);
  for (const value of ['synthetic-token', 'synthetic-private-value', '12345', 'false']) {
    assert.ok(secrets.includes(value));
  }
  assert.deepEqual(sanitizeRenderedFields({ header: 'Bearer synthetic-token', value: 'synthetic-private-value',
    display: 'ordinary text', number: 12345 }, secrets), {
    header: '[redacted]', value: '[redacted]', display: 'ordinary text', number: '[redacted]',
  });
});
