import { getHideSensitiveVarConnFields } from './config.js';
import { sensitiveNameMatcher } from './rendered-fields.js';

export function redactAssetExtra(extra: Readonly<Record<string, unknown>>, force = false): Readonly<Record<string, unknown>> {
  if (!force && !getHideSensitiveVarConnFields()) return extra;
  const sensitive = sensitiveNameMatcher();
  const redact = (value: unknown, key = ''): unknown => {
    if (key !== '' && sensitive(key) && value !== null && value !== '') return '***';
    if (Array.isArray(value)) return value.map((item) => redact(item));
    if (typeof value === 'object' && value !== null) {
      return Object.fromEntries(Object.entries(value).map(([name, item]) => [name, redact(item, name)]));
    }
    return value;
  };
  return redact(extra) as Readonly<Record<string, unknown>>;
}
