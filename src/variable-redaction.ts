import { getHideSensitiveVarConnFields } from './config.js';
import { sensitiveNameMatcher } from './rendered-fields.js';

const mask = '***';

export function redactVariableValue(key: string, value: string, force = false): string {
  if ((!force && !getHideSensitiveVarConnFields()) || value.length === 0) return value;
  const sensitive = sensitiveNameMatcher();
  if (sensitive(key)) return mask;
  let parsed: unknown;
  try { parsed = JSON.parse(value) as unknown; }
  catch { return value; }
  const redact = (item: unknown, name = ''): unknown => {
    if (name !== '' && sensitive(name) && item !== null && item !== '') return mask;
    if (Array.isArray(item)) return item.map((child) => redact(child));
    if (isObject(item)) return Object.fromEntries(Object.entries(item).map(([childKey, child]) => [childKey, redact(child, childKey)]));
    return item;
  };
  const redacted = redact(parsed);
  return JSON.stringify(redacted) === JSON.stringify(parsed) ? value : JSON.stringify(redacted, null, 2);
}

export function restoreMaskedVariableValue(key: string, value: string, stored: string): string {
  if (!getHideSensitiveVarConnFields() || !value.includes(mask)) return value;
  const sensitive = sensitiveNameMatcher();
  if (sensitive(key) && value === mask) return stored;
  let incoming: unknown;
  let previous: unknown;
  try {
    incoming = JSON.parse(value) as unknown;
    previous = JSON.parse(stored) as unknown;
  } catch { return value; }
  let restored = false;
  const merge = (item: unknown, original: unknown, name = ''): unknown => {
    if (name !== '' && sensitive(name) && item === mask && original !== undefined) {
      restored = true;
      return original;
    }
    if (Array.isArray(item) && Array.isArray(original)) {
      return item.map((child, index) => merge(child, original[index]));
    }
    if (isObject(item) && isObject(original)) {
      return Object.fromEntries(Object.entries(item).map(([childKey, child]) =>
        [childKey, merge(child, Object.hasOwn(original, childKey) ? original[childKey] : undefined, childKey)]));
    }
    return item;
  };
  const merged = merge(incoming, previous);
  return restored ? JSON.stringify(merged, null, 2) : value;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
