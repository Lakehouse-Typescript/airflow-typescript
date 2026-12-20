import { getHideSensitiveVarConnFields, getMaxTemplatedFieldLength, getSensitiveVarConnNames } from './config.js';

const defaultSensitiveNames = [
  'access_key', 'access_token', 'api_key', 'apikey', 'auth_header', 'authorization', 'bearer',
  'connection_string', 'dsn', 'passphrase', 'passwd', 'password', 'private_key', 'proxy',
  'secret', 'service_account', 'service_key', 'token', 'keyfile_dict', 'webhook_url', 'credential',
];
const redacted = '[redacted]';

export function sensitiveNameMatcher(): (name: string) => boolean {
  const names = [...defaultSensitiveNames, ...getSensitiveVarConnNames()];
  return (name) => {
    const normalized = name.toLowerCase().replaceAll('-', '_');
    return names.some((part) => normalized.includes(part));
  };
}

export function collectTemplateSecrets(
  variables: Iterable<readonly [string, string | null]>, connections: Iterable<Readonly<Record<string, unknown>> | null>,
): readonly string[] {
  if (!getHideSensitiveVarConnFields()) return [];
  const sensitiveKey = sensitiveNameMatcher();
  const secrets = new Set<string>();
  const collect = (value: unknown, all: boolean): void => {
    const pending: Array<readonly [unknown, boolean]> = [[value, all]];
    const seen = new WeakMap<object, boolean>();
    while (pending.length > 0) {
      const [item, sensitive] = pending.pop()!;
      if (typeof item === 'string') {
        if (sensitive && item.length > 0) secrets.add(item);
        const trimmed = item.trim();
        if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
          try {
            const parsed = JSON.parse(trimmed) as unknown;
            if (typeof parsed === 'object' && parsed !== null) pending.push([parsed, sensitive]);
          } catch {
            // Plain text needs no nested inspection.
          }
        }
        continue;
      }
      if (typeof item === 'number' || typeof item === 'boolean') {
        if (sensitive) secrets.add(String(item));
        continue;
      }
      if (typeof item !== 'object' || item === null) continue;
      const previous = seen.get(item);
      if (previous === true || previous === sensitive) continue;
      seen.set(item, sensitive);
      if (Array.isArray(item)) for (const child of item) pending.push([child, sensitive]);
      else for (const [key, child] of Object.entries(item)) pending.push([child, sensitive || sensitiveKey(key)]);
    }
  };
  for (const [key, value] of variables) {
    if (value === null || value.length === 0) continue;
    const sensitive = sensitiveKey(key);
    if (sensitive) secrets.add(value);
    try { collect(JSON.parse(value) as unknown, sensitive); } catch { /* Plain text needs no nested inspection. */ }
  }
  for (const connection of connections) collect(connection, false);
  return [...secrets];
}

export function sanitizeRenderedFields(
  fields: Readonly<Record<string, unknown>>, secrets: readonly string[] = [],
): Readonly<Record<string, unknown>> {
  const maxLength = getMaxTemplatedFieldLength();
  const hideSensitive = getHideSensitiveVarConnFields();
  const sensitiveKey = sensitiveNameMatcher();
  const seen = new Set<object>();
  const sanitize = (value: unknown, key: string, depth: number): unknown => {
    if (hideSensitive && sensitiveKey(key)) return redacted;
    if (typeof value === 'string') return secrets.some((secret) => secret.length > 0 && value.includes(secret)) ? redacted : value;
    if (value === null) return value;
    if (typeof value === 'boolean' || typeof value === 'number') {
      if (secrets.includes(String(value))) return redacted;
      return typeof value === 'number' && !Number.isFinite(value) ? redacted : value;
    }
    if (value instanceof Date) return Number.isNaN(value.getTime()) ? redacted : value.toISOString();
    if (typeof value !== 'object' || depth >= 30 || seen.has(value)) return redacted;
    seen.add(value);
    try {
      if (Array.isArray(value)) return value.map((item) => sanitize(item, '', depth + 1));
      return Object.fromEntries(Object.entries(value).map(([name, item]) => [name, sanitize(item, name, depth + 1)]));
    } finally { seen.delete(value); }
  };
  return Object.freeze(Object.fromEntries(Object.entries(fields).map(([key, value]) => {
    const sanitized = sanitize(value, key, 0);
    const text = typeof sanitized === 'string' ? sanitized : JSON.stringify(sanitized);
    let length = 0;
    for (const _character of text) {
      if (++length > maxLength) return [key, redacted];
    }
    return [key, sanitized];
  })));
}

export function isRenderedFields(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null);
}
