const reservedXComSerializationKeys = new Set([
  '__classname__',
  '__version__',
  '__data__',
  '__id__',
  '__cache__',
  '__type',
  '__source',
  '__var',
]);

export function findReservedXComValueKeys(
  value: unknown,
  path = 'value',
  decodeJsonStrings = true,
): { readonly path: string; readonly keys: readonly string[] } | null {
  if (typeof value === 'string') {
    if (!decodeJsonStrings) {
      return null;
    }
    let decoded: unknown;
    try {
      decoded = JSON.parse(value);
    } catch {
      return null;
    }
    return decoded !== null && typeof decoded === 'object'
      ? findReservedXComValueKeys(decoded, path, decodeJsonStrings)
      : null;
  }
  if (Array.isArray(value)) {
    for (const [index, item] of value.entries()) {
      const result = findReservedXComValueKeys(item, path + '[' + index + ']', decodeJsonStrings);
      if (result !== null) {
        return result;
      }
    }
    return null;
  }
  if (value === null || typeof value !== 'object') {
    return null;
  }
  const entries = Object.entries(value);
  const keys = entries
    .map(([key]) => key)
    .filter((key) => reservedXComSerializationKeys.has(key))
    .sort();
  if (keys.length > 0) {
    return { path, keys };
  }
  for (const [key, item] of entries) {
    const result = findReservedXComValueKeys(item, path + '.' + key, decodeJsonStrings);
    if (result !== null) {
      return result;
    }
  }
  return null;
}
