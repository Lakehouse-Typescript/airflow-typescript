const REGION_SEPARATOR = '\u001f';

export interface StoredTaskIdentity {
  readonly taskId: string;
  readonly regionId: string | null;
  readonly regionIndex: number | null;
}

export function encodeStoredTaskId(
  taskId: string,
  regionId: string | null | undefined,
  regionIndex: number | null | undefined,
): string {
  if (regionId == null) {
    if (regionIndex != null) {
      throw new TypeError('A loop region index requires a region ID.');
    }
    return taskId;
  }
  if (regionId.length === 0 || regionId.includes(REGION_SEPARATOR)) {
    throw new TypeError('Loop region ID must be a non-empty string.');
  }
  if (!Number.isSafeInteger(regionIndex) || (regionIndex ?? 0) < 1) {
    throw new RangeError('Loop region index must be a positive safe integer.');
  }
  return `${taskId}${REGION_SEPARATOR}${regionId}${REGION_SEPARATOR}${regionIndex}`;
}

export function decodeStoredTaskId(storedTaskId: string): StoredTaskIdentity {
  const finalSeparator = storedTaskId.lastIndexOf(REGION_SEPARATOR);
  if (finalSeparator < 0) {
    return { taskId: storedTaskId, regionId: null, regionIndex: null };
  }
  const regionSeparator = storedTaskId.lastIndexOf(REGION_SEPARATOR, finalSeparator - 1);
  if (regionSeparator < 0) {
    return { taskId: storedTaskId, regionId: null, regionIndex: null };
  }
  const regionIndex = Number(storedTaskId.slice(finalSeparator + 1));
  const regionId = storedTaskId.slice(regionSeparator + 1, finalSeparator);
  if (!Number.isSafeInteger(regionIndex) || regionIndex < 1 || regionId.length === 0) {
    return { taskId: storedTaskId, regionId: null, regionIndex: null };
  }
  return {
    taskId: storedTaskId.slice(0, regionSeparator),
    regionId,
    regionIndex,
  };
}
