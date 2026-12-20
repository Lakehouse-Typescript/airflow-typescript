export const MAX_PARTITION_KEY_LENGTH = 250;

export function isValidPartitionKey(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0 &&
    value.length <= MAX_PARTITION_KEY_LENGTH * 2 && [...value].length <= MAX_PARTITION_KEY_LENGTH;
}

export function validatePartitionKey(value: string): void {
  if (!isValidPartitionKey(value)) {
    throw new TypeError('Partition keys must be non-empty strings of at most 250 characters.');
  }
}
