export function normalizeTriggerQueues(queues: readonly string[] | undefined): readonly string[] | undefined {
  if (queues === undefined) return undefined;
  if (!Array.isArray(queues) || queues.length === 0 || queues.some((queue) =>
    typeof queue !== 'string' || queue.trim().length === 0 || queue.trim().length > 250)) {
    throw new TypeError('Triggerer queues must contain names from 1 through 250 characters.');
  }
  return Object.freeze([...new Set(queues.map((queue) => queue.trim()))]);
}
