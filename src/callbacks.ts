import type { TaskContext } from './types.js';

export type TaskCallback = (context: TaskContext) => void | Promise<void>;
export type TaskCallbackInput = TaskCallback | readonly TaskCallback[] | null;

export function normalizeTaskCallbacks(
  value: TaskCallbackInput | undefined,
  label: string,
): readonly TaskCallback[] {
  const callbacks = value == null ? [] : typeof value === 'function' ? [value] : value;
  if (!Array.isArray(callbacks) || callbacks.some((callback) => typeof callback !== 'function')) {
    throw new TypeError(`${label} must be a callback or a list of callbacks.`);
  }
  return Object.freeze([...callbacks]);
}
