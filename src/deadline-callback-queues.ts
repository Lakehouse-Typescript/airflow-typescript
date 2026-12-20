import { loadProviderConfigModule } from './provider-config-module.js';
import type { AsyncDeadlineCallbackQueueRunner } from './triggerer-service.js';

export function normalizeDeadlineCallbackQueues(
  value: unknown,
): Readonly<Record<string, AsyncDeadlineCallbackQueueRunner>> {
  if (value === undefined) return Object.freeze({});
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Deadline callback queues must be an object.');
  }
  const entries = Object.entries(value);
  for (const [name, runner] of entries) {
    if (name.trim().length === 0 || name.length > 250 || typeof runner !== 'function') {
      throw new TypeError('Async deadline callback queues require a queue name and runner function.');
    }
  }
  return Object.freeze(Object.fromEntries(entries)) as Readonly<Record<string, AsyncDeadlineCallbackQueueRunner>>;
}

export async function loadDeadlineCallbackQueues(
  configPath?: string,
): Promise<Readonly<Record<string, AsyncDeadlineCallbackQueueRunner>>> {
  const config = await loadProviderConfigModule(configPath);
  return normalizeDeadlineCallbackQueues(config.deadlineCallbackQueues);
}
