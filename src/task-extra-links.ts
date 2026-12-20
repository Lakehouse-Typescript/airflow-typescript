import type { TaskInstance, DagRun } from './types.js';

export interface TaskExtraLinkContext {
  readonly dagRun: DagRun;
  readonly dagRunConf: Readonly<Record<string, unknown>>;
  readonly taskInstance: TaskInstance;
}

export interface TaskExtraLinkProvider {
  readonly name: string;
  readonly getLink: (context: TaskExtraLinkContext) => string | null | Promise<string | null>;
}

export function normalizeTaskExtraLinkNames(value: readonly string[]): readonly string[] {
  if (!Array.isArray(value)) {
    throw new TypeError('Task extraLinks must be an array of names.');
  }
  const names = new Set<string>();
  for (const name of value) {
    if (typeof name !== 'string' || name.trim().length === 0 || name.length > 250) {
      throw new TypeError('Task extra link names must contain 1 through 250 characters.');
    }
    if (names.has(name)) {
      throw new TypeError(`Task extra link "${name}" is listed more than once.`);
    }
    names.add(name);
  }
  return Object.freeze([...names]);
}

export function createTaskExtraLinkProviderMap(
  providers: readonly TaskExtraLinkProvider[] = [],
): ReadonlyMap<string, TaskExtraLinkProvider> {
  if (!Array.isArray(providers)) {
    throw new TypeError('Task extra link providers must be an array.');
  }
  const providerMap = new Map<string, TaskExtraLinkProvider>();
  for (const provider of providers) {
    if (provider === null || typeof provider !== 'object') {
      throw new TypeError('Task extra link providers must be objects.');
    }
    if (typeof provider.name !== 'string' || provider.name.trim().length === 0 || provider.name.length > 250) {
      throw new TypeError('Task extra link provider names must contain 1 through 250 characters.');
    }
    if (typeof provider.getLink !== 'function') {
      throw new TypeError(`Task extra link provider "${provider.name}" must provide getLink().`);
    }
    if (providerMap.has(provider.name)) {
      throw new TypeError(`Task extra link provider "${provider.name}" is registered more than once.`);
    }
    providerMap.set(provider.name, provider);
  }
  return providerMap;
}
