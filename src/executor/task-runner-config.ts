import { loadProviderConfigModule } from '../provider-config-module.js';
import type { TaskRunner } from './task-runner.js';

export async function loadTaskRunners(configPath?: string): Promise<Readonly<Record<string, TaskRunner>>> {
  const config = await loadProviderConfigModule(configPath);
  const runners = config.taskRunners;
  if (runners === undefined) return Object.freeze({});
  if (runners === null || typeof runners !== 'object' || Array.isArray(runners)) {
    throw new TypeError('Provider configuration taskRunners must be an object.');
  }
  for (const [name, runner] of Object.entries(runners)) {
    if (name.trim().length === 0 || name.length > 250 || runner === null || typeof runner !== 'object' ||
        typeof (runner as Partial<TaskRunner>).run !== 'function') {
      throw new TypeError('Each configured task runner requires a name and a run method.');
    }
  }
  return Object.freeze({ ...runners }) as Readonly<Record<string, TaskRunner>>;
}
