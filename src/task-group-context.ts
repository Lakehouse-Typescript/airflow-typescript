import type { Task } from './task.js';
import type { TaskOptions } from './task.js';
import type { TaskGroup } from './task-group.js';

export interface TaskGroupScope {
  readonly groupPath: string;
  readonly taskIdPrefix: string | null;
  readonly prefixGroupId: boolean;
  readonly taskDefaults: TaskOptions;
  registerTask(task: Task<unknown>): void;
  replaceTask(previous: Task<unknown>, next: Task<unknown>): void;
  registerGroup(group: TaskGroup<unknown>): void;
}

let activeTaskGroupScope: TaskGroupScope | null = null;

export function getTaskGroupScope(): TaskGroupScope | null {
  return activeTaskGroupScope;
}

export function withTaskGroupScope<T>(scope: TaskGroupScope, build: () => T): T {
  const previousScope = activeTaskGroupScope;
  activeTaskGroupScope = scope;
  try {
    const value = build();
    if (
      (typeof value === 'object' || typeof value === 'function') &&
      value !== null &&
      'then' in value &&
      typeof value.then === 'function'
    ) {
      throw new TypeError('TaskGroup builders must be synchronous.');
    }
    return value;
  } finally {
    activeTaskGroupScope = previousScope;
  }
}
