import type { Task } from './task.js';
import type { LabeledDependency } from './edge-labels.js';

export const TASK_DEPENDENCY_REFERENCE: unique symbol = Symbol('TaskDependencyReference');
export const TASK_GROUP_DEPENDENCY_REFERENCE: unique symbol = Symbol('TaskGroupDependencyReference');

export interface TaskDependencyReference {
  readonly [TASK_DEPENDENCY_REFERENCE]: true;
}

export interface TaskGroupDependency {
  readonly [TASK_GROUP_DEPENDENCY_REFERENCE]?: TaskGroupDependency;
  readonly groupId: string;
  readonly tasks: readonly Task<unknown>[];
  readonly rootTasks: readonly Task<unknown>[];
  readonly leafTasks: readonly Task<unknown>[];
  assertAvailableForDag(): void;
  dependsOn(...dependencies: readonly TaskDependencyInput[]): this;
}

export type TaskDependency = Task<unknown> | TaskGroupDependency;
export type TaskDependencyInput = TaskDependency | LabeledDependency;

export function unwrapTaskGroupDependency(value: TaskDependency): TaskDependency {
  if (!isTaskGroupDependency(value)) {
    return value;
  }
  const reference = value[TASK_GROUP_DEPENDENCY_REFERENCE];
  return reference === undefined ? value : unwrapTaskGroupDependency(reference);
}

export function isTaskDependencyReference(value: unknown): value is TaskDependencyReference {
  return (
    typeof value === 'object' &&
    value !== null &&
    TASK_DEPENDENCY_REFERENCE in value &&
    value[TASK_DEPENDENCY_REFERENCE] === true
  );
}

export function isTaskGroupDependency(value: unknown): value is TaskGroupDependency {
  return (
    typeof value === 'object' &&
    value !== null &&
    'groupId' in value &&
    typeof value.groupId === 'string' &&
    'tasks' in value &&
    Array.isArray(value.tasks) &&
    'rootTasks' in value &&
    Array.isArray(value.rootTasks) &&
    'leafTasks' in value &&
    Array.isArray(value.leafTasks)
  );
}

export function isTaskDependencyNode(value: unknown): value is TaskDependency {
  return isTaskDependencyReference(value) || isTaskGroupDependency(value);
}
