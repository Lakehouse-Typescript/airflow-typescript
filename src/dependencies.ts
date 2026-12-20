import { Task, TaskOutput } from './task.js';
import { isTaskGroupDependency } from './task-group-types.js';
import type { TaskGroupDependency } from './task-group-types.js';

export type DependencyNode = Task<unknown> | TaskOutput<unknown> | TaskGroupDependency;
export type DependencyElement = DependencyNode | readonly DependencyNode[];

type NormalizedDependency = Task<unknown> | TaskGroupDependency;

export function chain(...elements: readonly DependencyElement[]): void {
  for (let index = 1; index < elements.length; index += 1) {
    const previousElement = elements[index - 1];
    const currentElement = elements[index];
    if (previousElement === undefined || currentElement === undefined) {
      continue;
    }
    const previous = normalizeDependencyElement(previousElement);
    const current = normalizeDependencyElement(currentElement);
    if (Array.isArray(previousElement) && Array.isArray(currentElement)) {
      if (previous.length !== current.length) {
        throw new RangeError(
          `chain cannot connect arrays of different lengths (${previous.length} and ${current.length}).`,
        );
      }
      for (let itemIndex = 0; itemIndex < previous.length; itemIndex += 1) {
        const upstream = previous[itemIndex];
        const downstream = current[itemIndex];
        if (upstream !== undefined && downstream !== undefined) {
          setDependency(upstream, downstream);
        }
      }
      continue;
    }
    for (const upstream of previous) {
      for (const downstream of current) {
        setDependency(upstream, downstream);
      }
    }
  }
}

export function chainLinear(...elements: readonly DependencyElement[]): void {
  if (elements.length === 0) {
    throw new RangeError('chainLinear requires at least one dependency element.');
  }
  let previous: readonly NormalizedDependency[] | undefined;
  let dependencyCount = 0;
  for (const element of elements) {
    const current = normalizeDependencyElement(element);
    if (previous !== undefined) {
      for (const upstream of previous) {
        for (const downstream of current) {
          setDependency(upstream, downstream);
          dependencyCount += 1;
        }
      }
    }
    previous = current;
  }
  if (dependencyCount === 0) {
    throw new RangeError('chainLinear requires at least two dependency nodes across connected layers.');
  }
}

export function crossDownstream(
  fromTasks: readonly DependencyNode[],
  toTasks: DependencyNode | readonly DependencyNode[],
): void {
  if (!Array.isArray(fromTasks)) {
    throw new TypeError('crossDownstream fromTasks must be an array.');
  }
  const upstream = normalizeDependencyElement(fromTasks);
  const downstream = normalizeDependencyElement(toTasks);
  for (const upstreamNode of upstream) {
    for (const downstreamNode of downstream) {
      setDependency(upstreamNode, downstreamNode);
    }
  }
}

function normalizeDependencyElement(element: DependencyElement): readonly NormalizedDependency[] {
  const values: readonly unknown[] = Array.isArray(element) ? element : [element];
  return values.map(normalizeDependencyNode);
}

function normalizeDependencyNode(value: unknown): NormalizedDependency {
  const dependency = value instanceof TaskOutput ? value.task : value;
  if (dependency instanceof Task || isTaskGroupDependency(dependency)) {
    return dependency;
  }
  throw new TypeError('DAG dependencies must be Task, TaskOutput, or TaskGroup instances.');
}

function setDependency(upstream: NormalizedDependency, downstream: NormalizedDependency): void {
  if (isTaskGroupDependency(downstream)) {
    const includedTasks = new Set(downstream.tasks);
    const upstreamTasks = isTaskGroupDependency(upstream) ? upstream.leafTasks : [upstream];
    if (upstreamTasks.some((task) => includedTasks.has(task))) {
      throw new Error(`TaskGroup "${downstream.groupId}" cannot depend on one of its own tasks.`);
    }
    for (const root of downstream.rootTasks) {
      root.dependsOn(upstream);
    }
    return;
  }
  downstream.dependsOn(upstream);
}
