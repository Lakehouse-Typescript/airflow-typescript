export interface SetupTeardownTaskNode {
  readonly taskId: string;
  readonly setup: boolean;
  readonly teardown: boolean;
  readonly upstreamTaskIds: readonly string[];
  readonly teardownSetupTaskIds?: readonly string[];
}

export function getTeardownScopeTaskIdsByTaskId(
  tasks: readonly SetupTeardownTaskNode[],
  taskId?: string,
): ReadonlyMap<string, readonly string[]> {
  const byId = new Map(tasks.map((task) => [task.taskId, task]));
  const downstream = new Map(tasks.map((task) => [task.taskId, [] as string[]]));
  for (const task of tasks) {
    for (const upstream of task.upstreamTaskIds) downstream.get(upstream)?.push(task.taskId);
  }
  const reachable = (start: string, neighbors: (id: string) => readonly string[]): Set<string> => {
    const visited = new Set<string>();
    const pending = [...neighbors(start)];
    while (pending.length > 0) {
      const id = pending.pop()!;
      if (visited.has(id)) continue;
      visited.add(id);
      pending.push(...neighbors(id));
    }
    return visited;
  };
  const ancestors = (id: string) => byId.get(id)?.upstreamTaskIds ?? [];
  const children = (id: string) => downstream.get(id) ?? [];
  const result = new Map<string, readonly string[]>();
  for (const task of tasks) {
    if (!task.teardown || (taskId !== undefined && task.taskId !== taskId)) continue;
    const setups = [...new Set([
      ...(task.teardownSetupTaskIds ?? []),
      ...task.upstreamTaskIds.filter((id) => byId.get(id)?.setup === true),
    ])];
    const indirect = reachable(task.taskId, ancestors);
    for (const id of task.upstreamTaskIds) indirect.delete(id);
    const inScope = new Set<string>();
    for (const setup of setups) {
      for (const id of reachable(setup, children)) if (indirect.has(id)) inScope.add(id);
    }
    result.set(task.taskId, Object.freeze([...inScope].sort()));
  }
  return result;
}

export function getSetupTaskIdsByTaskId(
  tasks: readonly SetupTeardownTaskNode[],
): ReadonlyMap<string, readonly string[]> {
  const taskById = new Map(tasks.map((task) => [task.taskId, task] as const));
  const downstreamById = new Map(tasks.map((task) => [task.taskId, [] as string[]] as const));
  for (const task of tasks) {
    for (const upstreamTaskId of task.upstreamTaskIds) {
      downstreamById.get(upstreamTaskId)?.push(task.taskId);
    }
  }

  const teardownIdsBySetupId = new Map<string, Set<string>>();
  for (const task of tasks) {
    if (!task.teardown) {
      continue;
    }
    const setupTaskIds = new Set([
      ...(task.teardownSetupTaskIds ?? []),
      ...task.upstreamTaskIds.filter((taskId) => taskById.get(taskId)?.setup === true),
    ]);
    for (const setupTaskId of setupTaskIds) {
      const teardownIds = teardownIdsBySetupId.get(setupTaskId) ?? new Set<string>();
      teardownIds.add(task.taskId);
      teardownIdsBySetupId.set(setupTaskId, teardownIds);
    }
  }

  const ancestorsByTaskId = new Map<string, ReadonlySet<string>>();
  const getAncestors = (taskId: string): ReadonlySet<string> => {
    const cached = ancestorsByTaskId.get(taskId);
    if (cached !== undefined) {
      return cached;
    }
    const ancestors = new Set<string>();
    const pending = [...(taskById.get(taskId)?.upstreamTaskIds ?? [])];
    while (pending.length > 0) {
      const current = pending.pop();
      if (current === undefined || ancestors.has(current)) {
        continue;
      }
      ancestors.add(current);
      pending.push(...(taskById.get(current)?.upstreamTaskIds ?? []));
    }
    ancestorsByTaskId.set(taskId, ancestors);
    return ancestors;
  };

  const reachability = new Map<string, ReadonlySet<string>>();
  const getDescendants = (taskId: string): ReadonlySet<string> => {
    const cached = reachability.get(taskId);
    if (cached !== undefined) {
      return cached;
    }
    const descendants = new Set<string>();
    const pending = [...(downstreamById.get(taskId) ?? [])];
    while (pending.length > 0) {
      const current = pending.pop();
      if (current === undefined || descendants.has(current)) {
        continue;
      }
      descendants.add(current);
      pending.push(...(downstreamById.get(current) ?? []));
    }
    reachability.set(taskId, descendants);
    return descendants;
  };

  const setupTaskIdsByTaskId = new Map<string, readonly string[]>();
  for (const task of tasks) {
    if (task.teardown) {
      const setupTaskIds = new Set([
        ...(task.teardownSetupTaskIds ?? []),
        ...task.upstreamTaskIds.filter((taskId) => taskById.get(taskId)?.setup === true),
      ]);
      setupTaskIdsByTaskId.set(task.taskId, Object.freeze([...setupTaskIds]));
      continue;
    }

    const setupTaskIds: string[] = [];
    for (const ancestorId of getAncestors(task.taskId)) {
      if (taskById.get(ancestorId)?.setup !== true) {
        continue;
      }
      const teardownIds = teardownIdsBySetupId.get(ancestorId);
      if (
        teardownIds === undefined || teardownIds.size === 0 ||
        [...teardownIds].some((teardownId) => getDescendants(task.taskId).has(teardownId))
      ) {
        setupTaskIds.push(ancestorId);
      }
    }
    setupTaskIds.sort();
    setupTaskIdsByTaskId.set(task.taskId, Object.freeze(setupTaskIds));
  }

  return setupTaskIdsByTaskId;
}
