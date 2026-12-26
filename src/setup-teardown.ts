export interface SetupTeardownTaskNode {
  readonly taskId: string;
  readonly setup: boolean;
  readonly teardown: boolean;
  readonly upstreamTaskIds: readonly string[];
  readonly teardownSetupTaskIds?: readonly string[];
}

function indexTasks(tasks: readonly SetupTeardownTaskNode[]) {
  const byId = new Map(tasks.map((task) => [task.taskId, task]));
  const downstream = new Map(tasks.map((task) => [task.taskId, [] as string[]]));
  for (const task of tasks) {
    for (const upstream of task.upstreamTaskIds) downstream.get(upstream)?.push(task.taskId);
  }
  return {
    byId,
    parents: (id: string) => byId.get(id)?.upstreamTaskIds ?? [],
    children: (id: string) => downstream.get(id) ?? [],
  };
}

type TaskGraph = ReturnType<typeof indexTasks>;

function pairedSetups(task: SetupTeardownTaskNode, graph: TaskGraph): string[] {
  return [...new Set([
    ...(task.teardownSetupTaskIds ?? []),
    ...task.upstreamTaskIds.filter((id) => graph.byId.get(id)?.setup === true),
  ])];
}

function reachable(
  starts: readonly string[],
  neighbors: (id: string) => readonly string[],
  allowed?: ReadonlySet<string>,
): Set<string> {
  const visited = new Set<string>();
  const pending: string[] = [];
  const enqueue = (id: string): void => {
    for (const next of neighbors(id)) {
      if (visited.has(next) || (allowed !== undefined && !allowed.has(next))) continue;
      visited.add(next);
      pending.push(next);
    }
  };
  for (const id of starts) enqueue(id);
  while (pending.length > 0) enqueue(pending.pop()!);
  return visited;
}

// With one setup no task before it can be in scope. With several, a
// setup can itself lie on the path from another setup to the teardown.
function scopeAncestors(graph: TaskGraph, ends: readonly string[], setups: readonly string[]): Set<string> {
  const stopAt = setups.length === 1 ? setups[0] : undefined;
  return reachable(ends, (id) => id === stopAt ? [] : graph.parents(id));
}

export function getTeardownScopeTaskIdsByTaskId(
  tasks: readonly SetupTeardownTaskNode[],
  taskId?: string,
): ReadonlyMap<string, readonly string[]> {
  const result = new Map<string, readonly string[]>();
  const teardowns = tasks.filter((task) => task.teardown && (taskId === undefined || task.taskId === taskId));
  if (teardowns.length === 0) return result;

  const graph = indexTasks(tasks);
  for (const task of teardowns) {
    const setups = pairedSetups(task, graph);
    const inScope = setups.length === 0 ? new Set<string>()
      : reachable(setups, graph.children, scopeAncestors(graph, [task.taskId], setups));
    // Direct dependencies are checked separately, but paths through them still count.
    for (const id of task.upstreamTaskIds) inScope.delete(id);
    result.set(task.taskId, Object.freeze([...inScope].sort()));
  }
  return result;
}

export function getSetupTaskIdsByTaskId(
  tasks: readonly SetupTeardownTaskNode[],
): ReadonlyMap<string, readonly string[]> {
  const graph = indexTasks(tasks);
  const teardownIds = new Map<string, string[]>();
  const scopes = new Map<string, string[]>();
  for (const task of tasks) {
    const setups = task.teardown ? pairedSetups(task, graph) : [];
    scopes.set(task.taskId, setups);
    for (const id of setups) {
      const paired = teardownIds.get(id) ?? [];
      paired.push(task.taskId);
      teardownIds.set(id, paired);
    }
  }

  // Walk from each setup, keeping only paths to one of its teardowns. An
  // unpaired setup applies to all descendants. Never cache all pairs of tasks.
  for (const setup of tasks) {
    if (!setup.setup) continue;
    const ends = teardownIds.get(setup.taskId);
    const ancestors = ends === undefined ? undefined : scopeAncestors(graph, ends, [setup.taskId]);
    for (const id of reachable([setup.taskId], graph.children, ancestors)) {
      if (!graph.byId.get(id)?.teardown) scopes.get(id)!.push(setup.taskId);
    }
  }

  const result = new Map<string, readonly string[]>();
  for (const task of tasks) {
    const ids = scopes.get(task.taskId)!;
    result.set(task.taskId, Object.freeze(task.teardown ? ids : ids.sort()));
  }
  return result;
}
