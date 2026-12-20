import type { DAGDefinition } from './dag.js';
import { defaultTeamPoolName, isDefaultTaskPool } from './team-ownership.js';

export const DAG_WARNING_TYPES = Object.freeze([
  'asset conflict',
  'asset partition pending',
  'duplicate dag id',
  'non-existent pool',
  'pool ownership',
  'runtime varying value',
  'task group cycle',
] as const);

export const DAG_SOURCE_WARNING_TYPES = Object.freeze([
  'duplicate dag id',
  'runtime varying value',
] as const);

export type DagWarningType = typeof DAG_WARNING_TYPES[number] | (string & {});

export interface DagWarningInput {
  readonly dagId: string;
  readonly warningType: DagWarningType;
  readonly message: string;
}

export function isDagWarningType(value: string): value is DagWarningType {
  return DAG_WARNING_TYPES.includes(value as typeof DAG_WARNING_TYPES[number]) ||
    (value.length <= 50 && /^[a-z][a-z0-9_]*:[a-z0-9_.-]+$/u.test(value));
}

export function getDagDefinitionWarnings(
  definitions: readonly DAGDefinition[],
  knownPools: ReadonlySet<string>,
  ownership?: {
    readonly dagTeams: ReadonlyMap<string, string | null>;
    readonly poolTeams: ReadonlyMap<string, string | null>;
  },
): readonly DagWarningInput[] {
  const warnings: DagWarningInput[] = [];
  for (const definition of definitions) {
    const teamName = ownership?.dagTeams.get(definition.dagId) ?? null;
    const pools = new Set(definition.tasks.map((task) =>
      teamName !== null && isDefaultTaskPool(task) ? defaultTeamPoolName(teamName) : task.pool));
    const missingPools = [...pools]
      .filter((pool) => !knownPools.has(pool))
      .sort(compareStrings);
    if (missingPools.length > 0) {
      warnings.push({
        dagId: definition.dagId,
        warningType: 'non-existent pool',
        message: `DAG '${definition.dagId}' references non-existent pools: ${formatPythonStringList(missingPools)}`,
      });
    }
    const otherTeamPools = [...pools].filter((pool) => {
      const owner = ownership?.poolTeams.get(pool);
      return owner != null && owner !== teamName;
    }).sort(compareStrings);
    if (otherTeamPools.length > 0) {
      warnings.push({
        dagId: definition.dagId,
        warningType: 'pool ownership',
        message: `DAG '${definition.dagId}' references pools owned by another team: ${formatPythonStringList(otherTeamPools)}`,
      });
    }
    const cycleMessage = getTaskGroupCycleMessage(definition);
    if (cycleMessage !== null) {
      warnings.push({
        dagId: definition.dagId,
        warningType: 'task group cycle',
        message: cycleMessage,
      });
    }
  }
  warnings.push(...getAssetConflictWarnings(definitions));
  return Object.freeze(warnings.map((warning) => Object.freeze(warning)));
}

function getAssetConflictWarnings(definitions: readonly DAGDefinition[]): readonly DagWarningInput[] {
  const byName = new Map<string, Map<string, Set<string>>>();
  const byUri = new Map<string, Map<string, Set<string>>>();
  for (const definition of definitions) {
    for (const asset of definition.assets ?? []) {
      const name = asset.name ?? asset.uri;
      const uris = byName.get(name) ?? new Map<string, Set<string>>();
      const owners = uris.get(asset.uri) ?? new Set<string>();
      owners.add(definition.dagId);
      uris.set(asset.uri, owners);
      byName.set(name, uris);

      const names = byUri.get(asset.uri) ?? new Map<string, Set<string>>();
      const uriOwners = names.get(name) ?? new Set<string>();
      uriOwners.add(definition.dagId);
      names.set(name, uriOwners);
      byUri.set(asset.uri, names);
    }
  }

  const messagesByDag = new Map<string, Set<string>>();
  for (const [name, uris] of byName) {
    if (uris.size < 2) {
      continue;
    }
    const uriList = [...uris.keys()].sort(compareStrings);
    const message = `Asset name '${name}' is associated with multiple URIs: ${uriList.join(', ')}.`;
    for (const dagId of [...uris.values()].flatMap((owners) => [...owners])) {
      const messages = messagesByDag.get(dagId) ?? new Set<string>();
      messages.add(message);
      messagesByDag.set(dagId, messages);
    }
  }
  for (const [uri, names] of byUri) {
    if (names.size < 2) {
      continue;
    }
    const nameList = [...names.keys()].sort(compareStrings);
    const message = `Asset URI '${uri}' is associated with multiple names: ${nameList.join(', ')}.`;
    for (const dagId of [...names.values()].flatMap((owners) => [...owners])) {
      const messages = messagesByDag.get(dagId) ?? new Set<string>();
      messages.add(message);
      messagesByDag.set(dagId, messages);
    }
  }
  return [...messagesByDag]
    .sort(([left], [right]) => compareStrings(left, right))
    .map(([dagId, messages]) => ({
      dagId,
      warningType: 'asset conflict',
      message: [...messages].sort(compareStrings).join('\n'),
    }));
}

function getTaskGroupCycleMessage(definition: DAGDefinition): string | null {
  const groups = new Map((definition.taskGroups ?? []).map((group) => [group.groupId, group] as const));
  if (groups.size < 2) {
    return null;
  }
  const taskById = new Map(definition.tasks.map((task) => [task.taskId, task] as const));
  const edges = new Map<string, Set<string>>([...groups.keys()].map((groupId) => [groupId, new Set()]));
  const ancestors = (groupId: string | null): string[] => {
    const result: string[] = [];
    for (let currentId = groupId; currentId !== null;) {
      const group = groups.get(currentId);
      if (group === undefined || result.includes(currentId)) {
        break;
      }
      result.push(currentId);
      currentId = group.parentGroupId;
    }
    return result;
  };
  for (const task of definition.tasks) {
    for (const upstreamTaskId of task.upstreamTaskIds) {
      const upstream = taskById.get(upstreamTaskId);
      if (upstream === undefined || upstream.groupPath === null || task.groupPath === null) {
        continue;
      }
      const upstreamAncestors = ancestors(upstream.groupPath);
      const taskAncestors = ancestors(task.groupPath);
      const taskAncestorSet = new Set(taskAncestors);
      const upstreamAncestorSet = new Set(upstreamAncestors);
      const sourceGroup = upstreamAncestors.find((groupId) => !taskAncestorSet.has(groupId));
      const targetGroup = taskAncestors.find((groupId) => !upstreamAncestorSet.has(groupId));
      if (sourceGroup !== undefined && targetGroup !== undefined && sourceGroup !== targetGroup) {
        edges.get(sourceGroup)?.add(targetGroup);
      }
    }
  }

  const state = new Map<string, 'visiting' | 'visited'>();
  const stack: string[] = [];
  const cycles = new Map<string, readonly string[]>();
  const visit = (groupId: string): void => {
    state.set(groupId, 'visiting');
    stack.push(groupId);
    for (const downstream of edges.get(groupId) ?? []) {
      if (state.get(downstream) === 'visiting') {
        const start = stack.indexOf(downstream);
        const members = stack.slice(start);
        const key = [...members].sort(compareStrings).join('\u0000');
        cycles.set(key, Object.freeze([...members]));
      } else if (state.get(downstream) !== 'visited') {
        visit(downstream);
      }
    }
    stack.pop();
    state.set(groupId, 'visited');
  };
  for (const groupId of groups.keys()) {
    if (state.get(groupId) === undefined) {
      visit(groupId);
    }
  }
  if (cycles.size === 0) {
    return null;
  }
  const cycleList = [...cycles.values()]
    .map((members) => [...members].sort(compareStrings))
    .sort((left, right) => compareStrings(left.join('\u0000'), right.join('\u0000')));
  const displayCycles = cycleList.slice(0, 10).map((members) => members.slice(0, 5).join(' → '));
  const omittedCycles = Math.max(0, cycleList.length - displayCycles.length);
  return `TaskGroup dependency cycles detected: ${displayCycles.join('; ')}${
    omittedCycles > 0 ? `; ${omittedCycles} additional cycle${omittedCycles === 1 ? '' : 's'} omitted` : ''
  }.`;
}

function formatPythonStringList(values: readonly string[]): string {
  return `[${values.map((value) => `'${value.replaceAll('\\', '\\\\').replaceAll("'", "\\'")}'`).join(', ')}]`;
}

function compareStrings(left: string, right: string): number {
  return left.localeCompare(right);
}
