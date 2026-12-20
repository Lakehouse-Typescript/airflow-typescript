import type { DAGDefinition, TaskDefinition } from './dag.js';
import type { TaskGroupDefinition } from './task-group.js';
import type { AssetScheduleDefinition } from './assets.js';

export function renderDagDot(dag: DAGDefinition): string {
  const quote = (value: string): string => JSON.stringify(value);
  const taskNode = (taskId: string): string => quote('task:' + taskId);
  const tasks = new Map(dag.tasks.map((task) => [task.taskId, task]));
  const groups = new Map(dag.taskGroups.map((group) => [group.groupId, group]));
  const emittedTasks = new Set<string>();
  const emittedGroups = new Set<string>();
  const lines = ['digraph ' + quote(dag.dagId) + ' {', '  rankdir=LR;', '  node [shape=box, style=rounded];'];

  const emitTask = (task: TaskDefinition, indent: string): void => {
    if (emittedTasks.has(task.taskId)) return;
    emittedTasks.add(task.taskId);
    lines.push(indent + taskNode(task.taskId) + ' [label=' + quote(task.taskDisplayName ?? task.taskId) +
      ', tooltip=' + quote(task.taskId) + '];');
  };
  const emitGroup = (group: TaskGroupDefinition, indent: string): void => {
    if (emittedGroups.has(group.groupId)) return;
    emittedGroups.add(group.groupId);
    lines.push(indent + 'subgraph ' + quote('cluster:' + group.groupId) + ' {');
    lines.push(indent + '  label=' + quote(group.displayName) + ';');
    if (group.tooltip) lines.push(indent + '  tooltip=' + quote(group.tooltip) + ';');
    if (group.uiColor) lines.push(indent + '  color=' + quote(group.uiColor) + ';');
    for (const id of group.taskIds) {
      const task = tasks.get(id);
      if (task !== undefined) emitTask(task, indent + '  ');
    }
    for (const id of group.childGroupIds) {
      const child = groups.get(id);
      if (child !== undefined) emitGroup(child, indent + '  ');
    }
    lines.push(indent + '}');
  };

  for (const group of dag.taskGroups) if (group.parentGroupId === null) emitGroup(group, '  ');
  for (const group of dag.taskGroups) if (!emittedGroups.has(group.groupId)) emitGroup(group, '  ');
  for (const task of dag.tasks) emitTask(task, '  ');
  for (const task of dag.tasks) {
    for (const upstream of task.upstreamTaskIds) {
      if (!tasks.has(upstream)) continue;
      const label = dag.edgeInfo?.[upstream]?.[task.taskId]?.label;
      lines.push('  ' + taskNode(upstream) + ' -> ' + taskNode(task.taskId) +
        (label == null ? '' : ' [label=' + quote(label) + ']') + ';');
    }
  }
  lines.push('}');
  return lines.join('\n') + '\n';
}

export function renderDagDependenciesDot(dags: readonly DAGDefinition[]): { readonly dot: string; readonly unresolved: number } {
  const quote = (value: string): string => JSON.stringify(value);
  const producers = new Map<string, Set<string>>();
  const edges = new Map<string, { readonly source: string; readonly target: string; readonly label: string }>();
  const known = new Set(dags.map((dag) => dag.dagId));
  const nodes = new Set(known);
  let unresolved = 0;
  const addEdge = (source: string, target: string, label: string): void => {
    if (source === target) return;
    nodes.add(source);
    nodes.add(target);
    edges.set(JSON.stringify([source, target, label]), { source, target, label });
  };
  const assetKey = (asset: { readonly type: 'asset'; readonly asset: { readonly uri: string } } |
    { readonly type: 'asset_alias'; readonly alias: { readonly name: string } }): string =>
    asset.type === 'asset' ? 'asset:' + asset.asset.uri : 'alias:' + asset.alias.name;
  const scheduleKeys = (schedule: AssetScheduleDefinition): string[] => {
    if (schedule.type === 'asset' || schedule.type === 'asset_alias') return [assetKey(schedule)];
    return schedule.operands.flatMap(scheduleKeys);
  };
  for (const dag of dags) {
    for (const task of dag.tasks) for (const outlet of task.outlets) {
      const key = assetKey(outlet);
      const owners = producers.get(key) ?? new Set<string>();
      owners.add(dag.dagId);
      producers.set(key, owners);
    }
  }
  for (const dag of dags) {
    if (dag.assetScheduleDefinition != null) {
      for (const key of scheduleKeys(dag.assetScheduleDefinition)) {
        for (const source of producers.get(key) ?? []) addEdge(source, dag.dagId, key.slice(key.indexOf(':') + 1));
      }
    }
    for (const task of dag.tasks) {
      const isTrigger = task.operatorName === 'TriggerDagRunOperator';
      const isSensor = task.operatorName === 'ExternalTaskSensor';
      const isMarker = task.operatorName === 'ExternalTaskMarker';
      if (!isTrigger && !isSensor && !isMarker) continue;
      const target = task.partialArguments[isTrigger ? 'triggerDagId' : 'externalDagId'];
      if (typeof target !== 'string' || target.length === 0 || /\{[{%#]/u.test(target)) { unresolved++; continue; }
      if (isSensor) addEdge(target, dag.dagId, 'external task');
      else addEdge(dag.dagId, target, isTrigger ? 'trigger' : 'external marker');
    }
  }
  const lines = ['digraph "dag_dependencies" {', '  rankdir=LR;', '  node [shape=box, style=rounded];'];
  for (const node of [...nodes].sort()) {
    lines.push('  ' + quote(node) + (known.has(node) ? '' : ' [style=dashed]') + ';');
  }
  for (const [, edge] of [...edges].sort(([left], [right]) => left.localeCompare(right))) {
    lines.push('  ' + quote(edge.source) + ' -> ' + quote(edge.target) + ' [label=' + quote(edge.label) + '];');
  }
  lines.push('}');
  return { dot: lines.join('\n') + '\n', unresolved };
}
