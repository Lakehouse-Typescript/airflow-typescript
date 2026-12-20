import { createHash } from 'node:crypto';

export interface DagVersionDiffInput {
  readonly definition: unknown;
  readonly bundleName: string | null;
  readonly bundleVersion: string | null;
  readonly relativeFileloc: string | null;
}

type DiffOperation = 'added' | 'removed' | 'changed';
type DiffCategory =
  | 'asset'
  | 'authorization'
  | 'callback'
  | 'deadline'
  | 'dependency'
  | 'metadata'
  | 'param'
  | 'provenance'
  | 'schedule'
  | 'task'
  | 'unknown';

interface DagVersionDiffChange {
  readonly path: string;
  readonly operation: DiffOperation;
  readonly category: DiffCategory;
  readonly impact: 'authorization' | 'execution' | 'metadata' | 'provenance' | 'unknown';
  readonly occurrence_count: 1;
  readonly before_digest: string | null;
  readonly after_digest: string | null;
  readonly before_value?: unknown;
  readonly after_value?: unknown;
}

const missing = Symbol('missing');

export function buildDagVersionDiff(
  base: DagVersionDiffInput,
  target: DagVersionDiffInput,
  baseVersionNumber: number,
  targetVersionNumber: number,
  maxChanges = 500,
): Readonly<Record<string, unknown>> {
  if (!Number.isSafeInteger(maxChanges) || maxChanges < 1 || maxChanges > 5_000) {
    throw new RangeError('max_changes must be an integer from 1 through 5000.');
  }
  const baseDocument = canonicalize({
    dag: base.definition,
    provenance: {
      bundle_name: base.bundleName,
      bundle_version: base.bundleVersion,
      relative_fileloc: base.relativeFileloc,
    },
  }) as Readonly<Record<string, unknown>>;
  const targetDocument = canonicalize({
    dag: target.definition,
    provenance: {
      bundle_name: target.bundleName,
      bundle_version: target.bundleVersion,
      relative_fileloc: target.relativeFileloc,
    },
  }) as Readonly<Record<string, unknown>>;
  const allChanges: DagVersionDiffChange[] = [];
  collectChanges(baseDocument, targetDocument, [], allChanges);
  const changes = allChanges.slice(0, maxChanges);
  return Object.freeze({
    diff_schema_version: 1,
    base_version_number: baseVersionNumber,
    target_version_number: targetVersionNumber,
    serializer_versions: Object.freeze({ base: null, target: null }),
    mode: 'observed_state',
    values_status: 'available',
    truncated: allChanges.length > changes.length,
    total_changes: changes.reduce((total, change) => total + change.occurrence_count, 0),
    changes: Object.freeze(changes),
  });
}

function collectChanges(
  before: unknown | typeof missing,
  after: unknown | typeof missing,
  path: readonly string[],
  changes: DagVersionDiffChange[],
): void {
  if (before !== missing && after !== missing && canonicalJson(before) === canonicalJson(after)) {
    return;
  }
  if (path.length === 2 && path[0] === 'dag' && (path[1] === 'tasks' || path[1] === 'taskGroups') &&
      before !== missing && after !== missing) {
    const idField = path[1] === 'tasks' ? 'taskId' : 'groupId';
    const beforeItems = recordsById(before, idField);
    const afterItems = recordsById(after, idField);
    if (beforeItems !== null && afterItems !== null) {
      for (const id of [...new Set([...beforeItems.keys(), ...afterItems.keys()])].sort()) {
        const beforeItem = beforeItems.get(id);
        const afterItem = afterItems.get(id);
        const itemPath = [...path, id];
        if (beforeItem === undefined) {
          addChange(itemPath, missing, afterItem, changes);
        } else if (afterItem === undefined) {
          addChange(itemPath, beforeItem, missing, changes);
        } else {
          collectChanges(beforeItem, afterItem, itemPath, changes);
        }
      }
      return;
    }
  }
  if (isRecord(before) && isRecord(after)) {
    const keys = [...new Set([...Object.keys(before), ...Object.keys(after)])].sort();
    for (const key of keys) {
      const hasBefore = Object.hasOwn(before, key);
      const hasAfter = Object.hasOwn(after, key);
      if (!hasBefore) {
        addChange([...path, key], missing, after[key], changes);
      } else if (!hasAfter) {
        addChange([...path, key], before[key], missing, changes);
      } else {
        collectChanges(before[key], after[key], [...path, key], changes);
      }
    }
    return;
  }
  addChange(path, before, after, changes);
}

function addChange(
  path: readonly string[],
  before: unknown | typeof missing,
  after: unknown | typeof missing,
  changes: DagVersionDiffChange[],
): void {
  const category = categoryForPath(path);
  changes.push(Object.freeze({
    path: formatPath(path),
    operation: before === missing ? 'added' : after === missing ? 'removed' : 'changed',
    category,
    impact: impactForCategory(category),
    occurrence_count: 1,
    before_digest: before === missing ? null : digest(before),
    after_digest: after === missing ? null : digest(after),
    ...(before === missing ? {} : { before_value: before }),
    ...(after === missing ? {} : { after_value: after }),
  }));
}

function categoryForPath(path: readonly string[]): DiffCategory {
  if (path[0] === 'provenance') {
    return 'provenance';
  }
  if (path[0] !== 'dag') {
    return 'unknown';
  }
  const field = path[1];
  if (field === 'edgeInfo') {
    return 'dependency';
  }
  if (field === 'tasks') {
    const taskField = path[3];
    if (taskField === 'upstreamTaskIds' || taskField === 'downstreamTaskIds' || taskField === 'taskIdPrefix') {
      return 'dependency';
    }
    if (taskField === 'inlets' || taskField === 'outlets') {
      return 'asset';
    }
    if (taskField === 'params') {
      return 'param';
    }
    if (taskField === 'startDate' || taskField === 'endDate') {
      return 'schedule';
    }
    return 'task';
  }
  if (field === 'taskGroups') {
    const groupField = path[3] ?? '';
    if (path.length === 3 || ['groupId', 'parentGroupId', 'localGroupId', 'prefixGroupId', 'taskIds',
      'childGroupIds', 'mappingInputs', 'mappingInputNames'].includes(groupField)) {
      return 'dependency';
    }
    if (['tooltip', 'uiColor', 'uiFgColor', 'displayName'].includes(groupField)) {
      return 'metadata';
    }
    if (groupField === 'loop') {
      return path[4] === 'gateTaskId' || path[4] === 'terminalTaskId' ? 'dependency' : 'task';
    }
    if (groupField === 'defaultArgs') {
      if (path[4] === 'inlets' || path[4] === 'outlets') return 'asset';
      if (path[4] === 'params') return 'param';
      return 'task';
    }
  }
  if (field === 'assets' || field === 'assetScheduleDefinition' || field === 'assetTimeMode' || field === 'batchAssetEvents') {
    return 'asset';
  }
  if (field === 'deadline') {
    return 'deadline';
  }
  if (field === 'schedule' || field === 'scheduleDescription' || field === 'timetableDefinition' ||
      field === 'timetablePartitioned' || field === 'timetablePeriodic' || field === 'startDate' || field === 'endDate' || field === 'catchup' ||
      field === 'timezone' || field === 'maxActiveRuns' || field === 'maxActiveTasks') {
    return 'schedule';
  }
  if (field === 'description' || field === 'tags' || field === 'dagId') {
    return 'metadata';
  }
  return 'unknown';
}

function impactForCategory(category: DiffCategory): DagVersionDiffChange['impact'] {
  if (category === 'provenance' || category === 'metadata' || category === 'authorization') {
    return category;
  }
  if (category === 'unknown') {
    return 'unknown';
  }
  return 'execution';
}

function recordsById(value: unknown, idField: 'taskId' | 'groupId'): ReadonlyMap<string, unknown> | null {
  if (!Array.isArray(value)) {
    return null;
  }
  const records = new Map<string, unknown>();
  for (const item of value) {
    const id = isRecord(item) ? item[idField] : null;
    if (typeof id !== 'string' || records.has(id)) {
      return null;
    }
    records.set(id, item);
  }
  return records;
}

function canonicalize(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonicalize);
  }
  if (isRecord(value)) {
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, canonicalize(value[key])]));
  }
  return value;
}

function canonicalJson(value: unknown): string {
  return JSON.stringify(canonicalize(value));
}

function digest(value: unknown): string {
  return 'sha256:' + createHash('sha256').update(canonicalJson(value)).digest('hex');
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function formatPath(path: readonly string[]): string {
  return '/' + path.map((part) => part.replace(/~/g, '~0').replace(/\//g, '~1')).join('/');
}
