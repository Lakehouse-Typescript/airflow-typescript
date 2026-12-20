import type { AssetAccessControlDefinition, AssetDefinition, AssetReferenceDefinition, AssetScheduleDefinition } from '../assets.js';
import type { DAGDefinition } from '../dag.js';

export type AssetDagReferenceKind = 'schedule' | 'outlet' | 'inlet';

export interface AssetDagReference {
  readonly assetUri: string;
  readonly kind: AssetDagReferenceKind;
  readonly taskId: string;
  readonly accessControl?: AssetAccessControlDefinition;
}

export function collectAssetDagReferences(definition: DAGDefinition): readonly AssetDagReference[] {
  const references = new Map<string, AssetDagReference>();
  const add = (assetUri: string, kind: AssetDagReferenceKind, taskId = '', accessControl?: AssetAccessControlDefinition): void => {
    const key = JSON.stringify([assetUri, kind, taskId]);
    const previous = references.get(key);
    const policy = (value?: AssetAccessControlDefinition) => JSON.stringify([value?.producerTeams ?? [], value?.allowGlobal ?? true]);
    if (previous !== undefined && policy(previous.accessControl) !== policy(accessControl)) {
      throw new TypeError(`Conflicting access controls for asset schedule "${assetUri}".`);
    }
    references.set(key, { assetUri, kind, taskId, ...(accessControl === undefined ? {} : { accessControl }) });
  };
  const assetFor = (reference: AssetReferenceDefinition | AssetDefinition): AssetDefinition | null =>
    'type' in reference ? reference.type === 'asset' ? reference.asset : null : reference;
  const visitSchedule = (schedule: AssetScheduleDefinition | null): void => {
    if (schedule === null) return;
    if (schedule.type === 'asset') {
      add(schedule.asset.uri, 'schedule', '', schedule.asset.accessControl);
    } else if (schedule.type !== 'asset_alias') {
      for (const operand of schedule.operands) visitSchedule(operand);
    }
  };
  visitSchedule(definition.assetScheduleDefinition ?? null);
  for (const task of definition.tasks ?? []) {
    for (const [kind, values] of [['inlet', task.inlets], ['outlet', task.outlets]] as const) {
      for (const reference of values ?? []) {
        const asset = assetFor(reference);
        if (asset !== null) add(asset.uri, kind, task.taskId);
      }
    }
  }
  return Object.freeze([...references.values()]);
}

export function assetDagReferenceKey(reference: AssetDagReference): string {
  return JSON.stringify([reference.assetUri, reference.kind, reference.taskId]);
}
