import { createHash } from 'node:crypto';
import type { AssetScheduleDefinition } from '../assets.js';
import type { TimetableDefinition } from '../timetable/types.js';
import type { PartitionMapperDefinition } from './base.js';

export function getPartitionedAssetFingerprint(
  timetable: TimetableDefinition | null,
  schedule: AssetScheduleDefinition | null,
): string | null {
  if (timetable?.type !== 'partitioned_asset' || schedule === null) return null;
  const entries = new Map<string, PartitionMapperDefinition>();
  const visit = (item: AssetScheduleDefinition): void => {
    if (item.type === 'asset' || item.type === 'asset_alias') {
      const name = item.type === 'asset' ? item.asset.uri : item.alias.name;
      const key = (item.type === 'asset' ? 'asset:' : 'alias:') + name;
      const mapper = Object.hasOwn(timetable.partitionMapperConfig, name)
        ? timetable.partitionMapperConfig[name]!
        : timetable.defaultPartitionMapper;
      entries.set(key, mapper);
      return;
    }
    for (const operand of item.operands) visit(operand);
  };
  visit(schedule);
  const sorted = [...entries].sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  return createHash('sha256').update(JSON.stringify(canonicalize(sorted))).digest('hex');
}

function canonicalize(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalize);
  if (value !== null && typeof value === 'object') {
    const record = value as Record<string, unknown>;
    return Object.fromEntries(Object.keys(record).sort().map((key) => [key, canonicalize(record[key])]));
  }
  return value;
}
