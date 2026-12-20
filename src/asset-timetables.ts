import { assetScheduleHasConjunction, getAssetScheduleReferences, normalizeAssetSchedule } from './assets.js';
import type { AssetExpression, AssetReference, AssetSchedule, AssetScheduleReference } from './assets.js';
import { getAirflowConfigBoolean } from './config.js';
import { IdentityMapper } from './partition-mappers/base.js';
import type { PartitionMapper } from './partition-mappers/base.js';
import type { AssetTimeScheduleMode, DagRunInfo, TimeRestriction, Timetable } from './timetable/types.js';

export interface AssetTimeScheduleOptions {
  readonly timetable: Timetable;
  readonly assets: AssetSchedule;
}

export class AssetTimeSchedule {
  readonly mode: AssetTimeScheduleMode;
  readonly timetable: Timetable;
  readonly assets: AssetReference | AssetExpression;

  constructor(mode: AssetTimeScheduleMode, options: AssetTimeScheduleOptions) {
    if (mode !== 'or' && mode !== 'and') {
      throw new TypeError(`Unsupported asset/time schedule mode: ${String(mode)}.`);
    }
    if (
      typeof options !== 'object' ||
      options === null ||
      typeof options.timetable !== 'object' ||
      options.timetable === null ||
      typeof options.timetable.nextRunInfo !== 'function'
    ) {
      throw new TypeError('Asset/time schedules require a timetable.');
    }
    this.mode = mode;
    this.timetable = options.timetable;
    this.assets = normalizeAssetSchedule(options.assets);
    Object.freeze(this);
  }
}

export class AssetOrTimeSchedule extends AssetTimeSchedule {
  constructor(options: AssetTimeScheduleOptions) {
    super('or', options);
  }
}

export class AssetAndTimeSchedule extends AssetTimeSchedule {
  constructor(options: AssetTimeScheduleOptions) {
    super('and', options);
  }
}

export interface PartitionedAssetTimetableOptions {
  readonly assets: AssetSchedule;
  readonly defaultPartitionMapper?: PartitionMapper;
  readonly partitionMapperConfig?: Readonly<Record<string, PartitionMapper>>;
  readonly batchAssetEvents?: boolean;
}

export class PartitionedAssetTimetable implements Timetable {
  readonly description = 'Partitioned asset schedule';
  readonly periodic = false;
  readonly partitioned = true;
  readonly assets: AssetReference | AssetExpression;
  readonly defaultPartitionMapper: PartitionMapper;
  readonly partitionMapperConfig: Readonly<Record<string, PartitionMapper>>;
  readonly batchAssetEvents: boolean;

  constructor(options: PartitionedAssetTimetableOptions) {
    if (typeof options !== 'object' || options === null) {
      throw new TypeError('Partitioned asset schedules require an options object.');
    }
    this.assets = normalizeAssetSchedule(options.assets);
    this.defaultPartitionMapper = options.defaultPartitionMapper ?? new IdentityMapper();
    if (typeof this.defaultPartitionMapper.mapPartitionKey !== 'function') {
      throw new TypeError('defaultPartitionMapper must implement mapPartitionKey.');
    }
    const mapperConfig: Record<string, PartitionMapper> = Object.create(null) as Record<string, PartitionMapper>;
    for (const [reference, mapper] of Object.entries(options.partitionMapperConfig ?? {})) {
      if (reference.trim().length === 0) {
        throw new TypeError('Partition mapper configuration keys must not be empty.');
      }
      if (typeof mapper?.mapPartitionKey !== 'function') {
        throw new TypeError(`Partition mapper configuration for "${reference}" is invalid.`);
      }
      mapperConfig[reference] = mapper;
    }
    this.partitionMapperConfig = Object.freeze(mapperConfig);
    if (options.batchAssetEvents !== undefined && typeof options.batchAssetEvents !== 'boolean') {
      throw new TypeError('batchAssetEvents must be a boolean.');
    }
    const requiresBatching =
      assetScheduleHasConjunction(this.assets) ||
      this.defaultPartitionMapper.requiresBatching === true ||
      Object.values(this.partitionMapperConfig).some((mapper) => mapper.requiresBatching === true);
    this.batchAssetEvents = options.batchAssetEvents ?? (
      getAirflowConfigBoolean('scheduler', 'batch_asset_events') === true || requiresBatching
    );
    if (requiresBatching && !this.batchAssetEvents) {
      throw new TypeError('Partitioned asset AND schedules and rollup mappers require batchAssetEvents to be enabled.');
    }
    Object.freeze(this);
  }

  getPartitionMapper(reference: AssetScheduleReference): PartitionMapper {
    const key = reference.type === 'asset' ? reference.uri : reference.name;
    return this.partitionMapperConfig[key] ?? this.defaultPartitionMapper;
  }

  inferManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
    if (!(runAfter instanceof Date) || Number.isNaN(runAfter.getTime())) {
      throw new TypeError('Manual run time must be a valid Date.');
    }
    return Object.freeze({ start: new Date(runAfter), end: new Date(runAfter) });
  }

  resolvePartitionDate(partitionKey: string | null): Date | null {
    if (partitionKey === null) {
      return null;
    }
    const partitionDates = getAssetScheduleReferences(this.assets).map((reference) =>
      this.getPartitionMapper(reference).toPartitionDate?.(partitionKey) ?? null,
    );
    if (partitionDates.length === 0 || partitionDates.some((date) => date === null)) {
      return null;
    }
    const first = partitionDates[0]!;
    return partitionDates.every((date) => date!.getTime() === first.getTime()) ? new Date(first) : null;
  }

  nextRunInfo(_lastAutomatedRun: DagRunInfo | null, _restriction: TimeRestriction): null {
    return null;
  }
}
