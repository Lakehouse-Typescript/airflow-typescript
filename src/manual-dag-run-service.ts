import { getAirflowConfigBoolean } from './config.js';
import { assertDagRunTypeAllowed } from './dag-run-types.js';
import { DagRunIdError, validateDagRunId } from './dag-run-id.js';
import { ParamValidationError, resolveParamValues } from './params.js';
import { validatePartitionKey } from './partition-mappers/base.js';
import { findReservedXComValueKeys } from './serialization-keys.js';
import { deserializeTimetable, inferTimetableDefinition } from './timetable/serialization.js';
import { generateTimetableRunId } from './timetable/run-id.js';
import type { DagDefinitionRecord, DagRunRecord, MetadataStore } from './storage/metadata-store.js';
import type { DataInterval } from './timetable/types.js';
import type { DagRun, DagRunTriggeredBy } from './types.js';
import { ManualDagRunError } from './error-definitions.js';


export interface ManualDagRunRequest {
  readonly dagId: string;
  readonly logicalDate: Date | null;
  readonly runId?: string | null;
  readonly runAfter?: Date | null;
  readonly dataIntervalStart?: Date | null;
  readonly dataIntervalEnd?: Date | null;
  readonly partitionKey?: string | null;
  readonly conf?: Readonly<Record<string, unknown>> | null;
  readonly note?: string | null;
  readonly bundleVersion?: string | null;
  readonly drainDag?: boolean;
  readonly triggeredBy: Extract<DagRunTriggeredBy, 'cli' | 'ui' | 'rest_api'>;
  readonly triggeringUserName?: string | null;
}

export { ManualDagRunError } from './error-definitions.js';

export async function createManualDagRun(
  store: MetadataStore, request: ManualDagRunRequest,
): Promise<{ readonly dag: DagDefinitionRecord; readonly record: DagRunRecord }> {
  return createTriggeredDagRun(store, request, 'manual');
}

export async function createAssetMaterializationDagRun(
  store: MetadataStore, request: ManualDagRunRequest,
): Promise<{ readonly dag: DagDefinitionRecord; readonly record: DagRunRecord }> {
  return createTriggeredDagRun(store, request, 'asset_materialization');
}

async function createTriggeredDagRun(
  store: MetadataStore, request: ManualDagRunRequest, runType: 'manual' | 'asset_materialization',
): Promise<{ readonly dag: DagDefinitionRecord; readonly record: DagRunRecord }> {
  const dag = await store.getDagDefinitionRecord(request.dagId);
  if (dag === null || dag.isStale) throw new ManualDagRunError('DAG "' + request.dagId + '" was not found.', 404);
  if (runType === 'manual' && dag.hasImportErrors) throw new ManualDagRunError('DAG "' + request.dagId + '" has import errors.', 400);
  let version;
  if (request.bundleVersion != null) {
    if (dag.definition.disableBundleVersioning === true || dag.bundleName === null || dag.bundleVersion === null) {
      throw new ManualDagRunError('DAG "' + request.dagId + '" does not support bundle versioning.', 400);
    }
    const versions = await store.listDagVersions(request.dagId, {
      bundleName: dag.bundleName, bundleVersion: request.bundleVersion, orderBy: ['-version_number'], limit: 1,
    });
    version = versions.items[0] ?? null;
    if (version === null) {
      throw new ManualDagRunError('DAG "' + request.dagId + '" does not have a version for bundle_version "' + request.bundleVersion + '".', 404);
    }
  } else {
    version = await store.getDagVersion(request.dagId, dag.versionNumber);
    if (version === null) throw new ManualDagRunError('The current DAG version is unavailable.', 409);
  }
  const definition = version.versionData;
  assertDagRunTypeAllowed(request.dagId, definition.allowedRunTypes, runType);
  const queuedAt = new Date();
  const logicalDate = validDate(request.logicalDate, 'logical_date');
  const start = validDate(request.dataIntervalStart ?? null, 'data_interval_start');
  const end = validDate(request.dataIntervalEnd ?? null, 'data_interval_end');
  const runAfter = validDate(request.runAfter ?? null, 'run_after') ?? queuedAt;
  if ((start === null) !== (end === null)) {
    throw new ManualDagRunError('data_interval_start and data_interval_end must be provided together.', 400);
  }
  if (runType === 'asset_materialization' && logicalDate === null && start !== null) {
    throw new ManualDagRunError('A DAG run without a logical date cannot have a data interval.', 400);
  }
  const timetable = deserializeTimetable(definition.timetableDefinition ?? inferTimetableDefinition(
    definition.schedule, definition.scheduleDescription, definition.timezone,
  ), definition.assetScheduleDefinition);
  let interval: DataInterval | null = null;
  try {
    if (logicalDate !== null) {
      const intervalDate = runType === 'manual' && request.triggeredBy === 'cli' ? runAfter : logicalDate;
      interval = start !== null && end !== null ? { start, end }
        : timetable?.inferManualDataInterval?.(intervalDate) ?? { start: intervalDate, end: intervalDate };
    }
  } catch (error) {
    if (error instanceof TypeError || error instanceof RangeError) throw new ManualDagRunError(error.message, 400);
    throw error;
  }
  if (interval !== null && interval.end.getTime() < interval.start.getTime()) {
    throw new ManualDagRunError('data_interval_end must be at or after data_interval_start.', 400);
  }
  const partitionKey = request.partitionKey ?? null;
  let partitionDate: Date | null = null;
  if (partitionKey !== null) {
    try {
      validatePartitionKey(partitionKey);
      if (timetable?.partitioned !== true && timetable?.partitionedAtRuntime !== true) {
        throw new TypeError('partition_key requires a partitioned DAG.');
      }
      partitionDate = timetable.resolvePartitionDate?.(partitionKey) ?? null;
    } catch (error) {
      if (error instanceof TypeError || error instanceof RangeError) throw new ManualDagRunError(error.message, 400);
      throw error;
    }
  }
  let runId: string;
  try {
    runId = request.runId ?? generateTimetableRunId(timetable, runType, { runAfter, dataInterval: interval });
    validateDagRunId(runType, runId);
  } catch (error) {
    if (error instanceof DagRunIdError) throw new ManualDagRunError(error.message, 400);
    throw error;
  }
  if (runType === 'manual' && request.note != null && [...request.note].length > 1000) {
    throw new ManualDagRunError('note must be at most 1000 characters.', 400);
  }
  const conf = request.conf ?? {};
  if (typeof conf !== 'object' || Array.isArray(conf)) throw new ManualDagRunError('conf must be an object.', 400);
  const reserved = findReservedXComValueKeys(conf, 'conf', false);
  if (reserved !== null) {
    throw new ManualDagRunError(reserved.path + ' contains reserved serialization keys: ' +
      reserved.keys.join(', ') + '. These keys are reserved for internal use.', 422);
  }
  if (getAirflowConfigBoolean('core', 'dag_run_conf_overrides_params') ?? true) {
    try {
      resolveParamValues(definition.params ?? {}, conf);
    } catch (error) {
      if (error instanceof ParamValidationError) throw new ManualDagRunError(error.message, 400);
      throw error;
    }
  }
  const run: DagRun = Object.freeze({
    dagId: request.dagId, runId, createdDagVersionId: version.id, runType,
    triggeredBy: request.triggeredBy, triggeringUserName: request.triggeringUserName ?? null,
    state: 'queued', queuedAt, logicalDate, partitionKey, partitionDate,
    dataIntervalStart: interval?.start ?? null, dataIntervalEnd: interval?.end ?? null,
    runAfter, startDate: null, endDate: null, bundleName: version.bundleName, bundleVersion: version.bundleVersion,
    bundleVersioningDisabled: dag.definition.disableBundleVersioning === true,
  });
  const created = await store.tryCreateDagRun(run, {
    type: 'dag_run_state', dagId: run.dagId, runId, state: 'queued', timestamp: queuedAt,
  }, conf, request.note ?? null, request.drainDag ?? false);
  if (!created) throw new ManualDagRunError('A DAG run with this ID already exists.', 409);
  const record = await store.getDagRunRecord(run.dagId, runId);
  if (record === null) throw new ManualDagRunError('The created DAG run was not found.', 404);
  return { dag, record };
}

function validDate(value: Date | null, name: string): Date | null {
  if (value === null) return null;
  if (!(value instanceof Date) || !Number.isFinite(value.getTime())) {
    throw new ManualDagRunError(name + ' must be a valid date-time.', 400);
  }
  return new Date(value);
}
