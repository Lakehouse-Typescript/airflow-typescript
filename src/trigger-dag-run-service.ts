import { getAirflowConfigBoolean } from './config.js';
import { assertDagRunTypeAllowed } from './dag-run-types.js';
import { resolveParamValues } from './params.js';
import { findReservedXComValueKeys } from './serialization-keys.js';
import { deserializeTimetable, inferTimetableDefinition } from './timetable/serialization.js';
import { normalizeTriggerDagRunRequest, TriggerDagPausedError, TriggerDagRunError } from './trigger-dag-run-types.js';
import type { TriggerDagRunParent, TriggerDagRunRequest, TriggerDagRunResult } from './trigger-dag-run-types.js';
import type { MetadataStore } from './storage/metadata-store.js';
import type { DagRun } from './types.js';

export async function triggerDagRun(
  store: MetadataStore,
  input: TriggerDagRunRequest,
  parent: TriggerDagRunParent,
): Promise<TriggerDagRunResult> {
  const request = normalizeTriggerDagRunRequest(input);
  const dag = await store.getDagDefinitionRecord(request.dagId);
  if (dag === null || dag.isStale) throw new TriggerDagRunError('DAG "' + request.dagId + '" was not found.', 404);
  if (dag.hasImportErrors) throw new TriggerDagRunError('DAG "' + request.dagId + '" has import errors.', 409);
  if (request.failWhenDagIsPaused && dag.schedulingState === 'paused') throw new TriggerDagPausedError(request.dagId);
  const version = await store.getDagVersion(request.dagId, dag.versionNumber);
  if (version === null) throw new TriggerDagRunError('The current DAG version is unavailable.', 409);
  const definition = version.versionData;
  assertDagRunTypeAllowed(request.dagId, definition.allowedRunTypes, 'operator_triggered');
  const reserved = findReservedXComValueKeys(request.conf, 'conf', false);
  if (reserved !== null) {
    throw new TypeError(reserved.path + ' contains reserved serialization keys: ' + reserved.keys.join(', ') + '.');
  }
  if (getAirflowConfigBoolean('core', 'dag_run_conf_overrides_params') ?? true) {
    resolveParamValues(definition.params ?? {}, request.conf);
  }
  const logicalDate = request.logicalDate === null ? null : new Date(request.logicalDate);
  const runAfter = new Date(request.runAfter);
  const timetable = deserializeTimetable(
    definition.timetableDefinition ?? inferTimetableDefinition(
      definition.schedule, definition.scheduleDescription, definition.timezone,
    ),
    definition.assetScheduleDefinition,
  );
  const interval = logicalDate === null ? null
    : timetable?.inferManualDataInterval?.(runAfter) ?? { start: runAfter, end: runAfter };
  if (interval !== null && interval.end.getTime() < interval.start.getTime()) {
    throw new RangeError('The DAG run data interval must end at or after its start.');
  }
  const parentRun = await store.getDagRunRecord(parent.dagId, parent.runId);
  const now = new Date();
  const run: DagRun = Object.freeze({
    dagId: request.dagId, runId: request.runId, createdDagVersionId: version.id,
    runType: 'operator_triggered', triggeredBy: 'operator',
    triggeringUserName: parentRun?.dagRun.triggeringUserName ?? null,
    state: 'queued', queuedAt: now, logicalDate, runAfter,
    partitionKey: null, partitionDate: null,
    dataIntervalStart: interval?.start ?? null, dataIntervalEnd: interval?.end ?? null,
    startDate: null, endDate: null, bundleName: version.bundleName, bundleVersion: version.bundleVersion,
    bundleVersioningDisabled: definition.disableBundleVersioning === true,
  });
  const created = await store.tryCreateDagRun(run, {
    type: 'dag_run_state', dagId: run.dagId, runId: run.runId, state: 'queued', timestamp: now,
  }, request.conf, request.note ?? null, false, request.failWhenDagIsPaused, parent);
  if (created) return Object.freeze({ status: 'created', runId: request.runId });
  if (request.resetDagRun && await store.resetDagRunForTrigger(
    request.dagId, request.runId, parent, request.failWhenDagIsPaused,
  )) {
    return Object.freeze({ status: 'reset', runId: request.runId });
  }
  if (await store.getDagRunRecord(request.dagId, request.runId) === null) {
    throw new TriggerDagRunError('DAG run "' + request.dagId + '/' + request.runId + '" is unavailable.', 409);
  }
  return Object.freeze({ status: 'exists', runId: request.runId });
}
