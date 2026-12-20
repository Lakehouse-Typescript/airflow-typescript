import { getDefaultDeferrable, getDefaultSensorTimeoutMs } from './config.js';
import {
  evaluateExternalTaskStates,
  normalizeExternalTaskStateCriteria,
  normalizeExternalTaskStateQuery,
} from './external-task-states.js';
import { externalTaskTrigger, externalTaskTriggerType } from './external-task-trigger.js';
import { sensor, skipTask } from './task.js';
import type { SensorOptions, Task } from './task.js';
import type { TaskContext, TaskState } from './types.js';

export interface ExternalTaskSensorOptions extends Omit<SensorOptions, 'templateFields' | 'operatorName'> {
  readonly externalDagId?: string;
  readonly externalTaskId?: string | null;
  readonly externalTaskIds?: readonly string[] | null;
  readonly externalTaskGroupId?: string | null;
  readonly allowedStates?: readonly TaskState[];
  readonly failedStates?: readonly TaskState[];
  readonly skippedStates?: readonly TaskState[];
  readonly executionDeltaMs?: number;
  readonly executionDateFn?: (logicalDate: Date, context: TaskContext) => Date | readonly Date[];
  readonly checkExistence?: boolean;
  readonly deferrable?: boolean;
}

export function externalTaskSensor(taskId: string, options: ExternalTaskSensorOptions = {}): Task<boolean> {
  const {
    externalDagId, externalTaskId, externalTaskIds, externalTaskGroupId,
    allowedStates, failedStates, skippedStates, executionDeltaMs, executionDateFn,
    checkExistence, deferrable = getDefaultDeferrable(), ...sensorOptions
  } = options;
  if (executionDeltaMs !== undefined && !Number.isSafeInteger(executionDeltaMs)) {
    throw new TypeError('executionDeltaMs must be a safe integer.');
  }
  if (executionDateFn !== undefined && typeof executionDateFn !== 'function') {
    throw new TypeError('executionDateFn must be a function.');
  }
  if (executionDeltaMs !== undefined && executionDateFn !== undefined) {
    throw new TypeError('executionDeltaMs and executionDateFn are mutually exclusive.');
  }
  if (typeof deferrable !== 'boolean') throw new TypeError('deferrable must be a boolean.');
  const criteriaInput = { allowedStates, failedStates, skippedStates, checkExistence };
  normalizeExternalTaskStateCriteria(criteriaInput, true);
  const useTrigger = deferrable && !sensorOptions.silentFail && !sensorOptions.neverFail && !sensorOptions.exponentialBackoff;
  const task = sensor<boolean>(taskId, async (context, args) => {
    const dagId = args.externalDagId;
    if (typeof dagId !== 'string' || dagId.trim().length === 0) throw new TypeError('externalDagId is required.');
    if (context.triggerEvent !== undefined) {
      const event = context.triggerEvent;
      if (event === null || typeof event !== 'object' || Array.isArray(event) ||
          !('type' in event) || event.type !== externalTaskTriggerType ||
          !('status' in event) || typeof event.status !== 'string' ||
          !('runIds' in event) || !Array.isArray(event.runIds) ||
          event.runIds.some((id: unknown) => typeof id !== 'string')) {
        throw new Error('The external task sensor received an unexpected trigger event.');
      }
      return await finishExternalSensor(context, event.status, event.runIds as string[], dagId, sensorOptions.softFail ?? false);
    }
    const single = args.externalTaskId;
    const multiple = args.externalTaskIds;
    const group = args.externalTaskGroupId;
    if (multiple != null && !Array.isArray(multiple)) throw new TypeError('externalTaskIds must be a list.');
    if (single != null && Array.isArray(multiple) && multiple.length > 0) {
      throw new TypeError('Choose externalTaskId or externalTaskIds.');
    }
    const taskIds = single == null ? multiple ?? [] : [single];
    if ((taskIds as unknown[]).length > 0 && group != null) {
      throw new TypeError('Choose external task IDs or externalTaskGroupId.');
    }
    const logicalDate = context.logicalDate ?? context.dagRun.runAfter;
    const selected = executionDateFn === undefined
      ? new Date(logicalDate.getTime() - (executionDeltaMs ?? 0))
      : executionDateFn(new Date(logicalDate), context);
    const dates = selected instanceof Date ? [selected] : selected;
    if (!Array.isArray(dates) || dates.some((date: unknown) => !(date instanceof Date) || Number.isNaN(date.getTime()))) {
      throw new TypeError('executionDateFn must return a valid date or a list of dates.');
    }
    const query = normalizeExternalTaskStateQuery({
      dagId, logicalDates: dates.map((date: Date) => date.toISOString()), taskIds,
      ...(group == null ? {} : { taskGroupId: group }),
    });
    const criteria = normalizeExternalTaskStateCriteria(criteriaInput, query.taskIds !== undefined || query.taskGroupId !== undefined);
    const snapshot = await context.client.getExternalTaskStates(query);
    const status = evaluateExternalTaskStates(query, criteria, snapshot);
    if (status !== 'waiting') {
      return await finishExternalSensor(context, status, snapshot.runs.map((run) => run.runId).sort(),
        dagId, sensorOptions.softFail ?? false);
    }
    if (useTrigger) {
      const timeout = sensorOptions.timeoutMs ?? getDefaultSensorTimeoutMs();
      const elapsed = Math.max(0, Date.now() - (context.taskInstance.startDate?.getTime() ?? Date.now()));
      const remaining = timeout - elapsed;
      if (remaining < 1) return false;
      return context.defer(externalTaskTrigger(query, criteria, sensorOptions.pokeIntervalMs ?? 60_000), {
        timeoutMs: remaining,
        timeoutError: { name: 'SensorTimeoutError', message: 'External task sensor timed out after ' + timeout + 'ms.' },
      });
    }
    return false;
  }, {
    ...sensorOptions, operatorName: 'ExternalTaskSensor',
    templateFields: ['externalDagId', 'externalTaskId', 'externalTaskIds', 'externalTaskGroupId'],
  });
  const initial = {
    ...(externalDagId === undefined ? {} : { externalDagId }),
    ...(externalTaskId === undefined ? {} : { externalTaskId }),
    ...(externalTaskIds === undefined ? {} : { externalTaskIds }),
    ...(externalTaskGroupId === undefined ? {} : { externalTaskGroupId }),
  };
  return Object.keys(initial).length === 0 ? task : task.partial(initial);
}

async function finishExternalSensor(
  context: TaskContext, status: string, runIds: readonly string[], dagId: string, softFail: boolean,
): Promise<boolean> {
  if (status === 'waiting') return false;
  if (status === 'missing') throw new Error('The external DAG or target for "' + dagId + '" was not found.');
  if (status !== 'success' && status !== 'failed' && status !== 'skipped') {
    throw new Error('The external task sensor received an unexpected status.');
  }
  await context.xcom.pushAsync('external_run_ids', runIds);
  if (status === 'skipped' || (status === 'failed' && softFail)) {
    return skipTask('The external target for "' + dagId + '" reached a configured skip state.');
  }
  if (status === 'failed') throw new Error('The external target for "' + dagId + '" reached a configured failed state.');
  return true;
}
