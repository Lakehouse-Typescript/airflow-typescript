import { parseAirflowDate } from './airflow-date.js';
import { getDefaultDeferrable } from './config.js';
import { generateDagRunId } from './dag-run-id.js';
import { Task, skipTask } from './task.js';
import type { TaskOptions } from './task.js';
import { dagRunStateOutcome, triggerDagRunTrigger, triggerDagRunTriggerType, waitForDagRunPoll } from './trigger-dag-run-trigger.js';
import {
  normalizeDagRunIdentity, normalizeDagRunState, normalizeDagRunStates,
} from './trigger-dag-run-types.js';
import { cloneJsonValue } from './triggers.js';
import type { JsonValue } from './triggers.js';
import type { DagRunState } from './types.js';

export interface TriggerDagRunOperatorOptions extends Omit<TaskOptions, 'operatorName' | 'templateFields' | 'multipleOutputs' | 'returnsDagResult'> {
  readonly triggerDagId?: string;
  readonly triggerRunId?: string | null;
  readonly conf?: Readonly<Record<string, JsonValue>> | string | null;
  readonly logicalDate?: string | Date | null;
  readonly runAfter?: string | Date | null;
  readonly resetDagRun?: boolean;
  readonly waitForCompletion?: boolean;
  readonly pokeIntervalMs?: number;
  readonly allowedStates?: readonly DagRunState[] | null;
  readonly failedStates?: readonly DagRunState[] | null;
  readonly skipWhenAlreadyExists?: boolean;
  readonly failWhenDagIsPaused?: boolean;
  readonly note?: string | null;
  readonly deferrable?: boolean;
}

export function triggerDagRunOperator(taskId: string, options: TriggerDagRunOperatorOptions = {}): Task<void> {
  const {
    triggerDagId, triggerRunId, conf, logicalDate, runAfter,
    resetDagRun = false, waitForCompletion, pokeIntervalMs = 60_000, allowedStates, failedStates,
    skipWhenAlreadyExists, failWhenDagIsPaused = false, note, deferrable = getDefaultDeferrable(), ...taskOptions
  } = options;
  for (const [name, value] of Object.entries({ resetDagRun, failWhenDagIsPaused, deferrable })) {
    if (typeof value !== 'boolean') throw new TypeError(name + ' must be a boolean.');
  }
  if (!Number.isSafeInteger(pokeIntervalMs) || pokeIntervalMs < 1) {
    throw new RangeError('pokeIntervalMs must be a positive safe integer.');
  }
  const allowed = normalizeDagRunStates(allowedStates, ['success'], 'allowedStates');
  const effectiveAllowed = allowed.length === 0 ? ['success'] as const : allowed;
  const failed = normalizeDagRunStates(failedStates, ['failed'], 'failedStates');
  const task = new Task<void>(taskId, async (context, args) => {
    const dagId = args.triggerDagId;
    if (typeof dagId !== 'string') throw new TypeError('triggerDagId is required.');
    const wait = args.waitForCompletion ?? false;
    const skip = args.skipWhenAlreadyExists ?? false;
    if (typeof wait !== 'boolean' || typeof skip !== 'boolean') {
      throw new TypeError('waitForCompletion and skipWhenAlreadyExists must be booleans.');
    }
    const finish = (state: DagRunState | null, runId: string): boolean => {
      const outcome = dagRunStateOutcome(state, effectiveAllowed, failed);
      if (outcome === 'missing') throw new Error('DAG run "' + dagId + '/' + runId + '" was not found.');
      if (outcome === 'failed') throw new Error('DAG run "' + dagId + '/' + runId + '" reached a failed state.');
      return outcome === 'allowed';
    };
    if (context.triggerEvent !== undefined) {
      const event = context.triggerEvent;
      if (event === null || typeof event !== 'object' || Array.isArray(event) ||
          !('type' in event) || event.type !== triggerDagRunTriggerType ||
          !('dagId' in event) || event.dagId !== dagId || !('runId' in event) || typeof event.runId !== 'string' ||
          !('state' in event)) {
        throw new Error('The DAG trigger received an unexpected event.');
      }
      if (typeof args.triggerRunId === 'string' && args.triggerRunId.length > 0 && args.triggerRunId !== event.runId) {
        throw new Error('The DAG trigger received an event for a different run.');
      }
      if (!finish(normalizeDagRunState(event.state), event.runId)) {
        throw new Error('The DAG trigger received an event before the run reached a configured state.');
      }
      return;
    }
    const now = new Date();
    const hasRunAfter = Object.hasOwn(args, 'runAfter');
    const dateArgument = Object.hasOwn(args, 'triggerLogicalDate') ? 'triggerLogicalDate' : 'logicalDate';
    const date = Object.hasOwn(args, dateArgument)
      ? args[dateArgument] === null ? null : parseAirflowDate(args[dateArgument], 'logicalDate')
      : hasRunAfter ? null : now;
    const requestedAfter = !hasRunAfter || args.runAfter === null ? null : parseAirflowDate(args.runAfter, 'runAfter');
    const after = hasRunAfter ? requestedAfter ?? now : date ?? now;
    if (args.triggerRunId != null && typeof args.triggerRunId !== 'string') {
      throw new TypeError('triggerRunId must be a string or null.');
    }
    const runId = args.triggerRunId || generateDagRunId('manual', after, date);
    const identity = normalizeDagRunIdentity({ dagId, runId });
    let configuration: unknown = args.conf ?? {};
    if (typeof configuration === 'string') {
      try {
        configuration = JSON.parse(configuration) as unknown;
      } catch {
        throw new TypeError('conf must contain a JSON object.');
      }
    }
    const cloned = cloneJsonValue(configuration, 'conf');
    if (cloned === null || typeof cloned !== 'object' || Array.isArray(cloned)) throw new TypeError('conf must be a JSON object.');
    const result = await context.client.triggerDagRun({
      ...identity, logicalDate: date?.toISOString() ?? null, runAfter: after.toISOString(),
      conf: cloned as Readonly<Record<string, JsonValue>>, resetDagRun, failWhenDagIsPaused,
      ...(note === undefined ? {} : { note }),
    });
    if (result.status === 'exists') {
      if (skip) return skipTask('DAG run "' + dagId + '/' + runId + '" already exists.');
      throw new Error('DAG run "' + dagId + '/' + runId + '" already exists.');
    }
    await context.xcom.pushAsync('trigger_run_id', result.runId);
    if (!wait) return;
    if (deferrable) {
      return context.defer(triggerDagRunTrigger(identity, effectiveAllowed, failed, pokeIntervalMs));
    }
    while (true) {
      await waitForDagRunPoll(pokeIntervalMs, context.signal);
      if (finish(await context.client.getDagRunState(identity), result.runId)) return;
    }
  }, {
    ...taskOptions, operatorName: 'TriggerDagRunOperator',
    templateFields: ['triggerDagId', 'triggerRunId', 'triggerLogicalDate', 'conf', 'waitForCompletion', 'skipWhenAlreadyExists'],
    multipleOutputs: false, returnsDagResult: false,
  });
  const arguments_ = {
    ...(triggerDagId === undefined ? {} : { triggerDagId }),
    ...(triggerRunId === undefined ? {} : { triggerRunId }),
    ...(conf === undefined ? {} : { conf }),
    ...(logicalDate === undefined ? {} : { triggerLogicalDate: logicalDate instanceof Date ? logicalDate.toISOString() : logicalDate }),
    ...(runAfter === undefined ? {} : { runAfter: runAfter instanceof Date ? runAfter.toISOString() : runAfter }),
    ...(waitForCompletion === undefined ? {} : { waitForCompletion }),
    ...(skipWhenAlreadyExists === undefined ? {} : { skipWhenAlreadyExists }),
  };
  return Object.keys(arguments_).length === 0 ? task : task.partial(arguments_);
}
