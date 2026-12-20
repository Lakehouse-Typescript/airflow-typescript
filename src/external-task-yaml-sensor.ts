import { externalTaskSensor } from './external-task-sensor.js';
import { normalizeExternalTaskStateCriteria } from './external-task-states.js';
import type { TaskState } from './types.js';
import { durationMs } from './yaml-dag-options.js';
import type { YamlDagOperator } from './yaml-dag-registry.js';
import { yamlSensorOptions } from './yaml-sensor-options.js';

const externalSensorOperator: YamlDagOperator = {
  templateFields: ['external_dag_id', 'external_task_id', 'external_task_ids', 'external_task_group_id'],
  requiredFields: ['external_dag_id'],
  argumentNames: {
    external_dag_id: 'externalDagId', external_task_id: 'externalTaskId',
    external_task_ids: 'externalTaskIds', external_task_group_id: 'externalTaskGroupId',
  },
  create(taskId, options, settings) {
    const sensorKeys = new Set([
      'deferrable', 'poke_interval', 'timeout', 'mode', 'soft_fail', 'silent_fail', 'never_fail',
      'exponential_backoff', 'max_wait',
    ]);
    const criterionKeys = new Set(['allowed_states', 'failed_states', 'skipped_states', 'check_existence', 'execution_delta']);
    const unknown = Object.keys(settings).filter((key) => !sensorKeys.has(key) && !criterionKeys.has(key));
    if (unknown.length > 0) throw new TypeError('Unsupported external sensor arguments: ' + unknown.join(', ') + '.');
    const sensorSettings = Object.fromEntries(Object.entries(settings).filter(([key]) => sensorKeys.has(key)));
    const { deferrable, sensorOptions } = yamlSensorOptions(sensorSettings);
    const criteria = normalizeExternalTaskStateCriteria({
      allowedStates: settings.allowed_states, failedStates: settings.failed_states,
      skippedStates: settings.skipped_states, checkExistence: settings.check_existence,
    }, true);
    const delta = externalExecutionDelta(settings.execution_delta);
    return externalTaskSensor(taskId, {
      ...options, ...sensorOptions, deferrable,
      allowedStates: criteria.allowedStates as readonly TaskState[],
      failedStates: criteria.failedStates as readonly TaskState[],
      skippedStates: criteria.skippedStates as readonly TaskState[],
      checkExistence: criteria.checkExistence,
      ...(delta === undefined ? {} : { executionDeltaMs: delta }),
    });
  },
};

export const externalYamlSensors: Readonly<Record<string, YamlDagOperator>> = Object.freeze({
  ExternalTaskSensor: externalSensorOperator,
  'airflow.providers.standard.sensors.external_task.ExternalTaskSensor': externalSensorOperator,
  'airflow.sensors.external_task.ExternalTaskSensor': externalSensorOperator,
});

function externalExecutionDelta(value: unknown): number | undefined {
  if (value == null) return undefined;
  if (typeof value === 'number') {
    const milliseconds = value * 1_000;
    if (!Number.isSafeInteger(milliseconds)) throw new TypeError('execution_delta must be a duration in seconds.');
    return milliseconds;
  }
  if (typeof value !== 'string') throw new TypeError('execution_delta must be a duration.');
  const negative = value.startsWith('-');
  const duration = durationMs(negative || value.startsWith('+') ? value.slice(1) : value, 'execution_delta');
  return negative ? -duration : duration;
}
