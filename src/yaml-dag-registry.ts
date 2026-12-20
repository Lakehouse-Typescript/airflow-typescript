import { bashSensor, bashTask } from './bash-task.js';
import type { BashSensorOptions, BashTaskOptions } from './bash-task.js';
import { Task } from './task.js';
import type { SensorMode, TaskCallable, TaskOptions } from './task.js';
import { durationMs } from './yaml-dag-options.js';
import { normalizeTriggerSpecification, registerTrigger } from './triggers.js';
import type { TriggerFactory } from './triggers.js';
import { temporalYamlSensors } from './temporal-yaml-sensors.js';
import { externalYamlSensors } from './external-task-yaml-sensor.js';
import { externalYamlMarkers } from './external-task-yaml-marker.js';
import { triggerDagRunYamlOperators } from './trigger-dag-run-yaml.js';
import { latestOnlyOperator } from './latest-only-operator.js';

export interface YamlDagOperator {
  readonly templateFields: readonly string[];
  readonly requiredFields?: readonly string[];
  readonly argumentNames?: Readonly<Record<string, string>>;
  readonly triggerFactories?: Readonly<Record<string, TriggerFactory>>;
  readonly create: (
    taskId: string,
    options: TaskOptions,
    staticArguments: Readonly<Record<string, unknown>>,
    dag?: { readonly dagId: string; readonly timezone: string },
  ) => Task<unknown>;
}

const operators = new Map<string, YamlDagOperator>();
const operatorTriggerFactories = new Map<string, TriggerFactory>();
const handlers = new Map<string, Map<string, TaskCallable>>();

const emptyOperator: YamlDagOperator = {
  templateFields: [],
  create(taskId, options, arguments_) {
    requireOperatorArguments('EmptyOperator', arguments_, []);
    return new Task(taskId, () => undefined, { ...options, operatorName: 'EmptyOperator' });
  },
};

const latestOnly: YamlDagOperator = {
  templateFields: [],
  create(taskId, options, arguments_) {
    requireOperatorArguments('LatestOnlyOperator', arguments_, []);
    return latestOnlyOperator(taskId, options);
  },
};

const bashOperator: YamlDagOperator = {
  templateFields: ['bash_command', 'env', 'cwd'],
  requiredFields: ['bash_command'],
  argumentNames: { bash_command: 'bashCommand' },
  create(taskId, options, arguments_) {
    requireOperatorArguments('BashOperator', arguments_, ['append_env', 'output_encoding', 'skip_on_exit_code']);
    const settings: BashTaskOptions = {
      ...options,
      ...(arguments_.append_env === undefined ? {} : { appendEnv: arguments_.append_env as boolean }),
      ...(arguments_.output_encoding === undefined ? {} : { outputEncoding: arguments_.output_encoding as BufferEncoding }),
      ...(arguments_.skip_on_exit_code === undefined ? {} : {
        skipOnExitCode: arguments_.skip_on_exit_code as number | readonly number[] | null,
      }),
    };
    return bashTask(taskId, settings);
  },
};

const bashSensorOperator: YamlDagOperator = {
  templateFields: ['bash_command', 'env'],
  requiredFields: ['bash_command'],
  argumentNames: { bash_command: 'bashCommand' },
  create(taskId, options, arguments_) {
    requireOperatorArguments('BashSensor', arguments_, [
      'output_encoding', 'retry_exit_code', 'poke_interval', 'timeout', 'mode',
      'soft_fail', 'silent_fail', 'never_fail', 'exponential_backoff', 'max_wait',
    ]);
    const settings: BashSensorOptions = {
      ...options,
      ...(arguments_.output_encoding === undefined ? {} : { outputEncoding: arguments_.output_encoding as BufferEncoding }),
      ...(arguments_.retry_exit_code === undefined ? {} : { retryExitCode: arguments_.retry_exit_code as number | null }),
      ...(arguments_.poke_interval === undefined ? {} : { pokeIntervalMs: durationMs(arguments_.poke_interval, 'poke_interval') }),
      ...(arguments_.timeout == null ? {} : { timeoutMs: durationMs(arguments_.timeout, 'timeout') }),
      ...(arguments_.mode === undefined ? {} : { mode: arguments_.mode as SensorMode }),
      ...(arguments_.soft_fail === undefined ? {} : { softFail: arguments_.soft_fail as boolean }),
      ...(arguments_.silent_fail === undefined ? {} : { silentFail: arguments_.silent_fail as boolean }),
      ...(arguments_.never_fail === undefined ? {} : { neverFail: arguments_.never_fail as boolean }),
      ...(arguments_.exponential_backoff === undefined ? {} : { exponentialBackoff: arguments_.exponential_backoff as boolean }),
      ...(arguments_.max_wait == null ? {} : { maxWaitMs: durationMs(arguments_.max_wait, 'max_wait') }),
    };
    return bashSensor(taskId, settings);
  },
};

const builtIns = new Map<string, YamlDagOperator>([
  ...Object.entries(temporalYamlSensors),
  ...Object.entries(externalYamlSensors),
  ...Object.entries(externalYamlMarkers),
  ...Object.entries(triggerDagRunYamlOperators),
  ['LatestOnlyOperator', latestOnly],
  ['airflow.providers.standard.operators.latest_only.LatestOnlyOperator', latestOnly],
  ['airflow.operators.latest_only.LatestOnlyOperator', latestOnly],
  ['airflow.providers.standard.operators.empty.EmptyOperator', emptyOperator],
  ['airflow.operators.empty.EmptyOperator', emptyOperator],
  ['EmptyOperator', emptyOperator],
  ['airflow.providers.standard.operators.bash.BashOperator', bashOperator],
  ['airflow.operators.bash.BashOperator', bashOperator],
  ['BashOperator', bashOperator],
  ['airflow.providers.standard.sensors.bash.BashSensor', bashSensorOperator],
  ['airflow.sensors.bash.BashSensor', bashSensorOperator],
  ['BashSensor', bashSensorOperator],
]);

export function registerYamlDagOperator(name: string, operator: YamlDagOperator): void {
  if (typeof name !== 'string' || name.trim().length === 0 || operator === null || typeof operator !== 'object' ||
      typeof operator.create !== 'function' || !Array.isArray(operator.templateFields) ||
      operator.templateFields.some((field) => typeof field !== 'string' || field.length === 0) ||
      new Set(operator.templateFields).size !== operator.templateFields.length ||
      (operator.requiredFields !== undefined && (!Array.isArray(operator.requiredFields) ||
        operator.requiredFields.some((field) => typeof field !== 'string' || field.length === 0))) ||
      (operator.argumentNames !== undefined && (operator.argumentNames === null ||
        typeof operator.argumentNames !== 'object' || Array.isArray(operator.argumentNames) ||
        Object.entries(operator.argumentNames).some(([key, value]) => key.length === 0 ||
          typeof value !== 'string' || value.length === 0)))) {
    throw new TypeError('A YAML DAG operator requires a name, unique template fields, and a create function.');
  }
  if (builtIns.has(name) || (operators.has(name) && operators.get(name) !== operator)) {
    throw new TypeError(`YAML DAG operator "${name}" is already registered.`);
  }
  const factories = operator.triggerFactories;
  if (factories !== undefined) {
    if (factories === null || typeof factories !== 'object' || Array.isArray(factories)) {
      throw new TypeError('YAML DAG operator triggerFactories must be an object.');
    }
    for (const [type, factory] of Object.entries(factories)) {
      normalizeTriggerSpecification({ type, args: {} });
      if (typeof factory !== 'function' ||
          (operatorTriggerFactories.has(type) && operatorTriggerFactories.get(type) !== factory)) {
        throw new TypeError(`YAML DAG trigger "${type}" must have one factory.`);
      }
    }
    for (const [type, factory] of Object.entries(factories)) {
      registerTrigger(type, factory);
      operatorTriggerFactories.set(type, factory);
    }
  }
  operators.set(name, operator);
}

export function getYamlDagOperator(name: string): YamlDagOperator {
  const operator = builtIns.get(name) ?? operators.get(name);
  if (operator === undefined) throw new Error(`YAML DAG operator "${name}" is not registered.`);
  return operator;
}

export function registerYamlDagTaskHandler(dagId: string, taskId: string, handler: TaskCallable): void {
  if (typeof dagId !== 'string' || dagId.trim().length === 0 || typeof taskId !== 'string' ||
      taskId.trim().length === 0 || typeof handler !== 'function') {
    throw new TypeError('A YAML DAG task handler requires a DAG ID, task ID, and callable.');
  }
  const tasks = handlers.get(dagId) ?? new Map<string, TaskCallable>();
  if (tasks.has(taskId) && tasks.get(taskId) !== handler) {
    throw new TypeError(`YAML DAG task handler "${dagId}.${taskId}" is already registered.`);
  }
  tasks.set(taskId, handler);
  handlers.set(dagId, tasks);
}

export function getYamlDagTaskHandler(dagId: string, taskId: string): TaskCallable {
  const handler = handlers.get(dagId)?.get(taskId);
  if (handler === undefined) throw new Error(`YAML DAG task handler "${dagId}.${taskId}" is not registered.`);
  return handler;
}

function requireOperatorArguments(name: string, arguments_: Readonly<Record<string, unknown>>, allowed: readonly string[]): void {
  const unknown = Object.keys(arguments_).filter((key) => !allowed.includes(key));
  if (unknown.length > 0) throw new TypeError(`${name} does not accept ${unknown.join(', ')}.`);
}
