import { resolve } from 'node:path';
import { getDefaultTimezone } from './config.js';
import type { DAGOptions } from './dag.js';
import { parseZonedDate as yamlDate } from './zoned-date.js';
import { durationMs, parseDuration as yamlDuration } from './duration.js';
export { durationMs } from './duration.js';
import type { TaskOptions } from './task.js';
import {
  CronDataIntervalTimetable, CronPartitionTimetable, CronTriggerTimetable, MultipleCronTriggerTimetable,
} from './timetable/cron.js';
import { deserializeCustomTimetable } from './timetable/custom.js';
import { DeltaDataIntervalTimetable, DeltaTriggerTimetable } from './timetable/delta.js';
import { EventsTimetable } from './timetable/events.js';
import { ContinuousTimetable, OnceTimetable, PartitionedAtRuntime } from './timetable/simple.js';
import type { DAGSchedule } from './timetable/types.js';
import type { JsonValue } from './triggers.js';

const dagFields: Readonly<Record<string, string>> = {
  description: 'description', dag_display_name: 'dagDisplayName', team_name: 'teamName', owner: 'owner',
  owner_links: 'ownerLinks', tags: 'tags', doc_md: 'docMd', is_paused_upon_creation: 'isPausedUponCreation',
  render_template_as_native_obj: 'renderTemplateAsNativeObj', catchup: 'catchup', fail_fast: 'failFast',
  timezone: 'timezone', max_active_runs: 'maxActiveRuns', max_active_tasks: 'maxActiveTasks',
  max_consecutive_failed_dag_runs: 'maxConsecutiveFailedDagRuns', batch_asset_events: 'batchAssetEvents',
  disable_bundle_versioning: 'disableBundleVersioning', rerun_with_latest_version: 'rerunWithLatestVersion',
  allowed_run_types: 'allowedRunTypes', params: 'params',
};
const taskFields: Readonly<Record<string, string>> = {
  task_display_name: 'taskDisplayName', owner: 'owner', retries: 'retries', trigger_rule: 'triggerRule',
  depends_on_past: 'dependsOnPast', wait_for_downstream: 'waitForDownstream',
  ignore_first_depends_on_past: 'ignoreFirstDependsOnPast', is_setup: 'setup', is_teardown: 'teardown',
  on_failure_fail_dagrun: 'onFailureFailDagRun', do_xcom_push: 'doXcomPush',
  multiple_outputs: 'multipleOutputs', executor: 'executor', queue: 'queue', pool: 'pool', pool_slots: 'poolSlots',
  max_active_tis_per_dag: 'maxActiveTisPerDag', max_active_tis_per_dagrun: 'maxActiveTisPerDagRun',
  priority_weight: 'priorityWeight', weight_rule: 'weightRule', params: 'params', map_index_template: 'mapIndexTemplate',
};
const markerNames = new Set(['$x', '$xcom', '$t', '$template', '$f', '$file', '$const']);

export function yamlDagOptions(
  values: Readonly<Record<string, unknown>>, directory: string,
): Omit<DAGOptions, 'dagId' | 'tasks'> {
  const timezone = values.timezone === undefined ? getDefaultTimezone() : requireString(values.timezone, 'timezone');
  const defaults = values.default_args;
  if (defaults !== undefined && !isRecord(defaults)) throw new TypeError('default_args must be an object.');
  const defaultParams = defaults?.params;
  if (defaultParams !== undefined && !isRecord(defaultParams)) throw new TypeError('default_args.params must be an object.');
  const options: [string, unknown][] = [];
  for (const [name, value] of Object.entries(values)) {
    if (name === '$schema' || name === 'dag_id' || name === 'tasks' || name === 'templates') continue;
    if (name !== 'schedule') rejectMarkers(value, name);
    if (name === 'schedule') options.push(['schedule', yamlSchedule(value, timezone)]);
    else if (name === 'default_args') {
      const taskDefaults = Object.fromEntries(Object.entries(defaults!).filter(([key]) => key !== 'params'));
      const structural = Object.keys(taskDefaults).find((key) => ['id', 'needs', 'extends', 'uses', 'run', 'with'].includes(key));
      if (structural !== undefined) throw new Error('default_args cannot contain task structure field "' + structural + '".');
      options.push(['defaultArgs', yamlTaskOptions(taskDefaults, timezone)]);
    }
    else if (name === 'start_date' || name === 'end_date') {
      if (value != null) options.push([name === 'start_date' ? 'startDate' : 'endDate', yamlDate(value, timezone, name)]);
    } else if (name === 'dagrun_timeout') {
      options.push(['dagRunTimeoutMs', value == null ? null : durationMs(value, name)]);
    } else if (name === 'template_searchpath') {
      const paths = typeof value === 'string' ? [value] : value;
      if (paths != null && (!Array.isArray(paths) || paths.some((path) => typeof path !== 'string'))) {
        throw new TypeError('template_searchpath must be a string, a list of strings, or null.');
      }
      options.push(['templateSearchPath', paths == null ? null : paths.map((path: string) => resolve(directory, path))]);
    } else if (Object.hasOwn(dagFields, name)) options.push([dagFields[name]!, value]);
    else throw new Error('Unsupported DAG argument "' + name + '".');
  }
  if (defaultParams !== undefined) {
    if (values.params !== undefined && !isRecord(values.params)) throw new TypeError('params must be an object.');
    options.push(['params', { ...(values.params as Record<string, unknown> | undefined), ...defaultParams }]);
  }
  return Object.fromEntries(options) as Omit<DAGOptions, 'dagId' | 'tasks'>;
}

export function yamlTaskOptions(
  values: Readonly<Record<string, unknown>>, timezone: string,
): TaskOptions {
  const options: [string, unknown][] = [];
  for (const [name, value] of Object.entries(values)) {
    if (name === 'id' || name === 'needs' || name === 'extends' || name === 'uses' || name === 'run' || name === 'with') {
      continue;
    }
    rejectMarkers(value, name);
    if (name === 'start_date' || name === 'end_date') {
      options.push([name === 'start_date' ? 'startDate' : 'endDate', value == null ? null : yamlDate(value, timezone, name)]);
    } else if (name === 'retry_delay' || name === 'max_retry_delay' || name === 'execution_timeout') {
      const field = name === 'retry_delay' ? 'retryDelayMs' : name === 'max_retry_delay' ? 'maxRetryDelayMs' : 'executionTimeoutMs';
      options.push([field, value == null && name !== 'retry_delay' ? null : durationMs(value, name)]);
    } else if (name === 'retry_exponential_backoff') {
      if (typeof value !== 'boolean') throw new TypeError(name + ' must be a boolean.');
      options.push(['retryExponentialBackoff', value ? 2 : 0]);
    } else if (Object.hasOwn(taskFields, name)) options.push([taskFields[name]!, value]);
    else throw new Error('Unsupported task argument "' + name + '". Operator arguments belong under with.');
  }
  return Object.fromEntries(options) as TaskOptions;
}

function yamlSchedule(value: unknown, timezone: string): DAGSchedule {
  if (value === null || typeof value === 'string') return value;
  if (!isRecord(value) || Object.keys(value).some((key) => key !== 'uses' && key !== 'with')) {
    throw new TypeError('schedule must be a string, null, or an object with uses and with.');
  }
  const uses = requireString(value.uses, 'schedule.uses');
  const args = value.with === undefined ? {} : value.with;
  if (!isRecord(args)) throw new TypeError('schedule.with must be an object.');
  const known = uses.replace(/^airflow\.timetables\.(?:trigger|interval|events|simple|partitioned)\./, '');
  if (known === 'MultipleCronTriggerTimetable' || known === 'CronPartitionTimetable') {
    const partitioned = known === 'CronPartitionTimetable';
    checkKeys(args, partitioned
      ? ['cron', 'timezone', 'run_offset', 'run_immediately', 'key_format']
      : ['crons', 'timezone', 'interval', 'run_immediately'], 'schedule.with');
    const zone = args.timezone === undefined ? timezone : requireString(args.timezone, 'schedule.with.timezone');
    const immediate = args.run_immediately;
    const runImmediately = immediate === undefined || typeof immediate === 'boolean' || immediate === null
      ? immediate : durationMs(immediate, 'schedule.with.run_immediately');
    if (partitioned) {
      if (args.run_offset != null && !Number.isSafeInteger(args.run_offset)) {
        throw new TypeError('schedule.with.run_offset must be an integer or null.');
      }
      return new CronPartitionTimetable(requireString(args.cron, 'schedule.with.cron'), {
        timezone: zone,
        ...(runImmediately === undefined ? {} : { runImmediately }),
        ...(args.run_offset == null ? {} : { runOffset: args.run_offset as number }),
        ...(args.key_format === undefined ? {} : { keyFormat: requireString(args.key_format, 'schedule.with.key_format') }),
      });
    }
    if (!Array.isArray(args.crons) || args.crons.some((cron) => typeof cron !== 'string')) {
      throw new TypeError('schedule.with.crons must be a list of cron expressions.');
    }
    return new MultipleCronTriggerTimetable(args.crons as string[], {
      timezone: zone,
      ...(runImmediately === undefined ? {} : { runImmediately }),
      ...(args.interval === undefined ? {} : { interval: yamlDuration(args.interval, 'schedule.with.interval', true) }),
    });
  }
  if (known === 'CronTriggerTimetable' || known === 'CronDataIntervalTimetable') {
    const allowed = known === 'CronTriggerTimetable' ? ['cron', 'timezone', 'interval', 'run_immediately'] : ['cron', 'timezone'];
    checkKeys(args, allowed, 'schedule.with');
    const cron = requireString(args.cron, 'schedule.with.cron');
    const zone = args.timezone === undefined ? timezone : requireString(args.timezone, 'schedule.with.timezone');
    if (known === 'CronDataIntervalTimetable') return new CronDataIntervalTimetable(cron, { timezone: zone });
    const immediate = args.run_immediately;
    return new CronTriggerTimetable(cron, {
      timezone: zone,
      ...(args.interval === undefined ? {} : { interval: yamlDuration(args.interval, 'schedule.with.interval', true) }),
      ...(immediate === undefined ? {} : {
        runImmediately: typeof immediate === 'boolean' || immediate === null
          ? immediate : durationMs(immediate, 'schedule.with.run_immediately'),
      }),
    });
  }
  if (known === 'DeltaTriggerTimetable' || known === 'DeltaDataIntervalTimetable') {
    checkKeys(args, known === 'DeltaTriggerTimetable' ? ['delta', 'interval'] : ['delta'], 'schedule.with');
    const delta = yamlDuration(args.delta, 'schedule.with.delta', true);
    return known === 'DeltaTriggerTimetable'
      ? new DeltaTriggerTimetable(delta, {
          timezone, ...(args.interval === undefined ? {} : { interval: yamlDuration(args.interval, 'schedule.with.interval', true) }),
        })
      : new DeltaDataIntervalTimetable(delta, { timezone });
  }
  if (known === 'EventsTimetable') {
    checkKeys(args, ['event_dates', 'restrict_to_events', 'presorted', 'description'], 'schedule.with');
    if (!Array.isArray(args.event_dates)) throw new TypeError('schedule.with.event_dates must be a list.');
    return new EventsTimetable(args.event_dates.map((date) => yamlDate(date, timezone, 'event_dates')), {
      ...(args.restrict_to_events === undefined ? {} : { restrictToEvents: args.restrict_to_events as boolean }),
      ...(args.presorted === undefined ? {} : { presorted: args.presorted as boolean }),
      ...(args.description === undefined ? {} : { description: args.description as string }),
    });
  }
  if (known === 'OnceTimetable' || known === 'ContinuousTimetable' || known === 'PartitionedAtRuntime') {
    checkKeys(args, [], 'schedule.with');
    return known === 'OnceTimetable' ? new OnceTimetable() :
      known === 'ContinuousTimetable' ? new ContinuousTimetable() : new PartitionedAtRuntime();
  }
  return deserializeCustomTimetable(uses, args as Readonly<Record<string, JsonValue>>);
}

function checkKeys(value: Readonly<Record<string, unknown>>, allowed: readonly string[], name: string): void {
  const unknown = Object.keys(value).filter((key) => !allowed.includes(key));
  if (unknown.length > 0) throw new Error(name + ' contains unsupported arguments ' + unknown.join(', ') + '.');
}

function rejectMarkers(value: unknown, name: string): void {
  if (Array.isArray(value)) {
    for (const item of value) rejectMarkers(item, name);
  } else if (isRecord(value)) {
    for (const [key, item] of Object.entries(value)) {
      if (markerNames.has(key)) throw new Error('Value marker "' + key + '" is only available under with or run, not ' + name + '.');
      rejectMarkers(item, name);
    }
  }
}

function requireString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.length === 0) throw new TypeError(name + ' must be a non-empty string.');
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
