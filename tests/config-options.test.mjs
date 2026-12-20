import assert from 'node:assert/strict';
import test from 'node:test';
import {
  getAirflowConfigBoolean, getAirflowTeamConfigEnvironmentValue, getDagIgnoreFileSyntax,
  getDefaultPoolTaskSlotCount, getDefaultSensorTimeoutMs, getDefaultTaskExecutionTimeoutMs,
  getDefaultTaskRetryDelayMs, getDefaultTaskWeightRule, getDefaultTimezone, getKilledTaskCleanupTimeMs,
  getMaxTaskRetryDelayMs, getPendingPartitionedDagRunTimeouts, getRegexpQueryTimeoutMs,
  getYamlDagExtensions, getYamlDagsEnabled, isAirflowConfigExposed, normalizeMetadataDatabaseUrl,
  resolveMetadataDatabaseUrl, resolveSchedulerPollIntervalMs,
} from '../dist/config.js';

function withConfig(settings, run) {
  const previous = Object.fromEntries(Object.keys(settings).map((key) => [key, process.env[key]]));
  const assign = (values) => {
    for (const [key, value] of Object.entries(values)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  };
  try { assign(settings); run(); } finally { assign(previous); }
}

test('YAML importer configuration resolves extensions and validates entries', () => {
  const importer = 'airflow.sdk.importers.yaml_importer.YamlDagImporter';
  const configs = 'AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS';
  const extensions = 'AIRFLOW__DAG_PROCESSOR__YAML_DAG_EXTENSIONS';
  const enabled = 'AIRFLOW__DAG_PROCESSOR__YAML_DAGS';
  withConfig({ [configs]: undefined, [extensions]: undefined, [enabled]: undefined }, () => {
    assert.equal(getYamlDagsEnabled(), false);
    assert.deepEqual([...getYamlDagExtensions()], ['.yaml', '.yml']);
    process.env[configs] = JSON.stringify([{ classpath: importer, kwargs: { extensions: ['YAML', '.dag'] } }]);
    assert.equal(getYamlDagsEnabled(), true);
    assert.deepEqual([...getYamlDagExtensions()], ['.yaml', '.dag']);
    process.env[extensions] = 'yml, .config';
    assert.deepEqual([...getYamlDagExtensions()], ['.yml', '.config']);
    process.env[enabled] = 'off';
    assert.equal(getYamlDagsEnabled(), false);
    for (const value of ['{', '{}', '[null]', JSON.stringify(['unknown.Importer']),
      JSON.stringify([importer, importer]), JSON.stringify([{ classpath: importer, kwargs: { other: 1 } }]),
      JSON.stringify([{ classpath: importer, extensions: [1] }]),
      JSON.stringify([{ classpath: importer, extensions: ['.ts'] }])]) {
      process.env[configs] = value;
      assert.throws(getYamlDagExtensions, TypeError);
    }
    process.env[configs] = JSON.stringify([importer]);
    process.env[extensions] = '.mjs';
    assert.throws(getYamlDagExtensions, /distinct/);
  });
});

test('runtime configuration resolves and validates timeouts, limits and visibility', () => {
  const keys = {
    bool: 'AIRFLOW__CORE__EXAMPLE_FLAG', timezone: 'AIRFLOW__CORE__DEFAULT_TIMEZONE',
    weight: 'AIRFLOW__CORE__DEFAULT_TASK_WEIGHT_RULE', slots: 'AIRFLOW__CORE__DEFAULT_POOL_TASK_SLOT_COUNT',
    execution: 'AIRFLOW__CORE__DEFAULT_TASK_EXECUTION_TIMEOUT', cleanup: 'AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME',
    sensor: 'AIRFLOW__SENSORS__DEFAULT_TIMEOUT', regex: 'AIRFLOW__API__REGEXP_QUERY_TIMEOUT',
    exposure: 'AIRFLOW__API__EXPOSE_CONFIG', ignore: 'AIRFLOW__CORE__DAG_IGNORE_FILE_SYNTAX',
    retries: 'AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY', maxRetry: 'AIRFLOW__CORE__MAX_TASK_RETRY_DELAY',
    pending: 'AIRFLOW__SCHEDULER__PENDING_PARTITIONED_DAG_RUN_TIMEOUT',
    idle: 'AIRFLOW__SCHEDULER__SCHEDULER_IDLE_SLEEP_TIME',
  };
  withConfig(Object.fromEntries(Object.values(keys).map((key) => [key, undefined])), () => {
    const set = (key, value) => { process.env[keys[key]] = value; };
    assert.equal(getAirflowConfigBoolean('core', 'example_flag'), undefined);
    for (const value of ['yes', 'true', '1', 'on']) {
      set('bool', value); assert.equal(getAirflowConfigBoolean('core', 'example_flag'), true);
    }
    for (const value of ['no', 'false', '0', 'off']) {
      set('bool', value); assert.equal(getAirflowConfigBoolean('core', 'example_flag'), false);
    }
    set('bool', 'sometimes'); assert.throws(() => getAirflowConfigBoolean('core', 'example_flag'), /boolean/);
    set('timezone', 'Europe/Berlin'); assert.equal(getDefaultTimezone(), 'Europe/Berlin');
    set('timezone', 'system'); assert.ok(getDefaultTimezone());
    set('timezone', 'invalid/timezone'); assert.throws(getDefaultTimezone, /timezone/);
    set('weight', 'absolute'); assert.equal(getDefaultTaskWeightRule(), 'absolute');
    set('weight', 'other'); assert.throws(getDefaultTaskWeightRule, /downstream/);
    set('slots', '-1'); assert.equal(getDefaultPoolTaskSlotCount(), -1);
    set('slots', '-2'); assert.throws(getDefaultPoolTaskSlotCount, /integer/);
    for (const [key, read] of [['execution', getDefaultTaskExecutionTimeoutMs], ['cleanup', getKilledTaskCleanupTimeMs],
      ['retries', getDefaultTaskRetryDelayMs], ['maxRetry', getMaxTaskRetryDelayMs]]) {
      set(key, '3'); assert.equal(read(), 3000);
      set(key, '-1'); assert.throws(read, TypeError);
      set(key, '9007199254741'); assert.throws(read, /integer number of seconds/);
    }
    set('sensor', '.25'); assert.equal(getDefaultSensorTimeoutMs(), 250);
    set('sensor', 'Infinity'); assert.throws(getDefaultSensorTimeoutMs, /seconds/);
    set('regex', '0.125'); assert.equal(getRegexpQueryTimeoutMs(), 125);
    set('regex', '9999999'); assert.throws(getRegexpQueryTimeoutMs, /timeout/);
    set('exposure', 'non-sensitive-only'); assert.equal(isAirflowConfigExposed(), true);
    set('exposure', 'off'); assert.equal(isAirflowConfigExposed(), false);
    set('exposure', 'invalid'); assert.throws(isAirflowConfigExposed, /boolean/);
    set('ignore', 'regexp'); assert.equal(getDagIgnoreFileSyntax(), 'regexp');
    set('ignore', 'invalid'); assert.throws(getDagIgnoreFileSyntax, /glob/);
    set('pending', '{"daily":1.5}'); assert.deepEqual(getPendingPartitionedDagRunTimeouts(), { daily: 1.5 });
    for (const value of ['{', '[]', '{"":1}', '{"daily":0}', '{"daily":"1"}']) {
      set('pending', value); assert.throws(getPendingPartitionedDagRunTimeouts, TypeError);
    }
    set('idle', '0.25'); assert.equal(resolveSchedulerPollIntervalMs(), 250);
    set('idle', '-1'); assert.throws(resolveSchedulerPollIntervalMs, RangeError);
    set('idle', '1e20'); assert.throws(resolveSchedulerPollIntervalMs, /too large/);
    assert.equal(resolveSchedulerPollIntervalMs('12'), 12);
  });
});

test('database URLs and team settings normalize their supported forms', () => {
  assert.equal(normalizeMetadataDatabaseUrl('sqlite+aiosqlite:///data.db'), 'sqlite:data.db');
  assert.equal(normalizeMetadataDatabaseUrl('sqlite://'), 'sqlite::memory:');
  assert.throws(() => normalizeMetadataDatabaseUrl('sqlite:///'), /filename/);
  assert.equal(normalizeMetadataDatabaseUrl('postgresql+asyncpg://localhost/db'), 'postgresql://localhost/db');
  assert.equal(resolveMetadataDatabaseUrl('sqlite::memory:'), 'sqlite::memory:');
  withConfig({ AIRFLOW__FINANCE___CORE__EXAMPLE: 'value' }, () => {
    assert.equal(getAirflowTeamConfigEnvironmentValue('finance', 'core', 'example'), 'value');
    assert.throws(() => getAirflowTeamConfigEnvironmentValue('Invalid', 'core', 'example'), TypeError);
  });
});
