import type { DagVersionInflationCheckLevel } from './runtime-varying-checker.js';
import type { WeightRule } from './types.js';
import { validateTeamName } from './team-ownership.js';

export type DagIgnoreFileSyntax = 'glob' | 'regexp';

export const DAG_MODULE_EXTENSIONS: ReadonlySet<string> = new Set(['.cjs', '.cts', '.js', '.mjs', '.mts', '.ts', '.tsx']);

export function getDagDiscoverySafeMode(): boolean {
  return getAirflowConfigBoolean('core', 'dag_discovery_safe_mode') ?? true;
}

export function getYamlDagsEnabled(): boolean {
  const importer = getYamlDagImporterConfig();
  return getAirflowConfigBoolean('dag_processor', 'yaml_dags') ?? importer !== null;
}

export function getYamlDagExtensions(): ReadonlySet<string> {
  const value = getAirflowConfigEnvironmentValue('dag_processor', 'yaml_dag_extensions');
  const configured = getYamlDagImporterConfig()?.extensions;
  const extensions = value === undefined ? configured ?? ['.yaml', '.yml'] : value.split(',');
  return new Set(normalizeYamlDagExtensions(extensions));
}

function getYamlDagImporterConfig(): { readonly extensions?: readonly string[] } | null {
  const value = getAirflowConfigEnvironmentValue('dag_processor', 'dag_importer_configs')?.trim();
  if (value === undefined || value === '' || value === 'null') return null;
  let configs: unknown;
  try {
    configs = JSON.parse(value);
  } catch (error) {
    throw new TypeError('AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS must be valid JSON.', { cause: error });
  }
  if (!Array.isArray(configs)) throw new TypeError('DAG_IMPORTER_CONFIGS must be a list.');
  let yaml: { readonly extensions?: readonly string[] } | null = null;
  for (const entry of configs) {
    const config = typeof entry === 'string' ? { classpath: entry } : entry;
    if (config === null || typeof config !== 'object' || Array.isArray(config) ||
        typeof config.classpath !== 'string' ||
        Object.keys(config).some((key) => !['classpath', 'extensions', 'kwargs'].includes(key))) {
      throw new TypeError('Each DAG importer config must contain a classpath and optional extensions and kwargs.');
    }
    if (!['airflow.sdk.importers.yaml_importer.YamlDagImporter',
      'airflow.sdk.importers.yaml_importer.importer.YamlDagImporter'].includes(config.classpath)) {
      throw new TypeError('DAG importer "' + config.classpath + '" is not available in this runtime.');
    }
    if (yaml !== null) throw new TypeError('The YAML DAG importer is configured more than once.');
    const kwargs = config.kwargs === undefined ? {} : config.kwargs;
    if (kwargs === null || typeof kwargs !== 'object' || Array.isArray(kwargs) ||
        Object.keys(kwargs).some((key) => key !== 'extensions')) {
      throw new TypeError('The YAML DAG importer accepts an optional extensions argument.');
    }
    const extensions: unknown = config.extensions ?? kwargs.extensions ?? undefined;
    if (extensions !== undefined && (!Array.isArray(extensions) || extensions.some((item) => typeof item !== 'string'))) {
      throw new TypeError('YAML DAG importer extensions must be a list of strings.');
    }
    yaml = extensions === undefined ? {} : { extensions: normalizeYamlDagExtensions(extensions as string[]) };
  }
  return yaml;
}

function normalizeYamlDagExtensions(extensions: readonly string[]): readonly string[] {
  return extensions.map((extension) => {
    const normalized = extension.trim().toLowerCase();
    const withDot = normalized.startsWith('.') ? normalized : '.' + normalized;
    if (!/^\.[a-z0-9_-]+$/.test(withDot) || DAG_MODULE_EXTENSIONS.has(withDot)) {
      throw new TypeError('YAML DAG extensions must be valid file suffixes distinct from DAG module extensions.');
    }
    return withDot;
  });
}

export function getDefaultTaskOwner(): string {
  return getAirflowConfigEnvironmentValue('operators', 'default_owner') ?? 'airflow';
}

export function getDefaultTaskQueue(): string {
  return getAirflowConfigEnvironmentValue('operators', 'default_queue') ?? 'default';
}

export function getDefaultDeferrable(): boolean {
  return getAirflowConfigBoolean('operators', 'default_deferrable') ?? false;
}

export function getDefaultTaskWeightRule(): WeightRule {
  const value = getAirflowConfigEnvironmentValue('core', 'default_task_weight_rule') ?? 'downstream';
  if (value !== 'downstream' && value !== 'upstream' && value !== 'absolute') {
    throw new TypeError('AIRFLOW__CORE__DEFAULT_TASK_WEIGHT_RULE must be downstream, upstream, or absolute.');
  }
  return value;
}

export function getDefaultPoolTaskSlotCount(): number {
  const value = getAirflowConfigEnvironmentValue('core', 'default_pool_task_slot_count')?.trim();
  if (value === undefined || value === '') return 128;
  const slots = Number(value);
  if (!/^-?\d+$/.test(value) || !Number.isSafeInteger(slots) || slots < -1) {
    throw new TypeError('AIRFLOW__CORE__DEFAULT_POOL_TASK_SLOT_COUNT must be -1 or a non-negative safe integer.');
  }
  return slots;
}

export function getDefaultTimezone(): string {
  const configured = getAirflowConfigEnvironmentValue('core', 'default_timezone')?.trim() ?? 'utc';
  const normalized = configured.toLowerCase();
  const timezone = normalized === 'utc' ? 'UTC' : normalized === 'system'
    ? new Intl.DateTimeFormat().resolvedOptions().timeZone ?? 'UTC'
    : configured;
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: timezone }).resolvedOptions();
  } catch (error) {
    throw new TypeError('AIRFLOW__CORE__DEFAULT_TIMEZONE must be utc, system, or an IANA timezone.', { cause: error });
  }
  return timezone;
}

export function getDefaultSensorTimeoutMs(): number {
  const value = getAirflowConfigEnvironmentValue('sensors', 'default_timeout')?.trim();
  if (value === undefined || value === '') return 604_800_000;
  const seconds = Number(value);
  const milliseconds = Math.ceil(seconds * 1_000);
  if (!/^(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(value) ||
      !Number.isFinite(seconds) || seconds < 0 || !Number.isSafeInteger(milliseconds)) {
    throw new TypeError('AIRFLOW__SENSORS__DEFAULT_TIMEOUT must be a non-negative number of seconds.');
  }
  return milliseconds;
}

export function getDagsArePausedAtCreation(): boolean {
  return getAirflowConfigBoolean('core', 'dags_are_paused_at_creation') ?? true;
}

export function getDagIgnoreFileSyntax(): DagIgnoreFileSyntax {
  const value = getAirflowConfigEnvironmentValue('core', 'dag_ignore_file_syntax')?.trim().toLowerCase();
  if (value === undefined || value === 'glob') {
    return 'glob';
  }
  if (value === 'regexp') {
    return value;
  }
  throw new TypeError('AIRFLOW__CORE__DAG_IGNORE_FILE_SYNTAX must be "glob" or "regexp".');
}

export function getDagVersionInflationCheckLevel(): DagVersionInflationCheckLevel {
  const value = getAirflowConfigEnvironmentValue('dag_processor', 'dag_version_inflation_check_level')
    ?.trim()
    .toLowerCase();
  return value === 'off' || value === 'error' ? value : 'warning';
}

export function getAirflowConfigEnvironmentValue(section: string, option: string): string | undefined {
  const normalizedSection = section.toUpperCase().replaceAll('.', '_');
  const normalizedOption = option.toUpperCase().replaceAll('.', '_');
  return process.env[`AIRFLOW__${normalizedSection}__${normalizedOption}`];
}

export function getAirflowTeamConfigEnvironmentValue(team: string, section: string, option: string): string | undefined {
  validateTeamName(team);
  const normalizedSection = section.toUpperCase().replaceAll('.', '_');
  const normalizedOption = option.toUpperCase().replaceAll('.', '_');
  return process.env[`AIRFLOW__${team.toUpperCase()}___${normalizedSection}__${normalizedOption}`];
}

export function getAllowedRunIdPattern(): string {
  return getAirflowConfigEnvironmentValue('scheduler', 'allowed_run_id_pattern')?.trim() ?? '^[A-Za-z0-9_.~:+-]+$';
}

export function getRegexpQueryTimeoutMs(): number {
  const value = getAirflowConfigEnvironmentValue('api', 'regexp_query_timeout')?.trim();
  if (value === undefined || value === '') return 0;
  const seconds = Number(value);
  const milliseconds = Math.ceil(seconds * 1_000);
  if (!Number.isFinite(seconds) || seconds < 0 || !Number.isSafeInteger(milliseconds) || milliseconds > 2_147_483_647) {
    throw new TypeError('AIRFLOW__API__REGEXP_QUERY_TIMEOUT must be a non-negative number of seconds within the supported timeout range.');
  }
  return milliseconds;
}

export function getAirflowConfigBoolean(section: string, option: string): boolean | undefined {
  const value = getAirflowConfigEnvironmentValue(section, option);
  if (value === undefined) {
    return undefined;
  }
  const normalized = value.trim().toLowerCase();
  if (['1', 'yes', 'true', 'on'].includes(normalized)) {
    return true;
  }
  if (['0', 'no', 'false', 'off'].includes(normalized)) {
    return false;
  }
  const configKey = `AIRFLOW__${section.toUpperCase().replaceAll('.', '_')}__${option.toUpperCase().replaceAll('.', '_')}`;
  throw new TypeError(`${configKey} must be a boolean.`);
}

export function getDefaultTaskExecutionTimeoutMs(): number | null {
  const value = getAirflowConfigEnvironmentValue('core', 'default_task_execution_timeout')?.trim();
  if (value === undefined || value.length === 0) {
    return null;
  }
  if (!/^\d+$/.test(value)) {
    throw new TypeError('AIRFLOW__CORE__DEFAULT_TASK_EXECUTION_TIMEOUT must be a non-negative integer number of seconds.');
  }
  const seconds = Number(value);
  if (!Number.isSafeInteger(seconds) || !Number.isSafeInteger(seconds * 1_000)) {
    throw new TypeError('AIRFLOW__CORE__DEFAULT_TASK_EXECUTION_TIMEOUT must be a non-negative integer number of seconds.');
  }
  return seconds * 1_000;
}

export function getKilledTaskCleanupTimeMs(): number {
  const value = getAirflowConfigEnvironmentValue('core', 'killed_task_cleanup_time')?.trim();
  if (value === undefined || value.length === 0) {
    return 60_000;
  }
  if (!/^\d+$/.test(value)) {
    throw new TypeError('AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME must be a non-negative integer number of seconds.');
  }
  const seconds = Number(value);
  if (!Number.isSafeInteger(seconds) || !Number.isSafeInteger(seconds * 1_000)) {
    throw new TypeError('AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME must be a non-negative integer number of seconds.');
  }
  return seconds * 1_000;
}

export function getDefaultTaskRetries(): number {
  return getAirflowCoreNonNegativeInteger('default_task_retries', 0);
}

export function getMaxMapLength(): number {
  return getAirflowCoreNonNegativeInteger('max_map_length', 1024);
}

export function getMaxTemplatedFieldLength(): number {
  return getAirflowCoreNonNegativeInteger('max_templated_field_length', 4096);
}

export function getSensitiveVarConnNames(): readonly string[] {
  return Object.freeze((getAirflowConfigEnvironmentValue('core', 'sensitive_var_conn_names') ?? '')
    .split(',').map((name) => name.trim().toLowerCase()).filter(Boolean));
}

export function getHideSensitiveVarConnFields(): boolean {
  return getAirflowConfigBoolean('core', 'hide_sensitive_var_conn_fields') ?? true;
}

export function getMinLengthMaskedSecret(): number {
  const value = getAirflowConfigEnvironmentValue('logging', 'min_length_masked_secret')?.trim();
  if (value === undefined || value === '') return 5;
  if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value))) {
    throw new TypeError('AIRFLOW__LOGGING__MIN_LENGTH_MASKED_SECRET must be a non-negative safe integer.');
  }
  return Number(value);
}

export function getMaxMappedInstances(): number {
  const value = process.env.AIRFLOW_TS_MAX_MAPPED_INSTANCES?.trim();
  if (value === undefined || value.length === 0) return 1024;
  if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value)) || Number(value) < 1) {
    throw new TypeError('AIRFLOW_TS_MAX_MAPPED_INSTANCES must be a positive safe integer.');
  }
  return Number(value);
}

export function getDefaultMaxConsecutiveFailedDagRuns(): number {
  return getAirflowCoreNonNegativeInteger('max_consecutive_failed_dag_runs_per_dag', 0);
}

export function getDefaultMaxActiveRunsPerDag(): number {
  return getAirflowCorePositiveInteger('max_active_runs_per_dag', 16);
}

export function getDefaultMaxActiveTasksPerDag(): number {
  return getAirflowCorePositiveInteger('max_active_tasks_per_dag', 16);
}

export function getDefaultSchedulerParallelism(): number {
  return getAirflowCorePositiveInteger('parallelism', 32);
}

export function getUseJobSchedule(): boolean {
  return getAirflowConfigBoolean('scheduler', 'use_job_schedule') ?? true;
}

export function getDefaultTaskRetryDelayMs(): number {
  const seconds = getAirflowCoreNonNegativeInteger('default_task_retry_delay', 300);
  if (!Number.isSafeInteger(seconds * 1_000)) {
    throw new TypeError('AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY must be a safe integer number of seconds.');
  }
  return seconds * 1_000;
}

export function getMaxTaskRetryDelayMs(): number {
  const seconds = getAirflowCoreNonNegativeInteger('max_task_retry_delay', 86_400);
  if (!Number.isSafeInteger(seconds * 1_000)) {
    throw new TypeError('AIRFLOW__CORE__MAX_TASK_RETRY_DELAY must be a safe integer number of seconds.');
  }
  return seconds * 1_000;
}

function getAirflowCoreNonNegativeInteger(option: string, defaultValue: number): number {
  const value = getAirflowConfigEnvironmentValue('core', option)?.trim();
  if (value === undefined || value.length === 0) {
    return defaultValue;
  }
  if (!/^\d+$/.test(value)) {
    throw new TypeError(`AIRFLOW__CORE__${option.toUpperCase()} must be a non-negative integer.`);
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) {
    throw new TypeError(`AIRFLOW__CORE__${option.toUpperCase()} must be a non-negative safe integer.`);
  }
  return parsed;
}

function getAirflowCorePositiveInteger(option: string, defaultValue: number): number {
  const value = getAirflowCoreNonNegativeInteger(option, defaultValue);
  if (value < 1) {
    throw new TypeError(`AIRFLOW__CORE__${option.toUpperCase()} must be a positive safe integer.`);
  }
  return value;
}

export function getPendingPartitionedDagRunTimeouts(): Readonly<Record<string, number>> {
  const value = getAirflowConfigEnvironmentValue('scheduler', 'pending_partitioned_dag_run_timeout');
  if (value === undefined) {
    return Object.freeze({});
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    throw new TypeError('AIRFLOW__SCHEDULER__PENDING_PARTITIONED_DAG_RUN_TIMEOUT must be a JSON object.');
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new TypeError('AIRFLOW__SCHEDULER__PENDING_PARTITIONED_DAG_RUN_TIMEOUT must be a JSON object.');
  }
  for (const [dagId, timeout] of Object.entries(parsed)) {
    if (dagId.trim().length === 0 || typeof timeout !== 'number' || !Number.isFinite(timeout) || timeout <= 0) {
      throw new TypeError(
        `Invalid entry for ${JSON.stringify(dagId)} in AIRFLOW__SCHEDULER__PENDING_PARTITIONED_DAG_RUN_TIMEOUT. ` +
          'Expected a nonempty DAG ID and positive finite seconds.',
      );
    }
  }
  return Object.freeze({ ...(parsed as Record<string, number>) });
}

export interface AirflowRuntimeConfigOption {
  readonly key: string;
  readonly value: string;
}

export interface AirflowRuntimeConfigSection {
  readonly name: string;
  readonly options: readonly AirflowRuntimeConfigOption[];
}

export function isAirflowConfigExposed(): boolean {
  const value = getAirflowConfigEnvironmentValue('api', 'expose_config');
  if (value === undefined) {
    return false;
  }
  const normalized = value.trim().toLowerCase();
  if (normalized === 'non-sensitive-only') {
    return true;
  }
  if (['1', 'yes', 'true', 'on'].includes(normalized)) {
    return true;
  }
  if (['0', 'no', 'false', 'off'].includes(normalized)) {
    return false;
  }
  throw new TypeError('AIRFLOW__API__EXPOSE_CONFIG must be a boolean.');
}

export function getAirflowRuntimeConfig(
  apiHost: string,
  apiPort: number,
): readonly AirflowRuntimeConfigSection[] {
  const defaultTaskRetries = getDefaultTaskRetries();
  const defaultTaskRetryDelayMs = getDefaultTaskRetryDelayMs();
  const maxTaskRetryDelayMs = getMaxTaskRetryDelayMs();
  const legacySchedulerInterval = process.env.AIRFLOW_TS_SCHEDULER_INTERVAL_MS;
  const schedulerIdleSleepTime = getAirflowConfigEnvironmentValue(
    'scheduler',
    'scheduler_idle_sleep_time',
  ) ?? (legacySchedulerInterval === undefined
    ? '1'
    : String(Number(legacySchedulerInterval) / 1_000));

  return Object.freeze([
    Object.freeze({
      name: 'api',
      options: Object.freeze([
        Object.freeze({ key: 'expose_config', value: getAirflowConfigEnvironmentValue('api', 'expose_config') ?? 'False' }),
        Object.freeze({ key: 'host', value: apiHost }),
        Object.freeze({ key: 'port', value: String(apiPort) }),
        Object.freeze({ key: 'regexp_query_timeout', value: String(getRegexpQueryTimeoutMs() / 1_000) }),
      ]),
    }),
    Object.freeze({
      name: 'core',
      options: Object.freeze([
        Object.freeze({ key: 'fernet_key', value: '< hidden >' }),
        Object.freeze({ key: 'default_timezone', value: getAirflowConfigEnvironmentValue('core', 'default_timezone') ?? 'utc' }),
        Object.freeze({ key: 'multi_team', value: (getAirflowConfigBoolean('core', 'multi_team') ?? false) ? 'True' : 'False' }),
        Object.freeze({ key: 'executor', value: getAirflowConfigEnvironmentValue('core', 'executor') ?? 'LocalExecutor' }),
        Object.freeze({ key: 'allow_double_dot_in_ids', value: (getAirflowConfigBoolean('core', 'allow_double_dot_in_ids') ?? false) ? 'True' : 'False' }),
        Object.freeze({ key: 'default_pool_task_slot_count', value: String(getDefaultPoolTaskSlotCount()) }),
        Object.freeze({
          key: 'killed_task_cleanup_time',
          value: getAirflowConfigEnvironmentValue('core', 'killed_task_cleanup_time') ?? '60',
        }),
        Object.freeze({
          key: 'default_task_execution_timeout',
          value: getAirflowConfigEnvironmentValue('core', 'default_task_execution_timeout') ?? '',
        }),
        Object.freeze({ key: 'default_task_retries', value: String(defaultTaskRetries) }),
        Object.freeze({ key: 'default_task_weight_rule', value: getDefaultTaskWeightRule() }),
        Object.freeze({ key: 'max_map_length', value: String(getMaxMapLength()) }),
        Object.freeze({ key: 'max_templated_field_length', value: String(getMaxTemplatedFieldLength()) }),
        Object.freeze({ key: 'hide_sensitive_var_conn_fields', value: getHideSensitiveVarConnFields() ? 'True' : 'False' }),
        Object.freeze({ key: 'sensitive_var_conn_names', value: getSensitiveVarConnNames().join(',') }),
        Object.freeze({ key: 'max_active_runs_per_dag', value: String(getDefaultMaxActiveRunsPerDag()) }),
        Object.freeze({ key: 'max_active_tasks_per_dag', value: String(getDefaultMaxActiveTasksPerDag()) }),
        Object.freeze({ key: 'parallelism', value: String(getDefaultSchedulerParallelism()) }),
        Object.freeze({
          key: 'dags_are_paused_at_creation',
          value: getDagsArePausedAtCreation() ? 'True' : 'False',
        }),
        Object.freeze({
          key: 'max_consecutive_failed_dag_runs_per_dag',
          value: String(getDefaultMaxConsecutiveFailedDagRuns()),
        }),
        Object.freeze({ key: 'default_task_retry_delay', value: String(defaultTaskRetryDelayMs / 1_000) }),
        Object.freeze({ key: 'max_task_retry_delay', value: String(maxTaskRetryDelayMs / 1_000) }),
        Object.freeze({ key: 'test_connection', value: getAirflowConfigEnvironmentValue('core', 'test_connection') ?? 'Disabled' }),
        Object.freeze({
          key: 'dag_discovery_safe_mode',
          value: getDagDiscoverySafeMode() ? 'True' : 'False',
        }),
        Object.freeze({ key: 'dag_ignore_file_syntax', value: getDagIgnoreFileSyntax() }),
        Object.freeze({ key: 'rerun_with_latest_version', value: getAirflowConfigEnvironmentValue('core', 'rerun_with_latest_version') ?? 'None' }),
        Object.freeze({ key: 'dag_run_conf_overrides_params', value: getAirflowConfigEnvironmentValue('core', 'dag_run_conf_overrides_params') ?? 'True' }),
      ]),
    }),
    Object.freeze({
      name: 'database',
      options: Object.freeze([
        Object.freeze({ key: 'sql_alchemy_conn', value: '< hidden >' }),
      ]),
    }),
    Object.freeze({
      name: 'logging',
      options: Object.freeze([
        Object.freeze({ key: 'min_length_masked_secret', value: String(getMinLengthMaskedSecret()) }),
      ]),
    }),
    Object.freeze({
      name: 'scheduler',
      options: Object.freeze([
        Object.freeze({ key: 'allowed_run_id_pattern', value: getAllowedRunIdPattern() }),
        Object.freeze({ key: 'catchup_by_default', value: (getAirflowConfigBoolean('scheduler', 'catchup_by_default') ?? false) ? 'True' : 'False' }),
        Object.freeze({ key: 'scheduler_idle_sleep_time', value: schedulerIdleSleepTime }),
        Object.freeze({ key: 'use_job_schedule', value: getUseJobSchedule() ? 'True' : 'False' }),
        Object.freeze({
          key: 'pending_partitioned_dag_run_timeout',
          value: getAirflowConfigEnvironmentValue('scheduler', 'pending_partitioned_dag_run_timeout') ?? '{}',
        }),
      ]),
    }),
    Object.freeze({
      name: 'dag_processor',
      options: Object.freeze([
        Object.freeze({
          key: 'dag_bundle_config_list',
          value: getAirflowConfigEnvironmentValue('dag_processor', 'dag_bundle_config_list') ?? 'None',
        }),
        Object.freeze({
          key: 'dag_version_inflation_check_level',
          value: getDagVersionInflationCheckLevel(),
        }),
        Object.freeze({ key: 'yaml_dags', value: getYamlDagsEnabled() ? 'True' : 'False' }),
        Object.freeze({ key: 'yaml_dag_extensions', value: [...getYamlDagExtensions()].join(',') }),
        Object.freeze({
          key: 'dag_importer_configs',
          value: getAirflowConfigEnvironmentValue('dag_processor', 'dag_importer_configs') ?? 'None',
        }),
      ]),
    }),
    Object.freeze({
      name: 'operators',
      options: Object.freeze([
        Object.freeze({ key: 'default_owner', value: getDefaultTaskOwner() }),
        Object.freeze({ key: 'default_queue', value: getDefaultTaskQueue() }),
        Object.freeze({ key: 'default_deferrable', value: getDefaultDeferrable() ? 'True' : 'False' }),
      ]),
    }),
    Object.freeze({
      name: 'sensors',
      options: Object.freeze([
        Object.freeze({ key: 'default_timeout', value: String(getDefaultSensorTimeoutMs() / 1_000) }),
      ]),
    }),
    Object.freeze({
      name: 'state_store',
      options: Object.freeze([
        Object.freeze({
          key: 'max_value_storage_bytes',
          value: getAirflowConfigEnvironmentValue('state_store', 'max_value_storage_bytes') ?? '65535',
        }),
        Object.freeze({
          key: 'default_retention_days',
          value: getAirflowConfigEnvironmentValue('state_store', 'default_retention_days') ?? '30',
        }),
        Object.freeze({
          key: 'state_cleanup_batch_size',
          value: getAirflowConfigEnvironmentValue('state_store', 'state_cleanup_batch_size') ?? '0',
        }),
        Object.freeze({
          key: 'clear_on_success',
          value: getAirflowConfigEnvironmentValue('state_store', 'clear_on_success') ?? 'False',
        }),
      ]),
    }),
  ]);
}

export function resolveMetadataDatabaseUrl(databaseUrl?: string): string {
  const configured = databaseUrl ??
    getAirflowConfigEnvironmentValue('database', 'sql_alchemy_conn') ??
    process.env.AIRFLOW_TS_DATABASE_URL ??
    'sqlite:./airflow.db';
  return normalizeMetadataDatabaseUrl(configured);
}

export function normalizeMetadataDatabaseUrl(databaseUrl: string): string {
  const sqliteUrl = databaseUrl.match(/^sqlite(?:\+[A-Za-z0-9_.-]+)?:\/\/\/(.*)$/s);
  if (sqliteUrl !== null) {
    const filename = sqliteUrl[1] ?? '';
    if (filename.length === 0) {
      throw new TypeError('SQLite metadata URL must include a database filename.');
    }
    return `sqlite:${filename}`;
  }
  if (/^sqlite(?:\+[A-Za-z0-9_.-]+)?:\/\/$/.test(databaseUrl)) {
    return 'sqlite::memory:';
  }
  if (databaseUrl.startsWith('postgresql+') && databaseUrl.includes('://')) {
    return databaseUrl.replace(/^postgresql\+[^:]+:/, 'postgresql:');
  }
  return databaseUrl;
}

export function resolveApiHost(host?: string): string | undefined {
  return host ??
    getAirflowConfigEnvironmentValue('api', 'host') ??
    process.env.AIRFLOW_TS_API_HOST;
}

export function resolveApiPort(port?: string): string | undefined {
  return port ??
    getAirflowConfigEnvironmentValue('api', 'port') ??
    process.env.AIRFLOW_TS_API_PORT;
}

export function resolveSchedulerPollIntervalMs(pollIntervalMs?: string): number {
  if (pollIntervalMs !== undefined) {
    return Number(pollIntervalMs);
  }
  const airflowIdleSleepSeconds = getAirflowConfigEnvironmentValue('scheduler', 'scheduler_idle_sleep_time');
  if (airflowIdleSleepSeconds !== undefined) {
    const seconds = Number(airflowIdleSleepSeconds);
    if (!Number.isFinite(seconds) || seconds < 0) {
      throw new RangeError('AIRFLOW__SCHEDULER__SCHEDULER_IDLE_SLEEP_TIME must be a non-negative number of seconds.');
    }
    const milliseconds = Math.round(seconds * 1000);
    if (!Number.isSafeInteger(milliseconds)) {
      throw new RangeError('AIRFLOW__SCHEDULER__SCHEDULER_IDLE_SLEEP_TIME is too large.');
    }
    return milliseconds;
  }
  return process.env.AIRFLOW_TS_SCHEDULER_INTERVAL_MS === undefined
    ? 1000
    : Number(process.env.AIRFLOW_TS_SCHEDULER_INTERVAL_MS);
}
