import { bindSqlParameters, splitSqlStatements } from './sql-statements.js';
import type { SqlYamlDialect, SqlYamlParameters } from './sql-statements.js';
import { sensor, Task } from './task.js';
import type { SensorOptions } from './task.js';
import { cloneJsonValue } from './triggers.js';
import type { JsonValue } from './triggers.js';
import type { TaskContext } from './types.js';
import type { YamlDagOperator } from './yaml-dag-registry.js';
import { durationMs } from './yaml-dag-options.js';
import { createPollingSensorTrigger, deferrableSensor } from './deferrable-sensor.js';
import type { ConnectionResult } from './types.js';
import { getDefaultDeferrable } from './config.js';
import { createSqlYamlCheckOperators } from './sql-yaml-checks.js';
import { createSqlYamlInsertOperator } from './sql-yaml-insert.js';

export type { SqlYamlDialect, SqlYamlParameters } from './sql-statements.js';

export interface SqlYamlSession {
  begin(): void | Promise<void>;
  commit(): void | Promise<void>;
  rollback(): void | Promise<void>;
  execute(sql: string, parameters: SqlYamlParameters, fetch: boolean): unknown | Promise<unknown>;
  executeMany?(sql: string, rows: readonly SqlYamlParameters[], signal?: AbortSignal): void | Promise<void>;
  firstCell?(sql: string, parameters: SqlYamlParameters): SqlYamlCell | Promise<SqlYamlCell>;
  firstRow?(sql: string, parameters: SqlYamlParameters): SqlYamlRow | null | Promise<SqlYamlRow | null>;
}

export type SqlYamlRow = readonly {
  readonly value: unknown;
  readonly numericText?: boolean;
  readonly integerText?: boolean;
}[];

export type SqlYamlCell =
  | { readonly found: false }
  | { readonly found: true; readonly value: unknown; readonly numericText?: boolean };

export interface SqlYamlAdapter {
  readonly connectionTypes: readonly string[];
  readonly dialect: SqlYamlDialect;
  withConnection<T>(
    options: {
      readonly connectionId: string;
      readonly connection?: ConnectionResult;
      readonly database: string | null;
      readonly autocommit: boolean;
    },
    action: (session: SqlYamlSession) => Promise<T>,
  ): Promise<T>;
}

const SQL_SENSOR_TRIGGER = 'airflow_typescript.sql_sensor';

export function createSqlYamlDagOperators(
  adapters: readonly SqlYamlAdapter[],
): Readonly<Record<string, YamlDagOperator>> {
  const byType = new Map<string, SqlYamlAdapter>();
  if (!Array.isArray(adapters) || adapters.length === 0) {
    throw new TypeError('At least one SQL YAML adapter is required.');
  }
  for (const adapter of adapters) {
    if (adapter === null || typeof adapter !== 'object' || typeof adapter.withConnection !== 'function' ||
        !['postgres', 'mysql', 'sqlite'].includes(adapter.dialect) ||
        !Array.isArray(adapter.connectionTypes) || adapter.connectionTypes.length === 0) {
      throw new TypeError('Invalid SQL YAML adapter.');
    }
    for (const type of adapter.connectionTypes) {
      if (typeof type !== 'string' || type.trim().length === 0 || byType.has(type.toLowerCase())) {
        throw new TypeError('SQL YAML adapter connection types must be unique and non-empty.');
      }
      byType.set(type.toLowerCase(), adapter);
    }
  }
  const operator: YamlDagOperator = {
    templateFields: ['sql', 'parameters', 'conn_id', 'database', 'hook_params'],
    requiredFields: ['sql', 'conn_id'],
    create(taskId, options, settings) {
      const allowed = ['autocommit', 'split_statements', 'return_last', 'show_return_value_in_logs', 'requires_result_fetch'];
      const unknown = Object.keys(settings).filter((key) => !allowed.includes(key));
      if (unknown.length > 0) throw new TypeError('Unsupported SQL operator arguments: ' + unknown.join(', ') + '.');
      const autocommit = booleanSetting(settings.autocommit, 'autocommit', false);
      const split = booleanSetting(settings.split_statements, 'split_statements', false);
      const returnLast = booleanSetting(settings.return_last, 'return_last', true);
      const logOutput = booleanSetting(settings.show_return_value_in_logs, 'show_return_value_in_logs', false);
      const requiresFetch = booleanSetting(settings.requires_result_fetch, 'requires_result_fetch', false);
      return new Task(taskId, async (context, args) => {
        const sql = args.sql;
        const fetch = options.doXcomPush !== false || requiresFetch;
        const results = await withSqlSession(context, byType, args, split, autocommit, async (session, queries) => {
          const output: JsonValue[] = [];
          for (const query of queries) {
            context.signal?.throwIfAborted();
            const result = await session.execute(query.sql, query.parameters, fetch);
            if (fetch) output.push(normalizeSqlResult(result));
          }
          return output;
        });
        if (!fetch || options.doXcomPush === false) return null;
        const result = typeof sql === 'string' && (returnLast || !split) ? results.at(-1) ?? null : results;
        if (logOutput) console.info(result);
        return result;
      }, { ...options, operatorName: 'SQLExecuteQueryOperator' });
    },
  };
  const sqlSensorTrigger = createPollingSensorTrigger(SQL_SENSOR_TRIGGER, async (client, args, configuration, signal) => {
    if (!isRecord(configuration) || typeof configuration.failOnEmpty !== 'boolean') {
      throw new TypeError('Invalid SQL sensor trigger configuration.');
    }
    return await pokeSqlSensor({ client, signal }, byType, args, configuration.failOnEmpty);
  });
  const sqlSensor: YamlDagOperator = {
    templateFields: ['sql', 'parameters', 'conn_id', 'hook_params'],
    requiredFields: ['sql', 'conn_id'],
    triggerFactories: Object.freeze({ [SQL_SENSOR_TRIGGER]: sqlSensorTrigger }),
    create(taskId, options, settings) {
      const sensorOptions = sqlSensorOptions(settings);
      const failOnEmpty = booleanSetting(settings.fail_on_empty, 'fail_on_empty', false);
      const deferrable = settings.deferrable == null
        ? getDefaultDeferrable() : booleanSetting(settings.deferrable, 'deferrable', false);
      const poke = (context: SqlExecutionContext, args: Readonly<Record<string, unknown>>) =>
        pokeSqlSensor(context, byType, args, failOnEmpty);
      const taskOptions = { ...options, ...sensorOptions, operatorName: 'SqlSensor' };
      if (deferrable && !sensorOptions.silentFail && !sensorOptions.neverFail && !sensorOptions.exponentialBackoff) {
        return deferrableSensor(taskId, poke, taskOptions, SQL_SENSOR_TRIGGER, { failOnEmpty });
      }
      return sensor(taskId, poke, taskOptions);
    },
  };
  const insertRows = createSqlYamlInsertOperator((context, args, autocommit, action) =>
    withSqlConnection(context, byType, args, autocommit, action, false));
  return Object.freeze({
    SQLInsertRowsOperator: insertRows,
    'airflow.providers.common.sql.operators.sql.SQLInsertRowsOperator': insertRows,
    ...createSqlYamlCheckOperators(async (context, args) =>
      await withSqlSession(context, byType, args, false, false, async (session, queries) => {
        const query = queries[0]!;
        if (session.firstRow !== undefined) return await session.firstRow(query.sql, query.parameters);
        const rows = await session.execute(query.sql, query.parameters, true);
        if (rows === null || (Array.isArray(rows) && rows.length === 0)) return null;
        if (!Array.isArray(rows) || !Array.isArray(rows[0])) throw new TypeError('SQL check results must contain row arrays.');
        return (rows[0] as unknown[]).map((value) => ({ value }));
      }), sqlCellTruthy),
    'airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator': operator,
    SQLExecuteQueryOperator: operator,
    'airflow.providers.common.sql.sensors.sql.SqlSensor': sqlSensor,
    SqlSensor: sqlSensor,
  });
}

type BoundSql = ReturnType<typeof bindSqlParameters>;

interface SqlExecutionContext {
  readonly signal?: AbortSignal;
  readonly client: Pick<TaskContext['client'], 'getConnectionOrThrow'>;
}

async function pokeSqlSensor(
  context: SqlExecutionContext,
  adapters: ReadonlyMap<string, SqlYamlAdapter>,
  args: Readonly<Record<string, unknown>>,
  failOnEmpty: boolean,
): Promise<boolean> {
  if (typeof args.sql !== 'string') throw new TypeError('SqlSensor sql must be a string.');
  const cell = await withSqlSession(context, adapters, args, false, false, async (session, queries) => {
    const query = queries[0]!;
    return session.firstCell === undefined
      ? firstCellFromRows(await session.execute(query.sql, query.parameters, true))
      : await session.firstCell(query.sql, query.parameters);
  });
  if (!cell.found) {
    if (failOnEmpty) throw new Error('SQL sensor query returned no rows.');
    return false;
  }
  return sqlCellTruthy(cell.value, cell.numericText ?? false);
}

async function withSqlSession<T>(
  context: SqlExecutionContext,
  adapters: ReadonlyMap<string, SqlYamlAdapter>,
  args: Readonly<Record<string, unknown>>,
  split: boolean,
  autocommit: boolean,
  action: (session: SqlYamlSession, queries: readonly BoundSql[]) => Promise<T>,
): Promise<T> {
  const sql = args.sql;
  if (typeof sql !== 'string' && !Array.isArray(sql)) throw new TypeError('sql must be a string or a list of strings.');
  const parameters = sqlParameters(args.parameters);
  return await withSqlConnection(context, adapters, args, autocommit, async (session, dialect) => {
    const statements = typeof sql === 'string'
      ? split ? splitSqlStatements(sql, dialect) : [sql]
      : sql as unknown[];
    if (statements.length === 0 || statements.some((statement) => typeof statement !== 'string' || statement.trim().length === 0)) {
      throw new TypeError('sql must contain at least one non-empty statement.');
    }
    const queries = (statements as string[]).map((statement) => bindSqlParameters(statement, parameters, dialect));
    return await action(session, queries);
  });
}

async function withSqlConnection<T>(
  context: SqlExecutionContext,
  adapters: ReadonlyMap<string, SqlYamlAdapter>,
  args: Readonly<Record<string, unknown>>,
  autocommit: boolean,
  action: (session: SqlYamlSession, dialect: SqlYamlDialect) => Promise<T>,
  manageTransaction = true,
): Promise<T> {
  const connectionId = requiredString(args.conn_id, 'conn_id');
  const database = args.database == null ? null : requiredString(args.database, 'database');
  if (args.hook_params != null && (!isRecord(args.hook_params) || Object.keys(args.hook_params).length !== 0)) {
    throw new TypeError('SQL YAML operators support only empty hook_params.');
  }
  context.signal?.throwIfAborted();
  const connection = await context.client.getConnectionOrThrow(connectionId);
  const adapter = adapters.get(connection.type.toLowerCase());
  if (adapter === undefined) throw new Error('No SQL YAML adapter is registered for connection type "' + connection.type + '".');
  return await adapter.withConnection({ connectionId, connection, database, autocommit }, async (session) => {
    let transaction = false;
    try {
      context.signal?.throwIfAborted();
      if (manageTransaction && !autocommit) { await session.begin(); transaction = true; }
      const result = await action(session, adapter.dialect);
      context.signal?.throwIfAborted();
      if (transaction) { await session.commit(); transaction = false; }
      return result;
    } catch (error) {
      if (transaction) {
        try { await session.rollback(); } catch { /* Preserve the original error. */ }
      }
      throw error;
    }
  });
}

function sqlSensorOptions(settings: Readonly<Record<string, unknown>>): SensorOptions {
  const allowed = [
    'fail_on_empty', 'deferrable', 'poke_interval', 'timeout', 'mode', 'soft_fail', 'silent_fail', 'never_fail',
    'exponential_backoff', 'max_wait',
  ];
  const unknown = Object.keys(settings).filter((key) => !allowed.includes(key));
  if (unknown.length > 0) throw new TypeError('Unsupported SQL sensor arguments: ' + unknown.join(', ') + '.');
  const mode = settings.mode ?? 'poke';
  if (mode !== 'poke' && mode !== 'reschedule') throw new TypeError('Sensor mode must be poke or reschedule.');
  return {
    mode,
    ...(settings.poke_interval === undefined ? {} : { pokeIntervalMs: durationMs(settings.poke_interval, 'poke_interval') }),
    ...(settings.timeout === undefined ? {} : { timeoutMs: durationMs(settings.timeout, 'timeout') }),
    ...(settings.max_wait == null ? {} : { maxWaitMs: durationMs(settings.max_wait, 'max_wait') }),
    softFail: booleanSetting(settings.soft_fail, 'soft_fail', false),
    silentFail: booleanSetting(settings.silent_fail, 'silent_fail', false),
    neverFail: booleanSetting(settings.never_fail, 'never_fail', false),
    exponentialBackoff: booleanSetting(settings.exponential_backoff, 'exponential_backoff', false),
  };
}

function firstCellFromRows(rows: unknown): SqlYamlCell {
  if (rows === null || (Array.isArray(rows) && rows.length === 0)) return { found: false };
  if (!Array.isArray(rows) || !Array.isArray(rows[0])) throw new TypeError('SQL sensor results must contain row arrays.');
  return { found: true, value: rows[0][0] };
}

function sqlCellTruthy(value: unknown, numericText: boolean): boolean {
  if (value == null) return false;
  if (numericText && typeof value === 'string') {
    return !/^[+-]?(?:0+(?:\.0*)?|\.0+)(?:e[+-]?\d+)?$/iu.test(value);
  }
  if (typeof value === 'boolean') return value;
  if (typeof value === 'number') return value !== 0;
  if (typeof value === 'bigint') return value !== 0n;
  if (typeof value === 'string') return value.length > 0;
  if (value instanceof Uint8Array || Array.isArray(value)) return value.length > 0;
  if (value instanceof Date) return true;
  if (typeof value === 'object') return Object.keys(value).length > 0;
  return true;
}

function booleanSetting(value: unknown, name: string, fallback: boolean): boolean {
  if (value == null) return fallback;
  if (typeof value !== 'boolean') throw new TypeError(name + ' must be a boolean.');
  return value;
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) throw new TypeError(name + ' must be a non-empty string.');
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function sqlParameters(value: unknown): SqlYamlParameters {
  if (value == null) return null;
  const json = cloneJsonValue(value, 'SQL parameters');
  if (!Array.isArray(json) && !isRecord(json)) throw new TypeError('SQL parameters must be a list or an object.');
  if ((Array.isArray(json) && json.length === 0) || (isRecord(json) && Object.keys(json).length === 0)) return null;
  return json as SqlYamlParameters;
}

function normalizeSqlResult(value: unknown, ancestors = new Set<object>()): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'bigint') {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : value.toString();
  }
  if (value instanceof Date) return value.toISOString();
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (typeof value !== 'object' || value === null || ancestors.has(value)) {
    throw new TypeError('SQL results must contain serializable values.');
  }
  ancestors.add(value);
  let result: JsonValue;
  if (Array.isArray(value)) {
    result = value.map((item: unknown) => normalizeSqlResult(item, ancestors));
  } else {
    const prototype = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null) throw new TypeError('Unsupported SQL result value.');
    result = Object.fromEntries(Object.entries(value).map(([key, item]) => [key, normalizeSqlResult(item, ancestors)]));
  }
  ancestors.delete(value);
  return result;
}
