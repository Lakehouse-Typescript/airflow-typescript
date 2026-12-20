import { branch, failTask, Task } from './task.js';
import type { BranchTarget } from './task.js';
import type { SqlYamlRow } from './sql-yaml-operator.js';
import { formatDate } from './templates.js';
import type { TaskContext } from './types.js';
import type { YamlDagOperator } from './yaml-dag-registry.js';

type ReadRow = (
  context: TaskContext,
  arguments_: Readonly<Record<string, unknown>>,
) => Promise<SqlYamlRow | null>;

type CellTruthy = (value: unknown, numericText: boolean) => boolean;

export function createSqlYamlCheckOperators(
  readRow: ReadRow,
  cellTruthy: CellTruthy,
): Readonly<Record<string, YamlDagOperator>> {
  const commonFields = ['sql', 'parameters', 'conn_id', 'database', 'hook_params'];
  const check: YamlDagOperator = {
    templateFields: commonFields,
    requiredFields: ['sql', 'conn_id'],
    create(taskId, options, settings) {
      const retry = checkSettings(settings, []);
      return new Task(taskId, async (context, args) => {
        const row = await readCheckRow(readRow, context, args);
        if (row === null || row.length === 0) return checkFailed(retry, 'SQL check returned no rows.');
        const failed = row.findIndex((cell) => !cellTruthy(cell.value, cell.numericText ?? false));
        if (failed !== -1) checkFailed(retry, 'SQL check failed at column ' + (failed + 1) + '.');
      }, { ...options, operatorName: 'SQLCheckOperator' });
    },
  };
  const valueCheck: YamlDagOperator = {
    templateFields: [...commonFields, 'pass_value'],
    requiredFields: ['sql', 'conn_id', 'pass_value'],
    create(taskId, options, settings) {
      const retry = checkSettings(settings, ['tolerance']);
      const tolerance = settings.tolerance == null ? null : numericValue(settings.tolerance);
      if (settings.tolerance != null && (tolerance === null || tolerance < 0)) {
        throw new TypeError('SQL value check tolerance must be a non-negative number.');
      }
      return new Task(taskId, async (context, args) => {
        const row = await readCheckRow(readRow, context, args);
        if (row === null || row.length === 0) return checkFailed(retry, 'SQL value check returned no rows.');
        const expectedText = pythonScalarString(args.pass_value);
        const expected = numericValue(expectedText);
        const matches = row.every(({ value }) => {
          if (expected === null) return pythonScalarString(value) === expectedText;
          const actual = numericValue(value, true);
          if (actual === null) return false;
          const margin = tolerance === null ? 0 : Math.abs(expected) * tolerance;
          return actual >= expected - margin && actual <= expected + margin;
        });
        if (!matches) checkFailed(retry, 'SQL value check failed.');
      }, { ...options, operatorName: 'SQLValueCheckOperator' });
    },
  };
  const thresholdCheck: YamlDagOperator = {
    templateFields: [...commonFields, 'min_threshold', 'max_threshold'],
    requiredFields: ['sql', 'conn_id', 'min_threshold', 'max_threshold'],
    create(taskId, options, settings) {
      const retry = checkSettings(settings, []);
      return new Task(taskId, async (context, args) => {
        const row = await readCheckRow(readRow, context, args);
        if (row === null || row.length === 0) return checkFailed(retry, 'SQL threshold check returned no rows.');
        const actual = numericValue(row[0]!.value, true);
        const bound = async (value: unknown): Promise<number | null> => {
          const number = numericValue(value);
          if (number !== null) return number;
          if (typeof value !== 'string' || value.trim().length === 0) {
            throw new TypeError('SQL threshold must be a number or a SQL query.');
          }
          const result = await readCheckRow(readRow, context, { ...args, sql: value, parameters: null });
          return result === null || result.length === 0 ? null : numericValue(result[0]!.value, true);
        };
        const lower = await bound(args.min_threshold);
        const upper = await bound(args.max_threshold);
        if (actual === null || lower === null || upper === null || actual < lower || actual > upper) {
          checkFailed(retry, 'SQL threshold check failed.');
        }
      }, { ...options, operatorName: 'SQLThresholdCheckOperator' });
    },
  };
  const tableCheck: YamlDagOperator = {
    templateFields: ['table', 'partition_clause', 'conn_id', 'database', 'hook_params'],
    requiredFields: ['table', 'checks', 'conn_id'],
    create(taskId, options, settings) {
      const retry = checkSettings(settings, ['checks', 'accept_none']);
      const acceptNone = booleanOption(settings.accept_none, 'accept_none', false);
      const checks = Object.entries(requiredMapping(settings.checks, 'checks')).map(([name, definition]) => {
        const check = requiredMapping(definition, 'table check');
        requireKeys(check, ['check_statement', 'partition_clause'], 'table check');
        return {
          name,
          statement: sqlFragment(check.check_statement, 'check_statement'),
          partition: partitionClause(check.partition_clause),
        };
      });
      return new Task(taskId, async (context, args) => {
        const table = sqlFragment(args.table, 'table');
        const partition = partitionClause(args.partition_clause);
        const columns = checks.map((check, index) => {
          const where = whereClause(partition, check.partition);
          return '(SELECT MIN(check_result) FROM (SELECT CASE WHEN ' + check.statement +
            ' THEN 1 ELSE 0 END AS check_result FROM ' + table + where + ') AS check_rows) AS c' + index;
        });
        const row = await readCheckRow(readRow, context, { ...args, sql: 'SELECT ' + columns.join(', '), parameters: null });
        if (row === null || row.length !== checks.length) return checkFailed(retry, 'SQL table check returned no results.');
        const failed = checks.filter((_, index) => {
          const value = row[index]!.value;
          return value == null ? !acceptNone : !sqlCheckBoolean(value);
        });
        if (failed.length > 0) checkFailed(retry, 'SQL table checks failed: ' + failed.map((check) => check.name).join(', ') + '.');
      }, { ...options, operatorName: 'SQLTableCheckOperator' });
    },
  };
  const columnCheck: YamlDagOperator = {
    templateFields: ['table', 'partition_clause', 'conn_id', 'database', 'hook_params'],
    requiredFields: ['table', 'column_mapping', 'conn_id'],
    create(taskId, options, settings) {
      const retry = checkSettings(settings, ['column_mapping', 'accept_none']);
      const acceptNone = booleanOption(settings.accept_none, 'accept_none', true);
      const checks = Object.entries(requiredMapping(settings.column_mapping, 'column_mapping')).flatMap(([column, mapping]) =>
        Object.entries(requiredMapping(mapping, 'column checks')).map(([metric, definition]) => {
          const expression = columnMetric(metric, column);
          const check = columnComparison(definition);
          return { name: column + '.' + metric, expression, ...check };
        }));
      return new Task(taskId, async (context, args) => {
        const table = sqlFragment(args.table, 'table');
        const partition = partitionClause(args.partition_clause);
        const columns = checks.map((check, index) =>
          '(SELECT ' + check.expression + ' FROM ' + table + whereClause(partition, check.partition) + ') AS c' + index);
        const row = await readCheckRow(readRow, context, { ...args, sql: 'SELECT ' + columns.join(', '), parameters: null });
        if (row === null || row.length !== checks.length) return checkFailed(retry, 'SQL column check returned no results.');
        const failed = checks.filter((check, index) => {
          const cell = row[index]!;
          const value = cell.value == null && acceptNone ? 0 : comparisonValue(cell.value, cell.numericText ?? false);
          return !matchesColumnCheck(value, check.bounds, check.tolerance);
        });
        if (failed.length > 0) checkFailed(retry, 'SQL column checks failed: ' + failed.map((check) => check.name).join(', ') + '.');
      }, { ...options, operatorName: 'SQLColumnCheckOperator' });
    },
  };
  const intervalCheck: YamlDagOperator = {
    templateFields: ['table', 'date_filter_column', 'conn_id', 'database', 'hook_params'],
    requiredFields: ['table', 'metrics_thresholds', 'conn_id'],
    create(taskId, options, settings, dag) {
      const retry = checkSettings(settings, ['metrics_thresholds', 'days_back', 'ratio_formula', 'ignore_zero']);
      const thresholds = requiredMapping(settings.metrics_thresholds, 'metrics_thresholds');
      const metrics = Object.keys(thresholds).sort().map((name) => {
        const threshold = thresholds[name];
        if (typeof threshold !== 'number' || !Number.isFinite(threshold)) {
          throw new TypeError('Interval check thresholds must be finite numbers.');
        }
        return { name: sqlFragment(name, 'metric'), threshold };
      });
      const daysBack = settings.days_back ?? 7;
      if (typeof daysBack !== 'number' || !Number.isSafeInteger(daysBack)) {
        throw new TypeError('days_back must be an integer.');
      }
      const formula = settings.ratio_formula ?? 'max_over_min';
      if (formula !== 'max_over_min' && formula !== 'relative_diff') {
        throw new TypeError('ratio_formula must be max_over_min or relative_diff.');
      }
      const ignoreZero = booleanOption(settings.ignore_zero, 'ignore_zero', true);
      const timezone = dag?.timezone ?? 'UTC';
      return new Task(taskId, async (context, args) => {
        const date = formatDate(context.logicalDate, false, timezone);
        if (date === undefined) return checkFailed(retry, 'SQL interval check requires a logical date.');
        const referenceDate = new Date(Date.parse(date + 'T00:00:00Z') - Math.abs(daysBack) * 86_400_000);
        if (Number.isNaN(referenceDate.getTime())) throw new RangeError('days_back is outside the supported date range.');
        const table = sqlFragment(args.table, 'table');
        const dateColumn = sqlFragment(args.date_filter_column ?? 'ds', 'date_filter_column');
        const sql = 'SELECT ' + metrics.map((metric) => metric.name).join(', ') +
          ' FROM ' + table + ' WHERE ' + dateColumn + ' = %s';
        const reference = await readCheckRow(readRow, context, {
          ...args, sql, parameters: [referenceDate.toISOString().slice(0, 10)],
        });
        const current = await readCheckRow(readRow, context, { ...args, sql, parameters: [date] });
        if (reference === null || current === null || reference.length !== metrics.length || current.length !== metrics.length) {
          return checkFailed(retry, 'SQL interval check returned no matching rows.');
        }
        const failed = metrics.filter((metric, index) => {
          const past = numericValue(reference[index]!.value, true);
          const present = numericValue(current[index]!.value, true);
          if (past === null || present === null) return true;
          if (past === 0 || present === 0) return !ignoreZero;
          const ratio = formula === 'max_over_min'
            ? Math.max(present, past) / Math.min(present, past)
            : Math.abs(present - past) / past;
          return !Number.isFinite(ratio) || ratio >= metric.threshold;
        });
        if (failed.length > 0) checkFailed(retry, 'SQL interval checks failed: ' + failed.map((metric) => metric.name).join(', ') + '.');
      }, { ...options, operatorName: 'SQLIntervalCheckOperator' });
    },
  };
  const branchOperator: YamlDagOperator = {
    templateFields: [...commonFields, 'follow_task_ids_if_true', 'follow_task_ids_if_false'],
    requiredFields: ['sql', 'follow_task_ids_if_true', 'follow_task_ids_if_false'],
    create(taskId, options, settings) {
      const retry = checkSettings(settings, []);
      return branch(taskId, async (context, args) => {
        const whenTrue = branchTargets(args.follow_task_ids_if_true);
        const whenFalse = branchTargets(args.follow_task_ids_if_false);
        const row = await readCheckRow(readRow, context, { ...args, conn_id: args.conn_id ?? 'default_conn_id' });
        if (row === null || row.length === 0) return checkFailed(retry, 'SQL branch returned no rows.');
        const cell = row[0]!;
        return sqlBranchBoolean(cell.value, cell.numericText ?? false, cell.integerText ?? false) ? whenTrue : whenFalse;
      }, { ...options, operatorName: 'BranchSQLOperator' });
    },
  };
  const prefix = 'airflow.providers.common.sql.operators.sql.';
  return Object.freeze({
    [prefix + 'SQLCheckOperator']: check, SQLCheckOperator: check,
    [prefix + 'SQLValueCheckOperator']: valueCheck, SQLValueCheckOperator: valueCheck,
    [prefix + 'SQLThresholdCheckOperator']: thresholdCheck, SQLThresholdCheckOperator: thresholdCheck,
    [prefix + 'SQLTableCheckOperator']: tableCheck, SQLTableCheckOperator: tableCheck,
    [prefix + 'SQLColumnCheckOperator']: columnCheck, SQLColumnCheckOperator: columnCheck,
    [prefix + 'SQLIntervalCheckOperator']: intervalCheck, SQLIntervalCheckOperator: intervalCheck,
    [prefix + 'BranchSQLOperator']: branchOperator, BranchSQLOperator: branchOperator,
  });
}

async function readCheckRow(
  readRow: ReadRow, context: TaskContext, args: Readonly<Record<string, unknown>>,
): Promise<SqlYamlRow | null> {
  if (typeof args.sql !== 'string') throw new TypeError('SQL check sql must be a string.');
  return await readRow(context, args);
}

function checkSettings(settings: Readonly<Record<string, unknown>>, extra: readonly string[]): boolean {
  const unknown = Object.keys(settings).filter((key) => key !== 'retry_on_failure' && !extra.includes(key));
  if (unknown.length > 0) throw new TypeError('Unsupported SQL check arguments: ' + unknown.join(', ') + '.');
  if (settings.retry_on_failure !== undefined && typeof settings.retry_on_failure !== 'boolean') {
    throw new TypeError('retry_on_failure must be a boolean.');
  }
  return settings.retry_on_failure !== false;
}

function checkFailed(retry: boolean, message: string): never {
  if (!retry) return failTask(message);
  throw new Error(message);
}

function booleanOption(value: unknown, name: string, fallback: boolean): boolean {
  if (value == null) return fallback;
  if (typeof value !== 'boolean') throw new TypeError(name + ' must be a boolean.');
  return value;
}

function requiredMapping(value: unknown, name: string): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value) ||
      Object.keys(value).length === 0 || Object.keys(value).some((key) => key.trim().length === 0)) {
    throw new TypeError(name + ' must be a non-empty mapping.');
  }
  return value as Record<string, unknown>;
}

function requireKeys(value: Record<string, unknown>, allowed: readonly string[], name: string): void {
  const unknown = Object.keys(value).filter((key) => !allowed.includes(key));
  if (unknown.length > 0) throw new TypeError('Unsupported ' + name + ' arguments: ' + unknown.join(', ') + '.');
}

function sqlFragment(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) throw new TypeError(name + ' must be a non-empty string.');
  return value.trim();
}

function partitionClause(value: unknown): string | null {
  if (value == null || value === '') return null;
  const clause = sqlFragment(value, 'partition_clause');
  if (clause.includes(';')) throw new TypeError('partition_clause must be a single SQL expression.');
  return clause;
}

function whereClause(...clauses: readonly (string | null)[]): string {
  const parts = clauses.filter((clause): clause is string => clause !== null);
  return parts.length === 0 ? '' : ' WHERE ' + parts.map((clause) => '(' + clause + ')').join(' AND ');
}

function sqlCheckBoolean(value: unknown): boolean {
  const text = String(value).toLowerCase();
  if (['true', 't', 'yes', 'y', 'on', '1'].includes(text)) return true;
  if (['false', 'f', 'no', 'n', 'off', '0'].includes(text)) return false;
  throw new TypeError('SQL table check returned an invalid boolean.');
}

function branchTargets(value: unknown): BranchTarget {
  const targets = typeof value === 'string' ? [value] : value;
  if (!Array.isArray(targets) || targets.some((target) => typeof target !== 'string' || target.trim().length === 0)) {
    throw new TypeError('SQL branch targets must be a task ID or a list of task IDs.');
  }
  return typeof value === 'string' ? value : targets as string[];
}

function sqlBranchBoolean(value: unknown, numericText: boolean, integerText: boolean): boolean {
  if (integerText && typeof value === 'string' && /^[+-]?\d+$/u.test(value)) return BigInt(value) !== 0n;
  if (numericText && !integerText) throw new TypeError('SQL branch must return a boolean, integer, or boolean string.');
  if (typeof value === 'boolean') return value;
  if (typeof value === 'bigint') return value !== 0n;
  if (typeof value === 'number' && Number.isInteger(value)) return value !== 0;
  if (typeof value === 'string') return sqlCheckBoolean(value);
  throw new TypeError('SQL branch must return a boolean, integer, or boolean string.');
}

function columnMetric(metric: string, column: string): string {
  const name = sqlFragment(column, 'column');
  switch (metric) {
    case 'null_check': return 'SUM(CASE WHEN ' + name + ' IS NULL THEN 1 ELSE 0 END)';
    case 'distinct_check': return 'COUNT(DISTINCT ' + name + ')';
    case 'unique_check': return 'COUNT(' + name + ') - COUNT(DISTINCT ' + name + ')';
    case 'min': return 'MIN(' + name + ')';
    case 'max': return 'MAX(' + name + ')';
    default: throw new TypeError('Unsupported SQL column check "' + metric + '".');
  }
}

interface ColumnComparison {
  readonly bounds: Readonly<Record<string, unknown>>;
  readonly tolerance: number | null;
  readonly partition: string | null;
}

function columnComparison(value: unknown): ColumnComparison {
  const bounds = requiredMapping(value, 'column check');
  const comparisons = ['equal_to', 'greater_than', 'geq_to', 'less_than', 'leq_to'];
  requireKeys(bounds, [...comparisons, 'tolerance', 'partition_clause'], 'column check');
  const present = comparisons.filter((key) => Object.hasOwn(bounds, key));
  if (present.length === 0 || (present.includes('equal_to') && present.length > 1) ||
      (present.includes('greater_than') && present.includes('geq_to')) ||
      (present.includes('less_than') && present.includes('leq_to'))) {
    throw new TypeError('Column checks require compatible comparison bounds.');
  }
  const lower = present.includes('greater_than') ? 'greater_than' : present.includes('geq_to') ? 'geq_to' : null;
  const upper = present.includes('less_than') ? 'less_than' : present.includes('leq_to') ? 'leq_to' : null;
  if (lower !== null && upper !== null) {
    const order = compareValues(bounds[lower], bounds[upper]);
    if (order === null || order > 0 || (order === 0 && (lower === 'greater_than' || upper === 'less_than'))) {
      throw new TypeError('Column check lower bounds must precede upper bounds.');
    }
  }
  const tolerance = bounds.tolerance == null ? null : numericValue(bounds.tolerance);
  if (bounds.tolerance != null && (tolerance === null || tolerance < 0)) {
    throw new TypeError('Column check tolerance must be a non-negative number.');
  }
  if (tolerance !== null && present.some((key) =>
    (typeof bounds[key] !== 'number' && typeof bounds[key] !== 'bigint') || numericValue(bounds[key]) === null)) {
    throw new TypeError('Column check tolerance requires numeric bounds.');
  }
  return { bounds, tolerance, partition: partitionClause(bounds.partition_clause) };
}

function comparisonValue(value: unknown, numericText: boolean): unknown {
  if (!numericText || typeof value !== 'string') return value;
  const trimmed = value.trim();
  if (/^[+-]?\d+$/u.test(trimmed)) return BigInt(trimmed);
  return numericValue(trimmed) ?? value;
}

function compareValues(left: unknown, right: unknown): -1 | 0 | 1 | null {
  if (left === null && right === null) return 0;
  if (left instanceof Date && typeof right === 'string') {
    left = /^\d{4}-\d{2}-\d{2}$/u.test(right) ? left.toISOString().slice(0, 10) : left.toISOString();
  }
  if (left instanceof Date && right instanceof Date) {
    left = left.getTime();
    right = right.getTime();
  }
  if (typeof left === 'boolean') left = Number(left);
  if (typeof right === 'boolean') right = Number(right);
  if ((typeof left === 'number' || typeof left === 'bigint') &&
      (typeof right === 'number' || typeof right === 'bigint')) {
    if ((typeof left === 'number' && !Number.isFinite(left)) || (typeof right === 'number' && !Number.isFinite(right))) return null;
    return left < right ? -1 : left > right ? 1 : 0;
  }
  if (typeof left === 'string' && typeof right === 'string') return left < right ? -1 : left > right ? 1 : 0;
  return null;
}

function matchesColumnCheck(value: unknown, bounds: Readonly<Record<string, unknown>>, tolerance: number | null): boolean {
  const adjusted = (bound: unknown, direction: -1 | 1): unknown => {
    if (tolerance === null) return bound;
    const number = numericValue(bound)!;
    return number + direction * Math.abs(number) * tolerance;
  };
  if (Object.hasOwn(bounds, 'equal_to')) {
    const expected = bounds.equal_to;
    if (tolerance === null) return compareValues(value, expected) === 0;
    const lower = compareValues(value, adjusted(expected, -1));
    const upper = compareValues(value, adjusted(expected, 1));
    return lower !== null && lower >= 0 && upper !== null && upper <= 0;
  }
  if (Object.hasOwn(bounds, 'greater_than') || Object.hasOwn(bounds, 'geq_to')) {
    const inclusive = Object.hasOwn(bounds, 'geq_to');
    const order = compareValues(value, adjusted(bounds[inclusive ? 'geq_to' : 'greater_than'], -1));
    if (order === null || (inclusive ? order < 0 : order <= 0)) return false;
  }
  if (Object.hasOwn(bounds, 'less_than') || Object.hasOwn(bounds, 'leq_to')) {
    const inclusive = Object.hasOwn(bounds, 'leq_to');
    const order = compareValues(value, adjusted(bounds[inclusive ? 'leq_to' : 'less_than'], 1));
    if (order === null || (inclusive ? order > 0 : order >= 0)) return false;
  }
  return true;
}

function numericValue(value: unknown, allowBoolean = false): number | null {
  if (typeof value === 'boolean') return allowBoolean ? Number(value) : null;
  if (typeof value === 'bigint') {
    const converted = Number(value);
    return Number.isFinite(converted) ? converted : null;
  }
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value !== 'string' || !/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/iu.test(value.trim())) return null;
  const converted = Number(value);
  return Number.isFinite(converted) ? converted : null;
}

function pythonScalarString(value: unknown): string {
  if (value == null) return 'None';
  if (typeof value === 'boolean') return value ? 'True' : 'False';
  return String(value);
}
