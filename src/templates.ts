import { readFileSync } from 'node:fs';
import { dirname, isAbsolute, relative, resolve, sep } from 'node:path';
import type { Environment } from 'minijinja-js';
import { getAirflowPluginMacros } from './airflow-plugin.js';
import { ConnectionNotFoundError, VariableNotFoundError } from './task-client.js';
import type { Task } from './task.js';
import type { TaskContext } from './types.js';
import { createAirflowMacros } from './template-macros.js';
import { getTaskSecretValues, recordRenderedTaskFields } from './context.js';
import { collectTemplateSecrets, sanitizeRenderedFields } from './rendered-fields.js';
import { rewriteTemplateResourceExpressions } from './template-resource-expressions.js';

interface TaskTemplateRenderer {
  readonly environment: Environment;
  readonly roots: readonly string[];
}

const renderers = new WeakMap<Task<unknown>, Promise<TaskTemplateRenderer>>();
const renderedBashScripts = new WeakSet<TaskContext>();

/** @internal */
export function isRenderedBashScript(context: TaskContext): boolean {
  return renderedBashScripts.has(context);
}

export async function renderTaskArguments(
  task: Task<unknown>,
  context: TaskContext,
  arguments_: Readonly<Record<string, unknown>>,
): Promise<Readonly<Record<string, unknown>>> {
  if (task.templateFields.length === 0) {
    return arguments_;
  }

  const renderer = await getRenderer(task);
  const templateContext = createTemplateContext(task, context, arguments_);
  const templateResources = createTaskTemplateResources(context);
  templateContext.var = templateResources.var;
  templateContext.conn = templateResources.conn;
  Object.assign(templateContext, templateResources.functions);
  const templateFields = new Set(task.templateFields);
  let changed = false;
  const rendered: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(arguments_)) {
    if (!templateFields.has(name)) {
      rendered[name] = value;
      continue;
    }
    changed = true;
    let templateValue = value;
    if ((task.operatorName === 'BashOperator' || task.operatorName === 'BashSensor') &&
        name === 'bashCommand' && typeof value === 'string' &&
        (value.endsWith('.sh') || value.endsWith('.bash'))) {
      const script = loadTemplate(value, renderer.roots);
      if (script === null) throw new Error('Bash template file not found: ' + value);
      templateValue = script;
      renderedBashScripts.add(context);
    }
    rendered[name] = await renderTemplateValue(
      templateValue,
      renderer.environment,
      templateContext,
      task.renderTemplateAsNativeObj,
      makeTemplateName(task, name, renderer.roots),
      templateResources,
    );
  }
  if (changed) {
    const fields = Object.fromEntries(Object.entries(rendered).filter(([name]) => templateFields.has(name)));
    await recordRenderedTaskFields(context, sanitizeRenderedFields(fields, [
      ...templateResources.secrets(), ...getTaskSecretValues(context),
    ]));
  }
  return changed ? Object.freeze(rendered) : arguments_;
}

/** @internal */
export async function createExplicitTaskTemplateRenderer(
  task: Task<unknown>,
  context: TaskContext,
  arguments_: Readonly<Record<string, unknown>>,
): Promise<{
  readonly render: (field: string, source: string) => Promise<unknown>;
  readonly secrets: () => readonly string[];
}> {
  const renderer = await getRenderer(task);
  const templateContext = createTemplateContext(task, context, arguments_);
  const resources = createTaskTemplateResources(context);
  templateContext.var = resources.var;
  templateContext.conn = resources.conn;
  Object.assign(templateContext, resources.functions);
  return {
    render: (field, source) => renderTemplateValue(
      source, renderer.environment, templateContext, task.renderTemplateAsNativeObj,
      makeTemplateName(task, field, renderer.roots), resources,
    ),
    secrets: () => resources.secrets(),
  };
}

export async function renderTaskMapIndexTemplate(
  task: Task<unknown>,
  context: TaskContext,
  arguments_: Readonly<Record<string, unknown>>,
): Promise<string | null> {
  const template = task.mapIndexTemplate;
  if (template === null || context.mapIndex < 0) {
    return null;
  }

  if (task.groupMapping !== null) {
    arguments_ = await task.resolveGroupArguments(arguments_);
  } else if (task.mappingInputs.some((input) => input.expression !== undefined)) {
    arguments_ = await task.resolveMappingArguments(arguments_);
  }
  const renderer = await getRenderer(task);
  const templateContext = createTemplateContext(task, context, arguments_);
  const templateResources = createTaskTemplateResources(context);
  templateContext.var = templateResources.var;
  templateContext.conn = templateResources.conn;
  Object.assign(templateContext, templateResources.functions);
  const rendered = await renderTemplateValue(
    template,
    renderer.environment,
    templateContext,
    false,
    makeTemplateName(task, 'map_index_template', renderer.roots),
    templateResources,
  );
  if (typeof rendered !== 'string' || rendered.length === 0) {
    throw new Error(`Task "${task.taskId}" mapIndexTemplate must render a non-empty string.`);
  }
  return rendered;
}

type TemplateResourceKind = 'variable-value' | 'variable-json' | 'connection';

interface TemplateResourceRequest {
  readonly kind: 'variable' | 'connection';
  readonly key: string;
}

interface TaskTemplateResources {
  readonly var: Readonly<{
    value: Record<string, unknown>;
    json: Record<string, unknown>;
  }>;
  readonly conn: Record<string, unknown>;
  readonly functions: Readonly<Record<string, (key: unknown, fallback?: unknown) => unknown>>;
  resolvePending(): Promise<number>;
  secrets(): readonly string[];
}

const unresolvedTemplateResource = Symbol('airflow-typescript/unresolved-template-resource');

function createTaskTemplateResources(context: TaskContext): TaskTemplateResources {
  const variableValues = new Map<string, string | null>();
  const variableJsonValues = new Map<string, unknown>();
  const connections = new Map<string, Record<string, unknown> | null>();
  const pending = new Map<string, TemplateResourceRequest>();

  const lookup = (
    kind: TemplateResourceKind,
    rawKey: unknown,
    defaultValue: unknown,
    useDefault: boolean,
  ): unknown => {
    const key = rawKey === null || rawKey === undefined ? '' : String(rawKey);
    if (key.length === 0) {
      return defaultValue;
    }
    if (kind === 'connection') {
      if (!connections.has(key)) {
        queueTemplateResourceRequest(pending, 'connection', key);
        return defaultValue;
      }
      const connection = connections.get(key);
      if (connection === null || connection === undefined) {
        if (useDefault) {
          return defaultValue;
        }
        throw new ConnectionNotFoundError(key);
      }
      return connection;
    }
    if (!variableValues.has(key)) {
      queueTemplateResourceRequest(pending, 'variable', key);
      return defaultValue;
    }
    const value = variableValues.get(key);
    if (value === null || value === undefined) {
      if (useDefault) {
        return defaultValue;
      }
      throw new VariableNotFoundError(key);
    }
    if (kind === 'variable-value') {
      return value;
    }
    if (!variableJsonValues.has(key)) {
      variableJsonValues.set(key, JSON.parse(value) as unknown);
    }
    return variableJsonValues.get(key);
  };

  const variableValue = createTemplateResourceAccessor('variable-value', lookup);
  const variableJson = createTemplateResourceAccessor('variable-json', lookup);
  const connectionAccessor = createTemplateResourceAccessor('connection', lookup);

  return Object.freeze({
    var: Object.freeze({ value: variableValue, json: variableJson }),
    conn: connectionAccessor,
    functions: Object.freeze({
      __airflow_var_value: (key: unknown) => lookup('variable-value', key, undefined, false),
      __airflow_var_value_get: (key: unknown, fallback?: unknown) => lookup('variable-value', key, fallback, true),
      __airflow_var_json: (key: unknown) => lookup('variable-json', key, undefined, false),
      __airflow_var_json_get: (key: unknown, fallback?: unknown) => lookup('variable-json', key, fallback, true),
      __airflow_conn: (key: unknown) => lookup('connection', key, undefined, false),
      __airflow_conn_get: (key: unknown, fallback?: unknown) => lookup('connection', key, fallback ?? null, true),
    }),
    secrets: () => collectTemplateSecrets(variableValues.entries(), connections.values()),
    async resolvePending(): Promise<number> {
      const requests = [...pending.values()];
      pending.clear();
      await Promise.all(requests.map(async (request) => {
        if (request.kind === 'variable') {
          variableValues.set(request.key, await context.client.getVariable(request.key));
          return;
        }
        const connection = await context.client.getConnection(request.key);
        connections.set(request.key, connection === null ? null : toTemplateConnection(connection));
      }));
      return requests.length;
    },
  });
}

function queueTemplateResourceRequest(
  pending: Map<string, TemplateResourceRequest>,
  kind: TemplateResourceRequest['kind'],
  key: string,
): void {
  if (pending.size === 0) {
    pending.set(`${kind}\u0000${key}`, Object.freeze({ kind, key }));
  }
}

function createTemplateResourceAccessor(
  kind: TemplateResourceKind,
  lookup: (kind: TemplateResourceKind, key: unknown, defaultValue: unknown, useDefault: boolean) => unknown,
): Record<string, unknown> {
  const target = Object.create(null) as Record<string, unknown>;
  Object.defineProperty(target, 'get', {
    configurable: false,
    enumerable: false,
    writable: false,
    value: (key: unknown, defaultValue?: unknown): unknown =>
      lookup(kind, key, kind === 'connection' && defaultValue === undefined ? null : defaultValue, true),
  });
  return new Proxy(target, {
    get(currentTarget, property, receiver) {
      if (typeof property !== 'string' || Reflect.has(currentTarget, property)) {
        return Reflect.get(currentTarget, property, receiver);
      }
      return lookup(kind, property, undefined, false);
    },
    has(currentTarget, property) {
      if (Reflect.has(currentTarget, property)) {
        return true;
      }
      if (typeof property !== 'string') {
        return false;
      }
      return lookup(kind, property, unresolvedTemplateResource, true) !== unresolvedTemplateResource;
    },
  });
}

function toTemplateConnection(connection: NonNullable<Awaited<ReturnType<TaskContext['client']['getConnection']>>>): Record<string, unknown> {
  const extra = connection.extra ?? Object.freeze({});
  return Object.freeze({
    id: connection.id,
    conn_id: connection.id,
    type: connection.type,
    conn_type: connection.type,
    description: connection.description ?? null,
    host: connection.host,
    login: connection.login,
    password: connection.password,
    schema: connection.schema,
    port: connection.port,
    extra,
    extra_dejson: extra,
  });
}

function getRenderer(task: Task<unknown>): Promise<TaskTemplateRenderer> {
  const cached = renderers.get(task);
  if (cached !== undefined) {
    return cached;
  }

  const pending = (async (): Promise<TaskTemplateRenderer> => {
    const [{ Environment }, { addDateTimeSupport }] = await Promise.all([
      import('minijinja-js'),
      import('minijinja-js/datetime'),
    ]);
    const environment = new Environment();
    environment.enablePyCompat();
    environment.undefinedBehavior = 'lenient';
    environment.setAutoEscapeCallback(() => false);
    addDateTimeSupport(environment);
    environment.addGlobal('TIMEZONE', task.dagTimezone);
    environment.addGlobal('macros', Object.freeze({
      ...createAirflowMacros(task.dagTimezone),
      ...getAirflowPluginMacros(),
    }));
    environment.addFilter('ds', (value: unknown) => formatDate(value, false, task.dagTimezone));
    environment.addFilter('ds_nodash', (value: unknown) => formatDate(value, true, task.dagTimezone));
    environment.addFilter('ts', (value: unknown) => formatTimestamp(value, 'iso', task.dagTimezone));
    environment.addFilter('ts_nodash', (value: unknown) => formatTimestamp(value, 'nodash', task.dagTimezone));
    environment.addFilter('ts_nodash_with_tz', (value: unknown) =>
      formatTimestamp(value, 'nodash_with_tz', task.dagTimezone),
    );
    for (const [name, macro] of Object.entries(task.userDefinedMacros)) {
      environment.addGlobal(name, macro);
    }
    for (const [name, filter] of Object.entries(task.userDefinedFilters)) {
      environment.addFilter(name, filter);
    }

    const roots = await getTemplateSearchPaths(task);
    environment.setPathJoinCallback((name, parent) => {
      if (isAbsolute(name)) {
        return resolve(name);
      }
      const base = isAbsolute(parent) ? dirname(parent) : roots[0] ?? process.cwd();
      return resolve(base, name).split(sep).join('/');
    });
    environment.setLoader((name) => loadTemplate(name, roots));
    return Object.freeze({ environment, roots });
  })();
  renderers.set(task, pending);
  return pending;
}

async function getTemplateSearchPaths(task: Task<unknown>): Promise<readonly string[]> {
  const { getDagTaskSourceDescriptor } = await import('./dag-directory.js');
  const source = getDagTaskSourceDescriptor(task);
  const bundleRoot = source === null
    ? process.cwd()
    : resolve(
        source.bundleCacheDir,
        source.bundleName.replace(/[^A-Za-z0-9_.-]/g, '_'),
        source.bundleVersion,
      );
  const sourceRoot = source?.sourceRoot ?? bundleRoot;
  const configured = task.templateSearchPath ?? [];
  if (configured.length === 0) {
    return Object.freeze([bundleRoot]);
  }

  const roots = configured.map((searchPath) => {
    if (!isAbsolute(searchPath)) {
      return resolve(bundleRoot, searchPath);
    }
    const absolutePath = resolve(searchPath);
    const sourceRelativePath = relative(sourceRoot, absolutePath);
    return source !== null && isWithinPath(sourceRoot, absolutePath)
      ? resolve(bundleRoot, sourceRelativePath)
      : absolutePath;
  });
  return Object.freeze([...new Set(roots)]);
}

function loadTemplate(name: string, roots: readonly string[]): string | null {
  const candidates = isAbsolute(name)
    ? [resolve(name), ...getEquivalentRootCandidates(resolve(name), roots)]
    : roots.map((root) => resolve(root, name));
  for (const candidate of candidates) {
    const root = roots.find((item) => isWithinPath(item, candidate));
    if (root === undefined) {
      continue;
    }
    try {
      return rewriteTemplateResourceExpressions(readFileSync(candidate, 'utf8'));
    } catch (error) {
      if (isMissingFileError(error)) {
        continue;
      }
      throw error;
    }
  }
  return null;
}

function getEquivalentRootCandidates(path: string, roots: readonly string[]): readonly string[] {
  const primaryRoot = roots[0];
  if (primaryRoot === undefined || !isWithinPath(primaryRoot, path)) {
    return Object.freeze([]);
  }
  const rootRelativePath = relative(primaryRoot, path);
  return Object.freeze(roots.slice(1).map((root) => resolve(root, rootRelativePath)));
}

function makeTemplateName(task: Task<unknown>, field: string, roots: readonly string[]): string {
  const root = roots[0] ?? process.cwd();
  const name = [task.taskId, field].map(encodeURIComponent).join('_');
  return resolve(root, `__airflow_task_${name}.j2`);
}

async function renderTemplateValue(
  value: unknown,
  environment: Environment,
  context: Record<string, unknown>,
  native: boolean,
  templateName: string,
  resources: TaskTemplateResources,
): Promise<unknown> {
  if (typeof value === 'string') {
    const source = rewriteTemplateResourceExpressions(value);
    while (true) {
      let rendered: unknown;
      try {
        const expression = getSingleExpression(source);
        if (native && expression !== null) {
          rendered = environment.evalExpr(expression, context);
        } else {
          const renderedString = environment.renderNamedStr(templateName, source, context);
          rendered = native ? parseNativeValue(renderedString) : renderedString;
        }
      } catch (error) {
        if (await resources.resolvePending() > 0) {
          continue;
        }
        throw error;
      }
      if (await resources.resolvePending() > 0) {
        continue;
      }
      return rendered;
    }
  }
  if (Array.isArray(value)) {
    const rendered: unknown[] = [];
    for (const [index, item] of value.entries()) {
      rendered.push(await renderTemplateValue(
        item,
        environment,
        context,
        native,
        `${templateName}_${index}`,
        resources,
      ));
    }
    return Object.freeze(rendered);
  }
  if (isPlainRecord(value)) {
    const rendered: Array<readonly [string, unknown]> = [];
    for (const [key, item] of Object.entries(value)) {
      rendered.push([key, await renderTemplateValue(
        item,
        environment,
        context,
        native,
        `${templateName}_${encodeURIComponent(key)}`,
        resources,
      )]);
    }
    return Object.freeze(Object.fromEntries(rendered));
  }
  return value;
}

function createTemplateContext(
  task: Task<unknown>,
  context: TaskContext,
  taskArguments: Readonly<Record<string, unknown>> = {},
): Record<string, unknown> {
  const xcomPull = (...arguments_: unknown[]): unknown => pullXCom(context, arguments_);
  const taskInstance = Object.freeze({
    ...context.taskInstance,
    dag_id: context.taskInstance.dagId,
    run_id: context.taskInstance.runId,
    task_id: context.taskInstance.taskId,
    try_number: context.taskInstance.tryNumber,
    map_index: context.taskInstance.mapIndex,
    max_tries: Math.max(0, context.taskInstance.maxTries - 1),
    start_date: formatTimestamp(context.taskInstance.startDate, 'iso', task.dagTimezone),
    end_date: formatTimestamp(context.taskInstance.endDate, 'iso', task.dagTimezone),
    duration: context.taskInstance.durationMs === null ? null : context.taskInstance.durationMs / 1_000,
    xcom_pull: xcomPull,
  });
  const dagRun = Object.freeze({
    ...context.dagRun,
    dag_id: context.dagRun.dagId,
    run_id: context.dagRun.runId,
    run_type: context.dagRun.runType,
    logical_date: formatTimestamp(context.dagRun.logicalDate, 'iso', task.dagTimezone),
    partition_key: context.dagRun.partitionKey,
    partition_date: formatTimestamp(context.dagRun.partitionDate, 'iso', task.dagTimezone),
    data_interval_start: formatTimestamp(context.dagRun.dataIntervalStart, 'iso', task.dagTimezone),
    data_interval_end: formatTimestamp(context.dagRun.dataIntervalEnd, 'iso', task.dagTimezone),
    run_after: formatTimestamp(context.dagRun.runAfter, 'iso', task.dagTimezone),
    queued_at: formatTimestamp(context.dagRun.queuedAt, 'iso', task.dagTimezone),
    start_date: formatTimestamp(context.dagRun.startDate, 'iso', task.dagTimezone),
    end_date: formatTimestamp(context.dagRun.endDate, 'iso', task.dagTimezone),
  });
  const logicalDate = context.logicalDate;
  const timestamp = formatTimestamp(logicalDate, 'iso', task.dagTimezone);
  const taskValue = Object.freeze({
    ...taskArguments,
    task_id: task.taskId,
    queue: task.queue,
    pool: context.taskInstance.pool,
    pool_slots: task.poolSlots,
    retries: task.retries,
    priority_weight: task.priorityWeight,
    trigger_rule: task.triggerRule,
    params: Object.freeze({ ...task.dagParams, ...task.params }),
    template_fields: task.templateFields,
    parameters: taskArguments,
    arguments: taskArguments,
  });
  const dagValue = Object.freeze({ dag_id: context.dagId, params: task.dagParams });

  return {
    dag_id: context.dagId,
    run_id: context.runId,
    task_id: context.taskId,
    try_number: context.tryNumber,
    map_index: context.mapIndex,
    task_instance_key_str: context.logicalDate === null
      ? `${context.dagId}__${context.taskId}__${context.runId}`
      : `${context.dagId}__${context.taskId}__${formatDate(context.logicalDate, true, task.dagTimezone)}`,
    task_reschedule_count: context.taskInstance.rescheduleCount ?? 0,
    test_mode: false,
    expanded_ti_count: context.expandedTiCount,
    map_index_template: task.mapIndexTemplate,
    logical_date: timestamp,
    execution_date: timestamp,
    data_interval_start: formatTimestamp(context.dataIntervalStart, 'iso', task.dagTimezone),
    data_interval_end: formatTimestamp(context.dataIntervalEnd, 'iso', task.dagTimezone),
    prev_data_interval_start_success: formatTimestamp(
      context.prevDataIntervalStartSuccess,
      'iso',
      task.dagTimezone,
    ) ?? null,
    prev_data_interval_end_success: formatTimestamp(
      context.prevDataIntervalEndSuccess,
      'iso',
      task.dagTimezone,
    ) ?? null,
    prev_start_date_success: formatTimestamp(context.prevStartDateSuccess, 'iso', task.dagTimezone) ?? null,
    prev_end_date_success: formatTimestamp(context.prevEndDateSuccess, 'iso', task.dagTimezone) ?? null,
    partition_key: context.partitionKey,
    partition_date: formatTimestamp(context.partitionDate, 'iso', task.dagTimezone),
    dag_run: dagRun,
    task_instance: taskInstance,
    ti: taskInstance,
    task: taskValue,
    dag: dagValue,
    inlets: task.inlets,
    outlets: task.outlets,
    outlet_events: context.outletEvents,
    ...(context.loop === undefined ? {} : { loop: context.loop }),
    reason: context.reason ?? null,
    exception: null,
    params: context.params,
    dag_run_conf: context.dagRunConf,
    trigger_event: context.triggerEvent,
    inlet_events: context.inletEvents,
    triggering_asset_events: context.triggeringAssetEvents,
    xcom_pull: xcomPull,
    ds: formatDate(logicalDate, false, task.dagTimezone),
    ds_nodash: formatDate(logicalDate, true, task.dagTimezone),
    ts: timestamp,
    ts_nodash: formatTimestamp(logicalDate, 'nodash', task.dagTimezone),
    ts_nodash_with_tz: formatTimestamp(logicalDate, 'nodash_with_tz', task.dagTimezone),
    ...context.templateVariables,
  };
}

function pullXCom(context: TaskContext, arguments_: readonly unknown[]): unknown {
  let taskIds: unknown = undefined;
  let key: unknown = undefined;
  for (const argument of arguments_) {
    if (isPlainRecord(argument)) {
      taskIds = argument.task_ids ?? argument.task_id ?? taskIds;
      key = argument.key ?? key;
    } else if (taskIds === undefined) {
      taskIds = argument;
    } else if (key === undefined) {
      key = argument;
    }
  }
  const xcomKey = typeof key === 'string' ? key : 'return_value';
  if (Array.isArray(taskIds)) {
    return taskIds.map((taskId) => typeof taskId === 'string' ? context.xcom.pull(taskId, xcomKey) : undefined);
  }
  return context.xcom.pull(typeof taskIds === 'string' ? taskIds : context.taskId, xcomKey);
}

function getSingleExpression(source: string): string | null {
  const trimmed = source.trim();
  const match = /^\{\{\s*-?\s*([\s\S]*?)\s*-?\s*\}\}$/u.exec(trimmed);
  const expression = match?.[1]?.trim() ?? '';
  return expression.length === 0 || expression.includes('{{') || expression.includes('}}')
    ? null
    : expression;
}

function parseNativeValue(value: string): unknown {
  const trimmed = value.trim();
  if (trimmed === 'True') {
    return true;
  }
  if (trimmed === 'False') {
    return false;
  }
  if (trimmed === 'None') {
    return null;
  }
  try {
    return JSON.parse(trimmed) as unknown;
  } catch {
    return value;
  }
}

/** @internal */
export function formatDate(value: unknown, noDash: boolean, timezone: string): string | undefined {
  const date = toDate(value);
  if (date === null) {
    return undefined;
  }
  const parts = getZonedDateParts(date, timezone);
  const day = `${parts.year}-${parts.month}-${parts.day}`;
  return noDash ? day.replaceAll('-', '') : day;
}

function formatTimestamp(
  value: unknown,
  mode: 'iso' | 'nodash' | 'nodash_with_tz' = 'iso',
  timezone = 'UTC',
): string | undefined {
  const date = toDate(value);
  if (date === null) {
    return undefined;
  }
  const parts = getZonedDateParts(date, timezone);
  const day = `${parts.year}-${parts.month}-${parts.day}`;
  const time = `${parts.hour}:${parts.minute}:${parts.second}`;
  if (mode === 'iso') {
    return `${day}T${time}${parts.offset}`;
  }
  const noDashDay = day.replaceAll('-', '');
  const noDashTime = time.replaceAll(':', '');
  return mode === 'nodash'
    ? `${noDashDay}T${noDashTime}`
    : `${noDashDay}T${noDashTime}${parts.offset.replace(':', '')}`;
}

function getZonedDateParts(
  date: Date,
  timezone: string,
): {
  readonly year: string;
  readonly month: string;
  readonly day: string;
  readonly hour: string;
  readonly minute: string;
  readonly second: string;
  readonly offset: string;
} {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: timezone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(date);
  const values = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  const offsetValue = new Intl.DateTimeFormat('en-US', {
    timeZone: timezone,
    timeZoneName: 'shortOffset',
  }).formatToParts(date).find((part) => part.type === 'timeZoneName')?.value ?? 'GMT';
  const offsetMatch = /^GMT(?:(?<sign>[+-])(?<hours>\d{1,2})(?::(?<minutes>\d{2}))?)?$/u
    .exec(offsetValue.replace('−', '-'));
  const sign = offsetMatch?.groups?.sign ?? '+';
  const hours = (offsetMatch?.groups?.hours ?? '0').padStart(2, '0');
  const minutes = (offsetMatch?.groups?.minutes ?? '00').padStart(2, '0');
  return {
    year: values.year ?? '0000',
    month: values.month ?? '01',
    day: values.day ?? '01',
    hour: values.hour ?? '00',
    minute: values.minute ?? '00',
    second: values.second ?? '00',
    offset: `${sign}${hours}:${minutes}`,
  };
}

function toDate(value: unknown): Date | null {
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? null : value;
  }
  if (typeof value !== 'string' && typeof value !== 'number') {
    return null;
  }
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function isWithinPath(root: string, candidate: string): boolean {
  const path = relative(root, candidate);
  return path === '' || (!isAbsolute(path) && path !== '..' && !path.startsWith(`..${sep}`));
}

function isMissingFileError(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error &&
    (error.code === 'ENOENT' || error.code === 'ENOTDIR');
}
