import { NEVER_EXPIRE } from './types.js';
import type {
  ConnectionResult,
  AssetStateStore,
  AssetStateStoreTarget,
  GetXComOpts,
  SetXComOpts,
  TaskClient,
  TaskStateStoreSetOptions,
} from './types.js';
import type { JsonValue } from './triggers.js';
import { cloneJsonValue } from './triggers.js';
import { normalizeExternalTaskStateQuery } from './external-task-states.js';
import type { ExternalTaskStateQuery, ExternalTaskStateSnapshot } from './external-task-states.js';
import { normalizeDagRunIdentity, normalizeDagRunState, normalizeTriggerDagRunRequest } from './trigger-dag-run-types.js';
import type { DagRunIdentity, TriggerDagRunRequest, TriggerDagRunResult } from './trigger-dag-run-types.js';
import type { DagRunState } from './types.js';
import { getAirflowConfigBoolean } from './config.js';
import { validateTeamName } from './team-ownership.js';
import {
  ConnectionNotFoundError,
  VariableNotFoundError,
} from './error-definitions.js';


export interface TaskClientXComScope {
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
}

export interface TaskClientGetXComRequest {
  readonly key: string;
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number | null;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly includePriorDates: boolean;
}

export interface TaskClientSetXComRequest {
  readonly key: string;
  readonly value: JsonValue;
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
}

export interface TaskClientXComAccess {
  readonly scope: TaskClientXComScope;
  getXCom(request: TaskClientGetXComRequest): Promise<unknown | null>;
  setXCom(request: TaskClientSetXComRequest): Promise<void>;
}

export type AssetStateStoreIdentifier =
  | Readonly<{ kind: 'name'; value: string }>
  | Readonly<{ kind: 'uri'; value: string }>;

export interface TaskClientStateStoreRead {
  readonly exists: boolean;
  readonly value: unknown;
}

export interface TaskClientRuntime {
  getVariable(key: string): Promise<string | null>;
  setVariable(key: string, value: string, description?: string | null): Promise<void>;
  deleteVariable(key: string): Promise<void>;
  getConnection(connId: string): Promise<ConnectionResult | null>;
  getExternalTaskStates?(query: ExternalTaskStateQuery): Promise<ExternalTaskStateSnapshot>;
  triggerDagRun?(request: TriggerDagRunRequest): Promise<TriggerDagRunResult>;
  getDagRunState?(identity: DagRunIdentity): Promise<DagRunState | null>;
  getXCom?(request: TaskClientGetXComRequest): Promise<unknown | null>;
  setXCom?(request: TaskClientSetXComRequest): Promise<void>;
  getTaskStateStoreValue(scope: TaskClientXComScope, key: string): Promise<TaskClientStateStoreRead>;
  hasTaskStateStoreValue?(scope: TaskClientXComScope, key: string): Promise<boolean>;
  setTaskStateStoreValue(
    scope: TaskClientXComScope,
    key: string,
    value: unknown,
    expiresAt: string | null | 'default',
  ): Promise<void>;
  deleteTaskStateStoreValue(scope: TaskClientXComScope, key: string): Promise<void>;
  clearTaskStateStore(scope: TaskClientXComScope): Promise<void>;
  getAssetStateStoreValue(
    scope: TaskClientXComScope,
    asset: AssetStateStoreIdentifier,
    key: string,
  ): Promise<TaskClientStateStoreRead>;
  hasAssetStateStoreValue?(
    scope: TaskClientXComScope,
    asset: AssetStateStoreIdentifier,
    key: string,
  ): Promise<boolean>;
  setAssetStateStoreValue(scope: TaskClientXComScope, asset: AssetStateStoreIdentifier, key: string, value: unknown): Promise<void>;
  deleteAssetStateStoreValue(scope: TaskClientXComScope, asset: AssetStateStoreIdentifier, key: string): Promise<void>;
  clearAssetStateStore(scope: TaskClientXComScope, asset: AssetStateStoreIdentifier): Promise<void>;
}

export { VariableNotFoundError } from './error-definitions.js';

export { ConnectionNotFoundError } from './error-definitions.js';

export function createTaskClient(
  runtime?: TaskClientRuntime,
  environment: NodeJS.ProcessEnv = process.env,
  xcomAccess?: TaskClientXComAccess,
  onResourceRead?: (resource: { readonly kind: 'variable'; readonly key: string; readonly value: string } |
    { readonly kind: 'connection'; readonly value: ConnectionResult }) => void,
): TaskClient {
  const taskStateStore = Object.freeze({
    async get<T = unknown>(key: string): Promise<T | null> {
      validateTaskStateStoreKey(key);
      if (runtime === undefined) {
        throw new Error('Reading task state requires a task-scoped runtime.');
      }
      const entry = await runtime.getTaskStateStoreValue(getXComScope(xcomAccess), key);
      return entry.exists ? entry.value as T : null;
    },
    async has(key: string): Promise<boolean> {
      validateTaskStateStoreKey(key);
      if (runtime === undefined) {
        throw new Error('Reading task state requires a task-scoped runtime.');
      }
      const scope = getXComScope(xcomAccess);
      if (runtime.hasTaskStateStoreValue !== undefined) {
        return await runtime.hasTaskStateStoreValue(scope, key);
      }
      return (await runtime.getTaskStateStoreValue(scope, key)).exists;
    },
    async set(key: string, value: unknown, options: TaskStateStoreSetOptions = {}): Promise<void> {
      validateTaskStateStoreKey(key);
      const clonedValue = cloneJsonValue(value, 'Task state store value');
      if (runtime === undefined) {
        throw new Error('Writing task state requires a task-scoped runtime.');
      }
      await runtime.setTaskStateStoreValue(
        getXComScope(xcomAccess),
        key,
        clonedValue,
        resolveTaskStateStoreExpiry(options.retention),
      );
    },
    async delete(key: string): Promise<void> {
      validateTaskStateStoreKey(key);
      if (runtime === undefined) {
        throw new Error('Deleting task state requires a task-scoped runtime.');
      }
      await runtime.deleteTaskStateStoreValue(getXComScope(xcomAccess), key);
    },
    async clear(): Promise<void> {
      if (runtime === undefined) {
        throw new Error('Clearing task state requires a task-scoped runtime.');
      }
      await runtime.clearTaskStateStore(getXComScope(xcomAccess));
    },
  });
  const assetStateStore: AssetStateStore = Object.freeze({
    async get<T = unknown>(asset: AssetStateStoreTarget, key: string, defaultValue?: T): Promise<T | null> {
      validateAssetStateStoreTarget(asset);
      validateAssetStateStoreKey(key);
      if (runtime === undefined) {
        throw new Error('Reading asset state requires a task-scoped runtime.');
      }
      const entry = await runtime.getAssetStateStoreValue(
        getXComScope(xcomAccess),
        getAssetStateStoreIdentifier(asset),
        key,
      );
      return entry.exists ? entry.value as T : defaultValue ?? null;
    },
    async has(asset: AssetStateStoreTarget, key: string): Promise<boolean> {
      validateAssetStateStoreTarget(asset);
      validateAssetStateStoreKey(key);
      if (runtime === undefined) {
        throw new Error('Reading asset state requires a task-scoped runtime.');
      }
      const scope = getXComScope(xcomAccess);
      const identifier = getAssetStateStoreIdentifier(asset);
      if (runtime.hasAssetStateStoreValue !== undefined) {
        return await runtime.hasAssetStateStoreValue(scope, identifier, key);
      }
      return (await runtime.getAssetStateStoreValue(scope, identifier, key)).exists;
    },
    async set(asset: AssetStateStoreTarget, key: string, value: JsonValue): Promise<void> {
      validateAssetStateStoreTarget(asset);
      validateAssetStateStoreKey(key);
      const clonedValue = cloneJsonValue(value, 'Asset state store value');
      if (runtime === undefined) {
        throw new Error('Writing asset state requires a task-scoped runtime.');
      }
      await runtime.setAssetStateStoreValue(
        getXComScope(xcomAccess),
        getAssetStateStoreIdentifier(asset),
        key,
        clonedValue,
      );
    },
    async delete(asset: AssetStateStoreTarget, key: string): Promise<void> {
      validateAssetStateStoreTarget(asset);
      validateAssetStateStoreKey(key);
      if (runtime === undefined) {
        throw new Error('Deleting asset state requires a task-scoped runtime.');
      }
      await runtime.deleteAssetStateStoreValue(getXComScope(xcomAccess), getAssetStateStoreIdentifier(asset), key);
    },
    async clear(asset: AssetStateStoreTarget): Promise<void> {
      validateAssetStateStoreTarget(asset);
      if (runtime === undefined) {
        throw new Error('Clearing asset state requires a task-scoped runtime.');
      }
      await runtime.clearAssetStateStore(getXComScope(xcomAccess), getAssetStateStoreIdentifier(asset));
    },
  });
  return Object.freeze({
    async getVariable(key: string): Promise<string | null> {
      validateResourceId(key, 'Variable key');
      const value = runtime === undefined ? getVariableFromEnvironment(key, environment) ?? null : await runtime.getVariable(key);
      if (value !== null) onResourceRead?.({ kind: 'variable', key, value });
      return value;
    },
    async getVariableOrThrow(key: string): Promise<string> {
      const value = await this.getVariable(key);
      if (value === null) {
        throw new VariableNotFoundError(key);
      }
      return value;
    },
    async setVariable(key: string, value: string, description?: string | null): Promise<void> {
      validateResourceId(key, 'Variable key');
      if (typeof value !== 'string') {
        throw new TypeError('Airflow variable values must be strings.');
      }
      if (runtime === undefined) {
        throw new Error('Setting an Airflow variable requires a metadata-backed task runtime.');
      }
      await runtime.setVariable(key, value, description);
    },
    async deleteVariable(key: string): Promise<void> {
      validateResourceId(key, 'Variable key');
      if (runtime === undefined) {
        throw new Error('Deleting an Airflow variable requires a metadata-backed task runtime.');
      }
      await runtime.deleteVariable(key);
    },
    async getConnection(connId: string): Promise<ConnectionResult | null> {
      validateResourceId(connId, 'Connection ID');
      const value = runtime === undefined ? getConnectionFromEnvironment(connId, environment) : await runtime.getConnection(connId);
      if (value !== null) onResourceRead?.({ kind: 'connection', value });
      return value;
    },
    async getConnectionOrThrow(connId: string): Promise<ConnectionResult> {
      const connection = await this.getConnection(connId);
      if (connection === null) {
        throw new ConnectionNotFoundError(connId);
      }
      return connection;
    },
    async getExternalTaskStates(query: ExternalTaskStateQuery): Promise<ExternalTaskStateSnapshot> {
      const normalized = normalizeExternalTaskStateQuery(query);
      if (runtime?.getExternalTaskStates === undefined) {
        throw new Error('Reading external task states requires a metadata-backed task runtime.');
      }
      return await runtime.getExternalTaskStates(normalized);
    },
    async triggerDagRun(request: TriggerDagRunRequest): Promise<TriggerDagRunResult> {
      const normalized = normalizeTriggerDagRunRequest(request);
      if (runtime?.triggerDagRun === undefined) throw new Error('Triggering a DAG requires a metadata-backed task runtime.');
      return await runtime.triggerDagRun(normalized);
    },
    async getDagRunState(identity: DagRunIdentity): Promise<DagRunState | null> {
      const normalized = normalizeDagRunIdentity(identity);
      if (runtime?.getDagRunState === undefined) throw new Error('Reading a DAG run requires a metadata-backed task runtime.');
      return normalizeDagRunState(await runtime.getDagRunState(normalized));
    },
    async getXCom<T = unknown>(options: GetXComOpts): Promise<T | null> {
      const request = normalizeGetXComRequest(options, xcomAccess);
      const getXCom = xcomAccess?.getXCom ?? runtime?.getXCom;
      if (getXCom === undefined) {
        throw new Error('Reading an XCom requires a task-scoped runtime.');
      }
      return await getXCom(request) as T | null;
    },
    async setXCom(options: SetXComOpts): Promise<void> {
      const request = normalizeSetXComRequest(options, xcomAccess);
      const setXCom = xcomAccess?.setXCom ?? runtime?.setXCom;
      if (setXCom === undefined) {
        throw new Error('Writing an XCom requires a task-scoped runtime.');
      }
      await setXCom(request);
    },
    assetStateStore,
    taskStateStore,
  });
}

function getAssetStateStoreIdentifier(asset: AssetStateStoreTarget): AssetStateStoreIdentifier {
  if (typeof asset === 'string') {
    return Object.freeze({ kind: 'uri', value: asset });
  }
  if (typeof asset.name === 'string' && asset.name.length > 0) {
    return Object.freeze({ kind: 'name', value: asset.name });
  }
  if (typeof asset.uri === 'string') {
    return Object.freeze({ kind: 'uri', value: asset.uri });
  }
  throw new TypeError('Asset state store target must include a name or URI.');
}

function validateAssetStateStoreTarget(asset: AssetStateStoreTarget): void {
  const identifier = getAssetStateStoreIdentifier(asset);
  if (identifier.value.trim().length === 0 || identifier.value.length > 2_000) {
    throw new TypeError(`Asset state store target ${identifier.kind} must be a non-empty string of at most 2,000 characters.`);
  }
}

function validateAssetStateStoreKey(key: string): void {
  if (typeof key !== 'string' || key.length === 0 || Array.from(key).length > 512) {
    throw new TypeError('Asset state store keys must contain 1 through 512 characters.');
  }
}

function validateTaskStateStoreKey(key: string): void {
  if (typeof key !== 'string') {
    throw new TypeError('Task state store keys must be strings.');
  }
  if (key.length === 0 || key.length > 512) {
    throw new RangeError('Task state store keys must contain 1 through 512 characters.');
  }
}

function resolveTaskStateStoreExpiry(
  retention: number | typeof NEVER_EXPIRE | undefined,
): string | null | 'default' {
  if (retention === undefined) {
    return 'default';
  }
  if (retention === NEVER_EXPIRE) {
    return null;
  }
  if (!Number.isFinite(retention) || retention < 0) {
    throw new RangeError('Task state store retention must be non-negative and finite.');
  }
  const expiresAt = new Date(Date.now() + retention * 1000);
  if (Number.isNaN(expiresAt.getTime()) || expiresAt.getUTCFullYear() > 9999) {
    throw new RangeError('Task state store retention exceeds the supported timestamp range.');
  }
  return expiresAt.toISOString();
}

function normalizeGetXComRequest(
  options: GetXComOpts,
  access: TaskClientXComAccess | undefined,
): TaskClientGetXComRequest {
  if (typeof options !== 'object' || options === null) {
    throw new TypeError('XCom options must be an object.');
  }
  validateXComKey(options.key);
  const scope = getXComScope(access);
  const dagId = options.dagId ?? scope.dagId;
  const runId = options.runId ?? scope.runId;
  const taskId = options.taskId ?? scope.taskId;
  validateResourceId(dagId, 'DAG ID');
  validateResourceId(runId, 'DAG run ID');
  validateResourceId(taskId, 'Task ID');
  const mapIndex = options.mapIndex === undefined ? scope.mapIndex : options.mapIndex;
  if (mapIndex !== null) {
    validateMapIndex(mapIndex);
  }
  if (options.includePriorDates !== undefined && typeof options.includePriorDates !== 'boolean') {
    throw new TypeError('includePriorDates must be a boolean.');
  }
  const regionId = options.regionId === undefined ? scope.regionId ?? null : options.regionId;
  const regionIndex = options.regionIndex === undefined ? scope.regionIndex ?? null : options.regionIndex;
  validateRegionCoordinates(regionId, regionIndex);
  return Object.freeze({
    key: options.key,
    dagId,
    runId,
    taskId,
    mapIndex,
    regionId,
    regionIndex,
    includePriorDates: options.includePriorDates ?? false,
  });
}

function normalizeSetXComRequest(
  options: SetXComOpts,
  access: TaskClientXComAccess | undefined,
): TaskClientSetXComRequest {
  if (typeof options !== 'object' || options === null) {
    throw new TypeError('XCom options must be an object.');
  }
  validateXComKey(options.key);
  const scope = getXComScope(access);
  const dagId = options.dagId ?? scope.dagId;
  const runId = options.runId ?? scope.runId;
  const taskId = options.taskId ?? scope.taskId;
  validateResourceId(dagId, 'DAG ID');
  validateResourceId(runId, 'DAG run ID');
  validateResourceId(taskId, 'Task ID');
  const mapIndex = options.mapIndex == null ? scope.mapIndex : options.mapIndex;
  validateMapIndex(mapIndex);
  const regionId = options.regionId === undefined ? scope.regionId ?? null : options.regionId;
  const regionIndex = options.regionIndex === undefined ? scope.regionIndex ?? null : options.regionIndex;
  validateRegionCoordinates(regionId, regionIndex);
  return Object.freeze({
    key: options.key,
    value: cloneJsonValue(options.value, 'XCom value'),
    dagId,
    runId,
    taskId,
    mapIndex,
    regionId,
    regionIndex,
  });
}

function getXComScope(access: TaskClientXComAccess | undefined): TaskClientXComScope {
  if (access === undefined || !('scope' in access)) {
    throw new Error('Task context is unavailable for this XCom operation.');
  }
  return access.scope;
}

function validateMapIndex(mapIndex: number): void {
  if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
    throw new RangeError('XCom map index must be a safe integer greater than or equal to -1.');
  }
}

function validateRegionCoordinates(regionId: string | null, regionIndex: number | null): void {
  if (regionId === null) {
    if (regionIndex !== null) {
      throw new TypeError('A loop region index requires a region ID.');
    }
    return;
  }
  if (typeof regionId !== 'string' || regionId.length === 0 || regionId.includes('\u001f')) {
    throw new TypeError('Loop region ID must be a non-empty string.');
  }
  if (!Number.isSafeInteger(regionIndex) || (regionIndex ?? 0) < 1) {
    throw new RangeError('Loop region index must be a positive safe integer.');
  }
}

export function getVariableFromEnvironment(
  key: string,
  environment: NodeJS.ProcessEnv = process.env,
  teamName: string | null = null,
): string | undefined {
  validateResourceId(key, 'Variable key');
  return getResourceEnvironmentValue('AIRFLOW_VAR_', key, environment, teamName);
}

export function getConnectionFromEnvironment(
  connId: string,
  environment: NodeJS.ProcessEnv = process.env,
  teamName: string | null = null,
): ConnectionResult | null {
  validateResourceId(connId, 'Connection ID');
  const serialized = getResourceEnvironmentValue('AIRFLOW_CONN_', connId, environment, teamName);
  if (serialized === undefined) {
    return null;
  }
  try {
    const jsonValue: unknown = JSON.parse(serialized);
    if (isConnectionDefinition(jsonValue)) {
      return normalizeConnectionResult(connId, jsonValue);
    }
  } catch {
    // URI values are parsed below.
  }
  try {
    return parseConnectionUri(connId, serialized);
  } catch (error) {
    throw new TypeError(`Airflow connection environment value for "${connId}" is invalid.`, { cause: error });
  }
}

function getResourceEnvironmentValue(
  prefix: string, key: string, environment: NodeJS.ProcessEnv, teamName: string | null,
): string | undefined {
  if (key.includes('___') && (key.startsWith('_') || teamName !== null ||
      getAirflowConfigBoolean('core', 'multi_team') === true)) {
    return undefined;
  }
  if (teamName !== null) {
    validateTeamName(teamName);
    const scoped = environment[prefix + '_' + teamName.toUpperCase() + '___' + key.toUpperCase()];
    if (scoped !== undefined && scoped !== '') return scoped;
  }
  return environment[prefix + key.toUpperCase()];
}

function isConnectionDefinition(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function normalizeConnectionResult(connId: string, value: Record<string, unknown>): ConnectionResult {
  const type = stringField(value, 'conn_type') ?? stringField(value, 'type') ?? 'generic';
  const extra = value.extra;
  if (extra !== undefined && extra !== null && (typeof extra !== 'object' || Array.isArray(extra))) {
    throw new TypeError('Connection extra must be an object or null.');
  }
  return Object.freeze({
    id: connId,
    type,
    description: stringField(value, 'description'),
    host: stringField(value, 'host'),
    schema: stringField(value, 'schema'),
    login: stringField(value, 'login'),
    password: stringField(value, 'password'),
    port: numberField(value, 'port'),
    extra: extra === undefined || extra === null
      ? null
      : Object.freeze(structuredClone(extra as Record<string, unknown>)),
  });
}

function parseConnectionUri(connId: string, serialized: string): ConnectionResult {
  if (/^sqlite:\/\//iu.test(serialized)) {
    const parts = /^sqlite:\/\/([^?#]*)(?:\?([^#]*))?(?:#.*)?$/iu.exec(serialized);
    if (parts === null) {
      throw new TypeError('SQLite connection URI is invalid.');
    }
    const extra = parseConnectionUriExtra(new URLSearchParams(parts[2] ?? ''));
    return Object.freeze({
      id: connId,
      type: 'sqlite',
      description: null,
      host: parts[1] ? decodeURIComponent(parts[1]) : null,
      schema: null,
      login: null,
      password: null,
      port: null,
      extra,
    });
  }
  const uri = new URL(serialized);
  const decodedExtra = parseConnectionUriExtra(uri.searchParams);
  return Object.freeze({
    id: connId,
    type: uri.protocol.slice(0, -1),
    description: null,
    host: uri.hostname || null,
    schema: uri.pathname.length <= 1 ? null : decodeURIComponent(uri.pathname.slice(1)),
    login: uri.username === '' ? null : decodeURIComponent(uri.username),
    password: uri.password === '' ? null : decodeURIComponent(uri.password),
    port: uri.port === '' ? null : Number(uri.port),
    extra: decodedExtra,
  });
}

function parseConnectionUriExtra(parameters: URLSearchParams): Readonly<Record<string, unknown>> | null {
  const extra: Record<string, unknown> = {};
  for (const [key, value] of parameters) {
    if (key !== '__extra__') {
      extra[key] = value;
    }
  }
  const encodedExtra = parameters.get('__extra__');
  const decodedExtra = encodedExtra === null ? extra : JSON.parse(encodedExtra) as unknown;
  if (decodedExtra !== null && (typeof decodedExtra !== 'object' || Array.isArray(decodedExtra))) {
    throw new TypeError('Connection URI extra must decode to an object.');
  }
  return decodedExtra === null ? null : Object.freeze(decodedExtra as Record<string, unknown>);
}

function stringField(value: Record<string, unknown>, key: string): string | null {
  const field = value[key];
  if (field === undefined || field === null || field === '') {
    return null;
  }
  if (typeof field !== 'string') {
    throw new TypeError(`Connection field "${key}" must be a string or null.`);
  }
  return field;
}

function numberField(value: Record<string, unknown>, key: string): number | null {
  const field = value[key];
  if (field === undefined || field === null || field === '') {
    return null;
  }
  if (typeof field !== 'number' || !Number.isSafeInteger(field)) {
    throw new TypeError(`Connection field "${key}" must be an integer or null.`);
  }
  return field;
}

function validateResourceId(value: string, label: string, maxLength = 250): void {
  if (typeof value !== 'string' || value.trim().length === 0 || value.length > maxLength) {
    throw new TypeError(`${label} must contain 1 through ${maxLength} characters.`);
  }
}

function validateXComKey(key: string): void {
  if (typeof key !== 'string' || key.length === 0 || Array.from(key).length > 512) {
    throw new TypeError('XCom key must contain 1 through 512 characters.');
  }
}
