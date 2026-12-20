import { Ajv2020 } from 'ajv/dist/2020.js';
import type { AnySchema, ErrorObject, ValidateFunction } from 'ajv';
import * as ajvFormats from 'ajv-formats';
import type { JsonValue } from './triggers.js';
import { ParamValidationError } from './error-definitions.js';


export type JsonSchema = Readonly<Record<string, JsonValue>>;

export interface ParamDefinition {
  readonly defaultValue: JsonValue;
  readonly schema: JsonSchema;
}

export type ParamsDefinition = Readonly<Record<string, ParamDefinition>>;
export type ParamsInput = Readonly<Record<string, JsonValue | Param>>;

export class Param {
  readonly defaultValue: JsonValue;
  readonly schema: JsonSchema;

  constructor(defaultValue: JsonValue, schema: JsonSchema = {}) {
    this.defaultValue = freezeJson(cloneJsonValue(defaultValue, 'Param default value'));
    const clonedSchema = cloneJsonValue(schema, 'Param JSON Schema');
    if (clonedSchema === null || Array.isArray(clonedSchema) || typeof clonedSchema !== 'object') {
      throw new TypeError('Param JSON Schema must be an object.');
    }
    this.schema = freezeJson(clonedSchema as JsonSchema);
    Object.freeze(this);
  }
}

export { ParamValidationError } from './error-definitions.js';

const validatorCache = new WeakMap<object, ValidateFunction>();

export function normalizeParams(params: ParamsInput | undefined, label = 'params'): ParamsDefinition {
  if (params === undefined) {
    return Object.freeze({});
  }
  if (params === null || typeof params !== 'object' || Array.isArray(params)) {
    throw new TypeError(`${label} must be an object.`);
  }
  const definitions: Record<string, ParamDefinition> = Object.create(null) as Record<string, ParamDefinition>;
  for (const [name, value] of Object.entries(params)) {
    if (name.trim().length === 0 || name.length > 250) {
      throw new TypeError(`${label} names must be from 1 through 250 characters.`);
    }
    const parameter = value instanceof Param ? value : new Param(value);
    definitions[name] = Object.freeze({
      defaultValue: parameter.defaultValue,
      schema: parameter.schema,
    });
  }
  const normalized = Object.freeze(definitions);
  validateParamValues(normalized, getParamDefaults(normalized));
  return normalized;
}

export function mergeParamDefinitions(...definitions: readonly ParamsDefinition[]): ParamsDefinition {
  const merged: Record<string, ParamDefinition> = Object.create(null) as Record<string, ParamDefinition>;
  for (const params of definitions) {
    for (const [name, definition] of Object.entries(params)) {
      merged[name] = definition;
    }
  }
  return Object.freeze(merged);
}

export function getParamDefaults(definitions: ParamsDefinition): Readonly<Record<string, JsonValue>> {
  const defaults: Record<string, JsonValue> = Object.create(null) as Record<string, JsonValue>;
  for (const [name, definition] of Object.entries(definitions)) {
    defaults[name] = definition.defaultValue;
  }
  return Object.freeze(defaults);
}

export function resolveParamValues(
  definitions: ParamsDefinition,
  overrides: Readonly<Record<string, unknown>> = {},
): Readonly<Record<string, JsonValue>> {
  if (overrides === null || typeof overrides !== 'object' || Array.isArray(overrides)) {
    throw new TypeError('DAG run configuration must be an object.');
  }
  const resolved: Record<string, JsonValue> = Object.assign(Object.create(null), getParamDefaults(definitions)) as Record<string, JsonValue>;
  for (const [name, value] of Object.entries(overrides)) {
    resolved[name] = freezeJson(cloneJsonValue(value, `Param "${name}" override`));
  }
  validateParamValues(definitions, resolved);
  return Object.freeze(resolved);
}

export function validateParamValues(
  definitions: ParamsDefinition,
  values: Readonly<Record<string, unknown>>,
): void {
  for (const [name, definition] of Object.entries(definitions)) {
    const value = Object.hasOwn(values, name) ? values[name] : definition.defaultValue;
    let validator: ValidateFunction;
    try {
      validator = getValidator(definition.schema);
    } catch (error) {
      throw new ParamValidationError(
        `Param "${name}" has an invalid JSON Schema: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
    if (!validator(value)) {
      throw new ParamValidationError(`Param "${name}" is invalid: ${formatValidationErrors(validator.errors ?? [])}`);
    }
  }
}

function getValidator(schema: JsonSchema): ValidateFunction {
  const cached = validatorCache.get(schema);
  if (cached !== undefined) {
    return cached;
  }
  const ajv = new Ajv2020({ allErrors: true, strict: false });
  (ajvFormats.default as unknown as (instance: Ajv2020) => void)(ajv);
  const validator = ajv.compile(schema as AnySchema);
  validatorCache.set(schema, validator);
  return validator;
}

function formatValidationErrors(errors: readonly ErrorObject[]): string {
  return errors.map((error) => {
    const path = error.instancePath.length === 0 ? 'value' : error.instancePath;
    return `${path} ${error.message ?? 'did not match the schema'}`;
  }).join('; ');
}

function cloneJsonValue(value: unknown, label: string): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new TypeError(`${label} must contain only finite JSON numbers.`);
    }
    return value;
  }
  if (Array.isArray(value)) {
    return value.map((item, index) => cloneJsonValue(item, `${label}[${index}]`));
  }
  if (typeof value === 'object' && (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null)) {
    const record: Record<string, JsonValue> = Object.create(null) as Record<string, JsonValue>;
    for (const [key, item] of Object.entries(value)) {
      record[key] = cloneJsonValue(item, `${label}.${key}`);
    }
    return record;
  }
  throw new TypeError(`${label} must be JSON serializable.`);
}

function freezeJson<T extends JsonValue>(value: T): T {
  if (value !== null && typeof value === 'object' && !Object.isFrozen(value)) {
    for (const nested of Object.values(value)) {
      freezeJson(nested);
    }
    Object.freeze(value);
  }
  return value;
}
