import type { JsonValue } from './triggers.js';
import { ParamValidationError, validateParamValues } from './params.js';
import type { JsonSchema, ParamDefinition } from './params.js';

export interface HITLUser {
  readonly id: string;
  readonly name: string;
}

export interface HITLRequest {
  readonly subject: string;
  readonly options: readonly string[];
  readonly body?: string | null;
  readonly defaults?: readonly string[] | null;
  readonly multiple?: boolean;
  readonly params?: Readonly<Record<string, JsonValue>>;
  readonly assignedUsers?: readonly HITLUser[];
  readonly responseTimeoutMs?: number | null;
}

export interface HITLResponse {
  readonly chosenOptions: readonly string[];
  readonly paramsInput: Readonly<Record<string, JsonValue>>;
  readonly respondedAt: string | null;
  readonly respondedByUser: HITLUser | null;
  readonly timedOut: boolean;
}

export interface HITLResumeResponse {
  readonly requestIndex: number;
  readonly response?: HITLResponse;
  readonly error?: string;
}

export interface HITLResumeEvent {
  readonly kind: 'hitl_resume';
  readonly responses: readonly HITLResumeResponse[];
}

const reservedSerializationKeys = new Set([
  '__classname__', '__version__', '__data__', '__id__', '__cache__', '__type', '__source', '__var',
]);

export function normalizeHITLRequest(value: HITLRequest): HITLRequest {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError('HITL request must be an object.');
  }
  if (typeof value.subject !== 'string' || value.subject.trim().length === 0) {
    throw new TypeError('HITL request subject must not be empty.');
  }
  if (!Array.isArray(value.options) || value.options.length === 0 ||
      value.options.some((option) => typeof option !== 'string' || option.trim().length === 0)) {
    throw new TypeError('HITL request options must be a non-empty list of non-empty strings.');
  }
  const options = [...new Set(value.options)];
  if (options.length !== value.options.length) {
    throw new TypeError('HITL request options must be unique.');
  }
  if (value.body !== undefined && value.body !== null && typeof value.body !== 'string') {
    throw new TypeError('HITL request body must be a string or null.');
  }
  if (value.defaults !== undefined && value.defaults !== null &&
      (!Array.isArray(value.defaults) || value.defaults.some((option) => !options.includes(option)))) {
    throw new TypeError('HITL request defaults must be selected from its options.');
  }
  if (value.multiple !== undefined && typeof value.multiple !== 'boolean') {
    throw new TypeError('HITL request multiple must be a boolean.');
  }
  const responseTimeoutMs = value.responseTimeoutMs ?? null;
  if (responseTimeoutMs !== null && (!Number.isSafeInteger(responseTimeoutMs) || responseTimeoutMs < 1)) {
    throw new RangeError('HITL responseTimeoutMs must be a positive safe integer or null.');
  }
  const params = cloneJsonRecord(value.params ?? {}, 'HITL params');
  const assignedUsers = (value.assignedUsers ?? []).map((user, index) => {
    if (typeof user !== 'object' || user === null ||
        typeof user.id !== 'string' || user.id.length === 0 ||
        typeof user.name !== 'string' || user.name.length === 0) {
      throw new TypeError(`HITL assignedUsers[${index}] must include a non-empty id and name.`);
    }
    return Object.freeze({ id: user.id, name: user.name });
  });
  return Object.freeze({
    subject: value.subject,
    options: Object.freeze(options),
    ...(value.body === undefined ? {} : { body: value.body }),
    ...(value.defaults === undefined ? {} : {
      defaults: value.defaults === null ? null : Object.freeze([...value.defaults]),
    }),
    multiple: value.multiple ?? false,
    params,
    assignedUsers: Object.freeze(assignedUsers),
    responseTimeoutMs,
  });
}

export function isHITLResumeEvent(value: unknown): value is HITLResumeEvent {
  return isPlainRecord(value) && value.kind === 'hitl_resume' && Array.isArray(value.responses);
}

export function isHITLResponse(value: unknown): value is HITLResponse {
  return isPlainRecord(value) && Array.isArray(value.chosenOptions) &&
    isPlainRecord(value.paramsInput) &&
    (typeof value.respondedAt === 'string' || value.respondedAt === null) &&
    (isPlainRecord(value.respondedByUser) || value.respondedByUser === null) &&
    typeof value.timedOut === 'boolean';
}

export function cloneJsonRecord(value: unknown, label: string): Readonly<Record<string, JsonValue>> {
  if (!isPlainRecord(value)) {
    throw new TypeError(`${label} must be a plain JSON object.`);
  }
  const clone = JSON.parse(JSON.stringify(value)) as unknown;
  if (!isPlainRecord(clone)) {
    throw new TypeError(`${label} must be a plain JSON object.`);
  }
  return Object.freeze(clone as Record<string, JsonValue>);
}

export function validateHITLParamsInput(
  params: Readonly<Record<string, JsonValue>>,
  paramsInput: Readonly<Record<string, JsonValue>>,
): void {
  if (Object.keys(params).length === 0 || Object.keys(paramsInput).length === 0) {
    return;
  }
  const declaredKeys = Object.keys(params).sort();
  const submittedKeys = Object.keys(paramsInput).sort();
  if (declaredKeys.length !== submittedKeys.length ||
      declaredKeys.some((key, index) => key !== submittedKeys[index])) {
    throw new ParamValidationError(
      `params_input ${JSON.stringify(submittedKeys)} does not match params ${JSON.stringify(declaredKeys)}.`,
    );
  }
  const definitions: Record<string, ParamDefinition> = Object.create(null) as Record<string, ParamDefinition>;
  for (const [name, specification] of Object.entries(params)) {
    if (isPlainRecord(specification) && isPlainRecord(specification.schema)) {
      definitions[name] = Object.freeze({
        defaultValue: 'value' in specification ? specification.value as JsonValue : null,
        schema: specification.schema as JsonSchema,
      });
    } else {
      definitions[name] = Object.freeze({ defaultValue: specification, schema: Object.freeze({}) });
    }
  }
  validateParamValues(Object.freeze(definitions), paramsInput);
}

export function findHITLReservedSerializationKey(value: unknown, path = 'params_input'): string | null {
  if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index += 1) {
      const found = findHITLReservedSerializationKey(value[index], `${path}[${index}]`);
      if (found !== null) {
        return found;
      }
    }
    return null;
  }
  if (!isPlainRecord(value)) {
    return null;
  }
  for (const [key, nested] of Object.entries(value)) {
    const keyPath = `${path}.${key}`;
    if (reservedSerializationKeys.has(key)) {
      return keyPath;
    }
    const found = findHITLReservedSerializationKey(nested, keyPath);
    if (found !== null) {
      return found;
    }
  }
  return null;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}
