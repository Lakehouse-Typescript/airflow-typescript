import { cloneJsonValue } from '../triggers.js';
import type { JsonValue } from '../triggers.js';
import type { PartitionMapper } from './base.js';

export interface SerializablePartitionMapper extends PartitionMapper {
  serialize(): Readonly<Record<string, JsonValue>>;
}

export type PartitionMapperFactory = (data: Readonly<Record<string, JsonValue>>) => SerializablePartitionMapper;

const factories = new Map<string, PartitionMapperFactory>();

export function registerPartitionMapper(type: string, factory: PartitionMapperFactory): void {
  validateMapperType(type);
  if (typeof factory !== 'function') throw new TypeError('Partition mapper factory must be a function.');
  const existing = factories.get(type);
  if (existing !== undefined && existing !== factory) {
    throw new TypeError(`Partition mapper type "${type}" is already registered.`);
  }
  factories.set(type, factory);
}

export function serializeCustomPartitionMapper(mapper: PartitionMapper): {
  readonly type: 'custom';
  readonly name: string;
  readonly data: Readonly<Record<string, JsonValue>>;
} {
  validateMapperType(mapper.type);
  if (typeof mapper.serialize !== 'function') throw new TypeError('Custom partition mapper must implement serialize().');
  return Object.freeze({ type: 'custom', name: mapper.type, data: cloneMapperData(mapper.serialize()) });
}

export function deserializeCustomPartitionMapper(name: string, data: unknown): SerializablePartitionMapper {
  validateMapperType(name);
  const factory = factories.get(name);
  if (factory === undefined) throw new Error(`Partition mapper type "${name}" is not registered.`);
  const mapper = factory(cloneMapperData(data));
  if (mapper === null || typeof mapper !== 'object' || mapper.type !== name ||
      typeof mapper.serialize !== 'function' || typeof mapper.mapPartitionKey !== 'function') {
    throw new TypeError(`Partition mapper factory "${name}" must return a matching serializable mapper.`);
  }
  return mapper;
}

function cloneMapperData(data: unknown): Readonly<Record<string, JsonValue>> {
  if (data === null || typeof data !== 'object' || Array.isArray(data) ||
      ![Object.prototype, null].includes(Object.getPrototypeOf(data) as object | null)) {
    throw new TypeError('Custom partition mapper data must be a plain JSON object.');
  }
  return cloneJsonValue(data, 'Custom partition mapper data') as Readonly<Record<string, JsonValue>>;
}

function validateMapperType(type: string): void {
  if (typeof type !== 'string' || type.length === 0 || type.length > 250 || !/^[A-Za-z0-9_.-]+$/.test(type)) {
    throw new TypeError('Partition mapper type must be 1–250 characters using letters, numbers, ".", "_" or "-".');
  }
}
