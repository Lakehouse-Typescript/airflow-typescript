import { cloneJsonValue } from '../triggers.js';
import type { JsonValue } from '../triggers.js';
import type { Timetable } from './types.js';

export interface SerializableTimetable extends Timetable {
  readonly timetableType: string;
  serialize(): Readonly<Record<string, JsonValue>>;
}

export type TimetableFactory = (data: Readonly<Record<string, JsonValue>>) => SerializableTimetable;

const factories = new Map<string, TimetableFactory>();

export function registerTimetable(type: string, factory: TimetableFactory): void {
  validateTimetableType(type);
  if (typeof factory !== 'function') throw new TypeError('Timetable factory must be a function.');
  const existing = factories.get(type);
  if (existing !== undefined && existing !== factory) {
    throw new TypeError(`Timetable type "${type}" is already registered.`);
  }
  factories.set(type, factory);
}

export function serializeCustomTimetable(timetable: Timetable): {
  readonly type: 'custom';
  readonly name: string;
  readonly data: Readonly<Record<string, JsonValue>>;
} | null {
  if (!('timetableType' in timetable) && !('serialize' in timetable)) return null;
  if (!('timetableType' in timetable) || !('serialize' in timetable)) {
    throw new TypeError('Custom timetables must define timetableType and serialize().');
  }
  const custom = timetable as SerializableTimetable;
  validateTimetableType(custom.timetableType);
  validatePartitionIterator(custom);
  if (typeof custom.serialize !== 'function') throw new TypeError('Custom timetable serialize must be a function.');
  return Object.freeze({ type: 'custom', name: custom.timetableType, data: cloneTimetableData(custom.serialize()) });
}

export function deserializeCustomTimetable(name: string, data: unknown): SerializableTimetable {
  validateTimetableType(name);
  const factory = factories.get(name);
  if (factory === undefined) throw new Error(`Timetable type "${name}" is not registered.`);
  const timetable = factory(cloneTimetableData(data));
  if (timetable === null || typeof timetable !== 'object' || timetable.timetableType !== name ||
      typeof timetable.serialize !== 'function' || typeof timetable.nextRunInfo !== 'function' ||
      typeof timetable.description !== 'string' || typeof timetable.periodic !== 'boolean') {
    throw new TypeError(`Timetable factory "${name}" must return a matching serializable timetable.`);
  }
  validatePartitionIterator(timetable);
  return timetable;
}

function validatePartitionIterator(timetable: Timetable): void {
  if (timetable.partitioned === true && timetable.periodic && typeof timetable.iterPartitionRunInfos !== 'function') {
    throw new TypeError('A periodic partitioned timetable must implement iterPartitionRunInfos().');
  }
}

function cloneTimetableData(data: unknown): Readonly<Record<string, JsonValue>> {
  if (data === null || typeof data !== 'object' || Array.isArray(data) ||
      ![Object.prototype, null].includes(Object.getPrototypeOf(data) as object | null)) {
    throw new TypeError('Custom timetable data must be a plain JSON object.');
  }
  return cloneJsonValue(data, 'Custom timetable data') as Readonly<Record<string, JsonValue>>;
}

function validateTimetableType(type: string): void {
  if (typeof type !== 'string' || type.length === 0 || type.length > 250 || !/^[A-Za-z0-9_.-]+$/.test(type)) {
    throw new TypeError('Timetable type must be 1–250 characters using letters, numbers, ".", "_" or "-".');
  }
}
