import { deserializeTemporalPartitionMapper } from './temporal.js';
import { deserializeCompositePartitionMapper } from './composite.js';
import type { WindowDefinition } from './windows.js';
import type { WaitPolicyDefinition } from './wait-policy.js';
import type { JsonValue } from '../triggers.js';
import { deserializeCustomPartitionMapper, serializeCustomPartitionMapper } from './custom.js';
import { validatePartitionKey } from '../partition-key.js';

export { validatePartitionKey } from '../partition-key.js';

export interface PartitionMapping {
  readonly partitionKey: string;
  readonly upstreamPartitionKeys: readonly string[];
  readonly partitionDate: Date | null;
}

export interface PartitionMapper {
  readonly type: string;
  readonly expectedDecodedType?: 'string' | 'date';
  readonly requiresBatching?: boolean;
  readonly maxDownstreamKeys?: number | null;
  readonly timezone?: string | undefined;
  mapPartitionKey(partitionKey: string, partitionDate?: Date | null): readonly PartitionMapping[];
  toDownstream?(partitionKey: string): string | readonly string[];
  decodeDownstream?(partitionKey: string): unknown;
  encodeUpstream?(decoded: unknown): string;
  formatDownstream?(decoded: string | Date): string;
  toPartitionDate?(partitionKey: string): Date | null;
  carryPartitionDate?(sourcePartitionDate: Date | null): Date | null;
  toDefinition?(): PartitionMapperDefinition;
  serialize?(): Readonly<Record<string, JsonValue>>;
}

export type TemporalPartitionMapperType =
  | 'start_of_hour'
  | 'start_of_day'
  | 'start_of_week'
  | 'start_of_month'
  | 'start_of_quarter'
  | 'start_of_year';

export type TemporalPartitionMapperDefinition = {
  readonly [Type in TemporalPartitionMapperType]: {
    readonly type: Type;
    readonly timezone: string;
    readonly inputFormat: string;
    readonly outputFormat: string;
    readonly maxDownstreamKeys?: number;
  };
}[TemporalPartitionMapperType];

export type PartitionMapperDefinition =
  | { readonly type: 'custom'; readonly name: string; readonly data: Readonly<Record<string, JsonValue>> }
  | { readonly type: 'identity' }
  | TemporalPartitionMapperDefinition
  | {
      readonly type: 'rollup';
      readonly upstreamMapper: PartitionMapperDefinition;
      readonly window: WindowDefinition;
      readonly waitPolicy: WaitPolicyDefinition;
    }
  | {
      readonly type: 'fan_out';
      readonly upstreamMapper: PartitionMapperDefinition;
      readonly window: WindowDefinition;
      readonly downstreamMapper: PartitionMapperDefinition;
      readonly maxDownstreamKeys: number;
    }
  | {
      readonly type: 'chain';
      readonly mappers: readonly PartitionMapperDefinition[];
      readonly maxDownstreamKeys?: number;
    }
  | {
      readonly type: 'product';
      readonly mappers: readonly PartitionMapperDefinition[];
      readonly separator: string;
      readonly maxDownstreamKeys?: number;
    }
  | { readonly type: 'allowed_key'; readonly keys: readonly string[] }
  | { readonly type: 'fixed_key'; readonly partitionKey: string };

export class IdentityMapper implements PartitionMapper {
  readonly type = 'identity';
  readonly expectedDecodedType = 'string' as const;
  readonly requiresBatching = false;
  readonly maxDownstreamKeys = null;

  mapPartitionKey(partitionKey: string, partitionDate: Date | null = null): readonly PartitionMapping[] {
    validatePartitionKey(partitionKey);
    if (partitionDate !== null && (!(partitionDate instanceof Date) || Number.isNaN(partitionDate.getTime()))) {
      throw new TypeError('Partition mapper partitionDate must be a valid Date or null.');
    }
    return Object.freeze([
      Object.freeze({
        partitionKey,
        upstreamPartitionKeys: Object.freeze([partitionKey]),
        partitionDate: partitionDate === null ? null : new Date(partitionDate),
      }),
    ]);
  }

  toDownstream(partitionKey: string): string {
    validatePartitionKey(partitionKey);
    return partitionKey;
  }

  decodeDownstream(partitionKey: string): string {
    return this.toDownstream(partitionKey);
  }

  encodeUpstream(decoded: unknown): string {
    if (typeof decoded !== 'string') {
      throw new TypeError('IdentityMapper can only encode string partition keys.');
    }
    validatePartitionKey(decoded);
    return decoded;
  }

  toPartitionDate(_partitionKey: string): null {
    return null;
  }

  carryPartitionDate(sourcePartitionDate: Date | null): Date | null {
    if (sourcePartitionDate === null) {
      return null;
    }
    if (!(sourcePartitionDate instanceof Date) || Number.isNaN(sourcePartitionDate.getTime())) {
      throw new TypeError('Partition mapper partitionDate must be a valid Date or null.');
    }
    return new Date(sourcePartitionDate);
  }

  toDefinition(): PartitionMapperDefinition {
    return Object.freeze({ type: 'identity' });
  }
}

export function serializePartitionMapper(mapper: PartitionMapper): PartitionMapperDefinition {
  if (typeof mapper.serialize === 'function') return serializeCustomPartitionMapper(mapper);
  if (typeof mapper.toDefinition === 'function') {
    return mapper.toDefinition();
  }
  throw new TypeError(`Partition mapper "${mapper.type}" does not provide a serializable definition.`);
}

export function deserializePartitionMapper(definition: PartitionMapperDefinition): PartitionMapper {
  if (definition.type === 'custom') return deserializeCustomPartitionMapper(definition.name, definition.data);
  if (definition.type === 'identity') {
    return new IdentityMapper();
  }
  if (
    definition.type === 'start_of_hour' ||
    definition.type === 'start_of_day' ||
    definition.type === 'start_of_week' ||
    definition.type === 'start_of_month' ||
    definition.type === 'start_of_quarter' ||
    definition.type === 'start_of_year'
  ) {
    return deserializeTemporalPartitionMapper(definition);
  }
  return deserializeCompositePartitionMapper(definition);
}

