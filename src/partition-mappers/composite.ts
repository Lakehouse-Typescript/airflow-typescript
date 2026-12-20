import { deserializePartitionMapper, serializePartitionMapper, validatePartitionKey } from './base.js';
import type { PartitionMapper, PartitionMapperDefinition, PartitionMapping } from './base.js';
import { StartOfDayMapper, StartOfHourMapper, StartOfMonthMapper } from './temporal.js';
import type { DecodedPartitionValue, Window } from './windows.js';
import {
  DayWindow,
  deserializeWindow,
  serializeWindow,
  HourWindow,
  MonthWindow,
  QuarterWindow,
  SegmentWindow,
  WeekWindow,
  YearWindow,
} from './windows.js';
import type { WaitPolicy } from './wait-policy.js';
import { deserializeWaitPolicy, WaitForAll } from './wait-policy.js';

export interface RollupMapperOptions {
  readonly upstreamMapper: PartitionMapper;
  readonly window: Window;
  readonly waitPolicy?: WaitPolicy;
}

export interface FanOutMapperOptions {
  readonly upstreamMapper: PartitionMapper;
  readonly window: Window;
  readonly downstreamMapper?: PartitionMapper;
  readonly maxDownstreamKeys?: number;
}

export class RollupMapper implements PartitionMapper {
  readonly type = 'rollup';
  readonly expectedDecodedType: 'string' | 'date';
  readonly requiresBatching = true;
  readonly timezone: string | undefined;
  readonly upstreamMapper: PartitionMapper;
  readonly window: Window;
  readonly waitPolicy: WaitPolicy;

  constructor(options: RollupMapperOptions) {
    if (typeof options !== 'object' || options === null) {
      throw new TypeError('RollupMapper requires an options object.');
    }
    assertMapper(options.upstreamMapper, 'RollupMapper upstreamMapper');
    if (!(options.window instanceof Object) || typeof options.window.toUpstream !== 'function') {
      throw new TypeError('RollupMapper window must implement toUpstream.');
    }
    if (options.upstreamMapper.expectedDecodedType !== options.window.expectedDecodedType) {
      throw new TypeError(
        options.window.constructor.name + ' expects decoded values of type ' +
        options.window.expectedDecodedType + ', but ' + options.upstreamMapper.type +
        ' decodes to ' + String(options.upstreamMapper.expectedDecodedType) + '.',
      );
    }
    this.upstreamMapper = options.upstreamMapper;
    this.window = options.window;
    this.waitPolicy = options.waitPolicy ?? new WaitForAll();
    this.expectedDecodedType = options.upstreamMapper.expectedDecodedType!;
    this.timezone = options.upstreamMapper.timezone;
    Object.freeze(this);
  }

  toDownstream(partitionKey: string): string | readonly string[] {
    return getDownstreamKeys(this.upstreamMapper, partitionKey);
  }

  decodeDownstream(partitionKey: string): unknown {
    return requireMethod(this.upstreamMapper.decodeDownstream, 'decodeDownstream')
      .call(this.upstreamMapper, partitionKey);
  }

  encodeUpstream(decoded: unknown): string {
    return requireMethod(this.upstreamMapper.encodeUpstream, 'encodeUpstream')
      .call(this.upstreamMapper, decoded);
  }

  toPartitionDate(partitionKey: string): Date | null {
    return this.upstreamMapper.toPartitionDate?.(partitionKey) ?? null;
  }

  carryPartitionDate(sourcePartitionDate: Date | null): Date | null {
    return this.upstreamMapper.carryPartitionDate?.(sourcePartitionDate) ?? null;
  }

  expectedUpstreamKeys(partitionKey: string): readonly string[] {
    const anchor = this.decodeDownstream(partitionKey) as DecodedPartitionValue;
    const keys = this.window.toUpstream(anchor, this.upstreamMapper.timezone ?? 'UTC')
      .map((value) => this.encodeUpstream(value));
    return Object.freeze([...new Set(keys)]);
  }

  evaluateReadiness(
    partitionKey: string,
    matchedUpstreamKeys: ReadonlySet<string>,
  ): ReturnType<WaitPolicy['evaluate']> {
    return this.waitPolicy.evaluate(matchedUpstreamKeys, new Set(this.expectedUpstreamKeys(partitionKey)));
  }

  mapPartitionKey(partitionKey: string, partitionDate: Date | null = null): readonly PartitionMapping[] {
    validateOptionalDate(partitionDate);
    return Object.freeze(getDownstreamKeys(this.upstreamMapper, partitionKey).map((downstreamKey) => Object.freeze({
      partitionKey: downstreamKey,
      upstreamPartitionKeys: this.expectedUpstreamKeys(downstreamKey),
      partitionDate: this.toPartitionDate(downstreamKey) ?? this.carryPartitionDate(partitionDate),
    })));
  }

  toDefinition(): PartitionMapperDefinition {
    return Object.freeze({
      type: 'rollup',
      upstreamMapper: mapperDefinition(this.upstreamMapper),
      window: serializeWindow(this.window),
      waitPolicy: this.waitPolicy.toDefinition(),
    });
  }
}

export class FanOutMapper implements PartitionMapper {
  readonly type = 'fan_out';
  readonly expectedDecodedType: 'string' | 'date';
  readonly requiresBatching = false;
  readonly timezone: string | undefined;
  readonly maxDownstreamKeys: number;
  readonly upstreamMapper: PartitionMapper;
  readonly window: Window;
  readonly downstreamMapper: PartitionMapper;

  constructor(options: FanOutMapperOptions) {
    if (typeof options !== 'object' || options === null) {
      throw new TypeError('FanOutMapper requires an options object.');
    }
    assertMapper(options.upstreamMapper, 'FanOutMapper upstreamMapper');
    if (!(options.window instanceof Object) || typeof options.window.toUpstream !== 'function') {
      throw new TypeError('FanOutMapper window must implement toUpstream.');
    }
    this.maxDownstreamKeys = options.maxDownstreamKeys ?? 1000;
    if (!Number.isSafeInteger(this.maxDownstreamKeys) || this.maxDownstreamKeys < 1) {
      throw new RangeError('maxDownstreamKeys must be a positive safe integer.');
    }
    this.upstreamMapper = options.upstreamMapper;
    this.window = options.window;
    this.downstreamMapper = options.downstreamMapper ?? defaultDownstreamMapper(options.window);
    assertMapper(this.downstreamMapper, 'FanOutMapper downstreamMapper');
    this.expectedDecodedType = this.downstreamMapper.expectedDecodedType ?? 'string';
    this.timezone = this.downstreamMapper.timezone;
    Object.freeze(this);
  }

  toDownstream(partitionKey: string): readonly string[] {
    const anchors = getDownstreamKeys(this.upstreamMapper, partitionKey);
    if (anchors.length !== 1) {
      throw new TypeError('FanOutMapper upstreamMapper must produce exactly one anchor key.');
    }
    const anchor = requireMethod(this.upstreamMapper.decodeDownstream, 'decodeDownstream')
      .call(this.upstreamMapper, anchors[0]!) as DecodedPartitionValue;
    const values = this.window.toUpstream(anchor, this.upstreamMapper.timezone ?? 'UTC');
    if (values.length > this.maxDownstreamKeys) {
      throw new RangeError(
        'Partition fan-out exceeded maxDownstreamKeys (' + values.length + ' > ' + this.maxDownstreamKeys + ').',
      );
    }
    return Object.freeze(values.map((value) => formatDownstream(this.downstreamMapper, value)));
  }

  decodeDownstream(partitionKey: string): unknown {
    return requireMethod(this.downstreamMapper.decodeDownstream, 'decodeDownstream')
      .call(this.downstreamMapper, partitionKey);
  }

  encodeUpstream(decoded: unknown): string {
    return requireMethod(this.upstreamMapper.encodeUpstream, 'encodeUpstream')
      .call(this.upstreamMapper, decoded);
  }

  toPartitionDate(partitionKey: string): Date | null {
    return this.downstreamMapper.toPartitionDate?.(partitionKey) ?? null;
  }

  carryPartitionDate(sourcePartitionDate: Date | null): Date | null {
    return this.downstreamMapper.carryPartitionDate?.(sourcePartitionDate) ?? null;
  }

  mapPartitionKey(partitionKey: string, partitionDate: Date | null = null): readonly PartitionMapping[] {
    validateOptionalDate(partitionDate);
    return Object.freeze(this.toDownstream(partitionKey).map((downstreamKey) => Object.freeze({
      partitionKey: downstreamKey,
      upstreamPartitionKeys: Object.freeze([partitionKey]),
      partitionDate: this.toPartitionDate(downstreamKey) ?? this.carryPartitionDate(partitionDate),
    })));
  }

  toDefinition(): PartitionMapperDefinition {
    return Object.freeze({
      type: 'fan_out',
      upstreamMapper: mapperDefinition(this.upstreamMapper),
      window: serializeWindow(this.window),
      downstreamMapper: mapperDefinition(this.downstreamMapper),
      maxDownstreamKeys: this.maxDownstreamKeys,
    });
  }
}

export class ChainMapper implements PartitionMapper {
  readonly type = 'chain';
  readonly expectedDecodedType: 'string' | 'date';
  readonly requiresBatching: boolean;
  readonly maxDownstreamKeys: number;
  readonly mappers: readonly PartitionMapper[];
  readonly timezone: string | undefined;

  constructor(mappers: readonly PartitionMapper[], options: { readonly maxDownstreamKeys?: number } = {}) {
    if (!Array.isArray(mappers) || mappers.length === 0) {
      throw new TypeError('ChainMapper requires at least one partition mapper.');
    }
    mappers.forEach((mapper, index) => assertMapper(mapper, 'ChainMapper mapper ' + index));
    this.mappers = Object.freeze([...mappers]);
    this.expectedDecodedType = this.mappers[this.mappers.length - 1]!.expectedDecodedType ?? 'string';
    this.timezone = this.mappers[this.mappers.length - 1]!.timezone;
    this.requiresBatching = this.mappers.some((mapper) => mapper.requiresBatching === true);
    this.maxDownstreamKeys = options.maxDownstreamKeys ?? 1000;
    if (!Number.isSafeInteger(this.maxDownstreamKeys) || this.maxDownstreamKeys < 1) {
      throw new RangeError('maxDownstreamKeys must be a positive safe integer.');
    }
    Object.freeze(this);
  }

  toDownstream(partitionKey: string): readonly string[] {
    let keys = [partitionKey];
    for (const mapper of this.mappers) {
      keys = [...new Set(keys.flatMap((key) => getDownstreamKeys(mapper, key)))];
      if (keys.length > this.maxDownstreamKeys) {
        throw new RangeError(
          'Partition chain exceeded maxDownstreamKeys (' + keys.length + ' > ' + this.maxDownstreamKeys + ').',
        );
      }
    }
    return Object.freeze(keys);
  }

  decodeDownstream(partitionKey: string): unknown {
    const mapper = this.mappers[this.mappers.length - 1]!;
    return requireMethod(mapper.decodeDownstream, 'decodeDownstream').call(mapper, partitionKey);
  }

  encodeUpstream(decoded: unknown): string {
    const mapper = this.mappers[this.mappers.length - 1]!;
    return requireMethod(mapper.encodeUpstream, 'encodeUpstream').call(mapper, decoded);
  }

  toPartitionDate(partitionKey: string): Date | null {
    const mapper = this.mappers[this.mappers.length - 1]!;
    const date = mapper.toPartitionDate?.(partitionKey);
    return date === undefined || date === null ? null : new Date(date);
  }

  carryPartitionDate(sourcePartitionDate: Date | null): Date | null {
    const mapper = this.mappers[this.mappers.length - 1]!;
    const date = mapper.carryPartitionDate?.(sourcePartitionDate);
    return date === undefined || date === null ? null : new Date(date);
  }

  mapPartitionKey(partitionKey: string, partitionDate: Date | null = null): readonly PartitionMapping[] {
    validateOptionalDate(partitionDate);
    return Object.freeze(this.toDownstream(partitionKey).map((downstreamKey) => Object.freeze({
      partitionKey: downstreamKey,
      upstreamPartitionKeys: Object.freeze([partitionKey]),
      partitionDate: this.toPartitionDate(downstreamKey) ?? this.carryPartitionDate(partitionDate),
    })));
  }

  toDefinition(): PartitionMapperDefinition {
    return Object.freeze({
      type: 'chain',
      mappers: Object.freeze(this.mappers.map(mapperDefinition)),
      maxDownstreamKeys: this.maxDownstreamKeys,
    });
  }
}

export class ProductMapper implements PartitionMapper {
  readonly type = 'product';
  readonly expectedDecodedType = 'string' as const;
  readonly requiresBatching = false;
  readonly mappers: readonly PartitionMapper[];
  readonly separator: string;
  readonly maxDownstreamKeys: number;

  constructor(
    mappers: readonly PartitionMapper[],
    options: { readonly separator?: string; readonly maxDownstreamKeys?: number } = {},
  ) {
    if (!Array.isArray(mappers) || mappers.length === 0) {
      throw new TypeError('ProductMapper requires at least one partition mapper.');
    }
    mappers.forEach((mapper, index) => assertMapper(mapper, 'ProductMapper mapper ' + index));
    this.mappers = Object.freeze([...mappers]);
    this.separator = options.separator ?? '|';
    if (typeof this.separator !== 'string' || this.separator.length === 0) {
      throw new TypeError('ProductMapper separator must be a non-empty string.');
    }
    this.maxDownstreamKeys = options.maxDownstreamKeys ?? 1000;
    if (!Number.isSafeInteger(this.maxDownstreamKeys) || this.maxDownstreamKeys < 1) {
      throw new RangeError('maxDownstreamKeys must be a positive safe integer.');
    }
    Object.freeze(this);
  }

  toDownstream(partitionKey: string): readonly string[] {
    const segments = partitionKey.split(this.separator);
    if (segments.length !== this.mappers.length) {
      throw new TypeError(
        'ProductMapper expected ' + this.mappers.length + ' partition-key segments but received ' + segments.length + '.',
      );
    }
    const outputs = this.mappers.map((mapper, index) => getDownstreamKeys(mapper, segments[index]!));
    let products = [''];
    outputs.forEach((segmentOutputs) => {
      products = products.flatMap((prefix) => segmentOutputs.map((segment) =>
        prefix.length === 0 ? segment : prefix + this.separator + segment,
      ));
      if (products.length > this.maxDownstreamKeys) {
        throw new RangeError(
          'ProductMapper exceeded maxDownstreamKeys (' + products.length + ' > ' + this.maxDownstreamKeys + ').',
        );
      }
    });
    return Object.freeze([...new Set(products)]);
  }

  decodeDownstream(partitionKey: string): string {
    return partitionKey;
  }

  encodeUpstream(decoded: unknown): string {
    if (typeof decoded !== 'string') {
      throw new TypeError('ProductMapper can only encode string partition keys.');
    }
    return decoded;
  }

  toPartitionDate(_partitionKey: string): null {
    return null;
  }

  carryPartitionDate(_sourcePartitionDate: Date | null): null {
    return null;
  }

  mapPartitionKey(partitionKey: string): readonly PartitionMapping[] {
    return Object.freeze(this.toDownstream(partitionKey).map((downstreamKey) => Object.freeze({
      partitionKey: downstreamKey,
      upstreamPartitionKeys: Object.freeze([partitionKey]),
      partitionDate: null,
    })));
  }

  toDefinition(): PartitionMapperDefinition {
    return Object.freeze({
      type: 'product',
      mappers: Object.freeze(this.mappers.map(mapperDefinition)),
      separator: this.separator,
      maxDownstreamKeys: this.maxDownstreamKeys,
    });
  }
}

export class AllowedKeyMapper implements PartitionMapper {
  readonly type = 'allowed_key';
  readonly expectedDecodedType = 'string' as const;
  readonly requiresBatching = false;
  readonly maxDownstreamKeys = null;
  readonly keys: readonly string[];
  readonly #allowed: ReadonlySet<string>;

  constructor(keys: readonly string[]) {
    if (!Array.isArray(keys) || keys.length === 0) {
      throw new TypeError('AllowedKeyMapper requires at least one allowed key.');
    }
    const normalized = [...new Set(keys)];
    normalized.forEach(validatePartitionKey);
    this.keys = Object.freeze(normalized);
    this.#allowed = new Set(normalized);
    Object.freeze(this);
  }

  toDownstream(partitionKey: string): string {
    validatePartitionKey(partitionKey);
    if (!this.#allowed.has(partitionKey)) {
      throw new RangeError('Partition key is not in the AllowedKeyMapper allow-list.');
    }
    return partitionKey;
  }

  decodeDownstream(partitionKey: string): string {
    return this.toDownstream(partitionKey);
  }

  encodeUpstream(decoded: unknown): string {
    if (typeof decoded !== 'string') {
      throw new TypeError('AllowedKeyMapper can only encode string partition keys.');
    }
    return this.toDownstream(decoded);
  }

  toPartitionDate(_partitionKey: string): null {
    return null;
  }

  carryPartitionDate(_sourcePartitionDate: Date | null): null {
    return null;
  }

  mapPartitionKey(partitionKey: string): readonly PartitionMapping[] {
    const mapped = this.toDownstream(partitionKey);
    return Object.freeze([Object.freeze({
      partitionKey: mapped,
      upstreamPartitionKeys: Object.freeze([partitionKey]),
      partitionDate: null,
    })]);
  }

  toDefinition(): PartitionMapperDefinition {
    return Object.freeze({ type: 'allowed_key', keys: this.keys });
  }
}

export class FixedKeyMapper implements PartitionMapper {
  readonly type = 'fixed_key';
  readonly expectedDecodedType = 'string' as const;
  readonly requiresBatching = false;
  readonly maxDownstreamKeys = null;
  readonly partitionKey: string;

  constructor(partitionKey: string) {
    validatePartitionKey(partitionKey);
    this.partitionKey = partitionKey;
    Object.freeze(this);
  }

  toDownstream(partitionKey: string): string {
    validatePartitionKey(partitionKey);
    return this.partitionKey;
  }

  decodeDownstream(partitionKey: string): string {
    validatePartitionKey(partitionKey);
    return partitionKey;
  }

  encodeUpstream(decoded: unknown): string {
    if (typeof decoded !== 'string') {
      throw new TypeError('FixedKeyMapper can only encode string partition keys.');
    }
    validatePartitionKey(decoded);
    return decoded;
  }

  toPartitionDate(_partitionKey: string): null {
    return null;
  }

  carryPartitionDate(_sourcePartitionDate: Date | null): null {
    return null;
  }

  mapPartitionKey(partitionKey: string): readonly PartitionMapping[] {
    validatePartitionKey(partitionKey);
    return Object.freeze([Object.freeze({
      partitionKey: this.partitionKey,
      upstreamPartitionKeys: Object.freeze([partitionKey]),
      partitionDate: null,
    })]);
  }

  toDefinition(): PartitionMapperDefinition {
    return Object.freeze({ type: 'fixed_key', partitionKey: this.partitionKey });
  }
}

export type CompositePartitionMapper =
  | RollupMapper
  | FanOutMapper
  | ChainMapper
  | ProductMapper
  | AllowedKeyMapper
  | FixedKeyMapper;

export function deserializeCompositePartitionMapper(
  definition: Exclude<PartitionMapperDefinition, { readonly type: 'custom' | 'identity' | 'start_of_hour' | 'start_of_day' | 'start_of_week' | 'start_of_month' | 'start_of_quarter' | 'start_of_year' }>,
): CompositePartitionMapper {
  switch (definition.type) {
    case 'rollup':
      return new RollupMapper({
        upstreamMapper: deserializePartitionMapper(definition.upstreamMapper),
        window: deserializeWindow(definition.window),
        waitPolicy: deserializeWaitPolicy(definition.waitPolicy),
      });
    case 'fan_out':
      return new FanOutMapper({
        upstreamMapper: deserializePartitionMapper(definition.upstreamMapper),
        window: deserializeWindow(definition.window),
        downstreamMapper: deserializePartitionMapper(definition.downstreamMapper),
        maxDownstreamKeys: definition.maxDownstreamKeys,
      });
    case 'chain':
      return new ChainMapper(definition.mappers.map(deserializePartitionMapper), {
        ...(definition.maxDownstreamKeys === undefined ? {} : { maxDownstreamKeys: definition.maxDownstreamKeys }),
      });
    case 'product':
      return new ProductMapper(definition.mappers.map(deserializePartitionMapper), {
        separator: definition.separator,
        ...(definition.maxDownstreamKeys === undefined ? {} : { maxDownstreamKeys: definition.maxDownstreamKeys }),
      });
    case 'allowed_key':
      return new AllowedKeyMapper(definition.keys);
    case 'fixed_key':
      return new FixedKeyMapper(definition.partitionKey);
  }
}

function defaultDownstreamMapper(window: Window): PartitionMapper {
  if (window instanceof DayWindow) {
    return new StartOfHourMapper();
  }
  if (window instanceof WeekWindow || window instanceof MonthWindow) {
    return new StartOfDayMapper();
  }
  if (window instanceof QuarterWindow || window instanceof YearWindow) {
    return new StartOfMonthMapper();
  }
  if (window instanceof HourWindow) {
    throw new TypeError('FanOutMapper requires downstreamMapper for HourWindow.');
  }
  if (window instanceof SegmentWindow) {
    throw new TypeError('FanOutMapper requires downstreamMapper for SegmentWindow.');
  }
  throw new TypeError('FanOutMapper requires downstreamMapper for this window type.');
}

function getDownstreamKeys(mapper: PartitionMapper, partitionKey: string): readonly string[] {
  const value = mapper.toDownstream?.(partitionKey);
  if (value !== undefined) {
    const keys = typeof value === 'string' ? [value] : [...value];
    keys.forEach(validatePartitionKey);
    return Object.freeze([...new Set(keys)]);
  }
  const mappings = mapper.mapPartitionKey(partitionKey);
  return Object.freeze([...new Set(mappings.map((mapping) => mapping.partitionKey))]);
}

function formatDownstream(mapper: PartitionMapper, value: DecodedPartitionValue): string {
  if (mapper.formatDownstream !== undefined) {
    return mapper.formatDownstream(value);
  }
  const encoded = value instanceof Date
    ? value.toISOString()
    : value;
  if (typeof encoded === 'string' && encoded.length > 0) {
    const keys = getDownstreamKeys(mapper, encoded);
    if (keys.length === 1) {
      return keys[0]!;
    }
  }
  throw new TypeError('FanOutMapper downstreamMapper cannot format this window value.');
}

function mapperDefinition(mapper: PartitionMapper): PartitionMapperDefinition {
  return serializePartitionMapper(mapper);
}

function assertMapper(mapper: PartitionMapper, label: string): void {
  if (typeof mapper !== 'object' || mapper === null || typeof mapper.mapPartitionKey !== 'function') {
    throw new TypeError(label + ' must implement mapPartitionKey.');
  }
}

function requireMethod<T extends (...args: never[]) => unknown>(
  method: T | undefined,
  name: string,
): T {
  if (typeof method !== 'function') {
    throw new TypeError('Partition mapper requires ' + name + ' for this composition.');
  }
  return method;
}

function validateOptionalDate(value: Date | null): void {
  if (value !== null && (!(value instanceof Date) || Number.isNaN(value.getTime()))) {
    throw new TypeError('Partition mapper partitionDate must be a valid Date or null.');
  }
}
