import { normalizeEventTriggerSpecification } from './triggers.js';
import type { EventTriggerSpecification } from './triggers.js';
import { validateTeamName } from './team-ownership.js';

export interface AssetAccessControlOptions {
  readonly producerTeams?: readonly string[];
  readonly consumerTeams?: readonly string[] | null;
  readonly allowGlobal?: boolean;
}

export interface AssetAccessControlDefinition {
  readonly producerTeams: readonly string[];
  readonly consumerTeams: readonly string[] | null;
  readonly allowGlobal: boolean;
}

export class AssetAccessControl implements AssetAccessControlDefinition {
  readonly producerTeams: readonly string[];
  readonly consumerTeams: readonly string[] | null;
  readonly allowGlobal: boolean;

  constructor(options: AssetAccessControlOptions = {}) {
    const teams = (values: readonly string[], name: string): readonly string[] => {
      if (!Array.isArray(values)) throw new TypeError(`${name} must be an array of team names.`);
      for (const value of values) validateTeamName(value);
      return Object.freeze([...new Set(values)].sort());
    };
    if (options.allowGlobal !== undefined && typeof options.allowGlobal !== 'boolean') {
      throw new TypeError('allowGlobal must be a boolean.');
    }
    this.producerTeams = teams(options.producerTeams ?? [], 'producerTeams');
    this.consumerTeams = options.consumerTeams == null ? null : teams(options.consumerTeams, 'consumerTeams');
    this.allowGlobal = options.allowGlobal ?? true;
    Object.freeze(this);
  }

  toDefinition(): AssetAccessControlDefinition {
    return Object.freeze({ producerTeams: this.producerTeams, consumerTeams: this.consumerTeams, allowGlobal: this.allowGlobal });
  }
}

export interface AssetOptions {
  readonly name?: string;
  readonly extra?: Readonly<Record<string, unknown>>;
  readonly watchers?: readonly AssetWatcher[];
  readonly accessControl?: AssetAccessControlOptions;
}

export interface AssetDefinition {
  readonly uri: string;
  readonly name: string | null;
  readonly extra: Readonly<Record<string, unknown>>;
  readonly watchers: readonly AssetWatcherDefinition[];
  readonly accessControl?: AssetAccessControlDefinition;
}

export interface AssetWatcherDefinition {
  readonly name: string;
  readonly trigger: EventTriggerSpecification;
}

export interface AssetAliasDefinition {
  readonly name: string;
}

export type AssetReference = Asset | AssetAlias;
export type AssetReferenceDefinition =
  | { readonly type: 'asset'; readonly asset: AssetDefinition }
  | { readonly type: 'asset_alias'; readonly alias: AssetAliasDefinition };

export type AssetScheduleReference =
  | { readonly type: 'asset'; readonly uri: string }
  | { readonly type: 'asset_alias'; readonly name: string };

export type AssetExpressionOperator = 'and' | 'or';

export type AssetScheduleDefinition =
  | { readonly type: 'asset'; readonly asset: AssetDefinition }
  | { readonly type: 'asset_alias'; readonly alias: AssetAliasDefinition }
  | {
      readonly type: AssetExpressionOperator;
      readonly operands: readonly AssetScheduleDefinition[];
    };

export interface AssetEvent {
  readonly eventId: string;
  readonly asset: AssetDefinition;
  readonly aliases?: readonly string[];
  readonly timestamp: Date;
  readonly partitionKey: string | null;
  readonly partitionDate: Date | null;
  readonly extra: Readonly<Record<string, unknown>>;
  readonly sourceDagId: string | null;
  readonly sourceRunId: string | null;
  readonly sourceTaskId: string | null;
  readonly sourceMapIndex: number | null;
  readonly sourceTaskInstanceId: string | null;
  readonly sourceRegionId?: string | null;
  readonly sourceRegionIndex?: number | null;
}

export interface AssetEventInput {
  readonly asset: Asset;
  readonly aliases?: readonly string[];
  readonly eventId?: string;
  readonly extra?: Readonly<Record<string, unknown>>;
  readonly timestamp?: Date;
  readonly partitionKey?: string | null;
  readonly partitionDate?: Date | null;
  readonly sourceDagId?: string | null;
  readonly sourceRunId?: string | null;
  readonly sourceTaskId?: string | null;
  readonly sourceMapIndex?: number | null;
  readonly sourceTaskInstanceId?: string | null;
  readonly sourceRegionId?: string | null;
  readonly sourceRegionIndex?: number | null;
  readonly sourceTeamName?: string | null;
}

export interface OutletEventWriter {
  set(asset: Asset | string, extra: Readonly<Record<string, unknown>>): void;
  get(asset: Asset | string): Readonly<Record<string, unknown>> | undefined;
  add(alias: AssetAlias | string, asset: Asset, extra?: Readonly<Record<string, unknown>>): void;
  addPartitions(asset: Asset | string, partitionKeys: string | readonly string[], extra?: Readonly<Record<string, unknown>>): void;
}

export class AssetWatcher {
  readonly name: string;
  readonly trigger: EventTriggerSpecification;

  constructor(name: string, trigger: EventTriggerSpecification) {
    if (typeof name !== 'string' || name.trim().length === 0 || name.length > 1500) {
      throw new TypeError('Asset watcher name must be a non-empty string of at most 1,500 characters.');
    }
    this.name = name;
    this.trigger = normalizeEventTriggerSpecification(trigger);
    Object.freeze(this);
  }

  toDefinition(): AssetWatcherDefinition {
    return Object.freeze({ name: this.name, trigger: this.trigger });
  }
}

export type AssetScheduleOperand = Asset | AssetAlias | AssetExpression;
export type AssetSchedule = AssetReference | AssetExpression | readonly AssetReference[];

export class Asset {
  readonly uri: string;
  readonly name: string | null;
  readonly extra: Readonly<Record<string, unknown>>;
  readonly watchers: readonly AssetWatcher[];
  readonly accessControl: AssetAccessControl | null;

  constructor(uri: string, options: AssetOptions = {}) {
    if (typeof uri !== 'string' || uri.trim().length === 0 || uri.length > 2000) {
      throw new TypeError('Asset URI must be a non-empty string of at most 2,000 characters.');
    }
    if (options.name !== undefined && (typeof options.name !== 'string' || options.name.length === 0)) {
      throw new TypeError('Asset name must be a non-empty string.');
    }
    this.uri = uri;
    this.name = options.name ?? null;
    this.extra = normalizeAssetExtra(options.extra ?? {}, 'Asset extra');
    const watchers = options.watchers ?? [];
    if (!Array.isArray(watchers) || watchers.some((watcher) => !(watcher instanceof AssetWatcher))) {
      throw new TypeError('Asset watchers must be AssetWatcher instances.');
    }
    this.watchers = Object.freeze([...watchers]);
    this.accessControl = options.accessControl === undefined ? null
      : options.accessControl instanceof AssetAccessControl ? options.accessControl : new AssetAccessControl(options.accessControl);
    Object.freeze(this);
  }

  and(...operands: readonly AssetScheduleOperand[]): AssetExpression {
    return new AssetExpression('and', [this, ...operands]);
  }

  or(...operands: readonly AssetScheduleOperand[]): AssetExpression {
    return new AssetExpression('or', [this, ...operands]);
  }

  toDefinition(): AssetDefinition {
    return Object.freeze({
      uri: this.uri,
      name: this.name,
      extra: this.extra,
      watchers: Object.freeze(this.watchers.map((watcher) => watcher.toDefinition())),
      ...(this.accessControl === null ? {} : { accessControl: this.accessControl.toDefinition() }),
    });
  }
}

export class AssetAlias {
  readonly name: string;

  constructor(name: string) {
    if (typeof name !== 'string' || name.trim().length === 0 || name.length > 2000) {
      throw new TypeError('Asset alias name must be a non-empty string of at most 2,000 characters.');
    }
    this.name = name;
    Object.freeze(this);
  }

  and(...operands: readonly AssetScheduleOperand[]): AssetExpression {
    return new AssetExpression('and', [this, ...operands]);
  }

  or(...operands: readonly AssetScheduleOperand[]): AssetExpression {
    return new AssetExpression('or', [this, ...operands]);
  }

  toDefinition(): AssetAliasDefinition {
    return Object.freeze({ name: this.name });
  }
}

export class AssetExpression {
  readonly operator: AssetExpressionOperator;
  readonly operands: readonly AssetScheduleOperand[];

  constructor(operator: AssetExpressionOperator, operands: readonly AssetScheduleOperand[]) {
    if (operator !== 'and' && operator !== 'or') {
      throw new TypeError(`Unsupported asset expression operator: ${String(operator)}`);
    }
    if (!Array.isArray(operands) || operands.length < 2) {
      throw new TypeError('Asset expressions require at least two operands.');
    }
    const normalized: AssetScheduleOperand[] = [];
    for (const operand of operands) {
      if (!(operand instanceof Asset) && !(operand instanceof AssetAlias) && !(operand instanceof AssetExpression)) {
        throw new TypeError('Asset expression operands must be assets, aliases, or asset expressions.');
      }
      if (operand instanceof AssetExpression && operand.operator === operator) {
        normalized.push(...operand.operands);
      } else {
        normalized.push(operand);
      }
    }
    this.operator = operator;
    this.operands = Object.freeze(normalized);
    Object.freeze(this);
  }

  and(...operands: readonly AssetScheduleOperand[]): AssetExpression {
    return new AssetExpression('and', [this, ...operands]);
  }

  or(...operands: readonly AssetScheduleOperand[]): AssetExpression {
    return new AssetExpression('or', [this, ...operands]);
  }

  toDefinition(): AssetScheduleDefinition {
    return Object.freeze({
      type: this.operator,
      operands: Object.freeze(this.operands.map(serializeAssetOperand)),
    });
  }
}

export function asset(uri: string, options: AssetOptions = {}): Asset {
  return new Asset(uri, options);
}

export function assetAlias(name: string): AssetAlias {
  return new AssetAlias(name);
}

export function normalizeAssetSchedule(schedule: AssetSchedule): AssetReference | AssetExpression {
  if (schedule instanceof Asset || schedule instanceof AssetAlias || schedule instanceof AssetExpression) {
    return schedule;
  }
  if (!Array.isArray(schedule) || schedule.length === 0) {
    throw new TypeError('Asset schedules require an asset or a non-empty asset array.');
  }
  if (schedule.some((item) => !(item instanceof Asset) && !(item instanceof AssetAlias))) {
    throw new TypeError('Asset schedules accept only Asset or AssetAlias instances.');
  }
  return schedule.length === 1
    ? schedule[0] as Asset
    : new AssetExpression('and', schedule);
}

export function serializeAssetSchedule(schedule: AssetReference | AssetExpression): AssetScheduleDefinition {
  return serializeAssetOperand(schedule);
}

export function deserializeAssetReference(definition: AssetReferenceDefinition): AssetReference {
  if (definition.type === 'asset_alias') {
    return new AssetAlias(definition.alias.name);
  }
  return new Asset(definition.asset.uri, {
    ...(definition.asset.name === null ? {} : { name: definition.asset.name }),
    extra: definition.asset.extra,
    watchers: definition.asset.watchers.map((watcher) => new AssetWatcher(watcher.name, watcher.trigger)),
    ...(definition.asset.accessControl === undefined ? {} : { accessControl: definition.asset.accessControl }),
  });
}

export function deserializeAssetSchedule(
  definition: AssetScheduleDefinition,
): AssetReference | AssetExpression {
  if (definition.type === 'asset') {
    return deserializeAssetReference({ type: 'asset', asset: definition.asset });
  }
  if (definition.type === 'asset_alias') {
    return deserializeAssetReference({ type: 'asset_alias', alias: definition.alias });
  }
  return new AssetExpression(
    definition.type,
    definition.operands.map((operand) => deserializeAssetSchedule(operand)),
  );
}

export function getAssetScheduleDefinitions(schedule: AssetReference | AssetExpression): readonly AssetDefinition[] {
  const definitions = new Map<string, AssetDefinition>();
  const visit = (operand: AssetScheduleOperand): void => {
    if (operand instanceof Asset) {
      const definition = operand.toDefinition();
      const current = definitions.get(operand.uri);
      if (current === undefined) {
        definitions.set(operand.uri, definition);
      } else {
        const watchers = new Map(current.watchers.map((watcher) => [watcher.name, watcher]));
        for (const watcher of definition.watchers) {
          const existing = watchers.get(watcher.name);
          if (existing !== undefined && JSON.stringify(existing.trigger) !== JSON.stringify(watcher.trigger)) {
            throw new Error(
              `Asset "${operand.uri}" declares watcher "${watcher.name}" with different trigger specifications.`,
            );
          }
          watchers.set(watcher.name, watcher);
        }
        definitions.set(operand.uri, Object.freeze({
          ...current,
          watchers: Object.freeze([...watchers.values()]),
        }));
      }
      return;
    }
    if (operand instanceof AssetAlias) {
      return;
    }
    for (const child of operand.operands) {
      visit(child);
    }
  };
  visit(schedule);
  return Object.freeze([...definitions.values()]);
}

export function getAssetScheduleReferences(schedule: AssetReference | AssetExpression): readonly AssetScheduleReference[] {
  const references = new Map<string, AssetScheduleReference>();
  const visit = (operand: AssetScheduleOperand): void => {
    if (operand instanceof Asset) {
      const reference = Object.freeze({ type: 'asset' as const, uri: operand.uri });
      references.set(`asset:${operand.uri}`, reference);
    } else if (operand instanceof AssetAlias) {
      const reference = Object.freeze({ type: 'asset_alias' as const, name: operand.name });
      references.set(`alias:${operand.name}`, reference);
    } else {
      for (const child of operand.operands) {
        visit(child);
      }
    }
  };
  visit(schedule);
  return Object.freeze([...references.values()]);
}

export function getAssetScheduleClauses(
  schedule: AssetReference | AssetExpression,
): readonly (readonly AssetScheduleReference[])[] {
  const toDisjunctiveClauses = (operand: AssetScheduleOperand): AssetScheduleReference[][] => {
    if (operand instanceof Asset) {
      return [[Object.freeze({ type: 'asset', uri: operand.uri })]];
    }
    if (operand instanceof AssetAlias) {
      return [[Object.freeze({ type: 'asset_alias', name: operand.name })]];
    }
    const childClauses = operand.operands.map(toDisjunctiveClauses);
    if (operand.operator === 'or') {
      return childClauses.flat();
    }
    return childClauses.reduce<AssetScheduleReference[][]>(
      (combinations, clauses) => combinations.flatMap((combination) =>
        clauses.map((clause) => [...combination, ...clause]),
      ),
      [[]],
    );
  };

  const unique = new Map<string, readonly AssetScheduleReference[]>();
  for (const clause of toDisjunctiveClauses(schedule)) {
    const references = new Map(clause.map((item) => [scheduleReferenceKey(item), item]));
    const sorted = [...references.values()].sort((left, right) => scheduleReferenceKey(left).localeCompare(scheduleReferenceKey(right)));
    unique.set(sorted.map(scheduleReferenceKey).join('\u0000'), Object.freeze(sorted));
  }
  return Object.freeze([...unique.values()]);
}

export function assetScheduleHasConjunction(schedule: AssetReference | AssetExpression): boolean {
  return schedule instanceof AssetExpression && (
    schedule.operator === 'and' || schedule.operands.some((operand) =>
      operand instanceof AssetExpression && assetScheduleHasConjunction(operand),
    )
  );
}

function serializeAssetOperand(operand: AssetScheduleOperand): AssetScheduleDefinition {
  if (operand instanceof Asset) {
    return Object.freeze({ type: 'asset', asset: operand.toDefinition() });
  }
  if (operand instanceof AssetAlias) {
    return Object.freeze({ type: 'asset_alias', alias: operand.toDefinition() });
  }
  return operand.toDefinition();
}

export function serializeAssetReference(reference: AssetReference): AssetReferenceDefinition {
  return reference instanceof Asset
    ? Object.freeze({ type: 'asset', asset: reference.toDefinition() })
    : Object.freeze({ type: 'asset_alias', alias: reference.toDefinition() });
}

export function getAssetScheduleReferenceKey(reference: AssetScheduleReference): string {
  return scheduleReferenceKey(reference);
}

function scheduleReferenceKey(reference: AssetScheduleReference): string {
  return reference.type === 'asset' ? `asset:${reference.uri}` : `alias:${reference.name}`;
}

export function normalizeAssetExtra(
  value: Readonly<Record<string, unknown>>,
  name = 'Asset extra',
): Readonly<Record<string, unknown>> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError(`${name} must be an object.`);
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    throw new TypeError(`${name} must be a plain object.`);
  }
  const serialized = JSON.stringify(value, (_key, item: unknown) => {
    if (
      item === undefined ||
      typeof item === 'function' ||
      typeof item === 'symbol' ||
      typeof item === 'bigint' ||
      (typeof item === 'number' && !Number.isFinite(item))
    ) {
      throw new TypeError(`${name} must contain JSON serializable values.`);
    }
    return item;
  });
  if (serialized === undefined) {
    throw new TypeError(`${name} must contain JSON serializable values.`);
  }
  return deepFreeze(JSON.parse(serialized) as Readonly<Record<string, unknown>>);
}

function deepFreeze<T>(value: T): T {
  if (typeof value !== 'object' || value === null || Object.isFrozen(value)) {
    return value;
  }
  for (const child of Object.values(value)) {
    deepFreeze(child);
  }
  return Object.freeze(value);
}
