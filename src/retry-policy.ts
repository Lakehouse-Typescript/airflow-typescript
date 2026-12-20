import type { TaskContext } from './types.js';

export enum RetryAction {
  RETRY = 'retry',
  FAIL = 'fail',
  RESCHEDULE = 'reschedule',
  DEFAULT = 'default',
}

export type RetryErrorConstructor = new (...arguments_: never[]) => Error;

export interface RetryDecisionOptions {
  readonly delayMs?: number | null;
  readonly maxReschedules?: number | null;
  readonly rescheduleTimeoutMs?: number | null;
  readonly reason?: string | null;
}

/** @internal */
export interface RetryDecisionDefinition {
  readonly action: RetryAction;
  readonly delayMs: number | null;
  readonly maxReschedules: number | null;
  readonly rescheduleTimeoutMs: number | null;
  readonly reason: string | null;
}

export interface RetryRescheduleOptions extends RetryDecisionOptions {
  readonly delayMs?: number | null;
  readonly maxReschedules?: number | null;
  readonly rescheduleTimeoutMs?: number | null;
}

export class RetryDecision {
  readonly action: RetryAction;
  readonly delayMs: number | null;
  readonly maxReschedules: number | null;
  readonly rescheduleTimeoutMs: number | null;
  readonly reason: string | null;

  private constructor(action: RetryAction, options: RetryDecisionOptions = {}) {
    if (!Object.values(RetryAction).includes(action)) {
      throw new TypeError(`Invalid retry action: ${String(action)}.`);
    }
    this.action = action;
    this.delayMs = normalizeOptionalDuration(options.delayMs, 'Retry delay');
    this.maxReschedules = normalizeOptionalCount(options.maxReschedules);
    this.rescheduleTimeoutMs = normalizeOptionalDuration(options.rescheduleTimeoutMs, 'Reschedule timeout');
    this.reason = normalizeReason(options.reason);

    if (action === RetryAction.RESCHEDULE && this.maxReschedules === null && this.rescheduleTimeoutMs === null) {
      throw new TypeError('A reschedule decision must set maxReschedules or rescheduleTimeoutMs.');
    }
    if (action !== RetryAction.RESCHEDULE &&
        (this.maxReschedules !== null || this.rescheduleTimeoutMs !== null)) {
      throw new TypeError('Reschedule bounds can only be set for a reschedule decision.');
    }
    Object.freeze(this);
  }

  static default(reason?: string): RetryDecision {
    return new RetryDecision(RetryAction.DEFAULT, reason === undefined ? {} : { reason });
  }

  static retry(options: RetryDecisionOptions = {}): RetryDecision {
    return new RetryDecision(RetryAction.RETRY, options);
  }

  static fail(reason?: string): RetryDecision {
    return new RetryDecision(RetryAction.FAIL, reason === undefined ? {} : { reason });
  }

  static reschedule(options: RetryRescheduleOptions): RetryDecision {
    return new RetryDecision(RetryAction.RESCHEDULE, options);
  }

  withReason(reason: string): RetryDecision {
    return new RetryDecision(this.action, {
      delayMs: this.delayMs,
      maxReschedules: this.maxReschedules,
      rescheduleTimeoutMs: this.rescheduleTimeoutMs,
      reason,
    });
  }
}

/** @internal */
export function serializeRetryDecision(decision: RetryDecision): RetryDecisionDefinition {
  if (!isRetryDecision(decision)) {
    throw new TypeError('A retry policy must return a RetryDecision.');
  }
  return Object.freeze({
    action: decision.action,
    delayMs: decision.delayMs,
    maxReschedules: decision.maxReschedules,
    rescheduleTimeoutMs: decision.rescheduleTimeoutMs,
    reason: decision.reason,
  });
}

/** @internal */
export function hydrateRetryDecision(value: unknown): RetryDecision {
  if (typeof value !== 'object' || value === null || !('action' in value) ||
      !Object.values(RetryAction).includes(value.action as RetryAction) ||
      !('delayMs' in value) || !('maxReschedules' in value) ||
      !('rescheduleTimeoutMs' in value) || !('reason' in value)) {
    throw new TypeError('Serialized retry policy result is invalid.');
  }
  const decision = value as RetryDecisionDefinition;
  if (decision.reason !== null && typeof decision.reason !== 'string') {
    throw new TypeError('Serialized retry policy reason must be a string or null.');
  }
  switch (decision.action) {
    case RetryAction.DEFAULT:
      if (decision.delayMs !== null || decision.maxReschedules !== null || decision.rescheduleTimeoutMs !== null) {
        throw new TypeError('A default retry decision cannot set delay or reschedule bounds.');
      }
      return RetryDecision.default(decision.reason ?? undefined);
    case RetryAction.RETRY:
      if (decision.maxReschedules !== null || decision.rescheduleTimeoutMs !== null) {
        throw new TypeError('A retry decision cannot set reschedule bounds.');
      }
      return RetryDecision.retry({ delayMs: decision.delayMs, reason: decision.reason });
    case RetryAction.FAIL:
      if (decision.delayMs !== null || decision.maxReschedules !== null || decision.rescheduleTimeoutMs !== null) {
        throw new TypeError('A fail decision cannot set delay or reschedule bounds.');
      }
      return RetryDecision.fail(decision.reason ?? undefined);
    case RetryAction.RESCHEDULE:
      return RetryDecision.reschedule({
        delayMs: decision.delayMs,
        maxReschedules: decision.maxReschedules,
        rescheduleTimeoutMs: decision.rescheduleTimeoutMs,
        reason: decision.reason,
      });
  }
  throw new TypeError('Serialized retry policy action is invalid.');
}

export type RetryPolicyResult = RetryDecision | Promise<RetryDecision>;

export abstract class RetryPolicy {
  abstract evaluate(
    exception: Error,
    tryNumber: number,
    maxTries: number,
    context?: TaskContext,
  ): RetryPolicyResult;
}

export interface RetryRuleOptions {
  readonly exception: RetryErrorConstructor | string;
  readonly action?: RetryAction;
  readonly retryDelayMs?: number | null;
  readonly maxReschedules?: number | null;
  readonly rescheduleTimeoutMs?: number | null;
  readonly reason?: string | null;
  readonly matchSubclasses?: boolean;
}

export class RetryRule {
  readonly exception: RetryErrorConstructor | string;
  readonly action: RetryAction;
  readonly retryDelayMs: number | null;
  readonly maxReschedules: number | null;
  readonly rescheduleTimeoutMs: number | null;
  readonly reason: string | null;
  readonly matchSubclasses: boolean;

  constructor(options: RetryRuleOptions) {
    if (typeof options !== 'object' || options === null) {
      throw new TypeError('RetryRule options must be an object.');
    }
    if (typeof options.exception === 'string') {
      if (options.exception.trim().length === 0) {
        throw new TypeError('RetryRule exception names must not be empty.');
      }
    } else if (!isErrorConstructor(options.exception)) {
      throw new TypeError('RetryRule exception must be an Error constructor or a non-empty name.');
    }
    this.exception = options.exception;
    this.action = options.action ?? RetryAction.RETRY;
    if (!Object.values(RetryAction).includes(this.action)) {
      throw new TypeError(`Invalid retry action: ${String(this.action)}.`);
    }
    this.retryDelayMs = normalizeOptionalDuration(options.retryDelayMs, 'Retry delay');
    this.maxReschedules = normalizeOptionalCount(options.maxReschedules);
    this.rescheduleTimeoutMs = normalizeOptionalDuration(options.rescheduleTimeoutMs, 'Reschedule timeout');
    this.reason = normalizeReason(options.reason);
    this.matchSubclasses = options.matchSubclasses ?? true;
    if (typeof this.matchSubclasses !== 'boolean') {
      throw new TypeError('RetryRule matchSubclasses must be a boolean.');
    }
    if (this.action === RetryAction.RESCHEDULE &&
        this.maxReschedules === null && this.rescheduleTimeoutMs === null) {
      throw new TypeError('A reschedule rule must set maxReschedules or rescheduleTimeoutMs.');
    }
    if (this.action !== RetryAction.RESCHEDULE &&
        (this.maxReschedules !== null || this.rescheduleTimeoutMs !== null)) {
      throw new TypeError('Reschedule bounds can only be set on a reschedule rule.');
    }
    Object.freeze(this);
  }
}

export interface ExceptionRetryPolicyOptions {
  readonly rules: readonly RetryRule[];
  readonly defaultAction?: RetryAction;
}

export class ExceptionRetryPolicy extends RetryPolicy {
  readonly rules: readonly RetryRule[];
  readonly defaultAction: RetryAction;

  constructor(options: ExceptionRetryPolicyOptions) {
    super();
    if (
      typeof options !== 'object' || options === null || !Array.isArray(options.rules) ||
      options.rules.some((rule) => !(rule instanceof RetryRule))
    ) {
      throw new TypeError('ExceptionRetryPolicy rules must be an array of RetryRule instances.');
    }
    this.rules = Object.freeze([...options.rules]);
    this.defaultAction = options.defaultAction ?? RetryAction.DEFAULT;
    if (!Object.values(RetryAction).includes(this.defaultAction) || this.defaultAction === RetryAction.RESCHEDULE) {
      throw new TypeError('ExceptionRetryPolicy defaultAction must be RETRY, FAIL, or DEFAULT.');
    }
    Object.freeze(this);
  }

  evaluate(exception: Error): RetryDecision {
    for (const rule of this.rules) {
      if (!matchesRetryRule(exception, rule)) {
        continue;
      }
      const reason = rule.reason ?? `Matched rule for ${getExceptionName(rule.exception)}`;
      switch (rule.action) {
        case RetryAction.RETRY:
          return RetryDecision.retry({ delayMs: rule.retryDelayMs, reason });
        case RetryAction.FAIL:
          return RetryDecision.fail(reason);
        case RetryAction.RESCHEDULE:
          return RetryDecision.reschedule({
            delayMs: rule.retryDelayMs,
            maxReschedules: rule.maxReschedules,
            rescheduleTimeoutMs: rule.rescheduleTimeoutMs,
            reason,
          });
        case RetryAction.DEFAULT:
          return RetryDecision.default(rule.reason ?? undefined);
      }
    }
    switch (this.defaultAction) {
      case RetryAction.RETRY:
        return RetryDecision.retry();
      case RetryAction.FAIL:
        return RetryDecision.fail();
      case RetryAction.DEFAULT:
        return RetryDecision.default();
      case RetryAction.RESCHEDULE:
        return RetryDecision.default();
    }
  }
}

export class ChainRetryPolicy extends RetryPolicy {
  readonly policies: readonly RetryPolicy[];

  constructor(policies: readonly RetryPolicy[]) {
    super();
    if (!Array.isArray(policies) || policies.some((policy) => !isRetryPolicy(policy))) {
      throw new TypeError('ChainRetryPolicy policies must be RetryPolicy instances.');
    }
    this.policies = Object.freeze([...policies]);
    Object.freeze(this);
  }

  async evaluate(
    exception: Error,
    tryNumber: number,
    maxTries: number,
    context?: TaskContext,
  ): Promise<RetryDecision> {
    const defaults: string[] = [];
    for (const policy of this.policies) {
      const policyName = policy.constructor.name || 'RetryPolicy';
      let decision: RetryDecision;
      try {
        const result = await policy.evaluate(exception, tryNumber, maxTries, context);
        if (!(result instanceof RetryDecision)) {
          throw new TypeError('A retry policy must return a RetryDecision.');
        }
        decision = result;
      } catch (error) {
        defaults.push(`${policyName}: ${toErrorMessage(error)}`);
        continue;
      }
      if (decision.action === RetryAction.DEFAULT) {
        defaults.push(`${policyName}: ${decision.reason ?? 'no decision'}`);
        continue;
      }
      const prior = defaults.length === 0 ? '' : ` (after ${defaults.join('; ')})`;
      return decision.withReason(`${policyName}: ${decision.reason ?? decision.action}${prior}`);
    }
    return defaults.length === 0 ? RetryDecision.default() : RetryDecision.default(defaults.join('; '));
  }
}

export function isRetryPolicy(value: unknown): value is RetryPolicy {
  return typeof value === 'object' && value !== null &&
    typeof (value as { evaluate?: unknown }).evaluate === 'function';
}

export function isRetryDecision(value: unknown): value is RetryDecision {
  return value instanceof RetryDecision;
}

export function matchesRetryRule(exception: Error, rule: RetryRule): boolean {
  const remoteClassNames = getRemoteTaskErrorClassNames(exception);
  if (typeof rule.exception === 'string') {
    const requested = rule.exception.trim();
    const shortName = requested.split('.').at(-1);
    const names = rule.matchSubclasses
      ? [exception.name, exception.constructor.name, ...remoteClassNames]
      : [exception.name, exception.constructor.name, remoteClassNames[0]];
    return names.some((name) => name !== undefined && (name === requested || name === shortName));
  }
  if (rule.matchSubclasses && exception instanceof rule.exception) {
    return true;
  }
  if (exception.constructor === rule.exception) {
    return true;
  }
  return rule.matchSubclasses
    ? remoteClassNames.includes(rule.exception.name)
    : remoteClassNames[0] === rule.exception.name;
}

export function setRemoteTaskErrorClassNames(error: Error, classNames: readonly string[]): void {
  remoteErrorClassNames.set(error, Object.freeze([...classNames]));
}

export function getRemoteTaskErrorClassNames(error: Error): readonly string[] {
  return remoteErrorClassNames.get(error) ?? [];
}

const remoteErrorClassNames = new WeakMap<Error, readonly string[]>();

function isErrorConstructor(value: unknown): value is RetryErrorConstructor {
  return typeof value === 'function' &&
    (value === Error || value.prototype instanceof Error);
}

function getExceptionName(exception: RetryErrorConstructor | string): string {
  return typeof exception === 'string' ? exception.split('.').at(-1) ?? exception : exception.name;
}

function normalizeOptionalDuration(value: number | null | undefined, name: string): number | null {
  if (value === undefined || value === null) {
    return null;
  }
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative safe integer or null.`);
  }
  return value;
}

function normalizeOptionalCount(value: number | null | undefined): number | null {
  if (value === undefined || value === null) {
    return null;
  }
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError('maxReschedules must be a non-negative safe integer or null.');
  }
  return value;
}

function normalizeReason(reason: string | null | undefined): string | null {
  if (reason === undefined || reason === null) {
    return null;
  }
  if (typeof reason !== 'string') {
    throw new TypeError('Retry decision reasons must be strings or null.');
  }
  const normalized = reason.trim();
  return normalized.length === 0 ? null : normalized;
}

function toErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
