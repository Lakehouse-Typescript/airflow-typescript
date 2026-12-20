import { Buffer } from 'node:buffer';

export interface TaskLoopContext {
  readonly index: number;
  readonly maxIterations: number;
  readonly previous: unknown;
  readonly result: unknown;
  readonly regionId: string;
  readonly trajectory: number;
  readonly forkedFromRegionId: string | null;
  readonly resumesFromIndex: number | null;
}

export interface LoopDecisionOptions {
  readonly stop: boolean;
  readonly reason?: string;
}

export class LoopDecision {
  readonly stop: boolean;
  readonly reason: string | null;

  constructor(options: LoopDecisionOptions) {
    if (typeof options.stop !== 'boolean') {
      throw new TypeError('LoopDecision stop must be a boolean.');
    }
    if (options.reason !== undefined && typeof options.reason !== 'string') {
      throw new TypeError('LoopDecision reason must be a string.');
    }
    if (options.reason !== undefined && Buffer.byteLength(options.reason, 'utf8') > 512) {
      throw new RangeError('LoopDecision reason must not exceed 512 UTF-8 bytes.');
    }
    this.stop = options.stop;
    this.reason = options.reason ?? null;
    Object.freeze(this);
  }
}

export { LoopNonConvergenceError } from './error-definitions.js';

export type LoopUntil = (
  context: TaskLoopContext,
) => boolean | LoopDecision | Promise<boolean | LoopDecision>;

export function isLoopDecision(value: unknown): value is LoopDecision {
  return typeof value === 'object' && value !== null &&
    'stop' in value && typeof value.stop === 'boolean' &&
    (!('reason' in value) || value.reason === null || typeof value.reason === 'string');
}

