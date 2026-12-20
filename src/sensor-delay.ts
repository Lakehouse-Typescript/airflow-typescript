import { createHash } from 'node:crypto';
import type { SensorDefinition } from './task.js';

interface SensorDelayContext {
  readonly dagId: string;
  readonly taskId: string;
  readonly startedAt: number;
  readonly elapsedMs: number;
  readonly pokeCount: number;
}

export function computeSensorDelayMs(options: SensorDefinition, context: SensorDelayContext): number {
  const remainingMs = Math.max(1, options.timeoutMs - context.elapsedMs);
  if (!options.exponentialBackoff) return Math.min(options.pokeIntervalMs, remainingMs);

  const backoff = (count: number): number => {
    const minimum = Math.max(1, Math.min(Number.MAX_SAFE_INTEGER,
      Math.floor(options.pokeIntervalMs * 2 ** Math.min(count - 2, 53))));
    const hash = createHash('sha1')
      .update(`${context.dagId}#${context.taskId}#${context.startedAt}#${count}`)
      .digest('hex');
    return Math.min(Number.MAX_SAFE_INTEGER, minimum + Number(BigInt(`0x${hash}`) % BigInt(minimum)));
  };

  let count = context.pokeCount;
  if (options.mode === 'reschedule') {
    let elapsed = 0;
    count = 0;
    while (elapsed <= context.elapsedMs && elapsed < Number.MAX_SAFE_INTEGER) {
      count += 1;
      elapsed += backoff(count);
    }
  }
  return Math.max(1, Math.min(backoff(Math.max(1, count)), remainingMs, options.maxWaitMs ?? Infinity));
}
