import { createHash } from 'node:crypto';

export interface TaskRetryDelayOptions {
  readonly baseDelayMs: number;
  readonly exponentialBackoff: number;
  readonly maxRetryDelayMs: number | null;
  readonly globalMaxRetryDelayMs: number;
  readonly dagId: string;
  readonly taskId: string;
  readonly logicalDate: Date | null;
  readonly failedTryNumber: number;
}

export function computeTaskRetryDelayMs(options: TaskRetryDelayOptions): number {
  const {
    baseDelayMs,
    exponentialBackoff,
    maxRetryDelayMs,
    globalMaxRetryDelayMs,
    dagId,
    taskId,
    logicalDate,
    failedTryNumber,
  } = options;

  if (exponentialBackoff === 0 || exponentialBackoff === 1) {
    return baseDelayMs;
  }

  const globalMaxRetryDelaySeconds = Math.floor(globalMaxRetryDelayMs / 1_000);
  if (globalMaxRetryDelaySeconds === 0) {
    return 0;
  }

  const minimumBackoffSeconds = Math.ceil(
    (baseDelayMs / 1_000) * exponentialBackoff ** (failedTryNumber - 1),
  );
  if (!Number.isFinite(minimumBackoffSeconds) || minimumBackoffSeconds >= globalMaxRetryDelaySeconds) {
    return Math.min(globalMaxRetryDelayMs, maxRetryDelayMs ?? Number.POSITIVE_INFINITY);
  }

  const minimumBackoff = Math.max(1, minimumBackoffSeconds);
  const hash = createHash('sha1')
    .update(`${dagId}#${taskId}#${formatLogicalDate(logicalDate)}#${failedTryNumber}`)
    .digest('hex');
  const jitterSeconds = minimumBackoff + Number(BigInt(`0x${hash}`) % BigInt(minimumBackoff));
  const globalCappedDelayMs = Math.min(jitterSeconds, globalMaxRetryDelaySeconds) * 1_000;
  return Math.min(globalCappedDelayMs, maxRetryDelayMs ?? Number.POSITIVE_INFINITY);
}

function formatLogicalDate(value: Date | null): string {
  if (value === null) {
    return 'None';
  }

  const iso = value.toISOString();
  const wholeSeconds = iso.slice(0, 19).replace('T', ' ');
  const milliseconds = value.getUTCMilliseconds();
  return milliseconds === 0
    ? `${wholeSeconds}+00:00`
    : `${wholeSeconds}.${String(milliseconds).padStart(3, '0')}000+00:00`;
}
