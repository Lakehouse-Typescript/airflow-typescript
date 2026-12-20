import { createHash } from 'node:crypto';

export function createTaskInstanceId(input: {
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly tryNumber: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
}): string {
  const namespace = Buffer.from('6ba7b8109dad11d180b400c04fd430c8', 'hex');
  const identity = [
    input.dagId, input.runId, input.taskId, String(input.mapIndex), String(input.tryNumber),
    input.regionId ?? '', String(input.regionIndex ?? ''),
  ].join('\u0000');
  const digest = createHash('sha1').update(namespace).update(identity).digest().subarray(0, 16);
  digest[6] = ((digest[6] ?? 0) & 0x0f) | 0x50;
  digest[8] = ((digest[8] ?? 0) & 0x3f) | 0x80;
  const hex = digest.toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
