import { createHash } from 'node:crypto';

export function assetEventSourceIdentity(input: {
  readonly assetUri: string;
  readonly dagId: string | null;
  readonly runId: string | null;
  readonly taskId: string | null;
  readonly mapIndex: number | null;
  readonly partitionKey: string | null;
  readonly extraJson: string;
  readonly alias?: boolean;
}): string | null {
  if (input.dagId === null) return null;
  const identity = [
    input.assetUri, input.dagId, input.runId, input.taskId, input.mapIndex, input.partitionKey, input.extraJson,
  ];
  if (input.alias === true) identity.push('alias');
  return createHash('sha256').update(JSON.stringify(identity)).digest('hex');
}
