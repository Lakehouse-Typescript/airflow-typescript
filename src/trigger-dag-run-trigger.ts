import { setTimeout as sleep } from 'node:timers/promises';
import {
  normalizeDagRunIdentity, normalizeDagRunState, normalizeDagRunStates,
} from './trigger-dag-run-types.js';
import type { DagRunIdentity } from './trigger-dag-run-types.js';
import { registerTrigger } from './triggers.js';
import type { JsonValue, TriggerSpecification } from './triggers.js';
import type { DagRunState } from './types.js';

export const triggerDagRunTriggerType = 'airflow_typescript.trigger_dag_run';

export function triggerDagRunTrigger(
  identity: DagRunIdentity, allowedStates: readonly DagRunState[], failedStates: readonly DagRunState[], intervalMs: number,
): TriggerSpecification {
  return {
    type: triggerDagRunTriggerType,
    args: { dagId: identity.dagId, runId: identity.runId, allowedStates, failedStates, intervalMs },
  };
}

export function dagRunStateOutcome(
  state: DagRunState | null, allowedStates: readonly DagRunState[], failedStates: readonly DagRunState[],
): 'missing' | 'failed' | 'allowed' | 'waiting' {
  if (state === null) return 'missing';
  if (failedStates.includes(state)) return 'failed';
  return allowedStates.includes(state) ? 'allowed' : 'waiting';
}

export async function waitForDagRunPoll(intervalMs: number, signal?: AbortSignal): Promise<void> {
  let remaining = intervalMs;
  while (remaining > 0) {
    const duration = Math.min(remaining, 2_147_483_647);
    await sleep(duration, undefined, signal === undefined ? undefined : { signal });
    remaining -= duration;
  }
  signal?.throwIfAborted();
}

registerTrigger(triggerDagRunTriggerType, (args, context) => {
  const identity = normalizeDagRunIdentity(args);
  const allowedStates = normalizeDagRunStates(args.allowedStates, ['success'], 'allowedStates');
  const failedStates = normalizeDagRunStates(args.failedStates, ['failed'], 'failedStates');
  const intervalMs = args.intervalMs;
  if (context?.getDagRunState === undefined || typeof intervalMs !== 'number' ||
      !Number.isSafeInteger(intervalMs) || intervalMs < 1) {
    throw new TypeError('A DAG run trigger requires a metadata context and a positive polling interval.');
  }
  const read = context.getDagRunState.bind(context);
  return {
    async run(signal): Promise<JsonValue> {
      while (true) {
        await waitForDagRunPoll(intervalMs, signal);
        const state = normalizeDagRunState(await read(identity));
        signal.throwIfAborted();
        const outcome = dagRunStateOutcome(state, allowedStates, failedStates);
        if (outcome !== 'waiting') {
          return { type: triggerDagRunTriggerType, dagId: identity.dagId, runId: identity.runId, state, outcome };
        }
      }
    },
  };
});
