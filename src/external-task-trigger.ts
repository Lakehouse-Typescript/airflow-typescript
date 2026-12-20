import { setTimeout as sleep } from 'node:timers/promises';
import {
  evaluateExternalTaskStates,
  normalizeExternalTaskStateCriteria,
  normalizeExternalTaskStateQuery,
} from './external-task-states.js';
import { cloneJsonValue, registerTrigger } from './triggers.js';
import type { JsonValue, TriggerSpecification } from './triggers.js';
import type { ExternalTaskStateCriteria, ExternalTaskStateQuery } from './external-task-states.js';

export const externalTaskTriggerType = 'airflow_typescript.external_task_sensor';

export function externalTaskTrigger(
  query: ExternalTaskStateQuery, criteria: ExternalTaskStateCriteria, intervalMs: number,
): TriggerSpecification {
  return {
    type: externalTaskTriggerType,
    args: {
      query: cloneJsonValue(query, 'External task query'),
      criteria: cloneJsonValue(criteria, 'External task criteria'),
      intervalMs,
    },
  };
}

registerTrigger(externalTaskTriggerType, (args, context) => {
  const query = normalizeExternalTaskStateQuery(args.query);
  const criteria = normalizeExternalTaskStateCriteria(args.criteria, query.taskIds !== undefined || query.taskGroupId !== undefined);
  const intervalMs = args.intervalMs;
  if (context?.getExternalTaskStates === undefined || typeof intervalMs !== 'number' ||
      !Number.isSafeInteger(intervalMs) || intervalMs < 1) {
    throw new TypeError('An external task trigger requires a metadata context and a positive polling interval.');
  }
  const read = context.getExternalTaskStates.bind(context);
  return {
    async run(signal): Promise<JsonValue> {
      while (true) {
        let remaining = intervalMs;
        while (remaining > 0) {
          const delay = Math.min(remaining, 2_147_483_647);
          await sleep(delay, undefined, { signal });
          remaining -= delay;
        }
        signal.throwIfAborted();
        const snapshot = await read(query);
        signal.throwIfAborted();
        const status = evaluateExternalTaskStates(query, criteria, snapshot);
        if (status !== 'waiting') {
          return { type: externalTaskTriggerType, status, runIds: snapshot.runs.map((run) => run.runId).sort() };
        }
      }
    },
  };
});
