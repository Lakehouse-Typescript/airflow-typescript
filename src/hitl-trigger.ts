import { setTimeout as delay } from 'node:timers/promises';
import { registerTrigger } from './triggers.js';
import type { JsonValue } from './triggers.js';
import type { HITLRequest } from './hitl.js';

registerTrigger('airflow_typescript.hitl_wait', (args) => ({
  async run(signal): Promise<JsonValue> {
    const requestIndex = args.requestIndex;
    const request = args.request as unknown as HITLRequest;
    if (typeof requestIndex !== 'number' || !Number.isSafeInteger(requestIndex) || requestIndex < 1) {
      throw new TypeError('HITL trigger requestIndex must be a positive integer.');
    }
    const responseTimeoutMs = request.responseTimeoutMs ?? null;
    if (responseTimeoutMs === null) {
      await waitForAbort(signal);
      throw new Error('HITL response wait was cancelled.');
    }
    await delay(responseTimeoutMs, undefined, { signal });
    const defaults = request.defaults ?? null;
    if (defaults !== null && defaults.length > 0) {
      return {
        kind: 'hitl_timeout',
        requestIndex,
        response: {
          chosenOptions: [...defaults],
          paramsInput: {},
          respondedAt: null,
          respondedByUser: null,
          timedOut: true,
        },
      };
    }
    return { kind: 'hitl_timeout', requestIndex, error: 'HITL response timed out.' };
  },
}));

function waitForAbort(signal: AbortSignal): Promise<void> {
  return new Promise((_resolve, reject) => {
    const rejectOnAbort = (): void => {
      const error = new Error('HITL response wait was cancelled.');
      error.name = 'AbortError';
      reject(error);
    };
    if (signal.aborted) {
      rejectOnAbort();
      return;
    }
    signal.addEventListener('abort', rejectOnAbort, { once: true });
  });
}
