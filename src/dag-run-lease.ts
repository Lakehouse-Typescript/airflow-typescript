import {
  DagRunLeaseLostError,
  DagRunPausedError,
} from './error-definitions.js';
export { DagRunLeaseLostError } from './error-definitions.js';

export { DagRunPausedError } from './error-definitions.js';

export class DagRunDefinitionChangedError extends DagRunPausedError {
  constructor() {
    super();
    this.message = 'The DAG run definition changed and must be reloaded.';
    this.name = 'DagRunDefinitionChangedError';
  }
}

export const DAG_RUN_EXECUTION_LEASE_MS = 60_000;
const DAG_RUN_EXECUTION_LEASE_HEARTBEAT_MS = 20_000;

export interface DagRunExecutionLeaseState {
  expiresAtMs: number;
}

export interface DagRunExecutionLeaseHeartbeat {
  stop(): Promise<void>;
}

export function startLeaseHeartbeat(
  controller: AbortController,
  leaseState: DagRunExecutionLeaseState,
  renew: (renewedAtMs: number) => Promise<boolean>,
  onError: (error: unknown) => void,
  leaseDurationMs = DAG_RUN_EXECUTION_LEASE_MS,
  onLeaseLost?: () => void,
): DagRunExecutionLeaseHeartbeat {
  let active = true;
  let leaseLost = false;
  let renewalFailed = false;
  let retryDelayMs = 500;
  let timer: NodeJS.Timeout | undefined;
  let deadlineTimer: NodeJS.Timeout | undefined;
  let renewal: Promise<void> | null = null;
  const heartbeatIntervalMs = leaseDurationMs === DAG_RUN_EXECUTION_LEASE_MS
    ? DAG_RUN_EXECUTION_LEASE_HEARTBEAT_MS
    : Math.max(250, Math.floor(leaseDurationMs / 3));
  const reportError = onError;
  const loseLease = (): void => {
    if (leaseLost) return;
    leaseLost = true;
    onLeaseLost?.();
    controller.abort(new DagRunLeaseLostError());
  };
  const stopScheduling = (): void => {
    active = false;
    if (timer !== undefined) {
      clearTimeout(timer);
      timer = undefined;
    }
    if (deadlineTimer !== undefined) {
      clearTimeout(deadlineTimer);
      deadlineTimer = undefined;
    }
  };
  const scheduleDeadline = (): void => {
    if (!active || controller.signal.aborted) return;
    if (deadlineTimer !== undefined) clearTimeout(deadlineTimer);
    deadlineTimer = setTimeout(() => {
      deadlineTimer = undefined;
      if (!active || controller.signal.aborted) return;
      const remainingMs = leaseState.expiresAtMs - Date.now();
      if (remainingMs <= 0) {
        loseLease();
      } else {
        scheduleDeadline();
      }
    }, Math.max(1, leaseState.expiresAtMs - Date.now()));
    deadlineTimer.unref?.();
  };
  const schedule = (delayMs: number): void => {
    if (!active || controller.signal.aborted) return;
    timer = setTimeout(() => {
      timer = undefined;
      if (!active || controller.signal.aborted) return;
      const renewedAtMs = Date.now();
      renewal = Promise.resolve()
        .then(() => renew(renewedAtMs))
        .then((renewed) => {
          if (!renewed) {
            loseLease();
            return;
          }
          leaseState.expiresAtMs = renewedAtMs + leaseDurationMs;
          renewalFailed = false;
          retryDelayMs = 500;
          scheduleDeadline();
        })
        .catch((error: unknown) => {
          try {
            reportError(error);
          } catch {
            // Keep lease recovery independent from error reporting.
          }
          const remainingMs = leaseState.expiresAtMs - Date.now();
          if (remainingMs <= 0) {
            loseLease();
            return;
          }
          renewalFailed = true;
          retryDelayMs = Math.min(retryDelayMs * 2, 10_000);
        })
        .finally(() => {
          renewal = null;
          if (!active || controller.signal.aborted) return;
          const remainingMs = leaseState.expiresAtMs - Date.now();
          if (remainingMs <= 0) {
            loseLease();
            return;
          }
          schedule(renewalFailed
            ? Math.min(retryDelayMs, remainingMs)
            : Math.min(heartbeatIntervalMs, remainingMs));
        });
    }, delayMs);
    timer.unref?.();
  };
  const onAbort = (): void => stopScheduling();
  controller.signal.addEventListener('abort', onAbort, { once: true });
  scheduleDeadline();
  const remainingMs = leaseState.expiresAtMs - Date.now();
  schedule(Math.min(heartbeatIntervalMs, Math.max(1, remainingMs)));
  return {
    async stop(): Promise<void> {
      stopScheduling();
      controller.signal.removeEventListener('abort', onAbort);
      await renewal;
    },
  };
}
