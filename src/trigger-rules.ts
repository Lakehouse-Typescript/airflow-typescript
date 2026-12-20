import type { TaskState, TriggerRule } from './types.js';

export type TriggerDecision = 'ready' | 'waiting' | 'upstream_failed' | 'skipped';

export function isTerminalTaskState(state: TaskState): boolean {
  return (
    state === 'success' ||
    state === 'failed' ||
    state === 'upstream_failed' ||
    state === 'skipped' ||
    state === 'removed'
  );
}

export function evaluateTriggerRule(
  triggerRule: TriggerRule,
  upstreamStates: readonly TaskState[],
  upstreamSetupStates: readonly TaskState[],
): TriggerDecision {
  if (triggerRule === 'always' || upstreamStates.length === 0) {
    return 'ready';
  }

  const allDone = upstreamStates.every(isTerminalTaskState);
  const hasSuccess = upstreamStates.includes('success');
  const hasFailure = upstreamStates.some((state) => state === 'failed' || state === 'upstream_failed');
  const hasSkipped = upstreamStates.includes('skipped');
  const allUpstreamSkipped = upstreamStates.every((state) => state === 'skipped');
  const allFailed = upstreamStates.every(
    (state) => state === 'failed' || state === 'upstream_failed' || state === 'removed',
  );

  switch (triggerRule) {
    case 'all_success':
      if (hasFailure) {
        return 'upstream_failed';
      }
      if (hasSkipped) {
        return 'skipped';
      }
      return upstreamStates.every((state) => state === 'success' || state === 'removed')
        ? 'ready'
        : 'waiting';
    case 'all_failed':
      if (upstreamStates.some((state) => state === 'success' || state === 'skipped')) {
        return 'skipped';
      }
      return allFailed ? 'ready' : 'waiting';
    case 'all_done':
      return allDone ? 'ready' : 'waiting';
    case 'all_done_setup_success':
      if (!allDone) {
        return 'waiting';
      }
      if (upstreamSetupStates.length === 0) {
        return 'ready';
      }
      if (upstreamSetupStates.every((state) => state === 'skipped')) {
        return 'skipped';
      }
      return upstreamSetupStates.includes('success') ? 'ready' : 'upstream_failed';
    case 'all_done_min_one_success':
      if (hasSkipped) {
        return 'skipped';
      }
      if (!allDone) {
        return 'waiting';
      }
      return hasSuccess ? 'ready' : 'upstream_failed';
    case 'all_skipped':
      if (hasSuccess || hasFailure) {
        return 'skipped';
      }
      return allUpstreamSkipped ? 'ready' : 'waiting';
    case 'one_failed':
      if (hasFailure) {
        return 'ready';
      }
      return allDone ? 'skipped' : 'waiting';
    case 'one_success':
      if (hasSuccess) {
        return 'ready';
      }
      if (!allDone) {
        return 'waiting';
      }
      return upstreamStates.every((state) => state === 'skipped') ? 'skipped' : 'upstream_failed';
    case 'one_done':
      if (hasSuccess || upstreamStates.includes('failed')) {
        return 'ready';
      }
      return allDone ? 'skipped' : 'waiting';
    case 'none_failed':
      if (hasFailure) {
        return 'upstream_failed';
      }
      return allDone ? 'ready' : 'waiting';
    case 'none_failed_min_one_success':
      if (hasFailure) {
        return 'upstream_failed';
      }
      if (allUpstreamSkipped) {
        return 'skipped';
      }
      if (!allDone) {
        return 'waiting';
      }
      return hasSuccess ? 'ready' : 'upstream_failed';
    case 'none_skipped':
      if (hasSkipped) {
        return 'skipped';
      }
      return allDone ? 'ready' : 'waiting';
  }
}
