import { branch } from './task.js';
import type { BranchTarget, Task, TaskOptions } from './task.js';
import { getTaskDagRuntime } from './task-dag-runtime.js';
import { nextTimetableRunInfo } from './schedule-preview.js';
import type { DagRunInfo } from './timetable/types.js';

export type LatestOnlyOperatorOptions = Omit<TaskOptions, 'operatorName' | 'templateFields' | 'multipleOutputs' | 'returnsDagResult'>;

export function latestOnlyOperator(taskId: string, options: LatestOnlyOperatorOptions = {}): Task<BranchTarget> {
  return branch(taskId, (context) => {
    const { timetable, downstreamTaskIds } = getTaskDagRuntime(context);
    if (context.dagRun.runType === 'manual' || timetable === null) return downstreamTaskIds;
    const run = context.dagRun;
    const date = run.logicalDate ?? run.runAfter;
    const start = run.dataIntervalStart ?? date;
    const end = run.dataIntervalEnd ?? date;
    const current: DagRunInfo = {
      logicalDate: run.logicalDate ?? start, dataInterval: { start, end }, runAfter: run.runAfter,
    };
    const now = new Date();
    const previous = nextTimetableRunInfo(timetable, current, {
      earliest: null, latest: new Date(end.getTime() - 1), catchup: true, now,
    });
    const next = nextTimetableRunInfo(timetable, current, { earliest: end, latest: null, catchup: true, now });
    const right = next?.dataInterval?.end;
    if (right === undefined) return downstreamTaskIds;
    const left = previous?.dataInterval?.end ?? start;
    return left.getTime() < now.getTime() && now.getTime() <= right.getTime() ? downstreamTaskIds : [];
  }, { ...options, operatorName: 'LatestOnlyOperator', multipleOutputs: false, returnsDagResult: false });
}
