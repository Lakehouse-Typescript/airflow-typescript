import { createDagRunInfo, validateTimeRestriction } from './types.js';
import type { DagRunInfo, TimeRestriction, Timetable } from './types.js';

export class OnceTimetable implements Timetable {
  readonly description = 'Once, as soon as possible';
  readonly periodic = false;

  inferManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
    return exactManualDataInterval(runAfter);
  }

  nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    validateTimeRestriction(restriction);
    if (lastAutomatedRun !== null) {
      return null;
    }

    const runAfter = new Date(restriction.earliest ?? restriction.now);
    if (restriction.latest !== null && runAfter.getTime() > restriction.latest.getTime()) {
      return null;
    }

    return createDagRunInfo(runAfter, runAfter);
  }
}

export class ContinuousTimetable implements Timetable {
  readonly description = 'As frequently as possible, with one active run';
  readonly periodic = false;
  readonly activeRunsLimit = 1;

  inferManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
    return exactManualDataInterval(runAfter);
  }

  nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    validateTimeRestriction(restriction);
    const startDate = restriction.earliest ?? restriction.now;
    const lastInterval = lastAutomatedRun?.dataInterval ?? null;
    if (lastAutomatedRun !== null && lastInterval === null) {
      throw new TypeError('Continuous scheduling requires a previous data interval.');
    }
    let start: Date;
    let end: Date;

    if (lastInterval === null) {
      start = new Date(startDate);
      end = laterDate(startDate, restriction.now);
    } else if (lastInterval.end.getTime() > restriction.now.getTime()) {
      start = new Date(startDate);
      const elapsed =
        lastInterval.end.getTime() - lastInterval.start.getTime();
      end = new Date(start.getTime() + elapsed);
    } else {
      start = new Date(lastInterval.end);
      end = new Date(restriction.now);
    }

    if (restriction.latest !== null && end.getTime() > restriction.latest.getTime()) {
      return null;
    }
    return createDagRunInfo(start, end);
  }
}

export class PartitionedAtRuntime implements Timetable {
  readonly description = 'Never, partition key set at runtime';
  readonly periodic = false;
  readonly partitionedAtRuntime = true;

  inferManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
    return exactManualDataInterval(runAfter);
  }

  nextRunInfo(_lastAutomatedRun: DagRunInfo | null, _restriction: TimeRestriction): null {
    return null;
  }
}

function exactManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
  if (!(runAfter instanceof Date) || Number.isNaN(runAfter.getTime())) {
    throw new TypeError('Manual run time must be a valid Date.');
  }
  return Object.freeze({ start: new Date(runAfter), end: new Date(runAfter) });
}

function laterDate(left: Date, right: Date): Date {
  return left.getTime() >= right.getTime() ? new Date(left) : new Date(right);
}
