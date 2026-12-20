import type { DAG } from './dag.js';
import { nextScheduledRunInfo } from './schedule-preview.js';
import type { DagRunInfo } from './timetable/types.js';

export class SchedulePlanner {
  nextRunInfo(dag: DAG, lastAutomatedRun: DagRunInfo | null, now = new Date()): DagRunInfo | null {
    return nextScheduledRunInfo(dag.timetable, dag, lastAutomatedRun, now);
  }

  planDueRuns(
    dag: DAG,
    lastAutomatedRun: DagRunInfo | null,
    now = new Date(),
    maxRuns = 100,
  ): readonly DagRunInfo[] {
    if (!Number.isSafeInteger(maxRuns) || maxRuns < 1) {
      throw new RangeError('maxRuns must be a positive safe integer.');
    }
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Scheduler time must be a valid date.');
    }

    const dueRuns: DagRunInfo[] = [];
    let cursor = lastAutomatedRun;
    const currentTime = now.getTime();

    while (dueRuns.length < maxRuns) {
      const next = this.nextRunInfo(dag, cursor, now);
      if (next !== null && cursor !== null && dag.timetable?.periodic &&
          next.runAfter.getTime() <= cursor.runAfter.getTime()) {
        throw new Error('The DAG timetable did not advance beyond the previous run.');
      }
      if (next === null || next.runAfter.getTime() > currentTime) {
        break;
      }
      dueRuns.push(next);
      cursor = next;
      if (!dag.timetable?.periodic) {
        break;
      }
    }

    return Object.freeze(dueRuns);
  }
}
