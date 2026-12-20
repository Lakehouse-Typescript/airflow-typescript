export class IntervalTimetable {
  timetableType = 'example.interval.v1';
  description = 'Custom interval';
  periodic = true;

  constructor(intervalMs) {
    if (!Number.isSafeInteger(intervalMs) || intervalMs < 1) {
      throw new TypeError('intervalMs must be a positive safe integer.');
    }
    this.intervalMs = intervalMs;
  }

  serialize() {
    return { intervalMs: this.intervalMs };
  }

  nextRunInfo(previous, restriction) {
    if (restriction.earliest === null) return null;
    const earliest = restriction.earliest.getTime();
    let start = previous?.dataInterval.end.getTime() ?? earliest;
    if (!restriction.catchup && previous === null) {
      const intervals = Math.floor((restriction.now.getTime() - earliest) / this.intervalMs);
      start += Math.max(0, intervals - 1) * this.intervalMs;
    }
    if (restriction.latest !== null && start > restriction.latest.getTime()) return null;
    const end = start + this.intervalMs;
    return {
      logicalDate: new Date(start),
      dataInterval: { start: new Date(start), end: new Date(end) },
      runAfter: new Date(end),
    };
  }
}

export const timetableFactories = {
  'example.interval.v1': ({ intervalMs }) => new IntervalTimetable(intervalMs),
};
