import { createDagRunInfo, validateTimeRestriction } from './types.js';
import type { DagRunInfo, TimeRestriction, Timetable } from './types.js';

export interface EventsTimetableOptions {
  readonly restrictToEvents?: boolean;
  readonly presorted?: boolean;
  readonly description?: string;
}

export class EventsTimetable implements Timetable {
  readonly description: string;
  readonly periodic = true;
  readonly restrictToEvents: boolean;
  readonly #eventTimes: readonly number[];

  constructor(eventDates: Iterable<Date>, options: EventsTimetableOptions = {}) {
    if (options.restrictToEvents !== undefined && typeof options.restrictToEvents !== 'boolean') {
      throw new TypeError('restrictToEvents must be a boolean.');
    }
    if (options.presorted !== undefined && typeof options.presorted !== 'boolean') {
      throw new TypeError('presorted must be a boolean.');
    }
    if (options.description !== undefined && typeof options.description !== 'string') {
      throw new TypeError('Events timetable description must be a string.');
    }
    const times = Array.from(eventDates, (date) => {
      if (!(date instanceof Date) || Number.isNaN(date.getTime())) {
        throw new TypeError('Event dates must be valid dates.');
      }
      return date.getTime();
    });
    if (options.presorted === true) {
      if (times.some((time, index) => index > 0 && time < times[index - 1]!)) {
        throw new RangeError('Presorted event dates must be in ascending order.');
      }
    } else {
      times.sort((left, right) => left - right);
    }
    this.#eventTimes = Object.freeze(times.filter((time, index) => index === 0 || time !== times[index - 1]));
    this.restrictToEvents = options.restrictToEvents ?? false;
    const first = this.#eventTimes[0];
    const last = this.#eventTimes.at(-1);
    this.description = options.description ?? (first === undefined || last === undefined
      ? 'No events'
      : `${this.#eventTimes.length} events between ${new Date(first).toISOString()} and ${new Date(last).toISOString()}`);
  }

  get eventDates(): readonly Date[] {
    return Object.freeze(this.#eventTimes.map((time) => new Date(time)));
  }

  nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    validateTimeRestriction(restriction);
    let earliest = restriction.earliest?.getTime() ?? -Infinity;
    if (!restriction.catchup) {
      earliest = Math.max(earliest, restriction.now.getTime());
    }
    let index = findEventIndex(this.#eventTimes, earliest, false);
    if (lastAutomatedRun !== null) {
      index = Math.max(index, findEventIndex(this.#eventTimes, lastAutomatedRun.runAfter.getTime(), true));
    }
    const time = this.#eventTimes[index];
    if (time === undefined || (restriction.latest !== null && time > restriction.latest.getTime())) {
      return null;
    }
    const date = new Date(time);
    return createDagRunInfo(date, date);
  }

  inferManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
    if (!(runAfter instanceof Date) || Number.isNaN(runAfter.getTime())) {
      throw new TypeError('Manual run time must be a valid date.');
    }
    const index = findEventIndex(this.#eventTimes, runAfter.getTime(), true) - 1;
    const time = this.restrictToEvents && this.#eventTimes.length > 0
      ? this.#eventTimes[Math.max(0, index)]!
      : runAfter.getTime();
    return Object.freeze({ start: new Date(time), end: new Date(time) });
  }
}

function findEventIndex(times: readonly number[], target: number, exclusive: boolean): number {
  let low = 0;
  let high = times.length;
  while (low < high) {
    const middle = low + Math.floor((high - low) / 2);
    const time = times[middle]!;
    if (time < target || (exclusive && time === target)) {
      low = middle + 1;
    } else {
      high = middle;
    }
  }
  return low;
}
