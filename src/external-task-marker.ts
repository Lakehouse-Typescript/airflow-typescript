import { resolveExternalClearTarget } from './external-clear.js';
import type { ExternalClearTarget } from './external-clear.js';
import { Task } from './task.js';
import type { TaskOptions } from './task.js';

export interface ExternalTaskMarkerOptions extends Omit<TaskOptions,
  'operatorName' | 'templateFields' | 'doXcomPush' | 'multipleOutputs' | 'returnsDagResult'> {
  readonly externalDagId?: string;
  readonly externalTaskId?: string;
  readonly logicalDate?: string | Date | null;
  readonly recursionDepth?: number;
}

export function externalTaskMarker(taskId: string, options: ExternalTaskMarkerOptions = {}): Task<ExternalClearTarget | null> {
  const { externalDagId, externalTaskId, logicalDate, recursionDepth = 10, ...taskOptions } = options;
  if (!Number.isSafeInteger(recursionDepth) || recursionDepth < 1) {
    throw new RangeError('External clear recursion depth must be a positive safe integer.');
  }
  const task = new Task<ExternalClearTarget | null>(taskId, (context, arguments_) =>
    resolveExternalClearTarget({ ...arguments_, logicalDate: arguments_.targetLogicalDate ?? arguments_.logicalDate },
      recursionDepth, context.logicalDate), {
    ...taskOptions,
    operatorName: 'ExternalTaskMarker',
    templateFields: ['externalDagId', 'externalTaskId', 'targetLogicalDate'],
    doXcomPush: false,
    multipleOutputs: false,
    returnsDagResult: false,
  }, { externalClearMarkerDepth: recursionDepth });
  const arguments_ = {
    ...(externalDagId === undefined ? {} : { externalDagId }),
    ...(externalTaskId === undefined ? {} : { externalTaskId }),
    ...(logicalDate === undefined ? {} : { targetLogicalDate: logicalDate instanceof Date ? logicalDate.toISOString() : logicalDate }),
  };
  return Object.keys(arguments_).length === 0 ? task : task.partial(arguments_);
}
