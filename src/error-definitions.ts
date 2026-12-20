export class AssetMaterializationError extends Error {
  constructor(
    message: string,
    readonly statusCode: 404 | 409,
  ) {
    super(message);
    this.name = 'AssetMaterializationError';
  }
}

export class BackfillAlreadyActiveError extends Error {
  constructor(dagId: string) {
    super('Another backfill is already active for DAG "' + dagId + '".');
    this.name = 'BackfillAlreadyActiveError';
  }
}

export class BackfillAlreadyCompletedError extends Error {
  constructor(backfillId: number) {
    super('Backfill "' + backfillId + '" is already completed.');
    this.name = 'BackfillAlreadyCompletedError';
  }
}

export class BackfillNoRunsError extends Error {
  constructor(dagId: string, fromDate: Date, toDate: Date) {
    super(
      'No runs to create for DAG "' +
        dagId +
        '" in the range [' +
        fromDate.toISOString() +
        ', ' +
        toDate.toISOString() +
        '].',
    );
    this.name = 'BackfillNoRunsError';
  }
}

export class BackfillRunIdConflictError extends Error {
  constructor(dagId: string, runId: string) {
    super('DAG run "' + dagId + '/' + runId + '" already exists.');
    this.name = 'BackfillRunIdConflictError';
  }
}

export class ConnectionNotFoundError extends Error {
  constructor(connId: string) {
    super(`Airflow connection "${connId}" was not found.`);
    this.name = 'ConnectionNotFoundError';
  }
}

export class CronScheduleExhaustedError extends RangeError {
  constructor() {
    super('No cron occurrence exists in the requested years.');
    this.name = 'CronScheduleExhaustedError';
  }
}

export class DagRunIdError extends TypeError {
  constructor(message: string) {
    super(message);
    this.name = 'DagRunIdError';
  }
}

export class DagRunLeaseLostError extends Error {
  constructor() {
    super('The DAG run execution lease has expired or is no longer owned.');
    this.name = 'DagRunLeaseLostError';
  }
}

export class DagRunPausedError extends Error {
  constructor() {
    super('DAG run scheduling is paused.');
    this.name = 'DagRunPausedError';
  }
}

export class DagSourceConflictError extends Error {
  constructor(
    readonly dagId: string,
    readonly owner: string,
    readonly claimant: string,
  ) {
    super(
      `DAG "${dagId}" belongs to "${owner}" and cannot be published by "${claimant}".`,
    );
    this.name = 'DagSourceConflictError';
  }
}

export class ExternalClearDepthExceeded extends Error {
  constructor(depth: number, dagId: string) {
    super(
      'Clearing followed more than ' +
        depth +
        ' levels of external clear targets, the last into DAG "' +
        dagId +
        '".',
    );
    this.name = 'ExternalClearDepthExceeded';
  }
}

export class HITLDetailConflictError extends Error {
  constructor(
    message = 'The HITL request changed or is no longer awaiting a response.',
  ) {
    super(message);
    this.name = 'HITLDetailConflictError';
  }
}

export class LoopNonConvergenceError extends Error {
  readonly retryable = false;

  constructor(groupId: string, maxIterations: number, reason: string | null) {
    super(
      `TaskGroup loop "${groupId}" reached maxIterations ${maxIterations} without stopping` +
        (reason === null ? '.' : `: ${reason}`),
    );
    this.name = 'LoopNonConvergenceError';
  }
}

export class ManualDagRunError extends Error {
  constructor(
    message: string,
    readonly statusCode: 400 | 404 | 409 | 422,
  ) {
    super(message);
    this.name = 'ManualDagRunError';
  }
}

export class ParamValidationError extends TypeError {
  constructor(message: string) {
    super(message);
    this.name = 'ParamValidationError';
  }
}

export class TaskExecutionCancelledError extends Error {
  constructor(message = 'Task execution was cleared while it was running.') {
    super(message);
    this.name = 'TaskExecutionCancelledError';
  }
}

export class TaskFailedError extends Error {
  constructor(message = 'Task failed') {
    super(message);
    this.name = 'TaskFailedError';
  }
}

export class TaskInstanceLostError extends Error {
  constructor(message = 'The scheduler stopped while the task was running.') {
    super(message);
    this.name = 'TaskInstanceLostError';
  }
}

export class TaskSkippedError extends Error {
  constructor(message = 'Task skipped') {
    super(message);
    this.name = 'TaskSkippedError';
  }
}

export class TaskSlotClaimExpiredError extends Error {
  constructor() {
    super('The task slot claim has expired or is no longer owned.');
    this.name = 'TaskSlotClaimExpiredError';
  }
}

export class TaskWorkloadConflictError extends Error {
  constructor(workloadId: string) {
    super(
      `Task workload "${workloadId}" conflicts with an existing workload.`,
    );
    this.name = 'TaskWorkloadConflictError';
  }
}

export class TeamOwnershipConflictError extends Error {
  readonly statusCode = 409;
  constructor(message: string) {
    super(message);
    this.name = 'TeamOwnershipConflictError';
  }
}

export class TeamResourceAccessError extends Error {
  constructor() {
    super('A task can modify only variables owned by its own team.');
    this.name = 'TeamResourceAccessError';
  }
}

export class TeamXComAccessError extends Error {
  constructor() {
    super('The task cannot access XComs owned by this team.');
    this.name = 'TeamXComAccessError';
  }
}

export class TriggerDagPausedError extends Error {
  constructor(dagId: string) {
    super('DAG "' + dagId + '" is paused.');
    this.name = 'TriggerDagPausedError';
  }
}

export class TriggerDagRunError extends Error {
  constructor(
    message: string,
    readonly statusCode: 404 | 409,
  ) {
    super(message);
    this.name = 'TriggerDagRunError';
  }
}

export class UnmappableXComLengthPushedError extends RangeError {
  constructor(taskId: string, length: number, limit: number) {
    super(
      `Task "${taskId}" returned ${length} mapping items, exceeding max_map_length ${limit}.`,
    );
    this.name = 'UnmappableXComLengthPushedError';
  }
}

export class UnmappableXComTypePushedError extends TypeError {
  constructor(taskId: string) {
    super(`Task "${taskId}" must return an array or object for mapping.`);
    this.name = 'UnmappableXComTypePushedError';
  }
}

export class VariableNotFoundError extends Error {
  constructor(key: string) {
    super(`Airflow variable "${key}" was not found.`);
    this.name = 'VariableNotFoundError';
  }
}

export class WorkerLeaseLostError extends Error {
  constructor() {
    super('Task worker lease was lost.');
    this.name = 'WorkerLeaseLostError';
  }
}

export class WorkerShutdownError extends Error {
  constructor() {
    super('Worker shutdown requested.');
    this.name = 'WorkerShutdownError';
  }
}

export class XComForMappingNotPushedError extends Error {
  constructor(taskId: string) {
    super(`Task "${taskId}" did not return a value for mapping.`);
    this.name = 'XComForMappingNotPushedError';
  }
}
