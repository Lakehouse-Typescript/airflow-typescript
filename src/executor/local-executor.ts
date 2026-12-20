import { randomUUID } from 'node:crypto';
import { createTaskInstanceId } from '../task-instance-id.js';
import { isDeepStrictEqual } from 'node:util';
import { Asset, AssetAlias } from '../assets.js';
import type { AssetEvent, AssetEventInput, AssetReference } from '../assets.js';
import { validatePartitionKey } from '../partition-mappers/base.js';
import {
  getAirflowConfigBoolean, getAirflowConfigEnvironmentValue, getDefaultPoolTaskSlotCount, getMaxMapLength, getMaxMappedInstances, getMaxTaskRetryDelayMs,
} from '../config.js';
import { createTaskContext, mappedTaskLengthKey, runWithTaskContext } from '../context.js';
import { MAPPED_GROUP_ARGUMENTS } from '../mapped-group-input.js';
import type { TaskContextOptions, TaskExecutionMetadata } from '../context.js';
import { DAG } from '../dag.js';
import { generateDagRunId, validateDagRunId } from '../dag-run-id.js';
import { assertDagRunTypeAllowed, getDagRunDefinitionVersionId, resolveDagRunTriggeredBy } from '../dag-run-types.js';
import { triggerDagRun } from '../trigger-dag-run-service.js';
import { taskDagRuntime } from '../task-dag-runtime.js';
import type { DeadlineRunContext } from '../deadlines.js';
import { waitForAbortable } from '../abort.js';
import { mergeParamDefinitions, resolveParamValues } from '../params.js';
import {
  MAPPING_KWARGS_KEY,
  mappingInputOutputs,
  PokeReturnValue,
  TaskFailedError,
  TaskInstanceLostError,
  TaskSkippedError,
  UnmappableXComLengthPushedError,
  UnmappableXComTypePushedError,
  XComForMappingNotPushedError,
  validateMappingParameterName,
} from '../task.js';
import type { SensorDefinition, Task } from '../task.js';
import type { TaskCallback } from '../callbacks.js';
import type { HITLRequest } from '../hitl.js';
import { getConnectionFromEnvironment, getVariableFromEnvironment } from '../task-client.js';
import type {
  TaskClientGetXComRequest,
  TaskClientRuntime,
  TaskClientSetXComRequest,
  TaskClientStateStoreRead,
} from '../task-client.js';
import type {
  DagRunRecord,
  HITLRequestInput,
  MetadataStore,
  TaskLoopTrajectoryRecord,
  TaskTriggerRecord,
} from '../storage/metadata-store.js';
import { DagSourceConflictError, TeamOwnershipConflictError } from '../storage/metadata-store.js';
import { normalizeHITLRequest } from '../hitl.js';
import { renderTaskMapIndexTemplate } from '../templates.js';
import type { XComRecord } from '../storage/schema.js';
import { TaskDeferralSignal } from '../triggers.js';
import type { JsonValue, TriggerSpecification } from '../triggers.js';
import { isLoopDecision, LoopNonConvergenceError } from '../loops.js';
import type { TaskLoopContext } from '../loops.js';
import { RetryAction, RetryDecision, isRetryDecision } from '../retry-policy.js';
import type { RetryPolicy } from '../retry-policy.js';
import { computeTaskRetryDelayMs } from '../retry-delay.js';
import { computeSensorDelayMs } from '../sensor-delay.js';
import type { TaskGroup } from '../task-group.js';
import type { DagCallbackType, TaskCallbackType, TaskRunner } from './task-runner.js';
import { ExecutorConfiguration } from './executor-configuration.js';
import type {
  DagRun,
  DagRunEvent,
  DagRunResult,
  DagRunState,
  DagRunTriggeredBy,
  DagRunType,
  TaskContext,
  TaskFailure,
  TaskInstance,
  TaskState,
} from '../types.js';
import type { DagRunInfo, DataInterval } from '../timetable/types.js';
import { generateTimetableRunId } from '../timetable/run-id.js';
import { noopMetricRecorder, teamMetricAttributes, withMetricAttributes } from '../metrics.js';
import type { MetricRecorder } from '../metrics.js';
import { TaskExecutionCancelledError } from './task-runner.js';
import {
  DAG_RUN_EXECUTION_LEASE_MS, DagRunDefinitionChangedError, DagRunLeaseLostError, DagRunPausedError, startLeaseHeartbeat,
} from '../dag-run-lease.js';
import type { DagRunExecutionLeaseHeartbeat } from '../dag-run-lease.js';
import { inlineTaskRunner } from './task-runner.js';
import { evaluateTriggerRule, isTerminalTaskState } from '../trigger-rules.js';
import type { TriggerDecision } from '../trigger-rules.js';
import { taskConcurrencyKey, taskConcurrencyUsage, TaskSlotClaimExpiredError } from '../task-concurrency.js';
import type { TaskConcurrencyIdentity } from '../task-concurrency.js';
import { evaluatePastTaskDependency, getPastTaskDependency } from '../past-dependency.js';
import type { PastTaskStates } from '../past-dependency.js';

export interface LocalExecutorOptions {
  readonly maxConcurrency?: number;
  readonly metadataStore?: MetadataStore;
  readonly metrics?: MetricRecorder;
  readonly taskRunner?: TaskRunner;
  readonly taskRunners?: Readonly<Record<string, TaskRunner>>;
  readonly defaultExecutorName?: string;
}

export interface RunOptions {
  readonly runId?: string;
  readonly runType?: DagRunType;
  readonly triggeredBy?: DagRunTriggeredBy | null;
  readonly triggeringUserName?: string | null;
  readonly runAfter?: Date;
  readonly logicalDate?: Date | null;
  readonly partitionKey?: string | null;
  readonly partitionDate?: Date | null;
  readonly dataInterval?: DataInterval | null;
  readonly params?: Readonly<Record<string, unknown>>;
  readonly triggeringAssetEvents?: readonly AssetEvent[];
}

interface DagRunTiming {
  readonly runType: DagRunType;
  readonly partitionKey: string | null;
  readonly partitionDate: Date | null;
  readonly logicalDate: Date | null;
  readonly dataInterval: DataInterval | null;
}

interface MutableTaskInstance {
  readonly dagId: string;
  readonly taskId: string;
  readonly runId: string;
  dagVersionId?: string | null;
  readonly mapIndex: number;
  readonly regionId: string | null;
  readonly regionIndex: number | null;
  state: TaskState;
  tryNumber: number;
  maxTries: number;
  nextRunAt: Date | null;
  rescheduleCount: number;
  rescheduleStartedAt: Date | null;
  retryReason: string | null;
  readonly executor: string;
  readonly queue: string;
  readonly pool: string;
  readonly poolSlots: number;
  startDate: Date | null;
  endDate: Date | null;
  hostname: string | null;
  unixname: string | null;
  pid: number | null;
  queuedWhen: Date | null;
  scheduledWhen: Date | null;
  durationMs: number | null;
  result: unknown;
  error: TaskFailure | null;
  renderedMapIndex: string | null;
}

interface ActiveTaskControl {
  readonly controller: AbortController;
  readonly taskId: string;
  readonly teardown: boolean;
  readonly instance: MutableTaskInstance;
}

interface ActiveTasks {
  readonly executions: Map<string, Promise<void>>;
  readonly controls: Map<string, ActiveTaskControl>;
}

interface LocalPastRun {
  controller: AbortController | null;
  readonly logicalDate: Date;
  readonly runType: DagRunType;
  readonly taskIds: ReadonlySet<string>;
  states: PastTaskStates;
}

interface TaskExecutionOptions {
  readonly executionLease?: string | undefined;
  readonly allowPaused: boolean;
  readonly dag: DAG;
  readonly logicalDate: Date | null;
  readonly partitionKey: string | null;
  readonly partitionDate: Date | null;
  readonly dataInterval: DataInterval | null;
  readonly previousSuccessfulDagRun: DagRun | null;
  readonly getDagRun: () => DagRun;
  readonly dagParams: DAG['paramDefinitions'];
  readonly dagRunConf: Readonly<Record<string, unknown>>;
  readonly dagRunConfOverridesParams: boolean;
  readonly runId: string;
  readonly runSignal: AbortSignal;
  readonly maxActiveTasks: number;
  readonly xcomValues: Map<string, unknown>;
  readonly callbackContextOptions: Map<string, TaskContextOptions>;
  readonly mappedTaskLengths: Map<string, number>;
  readonly triggerEvents: ReadonlyMap<string, JsonValue>;
  readonly triggerFailures: ReadonlyMap<string, TaskFailure>;
  readonly setTaskState: (
    instance: MutableTaskInstance,
    state: TaskState,
    assetEvents?: readonly AssetEventInput[],
    deferral?: {
      readonly specification: TriggerSpecification;
      readonly timeoutMs: number | null;
      readonly timeoutError?: TaskFailure | null;
      readonly executionTimeoutMs?: number | null;
      readonly hitlRequest?: HITLRequestInput;
    },
    slotClaim?: string,
  ) => Promise<void>;
  readonly loadInletEvents: (assets: readonly AssetReference[]) => Promise<Readonly<Record<string, readonly AssetEvent[]>>>;
  readonly triggeringAssetEvents: Readonly<Record<string, readonly AssetEvent[]>>;
  readonly clearTaskXCom: (
    taskId: string,
    mapIndex: number,
    regionId?: string | null,
    regionIndex?: number | null,
  ) => Promise<void>;
  readonly saveXComs: (records: readonly XComRecord[]) => Promise<void>;
  readonly saveTaskInstance: (instance: TaskInstance) => Promise<void>;
  readonly taskClientRuntime: TaskClientRuntime;
  readonly metrics: MetricRecorder;
}

interface PersistedRunResumeState {
  readonly taskInstances: readonly TaskInstance[];
  readonly xcomRecords: readonly XComRecord[];
  readonly loopTrajectories: readonly TaskLoopTrajectoryRecord[];
  readonly triggers: readonly TaskTriggerRecord[];
}

interface OwnedDagRunLease {
  readonly token: string;
  heartbeat: DagRunExecutionLeaseHeartbeat | null;
}

interface PendingTaskExecution {
  readonly task: DAG['tasks'][number];
  readonly instance: MutableTaskInstance;
  readonly arguments_: Readonly<Record<string, unknown>>;
  readonly loop?: TaskLoopContext;
}

interface LoopRegion {
  readonly regionId: string;
  readonly index: number;
  readonly trajectory: number;
  readonly forkedFromRegionId: string | null;
  readonly resumesFromIndex: number | null;
}

interface TaskRegion {
  readonly regionId: string | null;
  readonly regionIndex: number | null;
  readonly loop?: RuntimeLoop;
}

interface RuntimeLoop {
  readonly group: TaskGroup<unknown>;
  readonly regions: LoopRegion[];
  readonly trajectoriesToPersist: TaskLoopTrajectoryRecord[];
  pendingTrajectory: LoopRegion | null;
  complete: boolean;
}

interface InterruptedTaskRecovery {
  readonly decision: RetryDecision;
  readonly notify: (updated: TaskInstance, type: 'retry' | 'failure') => Promise<void>;
}

interface InterruptedRunSnapshot {
  readonly previous: DagRun | null;
  readonly xcomValues: Map<string, unknown>;
  readonly mappedTaskLengths: Map<string, number>;
  readonly triggeringAssetEvents: ReturnType<typeof groupAssetEvents>;
  readonly loopGroups: readonly TaskGroup<unknown>[];
  readonly loops: ReadonlyMap<string, RuntimeLoop>;
}

interface BranchControlFlowPlan {
  readonly skippedTaskIds: ReadonlySet<string>;
}

interface ControlFlowDagIndex {
  readonly dag: DAG;
  readonly downstreamTasksById: ReadonlyMap<string, readonly Task<unknown>[]>;
  readonly controlFlowTasksById: ReadonlyMap<string, readonly Task<unknown>[]>;
  readonly loopGroupByTaskId: ReadonlyMap<string, TaskGroup<unknown> | null>;
  readonly branchPlans: Map<string, { readonly result: unknown; readonly plan: BranchControlFlowPlan }>;
}

export class LocalExecutor {
  readonly maxConcurrency: number;
  readonly metadataStore: MetadataStore | null;
  readonly metrics: MetricRecorder;
  readonly taskRunner: TaskRunner;
  readonly defaultExecutorName: string;
  readonly #taskRunners: ReadonlyMap<string, TaskRunner>;
  readonly #executorConfiguration: ExecutorConfiguration;
  readonly #dagTeams = new WeakMap<DAG, string | null>();
  readonly #taskExecutorNames = new WeakMap<Task<unknown>, string>();
  #initialization: Promise<void> | undefined;
  readonly #taskConcurrencyPool: TaskConcurrencyPool;
  readonly #runAbortControllers = new Map<string, AbortController>();
  readonly #runTimeoutTimers = new Map<string, NodeJS.Timeout>();
  readonly #localPastRuns = new Map<string, Map<string, LocalPastRun>>();

  constructor(options: LocalExecutorOptions = {}) {
    this.maxConcurrency = options.maxConcurrency ?? 4;
    this.metadataStore = options.metadataStore ?? null;
    this.metrics = options.metrics ?? noopMetricRecorder;
    this.#executorConfiguration = new ExecutorConfiguration(getAirflowConfigEnvironmentValue('core', 'executor'),
      options.defaultExecutorName ?? 'LocalExecutor', getAirflowConfigBoolean('core', 'multi_team') === true);
    this.defaultExecutorName = this.#executorConfiguration.defaultName;
    const taskRunners = new Map<string, TaskRunner>(Object.entries(options.taskRunners ?? {}));
    for (const [name, runner] of taskRunners) {
      if (name.trim().length === 0 || name.length > 250 || typeof runner?.run !== 'function') {
        throw new TypeError('Task runner registrations require a valid executor name and runner.');
      }
    }
    const defaultBinding = this.#executorConfiguration.bindings[0]!;
    this.taskRunner = options.taskRunner ?? taskRunners.get(this.defaultExecutorName) ??
      taskRunners.get(defaultBinding.type) ??
      (!this.#executorConfiguration.configured || defaultBinding.type === 'LocalExecutor' ? inlineTaskRunner : undefined)!;
    if (this.taskRunner === undefined) throw new TypeError(`Executor "${this.defaultExecutorName}" has no registered runner.`);
    taskRunners.set(this.defaultExecutorName, this.taskRunner);
    if (!taskRunners.has(defaultBinding.type)) taskRunners.set(defaultBinding.type, this.taskRunner);
    if (this.#executorConfiguration.configured) {
      for (const binding of this.#executorConfiguration.bindings) {
        const localName = binding.team === null ? binding.name : binding.name.slice(binding.team.length + 2);
        const runner = taskRunners.get(binding.name) ?? taskRunners.get(localName) ?? taskRunners.get(binding.type) ??
          (binding.type === 'LocalExecutor' ? inlineTaskRunner : undefined);
        if (runner === undefined) throw new TypeError(`Executor "${binding.name}" has no registered runner.`);
        if (this.#executorConfiguration.teams.length > 0 && runner.supportsMultiTeam !== true) {
          throw new TypeError(`Executor "${binding.name}" must support multi-team execution.`);
        }
        taskRunners.set(binding.name, runner);
      }
    }
    this.#taskRunners = taskRunners;
    if (!Number.isSafeInteger(this.maxConcurrency) || this.maxConcurrency < 1) {
      throw new RangeError('maxConcurrency must be a positive safe integer.');
    }
    this.#taskConcurrencyPool = new TaskConcurrencyPool(this.maxConcurrency, this.metadataStore);
  }

  get executorTeams(): readonly string[] {
    return this.#executorConfiguration.teams;
  }

  initialize(): Promise<void> {
    return this.#initialization ??= (async () => {
      if (this.executorTeams.length === 0) return;
      if (this.metadataStore === null) throw new TypeError('Team executor configuration requires a metadata store.');
      const teams = new Set(await this.metadataStore.listTeams());
      for (const team of this.executorTeams) {
        if (!teams.has(team)) throw new TypeError(`Executor configuration references missing team "${team}".`);
      }
    })();
  }

  resolveExecutorName(team: string | null, requested: string | null = null): string {
    return this.#executorConfiguration.resolve(team, requested);
  }

  #bindDagExecutors(dag: DAG, team: string | null): void {
    const names = dag.tasks.map((task) => [task, this.resolveExecutorName(team, task.executor)] as const);
    const selected = new Set(names.map(([, name]) => name));
    selected.add(this.resolveExecutorName(team));
    for (const alert of dag.deadline) {
      if (alert.callback.kind === 'sync') selected.add(this.resolveExecutorName(team, alert.callback.executor));
    }
    if (team !== null && getAirflowConfigBoolean('core', 'multi_team') === true) {
      for (const name of selected) {
        const runner = this.#taskRunners.get(name);
        if (runner !== undefined && runner.supportsMultiTeam !== true) {
          throw new TypeError(`Executor "${name}" must support multi-team execution.`);
        }
      }
    }
    this.#dagTeams.set(dag, team);
    for (const [task, name] of names) this.#taskExecutorNames.set(task, name);
  }

  async #prepareDagExecutors(dag: DAG): Promise<void> {
    await this.initialize();
    const team = this.metadataStore === null ? dag.teamName : await this.metadataStore.getDagTeamName(dag.dagId);
    this.#bindDagExecutors(dag, team);
  }

  #executorName(task: Task<unknown>): string {
    return this.#taskExecutorNames.get(task) ?? this.resolveExecutorName(null, task.executor);
  }

  #dagExecutorName(dag: DAG, requested: string | null = null): string {
    return this.resolveExecutorName(this.#dagTeams.get(dag) ?? null, requested);
  }

  #assertDagExecutorsConfigured(dag: DAG): void {
    for (const task of dag.tasks) {
      const executorName = this.#executorName(task);
      const runner = this.#taskRunners.get(executorName);
      if (runner === undefined) {
        throw new TypeError(`Task "${task.taskId}" uses unconfigured executor "${executorName}".`);
      }
      if (task.retryPolicyInBundle && runner.runRetryPolicy === undefined) {
        throw new TypeError(`Executor "${executorName}" cannot evaluate task "${task.taskId}" retry policy from its pinned bundle.`);
      }
      if (
        (task.templateMacrosInBundle || task.templateFiltersInBundle) &&
        task.mapIndexTemplate !== null && runner.renderMapIndex === undefined
      ) {
        throw new TypeError(`Executor "${executorName}" cannot render task "${task.taskId}" map index from its pinned bundle.`);
      }
    }
  }

  #taskRunnerForTask(task: Task<unknown>): TaskRunner {
    const executorName = this.#executorName(task);
    const runner = this.#taskRunners.get(executorName);
    if (runner === undefined) {
      throw new TypeError(`Task "${task.taskId}" uses unconfigured executor "${executorName}".`);
    }
    return runner;
  }

  getSerializedDagRuntimeLimitations(dag: DAG, team: string | null = dag.teamName): readonly string[] {
    const limitations = new Set<string>();
    try {
      this.#bindDagExecutors(dag, team);
    } catch (error) {
      return Object.freeze([error instanceof Error ? error.message : String(error)]);
    }
    const hasDagCallbacks = dag.onSuccessCallbacks.length > 0 || dag.onFailureCallbacks.length > 0;
    for (const task of dag.tasks) {
      const executorName = this.#executorName(task);
      const runner = this.#taskRunners.get(executorName);
      if (runner === undefined) {
        limitations.add(`executor "${executorName}" is not configured`);
        continue;
      }
      if (runner.runsPinnedBundleCode !== true) {
        limitations.add(`executor "${executorName}" does not execute pinned bundle code`);
      }
      if (
        (task.onExecuteCallbacks.length > 0 || task.onSuccessCallbacks.length > 0 ||
          task.onFailureCallbacks.length > 0 || task.onRetryCallbacks.length > 0 ||
          task.onSkippedCallbacks.length > 0) &&
        runner.runTaskCallbacks === undefined
      ) {
        limitations.add(`executor "${executorName}" does not support pinned task callbacks`);
      }
      if (hasDagCallbacks && runner.runDagCallbacks === undefined) {
        limitations.add(`executor "${executorName}" does not support pinned DAG callbacks`);
      }
      if (task.retryPolicyInBundle && runner.runRetryPolicy === undefined) {
        limitations.add(`executor "${executorName}" does not support pinned retry policies`);
      }
      if (
        (task.templateMacrosInBundle || task.templateFiltersInBundle) &&
        task.mapIndexTemplate !== null && runner.renderMapIndex === undefined
      ) {
        limitations.add(`executor "${executorName}" does not support pinned template extension rendering`);
      }
    }
    for (const alert of dag.deadline) {
      if (alert.callback.kind === 'async') {
        const executorName = this.#dagExecutorName(dag);
        const runner = this.#taskRunners.get(executorName);
        if (runner === undefined) {
          limitations.add(`deadline callback executor "${executorName}" is not configured`);
        } else if (runner.runsPinnedBundleCode !== true || runner.runAsyncDeadlineCallback === undefined) {
          limitations.add(`executor "${executorName}" does not support pinned async deadline callbacks`);
        }
        continue;
      }
      const executorName = this.#dagExecutorName(dag, alert.callback.executor);
      const runner = this.#taskRunners.get(executorName);
      if (runner === undefined) {
        limitations.add(`deadline callback executor "${executorName}" is not configured`);
      } else if (runner.runDeadlineCallback === undefined) {
        limitations.add(`executor "${executorName}" does not support pinned deadline callbacks`);
      }
    }
    return Object.freeze([...limitations]);
  }

  async runDeadlineCallback(
    dag: DAG,
    deadlineName: string,
    context: DeadlineRunContext,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.#prepareDagExecutors(dag);
    const alert = dag.deadline.find((candidate) => candidate.name === deadlineName);
    if (alert === undefined || alert.callback.kind !== 'sync') {
      throw new Error(`Synchronous deadline callback "${deadlineName}" was not found in DAG "${dag.dagId}".`);
    }
    const executorName = this.#dagExecutorName(dag, alert.callback.executor);
    const runner = this.#taskRunners.get(executorName);
    if (runner === undefined) {
      throw new TypeError(`Deadline callback "${deadlineName}" uses unconfigured executor "${executorName}".`);
    }
    if (runner.runDeadlineCallback !== undefined) {
      signal?.throwIfAborted();
      const operation = runner.runDeadlineCallback(dag, deadlineName, context, signal, executorName);
      if (signal !== undefined && runner.waitsForCancellation !== true) await waitForAbortable(operation, signal);
      else await operation;
      return;
    }
    throw new TypeError(`Executor "${executorName}" does not support synchronous deadline callbacks.`);
  }

  async runAsyncDeadlineCallback(
    dag: DAG,
    deadlineName: string,
    context: DeadlineRunContext,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.#prepareDagExecutors(dag);
    const alert = dag.deadline.find((candidate) => candidate.name === deadlineName);
    if (alert === undefined || alert.callback.kind !== 'async') {
      throw new Error(`Asynchronous deadline callback "${deadlineName}" was not found in DAG "${dag.dagId}".`);
    }
    const executorName = this.#dagExecutorName(dag);
    const runner = this.#taskRunners.get(executorName);
    if (runner === undefined) {
      throw new TypeError(`Deadline callback "${deadlineName}" uses unconfigured executor "${executorName}".`);
    }
    if (runner.runAsyncDeadlineCallback !== undefined) {
      signal?.throwIfAborted();
      const operation = runner.runAsyncDeadlineCallback(dag, deadlineName, context, signal, executorName);
      if (signal !== undefined && runner.waitsForCancellation !== true) await waitForAbortable(operation, signal);
      else await operation;
      return;
    }
    throw new TypeError(`Executor "${executorName}" does not support asynchronous deadline callbacks.`);
  }

  cancelDagRun(dagId: string, runId: string, reason: Error = new TaskExecutionCancelledError('DAG run was timed out.')): boolean {
    const controller = this.#runAbortControllers.get(getDagRunConcurrencyKey(dagId, runId));
    if (controller === undefined) {
      return false;
    }
    if (!controller.signal.aborted) {
      controller.abort(reason);
    }
    return true;
  }

  async run(dag: DAG, options: RunOptions = {}): Promise<DagRunResult> {
    return this.#runInternal(dag, options, null);
  }

  #startOwnedLeaseHeartbeat(
    dagId: string, runId: string, token: string, controller: AbortController, expiresAtMs: number,
  ): DagRunExecutionLeaseHeartbeat {
    const store = this.metadataStore!;
    return startLeaseHeartbeat(
      controller, { expiresAtMs }, () => store.renewDagRunExecutionLease(dagId, runId, token, DAG_RUN_EXECUTION_LEASE_MS),
      (error) => {
        const message = error instanceof Error ? error.message : String(error);
        console.error(`Could not renew the execution lease for ${dagId}/${runId}: ${message}`);
      },
    );
  }

  async #finishOwnedLease(
    dagId: string, runId: string, token: string, heartbeat: DagRunExecutionLeaseHeartbeat, completed: boolean,
  ): Promise<void> {
    try {
      await heartbeat.stop();
      if (completed) await this.metadataStore!.releaseDagRunExecutionLease(dagId, runId, token);
      else await this.metadataStore!.expireDagRunExecutionLease(dagId, runId, token);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      console.error(`Could not release the execution lease for ${dagId}/${runId}: ${message}`);
    }
  }

  async #withOwnedLease<T>(
    dagId: string, runId: string, state: 'queued' | 'running', signal: AbortSignal | undefined,
    operation: (token: string, signal: AbortSignal) => Promise<T>,
  ): Promise<T | null> {
    if (signal?.aborted) throw signal.reason;
    const expiresAtMs = Date.now() + DAG_RUN_EXECUTION_LEASE_MS;
    const token = await this.metadataStore!.claimDagRunExecutionLease(dagId, runId, state, DAG_RUN_EXECUTION_LEASE_MS);
    if (token === null) return null;
    const controller = new AbortController();
    const abort = (): void => controller.abort(signal?.reason);
    signal?.addEventListener('abort', abort, { once: true });
    if (signal?.aborted) abort();
    const heartbeat = this.#startOwnedLeaseHeartbeat(dagId, runId, token, controller, expiresAtMs);
    let completed = false;
    try {
      if (controller.signal.aborted) throw controller.signal.reason;
      const result = await operation(token, controller.signal);
      if (controller.signal.aborted) throw controller.signal.reason;
      completed = true;
      return result;
    } finally {
      signal?.removeEventListener('abort', abort);
      await this.#finishOwnedLease(dagId, runId, token, heartbeat, completed);
    }
  }

  async runPersisted(dag: DAG, record: DagRunRecord, executionLease?: string, signal?: AbortSignal): Promise<DagRunResult | null> {
    if (this.metadataStore === null) {
      throw new Error('Running a persisted DAG run requires a metadata store.');
    }
    await this.#prepareDagExecutors(dag);
    this.#assertDagExecutorsConfigured(dag);
    if (executionLease === undefined) {
      return this.#withOwnedLease(record.dagRun.dagId, record.dagRun.runId, 'queued', signal,
        (token, leaseSignal) => this.runPersisted(dag, record, token, leaseSignal));
    }
    const startedAt = new Date();
    const { dagRun } = record;
    let backfillLimit: { readonly id: number; readonly maxActiveRuns: number } | undefined;
    if (record.backfillId !== null) {
      const backfill = await this.metadataStore.getBackfillRecord(record.backfillId);
      if (backfill === null) {
        return null;
      }
      backfillLimit = { id: backfill.id, maxActiveRuns: backfill.maxActiveRuns };
    }
    const claimed = await this.metadataStore.claimQueuedDagRun(
      dagRun.dagId,
      dagRun.runId,
      startedAt,
      dag.maxActiveRuns,
      backfillLimit,
      executionLease,
      true,
    );
    if (!claimed) {
      return null;
    }
    return this.#runClaimed(dag, record, startedAt, executionLease, signal, true);
  }

  async runClaimed(
    dag: DAG, record: DagRunRecord, startedAt: Date, executionLease: string, signal?: AbortSignal,
  ): Promise<DagRunResult> {
    if (this.metadataStore === null) throw new Error('Running a claimed DAG run requires a metadata store.');
    await this.#prepareDagExecutors(dag);
    this.#assertDagExecutorsConfigured(dag);
    const { dagId, runId } = record.dagRun;
    const current = await this.metadataStore.getDagRun(dagId, runId);
    if (current?.state !== 'running' || !(await this.metadataStore.renewDagRunExecutionLease(dagId, runId, executionLease))) {
      throw new DagRunLeaseLostError();
    }
    return this.#runClaimed(dag, record, startedAt, executionLease, signal);
  }

  async #runClaimed(
    dag: DAG, record: DagRunRecord, startedAt: Date, executionLease?: string, signal?: AbortSignal, allowPaused = false,
  ): Promise<DagRunResult> {
    if (this.metadataStore === null) throw new Error('Running a claimed DAG run requires a metadata store.');
    const { dagRun } = record;
    const [taskInstances, xcomRecords, triggeringAssetEvents, loopTrajectories] = await Promise.all([
      this.metadataStore.listTaskInstances(dagRun.dagId, dagRun.runId),
      this.metadataStore.listXComRecords(dagRun.dagId, dagRun.runId),
      this.metadataStore.getAssetEventsForDagRun(dagRun.dagId, dagRun.runId),
      this.metadataStore.listTaskLoopTrajectories(dagRun.dagId, dagRun.runId),
    ]);
    return this.#runInternal(
      dag,
      {
        runId: dagRun.runId,
        runType: dagRun.runType,
        runAfter: dagRun.runAfter,
        logicalDate: dagRun.logicalDate,
        partitionKey: dagRun.partitionKey,
        partitionDate: dagRun.partitionDate,
        dataInterval:
          dagRun.dataIntervalStart === null || dagRun.dataIntervalEnd === null
            ? null
            : { start: dagRun.dataIntervalStart, end: dagRun.dataIntervalEnd },
        params: record.conf,
        triggeringAssetEvents,
      },
      { record, startedAt, executionLease, allowPaused, resumeState: { taskInstances, xcomRecords, loopTrajectories, triggers: [] } },
      signal,
    );
  }

  async resumePersisted(
    dag: DAG,
    record: DagRunRecord,
    triggers: readonly TaskTriggerRecord[],
    executionLease?: string,
    signal?: AbortSignal,
  ): Promise<DagRunResult> {
    if (this.metadataStore === null) {
      throw new Error('Resuming a persisted DAG run requires a metadata store.');
    }
    await this.#prepareDagExecutors(dag);
    this.#assertDagExecutorsConfigured(dag);
    if (record.dagRun.state !== 'running') {
      throw new Error(`DAG run "${record.dagRun.dagId}/${record.dagRun.runId}" is not running.`);
    }
    if (executionLease === undefined) {
      const { dagId, runId } = record.dagRun;
      const result = await this.#withOwnedLease(dagId, runId, 'running', signal, async (token, leaseSignal) => {
        if (!(await this.metadataStore!.quiesceDagRunWorkloads(dagId, runId, token))) throw new DagRunLeaseLostError();
        const instances = await this.metadataStore!.listTaskInstances(dagId, runId);
        if (instances.some((instance) => instance.state === 'running' || instance.state === 'queued')) {
          throw new DagRunLeaseLostError();
        }
        return this.resumePersisted(dag, record, triggers, token, leaseSignal);
      });
      if (result === null) throw new DagRunLeaseLostError();
      return result;
    }
    const [taskInstances, xcomRecords, triggeringAssetEvents, loopTrajectories] = await Promise.all([
      this.metadataStore.listTaskInstances(record.dagRun.dagId, record.dagRun.runId),
      this.metadataStore.listXComRecords(record.dagRun.dagId, record.dagRun.runId),
      this.metadataStore.getAssetEventsForDagRun(record.dagRun.dagId, record.dagRun.runId),
      this.metadataStore.listTaskLoopTrajectories(record.dagRun.dagId, record.dagRun.runId),
    ]);
    return this.#runInternal(
      dag,
      {
        runId: record.dagRun.runId,
        runType: record.dagRun.runType,
        runAfter: record.dagRun.runAfter,
        logicalDate: record.dagRun.logicalDate,
        partitionKey: record.dagRun.partitionKey,
        partitionDate: record.dagRun.partitionDate,
        dataInterval:
          record.dagRun.dataIntervalStart === null || record.dagRun.dataIntervalEnd === null
            ? null
            : { start: record.dagRun.dataIntervalStart, end: record.dagRun.dataIntervalEnd },
        params: record.conf,
        triggeringAssetEvents,
      },
      {
        record,
        executionLease,
        startedAt: record.dagRun.startDate ?? new Date(),
        resumeState: { taskInstances, xcomRecords, loopTrajectories, triggers },
      },
      signal,
    );
  }

  async prepareInterruptedTaskRecovery(
    dag: DAG,
    record: DagRunRecord,
    instance: TaskInstance,
    lease: string,
    signal: AbortSignal,
  ): Promise<InterruptedTaskRecovery> {
    return this.createInterruptedTaskRecovery(dag, record, lease, signal)(instance);
  }

  /** @internal */
  createInterruptedTaskRecovery(
    dag: DAG, record: DagRunRecord, lease: string, signal: AbortSignal,
  ): (instance: TaskInstance) => Promise<InterruptedTaskRecovery> {
    let snapshot: Promise<InterruptedRunSnapshot> | undefined;
    // Policies and callbacks can change the run's stored context.
    const invalidate = (): void => { snapshot = undefined; };
    const getSnapshot = (): Promise<InterruptedRunSnapshot> => {
      if (snapshot === undefined) {
        const loading = this.#loadInterruptedRunSnapshot(dag, record);
        snapshot = loading;
        void loading.catch(() => { if (snapshot === loading) invalidate(); });
      }
      return snapshot;
    };
    return async (instance) => {
      await this.#prepareDagExecutors(dag);
      return this.#prepareInterruptedTaskRecovery(dag, record, instance, lease, signal, getSnapshot, invalidate);
    };
  }

  async #prepareInterruptedTaskRecovery(
    dag: DAG, record: DagRunRecord, instance: TaskInstance, lease: string, signal: AbortSignal,
    getSnapshot: () => Promise<InterruptedRunSnapshot>, invalidate: () => void,
  ): Promise<InterruptedTaskRecovery> {
    signal.throwIfAborted();
    if (instance.dagId !== record.dagRun.dagId || instance.runId !== record.dagRun.runId) {
      throw new TypeError('Interrupted task does not belong to the recovering DAG run.');
    }
    const task = dag.getTask(instance.taskId);
    const unavailable = {
      decision: RetryDecision.fail('Task definition is unavailable.'),
      notify: async () => {},
    };
    if (task === undefined || this.metadataStore === null) return unavailable;
    const hasPolicy = task.retryPolicy !== null || task.retryPolicyInBundle;
    if (!hasPolicy && task.onRetryCallbacks.length === 0 && task.onFailureCallbacks.length === 0) {
      return { decision: RetryDecision.default(), notify: async () => {} };
    }
    const error = new TaskInstanceLostError();
    const { previous, xcomValues, mappedTaskLengths, triggeringAssetEvents, loopGroups, loops } = await getSnapshot();
    signal.throwIfAborted();
    const run = record.dagRun;
    const context = createTaskCallbackContextOptions(dag, restoreMutableTaskInstance(instance), {
      logicalDate: run.logicalDate,
      partitionKey: run.partitionKey,
      partitionDate: run.partitionDate,
      dataInterval: run.dataIntervalStart === null || run.dataIntervalEnd === null
        ? null : { start: run.dataIntervalStart, end: run.dataIntervalEnd },
      previousSuccessfulDagRun: previous,
      getDagRun: () => run,
      dagParams: dag.paramDefinitions,
      dagRunConf: record.conf,
      dagRunConfOverridesParams: getAirflowConfigBoolean('core', 'dag_run_conf_overrides_params') ?? true,
      xcomValues,
      mappedTaskLengths,
      triggeringAssetEvents,
      taskClientRuntime: createLocalTaskClientRuntime(this.metadataStore, instance.dagId, instance.runId, lease),
    });
    if (context === null) return unavailable;
    const region = taskRegionsFor(task, loopGroups, loops).find((candidate) =>
      candidate.regionId === (instance.regionId ?? null) && candidate.regionIndex === (instance.regionIndex ?? null));
    const contextOptions: TaskContextOptions = {
      ...context, executionLease: lease, signal,
      ...(region?.loop === undefined ? {} : {
        loop: createTaskLoopContext(task.taskId, region.loop, region, xcomValues, mappedTaskLengths),
      }),
    };
    const runner = this.#taskRunnerForTask(task);
    const evaluateInBundle = (task.retryPolicy !== null || task.retryPolicyInBundle) && runner.runRetryPolicy !== undefined
      ? () => runner.runRetryPolicy!(task, error, instance.tryNumber, instance.maxTries, contextOptions, signal,
          this.#executorName(task))
      : undefined;
    let decision: RetryDecision;
    try {
      decision = await evaluateTaskRetryPolicy(task.retryPolicy, error, instance.tryNumber, instance.maxTries,
        createTaskContext(contextOptions), undefined, evaluateInBundle);
    } finally {
      if (hasPolicy) invalidate();
    }
    return {
      decision,
      notify: async (updated, type) => {
        signal.throwIfAborted();
        const callbacks = type === 'retry' ? task.onRetryCallbacks : task.onFailureCallbacks;
        if (callbacks.length === 0) return;
        try {
          const callbackContext = { ...contextOptions, taskInstance: updated, tryNumber: updated.tryNumber };
          const changes = await invokeTaskCallbacks(callbacks, callbackContext, `on_${type}_callback`, {
            kind: 'task', runner, task, executorName: this.#executorName(task), callbackType: type,
          });
          await persistCallbackXComs(this.metadataStore, callbackContext, changes, task.returnsDagResult, lease);
        } finally {
          invalidate();
        }
      },
    };
  }

  async #loadInterruptedRunSnapshot(dag: DAG, record: DagRunRecord): Promise<InterruptedRunSnapshot> {
    const store = this.metadataStore;
    if (store === null) throw new Error('Interrupted task recovery requires a metadata store.');
    const { dagId, runId, logicalDate } = record.dagRun;
    const [instances, xcoms, trajectories, assets, previous] = await Promise.all([
      store.listTaskInstances(dagId, runId),
      store.listXComRecords(dagId, runId),
      store.listTaskLoopTrajectories(dagId, runId),
      store.getAssetEventsForDagRun(dagId, runId),
      logicalDate === null ? Promise.resolve(null) : store.getPreviousSuccessfulDagRun(dagId, logicalDate),
    ]);
    const xcomValues = new Map<string, unknown>();
    for (const xcom of xcoms) {
      xcomValues.set(xcomKey(xcom.taskId, xcom.mapIndex, xcom.key, xcom.regionId ?? null, xcom.regionIndex ?? null), xcom.value);
    }
    const mappedTaskLengths = persistedMappedTaskLengths(dag, instances);
    const loopGroups = dag.taskGroups.filter((group) => group.loopDefinition !== null);
    return {
      previous, xcomValues, mappedTaskLengths, triggeringAssetEvents: groupAssetEvents(assets), loopGroups,
      loops: createRuntimeLoops(dagId, runId, loopGroups, instances, trajectories),
    };
  }

  async #runInternal(
    dag: DAG,
    options: RunOptions,
    existingRun: {
      readonly record: DagRunRecord;
      readonly startedAt: Date;
      readonly executionLease?: string | undefined;
      readonly allowPaused?: boolean;
      readonly resumeState?: PersistedRunResumeState;
    } | null,
    signal?: AbortSignal,
  ): Promise<DagRunResult> {
    if (signal?.aborted) throw signal.reason;
    const runAfter = options.runAfter == null ? new Date() : copyValidDate(options.runAfter, 'runAfter');
    const timing = resolveDagRunTiming(dag, options, runAfter, existingRun !== null);
    const { runType, partitionKey, dataInterval } = timing;
    const runId = options.runId ?? (runType === 'asset_triggered'
      ? generateDagRunId(runType, runAfter, null)
      : generateTimetableRunId(dag.timetable, runType, {
          runAfter, dataInterval, partitionKey: runType === 'scheduled' || runType === 'backfill' ? partitionKey : null,
        }));
    if (existingRun === null) validateDagRunId(runType, runId);
    const key = getDagRunConcurrencyKey(dag.dagId, runId);
    if (this.#runAbortControllers.has(key)) {
      throw new Error(`DAG run "${dag.dagId}/${runId}" is already executing.`);
    }
    const controller = new AbortController();
    const abort = (): void => controller.abort(signal?.reason);
    signal?.addEventListener('abort', abort, { once: true });
    this.#runAbortControllers.set(key, controller);
    const ownedLease: OwnedDagRunLease | null = existingRun === null && this.metadataStore !== null
      ? { token: randomUUID(), heartbeat: null }
      : null;
    const activeTasks: ActiveTasks = { executions: new Map(), controls: new Map() };
    let completed = false;
    try {
      if (existingRun === null) await this.#prepareDagExecutors(dag);
      if (controller.signal.aborted) throw controller.signal.reason;
      this.#assertDagExecutorsConfigured(dag);
      const result = await this.#runInternalBody(
        dag, { ...options, runAfter, runId }, timing, runId, existingRun, controller, ownedLease, activeTasks,
      );
      completed = true;
      return result;
    } catch (error) {
      for (const control of activeTasks.controls.values()) {
        if (error instanceof DagRunPausedError && control.instance.state === 'running') continue;
        control.controller.abort(error instanceof DagRunPausedError || error instanceof DagRunLeaseLostError
          ? error
          : new TaskExecutionCancelledError('DAG run stopped.'));
      }
      await Promise.allSettled(activeTasks.executions.values());
      throw error;
    } finally {
      if (ownedLease?.heartbeat != null) {
        await this.#finishOwnedLease(dag.dagId, runId, ownedLease.token, ownedLease.heartbeat,
          completed && !controller.signal.aborted);
      }
      const pastRun = this.#localPastRuns.get(dag.dagId)?.get(runId);
      if (pastRun?.controller === controller) {
        pastRun.states = new Map([...pastRun.states].map(([taskId, instances]) =>
          [taskId, instances.map(({ state }) => ({ state }))]));
        pastRun.controller = null;
      }
      signal?.removeEventListener('abort', abort);
      const timeout = this.#runTimeoutTimers.get(key);
      if (timeout !== undefined) {
        clearTimeout(timeout);
        this.#runTimeoutTimers.delete(key);
      }
      if (this.#runAbortControllers.get(key) === controller) {
        this.#runAbortControllers.delete(key);
      }
    }
  }

  async #runInternalBody(
    dag: DAG,
    options: RunOptions,
    timing: DagRunTiming,
    runId: string,
    existingRun: {
      readonly record: DagRunRecord;
      readonly startedAt: Date;
      readonly executionLease?: string | undefined;
      readonly allowPaused?: boolean;
      readonly resumeState?: PersistedRunResumeState;
    } | null,
    runController: AbortController,
    ownedLease: OwnedDagRunLease | null,
    activeTasks: ActiveTasks,
  ): Promise<DagRunResult> {
    const metrics = withMetricAttributes(this.metrics, teamMetricAttributes(this.#dagTeams.get(dag)));
    const executionLease = existingRun?.executionLease ?? ownedLease?.token;
    const allowPaused = ownedLease !== null || existingRun?.allowPaused === true;
    const runAfter = options.runAfter === undefined ? new Date() : copyValidDate(options.runAfter, 'runAfter');
    const { runType, partitionKey, partitionDate, logicalDate, dataInterval } = timing;
    const previousSuccessfulDagRun = logicalDate === null
      ? null
      : await this.metadataStore?.getPreviousSuccessfulDagRun(dag.dagId, logicalDate) ?? null;

    const dagRunConf = resolveParamValues({}, options.params ?? {});
    const dagRunConfOverridesParams = getAirflowConfigBoolean('core', 'dag_run_conf_overrides_params') ?? true;
    if (dagRunConfOverridesParams) {
      resolveParamValues(dag.paramDefinitions, dagRunConf);
    }
    await this.metadataStore?.initialize();
    const defaultPoolName = await this.metadataStore?.getDefaultTaskPoolForDag(dag.dagId) ?? 'default_pool';
    const publishedDag = existingRun === null
      ? await this.metadataStore?.getDagDefinitionRecord(dag.dagId)
      : null;
    if (existingRun === null && publishedDag?.sourceRoot == null && publishedDag?.bundleName == null) {
      try {
        await this.metadataStore?.saveDagDefinition(dag.toDefinition(), undefined, undefined, undefined, dag.timetable);
      } catch (error) {
        if (!(error instanceof DagSourceConflictError)) throw error;
      }
    }
    const xcomValues = new Map<string, unknown>();
    for (const record of existingRun?.resumeState?.xcomRecords ?? []) {
      xcomValues.set(xcomKey(
        record.taskId,
        record.mapIndex,
        record.key,
        record.regionId ?? null,
        record.regionIndex ?? null,
      ), structuredClone(record.value));
    }
    const persistedTaskInstances = existingRun?.resumeState?.taskInstances ?? [];
    const emittedAssetEvents: AssetEvent[] = [];
    const triggeringAssetEvents = groupAssetEvents(options.triggeringAssetEvents ?? []);
    const mappedTaskLengths = new Map<string, number>();
    const instances = new Map<string, MutableTaskInstance[]>();
    if (this.metadataStore === null && logicalDate !== null) {
      const runs = this.#localPastRuns.get(dag.dagId) ?? new Map<string, LocalPastRun>();
      runs.set(runId, { controller: runController, logicalDate, runType,
        taskIds: new Set(dag.tasks.map((task) => task.taskId)), states: instances });
      this.#localPastRuns.set(dag.dagId, runs);
    }
    const callbackContextOptions = new Map<string, TaskContextOptions>();
    const mappedArguments = new Map<string, Readonly<Record<string, unknown>>>();
    const initializedTasks = new Set<string>();
    const restoredMappings = new Map<string, boolean>();
    let failFastTaskId = dag.failFast ? persistedTaskInstances.find((instance) => instance.state === 'failed')?.taskId ?? null : null;
    let failFastHandled = false;
    let wakeFailFast = (): void => {};
    const failFastWake = new Promise<void>((resolve) => { wakeFailFast = resolve; });
    const taskControls = activeTasks.controls;
    const stoppedTasks = new Map<string, 'failed' | 'skipped'>();
    const loopGroups = dag.taskGroups.filter((group) => group.loopDefinition !== null);
    const runtimeLoops = createRuntimeLoops(
      dag.dagId,
      runId,
      loopGroups,
      persistedTaskInstances,
      existingRun?.resumeState?.loopTrajectories ?? [],
    );
    const triggerEvents = new Map<string, JsonValue>();
    const triggerFailures = new Map<string, TaskFailure>();
    const events: DagRunEvent[] = [];
    let externallyFinalizedRun: DagRun | null = null;
    let runCreated = existingRun !== null;
    const queuedAt = existingRun?.record.dagRun.queuedAt ?? new Date();
    const triggeredBy = resolveDagRunTriggeredBy(
      runType, existingRun === null ? options.triggeredBy : existingRun.record.dagRun.triggeredBy,
    );
    const triggeringUserName = existingRun?.record.dagRun.triggeringUserName ?? options.triggeringUserName;
    let dagRunStartDate: Date | null = existingRun?.startedAt ?? null;
    let dagRunState: DagRunState = existingRun === null ? 'queued' : 'running';
    let dagRunEndDate: Date | null = null;
    let runVersion: DagRun | null = existingRun?.record.dagRun ?? null;

    const dagRunSnapshot = (): DagRun =>
      Object.freeze({
        dagId: dag.dagId,
        runId,
        ...(runVersion === null ? {} : {
          createdDagVersionId: runVersion.createdDagVersionId ?? null,
          executionDagVersionId: runVersion.executionDagVersionId ?? null,
          bundleName: runVersion.bundleName ?? null,
          bundleVersion: runVersion.bundleVersion ?? null,
          bundleVersioningDisabled: runVersion.bundleVersioningDisabled ?? false,
        }),
        runType,
        triggeredBy,
        ...(triggeringUserName === undefined ? {} : { triggeringUserName }),
        state: dagRunState,
        queuedAt: new Date(queuedAt),
        logicalDate: logicalDate === null ? null : new Date(logicalDate),
        partitionKey,
        partitionDate: partitionDate === null ? null : new Date(partitionDate),
        dataIntervalStart: dataInterval === null ? null : new Date(dataInterval.start),
        dataIntervalEnd: dataInterval === null ? null : new Date(dataInterval.end),
        runAfter: new Date(runAfter),
        startDate: dagRunStartDate === null ? null : new Date(dagRunStartDate),
        endDate: dagRunEndDate === null ? null : new Date(dagRunEndDate),
      });

    const createFallbackTaskCallbackContext = (instance: MutableTaskInstance): TaskContextOptions | null =>
      createTaskCallbackContextOptions(dag, instance, {
        logicalDate,
        partitionKey,
        partitionDate,
        dataInterval,
        previousSuccessfulDagRun,
        getDagRun: dagRunSnapshot,
        dagParams: dag.paramDefinitions,
        dagRunConf,
        dagRunConfOverridesParams,
        xcomValues,
        mappedTaskLengths,
        triggeringAssetEvents,
        taskClientRuntime: createLocalTaskClientRuntime(this.metadataStore, dag.dagId, runId, executionLease),
      });

    const setDagRunState = async (state: DagRunState): Promise<void> => {
      if ((state === 'success' || state === 'failed') && this.metadataStore !== null) {
        const persistedRun = await this.metadataStore.getDagRun(dag.dagId, runId);
        if (persistedRun !== null &&
            (persistedRun.state === 'success' || persistedRun.state === 'failed') &&
            dagRunState === 'running') {
          externallyFinalizedRun = persistedRun;
          return;
        }
      }
      dagRunState = state;
      const timestamp = new Date();
      if (state === 'running' && dagRunStartDate === null) {
        dagRunStartDate = timestamp;
        if (runType === 'scheduled') {
          metrics.timing(
            'dagrun.schedule_delay',
            Math.max(0, timestamp.getTime() - queuedAt.getTime()),
            { component: 'executor', dag_id: dag.dagId, run_type: runType },
          );
        }
      }
      if (state === 'success' || state === 'failed') {
        dagRunEndDate = timestamp;
        const attributes = { component: 'executor', dag_id: dag.dagId, run_type: runType, state };
        metrics.increment(state === 'success' ? 'dagrun.successes' : 'dagrun.failures', 1, attributes);
        if (dagRunStartDate !== null) {
          metrics.timing(
            'dagrun.duration.' + state,
            Math.max(0, timestamp.getTime() - dagRunStartDate.getTime()),
            attributes,
          );
        }
      }
      const event: Extract<DagRunEvent, { type: 'dag_run_state' }> = Object.freeze({
        type: 'dag_run_state',
        dagId: dag.dagId,
        runId,
        state,
        timestamp,
      });
      events.push(event);
      if (this.metadataStore !== null) {
        if (state === 'queued') {
          if (!runCreated) {
            if (ownedLease === null) {
              await this.metadataStore.createDagRun(dagRunSnapshot(), event, dagRunConf);
            } else {
              const expiresAt = new Date(Date.now() + DAG_RUN_EXECUTION_LEASE_MS);
              await this.metadataStore.createDagRun(dagRunSnapshot(), event, dagRunConf, null, {
                token: ownedLease.token, expiresAt,
              });
              ownedLease.heartbeat = this.#startOwnedLeaseHeartbeat(
                dag.dagId, runId, ownedLease.token, runController, expiresAt.getTime(),
              );
            }
            runCreated = true;
          } else {
            await this.metadataStore.recordDagRunState(dagRunSnapshot(), event, executionLease);
          }
        } else if (
          existingRun === null || state === 'success' || state === 'failed'
        ) {
          await this.metadataStore.recordDagRunState(
            dagRunSnapshot(), event, executionLease,
            executionLease === undefined ? undefined : taskDagVersionId ?? null,
          );
        }
      }
      if (state === 'success' || state === 'failed') {
        const callbacks = state === 'success' ? dag.onSuccessCallbacks : dag.onFailureCallbacks;
        const selected = getDagCallbackCandidates(instances, state)[0];
        if (callbacks.length > 0 && selected !== undefined) {
          const key = taskInstanceKey(selected.taskId, selected.mapIndex, selected.regionId, selected.regionIndex);
          const contextOptions = callbackContextOptions.get(key) ?? createFallbackTaskCallbackContext(selected);
          if (contextOptions !== null) {
            callbackContextOptions.set(key, contextOptions);
            const callbackContext = {
              ...contextOptions,
              dagRun: dagRunSnapshot(),
              taskInstance: toTaskInstance(selected),
              reason: state,
            };
            const task = dag.getTask(selected.taskId);
            const callbackDispatch = task === undefined
              ? undefined
              : {
                  kind: 'dag' as const,
                  runner: this.#taskRunnerForTask(task),
                  dag,
                  task,
                  executorName: this.#executorName(task),
                  callbackType: state === 'success' ? 'success' as const : 'failure' as const,
                };
            const callbackName = state === 'success' ? 'DAG on_success_callback' : 'DAG on_failure_callback';
            const changedXComs = await invokeTaskCallbacks(
              callbacks,
              callbackContext,
              callbackName,
              callbackDispatch,
            );
            await persistCallbackXComs(this.metadataStore, callbackContext, changedXComs, task?.returnsDagResult ?? false, executionLease);
          }
        }
      }
    };

    const setTaskState = async (
      instance: MutableTaskInstance,
      state: TaskState,
      assetEventInputs: readonly AssetEventInput[] = [],
      deferral?: {
        readonly specification: TriggerSpecification;
        readonly timeoutMs: number | null;
        readonly timeoutError?: TaskFailure | null;
        readonly executionTimeoutMs?: number | null;
        readonly hitlRequest?: HITLRequestInput;
      },
      slotClaim?: string,
    ): Promise<void> => {
      if (this.metadataStore !== null) {
        const persisted = await this.metadataStore.getTaskInstance(
          instance.dagId,
          instance.runId,
          instance.taskId,
          instance.mapIndex,
          instance.regionId,
          instance.regionIndex,
        );
        if (persisted !== null && isTerminalTaskState(persisted.state) && persisted.state !== state) {
          syncMutableTaskInstance(instance, persisted);
          return;
        }
      }
      const taskKey = taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
      const stopState = stoppedTasks.get(taskKey);
      if (stopState !== undefined) {
        if (instance.state === stopState) return;
        state = stopState;
        assetEventInputs = [];
        instance.result = undefined;
        instance.error = stopState === 'failed' ? toTaskFailure(new Error('Task stopped by DAG fail-fast.')) : null;
        instance.endDate = new Date();
        instance.durationMs = instance.startDate === null ? 0 : instance.endDate.getTime() - instance.startDate.getTime();
      }
      const previousState = instance.state;
      const timestamp = new Date();
      if (['none', 'scheduled', 'queued', 'running'].includes(state) && taskDagVersionId !== undefined) {
        instance.dagVersionId = taskDagVersionId;
      }
      let retryTransition: {
        readonly failedAttempt: TaskInstance;
        readonly failedEvent: Extract<DagRunEvent, { type: 'task_instance_state' }>;
      } | null = null;
      if (state === 'up_for_retry') {
        const failedTryNumber = instance.tryNumber;
        const failedAttempt: TaskInstance = Object.freeze({
          ...toTaskInstance(instance),
          state: 'failed',
          nextRunAt: null,
          rescheduleCount: 0,
          rescheduleStartedAt: null,
          endDate: timestamp,
          durationMs: instance.startDate === null
            ? null
            : Math.max(0, timestamp.getTime() - instance.startDate.getTime()),
        });
        const failedEvent: Extract<DagRunEvent, { type: 'task_instance_state' }> = Object.freeze({
          type: 'task_instance_state',
          dagId: instance.dagId,
          runId,
          taskId: instance.taskId,
          state: 'failed',
          tryNumber: failedTryNumber,
          timestamp,
          error: failedAttempt.error ?? null,
        });
        retryTransition = { failedAttempt, failedEvent };

        instance.tryNumber = failedTryNumber + 1;
        instance.startDate = null;
        instance.endDate = null;
        instance.durationMs = null;
        instance.hostname = null;
        instance.unixname = null;
        instance.pid = null;
        instance.queuedWhen = null;
        instance.scheduledWhen = null;
        instance.rescheduleCount = 0;
        instance.rescheduleStartedAt = null;
        instance.result = undefined;
        instance.error = null;
      }
      if (isTerminalTaskState(state)) {
        instance.nextRunAt = null;
        instance.rescheduleCount = 0;
        instance.rescheduleStartedAt = null;
        if (state !== 'failed') {
          instance.retryReason = null;
        }
      }
      if (state === 'scheduled' && previousState === 'up_for_retry') {
        instance.retryReason = null;
      }
      instance.state = state;
      if (dag.failFast && state === 'failed' && failFastTaskId === null) {
        failFastTaskId = instance.taskId;
        wakeFailFast();
      }
      if (state === 'scheduled') {
        instance.scheduledWhen = timestamp;
        instance.queuedWhen = null;
      } else if (state === 'queued') {
        instance.queuedWhen = timestamp;
      }
      if (retryTransition !== null) {
        const attributes = { component: 'executor', dag_id: dag.dagId, task_id: instance.taskId, state: 'failed' };
        metrics.increment('ti_failures', 1, attributes);
        if (retryTransition.failedAttempt.durationMs !== null) {
          metrics.timing(
            'task.duration',
            Math.max(0, retryTransition.failedAttempt.durationMs),
            attributes,
          );
        }
      }
      if (state === 'success' || state === 'failed') {
        const attributes = { component: 'executor', dag_id: dag.dagId, task_id: instance.taskId, state };
        metrics.increment(state === 'success' ? 'ti_successes' : 'ti_failures', 1, attributes);
        if (instance.durationMs !== null) {
          metrics.timing('task.duration', Math.max(0, instance.durationMs), attributes);
        }
      }
      const event: Extract<DagRunEvent, { type: 'task_instance_state' }> = Object.freeze({
        type: 'task_instance_state',
        dagId: dag.dagId,
        runId,
        taskId: instance.taskId,
        state,
        tryNumber: instance.tryNumber,
        timestamp,
        error: instance.error,
      });
      if (retryTransition !== null) {
        events.push(retryTransition.failedEvent);
      }
      if (slotClaim === undefined) events.push(event);
      const recordedEvents = state === 'success'
        ? assetEventInputs.map((assetEvent) => ({
            ...assetEvent,
            eventId: assetEvent.eventId ?? randomUUID(),
            timestamp: assetEvent.timestamp ?? timestamp,
          }))
        : [];
      if (state === 'deferred' || state === 'awaiting_input') {
        if (this.metadataStore === null || deferral === undefined) {
          throw new Error('Suspending a task requires a metadata store and a serializable trigger.');
        }
        if (state === 'awaiting_input' && deferral.hitlRequest === undefined) {
          throw new Error('An awaiting_input task requires a stored HITL request.');
        }
        const triggerDeadline = deferral.timeoutMs === null
          ? Infinity
          : timestamp.getTime() + deferral.timeoutMs;
        const executionDeadline = deferral.executionTimeoutMs == null || deferral.executionTimeoutMs === 0 || instance.startDate === null
          ? Infinity
          : instance.startDate.getTime() + deferral.executionTimeoutMs;
        const deadline = Math.min(triggerDeadline, executionDeadline);
        const timeoutAt = Number.isFinite(deadline) && deadline <= 8_640_000_000_000_000
          ? new Date(deadline)
          : null;
        const timeoutError = timeoutAt !== null && executionDeadline <= triggerDeadline &&
          deferral.executionTimeoutMs != null
          ? toTaskFailure(new TaskExecutionTimeoutError(instance.taskId, deferral.executionTimeoutMs))
          : deferral.timeoutError ?? undefined;
        await this.metadataStore.deferTaskInstance(
          toTaskInstance(instance),
          event,
          deferral.specification,
          timeoutAt,
          deferral.hitlRequest,
          executionLease,
          timeoutError,
        );
      } else {
        if (retryTransition === null) {
          await this.metadataStore?.recordTaskInstanceState(
            toTaskInstance(instance), event, recordedEvents, slotClaim, executionLease, allowPaused,
            executionLease === undefined ? undefined : taskDagVersionId ?? null,
          );
        } else {
          await this.metadataStore?.recordTaskInstanceRetry(
            retryTransition.failedAttempt,
            retryTransition.failedEvent,
            toTaskInstance(instance),
            event,
            executionLease,
          );
        }
      }
      if (slotClaim !== undefined) events.push(event);
      emittedAssetEvents.push(...recordedEvents.map(toAssetEvent));
      const task = dag.getTask(instance.taskId);
      const callbackType: TaskCallbackType | null = state === 'success'
        ? 'success'
        : state === 'failed'
          ? 'failure'
          : state === 'up_for_retry'
            ? 'retry'
            : null;
      const callbacks = state === 'success'
        ? task?.onSuccessCallbacks
        : state === 'failed'
          ? task?.onFailureCallbacks
          : state === 'up_for_retry'
            ? task?.onRetryCallbacks
            : undefined;
      const key = taskInstanceKey(
        instance.taskId,
        instance.mapIndex,
        instance.regionId,
        instance.regionIndex,
      );
      const callbackContext = callbacks === undefined || callbacks.length === 0
        ? undefined
        : callbackContextOptions.get(key) ?? createFallbackTaskCallbackContext(instance);
      if (callbacks !== undefined && callbackContext != null) {
        callbackContextOptions.set(key, callbackContext);
        const contextOptions = {
          ...callbackContext,
          dagRun: dagRunSnapshot(),
          tryNumber: instance.tryNumber,
          taskInstance: toTaskInstance(instance),
        };
        const callbackDispatch = task === undefined || callbackType === null
          ? undefined
          : {
              kind: 'task' as const,
              runner: this.#taskRunnerForTask(task),
              task,
              executorName: this.#executorName(task),
              callbackType,
            };
        const callbackName = callbackType === 'failure'
          ? 'on_failure_callback'
          : `on_${callbackType}_callback`;
        const changedXComs = await invokeTaskCallbacks(
          callbacks,
          contextOptions,
          callbackName,
          callbackDispatch,
        );
        await persistCallbackXComs(this.metadataStore, contextOptions, changedXComs, task?.returnsDagResult ?? false, executionLease);
      }
    };

    const loadInletEvents = async (
      inlets: readonly AssetReference[],
    ): Promise<Readonly<Record<string, readonly AssetEvent[]>>> => {
      const assetUris = [...new Set(inlets.filter((inlet): inlet is Asset => inlet instanceof Asset).map((asset) => asset.uri))];
      const aliasNames = [...new Set(inlets.filter((inlet): inlet is AssetAlias => inlet instanceof AssetAlias).map((alias) => alias.name))];
      const persistedEvents = this.metadataStore === null
        ? []
        : await Promise.all([
            this.metadataStore.listAssetEvents(assetUris),
            this.metadataStore.listAssetEventsForAliases(aliasNames),
          ]).then(([assetEvents, aliasEvents]) => [...assetEvents, ...aliasEvents]);
      const matchingEvents = new Map<string, AssetEvent>();
      for (const assetEvent of [...persistedEvents, ...emittedAssetEvents]) {
        if (
          assetUris.includes(assetEvent.asset.uri) ||
          (assetEvent.aliases ?? []).some((aliasName) => aliasNames.includes(aliasName))
        ) {
          matchingEvents.set(assetEvent.eventId, assetEvent);
        }
      }
      return groupAssetEvents(
        [...matchingEvents.values()].sort((left, right) =>
          left.timestamp.getTime() - right.timestamp.getTime() || left.eventId.localeCompare(right.eventId),
        ),
      );
    };

    if (existingRun === null) {
      await setDagRunState('queued');
    } else {
      events.push(
        Object.freeze({
          type: 'dag_run_state',
          dagId: dag.dagId,
          runId,
          state: 'queued',
          timestamp: new Date(queuedAt),
        }),
        Object.freeze({
          type: 'dag_run_state',
          dagId: dag.dagId,
          runId,
          state: 'running',
          timestamp: new Date(existingRun.startedAt),
        }),
      );
    }

    let taskDagVersionId = existingRun === null
      ? undefined
      : getDagRunDefinitionVersionId(existingRun.record.dagRun);
    if (taskDagVersionId === undefined && this.metadataStore !== null) {
      const persistedRun = (await this.metadataStore.getDagRunRecord(dag.dagId, runId))?.dagRun;
      runVersion = persistedRun ?? null;
      taskDagVersionId = persistedRun === undefined ? undefined : getDagRunDefinitionVersionId(persistedRun);
    }

    for (const dagTask of dag.tasks) {
      const savedInstances = persistedTaskInstances.filter((instance) => instance.taskId === dagTask.taskId);
      if (savedInstances.length > 0) {
        const restored = savedInstances.map((instance) => {
          const useCurrentTask = !isTerminalTaskState(instance.state) && instance.state !== 'running' &&
            instance.state !== 'restarting' && taskDagVersionId !== undefined &&
            (instance.dagVersionId ?? null) !== taskDagVersionId;
          const pool = dagTask.poolIsDefault ? defaultPoolName : dagTask.pool;
          const resolveDefaultPool = dagTask.poolIsDefault && instance.pool === 'default_pool' &&
            !isTerminalTaskState(instance.state) && instance.state !== 'running' && instance.state !== 'restarting';
          return restoreMutableTaskInstance(useCurrentTask ? {
            ...instance, dagVersionId: taskDagVersionId ?? null, executor: this.#executorName(dagTask),
            queue: dagTask.queue, pool, poolSlots: dagTask.poolSlots,
            maxTries: instance.tryNumber === 0 ? dagTask.retries + 1 : Math.max(instance.maxTries, instance.tryNumber + dagTask.retries),
          } : resolveDefaultPool ? { ...instance, pool } : instance);
        });
        instances.set(dagTask.taskId, restored);
        for (const instance of restored) {
          initializedTasks.add(regionTaskKey(dagTask.taskId, instance.regionId, instance.regionIndex));
          if (instance.state === 'none') {
            await setTaskState(instance, 'scheduled');
          }
        }
        continue;
      }
      instances.set(dagTask.taskId, []);
    }

    const applyReadyTriggers = async (triggers: readonly TaskTriggerRecord[]): Promise<void> => {
      for (const trigger of triggers) {
        const regionId = trigger.regionId ?? null;
        const regionIndex = trigger.regionIndex ?? null;
        const key = taskInstanceKey(trigger.taskId, trigger.mapIndex, regionId, regionIndex);
        const instance = instances.get(trigger.taskId)?.find((item) =>
          item.mapIndex === trigger.mapIndex && sameTaskRegion(item, { regionId, regionIndex }),
        );
        if (instance === undefined || !['deferred', 'awaiting_input', 'scheduled'].includes(instance.state)) continue;
        if (trigger.error === null) {
          triggerFailures.delete(key);
          triggerEvents.set(key, trigger.event);
        } else {
          triggerEvents.delete(key);
          triggerFailures.set(key, trigger.error);
        }
        if (instance.state !== 'scheduled') await setTaskState(instance, 'scheduled');
      }
    };

    if (existingRun?.resumeState !== undefined) {
      for (const dagTask of dag.topologicalOrder) {
        const taskInstances = instances.get(dagTask.taskId) ?? [];
        const regions = uniqueTaskRegions(taskInstances);
        for (const region of regions) {
          const regionInstances = taskInstances.filter((instance) => sameTaskRegion(instance, region));
          if ((dagTask.groupMapping?.task ?? dagTask).mappingInputs.length === 0) {
            mappedArguments.set(taskInstanceKey(dagTask.taskId, -1, region.regionId, region.regionIndex), dagTask.partialArguments);
            continue;
          }
          const mappedInstances = regionInstances.filter((instance) => instance.mapIndex >= 0);
          const lengthKey = mappedTaskLengthKey(dagTask.taskId, region.regionId, region.regionIndex);
          mappedTaskLengths.set(lengthKey, mappedInstances.reduce((length, instance) =>
            instance.state === 'removed' ? length : Math.max(length, instance.mapIndex + 1), 0));
          const removedFromOlderVersion = regionInstances.some((instance) =>
            instance.state === 'removed' && (instance.dagVersionId ?? null) !== (taskDagVersionId ?? null));
          if (removedFromOlderVersion || regionInstances.some((instance) => !isTerminalTaskState(instance.state))) {
            restoredMappings.set(regionTaskKey(dagTask.taskId, region.regionId, region.regionIndex),
              removedFromOlderVersion || regionInstances.every((instance) =>
                instance.state === 'scheduled' || instance.state === 'removed'));
          }
        }
      }

      await applyReadyTriggers(existingRun.resumeState.triggers);
    }

    if (existingRun === null) {
      await setDagRunState('running');
    }
    let clearRequested = false;
    let definitionChangeRequested = false;
    const requestDefinitionReload = (): void => {
      definitionChangeRequested = true;
      clearRequested = true;
    };
    let timedOut = false;
    let timeoutError: unknown;
    let timeoutTransition: Promise<void> | null = null;
    const handleTimeoutError = (error: unknown): void => {
      if (error instanceof DagRunDefinitionChangedError) {
        requestDefinitionReload();
        return;
      }
      timeoutError = error;
      runController.abort(new TaskExecutionCancelledError('DAG run timeout could not be persisted.'));
    };
    const timeoutMs = dag.dagRunTimeoutMs;
    const timeoutStartedAt = dagRunStartDate;
    if (timeoutMs !== undefined && timeoutMs !== null && timeoutMs > 0 && timeoutStartedAt !== null) {
      const expireRun = async (): Promise<void> => {
        if (timedOut || runController.signal.aborted) {
          return;
        }
        if (this.metadataStore === null) {
          await setDagRunState('failed');
          timedOut = true;
          metrics.increment('dagrun.timeouts', 1, {
            component: 'executor',
            dag_id: dag.dagId,
            run_type: runType,
          });
        } else {
          while (true) {
            const result = await this.metadataStore.setDagRunState(
              dag.dagId,
              runId,
              'failed',
              dag.toDefinition().tasks,
              new Date(),
              { timedOut: true, ...(executionLease === undefined ? {} : { expectedDagVersionId: taskDagVersionId ?? null }) },
              executionLease,
            );
            if (result === 'updated') {
              timedOut = true;
              metrics.increment('dagrun.timeouts', 1, {
                component: 'executor',
                dag_id: dag.dagId,
                run_type: runType,
              });
              break;
            }
            const currentRun = await this.metadataStore.getDagRun(dag.dagId, runId);
            if (currentRun === null || currentRun.state === 'success') {
              return;
            }
            if (currentRun.state === 'failed') {
              runController.abort(new TaskExecutionCancelledError('DAG run is already failed.'));
              return;
            }
            await delay(25);
          }
        }
        if (timedOut) {
          runController.abort(new TaskExecutionCancelledError('DAG run timed out.'));
        }
      };
      const deadline = timeoutStartedAt.getTime() + timeoutMs;
      const scheduleTimeout = (): void => {
        const remaining = Math.max(0, deadline - Date.now());
        if (remaining === 0) {
          timeoutTransition = expireRun().catch(handleTimeoutError);
          return;
        }
        const interval = Math.min(remaining, 2_147_483_647);
        const timer = setTimeout(() => {
          if (Date.now() >= deadline) {
            timeoutTransition = expireRun().catch(handleTimeoutError);
          } else {
            scheduleTimeout();
          }
        }, interval);
        timer.unref?.();
        this.#runTimeoutTimers.set(getDagRunConcurrencyKey(dag.dagId, runId), timer);
      };
      scheduleTimeout();
      if (deadline <= Date.now() && timeoutTransition !== null) {
        await timeoutTransition;
      }
    }
    for (const trajectory of [...runtimeLoops.values()].flatMap((loop) => loop.trajectoriesToPersist)) {
      await this.metadataStore?.saveTaskLoopTrajectory(trajectory, executionLease);
    }
    const active = activeTasks.executions;
    const settledExecutions = new Set<string>();
    let schedulingReadFailures = 0;
    let lastSchedulingReadErrorAt = -Infinity;
    const reportSchedulingReadError = (error: unknown): void => {
      try {
        metrics.increment('dagrun.scheduling_read_errors', 1, { component: 'executor', dag_id: dag.dagId });
      } catch {
        // Reporting must not interrupt active tasks.
      }
      const now = Date.now();
      if (now - lastSchedulingReadErrorAt >= 30_000) {
        lastSchedulingReadErrorAt = now;
        const message = error instanceof Error ? error.message : String(error);
        console.error(`Could not read scheduling state for ${dag.dagId}/${runId}: ${message}`);
      }
    };
    const priorityWeights = calculateEffectivePriorityWeights(dag);
    let executionFailed = false;
    let executionError: unknown;
    let pauseRequested = false;
    let loopPersistedTaskInstances: readonly TaskInstance[] = [];
    const controlFlowIndex = createControlFlowDagIndex(dag);

    while (true) {
      if (runController.signal.reason instanceof DagRunLeaseLostError) throw runController.signal.reason;
      if (this.metadataStore !== null) {
        const snapshot = await Promise.all([
          this.metadataStore.getDagRun(dag.dagId, runId),
          this.metadataStore.listTaskInstances(dag.dagId, runId),
          executionLease !== undefined && !allowPaused && !pauseRequested && !runController.signal.aborted
            ? this.metadataStore.isDagRunSchedulingSuspended(dag.dagId, runId)
            : Promise.resolve(false),
        ]).catch((error: unknown) => {
          schedulingReadFailures += 1;
          if (executionLease === undefined || runController.signal.aborted ||
              (schedulingReadFailures >= 3 && [...active.keys()].every((key) => settledExecutions.has(key)))) {
            throw error;
          }
          reportSchedulingReadError(error);
          return null;
        });
        if (snapshot === null) {
          await delay(1000, runController.signal);
          continue;
        }
        schedulingReadFailures = 0;
        const [persistedRun, storedInstances, schedulingSuspended] = snapshot;
        loopPersistedTaskInstances = storedInstances;
        if (dag.failFast && failFastTaskId === null) {
          const failed = storedInstances.find((instance) => instance.state === 'failed' &&
            dag.tasks.some((task) => task.taskId === instance.taskId));
          if (failed !== undefined) {
            failFastTaskId = failed.taskId;
            wakeFailFast();
          }
        }
        const instancesByIdentity = new Map(storedInstances.map((instance) => [
          taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId ?? null, instance.regionIndex ?? null),
          instance,
        ]));
        for (const taskInstances of instances.values()) {
          for (const instance of taskInstances) {
            const key = taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
            const persisted = instancesByIdentity.get(key);
            if (dag.failFast && persisted?.state === 'failed' && !isTerminalTaskState(instance.state)) {
              const control = taskControls.get(key);
              if (control !== undefined) {
                stoppedTasks.set(key, 'failed');
                control.controller.abort(new TaskExecutionCancelledError('Task stopped by DAG fail-fast.'));
              }
            }
            // Active tasks may have newer state than the database snapshot.
            if (persisted !== undefined && (!active.has(key) || isTerminalTaskState(persisted.state))) {
              const keepCurrentSettings = taskDagVersionId != null && instance.dagVersionId === taskDagVersionId &&
                (persisted.dagVersionId ?? null) !== taskDagVersionId &&
                !isTerminalTaskState(persisted.state) && persisted.state !== 'running' && persisted.state !== 'restarting';
              const currentMaxTries = instance.maxTries;
              syncMutableTaskInstance(instance, persisted);
              if (keepCurrentSettings) {
                // A late snapshot can still carry the previous definition's retry budget.
                instance.dagVersionId = taskDagVersionId ?? null;
                instance.maxTries = Math.max(instance.maxTries, currentMaxTries);
              }
            }
          }
        }
        externallyFinalizedRun = persistedRun !== null &&
          (persistedRun.state === 'success' || persistedRun.state === 'failed')
          ? persistedRun
          : null;
        if (executionLease !== undefined && persistedRun !== null && externallyFinalizedRun === null &&
            getDagRunDefinitionVersionId(persistedRun) !== (taskDagVersionId ?? null)) {
          requestDefinitionReload();
        }
        if (executionLease !== undefined && !allowPaused && !pauseRequested && externallyFinalizedRun === null &&
            !runController.signal.aborted && schedulingSuspended) {
          pauseRequested = true;
        }
      }
      if (pauseRequested) {
        for (const control of taskControls.values()) {
          if (['none', 'scheduled', 'up_for_retry', 'up_for_reschedule'].includes(control.instance.state)) {
            control.controller.abort(new DagRunPausedError());
          }
        }
      }
      if (definitionChangeRequested) {
        for (const control of taskControls.values()) {
          if (control.instance.state !== 'running' && !isTerminalTaskState(control.instance.state)) {
            control.controller.abort(new DagRunDefinitionChangedError());
          }
        }
      }
      if (this.metadataStore !== null && externallyFinalizedRun === null && !runController.signal.aborted &&
          active.size > 0 && [...instances.values()].some((group) =>
            group.some((instance) => instance.state === 'deferred' || instance.state === 'awaiting_input'))) {
        await applyReadyTriggers(await this.metadataStore.listFiredTaskTriggersForRun(dag.dagId, runId));
      }
      if (timeoutError !== undefined) {
        throw timeoutError;
      }
      if (failFastTaskId !== null && !failFastHandled) {
        failFastHandled = true;
        for (const [key, control] of taskControls) {
          if (control.taskId === failFastTaskId || control.teardown || isTerminalTaskState(control.instance.state)) continue;
          stoppedTasks.set(key, control.instance.state === 'running' ? 'failed' : 'skipped');
          control.controller.abort(new TaskExecutionCancelledError('Task stopped by DAG fail-fast.'));
        }
      }
      const currentTime = Date.now();
      for (const taskInstances of clearRequested ? [] : instances.values()) {
        for (const instance of taskInstances) {
          const key = taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
          if (active.has(key) || (instance.state !== 'up_for_retry' && instance.state !== 'up_for_reschedule')) {
            continue;
          }
          if ((instance.nextRunAt?.getTime() ?? 0) > currentTime) {
            continue;
          }
          if (instance.state === 'up_for_retry') {
            if (instance.tryNumber > instance.maxTries) {
              instance.endDate = new Date(currentTime);
              instance.durationMs = instance.startDate === null
                ? 0
                : currentTime - instance.startDate.getTime();
              await setTaskState(instance, 'failed');
              continue;
            }
            instance.rescheduleCount = 0;
            instance.rescheduleStartedAt = null;
          }
          instance.nextRunAt = null;
          instance.error = null;
          await setTaskState(instance, 'scheduled');
        }
      }
      if (!pauseRequested && !clearRequested) advanceRuntimeLoops(runtimeLoops, instances, xcomValues);
      const waiting: PendingTaskExecution[] = [];
      let pastDependencyWaiting = false;
      const pastDependencyReasons = new Map<string, string | null>();
      for (const dagTask of pauseRequested || clearRequested || externallyFinalizedRun !== null || runController.signal.aborted
        ? []
        : dag.topologicalOrder) {
        for (const region of taskRegionsFor(dagTask, loopGroups, runtimeLoops)) {
          let taskInstances = (instances.get(dagTask.taskId) ?? [])
            .filter((instance) => sameTaskRegion(instance, region));
          const regionKey = regionTaskKey(dagTask.taskId, region.regionId, region.regionIndex);
          if (!initializedTasks.has(regionKey) && runType !== 'backfill' && logicalDate !== null &&
              ((dagTask.startDate !== null && logicalDate < dagTask.startDate) ||
               (dagTask.endDate !== null && logicalDate > dagTask.endDate))) {
            initializedTasks.add(regionKey);
            continue;
          }
          if (failFastTaskId !== null && dagTask.taskId !== failFastTaskId && !dagTask.isTeardown) {
            if (taskInstances.length === 0 && !initializedTasks.has(regionKey)) {
              const placeholder = createMutableTaskInstance(
                dag, runId, dagTask, -1, region.regionId, region.regionIndex, this.#executorName(dagTask), taskDagVersionId, defaultPoolName,
              );
              instances.set(dagTask.taskId, [...(instances.get(dagTask.taskId) ?? []), placeholder]);
              initializedTasks.add(regionKey);
              placeholder.endDate = new Date();
              placeholder.durationMs = 0;
              await setTaskState(placeholder, 'skipped');
            }
            for (const instance of taskInstances) {
              const key = taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
              if (active.has(key) || isTerminalTaskState(instance.state)) continue;
              const state = instance.state === 'running' ? 'failed' : 'skipped';
              if (state === 'failed') instance.error = toTaskFailure(new Error('Task stopped by DAG fail-fast.'));
              instance.endDate = new Date();
              instance.durationMs = instance.startDate === null ? 0 : instance.endDate.getTime() - instance.startDate.getTime();
              await setTaskState(instance, state);
            }
            continue;
          }
          const upstream = collectUpstreamStates(
            dagTask,
            dag.getUpstreamSetupTasks(dagTask.taskId),
            dag.getTeardownScopeTasks(dagTask.taskId),
            instances,
            region,
            loopGroups,
            runtimeLoops,
          );
          const controlFlowWaiting = dagTask.groupMapping === null && shouldWaitForControlFlowDecision(
            dagTask,
            region,
            -1,
            instances,
            controlFlowIndex,
          );
          const triggerDecision = controlFlowWaiting
            ? 'waiting'
            : dagTask.groupMapping === null && shouldSkipTaskFromControlFlow(dagTask, region, -1, instances, controlFlowIndex)
              ? 'skipped'
              : evaluateTaskTriggerDecision(dagTask, upstream);

          if (restoredMappings.has(regionKey)) {
            if (triggerDecision === 'waiting' || !areMappingSourcesTerminal(dagTask, instances, region, loopGroups)) {
              continue;
            }
            const expandAll = restoredMappings.get(regionKey) === true;
            restoredMappings.delete(regionKey);
            if (triggerDecision !== 'skipped' && triggerDecision !== 'upstream_failed') {
              let expanded: readonly Readonly<Record<string, unknown>>[];
              try {
                expanded = resolveMappedArguments(
                  dagTask, xcomValues, mappedTaskLengths, region.regionId, region.regionIndex, loopGroups,
                );
              } catch (error) {
                for (const instance of taskInstances.filter((item) => item.state === 'scheduled')) {
                  instance.error = toTaskFailure(error);
                  instance.endDate = new Date();
                  instance.durationMs = 0;
                  await setTaskState(instance, 'failed');
                }
                continue;
              }
              const byIndex = new Map(taskInstances.map((instance) => [instance.mapIndex, instance]));
              for (const instance of taskInstances) {
                if (instance.state !== 'scheduled') continue;
                if (instance.mapIndex < 0 && expanded.length === 0) {
                  instance.endDate = new Date();
                  instance.durationMs = 0;
                  await setTaskState(instance, 'skipped');
                } else if (instance.mapIndex < 0 || instance.mapIndex >= expanded.length) {
                  await setTaskState(instance, 'removed');
                }
              }
              if (expandAll && expanded.length === 0 && !byIndex.has(-1)) {
                const placeholder = createMutableTaskInstance(
                  dag, runId, dagTask, -1, region.regionId, region.regionIndex, this.#executorName(dagTask), taskDagVersionId, defaultPoolName,
                );
                instances.set(dagTask.taskId, [...(instances.get(dagTask.taskId) ?? []), placeholder]);
                placeholder.endDate = new Date();
                placeholder.durationMs = 0;
                await setTaskState(placeholder, 'skipped');
              }
              for (const [index, arguments_] of expanded.entries()) {
                let instance = byIndex.get(index);
                if (expandAll && instance?.state === 'removed') {
                  instance.state = 'none';
                  if (taskDagVersionId !== undefined) instance.dagVersionId = taskDagVersionId;
                  instance.tryNumber = Math.max(1, instance.tryNumber + 1);
                  instance.maxTries = Math.max(instance.maxTries, instance.tryNumber + dagTask.retries);
                  instance.startDate = null;
                  instance.endDate = null;
                  instance.durationMs = null;
                  instance.hostname = null;
                  instance.unixname = null;
                  instance.pid = null;
                  instance.queuedWhen = null;
                  instance.scheduledWhen = null;
                  instance.nextRunAt = null;
                  instance.rescheduleCount = 0;
                  instance.rescheduleStartedAt = null;
                  instance.retryReason = null;
                  instance.result = undefined;
                  instance.error = null;
                  await this.metadataStore?.saveTaskInstance(
                    toTaskInstance(instance), executionLease, executionLease === undefined ? undefined : taskDagVersionId ?? null,
                  );
                  await setTaskState(instance, 'scheduled');
                } else if (expandAll && instance === undefined) {
                  instance = createMutableTaskInstance(
                    dag, runId, dagTask, index, region.regionId, region.regionIndex, this.#executorName(dagTask), taskDagVersionId, defaultPoolName,
                  );
                  instances.set(dagTask.taskId, [...(instances.get(dagTask.taskId) ?? []), instance]);
                  await setTaskState(instance, 'scheduled');
                }
                if (instance !== undefined && instance.state !== 'removed') {
                  mappedArguments.set(taskInstanceKey(dagTask.taskId, index, region.regionId, region.regionIndex), arguments_);
                }
              }
              const current = (instances.get(dagTask.taskId) ?? []).filter((instance) => sameTaskRegion(instance, region));
              mappedTaskLengths.set(mappedTaskLengthKey(dagTask.taskId, region.regionId, region.regionIndex),
                current.reduce((length, instance) => instance.state === 'removed'
                  ? length : Math.max(length, instance.mapIndex + 1), 0));
            }
          }

          if (!initializedTasks.has(regionKey)) {
            if (triggerDecision === 'waiting') {
              continue;
            }
            if (triggerDecision === 'skipped' || triggerDecision === 'upstream_failed') {
              const placeholder = createMutableTaskInstance(
                dag, runId, dagTask, -1, region.regionId, region.regionIndex, this.#executorName(dagTask), taskDagVersionId, defaultPoolName,
              );
              instances.set(dagTask.taskId, [...(instances.get(dagTask.taskId) ?? []), placeholder]);
              initializedTasks.add(regionKey);
              if ((dagTask.groupMapping?.task ?? dagTask).mappingInputs.length > 0) {
                mappedTaskLengths.set(mappedTaskLengthKey(dagTask.taskId, region.regionId, region.regionIndex), 0);
              }
              placeholder.endDate = new Date();
              placeholder.durationMs = 0;
              await setTaskState(placeholder, triggerDecision);
              continue;
            }
            if (!areMappingSourcesTerminal(dagTask, instances, region, loopGroups)) {
              continue;
            }
            if ((dagTask.groupMapping?.task ?? dagTask).mappingInputs.length === 0) {
              const instance = createMutableTaskInstance(
                dag, runId, dagTask, -1, region.regionId, region.regionIndex, this.#executorName(dagTask), taskDagVersionId, defaultPoolName,
              );
              instances.set(dagTask.taskId, [...(instances.get(dagTask.taskId) ?? []), instance]);
              mappedArguments.set(
                taskInstanceKey(dagTask.taskId, -1, region.regionId, region.regionIndex),
                dagTask.partialArguments,
              );
              initializedTasks.add(regionKey);
              await setTaskState(instance, 'scheduled');
              taskInstances = [instance];
            } else {
              let expandedArguments: readonly Readonly<Record<string, unknown>>[];
              try {
                expandedArguments = resolveMappedArguments(
                  dagTask,
                  xcomValues,
                  mappedTaskLengths,
                  region.regionId,
                  region.regionIndex,
                  loopGroups,
                );
              } catch (error) {
                const placeholder = createMutableTaskInstance(
                  dag, runId, dagTask, -1, region.regionId, region.regionIndex, this.#executorName(dagTask), taskDagVersionId, defaultPoolName,
                );
                instances.set(dagTask.taskId, [...(instances.get(dagTask.taskId) ?? []), placeholder]);
                initializedTasks.add(regionKey);
                placeholder.error = toTaskFailure(error);
                placeholder.endDate = new Date();
                placeholder.durationMs = 0;
                await setTaskState(placeholder, 'failed');
                continue;
              }
              mappedTaskLengths.set(
                mappedTaskLengthKey(dagTask.taskId, region.regionId, region.regionIndex),
                expandedArguments.length,
              );
              initializedTasks.add(regionKey);
              if (expandedArguments.length === 0) {
                const placeholder = createMutableTaskInstance(
                  dag, runId, dagTask, -1, region.regionId, region.regionIndex, this.#executorName(dagTask), taskDagVersionId, defaultPoolName,
                );
                instances.set(dagTask.taskId, [...(instances.get(dagTask.taskId) ?? []), placeholder]);
                placeholder.endDate = new Date();
                placeholder.durationMs = 0;
                await setTaskState(placeholder, 'skipped');
                continue;
              }
              taskInstances = expandedArguments.map((arguments_, mapIndex) => {
                const instance = createMutableTaskInstance(
                  dag, runId, dagTask, mapIndex, region.regionId, region.regionIndex, this.#executorName(dagTask), taskDagVersionId, defaultPoolName,
                );
                mappedArguments.set(
                  taskInstanceKey(dagTask.taskId, mapIndex, region.regionId, region.regionIndex),
                  arguments_,
                );
                return instance;
              });
              instances.set(dagTask.taskId, [...(instances.get(dagTask.taskId) ?? []), ...taskInstances]);
              for (const instance of taskInstances) {
                await setTaskState(instance, 'scheduled');
              }
            }
          }

          taskInstances = (instances.get(dagTask.taskId) ?? [])
            .filter((instance) => sameTaskRegion(instance, region));
          for (const instance of taskInstances) {
            const key = taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
            if (instance.state !== 'scheduled' || active.has(key)) {
              continue;
            }
            if (shouldWaitForControlFlowDecision(
              dagTask,
              region,
              instance.mapIndex,
              instances,
              controlFlowIndex,
            )) {
              continue;
            }
            const controlFlowSkipped = shouldSkipTaskFromControlFlow(
              dagTask,
              region,
              instance.mapIndex,
              instances,
              controlFlowIndex,
            );
            const instanceUpstream = dagTask.groupMapping === null ? upstream : collectUpstreamStates(
              dagTask, dag.getUpstreamSetupTasks(dagTask.taskId), dag.getTeardownScopeTasks(dagTask.taskId),
              instances, region, loopGroups, runtimeLoops,
              instance.mapIndex,
            );
            const dependencyDecision = controlFlowSkipped
              ? 'skipped'
              : evaluateTaskTriggerDecision(dagTask, instanceUpstream);
            if (dependencyDecision === 'waiting') {
              continue;
            }
            if (dependencyDecision === 'skipped' || dependencyDecision === 'upstream_failed') {
              instance.endDate = new Date();
              instance.durationMs = 0;
              await setTaskState(instance, dependencyDecision);
              continue;
            }
            if (dagTask.dependsOnPast) {
              if (!pastDependencyReasons.has(dagTask.taskId)) {
                const downstreamIds = (controlFlowIndex.downstreamTasksById.get(dagTask.taskId) ?? [])
                  .map((task) => task.taskId);
                let reason: string | null = null;
                if (this.metadataStore !== null) {
                  reason = await getPastTaskDependency(this.metadataStore,
                    { dagId: dag.dagId, runId, logicalDate, runType }, dag.catchup, dagTask, downstreamIds);
                } else if (logicalDate !== null) {
                  const priorRuns = [...(this.#localPastRuns.get(dag.dagId)?.values() ?? [])]
                    .filter((run) => run.logicalDate < logicalDate && (!dag.catchup || run.runType !== 'manual'))
                    .sort((left, right) => right.logicalDate.getTime() - left.logicalDate.getTime());
                  const hasPriorTask = dagTask.ignoreFirstDependsOnPast &&
                    [...(this.#localPastRuns.get(dag.dagId)?.values() ?? [])].some((run) =>
                      run.logicalDate < logicalDate && (run.states.get(dagTask.taskId)?.length ?? 0) > 0);
                  const previous = priorRuns[0];
                  reason = dag.catchup && dagTask.startDate !== null && previous !== undefined &&
                    previous.logicalDate < dagTask.startDate ? null
                    : dagTask.ignoreFirstDependsOnPast && previous?.controller !== null &&
                    previous?.taskIds.has(dagTask.taskId) && (previous.states.get(dagTask.taskId)?.length ?? 0) === 0
                    ? 'The previous task instance has not been created yet.'
                    : evaluatePastTaskDependency(dagTask, downstreamIds, previous?.states ?? null, hasPriorTask);
                }
                pastDependencyReasons.set(dagTask.taskId, reason);
              }
              if (pastDependencyReasons.get(dagTask.taskId) !== null) {
                pastDependencyWaiting = true;
                continue;
              }
            }
            waiting.push({
              task: dagTask,
              instance,
              arguments_: mappedArguments.get(key) ?? dagTask.partialArguments,
              ...(region.loop === undefined ? {} : {
                loop: createTaskLoopContext(
                  dagTask.taskId,
                  region.loop,
                  region,
                  xcomValues,
                  mappedTaskLengths,
                ),
              }),
            });
          }
        }
      }

      waiting.sort((left, right) => {
        const priorityDifference =
          (priorityWeights.get(right.task.taskId) ?? 0) - (priorityWeights.get(left.task.taskId) ?? 0);
        return priorityDifference ||
          (left.instance.regionIndex ?? 0) - (right.instance.regionIndex ?? 0) ||
          left.instance.mapIndex - right.instance.mapIndex;
      });
      for (const pending of waiting) {
        const { task: dagTask, instance, arguments_ } = pending;
        const key = taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
        if (active.has(key) || (failFastTaskId !== null && dagTask.taskId !== failFastTaskId && !dagTask.isTeardown)) {
          continue;
        }
        const controller = new AbortController();
        taskControls.set(key, { controller, taskId: dagTask.taskId, teardown: dagTask.isTeardown, instance });
        const execution = this.#executeTask(dagTask, instance, arguments_, {
            executionLease,
            allowPaused,
            dag,
            logicalDate,
            partitionKey,
            partitionDate,
            dataInterval,
            previousSuccessfulDagRun,
            getDagRun: dagRunSnapshot,
            dagParams: dag.paramDefinitions,
            dagRunConf,
            dagRunConfOverridesParams,
            runId,
            maxActiveTasks: dag.maxActiveTasks,
            runSignal: AbortSignal.any([runController.signal, controller.signal]),
            xcomValues,
            callbackContextOptions,
            mappedTaskLengths,
            triggerEvents,
            triggerFailures,
            setTaskState,
            loadInletEvents,
            triggeringAssetEvents,
            clearTaskXCom: (taskId, mapIndex, regionId = null, regionIndex = null) =>
              this.metadataStore?.clearTaskXCom(dag.dagId, runId, taskId, mapIndex, regionId, regionIndex, executionLease) ?? Promise.resolve(),
            saveXComs: (records) => this.metadataStore?.saveXComs(records, executionLease) ?? Promise.resolve(),
            saveTaskInstance: (taskInstance) => this.metadataStore?.saveTaskInstance(
              taskInstance, executionLease, executionLease === undefined ? undefined : taskDagVersionId ?? null,
            ) ?? Promise.resolve(),
            taskClientRuntime: createLocalTaskClientRuntime(this.metadataStore, dag.dagId, runId, executionLease),
            metrics,
          }, priorityWeights.get(dagTask.taskId) ?? dagTask.priorityWeight, pending.loop);
        // Observe failures even while metadata reads are being retried.
        void execution.then(() => settledExecutions.add(key), () => settledExecutions.add(key));
        active.set(key, execution);
      }

      if (failFastTaskId !== null && !failFastHandled) continue;

      if (active.size === 0) {
        if (externallyFinalizedRun !== null) {
          return Object.freeze({
            dagRun: externallyFinalizedRun,
            taskInstances: Object.freeze([...loopPersistedTaskInstances]),
            events: Object.freeze(events.map(freezeEvent)),
          });
        }
        if (timedOut) {
          for (const task of dag.tasks) {
            if ((instances.get(task.taskId)?.length ?? 0) > 0) {
              continue;
            }
            const placeholder = createMutableTaskInstance(
              dag,
              runId,
              task,
              -1,
              null,
              null,
              this.#executorName(task),
              taskDagVersionId,
              defaultPoolName,
            );
            instances.set(task.taskId, [placeholder]);
            placeholder.endDate = new Date();
            placeholder.durationMs = 0;
            await setTaskState(placeholder, 'skipped');
          }
          for (const instance of [...instances.values()].flat()) {
            if (isTerminalTaskState(instance.state)) {
              continue;
            }
            instance.error = null;
            instance.endDate = new Date();
            instance.durationMs = instance.startDate === null
              ? 0
              : instance.endDate.getTime() - instance.startDate.getTime();
            await setTaskState(instance, 'skipped');
          }
          return Object.freeze({
            dagRun: dagRunSnapshot(),
            taskInstances: Object.freeze([...instances.values()].flat().map(toTaskInstance)),
            events: Object.freeze(events.map(freezeEvent)),
          });
        }
        if (executionFailed) {
          throw executionError;
        }
        if (clearRequested) {
          await setDagRunState('queued');
          const dagRun = dagRunSnapshot();
          return Object.freeze({
            dagRun,
            taskInstances: Object.freeze([...instances.values()].flat().map(toTaskInstance)),
            events: Object.freeze(events.map(freezeEvent)),
          });
        }
        if (runController.signal.aborted) {
          throw taskCancellationForSignal(runController.signal);
        }
        if (pauseRequested) {
          const unfinished = [...instances.values()].flat().some((instance) => !isTerminalTaskState(instance.state));
          const missing = dag.tasks.some((task) => taskRegionsFor(task, loopGroups, runtimeLoops)
            .some((region) => !initializedTasks.has(regionTaskKey(task.taskId, region.regionId, region.regionIndex))));
          if (unfinished || missing) throw new DagRunPausedError();
        }
        if (advanceRuntimeLoops(runtimeLoops, instances, xcomValues)) {
          continue;
        }
        const unfinished = [...instances.values()].flat().filter((instance) => !isTerminalTaskState(instance.state));
        if (unfinished.length === 0) {
          const missing = dag.tasks.flatMap((task) => taskRegionsFor(task, loopGroups, runtimeLoops)
            .filter((region) => !initializedTasks.has(regionTaskKey(task.taskId, region.regionId, region.regionIndex)))
            .map((region) => task.taskId + (region.regionIndex === null ? '' : `[iteration ${region.regionIndex}]`)));
          if (missing.length > 0) {
            await setDagRunState('failed');
            throw new Error(`DAG run "${runId}" could not schedule tasks: ${missing.join(', ')}.`);
          }
          break;
        }
        const nextRescheduleAt = getNextTaskRescheduleAt(unfinished, active);
        if (pastDependencyWaiting && !unfinished.some((instance) =>
          instance.state === 'deferred' || instance.state === 'awaiting_input')) {
          await delay(Math.min(500, Math.max(0, (nextRescheduleAt ?? Infinity) - Date.now())), runController.signal);
          if (runController.signal.aborted && !timedOut) throw taskCancellationForSignal(runController.signal);
          continue;
        }
        if (nextRescheduleAt !== null) {
          const waitMs = Math.max(0, nextRescheduleAt - Date.now());
          await delay(executionLease === undefined ? waitMs : Math.min(waitMs, 500), runController.signal);
          continue;
        }
        if (unfinished.some((instance) => instance.state === 'deferred' || instance.state === 'awaiting_input')) {
          break;
        }
        await setDagRunState('failed');
        throw new Error(
          `DAG run "${runId}" could not schedule tasks: ${unfinished.map((instance) =>
            instance.taskId + '[' + instance.mapIndex +
            (instance.regionIndex === null ? '' : `, iteration ${instance.regionIndex}`) + ']').join(', ')}.`,
        );
      }

      const nextRescheduleAt = getNextTaskRescheduleAt([...instances.values()].flat(), active);
      const waitingForTrigger = this.metadataStore !== null && [...instances.values()].some((group) =>
        group.some((instance) => instance.state === 'deferred' || instance.state === 'awaiting_input'));
      const pollDependencies = pastDependencyWaiting || waitingForTrigger ||
        (dag.failFast && this.metadataStore !== null && !failFastHandled);
      const nextWakeAt = runController.signal.aborted ? null
        : pollDependencies ? Math.min(nextRescheduleAt ?? Infinity, Date.now() + 500) : nextRescheduleAt;
      const scheduleTimer = nextWakeAt === null
        ? null
        : createAbortableTimer(Math.max(0, nextWakeAt - Date.now()), runController.signal);
      const schedulingMonitor = executionLease !== undefined && this.metadataStore !== null &&
          !pauseRequested && !definitionChangeRequested && !runController.signal.aborted
        ? new AbortController()
        : null;
      const finished = await Promise.race([
        ...[...active].map(([taskKey, promise]) => promise
          .then(() => ({ type: 'task' as const, taskKey, cleared: false as const, failed: false as const, error: undefined }))
          .catch((error: unknown) => error instanceof TaskExecutionCancelledError
            ? { type: 'task' as const, taskKey, cleared: true as const, failed: false as const, error: undefined }
            : { type: 'task' as const, taskKey, cleared: false as const, failed: true as const, error })),
        ...(scheduleTimer === null ? [] : [scheduleTimer.promise.then(() => ({ type: 'schedule' as const }))]),
        ...(schedulingMonitor === null || this.metadataStore === null ? [] : [
          waitForDagRunSchedulingChange(this.metadataStore, dag.dagId, runId, taskDagVersionId ?? null, !allowPaused,
            AbortSignal.any([schedulingMonitor.signal, runController.signal]), reportSchedulingReadError)
            .then((change) => ({ type: change ?? 'schedule' as const })),
        ]),
        ...(dag.failFast && !failFastHandled && !runController.signal.aborted
          ? [failFastWake.then(() => ({ type: 'schedule' as const }))] : []),
      ]).finally(() => {
        scheduleTimer?.cancel();
        schedulingMonitor?.abort();
      });
      if (finished.type === 'pause') {
        if (!runController.signal.aborted) pauseRequested = true;
        continue;
      }
      if (finished.type === 'definition') {
        requestDefinitionReload();
        continue;
      }
      if (finished.type !== 'task') {
        continue;
      }
      active.delete(finished.taskKey);
      settledExecutions.delete(finished.taskKey);
      const stopped = stoppedTasks.get(finished.taskKey);
      const control = taskControls.get(finished.taskKey);
      if (stopped !== undefined && control !== undefined) {
        const { instance } = control;
        clearXComForTask(xcomValues, instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
        await this.metadataStore?.clearTaskXCom(dag.dagId, runId, instance.taskId, instance.mapIndex,
          instance.regionId, instance.regionIndex, executionLease);
        if (!isTerminalTaskState(control.instance.state)) await setTaskState(control.instance, stopped);
        taskControls.delete(finished.taskKey);
        continue;
      }
      taskControls.delete(finished.taskKey);
      if (finished.cleared) {
        clearRequested = true;
      } else if (finished.failed) {
        if (finished.error instanceof DagRunDefinitionChangedError) {
          requestDefinitionReload();
        } else if (finished.error instanceof DagRunPausedError) {
          pauseRequested = true;
        } else {
          clearRequested = true;
          executionFailed = true;
          executionError = finished.error;
        }
      }
    }

    if (timeoutTransition !== null) {
      await timeoutTransition;
    }
    if (timeoutError !== undefined) {
      throw timeoutError;
    }
    const finalInstances = [...instances.values()].flat();
    if (this.metadataStore !== null) {
      const persistedRun = await this.metadataStore.getDagRun(dag.dagId, runId);
      if (persistedRun !== null && (persistedRun.state === 'success' || persistedRun.state === 'failed')) {
        externallyFinalizedRun = persistedRun;
        const persistedTaskInstances = await this.metadataStore.listTaskInstances(dag.dagId, runId);
        return Object.freeze({
          dagRun: persistedRun,
          taskInstances: Object.freeze([...persistedTaskInstances]),
          events: Object.freeze(events.map(freezeEvent)),
        });
      }
    }
    if (finalInstances.some((instance) => instance.state === 'deferred' || instance.state === 'awaiting_input')) {
      const dagRun = dagRunSnapshot();
      return Object.freeze({
        dagRun,
        taskInstances: Object.freeze(finalInstances.map(toTaskInstance)),
        events: Object.freeze(events.map(freezeEvent)),
      });
    }
    const failed = timedOut || failFastTaskId !== null || dag.runStateLeaves.some((leafTask) => {
      return (instances.get(leafTask.taskId) ?? []).some(
        (instance) => instance.state === 'failed' || instance.state === 'upstream_failed',
      );
    });
    await setDagRunState(failed ? 'failed' : 'success');
    const dagRun = externallyFinalizedRun ?? dagRunSnapshot();
    const completedTaskInstances = externallyFinalizedRun !== null && this.metadataStore !== null
      ? await this.metadataStore.listTaskInstances(dag.dagId, runId)
      : finalInstances.map(toTaskInstance);

    return Object.freeze({
      dagRun,
      taskInstances: Object.freeze([...completedTaskInstances]),
      events: Object.freeze(events.map(freezeEvent)),
    });
  }

  runScheduled(
    dag: DAG,
    runInfo: DagRunInfo,
    options: Omit<RunOptions, 'runType' | 'runAfter' | 'logicalDate' | 'partitionKey' | 'partitionDate' | 'dataInterval'> = {},
  ): Promise<DagRunResult> {
    return this.run(dag, {
      ...options,
      runId: options.runId ?? generateTimetableRunId(dag.timetable, 'scheduled', runInfo),
      runType: 'scheduled',
      runAfter: runInfo.runAfter,
      logicalDate: runInfo.logicalDate,
      partitionKey: runInfo.partitionKey ?? null,
      partitionDate: runInfo.partitionDate ?? null,
      dataInterval: runInfo.dataInterval,
    });
  }

  async #executeTask(
    dagTask: DAG['tasks'][number],
    instance: MutableTaskInstance,
    arguments_: Readonly<Record<string, unknown>>,
    options: TaskExecutionOptions,
    priorityWeight: number,
    loop?: TaskLoopContext,
  ): Promise<void> {
    await this.#executeTaskWithSlot(dagTask, instance, arguments_, options, priorityWeight, loop);
  }

  async #executeTaskWithSlot(
    dagTask: DAG['tasks'][number],
    instance: MutableTaskInstance,
    arguments_: Readonly<Record<string, unknown>>,
    options: TaskExecutionOptions,
    priorityWeight: number,
    loop?: TaskLoopContext,
  ): Promise<void> {
    if (options.runSignal.reason instanceof DagRunLeaseLostError) throw options.runSignal.reason;
    if (options.runSignal.reason instanceof DagRunPausedError) throw options.runSignal.reason;
    if (options.runSignal.aborted) {
      instance.error = null;
      instance.endDate = new Date();
      instance.durationMs = instance.startDate === null
        ? 0
        : instance.endDate.getTime() - instance.startDate.getTime();
      await options.setTaskState(instance, 'skipped');
      return;
    }
    if (dagTask.sensorOptions !== null) {
      await this.#executeSensorTaskWithSlot(
        dagTask,
        instance,
        arguments_,
        options,
        priorityWeight,
        dagTask.sensorOptions,
        loop,
      );
      return;
    }

    let firstStartedAt: number | null = instance.startDate?.getTime() ?? null;
    const key = taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
    const initialAttempt = Math.max(1, instance.tryNumber);
    const hasResumeTrigger = options.triggerEvents.has(key) || options.triggerFailures.has(key);
    let resumeAvailable = hasResumeTrigger;
    const getPersistedTerminalTaskInstance = async (): Promise<TaskInstance | null> => {
      if (this.metadataStore === null) {
        return null;
      }
      const persisted = await this.metadataStore.getTaskInstance(
        instance.dagId,
        instance.runId,
        instance.taskId,
        instance.mapIndex,
        instance.regionId,
        instance.regionIndex,
      );
      return persisted !== null && isTerminalTaskState(persisted.state) ? persisted : null;
    };

    const maxAttempts = Math.max(dagTask.retries + 1, instance.maxTries);
    for (let attempt = initialAttempt; attempt <= maxAttempts; attempt += 1) {
      const terminalTaskInstance = await getPersistedTerminalTaskInstance();
      if (terminalTaskInstance !== null) {
        syncMutableTaskInstance(instance, terminalTaskInstance);
        return;
      }
      if (attempt > instance.tryNumber) {
        instance.hostname = null;
        instance.unixname = null;
        instance.pid = null;
      }
      instance.tryNumber = attempt;
      if (instance.state !== 'scheduled') {
        await options.setTaskState(instance, 'scheduled');
      }
      const resumeThisAttempt = resumeAvailable && attempt === initialAttempt;
      let admission: TaskSlotAdmission;
      const taskLogWriter = createTaskInstanceLogWriter(this.metadataStore, instance, attempt);
      let retryContextOptions: TaskContextOptions | null = null;
      try {
        admission = await this.#taskConcurrencyPool.acquire({
          identity: instance,
          maxActiveTisPerDag: dagTask.maxActiveTisPerDag,
          maxActiveTisPerDagRun: dagTask.maxActiveTisPerDagRun,
          dagId: instance.dagId,
          runId: options.runId,
          maxActiveTasks: options.maxActiveTasks,
          poolName: instance.pool,
          poolSlots: dagTask.poolSlots,
          priorityWeight,
          signal: options.runSignal,
          executionLease: options.executionLease,
          allowPaused: options.allowPaused,
        });
      } catch (error) {
        if (error instanceof TaskInstanceFinalizedError) {
          syncMutableTaskInstance(instance, error.instance);
          return;
        }
        if (error instanceof DagRunPausedError || options.runSignal.reason instanceof DagRunPausedError) {
          throw error instanceof DagRunPausedError ? error : options.runSignal.reason;
        }
        if (options.runSignal.aborted) {
          instance.error = null;
          instance.endDate = new Date();
          instance.durationMs = instance.startDate === null
            ? 0
            : instance.endDate.getTime() - instance.startDate.getTime();
          await options.setTaskState(instance, 'skipped');
          return;
        }
        instance.error = toTaskFailure(error);
        instance.endDate = new Date();
        instance.durationMs = firstStartedAt === null ? 0 : instance.endDate.getTime() - firstStartedAt;
        await options.setTaskState(instance, 'failed');
        await options.saveTaskInstance(toTaskInstance(instance));
        return;
      }

      try {
        if (options.runSignal.reason instanceof DagRunPausedError) throw options.runSignal.reason;
        if (firstStartedAt === null) {
          firstStartedAt = Date.now();
          instance.startDate = new Date(firstStartedAt);
        }
        instance.tryNumber = attempt;
        await options.setTaskState(instance, 'queued', [], undefined, admission.token ?? undefined);
        if (isTerminalTaskState(instance.state)) return;
        if (options.runSignal.reason instanceof DagRunPausedError) {
          instance.state = 'scheduled';
          instance.queuedWhen = null;
          throw options.runSignal.reason;
        }
        if (!resumeThisAttempt) {
          clearXComForTask(options.xcomValues, dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
          await options.clearTaskXCom(dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
        }
        await options.setTaskState(instance, 'running', [], undefined, admission.token ?? undefined);
        if (isTerminalTaskState(instance.state)) return;
        admission.markStarted();
        resumeAvailable = false;

        let savingSuccess = false;
        try {
          const resumeFailure = resumeThisAttempt ? options.triggerFailures.get(key) : undefined;
          if (resumeFailure !== undefined) {
            const error = new Error(resumeFailure.message);
            error.name = resumeFailure.name;
            throw error;
          }
          if (resumeThisAttempt && dagTask.executionTimeoutMs !== null && dagTask.executionTimeoutMs > 0 &&
              Date.now() - firstStartedAt >= dagTask.executionTimeoutMs) {
            throw new TaskExecutionTimeoutError(dagTask.taskId, dagTask.executionTimeoutMs);
          }
          const outletEventExtras = new Map<string, Readonly<Record<string, unknown>>>();
          const outletAliasEvents = new Map<string, AssetEventInput>();
          const outletPartitionEvents = new Map<string, AssetEventInput>();
          const contextOptions: TaskContextOptions = {
            taskDagRuntime: taskDagRuntime(options.dag, dagTask.taskId),
            executionLease: options.executionLease,
            dagId: instance.dagId,
            runId: options.runId,
            taskId: dagTask.taskId,
            tryNumber: attempt,
            mapIndex: instance.mapIndex,
            ...(dagTask.groupMapping === null ? {} : { mappedGroupTaskIds: dagTask.groupMapping.taskIds }),
            ...(loop === undefined ? {} : { loop }),
            logicalDate: options.logicalDate,
            partitionKey: options.partitionKey,
            partitionDate: options.partitionDate,
            dataIntervalStart: options.dataInterval?.start ?? null,
            dataIntervalEnd: options.dataInterval?.end ?? null,
            previousSuccessfulDagRun: options.previousSuccessfulDagRun,
            dagRun: options.getDagRun(),
            taskInstance: toTaskInstance(instance),
            onRenderedFields: async (fields) => {
              const recorded = await this.metadataStore?.recordTaskInstanceRenderedFields({
                dagId: instance.dagId, runId: instance.runId, taskId: instance.taskId,
                mapIndex: instance.mapIndex, regionId: instance.regionId, regionIndex: instance.regionIndex,
                tryNumber: attempt,
              }, fields, options.executionLease);
              if (recorded === false) throw new TaskExecutionCancelledError('Task is no longer running.');
            },
            onExecutionMetadata: async (metadata: TaskExecutionMetadata) => {
              instance.hostname = metadata.hostname;
              instance.unixname = metadata.unixname;
              instance.pid = metadata.pid;
              await this.metadataStore?.recordTaskInstanceExecutionMetadata({
                dagId: instance.dagId,
                runId: instance.runId,
                taskId: instance.taskId,
                mapIndex: instance.mapIndex,
                regionId: instance.regionId,
                regionIndex: instance.regionIndex,
                tryNumber: instance.tryNumber,
              }, metadata, new Date(), options.executionLease);
            },
            templateVariables: {},
            params: resolveParamValues(
              mergeParamDefinitions(options.dagParams, dagTask.paramDefinitions),
              options.dagRunConfOverridesParams ? options.dagRunConf : {},
            ),
            dagRunConf: options.dagRunConf,
            xcomValues: options.xcomValues,
            mappedTaskLengths: options.mappedTaskLengths,
            taskClientRuntime: options.taskClientRuntime,
            inletEvents: await options.loadInletEvents(dagTask.inlets),
            triggeringAssetEvents: options.triggeringAssetEvents,
            triggerEvent: resumeThisAttempt && options.triggerEvents.has(key)
              ? options.triggerEvents.get(key)
              : undefined,
            outlets: dagTask.outlets,
            outletEventExtras,
            outletAliasEvents,
            outletPartitionEvents,
            ...(taskLogWriter.writeTaskLog === undefined ? {} : { writeTaskLog: taskLogWriter.writeTaskLog }),
          };
          retryContextOptions = contextOptions;
          options.callbackContextOptions.set(
            taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex),
            contextOptions,
          );
          const taskRunner = this.#taskRunnerForTask(dagTask);
          await invokeTaskCallbacks(
            dagTask.onExecuteCallbacks,
            contextOptions,
            'on_execute_callback',
            {
              kind: 'task',
              runner: taskRunner,
              task: dagTask,
              executorName: this.#executorName(dagTask),
              callbackType: 'execute',
            },
          );
          const result = await runWithTaskLogFlush(taskLogWriter, () =>
            runTaskRunnerWithTimeout(
              (signal) => taskRunner.run(
                dagTask,
                { ...contextOptions, signal },
                arguments_,
                signal,
                this.#executorName(dagTask),
              ),
              options.runSignal,
              dagTask.executionTimeoutMs,
              dagTask.taskId,
              taskRunner.waitsForCancellation ?? false,
              firstStartedAt ?? Date.now(),
            ),
          );
          if (options.runSignal.aborted) throw taskCancellationForSignal(options.runSignal);
          const terminalTaskInstance = await getPersistedTerminalTaskInstance();
          if (terminalTaskInstance !== null) {
            syncMutableTaskInstance(instance, terminalTaskInstance);
            return;
          }
          validateMappingSourceResult(options.dag, instance, dagTask.doXcomPush ? result : undefined);
          await updateRenderedMapIndex(
            dagTask,
            instance,
            contextOptions,
            arguments_,
            this.#taskRunnerForTask(dagTask),
            this.#executorName(dagTask),
            options.runSignal,
          );
          if (
            dagTask.controlFlow?.kind === 'branch' ||
            dagTask.controlFlow?.kind === 'condition' ||
            dagTask.controlFlow?.kind === 'switch'
          ) {
            resolveBranchTargets(options.dag, dagTask, result);
          }
          publishTaskResult(dagTask, instance, options.xcomValues, result);
          instance.error = null;
          instance.retryReason = null;
          instance.nextRunAt = null;
          instance.rescheduleCount = 0;
          instance.rescheduleStartedAt = null;
          const createdAt = new Date();
          await options.saveXComs(
            listTaskXComs(options.xcomValues, dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex).map(({ key, value }) => ({
              dagId: instance.dagId,
              runId: instance.runId,
              taskId: instance.taskId,
              mapIndex: instance.mapIndex,
              regionId: instance.regionId,
              regionIndex: instance.regionIndex,
              key,
              tryNumber: attempt,
              value,
              isDagResult: dagTask.returnsDagResult && key === 'return_value',
              createdAt,
            })),
          );
          instance.endDate = new Date();
          instance.durationMs = instance.endDate.getTime() - firstStartedAt;
          const assetEvents = createOutletAssetEvents(
            dagTask.outlets,
            instance,
            outletEventExtras,
            outletAliasEvents,
            outletPartitionEvents,
            options.partitionKey,
            options.partitionDate,
          );
          savingSuccess = true;
          await options.setTaskState(instance, 'success', assetEvents);
          break;
        } catch (error) {
          if (savingSuccess) throw error;
          if (error instanceof DagRunLeaseLostError) throw error;
          if (options.runSignal.reason instanceof DagRunLeaseLostError) throw options.runSignal.reason;
          const terminalTaskInstance = await getPersistedTerminalTaskInstance();
          if (terminalTaskInstance !== null) {
            syncMutableTaskInstance(instance, terminalTaskInstance);
            return;
          }
          if (!options.runSignal.aborted && retryContextOptions !== null) {
            try {
              await updateRenderedMapIndex(
                dagTask,
                instance,
                retryContextOptions,
                arguments_,
                this.#taskRunnerForTask(dagTask),
                this.#executorName(dagTask),
                options.runSignal,
              );
            } catch {
              // Keep the task's original execution error when its map label cannot render.
            }
          }
          if (error instanceof TaskDeferralSignal && this.metadataStore !== null) {
            await persistTaskDeferral(error, instance, options, dagTask.executionTimeoutMs);
            break;
          }
          if (error instanceof TaskExecutionCancelledError || options.runSignal.aborted) {
            if (options.runSignal.aborted) {
              const persisted = this.metadataStore === null
                ? null
                : await this.metadataStore.getTaskInstance(
                  instance.dagId,
                  instance.runId,
                  instance.taskId,
                  instance.mapIndex,
                  instance.regionId,
                  instance.regionIndex,
                );
              if (persisted !== null && isTerminalTaskState(persisted.state)) {
                syncMutableTaskInstance(instance, persisted);
                return;
              }
              clearXComForTask(options.xcomValues, dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
              await options.clearTaskXCom(dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
              instance.error = null;
              instance.nextRunAt = null;
              instance.endDate = new Date();
              instance.durationMs = instance.startDate === null
                ? 0
                : instance.endDate.getTime() - instance.startDate.getTime();
              await options.setTaskState(instance, 'skipped');
              return;
            }
            const persisted = this.metadataStore === null
              ? null
              : await this.metadataStore.getTaskInstance(
                instance.dagId,
                instance.runId,
                instance.taskId,
                instance.mapIndex,
                instance.regionId,
                instance.regionIndex,
              );
            if (persisted !== null) {
              instance.dagVersionId = persisted.dagVersionId ?? null;
            }
            clearXComForTask(options.xcomValues, dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
            await options.clearTaskXCom(dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
            instance.error = null;
            instance.nextRunAt = null;
            instance.endDate = new Date();
            instance.durationMs = instance.startDate === null
              ? 0
              : instance.endDate.getTime() - instance.startDate.getTime();
            await options.setTaskState(instance, 'restarting');
            instance.tryNumber = attempt + 1;
            instance.maxTries = Math.max(instance.maxTries, attempt + dagTask.retries + 1);
            instance.startDate = null;
            instance.endDate = null;
            instance.durationMs = null;
            instance.result = undefined;
            instance.rescheduleCount = 0;
            instance.rescheduleStartedAt = null;
            instance.retryReason = null;
            await options.setTaskState(instance, 'none');
            throw error;
          }
          clearXComForTask(options.xcomValues, dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
          await options.clearTaskXCom(dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
          if (isTaskFailedError(error)) {
            instance.error = toTaskFailure(error);
            instance.nextRunAt = null;
            instance.retryReason = null;
            instance.endDate = new Date();
            instance.durationMs = instance.endDate.getTime() - firstStartedAt;
            await options.setTaskState(instance, 'failed');
            break;
          }
          if (error instanceof TaskSkippedError) {
            instance.error = null;
            instance.nextRunAt = null;
            instance.retryReason = null;
            instance.endDate = new Date();
            instance.durationMs = instance.endDate.getTime() - firstStartedAt;
            await options.setTaskState(instance, 'skipped');
            if (retryContextOptions !== null) {
              const skippedContextOptions = {
                ...retryContextOptions,
                dagRun: options.getDagRun(),
                taskInstance: toTaskInstance(instance),
              };
              const changedXComs = await invokeTaskCallbacks(
                dagTask.onSkippedCallbacks,
                skippedContextOptions,
                'on_skipped_callback',
                {
                  kind: 'task',
                  runner: this.#taskRunnerForTask(dagTask),
                  task: dagTask,
                  executorName: this.#executorName(dagTask),
                  callbackType: 'skipped',
                },
              );
              await persistCallbackXComs(
                this.metadataStore,
                skippedContextOptions,
                changedXComs,
                dagTask.returnsDagResult,
                options.executionLease,
              );
            }
            break;
          }

          const policyError = error instanceof TaskDeferralSignal
            ? new Error('Deferring a task requires a metadata store.')
            : normalizeTaskExecutionError(error);
          instance.error = toTaskFailure(policyError);
          const isLoopNonConvergence = error instanceof LoopNonConvergenceError ||
            (error instanceof Error && error.name === 'LoopNonConvergenceError');
          if (isLoopNonConvergence) {
            instance.nextRunAt = null;
            instance.endDate = new Date();
            instance.durationMs = instance.endDate.getTime() - firstStartedAt;
            await options.setTaskState(instance, 'failed');
            break;
          }
          const policyContextOptions = retryContextOptions === null
            ? null
            : {
                ...retryContextOptions,
                signal: options.runSignal,
                taskInstance: toTaskInstance(instance),
              };
          const retryContext = policyContextOptions === null
            ? undefined
            : createTaskContext(policyContextOptions);
          const retryPolicyRunner = this.#taskRunnerForTask(dagTask);
          const evaluateInPinnedBundle =
            (dagTask.retryPolicy !== null || dagTask.retryPolicyInBundle) &&
            retryPolicyRunner.runRetryPolicy !== undefined && policyContextOptions !== null
              ? () => retryPolicyRunner.runRetryPolicy!(
                  dagTask,
                  policyError,
                  attempt,
                  instance.maxTries,
                  policyContextOptions,
                  options.runSignal,
                  this.#executorName(dagTask),
                )
              : undefined;
          const decision = await evaluateTaskRetryPolicy(
            dagTask.retryPolicy,
            policyError,
            attempt,
            instance.maxTries,
            retryContext,
            taskLogWriter.writeTaskLog,
            evaluateInPinnedBundle,
          );
          let action = decision.action;
          let retryReason = action === RetryAction.DEFAULT ? null : decision.reason;
          if (action === RetryAction.RESCHEDULE) {
            const plan = getTaskReschedulePlan(instance, decision, dagTask.retryDelayMs);
            if (plan.allowed) {
              instance.rescheduleCount = plan.rescheduleCount;
              instance.rescheduleStartedAt = plan.rescheduleStartedAt;
              instance.nextRunAt = plan.nextRunAt;
              instance.retryReason = decision.reason;
              await options.setTaskState(instance, 'up_for_reschedule');
            } else {
              action = RetryAction.DEFAULT;
              retryReason = plan.boundReason;
              instance.retryReason = plan.boundReason;
            }
          }
          if (action === RetryAction.FAIL) {
            instance.retryReason = retryReason;
            instance.nextRunAt = null;
            instance.endDate = new Date();
            instance.durationMs = instance.endDate.getTime() - firstStartedAt;
            await options.setTaskState(instance, 'failed');
            break;
          }
          if (instance.state !== 'up_for_reschedule') {
            if (attempt < maxAttempts && (action === RetryAction.RETRY || action === RetryAction.DEFAULT)) {
              instance.retryReason = retryReason;
              const retryDelayMs = action === RetryAction.RETRY && decision.delayMs !== null
                ? decision.delayMs
                : computeTaskRetryDelayMs({
                    baseDelayMs: dagTask.retryDelayMs,
                    exponentialBackoff: dagTask.retryExponentialBackoff,
                    maxRetryDelayMs: dagTask.maxRetryDelayMs,
                    globalMaxRetryDelayMs: getMaxTaskRetryDelayMs(),
                    dagId: instance.dagId,
                    taskId: instance.taskId,
                    logicalDate: options.logicalDate ?? null,
                    failedTryNumber: attempt,
                  });
              instance.nextRunAt = taskRunAt(retryDelayMs);
              await options.setTaskState(instance, 'up_for_retry');
            } else {
              instance.retryReason = retryReason;
              instance.nextRunAt = null;
              instance.endDate = new Date();
              instance.durationMs = instance.endDate.getTime() - firstStartedAt;
              await options.setTaskState(instance, 'failed');
              break;
            }
          }
        }
      } catch (error) {
        if (error instanceof DagRunPausedError) {
          instance.state = 'scheduled';
          instance.queuedWhen = null;
          throw error;
        }
        if (error instanceof TaskSlotClaimExpiredError) {
          instance.state = 'scheduled';
          attempt -= 1;
          continue;
        }
        throw error;
      } finally {
        await admission.release();
      }
      if (instance.state === 'up_for_reschedule') {
        await delay(Math.max(0, (instance.nextRunAt?.getTime() ?? Date.now()) - Date.now()), options.runSignal);
        if (options.runSignal.aborted) {
          return;
        }
        instance.nextRunAt = null;
        instance.error = null;
        await options.setTaskState(instance, 'scheduled');
        attempt -= 1;
      } else if (instance.state === 'up_for_retry') {
        await delay(Math.max(0, (instance.nextRunAt?.getTime() ?? Date.now()) - Date.now()), options.runSignal);
        if (options.runSignal.aborted) {
          return;
        }
        instance.nextRunAt = null;
        instance.rescheduleCount = 0;
        instance.rescheduleStartedAt = null;
        instance.error = null;
        firstStartedAt = null;
      }
    }

    await options.saveTaskInstance(toTaskInstance(instance));
  }

  async #executeSensorTaskWithSlot(
    dagTask: DAG['tasks'][number],
    instance: MutableTaskInstance,
    arguments_: Readonly<Record<string, unknown>>,
    options: TaskExecutionOptions,
    priorityWeight: number,
    sensorOptions: SensorDefinition,
    loop?: TaskLoopContext,
  ): Promise<void> {
    let firstStartedAt: number | null = instance.startDate?.getTime() ?? null;
    let sensorStartedAt = firstStartedAt;
    const key = taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
    let resumeAvailable = options.triggerEvents.has(key) || options.triggerFailures.has(key);
    if (sensorOptions.mode === 'reschedule' && this.metadataStore !== null && instance.tryNumber > 1) {
      const attempts = await this.metadataStore.getTaskInstanceAttempts(
        instance.dagId, instance.runId, instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex,
      );
      for (const attempt of attempts) {
        const startedAt = attempt.startDate?.getTime();
        if (startedAt !== undefined) sensorStartedAt = Math.min(sensorStartedAt ?? startedAt, startedAt);
      }
    }
    let completed = false;
    let pokeCount = instance.rescheduleCount;
    let lastContextOptions: TaskContextOptions | null = null;
    const clearSensorXCom = async (): Promise<void> => {
      clearXComForTask(options.xcomValues, dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
      await options.clearTaskXCom(dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
    };
    const finishTimeout = async (setTaskState: TaskExecutionOptions['setTaskState'] = options.setTaskState): Promise<void> => {
      await finishSensorTimeout(instance, sensorOptions, setTaskState);
      if (instance.state !== 'skipped' || dagTask.onSkippedCallbacks.length === 0) return;
      const context = lastContextOptions ?? createTaskCallbackContextOptions(options.dag, instance, options);
      if (context === null) return;
      const skippedContext = { ...context, dagRun: options.getDagRun(), taskInstance: toTaskInstance(instance) };
      const changedXComs = await invokeTaskCallbacks(dagTask.onSkippedCallbacks, skippedContext, 'on_skipped_callback', {
        kind: 'task', runner: this.#taskRunnerForTask(dagTask), task: dagTask,
        executorName: this.#executorName(dagTask), callbackType: 'skipped',
      });
      await persistCallbackXComs(this.metadataStore, skippedContext, changedXComs, dagTask.returnsDagResult, options.executionLease);
    };
    const skipAfterRunCancellation = async (): Promise<void> => {
      if (options.runSignal.reason instanceof DagRunLeaseLostError) throw options.runSignal.reason;
      if (options.runSignal.reason instanceof DagRunPausedError) throw options.runSignal.reason;
      const persisted = this.metadataStore === null
        ? null
        : await this.metadataStore.getTaskInstance(
          instance.dagId,
          instance.runId,
          instance.taskId,
          instance.mapIndex,
          instance.regionId,
          instance.regionIndex,
        );
      if (persisted !== null && isTerminalTaskState(persisted.state)) {
        syncMutableTaskInstance(instance, persisted);
        return;
      }
      instance.error = null;
      instance.endDate = new Date();
      instance.durationMs = instance.startDate === null
        ? 0
        : instance.endDate.getTime() - instance.startDate.getTime();
      await options.setTaskState(instance, 'skipped');
    };

    const initialAttempt = Math.max(1, instance.tryNumber);
    const maxAttempts = Math.max(dagTask.retries + 1, instance.maxTries);
    for (let attempt = initialAttempt; attempt <= maxAttempts && !completed; attempt += 1) {
      if (options.runSignal.aborted) {
        await skipAfterRunCancellation();
        return;
      }
      if (attempt > instance.tryNumber) {
        instance.hostname = null;
        instance.unixname = null;
        instance.pid = null;
      }
      instance.tryNumber = attempt;
      if (instance.state !== 'scheduled') {
        await options.setTaskState(instance, 'scheduled');
      }
      let admission: TaskSlotAdmission | null = null;
      let retryAttempt = false;
      let rescheduleAttempt = false;
      let xcomCleared = resumeAvailable;
      let attemptStartedAt: number | null = null;
      let executeCallbackInvoked = false;

      while (!completed && !retryAttempt && !rescheduleAttempt) {
        if (options.runSignal.aborted) {
          await skipAfterRunCancellation();
          completed = true;
          break;
        }
        if (sensorStartedAt !== null && Date.now() - sensorStartedAt >= sensorOptions.timeoutMs) {
          await clearSensorXCom();
          if (!options.runSignal.aborted && lastContextOptions !== null) {
            try {
              await updateRenderedMapIndex(
                dagTask,
                instance,
                lastContextOptions,
                arguments_,
                this.#taskRunnerForTask(dagTask),
                this.#executorName(dagTask),
                options.runSignal,
              );
            } catch {
              // Keep the sensor timeout as the task outcome when its map label cannot render.
            }
          }
          await finishTimeout();
          completed = true;
          break;
        }
        if (sensorOptions.mode === 'reschedule' && instance.state === 'up_for_reschedule') {
          await options.setTaskState(instance, 'scheduled');
        }
        if (admission === null) {
          try {
            admission = await this.#taskConcurrencyPool.acquire({
              identity: instance,
              maxActiveTisPerDag: dagTask.maxActiveTisPerDag,
              maxActiveTisPerDagRun: dagTask.maxActiveTisPerDagRun,
              dagId: instance.dagId,
              runId: options.runId,
              maxActiveTasks: options.maxActiveTasks,
              poolName: instance.pool,
              poolSlots: dagTask.poolSlots,
              priorityWeight,
              signal: options.runSignal,
              executionLease: options.executionLease,
              allowPaused: options.allowPaused,
            });
          } catch (error) {
            if (error instanceof TaskInstanceFinalizedError) {
              syncMutableTaskInstance(instance, error.instance);
              return;
            }
            if (error instanceof DagRunPausedError || options.runSignal.reason instanceof DagRunPausedError) {
              throw error instanceof DagRunPausedError ? error : options.runSignal.reason;
            }
            if (options.runSignal.aborted) {
              await skipAfterRunCancellation();
              completed = true;
              break;
            }
            instance.error = toTaskFailure(error);
            instance.endDate = new Date();
            instance.durationMs = firstStartedAt === null ? 0 : instance.endDate.getTime() - firstStartedAt;
            await options.setTaskState(instance, 'failed');
            completed = true;
            break;
          }
          instance.tryNumber = attempt;
          try {
            if (options.runSignal.reason instanceof DagRunPausedError) throw options.runSignal.reason;
            await options.setTaskState(instance, 'queued', [], undefined, admission.token ?? undefined);
            if (isTerminalTaskState(instance.state)) {
              await admission.release();
              return;
            }
            if (options.runSignal.reason instanceof DagRunPausedError) {
              instance.state = 'scheduled';
              instance.queuedWhen = null;
              throw options.runSignal.reason;
            }
          } catch (error) {
            await admission.release();
            admission = null;
            if (error instanceof TaskSlotClaimExpiredError) {
              instance.state = 'scheduled';
              continue;
            }
            throw error;
          }
        }

        const taskStartedAt: number = firstStartedAt ?? Date.now();
        if (firstStartedAt === null) {
          firstStartedAt = taskStartedAt;
          instance.startDate = new Date(taskStartedAt);
        }
        sensorStartedAt ??= taskStartedAt;
        if (attemptStartedAt === null) {
          attemptStartedAt = Date.now();
        }
        if (pokeCount > 0 && Date.now() - sensorStartedAt >= sensorOptions.timeoutMs) {
          await clearSensorXCom();
          await finishTimeout();
          completed = true;
          break;
        }

        try {
          if (options.runSignal.reason instanceof DagRunPausedError) throw options.runSignal.reason;
          if (!xcomCleared) {
            clearXComForTask(options.xcomValues, dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
            await options.clearTaskXCom(dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex);
            xcomCleared = true;
          }
          if (instance.state !== 'running') {
            await options.setTaskState(instance, 'running', [], undefined, admission?.token ?? undefined);
            if (isTerminalTaskState(instance.state)) {
              await admission?.release();
              return;
            }
            admission?.markStarted();
          }
        } catch (error) {
          await admission?.release();
          admission = null;
          if (error instanceof TaskSlotClaimExpiredError) {
            instance.state = 'scheduled';
            continue;
          }
          if (error instanceof DagRunPausedError) {
            instance.state = 'scheduled';
            instance.queuedWhen = null;
          }
          throw error;
        }

        let taskLogWriter: ReturnType<typeof createTaskInstanceLogWriter> | null = null;
        let retryContextOptions: TaskContextOptions | null = null;
        let savingTaskState = false;
        const saveTaskState = async (...args: Parameters<TaskExecutionOptions['setTaskState']>): Promise<void> => {
          savingTaskState = true;
          await options.setTaskState(...args);
          savingTaskState = false;
        };
        try {
          const outletEventExtras = new Map<string, Readonly<Record<string, unknown>>>();
          const outletAliasEvents = new Map<string, AssetEventInput>();
          const outletPartitionEvents = new Map<string, AssetEventInput>();
          taskLogWriter = createTaskInstanceLogWriter(this.metadataStore, instance, attempt);
          const contextOptions: TaskContextOptions = {
            taskDagRuntime: taskDagRuntime(options.dag, dagTask.taskId),
            executionLease: options.executionLease,
            dagId: instance.dagId,
            runId: options.runId,
            taskId: dagTask.taskId,
            tryNumber: attempt,
            mapIndex: instance.mapIndex,
            ...(dagTask.groupMapping === null ? {} : { mappedGroupTaskIds: dagTask.groupMapping.taskIds }),
            ...(loop === undefined ? {} : { loop }),
            logicalDate: options.logicalDate,
            partitionKey: options.partitionKey,
            partitionDate: options.partitionDate,
            dataIntervalStart: options.dataInterval?.start ?? null,
            dataIntervalEnd: options.dataInterval?.end ?? null,
            previousSuccessfulDagRun: options.previousSuccessfulDagRun,
            dagRun: options.getDagRun(),
            taskInstance: toTaskInstance(instance),
            onRenderedFields: async (fields) => {
              const recorded = await this.metadataStore?.recordTaskInstanceRenderedFields({
                dagId: instance.dagId, runId: instance.runId, taskId: instance.taskId,
                mapIndex: instance.mapIndex, regionId: instance.regionId, regionIndex: instance.regionIndex,
                tryNumber: attempt,
              }, fields, options.executionLease);
              if (recorded === false) throw new TaskExecutionCancelledError('Task is no longer running.');
            },
            onExecutionMetadata: async (metadata: TaskExecutionMetadata) => {
              instance.hostname = metadata.hostname;
              instance.unixname = metadata.unixname;
              instance.pid = metadata.pid;
              await this.metadataStore?.recordTaskInstanceExecutionMetadata({
                dagId: instance.dagId,
                runId: instance.runId,
                taskId: instance.taskId,
                mapIndex: instance.mapIndex,
                regionId: instance.regionId,
                regionIndex: instance.regionIndex,
                tryNumber: instance.tryNumber,
              }, metadata, new Date(), options.executionLease);
            },
            templateVariables: {},
            params: resolveParamValues(
              mergeParamDefinitions(options.dagParams, dagTask.paramDefinitions),
              options.dagRunConfOverridesParams ? options.dagRunConf : {},
            ),
            dagRunConf: options.dagRunConf,
            xcomValues: options.xcomValues,
            mappedTaskLengths: options.mappedTaskLengths,
            taskClientRuntime: options.taskClientRuntime,
            inletEvents: await options.loadInletEvents(dagTask.inlets),
            triggeringAssetEvents: options.triggeringAssetEvents,
            triggerEvent: resumeAvailable ? options.triggerEvents.get(key) : undefined,
            outlets: dagTask.outlets,
            outletEventExtras,
            outletAliasEvents,
            outletPartitionEvents,
            ...(taskLogWriter.writeTaskLog === undefined ? {} : { writeTaskLog: taskLogWriter.writeTaskLog }),
          };
          retryContextOptions = contextOptions;
          lastContextOptions = contextOptions;
          options.callbackContextOptions.set(
            taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex),
            contextOptions,
          );
          if (sensorOptions.mode === 'reschedule' || !executeCallbackInvoked) {
            await invokeTaskCallbacks(
              dagTask.onExecuteCallbacks,
              contextOptions,
              'on_execute_callback',
              {
                kind: 'task',
                runner: this.#taskRunnerForTask(dagTask),
                task: dagTask,
                executorName: this.#executorName(dagTask),
                callbackType: 'execute',
              },
            );
            executeCallbackInvoked = true;
          }
          const taskRunner = this.#taskRunnerForTask(dagTask);
          const resumeFailure = resumeAvailable ? options.triggerFailures.get(key) : undefined;
          const resuming = resumeAvailable;
          resumeAvailable = false;
          if (resumeFailure !== undefined) {
            if (resumeFailure.name === 'SensorTimeoutError' && !sensorOptions.neverFail) {
              await clearSensorXCom();
              await finishTimeout(saveTaskState);
              completed = true;
              break;
            }
            if (sensorOptions.softFail || sensorOptions.neverFail) throw new TaskSkippedError('Sensor trigger failed.');
            const error = new Error(resumeFailure.message);
            error.name = resumeFailure.name;
            throw error;
          }
          if (resuming && dagTask.executionTimeoutMs !== null && dagTask.executionTimeoutMs > 0 &&
              Date.now() - taskStartedAt >= dagTask.executionTimeoutMs) {
            throw new TaskExecutionTimeoutError(dagTask.taskId, dagTask.executionTimeoutMs);
          }
          const rawResult = await runWithTaskLogFlush(taskLogWriter, async () => {
            try {
              return await runTaskRunnerWithTimeout(
                (signal) => taskRunner.run(
                  dagTask,
                  { ...contextOptions, signal },
                  arguments_,
                  signal,
                  this.#executorName(dagTask),
                ),
                options.runSignal,
                dagTask.executionTimeoutMs,
                dagTask.taskId,
                taskRunner.waitsForCancellation ?? false,
                sensorOptions.mode === 'poke' ? attemptStartedAt ?? Date.now() : Date.now(),
              );
            } catch (error) {
              if (options.runSignal.aborted || error instanceof TaskSkippedError ||
                  error instanceof TaskDeferralSignal || error instanceof DagRunLeaseLostError ||
                  error instanceof TaskInstanceLostError || error instanceof TaskExecutionCancelledError) throw error;
              const fatal = isTaskFailedError(error) || (error instanceof Error &&
                ['TaskExecutionTimeoutError', 'SensorTimeoutError'].includes(error.name));
              if (fatal) {
                if (sensorOptions.softFail || sensorOptions.neverFail) {
                  throw new TaskSkippedError('Sensor failure was configured to skip.');
                }
                throw error;
              }
              if (sensorOptions.silentFail) {
                const message = error instanceof Error ? error.stack ?? error.message : String(error);
                taskLogWriter?.writeTaskLog?.('stderr', `Sensor poke failed: ${message}\n`);
                return false;
              }
              if (sensorOptions.neverFail) throw new TaskSkippedError('Sensor neverFail is enabled.');
              throw error;
            }
          });
          if (options.runSignal.aborted) throw taskCancellationForSignal(options.runSignal);
          const pokeResult = resolveSensorPokeResult(rawResult);
          pokeCount += 1;
          if (pokeResult.isDone) {
            validateMappingSourceResult(options.dag, instance, dagTask.doXcomPush ? pokeResult.xcomValue : undefined);
            await updateRenderedMapIndex(
              dagTask,
              instance,
              contextOptions,
              arguments_,
              this.#taskRunnerForTask(dagTask),
              this.#executorName(dagTask),
              options.runSignal,
            );
            publishTaskResult(dagTask, instance, options.xcomValues, pokeResult.xcomValue);
            instance.error = null;
            instance.retryReason = null;
            instance.nextRunAt = null;
            instance.rescheduleCount = 0;
            instance.rescheduleStartedAt = null;
            const createdAt = new Date();
            await options.saveXComs(
              listTaskXComs(options.xcomValues, dagTask.taskId, instance.mapIndex, instance.regionId, instance.regionIndex).map(({ key, value }) => ({
                dagId: instance.dagId,
                runId: instance.runId,
                taskId: instance.taskId,
                mapIndex: instance.mapIndex,
                regionId: instance.regionId,
                regionIndex: instance.regionIndex,
                key,
                tryNumber: attempt,
                value,
                isDagResult: dagTask.returnsDagResult && key === 'return_value',
                createdAt,
              })),
            );
            instance.endDate = new Date();
            instance.durationMs = instance.endDate.getTime() - taskStartedAt;
            const assetEvents = createOutletAssetEvents(
              dagTask.outlets,
              instance,
              outletEventExtras,
              outletAliasEvents,
              outletPartitionEvents,
              options.partitionKey,
              options.partitionDate,
            );
            await saveTaskState(instance, 'success', assetEvents);
            completed = true;
            break;
          }

          const elapsedMs = Date.now() - sensorStartedAt;
          if (elapsedMs >= sensorOptions.timeoutMs) {
            try {
              await updateRenderedMapIndex(
                dagTask,
                instance,
                contextOptions,
                arguments_,
                this.#taskRunnerForTask(dagTask),
                this.#executorName(dagTask),
                options.runSignal,
              );
            } catch {
              // Keep the sensor timeout as the task outcome when its map label cannot render.
            }
            await finishTimeout(saveTaskState);
            completed = true;
            break;
          }
          if (sensorOptions.mode === 'poke' && dagTask.executionTimeoutMs !== null && dagTask.executionTimeoutMs > 0 &&
              Date.now() - attemptStartedAt >= dagTask.executionTimeoutMs) {
            throw new TaskExecutionTimeoutError(dagTask.taskId, dagTask.executionTimeoutMs);
          }
          const waitMs = computeSensorDelayMs(sensorOptions, {
            dagId: instance.dagId, taskId: instance.taskId, startedAt: sensorStartedAt, elapsedMs, pokeCount,
          });
          if (sensorOptions.mode === 'reschedule') {
            const rescheduledAt = new Date();
            instance.rescheduleCount += 1;
            instance.rescheduleStartedAt ??= rescheduledAt;
            instance.nextRunAt = taskRunAt(waitMs, rescheduledAt.getTime());
            await saveTaskState(instance, 'up_for_reschedule');
            await admission?.release();
            admission = null;
          }
          if (sensorOptions.mode === 'poke' && dagTask.executionTimeoutMs !== null && dagTask.executionTimeoutMs > 0) {
            const remainingExecutionTimeoutMs = dagTask.executionTimeoutMs - (Date.now() - attemptStartedAt);
            if (remainingExecutionTimeoutMs <= 0) {
              throw new TaskExecutionTimeoutError(dagTask.taskId, dagTask.executionTimeoutMs);
            }
            const waitForExecutionTimeout = waitMs >= remainingExecutionTimeoutMs;
            await delay(Math.min(waitMs, remainingExecutionTimeoutMs), options.runSignal);
            if (waitForExecutionTimeout || Date.now() - attemptStartedAt >= dagTask.executionTimeoutMs) {
              throw new TaskExecutionTimeoutError(dagTask.taskId, dagTask.executionTimeoutMs);
            }
          } else {
            await delay(waitMs, options.runSignal);
          }
          if (sensorOptions.mode === 'reschedule' && !options.runSignal.aborted) {
            instance.nextRunAt = null;
            instance.error = null;
            await saveTaskState(instance, 'scheduled');
          }
        } catch (error) {
          if (error instanceof DagRunPausedError) {
            instance.state = 'scheduled';
            instance.queuedWhen = null;
            await admission?.release();
            admission = null;
            throw error;
          }
          if (savingTaskState) {
            await admission?.release();
            throw error;
          }
          if (error instanceof DagRunLeaseLostError) throw error;
          if (error instanceof TaskSlotClaimExpiredError) {
            await admission?.release();
            admission = null;
            instance.state = 'scheduled';
            continue;
          }
          if (error instanceof TaskDeferralSignal && this.metadataStore !== null) {
            await persistTaskDeferral(error, instance, options, dagTask.executionTimeoutMs);
            completed = true;
            continue;
          }
          await clearSensorXCom();
          if (!options.runSignal.aborted && retryContextOptions !== null) {
            try {
              await updateRenderedMapIndex(
                dagTask,
                instance,
                retryContextOptions,
                arguments_,
                this.#taskRunnerForTask(dagTask),
                this.#executorName(dagTask),
                options.runSignal,
              );
            } catch {
              // Keep the sensor's original execution error when its map label cannot render.
            }
          }
          if (options.runSignal.aborted) {
            await skipAfterRunCancellation();
            completed = true;
          } else if (error instanceof TaskSkippedError) {
            instance.error = null;
            instance.nextRunAt = null;
            instance.retryReason = null;
            instance.endDate = new Date();
            instance.durationMs = instance.endDate.getTime() - taskStartedAt;
            await options.setTaskState(instance, 'skipped');
            if (retryContextOptions !== null) {
              const skippedContextOptions = {
                ...retryContextOptions,
                dagRun: options.getDagRun(),
                taskInstance: toTaskInstance(instance),
              };
              const changedXComs = await invokeTaskCallbacks(
                dagTask.onSkippedCallbacks,
                skippedContextOptions,
                'on_skipped_callback',
                {
                  kind: 'task',
                  runner: this.#taskRunnerForTask(dagTask),
                  task: dagTask,
                  executorName: this.#executorName(dagTask),
                  callbackType: 'skipped',
                },
              );
              await persistCallbackXComs(
                this.metadataStore,
                skippedContextOptions,
                changedXComs,
                dagTask.returnsDagResult,
                options.executionLease,
              );
            }
            completed = true;
          } else if (isTaskFailedError(error)) {
            instance.error = toTaskFailure(error);
            instance.nextRunAt = null;
            instance.retryReason = null;
            instance.endDate = new Date();
            instance.durationMs = instance.endDate.getTime() - taskStartedAt;
            await options.setTaskState(instance, 'failed');
            completed = true;
          } else if (error instanceof SensorTimeoutError) {
            instance.error = toTaskFailure(error);
            instance.nextRunAt = null;
            instance.endDate = new Date();
            instance.durationMs = instance.endDate.getTime() - taskStartedAt;
            await options.setTaskState(instance, 'failed');
            completed = true;
          } else {
            const policyError = error instanceof TaskDeferralSignal
              ? new Error('Deferring a task requires a metadata store.') : normalizeTaskExecutionError(error);
            instance.error = toTaskFailure(policyError);
            const isLoopNonConvergence = error instanceof LoopNonConvergenceError ||
              (error instanceof Error && error.name === 'LoopNonConvergenceError');
            if (isLoopNonConvergence) {
              instance.nextRunAt = null;
              instance.endDate = new Date();
              instance.durationMs = instance.endDate.getTime() - taskStartedAt;
              await options.setTaskState(instance, 'failed');
              completed = true;
            } else {
              const policyContextOptions = retryContextOptions === null
                ? null
                : {
                    ...retryContextOptions,
                    signal: options.runSignal,
                    taskInstance: toTaskInstance(instance),
                  };
              const retryContext = policyContextOptions === null
                ? undefined
                : createTaskContext(policyContextOptions);
              const retryPolicyRunner = this.#taskRunnerForTask(dagTask);
              const evaluateInPinnedBundle =
                (dagTask.retryPolicy !== null || dagTask.retryPolicyInBundle) &&
                retryPolicyRunner.runRetryPolicy !== undefined && policyContextOptions !== null
                  ? () => retryPolicyRunner.runRetryPolicy!(
                      dagTask,
                      policyError,
                      attempt,
                      instance.maxTries,
                      policyContextOptions,
                      options.runSignal,
                      this.#executorName(dagTask),
                    )
                  : undefined;
              const decision = await evaluateTaskRetryPolicy(
                dagTask.retryPolicy,
                policyError,
                attempt,
                instance.maxTries,
                retryContext,
                taskLogWriter?.writeTaskLog,
                evaluateInPinnedBundle,
              );
              let action = decision.action;
              let retryReason = action === RetryAction.DEFAULT ? null : decision.reason;
              if (action === RetryAction.RESCHEDULE) {
                const plan = getTaskReschedulePlan(instance, decision, dagTask.retryDelayMs);
                if (plan.allowed) {
                  instance.rescheduleCount = plan.rescheduleCount;
                  instance.rescheduleStartedAt = plan.rescheduleStartedAt;
                  instance.nextRunAt = plan.nextRunAt;
                  instance.retryReason = decision.reason;
                  await options.setTaskState(instance, 'up_for_reschedule');
                  rescheduleAttempt = true;
                } else {
                  action = RetryAction.DEFAULT;
                  retryReason = plan.boundReason;
                  instance.retryReason = plan.boundReason;
                }
              }
              if (!rescheduleAttempt && action === RetryAction.FAIL) {
                instance.retryReason = retryReason;
                instance.nextRunAt = null;
                instance.endDate = new Date();
                instance.durationMs = instance.endDate.getTime() - taskStartedAt;
                await options.setTaskState(instance, 'failed');
                completed = true;
              } else if (!rescheduleAttempt && attempt < maxAttempts) {
                instance.retryReason = retryReason;
                const retryDelayMs = action === RetryAction.RETRY && decision.delayMs !== null
                  ? decision.delayMs
                  : computeTaskRetryDelayMs({
                      baseDelayMs: dagTask.retryDelayMs,
                      exponentialBackoff: dagTask.retryExponentialBackoff,
                      maxRetryDelayMs: dagTask.maxRetryDelayMs,
                      globalMaxRetryDelayMs: getMaxTaskRetryDelayMs(),
                      dagId: instance.dagId,
                      taskId: instance.taskId,
                      logicalDate: options.logicalDate ?? null,
                      failedTryNumber: attempt,
                    });
                instance.nextRunAt = taskRunAt(retryDelayMs);
                await options.setTaskState(instance, 'up_for_retry');
                retryAttempt = true;
              } else if (!rescheduleAttempt) {
                instance.retryReason = retryReason;
                instance.nextRunAt = null;
                instance.endDate = new Date();
                instance.durationMs = instance.endDate.getTime() - taskStartedAt;
                await options.setTaskState(instance, 'failed');
                completed = true;
              }
            }
          }
        }
      }

      await admission?.release();
      if (rescheduleAttempt) {
        await delay(Math.max(0, (instance.nextRunAt?.getTime() ?? Date.now()) - Date.now()), options.runSignal);
        if (options.runSignal.aborted) {
          await skipAfterRunCancellation();
          return;
        }
        instance.nextRunAt = null;
        instance.error = null;
        await options.setTaskState(instance, 'scheduled');
        attempt -= 1;
      } else if (retryAttempt) {
        await delay(Math.max(0, (instance.nextRunAt?.getTime() ?? Date.now()) - Date.now()), options.runSignal);
        if (options.runSignal.aborted) {
          await skipAfterRunCancellation();
          return;
        }
        instance.nextRunAt = null;
        instance.rescheduleCount = 0;
        instance.rescheduleStartedAt = null;
        instance.error = null;
        firstStartedAt = null;
        if (sensorOptions.mode === 'poke') sensorStartedAt = null;
        pokeCount = 0;
      }
    }

    await options.saveTaskInstance(toTaskInstance(instance));
  }
}

function createOutletAssetEvents(
  outlets: readonly AssetReference[],
  instance: MutableTaskInstance,
  extras: ReadonlyMap<string, Readonly<Record<string, unknown>>>,
  aliasEvents: ReadonlyMap<string, AssetEventInput>,
  partitionEvents: ReadonlyMap<string, AssetEventInput>,
  runPartitionKey: string | null,
  runPartitionDate: Date | null,
): readonly AssetEventInput[] {
  const emissions = new Map<string, {
    asset: Asset;
    partitionKey: string | null;
    partitionDate: Date | null;
    extra: Readonly<Record<string, unknown>>;
    aliases: Set<string>;
  }>();
  const addEmission = (
    asset: Asset,
    extra: Readonly<Record<string, unknown>>,
    aliases: readonly string[] = [],
    partitionKey: string | null = null,
    partitionDate: Date | null = null,
  ) => {
    const key = `${aliases.length === 0 ? 'asset' : 'alias'}\u0000${asset.uri}\u0000${partitionKey ?? ''}\u0000${canonicalAssetExtra(extra)}`;
    let emission = emissions.get(key);
    if (emission === undefined) {
      emission = { asset, partitionKey, partitionDate, extra, aliases: new Set<string>() };
      emissions.set(key, emission);
    } else if (emission.partitionDate === null && partitionDate !== null) {
      emission.partitionDate = new Date(partitionDate);
    }
    for (const aliasName of aliases) {
      emission.aliases.add(aliasName);
    }
  };
  for (const outlet of outlets) {
    if (outlet instanceof Asset) {
      const extra = extras.get(outlet.uri) ?? Object.freeze({});
      const explicitPartitions = [...partitionEvents.values()].filter((event) => event.asset.uri === outlet.uri);
      if (explicitPartitions.length === 0) {
        addEmission(outlet, extra, [], runPartitionKey, runPartitionDate);
        continue;
      }
      for (const event of explicitPartitions) {
        const partitionKey = event.partitionKey ?? runPartitionKey;
        addEmission(
          outlet,
          event.extra ?? extra,
          [],
          partitionKey,
          partitionKey === runPartitionKey ? runPartitionDate : null,
        );
      }
    }
  }
  for (const emission of aliasEvents.values()) {
    addEmission(
      emission.asset,
      emission.extra ?? Object.freeze({}),
      emission.aliases ?? [],
      runPartitionKey,
      runPartitionDate,
    );
  }
  return Object.freeze([...emissions.values()].map((emission) => Object.freeze({
    asset: emission.asset,
    aliases: Object.freeze([...emission.aliases]),
    extra: emission.extra,
    partitionKey: emission.partitionKey,
    partitionDate: emission.partitionDate,
    sourceDagId: instance.dagId,
    sourceRunId: instance.runId,
    sourceTaskId: instance.taskId,
    sourceMapIndex: instance.mapIndex,
    sourceTaskInstanceId: createTaskInstanceId(instance),
    sourceRegionId: instance.regionId ?? null,
    sourceRegionIndex: instance.regionIndex ?? null,
  })));
}

function toAssetEvent(input: AssetEventInput): AssetEvent {
  const asset = input.asset.toDefinition();
  return Object.freeze({
    eventId: input.eventId ?? randomUUID(),
    asset,
    aliases: Object.freeze([...(input.aliases ?? [])]),
    timestamp: new Date(input.timestamp ?? Date.now()),
    partitionKey: input.partitionKey ?? null,
    partitionDate: input.partitionDate === undefined || input.partitionDate === null
      ? null
      : new Date(input.partitionDate),
    extra: input.extra ?? Object.freeze({}),
    sourceDagId: input.sourceDagId ?? null,
    sourceRunId: input.sourceRunId ?? null,
    sourceTaskId: input.sourceTaskId ?? null,
    sourceMapIndex: input.sourceMapIndex ?? null,
    sourceTaskInstanceId: input.sourceTaskInstanceId ?? null,
    sourceRegionId: input.sourceRegionId ?? null,
    sourceRegionIndex: input.sourceRegionIndex ?? null,
  });
}

function groupAssetEvents(
  events: readonly AssetEvent[],
): Readonly<Record<string, readonly AssetEvent[]>> {
  const grouped = new Map<string, AssetEvent[]>();
  for (const event of events) {
    const keys = [event.asset.uri, ...(event.aliases ?? [])];
    for (const key of keys) {
      const assetEvents = grouped.get(key) ?? [];
      if (!assetEvents.some((item) => item.eventId === event.eventId)) {
        assetEvents.push(event);
        grouped.set(key, assetEvents);
      }
    }
  }
  return Object.freeze(Object.fromEntries(
    [...grouped].map(([uri, assetEvents]) => [uri, Object.freeze(assetEvents)]),
  ));
}

function canonicalAssetExtra(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map(canonicalAssetExtra).join(',')}]`;
  }
  if (typeof value === 'object' && value !== null) {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonicalAssetExtra((value as Record<string, unknown>)[key])}`).join(',')}}`;
  }
  return JSON.stringify(value) ?? 'undefined';
}

function resolveSensorPokeResult(value: unknown): { readonly isDone: boolean; readonly xcomValue: unknown } {
  if (value instanceof PokeReturnValue) {
    return { isDone: value.isDone, xcomValue: value.xcomValue };
  }
  if (typeof value === 'boolean') {
    return { isDone: value, xcomValue: undefined };
  }
  throw new TypeError('Sensor callables must return a boolean or PokeReturnValue.');
}

async function finishSensorTimeout(
  instance: MutableTaskInstance,
  sensorOptions: SensorDefinition,
  setTaskState: TaskExecutionOptions['setTaskState'],
): Promise<void> {
  instance.endDate = new Date();
  instance.durationMs = instance.startDate === null ? 0 : instance.endDate.getTime() - instance.startDate.getTime();
  if (sensorOptions.softFail) {
    instance.error = null;
    await setTaskState(instance, 'skipped');
    return;
  }
  instance.error = toTaskFailure(
    new SensorTimeoutError(`Sensor task "${instance.taskId}" timed out after ${sensorOptions.timeoutMs}ms.`),
  );
  await setTaskState(instance, 'failed');
}

class SensorTimeoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SensorTimeoutError';
  }
}

function createMutableTaskInstance(
  dag: DAG,
  runId: string,
  dagTask: DAG['tasks'][number],
  mapIndex: number,
  regionId: string | null = null,
  regionIndex: number | null = null,
  executorName = 'LocalExecutor',
  dagVersionId?: string | null,
  defaultPoolName = 'default_pool',
): MutableTaskInstance {
  return {
    dagId: dag.dagId,
    taskId: dagTask.taskId,
    runId,
    ...(dagVersionId === undefined ? {} : { dagVersionId }),
    mapIndex,
    regionId,
    regionIndex,
    state: 'none',
    tryNumber: 0,
    maxTries: dagTask.retries + 1,
    nextRunAt: null,
    rescheduleCount: 0,
    rescheduleStartedAt: null,
    retryReason: null,
    executor: executorName,
    queue: dagTask.queue,
    pool: dagTask.poolIsDefault ? defaultPoolName : dagTask.pool,
    poolSlots: dagTask.poolSlots,
    startDate: null,
    endDate: null,
    hostname: null,
    unixname: null,
    pid: null,
    queuedWhen: null,
    scheduledWhen: null,
    durationMs: null,
    result: undefined,
    error: null,
    renderedMapIndex: null,
  };
}

function restoreMutableTaskInstance(instance: TaskInstance): MutableTaskInstance {
  return {
    dagId: instance.dagId,
    taskId: instance.taskId,
    runId: instance.runId,
    ...(instance.dagVersionId === undefined ? {} : { dagVersionId: instance.dagVersionId }),
    mapIndex: instance.mapIndex,
    regionId: instance.regionId ?? null,
    regionIndex: instance.regionIndex ?? null,
    state: instance.state,
    tryNumber: instance.tryNumber,
    maxTries: instance.maxTries,
    nextRunAt: instance.nextRunAt === null || instance.nextRunAt === undefined
      ? null
      : new Date(instance.nextRunAt),
    rescheduleCount: instance.rescheduleCount ?? 0,
    rescheduleStartedAt: instance.rescheduleStartedAt === null || instance.rescheduleStartedAt === undefined
      ? null
      : new Date(instance.rescheduleStartedAt),
    retryReason: instance.retryReason ?? null,
    executor: instance.executor ?? 'LocalExecutor',
    queue: instance.queue,
    pool: instance.pool,
    poolSlots: instance.poolSlots,
    startDate: instance.startDate === null ? null : new Date(instance.startDate),
    endDate: instance.endDate === null ? null : new Date(instance.endDate),
    hostname: instance.hostname ?? null,
    unixname: instance.unixname ?? null,
    pid: instance.pid ?? null,
    queuedWhen: instance.queuedWhen == null ? null : new Date(instance.queuedWhen),
    scheduledWhen: instance.scheduledWhen == null ? null : new Date(instance.scheduledWhen),
    durationMs: instance.durationMs,
    result: instance.result === undefined ? undefined : structuredClone(instance.result),
    renderedMapIndex: instance.renderedMapIndex ?? null,
    error: instance.error === null ? null : Object.freeze({ ...instance.error }),
  };
}

function syncMutableTaskInstance(target: MutableTaskInstance, source: TaskInstance): void {
  target.dagVersionId = source.dagVersionId ?? null;
  target.state = source.state;
  target.tryNumber = source.tryNumber;
  target.maxTries = source.maxTries;
  target.nextRunAt = source.nextRunAt === null || source.nextRunAt === undefined
    ? null
    : new Date(source.nextRunAt);
  target.rescheduleCount = source.rescheduleCount ?? 0;
  target.rescheduleStartedAt = source.rescheduleStartedAt === null || source.rescheduleStartedAt === undefined
    ? null
    : new Date(source.rescheduleStartedAt);
  target.retryReason = source.retryReason ?? null;
  target.startDate = source.startDate === null ? null : new Date(source.startDate);
  target.endDate = source.endDate === null ? null : new Date(source.endDate);
  target.hostname = source.hostname ?? null;
  target.unixname = source.unixname ?? null;
  target.pid = source.pid ?? null;
  target.queuedWhen = source.queuedWhen == null ? null : new Date(source.queuedWhen);
  target.scheduledWhen = source.scheduledWhen == null ? null : new Date(source.scheduledWhen);
  target.durationMs = source.durationMs;
  target.result = source.result === undefined ? undefined : structuredClone(source.result);
  target.renderedMapIndex = source.renderedMapIndex ?? null;
  target.error = source.error === null ? null : Object.freeze({ ...source.error });
}

function taskInstanceKey(
  taskId: string,
  mapIndex: number,
  regionId: string | null = null,
  regionIndex: number | null = null,
): string {
  return `${taskId}\u0000${regionId ?? ''}\u0000${regionIndex ?? ''}\u0000${mapIndex}`;
}

function regionTaskKey(taskId: string, regionId: string | null, regionIndex: number | null): string {
  return `${taskId}\u0000${regionId ?? ''}\u0000${regionIndex ?? ''}`;
}

function sameTaskRegion(
  instance: Pick<TaskInstance, 'regionId' | 'regionIndex'>,
  region: Pick<TaskRegion, 'regionId' | 'regionIndex'>,
): boolean {
  return (instance.regionId ?? null) === region.regionId &&
    (instance.regionIndex ?? null) === region.regionIndex;
}

function uniqueTaskRegions(instances: readonly TaskInstance[]): readonly TaskRegion[] {
  const regions = new Map<string, TaskRegion>();
  for (const instance of instances) {
    const regionId = instance.regionId ?? null;
    const regionIndex = instance.regionIndex ?? null;
    const key = regionTaskKey('', regionId, regionIndex);
    regions.set(key, { regionId, regionIndex });
  }
  return [...regions.values()];
}

function findLoopGroup(
  task: DAG['tasks'][number],
  loopGroups: readonly TaskGroup<unknown>[],
): TaskGroup<unknown> | null {
  return loopGroups.find((group) => group.tasks.includes(task)) ?? null;
}

function taskRegionsFor(
  task: DAG['tasks'][number],
  loopGroups: readonly TaskGroup<unknown>[],
  runtimeLoops: ReadonlyMap<string, RuntimeLoop>,
): readonly TaskRegion[] {
  const group = findLoopGroup(task, loopGroups);
  if (group === null) {
    return [{ regionId: null, regionIndex: null }];
  }
  const loop = runtimeLoops.get(group.groupId);
  if (loop === undefined) {
    throw new Error(`TaskGroup loop "${group.groupId}" has no runtime state.`);
  }
  return loop.regions.map((region) => ({
    regionId: region.regionId,
    regionIndex: region.index,
    loop,
  }));
}

function createRuntimeLoops(
  dagId: string,
  runId: string,
  groups: readonly TaskGroup<unknown>[],
  persistedInstances: readonly TaskInstance[],
  persistedTrajectories: readonly TaskLoopTrajectoryRecord[],
): Map<string, RuntimeLoop> {
  if (groups.length === 0) return new Map();

  // Group persisted records once so each loop only scans its own history.
  const groupIdsByTaskId = new Map<string, string[]>();
  const instancesByGroupId = new Map<string, TaskInstance[]>();
  const trajectoriesByGroupId = new Map<string, TaskLoopTrajectoryRecord[]>();
  for (const group of groups) {
    instancesByGroupId.set(group.groupId, []);
    trajectoriesByGroupId.set(group.groupId, []);
    for (const taskId of new Set(group.tasks.map((task) => task.taskId))) {
      const groupIds = groupIdsByTaskId.get(taskId) ?? [];
      groupIds.push(group.groupId);
      groupIdsByTaskId.set(taskId, groupIds);
    }
  }
  for (const instance of persistedInstances) {
    if (instance.regionId == null || instance.regionIndex == null) continue;
    for (const groupId of groupIdsByTaskId.get(instance.taskId) ?? []) {
      instancesByGroupId.get(groupId)!.push(instance);
    }
  }
  for (const trajectory of persistedTrajectories) {
    trajectoriesByGroupId.get(trajectory.groupId)?.push(trajectory);
  }

  return new Map(groups.flatMap((group) => {
    const groupTrajectories = trajectoriesByGroupId.get(group.groupId)!;
    const trajectoriesByRegionId = new Map(groupTrajectories.map((trajectory) => [trajectory.regionId, trajectory]));
    const regions = new Map<string, LoopRegion>();
    const trajectoriesToPersist: TaskLoopTrajectoryRecord[] = [];
    const missingRegionIds = new Set<string>();
    for (const instance of instancesByGroupId.get(group.groupId)!) {
      if (instance.regionId == null || instance.regionIndex == null) continue;
      const trajectory = trajectoriesByRegionId.get(instance.regionId);
      if (trajectory === undefined && !missingRegionIds.has(instance.regionId)) {
        missingRegionIds.add(instance.regionId);
        trajectoriesToPersist.push({
          dagId,
          runId,
          groupId: group.groupId,
          regionId: instance.regionId,
          trajectory: 1,
          forkedFromRegionId: null,
          resumesFromIndex: null,
          supersededAt: null,
          createdAt: new Date(),
        });
      }
      regions.set(regionTaskKey('', instance.regionId, instance.regionIndex), {
        regionId: instance.regionId,
        index: instance.regionIndex,
        trajectory: trajectory?.trajectory ?? 1,
        forkedFromRegionId: trajectory?.forkedFromRegionId ?? null,
        resumesFromIndex: trajectory?.resumesFromIndex ?? null,
      });
    }
    const loopRegions = [...regions.values()].sort((left, right) => left.index - right.index);
    if (loopRegions.length === 0) {
      const initialTrajectory = groupTrajectories
        .filter((trajectory) => trajectory.supersededAt === null && trajectory.resumesFromIndex === null)
        .sort((left, right) => left.trajectory - right.trajectory)[0];
      if (initialTrajectory === undefined) {
        const regionId = randomUUID();
        const initialRegion: LoopRegion = {
          regionId,
          index: 1,
          trajectory: 1,
          forkedFromRegionId: null,
          resumesFromIndex: null,
        };
        loopRegions.push(initialRegion);
        trajectoriesToPersist.push({
          dagId,
          runId,
          groupId: group.groupId,
          regionId,
          trajectory: 1,
          forkedFromRegionId: null,
          resumesFromIndex: null,
          supersededAt: null,
          createdAt: new Date(),
        });
      } else {
        loopRegions.push({
          regionId: initialTrajectory.regionId,
          index: 1,
          trajectory: initialTrajectory.trajectory,
          forkedFromRegionId: initialTrajectory.forkedFromRegionId,
          resumesFromIndex: initialTrajectory.resumesFromIndex,
        });
      }
    }
    const latestIndexByRegionId = new Map<string, number>();
    for (const region of loopRegions) {
      latestIndexByRegionId.set(region.regionId, Math.max(latestIndexByRegionId.get(region.regionId) ?? -Infinity, region.index));
    }
    const pendingTrajectory = groupTrajectories
      .filter((trajectory) => trajectory.supersededAt === null && trajectory.resumesFromIndex !== null)
      .filter((trajectory) => {
        const index = latestIndexByRegionId.get(trajectory.regionId);
        return index === undefined || index < trajectory.resumesFromIndex!;
      })
      .sort((left, right) => right.trajectory - left.trajectory)[0];
    const pendingRegion = pendingTrajectory === undefined
      ? null
      : {
          regionId: pendingTrajectory.regionId,
          index: pendingTrajectory.resumesFromIndex!,
          trajectory: pendingTrajectory.trajectory,
          forkedFromRegionId: pendingTrajectory.forkedFromRegionId,
          resumesFromIndex: pendingTrajectory.resumesFromIndex,
        };
    return [[group.groupId, {
      group,
      regions: loopRegions,
      trajectoriesToPersist,
      pendingTrajectory: pendingRegion,
      complete: false,
    }] as const];
  }));
}

function advanceRuntimeLoops(
  loops: ReadonlyMap<string, RuntimeLoop>,
  instances: ReadonlyMap<string, readonly MutableTaskInstance[]>,
  xcomValues: ReadonlyMap<string, unknown>,
): boolean {
  let changed = false;
  for (const loop of loops.values()) {
    if (loop.complete) {
      continue;
    }
    const definition = loop.group.loopDefinition;
    const region = loop.regions.at(-1);
    if (definition === null || region === undefined) {
      loop.complete = true;
      changed = true;
      continue;
    }
    const gate = (instances.get(definition.gateTaskId) ?? []).find((instance) =>
      instance.mapIndex === -1 && instance.regionId === region.regionId && instance.regionIndex === region.index,
    );
    if (gate === undefined) {
      continue;
    }
    if (gate.state === 'failed' || gate.state === 'upstream_failed' || gate.state === 'skipped' || gate.state === 'removed') {
      loop.complete = true;
      changed = true;
      continue;
    }
    if (gate.state !== 'success') {
      continue;
    }
    const hasUnfinishedBodyTask = loop.group.bodyTasks
      .filter((task) => !task.isTeardown)
      .some((task) => {
        const taskInstances = (instances.get(task.taskId) ?? []).filter((instance) =>
          instance.mapIndex >= -1 && instance.regionId === region.regionId && instance.regionIndex === region.index,
        );
        return taskInstances.length === 0 || taskInstances.some((instance) => !isTerminalTaskState(instance.state));
      });
    if (hasUnfinishedBodyTask) {
      continue;
    }
    const value = xcomValues.get(xcomKey(
      definition.gateTaskId,
      -1,
      'return_value',
      region.regionId,
      region.index,
    ));
    if (!isLoopDecision(value) || value.stop) {
      loop.complete = true;
      changed = true;
      continue;
    }
    if (region.index >= definition.maxIterations) {
      loop.complete = true;
      changed = true;
      continue;
    }
    const nextIndex = region.index + 1;
    if (!loop.regions.some((candidate) => candidate.index === nextIndex)) {
      if (loop.pendingTrajectory?.index === nextIndex) {
        loop.regions.push(loop.pendingTrajectory);
        loop.pendingTrajectory = null;
      } else {
        loop.regions.push({ ...region, index: nextIndex });
      }
      changed = true;
    }
  }
  return changed;
}

function createTaskLoopContext(
  taskId: string,
  loop: RuntimeLoop,
  region: TaskRegion,
  xcomValues: ReadonlyMap<string, unknown>,
  mappedTaskLengths: ReadonlyMap<string, number>,
): TaskLoopContext {
  const definition = loop.group.loopDefinition;
  if (definition === null || region.regionId === null || region.regionIndex === null) {
    throw new Error(`TaskGroup "${loop.group.groupId}" has an incomplete loop runtime definition.`);
  }
  const currentRegion = loop.regions.find((candidate) =>
    candidate.regionId === region.regionId && candidate.index === region.regionIndex,
  );
  if (currentRegion === undefined) {
    throw new Error(`TaskGroup loop "${loop.group.groupId}" lost region ${region.regionId}/${region.regionIndex}.`);
  }
  const previousRegion = loop.regions.find((candidate) => candidate.index === region.regionIndex! - 1);
  const previous = region.regionIndex <= 1
    ? undefined
    : previousRegion === undefined
      ? undefined
      : readTaskXComValue(
        xcomValues,
        mappedTaskLengths,
        definition.terminalTaskId,
        'return_value',
        previousRegion.regionId,
        previousRegion.index,
      );
  const result = taskId === definition.gateTaskId
    ? readTaskXComValue(
        xcomValues,
        mappedTaskLengths,
        definition.terminalTaskId,
        'return_value',
        region.regionId,
        region.regionIndex,
      )
    : undefined;
  return Object.freeze({
    index: region.regionIndex,
    maxIterations: definition.maxIterations,
    previous,
    result,
    regionId: region.regionId,
    trajectory: currentRegion.trajectory,
    forkedFromRegionId: currentRegion.forkedFromRegionId,
    resumesFromIndex: currentRegion.resumesFromIndex,
  });
}

function collectUpstreamStates(
  dagTask: DAG['tasks'][number],
  setupTasks: readonly DAG['tasks'][number][],
  teardownScopeTasks: readonly DAG['tasks'][number][],
  instances: ReadonlyMap<string, readonly MutableTaskInstance[]>,
  region: TaskRegion,
  loopGroups: readonly TaskGroup<unknown>[],
  runtimeLoops: ReadonlyMap<string, RuntimeLoop>,
  mapIndex?: number,
): {
  readonly upstreamStates: readonly TaskState[];
  readonly upstreamSetupStates: readonly TaskState[];
  readonly setupScopeStates: readonly TaskState[];
  readonly teardownScopeStates: readonly TaskState[];
} {
  const upstreamStates: TaskState[] = [];
  const upstreamSetupStates: TaskState[] = [];
  const setupScopeStates: TaskState[] = [];
  const currentLoop = findLoopGroup(dagTask, loopGroups);
  const statesByTaskId = new Map<string, readonly TaskState[]>();
  const getStates = (upstream: DAG['tasks'][number], forScope = false): readonly TaskState[] => {
    const cacheKey = `${forScope ? 'scope' : 'direct'}:${upstream.taskId}`;
    const cached = statesByTaskId.get(cacheKey);
    if (cached !== undefined) {
      return cached;
    }
    const upstreamLoop = findLoopGroup(upstream, loopGroups);
    let taskInstances = instances.get(upstream.taskId) ?? [];
    if (dagTask.groupMapping !== null && upstream.groupMapping?.groupId === dagTask.groupMapping.groupId) {
      if (mapIndex === undefined) return [];
      taskInstances = taskInstances.filter((instance) => instance.mapIndex === mapIndex && sameTaskRegion(instance, region));
    } else if (upstreamLoop !== null && upstreamLoop === currentLoop && region.regionId !== null) {
      taskInstances = taskInstances.filter((instance) => sameTaskRegion(instance, region));
    } else if (upstreamLoop !== null && upstreamLoop.loopGateTask === upstream) {
      const loop = runtimeLoops.get(upstreamLoop.groupId);
      const latestRegion = loop?.regions.at(-1);
      if (loop !== undefined && !loop.complete && dagTask.triggerRule !== 'always') {
        taskInstances = [];
      } else if (latestRegion !== undefined) {
        taskInstances = taskInstances.filter((instance) =>
          instance.regionId === latestRegion.regionId && instance.regionIndex === latestRegion.index,
        );
      } else {
        taskInstances = [];
      }
    } else if (upstreamLoop !== null && upstreamLoop !== currentLoop) {
      const loop = runtimeLoops.get(upstreamLoop.groupId);
      if (!forScope || loop?.complete !== true) taskInstances = [];
    } else {
      taskInstances = taskInstances.filter((instance) => instance.regionId === null);
    }
    const states = taskInstances === undefined || taskInstances.length === 0
      ? ['none' as const]
      : taskInstances.map((instance) => instance.state);
    statesByTaskId.set(cacheKey, states);
    return states;
  };

  for (const upstream of dagTask.upstreamTasks) {
    const states = getStates(upstream);
    upstreamStates.push(...states);
    if (upstream.isSetup) {
      upstreamSetupStates.push(...states);
    }
  }
  for (const setupTask of setupTasks) {
    const states = getStates(setupTask, true);
    setupScopeStates.push(...states);
    if (dagTask.isTeardown) {
      upstreamSetupStates.push(...states);
    }
  }
  const teardownScopeStates = teardownScopeTasks.flatMap((task) => [...getStates(task, true)]);
  return { upstreamStates, upstreamSetupStates, setupScopeStates, teardownScopeStates };
}

function evaluateTaskTriggerDecision(
  dagTask: DAG['tasks'][number],
  upstream: {
    readonly upstreamStates: readonly TaskState[];
    readonly upstreamSetupStates: readonly TaskState[];
    readonly setupScopeStates: readonly TaskState[];
    readonly teardownScopeStates: readonly TaskState[];
  },
): TriggerDecision {
  if (!dagTask.isTeardown && upstream.setupScopeStates.length > 0) {
    const setupDecision = evaluateTriggerRule('all_success', upstream.setupScopeStates, []);
    if (setupDecision !== 'ready') {
      return setupDecision;
    }
  }
  const decision = evaluateTriggerRule(dagTask.triggerRule, upstream.upstreamStates, upstream.upstreamSetupStates);
  if (decision === 'ready' && upstream.teardownScopeStates.some((state) => !isTerminalTaskState(state))) {
    return 'waiting';
  }
  return decision;
}

function createControlFlowDagIndex(dag: DAG): ControlFlowDagIndex {
  const downstreamTasksById = new Map<string, Task<unknown>[]>(dag.tasks.map((task) => [task.taskId, []]));
  for (const task of dag.tasks) {
    for (const upstream of task.upstreamTasks) {
      downstreamTasksById.get(upstream.taskId)?.push(task);
    }
  }
  const controlFlowTasksById = new Map<string, readonly Task<unknown>[]>();
  for (const task of dag.topologicalOrder) {
    const controllers = new Set<Task<unknown>>();
    for (const upstream of task.upstreamTasks) {
      if (upstream.controlFlow !== null) {
        controllers.add(upstream);
      }
      for (const ancestor of controlFlowTasksById.get(upstream.taskId) ?? []) {
        controllers.add(ancestor);
      }
    }
    controlFlowTasksById.set(task.taskId, Object.freeze([...controllers]));
  }
  const loopGroups = dag.taskGroups.filter((group) => group.loopDefinition !== null);
  const loopGroupByTaskId = new Map<string, TaskGroup<unknown> | null>();
  for (const task of dag.tasks) {
    loopGroupByTaskId.set(task.taskId, findLoopGroup(task, loopGroups));
  }
  return {
    dag,
    downstreamTasksById: new Map([...downstreamTasksById].map(([taskId, tasks]) => [
      taskId,
      Object.freeze(tasks),
    ])),
    controlFlowTasksById,
    loopGroupByTaskId,
    branchPlans: new Map(),
  };
}

function shouldWaitForControlFlowDecision(
  dagTask: Task<unknown>,
  region: TaskRegion,
  mapIndex: number,
  instances: ReadonlyMap<string, readonly MutableTaskInstance[]>,
  index: ControlFlowDagIndex,
): boolean {
  const directUpstream = new Set(dagTask.upstreamTasks);
  const taskLoopGroup = index.loopGroupByTaskId.get(dagTask.taskId) ?? null;
  for (const controller of index.controlFlowTasksById.get(dagTask.taskId) ?? []) {
    const controlFlow = controller.controlFlow;
    if (controlFlow === null) {
      continue;
    }
    const isDirect = directUpstream.has(controller);
    if (
      (controlFlow.kind === 'branch' || controlFlow.kind === 'condition' || controlFlow.kind === 'switch') &&
      !isDirect
    ) {
      continue;
    }
    if (controlFlow.kind === 'shortCircuit' && !controlFlow.ignoreDownstreamTriggerRules && !isDirect) {
      continue;
    }
    const controllerLoopGroup = index.loopGroupByTaskId.get(controller.taskId) ?? null;
    if (controllerLoopGroup !== null && controllerLoopGroup !== taskLoopGroup) {
      continue;
    }
    const regionInstances = (instances.get(controller.taskId) ?? []).filter((instance) =>
      instance.regionId === null || (
        region.regionId !== null &&
        instance.regionId === region.regionId &&
        instance.regionIndex === region.regionIndex
      ),
    );
    const applicableInstances = getApplicableControlInstances(
      controller,
      region,
      mapIndex,
      instances,
    );
    if (
      applicableInstances.length === 0
        ? regionInstances.length === 0 || regionInstances.some((instance) => !isTerminalTaskState(instance.state))
        : applicableInstances.some((instance) => !isTerminalTaskState(instance.state))
    ) {
      return true;
    }
  }
  return false;
}

function shouldSkipTaskFromControlFlow(
  dagTask: Task<unknown>,
  region: TaskRegion,
  mapIndex: number,
  instances: ReadonlyMap<string, readonly MutableTaskInstance[]>,
  index: ControlFlowDagIndex,
): boolean {
  const directUpstream = new Set(dagTask.upstreamTasks);
  for (const controller of index.controlFlowTasksById.get(dagTask.taskId) ?? []) {
    const controlFlow = controller.controlFlow;
    if (controlFlow === null) {
      continue;
    }
    const isDirect = directUpstream.has(controller);
    if (
      (controlFlow.kind === 'branch' || controlFlow.kind === 'condition' || controlFlow.kind === 'switch') &&
      !isDirect
    ) {
      continue;
    }
    if (
      controlFlow.kind === 'shortCircuit' &&
      (!controlFlow.ignoreDownstreamTriggerRules && !isDirect || dagTask.isTeardown)
    ) {
      continue;
    }
    const controlInstances = getApplicableControlInstances(
      controller,
      region,
      mapIndex,
      instances,
    );
    if (controlInstances.length === 0 || controlInstances.some((instance) => instance.state !== 'success')) {
      continue;
    }
    if (controlFlow.kind === 'branch' || controlFlow.kind === 'condition' || controlFlow.kind === 'switch') {
      if (controlInstances.every((instance) =>
        getBranchControlFlowPlan(controller, instance, index).skippedTaskIds.has(dagTask.taskId),
      )) {
        return true;
      }
    } else if (controlInstances.every((instance) => isPythonFalsy(instance.result))) {
      return true;
    }
  }
  return false;
}

function getApplicableControlInstances(
  controller: Task<unknown>,
  region: TaskRegion,
  mapIndex: number,
  instances: ReadonlyMap<string, readonly MutableTaskInstance[]>,
): readonly MutableTaskInstance[] {
  const regionInstances = (instances.get(controller.taskId) ?? []).filter((instance) =>
    instance.regionId === null || (
      region.regionId !== null &&
      instance.regionId === region.regionId &&
      instance.regionIndex === region.regionIndex
    ),
  );
  const controllerIsMapped = regionInstances.some((instance) => instance.mapIndex >= 0);
  if (mapIndex >= 0 && controllerIsMapped) {
    return regionInstances.filter((instance) => instance.mapIndex === mapIndex);
  }
  return regionInstances;
}

function getBranchControlFlowPlan(
  branchTask: Task<unknown>,
  branchInstance: MutableTaskInstance,
  index: ControlFlowDagIndex,
): BranchControlFlowPlan {
  const cacheKey = taskInstanceKey(
    branchTask.taskId,
    branchInstance.mapIndex,
    branchInstance.regionId,
    branchInstance.regionIndex,
  );
  const cached = index.branchPlans.get(cacheKey);
  if (cached !== undefined && cached.result === branchInstance.result) {
    return cached.plan;
  }
  const controlFlow = branchTask.controlFlow;
  if (controlFlow === null || controlFlow.kind === 'shortCircuit') {
    throw new TypeError(`Task "${branchTask.taskId}" does not define a branch control flow.`);
  }
  const selectedRootIds = resolveBranchTargets(index.dag, branchTask, branchInstance.result);
  const skippedTaskIds = new Set<string>();
  if (controlFlow.kind === 'condition' || controlFlow.kind === 'switch') {
    const candidateIds = controlFlow.kind === 'condition'
      ? [controlFlow.whenTrueTaskId, controlFlow.whenFalseTaskId].filter(
          (taskId): taskId is string => taskId !== null,
        )
      : controlFlow.targetTaskIds;
    for (const taskId of candidateIds) {
      if (!selectedRootIds.includes(taskId)) {
        skippedTaskIds.add(taskId);
      }
    }
  } else {
    const selectedPathIds = new Set<string>();
    const pending = selectedRootIds.map((taskId) => index.dag.getTask(taskId)).filter(
      (task): task is Task<unknown> => task !== undefined,
    );
    while (pending.length > 0) {
      const selected = pending.pop();
      if (selected === undefined || selectedPathIds.has(selected.taskId)) {
        continue;
      }
      selectedPathIds.add(selected.taskId);
      pending.push(...(index.downstreamTasksById.get(selected.taskId) ?? []));
    }
    for (const downstream of index.downstreamTasksById.get(branchTask.taskId) ?? []) {
      if (!selectedPathIds.has(downstream.taskId)) {
        skippedTaskIds.add(downstream.taskId);
      }
    }
  }
  const plan = Object.freeze({ skippedTaskIds });
  index.branchPlans.set(cacheKey, { result: branchInstance.result, plan });
  return plan;
}

function resolveBranchTargets(
  dag: DAG,
  branchTask: Task<unknown>,
  selection: unknown,
): readonly string[] {
  const controlFlow = branchTask.controlFlow;
  if (controlFlow === null || controlFlow.kind === 'shortCircuit') {
    throw new TypeError(`Task "${branchTask.taskId}" does not define a branch control flow.`);
  }
  let targetIds: readonly unknown[];
  if (controlFlow.kind === 'condition') {
    if (typeof selection !== 'boolean') {
      throw new TypeError(`Condition task "${branchTask.taskId}" must return a boolean.`);
    }
    const targetId = selection ? controlFlow.whenTrueTaskId : controlFlow.whenFalseTaskId;
    if (targetId === null) {
      if (selection) {
        throw new TypeError(`Condition task "${branchTask.taskId}" has no true branch.`);
      }
      return Object.freeze([]);
    }
    targetIds = [targetId];
  } else if (controlFlow.kind === 'switch') {
    if (typeof selection !== 'string') {
      throw new TypeError(`Switch task "${branchTask.taskId}" must return a case task.`);
    }
    if (!controlFlow.targetTaskIds.includes(selection)) {
      throw new TypeError(
        `Switch task "${branchTask.taskId}" returned "${selection}"; expected one of: ${controlFlow.targetTaskIds.join(', ')}.`,
      );
    }
    targetIds = [selection];
  } else {
    if (selection === null) {
      return Object.freeze([]);
    }
    targetIds = typeof selection === 'string'
      ? [selection]
      : Array.isArray(selection)
        ? selection
        : [];
    if (targetIds.length === 0 && selection !== null && !Array.isArray(selection)) {
      throw new TypeError(
        `Branch task "${branchTask.taskId}" must return a task ID, task group ID, list, or null.`,
      );
    }
  }
  const directDownstreamIds = new Set(
    dag.tasks.filter((task) => task.upstreamTasks.includes(branchTask)).map((task) => task.taskId),
  );
  const selectedRootIds = new Set<string>();
  for (const targetId of targetIds) {
    if (typeof targetId !== 'string' || targetId.length === 0) {
      throw new TypeError(`Branch task "${branchTask.taskId}" returned an invalid target ID.`);
    }
    const group = dag.taskGroups.find((candidate) => candidate.groupId === targetId);
    if (group !== undefined) {
      for (const root of group.rootTasks) {
        if (!directDownstreamIds.has(root.taskId)) {
          throw new TypeError(
            `Branch task "${branchTask.taskId}" must select a directly downstream task or task group; "${targetId}" is not directly downstream.`,
          );
        }
        selectedRootIds.add(root.taskId);
      }
      continue;
    }
    if (!directDownstreamIds.has(targetId)) {
      throw new TypeError(
        `Branch task "${branchTask.taskId}" must select a directly downstream task or task group; "${targetId}" is not directly downstream.`,
      );
    }
    selectedRootIds.add(targetId);
  }
  return Object.freeze([...selectedRootIds]);
}

function isPythonFalsy(value: unknown): boolean {
  if (value === null || value === undefined || value === false) {
    return true;
  }
  if (typeof value === 'number') {
    return value === 0 || Number.isNaN(value);
  }
  if (typeof value === 'bigint') {
    return value === 0n;
  }
  if (typeof value === 'string') {
    return value.length === 0;
  }
  if (Array.isArray(value)) {
    return value.length === 0;
  }
  if (value instanceof Map || value instanceof Set) {
    return value.size === 0;
  }
  if (ArrayBuffer.isView(value) || value instanceof ArrayBuffer) {
    return value.byteLength === 0;
  }
  if (typeof value === 'object') {
    const prototype = Object.getPrototypeOf(value);
    return (prototype === Object.prototype || prototype === null) && Object.keys(value).length === 0;
  }
  return false;
}

const mappingSourceTaskIds = new WeakMap<DAG, ReadonlySet<string>>();

function publishTaskResult(task: Task<unknown>, instance: MutableTaskInstance, values: Map<string, unknown>, result: unknown): void {
  const stored = task.doXcomPush || task.controlFlow !== null || task.externalClearMarkerDepth !== null
    ? structuredClone(result) : undefined;
  if (task.doXcomPush && stored !== null && stored !== undefined) {
    const entries: [string, unknown][] = [];
    if (task.multipleOutputs) {
      if (!isPlainRecord(stored)) throw new TypeError('Multiple outputs require an object result.');
      for (const [key, value] of Object.entries(stored)) {
        if (key.length === 0) throw new TypeError('Multiple output keys must not be empty.');
        entries.push([key, value]);
      }
    }
    entries.push(['return_value', stored]);
    for (const [key, value] of entries) {
      values.set(xcomKey(task.taskId, instance.mapIndex, key, instance.regionId, instance.regionIndex), value);
    }
  }
  instance.result = stored;
}

function validateMappingSourceResult(dag: DAG, instance: MutableTaskInstance, result: unknown): void {
  // Mapped tasks already produce one value per instance.
  if (instance.mapIndex >= 0) return;
  let sources = mappingSourceTaskIds.get(dag);
  if (sources === undefined) {
    const ids = new Set<string>();
    for (const task of dag.tasks) {
      for (const input of (task.groupMapping?.task ?? task).mappingInputs) {
        for (const output of mappingInputOutputs(input)) {
          if (output.key === 'return_value') ids.add(output.task.taskId);
        }
      }
    }
    sources = ids;
    mappingSourceTaskIds.set(dag, sources);
  }
  if (!sources.has(instance.taskId)) return;
  if (result === null || result === undefined) throw new XComForMappingNotPushedError(instance.taskId);
  const length = Array.isArray(result) ? result.length : isPlainRecord(result) ? Object.keys(result).length : null;
  if (length === null) throw new UnmappableXComTypePushedError(instance.taskId);
  const limit = getMaxMapLength();
  if (length > limit) throw new UnmappableXComLengthPushedError(instance.taskId, length, limit);
}

function areMappingSourcesTerminal(
  dagTask: DAG['tasks'][number],
  instances: ReadonlyMap<string, readonly MutableTaskInstance[]>,
  region: TaskRegion,
  loopGroups: readonly TaskGroup<unknown>[],
): boolean {
  const currentLoop = findLoopGroup(dagTask, loopGroups);
  return (dagTask.groupMapping?.task ?? dagTask).mappingInputs.every((input) => mappingInputOutputs(input).every((output) => {
    const sourceLoop = findLoopGroup(output.task, loopGroups);
    let sourceInstances = instances.get(output.task.taskId) ?? [];
    if (sourceLoop !== null && sourceLoop === currentLoop) {
      sourceInstances = sourceInstances.filter((instance) => sameTaskRegion(instance, region));
    } else {
      sourceInstances = sourceInstances.filter((instance) => instance.regionId === null);
    }
    return sourceInstances !== undefined &&
      sourceInstances.length > 0 &&
      sourceInstances.every((instance) => isTerminalTaskState(instance.state));
  }));
}

function resolveMappedArguments(
  dagTask: DAG['tasks'][number],
  xcomValues: ReadonlyMap<string, unknown>,
  mappedTaskLengths: ReadonlyMap<string, number>,
  regionId: string | null,
  regionIndex: number | null,
  loopGroups: readonly TaskGroup<unknown>[],
): readonly Readonly<Record<string, unknown>>[] {
  if (dagTask.groupMapping !== null) {
    const groupArguments = resolveMappedArguments(
      dagTask.groupMapping.task, xcomValues, mappedTaskLengths, regionId, regionIndex, loopGroups,
    );
    return groupArguments.map((inputs) => Object.freeze({
      ...dagTask.partialArguments, [MAPPED_GROUP_ARGUMENTS]: inputs,
    }));
  }
  if (dagTask.mappingInputs.length === 0) {
    return Object.freeze([dagTask.partialArguments]);
  }
  const limit = getMaxMappedInstances();
  let combinations: Readonly<Record<string, unknown>>[] = [dagTask.partialArguments];
  for (const input of dagTask.mappingInputs) {
    let values: readonly unknown[];
    if (input.expression !== undefined) {
      values = input.expression.plans((output) => {
        const sourceIsInLoop = findLoopGroup(output.task, loopGroups) !== null;
        return readTaskXComValue(xcomValues, mappedTaskLengths, output.task.taskId, output.key,
          sourceIsInLoop ? regionId : null, sourceIsInLoop ? regionIndex : null);
      }, limit);
    } else if (input.output !== undefined) {
      const sourceIsInLoop = findLoopGroup(input.output.task, loopGroups) !== null;
      const outputValue = readTaskXComValue(
        xcomValues,
        mappedTaskLengths,
        input.output.task.taskId,
        input.output.key,
        sourceIsInLoop ? regionId : null,
        sourceIsInLoop ? regionIndex : null,
      );
      if (input.kind === 'kwargs') {
        if (!Array.isArray(outputValue)) {
          throw new TypeError(
            `Task output "${input.output.task.taskId}.${input.output.key}" must be an array of argument objects for expandKwargs.`,
          );
        }
        values = outputValue;
      } else if (Array.isArray(outputValue)) {
        values = outputValue;
      } else if (isPlainRecord(outputValue)) {
        values = Object.entries(outputValue);
      } else {
        throw new TypeError(
          `Task output "${input.output.task.taskId}.${input.output.key}" must be an array or object to map over.`,
        );
      }
    } else {
      values = input.values ?? [];
    }
    const inputName = input.kind === 'kwargs' ? 'expandKwargs input' : `mapped argument "${input.parameter}"`;
    if (values.length > limit) {
      throw new RangeError(`${inputName} exceeds the maximum length of ${limit}.`);
    }
    if (values.length === 0) {
      return Object.freeze([]);
    }
    if (combinations.length * values.length > limit) {
      throw new RangeError(`Task "${dagTask.taskId}" exceeds the maximum of ${limit} mapped instances.`);
    }
    combinations = combinations.flatMap((partial) => values.map((value) => {
      if (input.kind === 'argument') {
        return Object.freeze({ ...partial, [input.parameter]: structuredClone(value) });
      }
      if (input.expression !== undefined) {
        return Object.freeze({ ...partial, [MAPPING_KWARGS_KEY]: structuredClone(value) });
      }
      if (!isPlainRecord(value)) {
        throw new TypeError('Each expandKwargs value must be a plain object.');
      }
      const mappedArguments = structuredClone(value);
      for (const parameter of Object.keys(mappedArguments)) {
        validateMappingParameterName(parameter);
        if (Object.hasOwn(partial, parameter)) {
          throw new TypeError(`Task argument "${parameter}" cannot be both partial and mapped.`);
        }
      }
      return Object.freeze({ ...partial, ...mappedArguments });
    }));
  }
  return Object.freeze(combinations);
}

function readTaskXComValue(
  xcomValues: ReadonlyMap<string, unknown>,
  mappedTaskLengths: ReadonlyMap<string, number>,
  taskId: string,
  key: string,
  regionId: string | null,
  regionIndex: number | null,
): unknown {
  const scalarKey = xcomKey(taskId, -1, key, regionId, regionIndex);
  if (xcomValues.has(scalarKey)) {
    return xcomValues.get(scalarKey);
  }
  const mappedLength = mappedTaskLengths.get(mappedTaskLengthKey(taskId, regionId, regionIndex));
  if (mappedLength !== undefined) {
    const values: unknown[] = [];
    for (let mapIndex = 0; mapIndex < mappedLength; mapIndex += 1) {
      const mappedKey = xcomKey(taskId, mapIndex, key, regionId, regionIndex);
      if (xcomValues.has(mappedKey)) values.push(xcomValues.get(mappedKey));
    }
    return values;
  }
  const prefix = `${taskId}\u0000`;
  const values: Array<{ mapIndex: number; value: unknown }> = [];
  for (const [storedKey, value] of xcomValues) {
    if (!storedKey.startsWith(prefix)) {
      continue;
    }
    const regionIdSeparator = storedKey.indexOf('\u0000', prefix.length);
    const regionIndexSeparator = storedKey.indexOf('\u0000', regionIdSeparator + 1);
    const mapIndexSeparator = storedKey.indexOf('\u0000', regionIndexSeparator + 1);
    if (regionIdSeparator < 0 || regionIndexSeparator < 0 || mapIndexSeparator < 0 ||
        storedKey.slice(mapIndexSeparator + 1) !== key) {
      continue;
    }
    const currentRegionId = storedKey.slice(prefix.length, regionIdSeparator) || null;
    const regionIndexValue = storedKey.slice(regionIdSeparator + 1, regionIndexSeparator);
    const currentRegionIndex = regionIndexValue.length === 0 ? null : Number(regionIndexValue);
    const mapIndex = Number(storedKey.slice(regionIndexSeparator + 1, mapIndexSeparator));
    if (currentRegionId === regionId && currentRegionIndex === regionIndex &&
        Number.isSafeInteger(mapIndex) && mapIndex >= 0) {
      values.push({ mapIndex, value });
    }
  }
  if (values.length === 0) {
    return undefined;
  }
  values.sort((left, right) => left.mapIndex - right.mapIndex);
  return values.map(({ value }) => value);
}

function isPlainRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function calculateEffectivePriorityWeights(dag: DAG): ReadonlyMap<string, number> {
  const downstream = new Map<DAG['tasks'][number], DAG['tasks'][number][]>();
  for (const dagTask of dag.tasks) {
    downstream.set(dagTask, []);
  }
  for (const dagTask of dag.tasks) {
    for (const upstream of dagTask.upstreamTasks) {
      downstream.get(upstream)?.push(dagTask);
    }
  }

  const weights = new Map<string, number>();
  for (const dagTask of dag.tasks) {
    const related = new Set<DAG['tasks'][number]>();
    const pending = [...(dagTask.weightRule === 'upstream' ? dagTask.upstreamTasks : downstream.get(dagTask) ?? [])];
    if (dagTask.weightRule !== 'absolute') {
      while (pending.length > 0) {
        const relatedTask = pending.pop();
        if (relatedTask === undefined || related.has(relatedTask)) {
          continue;
        }
        related.add(relatedTask);
        pending.push(...(dagTask.weightRule === 'upstream'
          ? relatedTask.upstreamTasks
          : downstream.get(relatedTask) ?? []));
      }
    }
    const rawWeight = dagTask.priorityWeight + [...related].reduce((total, task) => total + task.priorityWeight, 0);
    weights.set(dagTask.taskId, Math.min(2_147_483_647, Math.max(-2_147_483_648, rawWeight)));
  }
  return weights;
}

function toTaskFailure(error: unknown): TaskFailure {
  if (error instanceof Error) {
    return Object.freeze({ name: error.name, message: error.message, stack: error.stack ?? null });
  }
  return Object.freeze({ name: 'Error', message: String(error), stack: null });
}

function normalizeTaskExecutionError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

async function persistTaskDeferral(
  error: TaskDeferralSignal,
  instance: MutableTaskInstance,
  options: TaskExecutionOptions,
  executionTimeoutMs: number | null,
): Promise<void> {
  const hitlRequest = error.specification.type === 'airflow_typescript.hitl_wait'
    ? getHITLRequestFromSpecification(error.specification) : undefined;
  const createdAt = new Date();
  await options.saveXComs(listTaskXComs(
    options.xcomValues, instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex,
  ).map(({ key, value }) => ({
    dagId: instance.dagId, runId: instance.runId, taskId: instance.taskId, mapIndex: instance.mapIndex,
    regionId: instance.regionId, regionIndex: instance.regionIndex, key, tryNumber: instance.tryNumber, value, createdAt,
  })));
  instance.error = null;
  instance.nextRunAt = null;
  await options.setTaskState(instance, hitlRequest === undefined ? 'deferred' : 'awaiting_input', [], {
    specification: error.specification, timeoutMs: error.timeoutMs, timeoutError: error.timeoutError, executionTimeoutMs,
    ...(hitlRequest === undefined ? {} : { hitlRequest }),
  });
}

function getHITLRequestFromSpecification(specification: TriggerSpecification): HITLRequestInput {
  const requestIndex = specification.args.requestIndex;
  if (typeof requestIndex !== 'number' || !Number.isSafeInteger(requestIndex) || requestIndex < 1) {
    throw new TypeError('HITL trigger requestIndex must be a positive integer.');
  }
  return {
    requestIndex,
    request: normalizeHITLRequest(specification.args.request as unknown as HITLRequest),
  };
}

async function evaluateTaskRetryPolicy(
  policy: RetryPolicy | null,
  exception: Error,
  tryNumber: number,
  maxTries: number,
  context: TaskContext | undefined,
  writeTaskLog: TaskContextOptions['writeTaskLog'],
  evaluateInPinnedBundle?: () => Promise<RetryDecision>,
): Promise<RetryDecision> {
  if (policy === null && evaluateInPinnedBundle === undefined) {
    return RetryDecision.default();
  }
  try {
    const result = evaluateInPinnedBundle === undefined
      ? await policy!.evaluate(exception, tryNumber, maxTries, context)
      : await evaluateInPinnedBundle();
    if (!isRetryDecision(result)) {
      throw new TypeError('A retry policy must return a RetryDecision.');
    }
    if (result.action !== RetryAction.DEFAULT && result.reason !== null) {
      writeTaskLog?.('stdout', `Retry policy decision action=${result.action} reason=${result.reason}\n`);
    }
    return result;
  } catch (error) {
    writeTaskLog?.(
      'stderr',
      `Retry policy evaluation failed; using standard retry behavior: ${error instanceof Error ? error.message : String(error)}\n`,
    );
    return RetryDecision.default();
  }
}

function getTaskReschedulePlan(
  instance: MutableTaskInstance,
  decision: RetryDecision,
  defaultDelayMs: number,
  now = new Date(),
): {
  readonly allowed: boolean;
  readonly nextRunAt: Date;
  readonly rescheduleCount: number;
  readonly rescheduleStartedAt: Date;
  readonly boundReason: string;
} {
  const rescheduleCount = instance.rescheduleCount + 1;
  const rescheduleStartedAt = instance.rescheduleStartedAt ?? now;
  const reachedBounds: string[] = [];
  if (decision.maxReschedules !== null && rescheduleCount > decision.maxReschedules) {
    reachedBounds.push(`maxReschedules=${decision.maxReschedules}`);
  }
  if (
    decision.rescheduleTimeoutMs !== null &&
    now.getTime() - rescheduleStartedAt.getTime() >= decision.rescheduleTimeoutMs
  ) {
    reachedBounds.push(`rescheduleTimeoutMs=${decision.rescheduleTimeoutMs}ms`);
  }
  const reason = decision.reason ?? instance.error?.message ?? 'Task failed';
  const boundReason = `Reschedule limit reached (${reachedBounds.join(', ')}): ${reason}`;
  const delayMs = decision.delayMs ?? defaultDelayMs;
  return {
    allowed: reachedBounds.length === 0,
    nextRunAt: taskRunAt(delayMs, now.getTime()),
    rescheduleCount,
    rescheduleStartedAt,
    boundReason,
  };
}

function taskRunAt(delayMs: number, from = Date.now()): Date {
  const maximumDate = 8_640_000_000_000_000;
  return new Date(Math.min(from + delayMs, maximumDate));
}

function isTaskFailedError(error: unknown): error is Error {
  return error instanceof TaskFailedError || (error instanceof Error && error.name === 'TaskFailedError');
}

function toTaskInstance(instance: MutableTaskInstance): TaskInstance {
  return Object.freeze({
    ...instance,
    nextRunAt: instance.nextRunAt === null ? null : new Date(instance.nextRunAt),
    rescheduleStartedAt: instance.rescheduleStartedAt === null ? null : new Date(instance.rescheduleStartedAt),
    startDate: instance.startDate === null ? null : new Date(instance.startDate),
    endDate: instance.endDate === null ? null : new Date(instance.endDate),
    hostname: instance.hostname,
    unixname: instance.unixname,
    pid: instance.pid,
    queuedWhen: instance.queuedWhen === null ? null : new Date(instance.queuedWhen),
    scheduledWhen: instance.scheduledWhen === null ? null : new Date(instance.scheduledWhen),
    error: instance.error === null ? null : Object.freeze({ ...instance.error }),
    regionId: instance.regionId,
    regionIndex: instance.regionIndex,
  });
}

async function updateRenderedMapIndex(
  task: Task<unknown>,
  instance: MutableTaskInstance,
  contextOptions: TaskContextOptions,
  arguments_: Readonly<Record<string, unknown>>,
  runner: TaskRunner,
  executorName: string,
  signal?: AbortSignal,
): Promise<void> {
  const taskContextOptions = { ...contextOptions, taskInstance: toTaskInstance(instance) };
  const context = createTaskContext(taskContextOptions);
  const hasTemplateExtensions = task.templateMacrosInBundle || task.templateFiltersInBundle ||
    task.groupMapping !== null ||
    task.mappingInputs.some((input) => input.expression !== undefined) ||
    Object.keys(task.userDefinedMacros).length > 0 || Object.keys(task.userDefinedFilters).length > 0;
  const rendered = hasTemplateExtensions && runner.renderMapIndex !== undefined
    ? await runner.renderMapIndex(task, taskContextOptions, arguments_, signal, executorName)
    : await renderTaskMapIndexTemplate(task, context, arguments_);
  if (rendered !== null) {
    instance.renderedMapIndex = rendered;
  }
}

function freezeEvent(event: DagRunEvent): DagRunEvent {
  if (event.type === 'task_instance_state') {
    return Object.freeze({
      ...event,
      timestamp: new Date(event.timestamp),
      error: event.error === null ? null : Object.freeze({ ...event.error }),
    });
  }
  return Object.freeze({ ...event, timestamp: new Date(event.timestamp) });
}

function xcomKey(
  taskId: string,
  mapIndex: number,
  key: string,
  regionId: string | null = null,
  regionIndex: number | null = null,
): string {
  return `${taskId}\u0000${regionId ?? ''}\u0000${regionIndex ?? ''}\u0000${mapIndex}\u0000${key}`;
}

function clearXComForTask(
  xcomValues: Map<string, unknown>,
  taskId: string,
  mapIndex: number,
  regionId: string | null = null,
  regionIndex: number | null = null,
): void {
  const prefix = `${taskId}\u0000${regionId ?? ''}\u0000${regionIndex ?? ''}\u0000${mapIndex}\u0000`;
  for (const key of xcomValues.keys()) {
    if (key.startsWith(prefix)) {
      xcomValues.delete(key);
    }
  }
}

function listTaskXComs(
  xcomValues: Map<string, unknown>,
  taskId: string,
  mapIndex: number,
  regionId: string | null = null,
  regionIndex: number | null = null,
): readonly { key: string; value: unknown }[] {
  const prefix = `${taskId}\u0000${regionId ?? ''}\u0000${regionIndex ?? ''}\u0000${mapIndex}\u0000`;
  const records: { key: string; value: unknown }[] = [];
  for (const [key, value] of xcomValues) {
    if (key.startsWith(prefix)) {
      records.push({ key: key.slice(prefix.length), value });
    }
  }
  return records;
}

class TaskExecutionTimeoutError extends Error {
  constructor(taskId: string, timeoutMs: number) {
    super(`Task "${taskId}" exceeded its execution timeout of ${timeoutMs}ms.`);
    this.name = 'TaskExecutionTimeoutError';
  }
}

class TaskInstanceFinalizedError extends Error {
  constructor(readonly instance: TaskInstance) {
    super('The task instance has already been finalized.');
  }
}

function runTaskRunnerWithTimeout<T>(
  operation: (signal: AbortSignal) => Promise<T>,
  runSignal: AbortSignal,
  timeoutMs: number | null,
  taskId: string,
  waitsForCancellation: boolean,
  startedAt = Date.now(),
): Promise<T> {
  if (timeoutMs === null || timeoutMs === 0) {
    return waitsForCancellation
      ? runTaskRunnerUntilStopped(operation, runSignal)
      : runTaskRunnerWithSignal(() => operation(runSignal), runSignal);
  }

  const timeoutController = new AbortController();
  const signal = AbortSignal.any([runSignal, timeoutController.signal]);
  let timer: NodeJS.Timeout | undefined;
  const scheduleTimeout = (): void => {
    const remainingMs = timeoutMs - (Date.now() - startedAt);
    if (remainingMs <= 0) {
      timeoutController.abort(new TaskExecutionTimeoutError(taskId, timeoutMs));
      return;
    }
    timer = setTimeout(scheduleTimeout, Math.min(remainingMs, 2_147_483_647));
  };
  scheduleTimeout();

  const taskRun = waitsForCancellation
    ? runTaskRunnerUntilStopped(operation, signal)
    : runTaskRunnerWithSignal(() => operation(signal), signal);
  return taskRun.finally(() => {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  });
}

function runTaskRunnerUntilStopped<T>(
  operation: (signal: AbortSignal) => Promise<T>,
  signal: AbortSignal,
): Promise<T> {
  if (signal.aborted) {
    return Promise.reject(taskCancellationForSignal(signal));
  }
  let operationPromise: Promise<T>;
  try {
    operationPromise = operation(signal);
  } catch (error) {
    return Promise.reject(error);
  }
  return operationPromise.then(
    (value) => {
      if (signal.aborted) {
        throw taskCancellationForSignal(signal);
      }
      return value;
    },
    (error: unknown) => {
      if (error instanceof DagRunLeaseLostError) throw error;
      if (signal.aborted) {
        throw taskCancellationForSignal(signal);
      }
      throw error;
    },
  );
}

function runTaskRunnerWithSignal<T>(operation: () => Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    return Promise.reject(taskCancellationForSignal(signal));
  }
  return new Promise<T>((resolve, reject) => {
    let settled = false;
    const cleanup = (): void => signal.removeEventListener('abort', onAbort);
    const finish = (callback: () => void): void => {
      if (settled) {
        return;
      }
      settled = true;
      cleanup();
      callback();
    };
    const onAbort = (): void => finish(() => reject(taskCancellationForSignal(signal)));
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) {
      onAbort();
      return;
    }
    try {
      operation().then(
        (value) => finish(() => resolve(value)),
        (error: unknown) => finish(() => reject(error)),
      );
    } catch (error) {
      finish(() => reject(error));
    }
  });
}

function taskCancellationForSignal(signal: AbortSignal): Error {
  return signal.reason instanceof Error
    ? signal.reason
    : new TaskExecutionCancelledError('DAG run was timed out.');
}

async function waitForDagRunSchedulingChange(
  metadataStore: MetadataStore, dagId: string, runId: string, versionId: string | null, checkPause: boolean,
  signal: AbortSignal,
  onError: (error: unknown) => void,
): Promise<'pause' | 'definition' | null> {
  while (!signal.aborted) {
    await delay(1000, signal);
    if (signal.aborted) return null;
    try {
      const run = await metadataStore.getDagRun(dagId, runId);
      if (run === null || getDagRunDefinitionVersionId(run) !== versionId) return 'definition';
      if (checkPause && await metadataStore.isDagRunSchedulingSuspended(dagId, runId)) return 'pause';
    } catch (error) {
      if (!signal.aborted) onError(error);
    }
  }
  return null;
}

function delay(milliseconds: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    let settled = false;
    let timer: NodeJS.Timeout | null = null;
    const cleanup = (): void => {
      if (timer !== null) {
        clearTimeout(timer);
      }
      signal?.removeEventListener('abort', finish);
    };
    const finish = (): void => {
      if (settled) {
        return;
      }
      settled = true;
      cleanup();
      resolve();
    };
    signal?.addEventListener('abort', finish, { once: true });
    if (signal?.aborted) {
      finish();
      return;
    }
    let remaining = Math.max(0, Math.ceil(milliseconds));
    const schedule = (): void => {
      const interval = Math.min(remaining, 2_147_483_647);
      timer = setTimeout(() => {
        remaining -= interval;
        if (remaining === 0) {
          finish();
        } else {
          schedule();
        }
      }, interval);
    };
    schedule();
  });
}

function getNextTaskRescheduleAt(
  instances: readonly MutableTaskInstance[],
  active: ReadonlyMap<string, Promise<void>>,
): number | null {
  let nextRunAt: number | null = null;
  for (const instance of instances) {
    if (
      active.has(taskInstanceKey(instance.taskId, instance.mapIndex, instance.regionId, instance.regionIndex)) ||
      (instance.state !== 'up_for_retry' && instance.state !== 'up_for_reschedule')
    ) {
      continue;
    }
    const candidate = instance.nextRunAt?.getTime() ?? Date.now();
    if (nextRunAt === null || candidate < nextRunAt) {
      nextRunAt = candidate;
    }
  }
  return nextRunAt;
}

function createAbortableTimer(
  milliseconds: number,
  signal: AbortSignal,
): { readonly promise: Promise<void>; readonly cancel: () => void } {
  let resolvePromise: (() => void) | null = null;
  let timer: NodeJS.Timeout | null = null;
  let settled = false;
  const promise = new Promise<void>((resolve) => {
    resolvePromise = resolve;
  });
  const settle = (): void => {
    if (settled) {
      return;
    }
    settled = true;
    if (timer !== null) {
      clearTimeout(timer);
      timer = null;
    }
    signal.removeEventListener('abort', settle);
    resolvePromise?.();
  };
  signal.addEventListener('abort', settle, { once: true });
  if (signal.aborted) {
    settle();
  } else {
    timer = setTimeout(settle, Math.min(Math.max(0, Math.ceil(milliseconds)), 2_147_483_647));
  }
  return { promise, cancel: settle };
}

function resolveDagRunTiming(dag: DAG, options: RunOptions, runAfter: Date, resuming: boolean): DagRunTiming {
  const runType = options.runType ?? 'manual';
  if (!isDagRunType(runType)) throw new TypeError(`Invalid DAG run type: ${String(runType)}`);
  if (!resuming) assertDagRunTypeAllowed(dag.dagId, dag.allowedRunTypes, runType);
  const partitionKey = options.partitionKey ?? null;
  if (partitionKey !== null) {
    validatePartitionKey(partitionKey);
    if (!resuming && dag.timetable?.partitioned !== true && dag.timetable?.partitionedAtRuntime !== true) {
      throw new TypeError('partitionKey requires a partitioned DAG.');
    }
  }
  let partitionDate = options.partitionDate === undefined || options.partitionDate === null
    ? null : copyValidDate(options.partitionDate, 'partitionDate');
  if (partitionDate !== null && partitionKey === null) throw new TypeError('partitionDate requires a partitionKey.');
  if (!resuming && partitionKey !== null && partitionDate === null) {
    partitionDate = dag.timetable?.resolvePartitionDate?.(partitionKey) ?? null;
  }
  let logicalDate: Date | null;
  let dataInterval: DataInterval | null;
  if (runType === 'asset_triggered') {
    if ((options.logicalDate !== undefined && options.logicalDate !== null) ||
        (options.dataInterval !== undefined && options.dataInterval !== null)) {
      throw new TypeError('Asset-triggered DAG runs do not have a logical date or data interval.');
    }
    logicalDate = null;
    dataInterval = null;
  } else if (runType === 'asset_materialization') {
    if (options.logicalDate == null) {
      if (options.dataInterval !== undefined && options.dataInterval !== null) {
        throw new TypeError('Asset materialization runs without a logical date do not have a data interval.');
      }
      logicalDate = null;
      dataInterval = null;
    } else {
      logicalDate = copyValidDate(options.logicalDate, 'logicalDate');
      if (options.dataInterval === null) {
        dataInterval = null;
      } else {
        const interval = options.dataInterval ?? dag.timetable?.inferManualDataInterval?.(logicalDate) ??
          { start: logicalDate, end: logicalDate };
        const start = copyValidDate(interval.start, 'dataInterval.start');
        const end = copyValidDate(interval.end, 'dataInterval.end');
        if (end.getTime() < start.getTime()) throw new RangeError('dataInterval.end must be at or after dataInterval.start.');
        dataInterval = Object.freeze({ start, end });
      }
    }
  } else if ((runType === 'manual' || runType === 'operator_triggered') && options.logicalDate === null) {
    if (options.dataInterval != null) throw new TypeError('A DAG run without a logical date cannot have a data interval.');
    logicalDate = null;
    dataInterval = null;
  } else if ((runType === 'scheduled' || runType === 'backfill') &&
      ((dag.timetable?.partitioned === true && partitionKey !== null &&
        options.logicalDate == null && options.dataInterval == null) ||
       (resuming && options.logicalDate === null && options.dataInterval === null))) {
    logicalDate = null;
    dataInterval = null;
  } else {
    if (options.logicalDate === null || options.dataInterval === null) {
      throw new TypeError('This DAG run requires a logical date and data interval.');
    }
    const requestedDate = options.logicalDate === undefined ? runAfter : copyValidDate(options.logicalDate, 'logicalDate');
    const inferred = (runType === 'manual' || runType === 'operator_triggered') && options.dataInterval === undefined
      ? dag.timetable?.inferManualDataInterval?.(requestedDate) : undefined;
    const start = options.dataInterval === undefined ? copyValidDate(inferred?.start ?? requestedDate, 'dataInterval.start')
      : copyValidDate(options.dataInterval.start, 'dataInterval.start');
    const end = options.dataInterval === undefined ? copyValidDate(inferred?.end ?? requestedDate, 'dataInterval.end')
      : copyValidDate(options.dataInterval.end, 'dataInterval.end');
    if (end.getTime() < start.getTime()) throw new RangeError('dataInterval.end must be at or after dataInterval.start.');
    logicalDate = runType === 'manual' || runType === 'operator_triggered' ? new Date(requestedDate)
      : options.logicalDate === undefined ? new Date(start) : requestedDate;
    dataInterval = Object.freeze({ start, end });
  }
  return { runType, partitionKey, partitionDate, logicalDate, dataInterval };
}

function copyValidDate(value: Date, name: string): Date {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new TypeError(`${name} must be a valid Date.`);
  }
  return new Date(value);
}

function isDagRunType(value: string): value is DagRunType {
  return value === 'manual' || value === 'scheduled' || value === 'backfill' ||
    value === 'operator_triggered' || value === 'asset_triggered' || value === 'asset_materialization';
}

class TaskConcurrencyPool {
  readonly #limit: number;
  readonly #metadataStore: MetadataStore | null;
  readonly #waiters: PoolWaiter[] = [];
  readonly #poolUsage = new Map<string, number>();
  readonly #dagRunUsage = new Map<string, number>();
  readonly #taskReservations = new Map<string, TaskConcurrencyIdentity>();
  #reservationVersion = 0;
  #active = 0;
  #nextSequence = 0;
  #pumpRunning = false;
  #pumpRequested = false;
  #refreshTimer: NodeJS.Timeout | null = null;

  constructor(limit: number, metadataStore: MetadataStore | null) {
    this.#limit = limit;
    this.#metadataStore = metadataStore;
  }

  acquire(options: TaskPoolAdmissionOptions): Promise<TaskSlotAdmission> {
    if (options.signal?.aborted) {
      return Promise.reject(taskCancellationForSignal(options.signal));
    }
    return new Promise((resolveAdmission, rejectAdmission) => {
      let waiter: PoolWaiter;
      const cleanup = (): void => {
        if (waiter.onAbort !== null) {
          options.signal?.removeEventListener('abort', waiter.onAbort);
        }
      };
      waiter = {
        ...options,
        sequence: this.#nextSequence,
        waiting: false,
        resolve: (release) => {
          cleanup();
          resolveAdmission(release);
        },
        reject: (error) => {
          cleanup();
          rejectAdmission(error);
        },
        onAbort: null,
      };
      this.#waiters.push(waiter);
      this.#nextSequence += 1;
      if (options.signal !== undefined) {
        const onAbort = (): void => {
          const index = this.#waiters.indexOf(waiter);
          if (index === -1) {
            return;
          }
          this.#waiters.splice(index, 1);
          waiter.reject(taskCancellationForSignal(options.signal!));
          this.#schedulePump();
        };
        waiter = { ...waiter, onAbort };
        this.#waiters[this.#waiters.length - 1] = waiter;
        options.signal.addEventListener('abort', onAbort, { once: true });
        if (options.signal.aborted) {
          onAbort();
        }
      }
      this.#schedulePump();
    });
  }

  #schedulePump(): void {
    if (this.#pumpRunning) {
      this.#pumpRequested = true;
      return;
    }
    queueMicrotask(() => {
      void this.#pump();
    });
  }

  async #pump(): Promise<void> {
    if (this.#pumpRunning) {
      this.#pumpRequested = true;
      return;
    }
    this.#pumpRunning = true;
    try {
      this.#waiters.sort((left, right) => right.priorityWeight - left.priorityWeight || left.sequence - right.sequence);
      const poolCache = new Map<string, { readonly slots: number; readonly teamName: string | null } | null>();
      const teamCache = new Map<string, string | null>();
      const activeTaskCache = new Map<string, readonly TaskInstance[]>();
      let cacheVersion = this.#reservationVersion;
      let admitted = true;
      while (this.#active < this.#limit && admitted) {
        admitted = false;
        for (let index = 0; index < this.#waiters.length; index += 1) {
          const waiter = this.#waiters[index];
          if (waiter === undefined) {
            continue;
          }
          if (cacheVersion !== this.#reservationVersion) {
            activeTaskCache.clear();
            cacheVersion = this.#reservationVersion;
          }
          if (waiter.signal?.aborted) {
            this.#waiters.splice(index, 1);
            waiter.reject(taskCancellationForSignal(waiter.signal));
            admitted = true;
            break;
          }
          if (waiter.waiting && this.#metadataStore !== null) {
            try {
              const { dagId, runId, taskId, mapIndex, regionId, regionIndex } = waiter.identity;
              const persisted = await this.#metadataStore.getTaskInstance(
                dagId, runId, taskId, mapIndex, regionId, regionIndex,
              );
              if (this.#waiters[index] !== waiter || cacheVersion !== this.#reservationVersion) {
                admitted = true;
                break;
              }
              if (persisted !== null && isTerminalTaskState(persisted.state)) {
                this.#waiters.splice(index, 1);
                waiter.reject(new TaskInstanceFinalizedError(persisted));
                admitted = true;
                break;
              }
            } catch (error) {
              const currentIndex = this.#waiters.indexOf(waiter);
              if (currentIndex !== -1) {
                this.#waiters.splice(currentIndex, 1);
                waiter.reject(error);
              }
              admitted = true;
              break;
            }
          }
          let pool = poolCache.get(waiter.poolName);
          if (pool === undefined) {
            try {
              if (this.#metadataStore === null) {
                pool = waiter.poolName === 'default_pool' ? { slots: getDefaultPoolTaskSlotCount(), teamName: null } : null;
              } else {
                const record = await this.#metadataStore.getPool(waiter.poolName);
                pool = record === null ? null : { slots: record.slots, teamName: record.teamName ?? null };
              }
            } catch (error) {
              const currentIndex = this.#waiters.indexOf(waiter);
              if (currentIndex !== -1) {
                this.#waiters.splice(currentIndex, 1);
                waiter.reject(error);
              }
              admitted = true;
              break;
            }
            if (this.#waiters[index] !== waiter || cacheVersion !== this.#reservationVersion) {
              admitted = true;
              break;
            }
            poolCache.set(waiter.poolName, pool);
          }
          if (pool === null) {
            this.#waiters.splice(index, 1);
            waiter.reject(new Error('Task pool "' + waiter.poolName + '" does not exist.'));
            admitted = true;
            break;
          }
          if (pool.teamName !== null && this.#metadataStore !== null) {
            try {
              let teamName = teamCache.get(waiter.dagId);
              if (teamName === undefined) {
                teamName = await this.#metadataStore.getDagTeamName(waiter.dagId);
                teamCache.set(waiter.dagId, teamName);
              }
              if (this.#waiters[index] !== waiter || cacheVersion !== this.#reservationVersion) {
                admitted = true;
                break;
              }
              if (teamName !== pool.teamName) {
                this.#waiters.splice(index, 1);
                waiter.reject(new TeamOwnershipConflictError('The task cannot use a pool owned by another team.'));
                admitted = true;
                break;
              }
            } catch (error) {
              const currentIndex = this.#waiters.indexOf(waiter);
              if (currentIndex !== -1) {
                this.#waiters.splice(currentIndex, 1);
                waiter.reject(error);
              }
              admitted = true;
              break;
            }
          }
          const capacity = pool.slots;
          if (waiter.maxActiveTisPerDag !== null || waiter.maxActiveTisPerDagRun !== null) {
            try {
              const cacheKey = JSON.stringify([waiter.dagId, waiter.identity.taskId]);
              let active = activeTaskCache.get(cacheKey);
              if (active === undefined) {
                active = await this.#metadataStore?.listActiveTaskInstancesForTask(
                  waiter.dagId, waiter.identity.taskId,
                ) ?? [];
                if (cacheVersion !== this.#reservationVersion) {
                  admitted = true;
                  break;
                }
                activeTaskCache.set(cacheKey, active);
              }
              if (this.#waiters[index] !== waiter) {
                admitted = true;
                break;
              }
              const usage = taskConcurrencyUsage(waiter.identity, active, this.#taskReservations.values());
              if ((waiter.maxActiveTisPerDag !== null && usage.acrossRuns >= waiter.maxActiveTisPerDag) ||
                  (waiter.maxActiveTisPerDagRun !== null && usage.inRun >= waiter.maxActiveTisPerDagRun)) {
                waiter.waiting = true;
                continue;
              }
            } catch (error) {
              const currentIndex = this.#waiters.indexOf(waiter);
              if (currentIndex !== -1) {
                this.#waiters.splice(currentIndex, 1);
                waiter.reject(error);
              }
              admitted = true;
              break;
            }
          }

          const usedSlots = this.#poolUsage.get(waiter.poolName) ?? 0;
          if (capacity !== -1 && usedSlots + waiter.poolSlots > capacity) {
            waiter.waiting = true;
            continue;
          }
          const dagRunKey = getDagRunConcurrencyKey(waiter.dagId, waiter.runId);
          const activeForDagRun = this.#dagRunUsage.get(dagRunKey) ?? 0;
          if (activeForDagRun >= waiter.maxActiveTasks) {
            waiter.waiting = true;
            continue;
          }

          let token: string | null = null;
          if (this.#metadataStore !== null) {
            try {
              token = await this.#metadataStore.tryClaimTaskSlots(
                { ...waiter.identity, pool: waiter.poolName, poolSlots: waiter.poolSlots },
                {
                  maxActiveTasks: waiter.maxActiveTasks,
                  maxActiveTisPerDag: waiter.maxActiveTisPerDag,
                  maxActiveTisPerDagRun: waiter.maxActiveTisPerDagRun,
                },
                60_000,
                waiter.executionLease,
                waiter.allowPaused,
              );
            } catch (error) {
              const currentIndex = this.#waiters.indexOf(waiter);
              if (currentIndex !== -1) {
                this.#waiters.splice(currentIndex, 1);
                waiter.reject(error);
              }
              admitted = true;
              break;
            }
            if (this.#waiters[index] !== waiter || cacheVersion !== this.#reservationVersion) {
              if (token !== null) await this.#metadataStore.releaseTaskSlotClaim(token);
              admitted = true;
              break;
            }
            if (token === null) {
              waiter.waiting = true;
              continue;
            }
          }
          this.#waiters.splice(index, 1);
          this.#active += 1;
          this.#poolUsage.set(waiter.poolName, usedSlots + waiter.poolSlots);
          this.#dagRunUsage.set(dagRunKey, activeForDagRun + 1);
          const taskKey = taskConcurrencyKey(waiter.identity);
          this.#taskReservations.set(taskKey, waiter.identity);
          let released = false;
          let started = false;
          waiter.resolve({
            token,
            markStarted: () => { started = true; },
            release: async () => {
              if (released) return;
              released = true;
              this.#active -= 1;
              this.#taskReservations.delete(taskKey);
              this.#reservationVersion += 1;
              const remaining = (this.#poolUsage.get(waiter.poolName) ?? 0) - waiter.poolSlots;
              if (remaining > 0) this.#poolUsage.set(waiter.poolName, remaining);
              else this.#poolUsage.delete(waiter.poolName);
              const remainingForDagRun = (this.#dagRunUsage.get(dagRunKey) ?? 0) - 1;
              if (remainingForDagRun > 0) this.#dagRunUsage.set(dagRunKey, remainingForDagRun);
              else this.#dagRunUsage.delete(dagRunKey);
              this.#schedulePump();
              if (!started && token !== null) await this.#metadataStore?.releaseTaskSlotClaim(token);
            },
          });
          admitted = true;
          break;
        }
      }
    } catch (error) {
      for (const waiter of this.#waiters.splice(0)) waiter.reject(error);
    } finally {
      this.#pumpRunning = false;
      if (this.#pumpRequested) {
        this.#pumpRequested = false;
        this.#schedulePump();
      } else if (this.#waiters.length > 0 && this.#refreshTimer === null) {
        this.#refreshTimer = setTimeout(() => {
          this.#refreshTimer = null;
          this.#schedulePump();
        }, 1000);
      } else if (this.#waiters.length === 0 && this.#refreshTimer !== null) {
        clearTimeout(this.#refreshTimer);
        this.#refreshTimer = null;
      }
    }
  }
}

interface TaskPoolAdmissionOptions {
  readonly executionLease?: string | undefined;
  readonly allowPaused: boolean;
  readonly identity: TaskConcurrencyIdentity;
  readonly maxActiveTisPerDag: number | null;
  readonly maxActiveTisPerDagRun: number | null;
  readonly dagId: string;
  readonly runId: string;
  readonly maxActiveTasks: number;
  readonly poolName: string;
  readonly poolSlots: number;
  readonly priorityWeight: number;
  readonly signal?: AbortSignal;
}

interface TaskSlotAdmission {
  readonly token: string | null;
  readonly markStarted: () => void;
  readonly release: () => Promise<void>;
}

interface PoolWaiter extends TaskPoolAdmissionOptions {
  readonly sequence: number;
  waiting: boolean;
  readonly resolve: (admission: TaskSlotAdmission) => void;
  readonly reject: (error: unknown) => void;
  readonly onAbort: (() => void) | null;
}

function getDagRunConcurrencyKey(dagId: string, runId: string): string {
  return dagId + '\u0000' + runId;
}

/** @internal */
export function createLocalTaskClientRuntime(
  metadataStore: MetadataStore | null,
  dagId: string,
  runId: string,
  executionLease: string | undefined,
): TaskClientRuntime {
  const lease = executionLease === undefined ? undefined : { dagId, runId, token: executionLease };
  let team: Promise<string | null> | undefined;
  const getTeam = (): Promise<string | null> => team ??= metadataStore?.getDagTeamName(dagId) ?? Promise.resolve(null);
  return {
    async getVariable(key: string): Promise<string | null> {
      const teamName = await getTeam();
      const environmentValue = getVariableFromEnvironment(key, process.env, teamName);
      if (environmentValue !== undefined) {
        return environmentValue;
      }
      return await metadataStore?.getTaskVariable(key, teamName) ?? null;
    },
    async setVariable(key: string, value: string, description?: string | null): Promise<void> {
      if (metadataStore === null) {
        throw new Error('Setting an Airflow variable requires a metadata store.');
      }
      await metadataStore.setTaskVariable(dagId, runId, executionLease, key, value, description);
    },
    async deleteVariable(key: string): Promise<void> {
      if (metadataStore === null) {
        throw new Error('Deleting an Airflow variable requires a metadata store.');
      }
      await metadataStore.deleteTaskVariable(dagId, runId, executionLease, key);
    },
    async getConnection(connId: string) {
      const teamName = await getTeam();
      const environmentConnection = getConnectionFromEnvironment(connId, process.env, teamName);
      if (environmentConnection !== null) {
        return environmentConnection;
      }
      return await metadataStore?.getTaskConnection(connId, teamName) ?? null;
    },
    async getExternalTaskStates(query) {
      if (metadataStore === null) {
        throw new Error('Reading external task states requires a metadata store.');
      }
      return await metadataStore.getExternalTaskStates(query);
    },
    async triggerDagRun(request) {
      if (metadataStore === null) throw new Error('Triggering a DAG requires a metadata store.');
      if (executionLease === undefined) throw new Error('Triggering a DAG requires an active execution lease.');
      return await triggerDagRun(metadataStore, request, { dagId, runId, executionLease });
    },
    async getDagRunState(identity) {
      if (metadataStore === null) throw new Error('Reading a DAG run requires a metadata store.');
      return (await metadataStore.getDagRun(identity.dagId, identity.runId))?.state ?? null;
    },
    async getXCom(request: TaskClientGetXComRequest): Promise<unknown | null> {
      if (metadataStore === null) {
        return null;
      }
      return await metadataStore.getTaskClientXCom(request, dagId);
    },
    async setXCom(request: TaskClientSetXComRequest): Promise<void> {
      if (metadataStore === null) {
        throw new Error('Writing XCom values for another task instance requires a metadata store.');
      }
      const written = await metadataStore.saveTaskClientXCom(request, new Date(), lease, dagId);
      if (!written) {
        throw new Error(`Task instance "${request.dagId}.${request.taskId}" was not found in run "${request.runId}".`);
      }
    },
    async getTaskStateStoreValue(scope, key: string): Promise<TaskClientStateStoreRead> {
      if (metadataStore === null) {
        throw new Error('Reading task state requires a metadata store.');
      }
      const entry = await metadataStore.getTaskStateStoreEntry(
        scope.dagId,
        scope.runId,
        scope.taskId,
        scope.mapIndex,
        key,
        scope.regionId ?? null,
        scope.regionIndex ?? null,
      );
      return { exists: entry !== null, value: entry?.value ?? null };
    },
    async hasTaskStateStoreValue(scope, key: string): Promise<boolean> {
      if (metadataStore === null) {
        throw new Error('Reading task state requires a metadata store.');
      }
      return await metadataStore.hasTaskStateStoreEntry(
        scope.dagId,
        scope.runId,
        scope.taskId,
        scope.mapIndex,
        key,
        scope.regionId ?? null,
        scope.regionIndex ?? null,
      );
    },
    async setTaskStateStoreValue(scope, key: string, value: unknown, expiresAt: string | null | 'default'): Promise<void> {
      if (metadataStore === null) {
        throw new Error('Writing task state requires a metadata store.');
      }
      const written = await metadataStore.setTaskStateStoreEntry(
        scope.dagId,
        scope.runId,
        scope.taskId,
        scope.mapIndex,
        key,
        value,
        expiresAt,
        undefined,
        scope.regionId ?? null,
        scope.regionIndex ?? null,
        lease,
      );
      if (!written) {
        throw new Error(`Task instance "${scope.dagId}.${scope.taskId}" was not found in run "${scope.runId}".`);
      }
    },
    async deleteTaskStateStoreValue(scope, key: string): Promise<void> {
      if (metadataStore === null) {
        throw new Error('Deleting task state requires a metadata store.');
      }
      await metadataStore.deleteTaskStateStoreEntry(
        scope.dagId,
        scope.runId,
        scope.taskId,
        scope.mapIndex,
        key,
        scope.regionId ?? null,
        scope.regionIndex ?? null,
        lease,
      );
    },
    async clearTaskStateStore(scope): Promise<void> {
      if (metadataStore === null) {
        throw new Error('Clearing task state requires a metadata store.');
      }
      await metadataStore.clearTaskStateStore(
        scope.dagId,
        scope.runId,
        scope.taskId,
        scope.mapIndex,
        scope.regionId ?? null,
        scope.regionIndex ?? null,
        lease,
      );
    },
    async getAssetStateStoreValue(_scope, identifier, key: string): Promise<TaskClientStateStoreRead> {
      if (metadataStore === null) {
        throw new Error('Reading asset state requires a metadata store.');
      }
      const asset = identifier.kind === 'name'
        ? await metadataStore.getAssetRecordByName(identifier.value)
        : await metadataStore.getAssetRecordByUri(identifier.value);
      if (asset === null) {
        throw new Error(`Asset with ${identifier.kind} "${identifier.value}" was not found.`);
      }
      const entry = await metadataStore.getAssetStateStoreEntry(asset.assetId, key);
      return { exists: entry !== null, value: entry?.value ?? null };
    },
    async hasAssetStateStoreValue(_scope, identifier, key: string): Promise<boolean> {
      if (metadataStore === null) {
        throw new Error('Reading asset state requires a metadata store.');
      }
      const asset = identifier.kind === 'name'
        ? await metadataStore.getAssetRecordByName(identifier.value)
        : await metadataStore.getAssetRecordByUri(identifier.value);
      if (asset === null) {
        throw new Error(`Asset with ${identifier.kind} "${identifier.value}" was not found.`);
      }
      return await metadataStore.hasAssetStateStoreEntry(asset.assetId, key);
    },
    async setAssetStateStoreValue(scope, identifier, key: string, value: unknown): Promise<void> {
      if (metadataStore === null) {
        throw new Error('Writing asset state requires a metadata store.');
      }
      const asset = identifier.kind === 'name'
        ? await metadataStore.getAssetRecordByName(identifier.value)
        : await metadataStore.getAssetRecordByUri(identifier.value);
      if (asset === null) {
        throw new Error(`Asset with ${identifier.kind} "${identifier.value}" was not found.`);
      }
      const written = await metadataStore.setTaskAssetStateStoreEntry(scope, asset.uri, key, value);
      if (!written) {
        throw new Error(`The current task instance was not found for asset ${identifier.kind} "${identifier.value}".`);
      }
    },
    async deleteAssetStateStoreValue(scope, identifier, key: string): Promise<void> {
      if (metadataStore === null) {
        throw new Error('Deleting asset state requires a metadata store.');
      }
      const asset = identifier.kind === 'name'
        ? await metadataStore.getAssetRecordByName(identifier.value)
        : await metadataStore.getAssetRecordByUri(identifier.value);
      if (asset === null || !(await metadataStore.deleteTaskAssetStateStoreEntry(scope, asset.uri, key))) {
        throw new Error(`Asset with ${identifier.kind} "${identifier.value}" was not found.`);
      }
    },
    async clearAssetStateStore(scope, identifier): Promise<void> {
      if (metadataStore === null) {
        throw new Error('Clearing asset state requires a metadata store.');
      }
      const asset = identifier.kind === 'name'
        ? await metadataStore.getAssetRecordByName(identifier.value)
        : await metadataStore.getAssetRecordByUri(identifier.value);
      if (asset === null || !(await metadataStore.clearTaskAssetStateStore(scope, asset.uri))) {
        throw new Error(`Asset with ${identifier.kind} "${identifier.value}" was not found.`);
      }
    },
  };
}

interface TaskInstanceLogWriter {
  readonly writeTaskLog: TaskContextOptions['writeTaskLog'] | undefined;
  readonly flush: () => Promise<void>;
}

function createTaskInstanceLogWriter(
  metadataStore: MetadataStore | null,
  instance: TaskInstance,
  tryNumber: number,
): TaskInstanceLogWriter {
  if (metadataStore === null) {
    return { writeTaskLog: undefined, flush: async () => undefined };
  }
  let writes = Promise.resolve();
  let writeFailed = false;
  let writeError: unknown;
  let closed = false;
  const writeTaskLog: NonNullable<TaskContextOptions['writeTaskLog']> = (stream, content) => {
    if (closed || content.length === 0) {
      return;
    }
    writes = writes
      .then(() => metadataStore.appendTaskInstanceLog(
        instance.dagId,
        instance.runId,
        instance.taskId,
        instance.mapIndex,
        tryNumber,
        stream,
        content,
        new Date(),
        instance.regionId,
        instance.regionIndex,
      ))
      .catch((error: unknown) => {
        if (!writeFailed) {
          writeFailed = true;
          writeError = error;
        }
      });
  };
  return {
    writeTaskLog,
    async flush(): Promise<void> {
      closed = true;
      await writes;
      if (writeFailed) {
        throw writeError;
      }
    },
  };
}

async function runWithTaskLogFlush<T>(writer: TaskInstanceLogWriter, run: () => Promise<T>): Promise<T> {
  try {
    return await run();
  } finally {
    await writer.flush();
  }
}

function getDagCallbackCandidates(
  instances: ReadonlyMap<string, readonly MutableTaskInstance[]>,
  state: 'success' | 'failed',
): MutableTaskInstance[] {
  const allInstances = [...instances.values()].flat();
  const matching = allInstances.filter((instance) => instance.state === state);
  const candidates = matching.length > 0 || state === 'success'
    ? matching
    : allInstances.filter((instance) => instance.startDate !== null);
  return candidates.sort((left, right) =>
    (right.endDate?.getTime() ?? right.startDate?.getTime() ?? 0) -
    (left.endDate?.getTime() ?? left.startDate?.getTime() ?? 0),
  );
}

async function invokeTaskCallbacks(
  callbacks: readonly TaskCallback[],
  contextOptions: TaskContextOptions,
  callbackName: string,
  dispatch?: TaskCallbackDispatch,
): Promise<readonly { readonly key: string; readonly value: unknown }[]> {
  if (callbacks.length === 0) {
    return [];
  }
  const previousXComs = new Map(listTaskXComs(
    contextOptions.xcomValues,
    contextOptions.taskId,
    contextOptions.mapIndex,
    contextOptions.taskInstance.regionId ?? null,
    contextOptions.taskInstance.regionIndex ?? null,
  ).map(({ key, value }) => [key, value]));
  const context = createTaskContext(contextOptions);
  if (dispatch?.kind === 'task' && dispatch.runner.runTaskCallbacks !== undefined) {
    try {
      await dispatch.runner.runTaskCallbacks(
        dispatch.task,
        dispatch.callbackType,
        contextOptions,
        contextOptions.signal,
        dispatch.executorName,
      );
    } catch (error) {
      reportCallbackError(callbackName, contextOptions, error);
    }
  } else if (dispatch?.kind === 'dag' && dispatch.runner.runDagCallbacks !== undefined) {
    try {
      await dispatch.runner.runDagCallbacks(
        dispatch.dag,
        dispatch.task,
        dispatch.callbackType,
        contextOptions,
        contextOptions.signal,
        dispatch.executorName,
      );
    } catch (error) {
      reportCallbackError(callbackName, contextOptions, error);
    }
  } else {
    await runWithTaskContext(context, async () => {
      for (const callback of callbacks) {
        try {
          await callback(context);
        } catch (error) {
          reportCallbackError(callbackName, contextOptions, error);
        }
      }
    });
  }
  return listTaskXComs(
    contextOptions.xcomValues,
    contextOptions.taskId,
    contextOptions.mapIndex,
    contextOptions.taskInstance.regionId ?? null,
    contextOptions.taskInstance.regionIndex ?? null,
  ).filter(({ key, value }) => !previousXComs.has(key) || !isDeepStrictEqual(previousXComs.get(key), value));
}

function reportCallbackError(
  callbackName: string,
  contextOptions: TaskContextOptions,
  error: unknown,
): void {
  const details = error instanceof Error ? error.stack ?? error.message : String(error);
  const message = `${callbackName} failed for ${contextOptions.dagId}.${contextOptions.taskId}: ${details}\n`;
  try {
    contextOptions.writeTaskLog?.('stderr', message);
  } catch {
    // Callback logging does not change the task result.
  }
  console.error(message);
}

type TaskCallbackDispatch =
  | {
      readonly kind: 'task';
      readonly runner: TaskRunner;
      readonly task: Task<unknown>;
      readonly executorName: string;
      readonly callbackType: TaskCallbackType;
    }
  | {
      readonly kind: 'dag';
      readonly runner: TaskRunner;
      readonly dag: DAG;
      readonly task: Task<unknown>;
      readonly executorName: string;
      readonly callbackType: DagCallbackType;
    };

async function persistCallbackXComs(
  metadataStore: MetadataStore | null,
  contextOptions: TaskContextOptions,
  changedXComs: readonly { readonly key: string; readonly value: unknown }[],
  isDagResult: boolean,
  executionLease?: string,
): Promise<void> {
  if (metadataStore === null || changedXComs.length === 0) {
    return;
  }
  const createdAt = new Date();
  await metadataStore.saveXComs(changedXComs.map(({ key, value }) => ({
    dagId: contextOptions.dagId,
    runId: contextOptions.runId,
    taskId: contextOptions.taskId,
    mapIndex: contextOptions.mapIndex,
    regionId: contextOptions.taskInstance.regionId ?? null,
    regionIndex: contextOptions.taskInstance.regionIndex ?? null,
    key,
    tryNumber: contextOptions.tryNumber,
    value,
    isDagResult: isDagResult && key === 'return_value',
    createdAt,
  })), executionLease);
}

function createTaskCallbackContextOptions(
  dag: DAG,
  instance: MutableTaskInstance,
  options: Pick<
    TaskExecutionOptions,
    | 'logicalDate'
    | 'partitionKey'
    | 'partitionDate'
    | 'dataInterval'
    | 'previousSuccessfulDagRun'
    | 'getDagRun'
    | 'dagParams'
    | 'dagRunConf'
    | 'dagRunConfOverridesParams'
    | 'xcomValues'
    | 'mappedTaskLengths'
    | 'triggeringAssetEvents'
    | 'taskClientRuntime'
  >,
): TaskContextOptions | null {
  const task = dag.getTask(instance.taskId);
  if (task === undefined) {
    return null;
  }
  return {
    dagId: instance.dagId,
    runId: instance.runId,
    taskId: instance.taskId,
    tryNumber: instance.tryNumber,
    mapIndex: instance.mapIndex,
    ...(task.groupMapping === null ? {} : { mappedGroupTaskIds: task.groupMapping.taskIds }),
    logicalDate: options.logicalDate,
    partitionKey: options.partitionKey,
    partitionDate: options.partitionDate,
    dataIntervalStart: options.dataInterval?.start ?? null,
    dataIntervalEnd: options.dataInterval?.end ?? null,
    previousSuccessfulDagRun: options.previousSuccessfulDagRun,
    dagRun: options.getDagRun(),
    taskInstance: toTaskInstance(instance),
    params: resolveParamValues(
      mergeParamDefinitions(options.dagParams, task.paramDefinitions),
      options.dagRunConfOverridesParams ? options.dagRunConf : {},
    ),
    dagRunConf: options.dagRunConf,
    xcomValues: options.xcomValues,
    mappedTaskLengths: options.mappedTaskLengths,
    taskClientRuntime: options.taskClientRuntime,
    triggeringAssetEvents: options.triggeringAssetEvents,
    triggerEvent: undefined,
    outlets: task.outlets,
  };
}

export { formatAirflowTimestamp } from '../airflow-date.js';

function persistedMappedTaskLengths(dag: DAG, instances: readonly TaskInstance[]): Map<string, number> {
  const lengths = new Map<string, number>();
  for (const instance of instances) {
    const task = dag.getTask(instance.taskId);
    if (task === undefined || (task.groupMapping?.task ?? task).mappingInputs.length === 0) continue;
    const key = mappedTaskLengthKey(instance.taskId, instance.regionId ?? null, instance.regionIndex ?? null);
    const length = instance.state === 'removed' ? 0 : instance.mapIndex + 1;
    lengths.set(key, Math.max(lengths.get(key) ?? 0, length));
  }
  return lengths;
}

/** @internal */
export function prepareTaskRenderingInputs(
  dag: DAG, instance: TaskInstance, instances: readonly TaskInstance[],
  trajectories: readonly TaskLoopTrajectoryRecord[], xcoms: readonly XComRecord[],
): {
  readonly arguments_: Readonly<Record<string, unknown>>;
  readonly xcomValues: Map<string, unknown>;
  readonly mappedTaskLengths: ReadonlyMap<string, number>;
  readonly mappedGroupTaskIds?: readonly string[];
  readonly loop?: TaskLoopContext;
} {
  const task = dag.getTask(instance.taskId);
  if (task === undefined) throw new Error('Task "' + instance.taskId + '" was not found in the DAG version.');
  const mapped = (task.groupMapping?.task ?? task).mappingInputs.length > 0;
  if (mapped && instance.mapIndex < 0) throw new Error('Select a mapped task instance with --map-index.');
  if (!mapped && instance.mapIndex >= 0) throw new Error('The selected task is not mapped. Use map index -1.');
  const xcomValues = new Map<string, unknown>();
  for (const xcom of xcoms) {
    xcomValues.set(xcomKey(xcom.taskId, xcom.mapIndex, xcom.key, xcom.regionId ?? null, xcom.regionIndex ?? null), xcom.value);
  }
  const mappedTaskLengths = persistedMappedTaskLengths(dag, instances);
  const groups = dag.taskGroups.filter((group) => group.loopDefinition !== null);
  const loops = createRuntimeLoops(dag.dagId, instance.runId, groups, instances, trajectories);
  const regionId = instance.regionId ?? null;
  const regionIndex = instance.regionIndex ?? null;
  const arguments_ = resolveMappedArguments(task, xcomValues, mappedTaskLengths, regionId, regionIndex, groups)
    .at(mapped ? instance.mapIndex : 0);
  if (arguments_ === undefined) throw new Error('The selected mapped task index is unavailable.');
  const region = taskRegionsFor(task, groups, loops).find((candidate) =>
    candidate.regionId === regionId && candidate.regionIndex === regionIndex);
  if (region === undefined) throw new Error('The selected task loop region is unavailable.');
  return {
    arguments_, xcomValues, mappedTaskLengths,
    ...(task.groupMapping === null ? {} : { mappedGroupTaskIds: task.groupMapping.taskIds }),
    ...(region.loop === undefined ? {} : { loop: createTaskLoopContext(task.taskId, region.loop, region, xcomValues, mappedTaskLengths) }),
  };
}
