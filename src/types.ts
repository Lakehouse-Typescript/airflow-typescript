import type { AssetEvent, OutletEventWriter } from './assets.js';
import type { JsonValue, TriggerOptions, TriggerSpecification } from './triggers.js';
import type { TaskLoopContext } from './loops.js';

export type DagRunState = 'queued' | 'running' | 'success' | 'failed';
export type DagRunType = 'manual' | 'operator_triggered' | 'scheduled' | 'backfill' | 'asset_triggered' | 'asset_materialization';
export type DagRunTriggeredBy = 'cli' | 'operator' | 'rest_api' | 'ui' | 'test' | 'timetable' | 'asset' | 'backfill';

export type TaskState =
  | 'none'
  | 'scheduled'
  | 'queued'
  | 'running'
  | 'success'
  | 'restarting'
  | 'failed'
  | 'up_for_retry'
  | 'up_for_reschedule'
  | 'upstream_failed'
  | 'skipped'
  | 'deferred'
  | 'awaiting_input'
  | 'removed';

export type TriggerRule =
  | 'all_success'
  | 'all_failed'
  | 'all_done'
  | 'all_done_setup_success'
  | 'all_done_min_one_success'
  | 'all_skipped'
  | 'one_failed'
  | 'one_success'
  | 'one_done'
  | 'none_failed'
  | 'none_failed_min_one_success'
  | 'none_skipped'
  | 'always';

export type WeightRule = 'downstream' | 'upstream' | 'absolute';

export interface TaskFailure {
  readonly name: string;
  readonly message: string;
  readonly stack: string | null;
}

export interface TaskInstanceTrigger {
  readonly id: number;
  readonly classpath: string;
  readonly createdAt: Date;
  readonly triggererInstanceId: string | null;
}

export interface TaskInstance {
  readonly dagId: string;
  readonly taskId: string;
  readonly runId: string;
  readonly dagVersionId?: string | null;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly state: TaskState;
  readonly tryNumber: number;
  readonly maxTries: number;
  readonly nextRunAt?: Date | null;
  readonly rescheduleCount?: number;
  readonly rescheduleStartedAt?: Date | null;
  readonly retryReason?: string | null;
  readonly executor?: string;
  readonly queue: string;
  readonly pool: string;
  readonly poolSlots: number;
  readonly startDate: Date | null;
  readonly endDate: Date | null;
  readonly hostname?: string | null;
  readonly unixname?: string | null;
  readonly pid?: number | null;
  readonly queuedWhen?: Date | null;
  readonly scheduledWhen?: Date | null;
  readonly trigger?: TaskInstanceTrigger | null;
  readonly updatedAt?: Date | null;
  readonly durationMs: number | null;
  readonly result: unknown;
  readonly error: TaskFailure | null;
  readonly renderedMapIndex?: string | null;
  readonly renderedFields?: Readonly<Record<string, unknown>> | null;
  readonly note?: string | null;
}

export interface DagRun {
  readonly dagId: string;
  readonly runId: string;
  readonly createdDagVersionId?: string | null;
  readonly executionDagVersionId?: string | null;
  readonly runType: DagRunType;
  readonly triggeredBy?: DagRunTriggeredBy | null;
  readonly triggeringUserName?: string | null;
  readonly state: DagRunState;
  readonly queuedAt: Date;
  readonly logicalDate: Date | null;
  readonly partitionKey: string | null;
  readonly partitionDate: Date | null;
  readonly dataIntervalStart: Date | null;
  readonly dataIntervalEnd: Date | null;
  readonly runAfter: Date;
  readonly startDate: Date | null;
  readonly endDate: Date | null;
  readonly bundleName?: string | null;
  readonly bundleVersion?: string | null;
  readonly bundleVersioningDisabled?: boolean;
}

export type DagRunEvent =
  | {
      readonly type: 'dag_run_state';
      readonly dagId: string;
      readonly runId: string;
      readonly state: DagRunState;
      readonly timestamp: Date;
    }
  | {
      readonly type: 'task_instance_state';
      readonly dagId: string;
      readonly runId: string;
      readonly taskId: string;
      readonly state: TaskState;
      readonly tryNumber: number;
      readonly timestamp: Date;
      readonly error: TaskFailure | null;
    };

export interface DagRunResult {
  readonly dagRun: DagRun;
  readonly taskInstances: readonly TaskInstance[];
  readonly events: readonly DagRunEvent[];
}

export interface XCom {
  pull<T = unknown>(taskId: string, key?: string): T | undefined;
  push<T>(key: string, value: T): void;
  pullAsync<T = unknown>(taskId: string, key?: string): Promise<T | undefined>;
  pushAsync<T>(key: string, value: T): Promise<void>;
}

export interface GetXComOpts {
  readonly key: string;
  readonly dagId?: string;
  readonly runId?: string;
  readonly taskId?: string;
  readonly mapIndex?: number | null;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly includePriorDates?: boolean;
}

export interface SetXComOpts {
  readonly key: string;
  readonly value: JsonValue;
  readonly dagId?: string;
  readonly runId?: string;
  readonly taskId?: string;
  readonly mapIndex?: number | null;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
}

export interface ConnectionResult {
  readonly id: string;
  readonly type: string;
  readonly description?: string | null;
  readonly host: string | null;
  readonly schema: string | null;
  readonly login: string | null;
  readonly password: string | null;
  readonly port: number | null;
  readonly extra: Readonly<Record<string, unknown>> | null;
}

export interface TaskClient {
  getVariable(key: string): Promise<string | null>;
  getVariableOrThrow(key: string): Promise<string>;
  setVariable(key: string, value: string, description?: string | null): Promise<void>;
  deleteVariable(key: string): Promise<void>;
  getConnection(connId: string): Promise<ConnectionResult | null>;
  getConnectionOrThrow(connId: string): Promise<ConnectionResult>;
  getExternalTaskStates(query: import('./external-task-states.js').ExternalTaskStateQuery):
    Promise<import('./external-task-states.js').ExternalTaskStateSnapshot>;
  triggerDagRun(request: import('./trigger-dag-run-types.js').TriggerDagRunRequest):
    Promise<import('./trigger-dag-run-types.js').TriggerDagRunResult>;
  getDagRunState(identity: import('./trigger-dag-run-types.js').DagRunIdentity): Promise<DagRunState | null>;
  getXCom<T = unknown>(options: GetXComOpts): Promise<T | null>;
  setXCom(options: SetXComOpts): Promise<void>;
  readonly assetStateStore: AssetStateStore;
  readonly taskStateStore: TaskStateStore;
}

export type AssetStateStoreTarget =
  | string
  | Readonly<{ uri: string; name?: string | null }>
  | Readonly<{ name: string; uri?: string }>;

export interface AssetStateStoreAccessor {
  get<T = unknown>(key: string, defaultValue?: T): Promise<T | null>;
  has(key: string): Promise<boolean>;
  set(key: string, value: JsonValue): Promise<void>;
  delete(key: string): Promise<void>;
  clear(): Promise<void>;
}

export interface AssetStateStore {
  get<T = unknown>(asset: AssetStateStoreTarget, key: string, defaultValue?: T): Promise<T | null>;
  has(asset: AssetStateStoreTarget, key: string): Promise<boolean>;
  set(asset: AssetStateStoreTarget, key: string, value: JsonValue): Promise<void>;
  delete(asset: AssetStateStoreTarget, key: string): Promise<void>;
  clear(asset: AssetStateStoreTarget): Promise<void>;
}

export const NEVER_EXPIRE: unique symbol = Symbol('airflow-typescript/task-state-store-never-expire');

export interface TaskStateStoreSetOptions {
  readonly retention?: number | typeof NEVER_EXPIRE;
}

export interface TaskStateStore {
  get<T = unknown>(key: string): Promise<T | null>;
  has(key: string): Promise<boolean>;
  set(key: string, value: JsonValue, options?: TaskStateStoreSetOptions): Promise<void>;
  delete(key: string): Promise<void>;
  clear(): Promise<void>;
}

export interface TaskContext {
  readonly signal?: AbortSignal;
  readonly reason?: string;
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly tryNumber: number;
  readonly mapIndex: number;
  readonly expandedTiCount: number | null;
  readonly loop?: TaskLoopContext;
  readonly logicalDate: Date | null;
  readonly partitionKey: string | null;
  readonly partitionDate: Date | null;
  readonly dataIntervalStart: Date | null;
  readonly dataIntervalEnd: Date | null;
  readonly prevDataIntervalStartSuccess: Date | null;
  readonly prevDataIntervalEndSuccess: Date | null;
  readonly prevStartDateSuccess: Date | null;
  readonly prevEndDateSuccess: Date | null;
  readonly dagRun: DagRun;
  readonly taskInstance: TaskInstance;
  readonly templateVariables: Record<string, unknown>;
  readonly params: Readonly<Record<string, unknown>>;
  readonly dagRunConf: Readonly<Record<string, unknown>>;
  readonly xcom: XCom;
  readonly client: TaskClient;
  requestInput(request: import('./hitl.js').HITLRequest): Promise<import('./hitl.js').HITLResponse>;
  readonly triggerEvent: JsonValue | undefined;
  readonly inletEvents: Readonly<Record<string, readonly AssetEvent[]>>;
  readonly triggeringAssetEvents: Readonly<Record<string, readonly AssetEvent[]>>;
  readonly outletEvents: OutletEventWriter;
  defer(trigger: TriggerSpecification, options?: TriggerOptions): never;
}

