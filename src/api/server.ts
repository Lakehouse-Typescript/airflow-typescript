import { getTaskInstanceDependencies } from '../task-dependencies.js';
import { clearDagRun } from '../dag-run-clear-service.js';
import { componentJobId, serializeComponentJobs } from '../component-jobs.js';
import { findReservedXComValueKeys } from '../serialization-keys.js';
import { createAssetMaterializationDagRun, createManualDagRun, ManualDagRunError } from '../manual-dag-run-service.js';
import { AssetMaterializationError, resolveAssetMaterializer } from '../asset-materialization-service.js';
import { triggerDagRun } from '../trigger-dag-run-service.js';
import { DagRunLeaseLostError } from '../dag-run-lease.js';
import {
  normalizeDagRunIdentity, normalizeTriggerDagRunRequest, TriggerDagPausedError, TriggerDagRunError,
} from '../trigger-dag-run-types.js';
import { createTaskInstanceId } from '../task-instance-id.js';
import { createHash, createHmac, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { isIP } from 'node:net';
import { performance } from 'node:perf_hooks';
import { Readable } from 'node:stream';
import { setTimeout as sleep } from 'node:timers/promises';
import { decode as decodeMessagePack, encode as encodeMessagePack } from '@msgpack/msgpack';
import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from 'fastify';
import type { AuthRedirectProvider } from '../auth-redirect.js';
import type {
  AuthManager, AuthManagerRequestContext, AuthManagerTeamAction, AuthManagerTeamResource, AuthManagerUser,
} from '../auth-manager.js';
import { serializeCliLoginMethods } from '../auth-manager.js';
import { collectAirflowPlugins } from '../airflow-plugin.js';
import type { AirflowPluginDefinition, AirflowPluginImportError } from '../airflow-plugin.js';
import { Asset } from '../assets.js';
import { DAG_WARNING_TYPES } from '../dag-warnings.js';
import { MAX_PARTITION_KEY_LENGTH } from '../partition-key.js';
import type { AssetScheduleDefinition } from '../assets.js';
import type { DAGDefinition, TaskDefinition } from '../dag.js';
import { isDefaultTaskPool } from '../team-ownership.js';
import { DagRunTypeNotAllowedError, getDagRunDefinitionVersionId, isDagRunTypeAllowed } from '../dag-run-types.js';
import { decodeExecutionPayload } from '../executor/execution-api.js';
import { readDagBundleArchiveFiles } from '../dag-directory.js';
import { buildDagVersionDiff } from '../dag-version-diff.js';
import { getScheduleBounds, nextTimetableRunInfo } from '../schedule-preview.js';
import { deserializeTimetable, inferTimetableDefinition } from '../timetable/serialization.js';
import type { DagRunInfo } from '../timetable/types.js';
import { getConnectionFromEnvironment, getVariableFromEnvironment } from '../task-client.js';
import { normalizeExternalTaskStateQuery } from '../external-task-states.js';
import type { ExternalTaskStateQuery } from '../external-task-states.js';
import { ExternalClearDepthExceeded, planDependentTaskClears } from '../external-clear-planner.js';
import { clearTaskInstanceKey, createTaskInstanceClearTarget, selectTaskInstancesForClear } from '../task-clear-selection.js';
import { getAirflowConfigBoolean, getAirflowRuntimeConfig, getHideSensitiveVarConnFields, getRegexpQueryTimeoutMs, isAirflowConfigExposed } from '../config.js';
import { redactAssetExtra } from '../asset-redaction.js';
import { redactVariableValue, restoreMaskedVariableValue } from '../variable-redaction.js';
import type { AirflowRuntimeConfigSection } from '../config.js';
import { getParamDefaults, mergeParamDefinitions, ParamValidationError, resolveParamValues } from '../params.js';
import {
  collectAirflowProviderMetadata,
  collectProviderConnectionTestProviders,
  collectProviderDefaultConnections,
} from '../connection-provider.js';
import type { ConnectionProvider } from '../connection-provider.js';
import type { JsonValue } from '../triggers.js';
import {
  listTriggerInspections, readTriggerLogs, type TriggerInspectionOptions, type TriggerStatus,
} from '../storage/trigger-inspection.js';
import type { HITLUser } from '../hitl.js';
import type { ExternalLogUrlProvider } from '../external-log.js';
import type { ConnectionResult, DagRunState, DagRunType, TaskInstance, TaskState } from '../types.js';
import {
  BackfillAlreadyActiveError,
  BackfillAlreadyCompletedError,
  BackfillNoRunsError,
  BackfillRunIdConflictError,
  planBackfillRuns,
  logicalDateRestriction,
} from '../backfill.js';
import type { BackfillOptions, BackfillRecord, BackfillReprocessBehavior } from '../backfill.js';
import type {
  BackfillDagRunRecord,
  DagDefinitionRecord,
  DagSchedulingState,
  DagSchedulingStateFilterOptions,
  DagRunRecord,
  DagRunResultXComValue,
  MetadataStore,
  PoolRecord,
  AssetEventDagRunReference,
  AssetEventRecord,
  AssetAliasRecord,
  AssetRecord,
  AssetResponseMetadata,
  ComponentHeartbeatRecord,
  ConnectionInput,
  ConnectionRecord,
  DagRunBatchListOptions,
  EventLogInput,
  EventLogListOptions,
  EventLogRecord,
  HITLDetailRecord,
  TaskInstanceBatchListOptions,
  DagBundleFileRecord,
  DagBundleRecord,
  DagImportErrorListOptions,
  DagImportErrorRecord,
  DagWarningRecord,
  DagVersionListOptions,
  DagVersionRecord,
  AssetQueuedEventRecord,
  AssetStateStoreEntry,
  TaskWorkloadInput,
  TaskWorkloadPayloadUploadReference,
  TaskInstanceLogRecord,
  TaskInstanceClearTarget,
  TaskInstanceManualState,
  TeamResourceExpectation,
  TaskStateStoreEntry,
  VariableRecord,
  XComEntryRecord,
} from '../storage/metadata-store.js';
import { HITLDetailConflictError, TaskWorkloadConflictError, TeamOwnershipConflictError, TeamResourceAccessError, TeamXComAccessError } from '../storage/metadata-store.js';
import type { XComRecord } from '../storage/schema.js';
import { noopMetricRecorder } from '../metrics.js';
import type { MetricRecorder } from '../metrics.js';
import { createConnectionTestProviderMap, testConnection } from '../connection-testing.js';
import type { ConnectionTestProvider } from '../connection-testing.js';
import { createTaskExtraLinkProviderMap } from '../task-extra-links.js';
import type { TaskExtraLinkProvider } from '../task-extra-links.js';

export interface AirflowApiServerOptions {
  readonly metadataStore: MetadataStore;
  readonly host?: string;
  readonly port?: number;
  readonly apiToken?: string;
  readonly executionApiToken?: string;
  readonly executionApiSigningKey?: string;
  readonly taskWorkloadLeaseDurationMs?: number;
  readonly componentHealthThresholdMs?: number;
  readonly regexpQueryTimeoutMs?: number;
  readonly connectionProviders?: readonly ConnectionProvider[];
  readonly connectionTestProviders?: readonly ConnectionTestProvider[];
  readonly taskExtraLinkProviders?: readonly TaskExtraLinkProvider[];
  readonly externalLogUrlProvider?: ExternalLogUrlProvider;
  readonly authRedirectProvider?: AuthRedirectProvider;
  readonly authManager?: AuthManager;
  readonly airflowPlugins?: readonly AirflowPluginDefinition[];
  readonly pluginImportErrors?: readonly AirflowPluginImportError[];
  readonly metrics?: MetricRecorder;
  readonly logger?: boolean;
}

interface PageQuery {
  readonly limit?: number;
  readonly offset?: number;
}

interface AssetListQuery extends PageQuery {
  readonly name_pattern?: string;
  readonly name_prefix_pattern?: string;
  readonly uri?: string | readonly string[];
  readonly uri_pattern?: string;
  readonly uri_prefix_pattern?: string;
  readonly dag_ids?: string | readonly string[];
  readonly only_active?: boolean;
  readonly order_by?: string | readonly string[];
}

interface AssetAliasListQuery extends PageQuery {
  readonly name_pattern?: string;
  readonly name_prefix_pattern?: string;
  readonly order_by?: string | readonly string[];
}

interface PoolListQuery extends PageQuery {
  readonly pool_name_pattern?: string;
  readonly pool_name_prefix_pattern?: string;
  readonly order_by?: string | readonly string[];
}

interface TriggerListQuery extends PageQuery {
  readonly order_by?: string | readonly string[];
  readonly kind?: string | readonly string[];
  readonly status?: string | readonly string[];
  readonly triggerer_hostname?: string;
  readonly dag_id?: string;
  readonly asset_id?: number;
  readonly scheduled_dag_id?: string;
  readonly teams?: string | readonly string[];
}

type TriggerInspection = Awaited<ReturnType<typeof listTriggerInspections>>['items'][number];

interface JobListQuery extends PageQuery {
  readonly start_date_gte?: string | null;
  readonly start_date_gt?: string | null;
  readonly start_date_lte?: string | null;
  readonly start_date_lt?: string | null;
  readonly end_date_gte?: string | null;
  readonly end_date_gt?: string | null;
  readonly end_date_lte?: string | null;
  readonly end_date_lt?: string | null;
  readonly order_by?: string | readonly string[];
  readonly job_state?: string | null;
  readonly dag_id?: string | null;
  readonly job_type?: string | null;
  readonly hostname?: string | null;
  readonly executor_class?: string | null;
  readonly teams?: string | readonly string[];
  readonly is_alive?: boolean | null;
}

interface EventLogListQuery extends PageQuery {
  readonly order_by?: string | readonly string[];
  readonly dag_id?: string | null;
  readonly task_id?: string | null;
  readonly task_instance_id?: string | null;
  readonly run_id?: string | null;
  readonly map_index?: number | null;
  readonly try_number?: number | null;
  readonly region_id?: string;
  readonly region_index?: number;
  readonly owner?: string | null;
  readonly event?: string | null;
  readonly included_events?: string | readonly string[];
  readonly excluded_events?: string | readonly string[];
  readonly before?: string | null;
  readonly after?: string | null;
  readonly dag_id_pattern?: string;
  readonly task_id_pattern?: string;
  readonly run_id_pattern?: string;
  readonly owner_pattern?: string;
  readonly owner_display_name_pattern?: string;
  readonly event_pattern?: string;
  readonly dag_id_prefix_pattern?: string;
  readonly task_id_prefix_pattern?: string;
  readonly run_id_prefix_pattern?: string;
  readonly owner_prefix_pattern?: string;
  readonly owner_display_name_prefix_pattern?: string;
  readonly event_prefix_pattern?: string;
  readonly teams?: string | readonly string[];
  readonly cursor?: string;
}

interface DagListQuery extends PageQuery {
  readonly is_scheduled?: boolean | null;
  readonly is_favorite?: boolean;
  readonly tags?: string | readonly string[];
  readonly tags_match_mode?: 'any' | 'all' | null;
  readonly owners?: string | readonly string[];
  readonly dag_id_pattern?: string | null;
  readonly dag_id_prefix_pattern?: string | null;
  readonly dag_display_name_pattern?: string | null;
  readonly dag_display_name_prefix_pattern?: string | null;
  readonly exclude_stale?: boolean;
  readonly paused?: boolean | null;
  readonly has_import_errors?: boolean | null;
  readonly last_dag_run_state?: DagRunState | null;
  readonly bundle_name?: string | null;
  readonly bundle_version?: string | null;
  readonly has_asset_schedule?: boolean | null;
  readonly asset_dependency?: string | null;
  readonly dag_run_start_date_gte?: string | null;
  readonly dag_run_start_date_gt?: string | null;
  readonly dag_run_start_date_lte?: string | null;
  readonly dag_run_start_date_lt?: string | null;
  readonly dag_run_end_date_gte?: string | null;
  readonly dag_run_end_date_gt?: string | null;
  readonly dag_run_end_date_lte?: string | null;
  readonly dag_run_end_date_lt?: string | null;
  readonly dag_run_state?: string | readonly string[];
  readonly order_by?: string | readonly string[];
  readonly timetable_type?: string | readonly string[];
}

interface DagRunListQuery extends PageQuery {
  readonly cursor?: string;
  readonly order_by?: string | readonly string[];
  readonly teams?: string | readonly string[];
  readonly tags?: string | readonly string[];
  readonly tags_match_mode?: 'any' | 'all';
  readonly triggering_user_name_pattern?: string;
  readonly triggering_user_name_prefix_pattern?: string;
  readonly state?: string | readonly string[];
  readonly run_type?: string | readonly string[];
  readonly dag_version?: string | readonly string[];
  readonly bundle_version?: string;
  readonly conf_contains?: string;
  readonly run_after_gte?: string;
  readonly run_after_gt?: string;
  readonly run_after_lte?: string;
  readonly run_after_lt?: string;
  readonly logical_date_gte?: string;
  readonly logical_date_gt?: string;
  readonly logical_date_lte?: string;
  readonly logical_date_lt?: string;
  readonly start_date_gte?: string;
  readonly start_date_gt?: string;
  readonly start_date_lte?: string;
  readonly start_date_lt?: string;
  readonly end_date_gte?: string;
  readonly end_date_gt?: string;
  readonly end_date_lte?: string;
  readonly end_date_lt?: string;
  readonly updated_at_gte?: string;
  readonly updated_at_gt?: string;
  readonly updated_at_lte?: string;
  readonly updated_at_lt?: string;
  readonly partition_date_gte?: string;
  readonly partition_date_lte?: string;
  readonly consuming_asset_pattern?: string;
  readonly duration_gte?: number;
  readonly duration_gt?: number;
  readonly duration_lte?: number;
  readonly duration_lt?: number;
  readonly dag_id_pattern?: string;
  readonly dag_id_prefix_pattern?: string;
  readonly run_id_pattern?: string;
  readonly run_id_prefix_pattern?: string;
  readonly partition_key_pattern?: string;
  readonly partition_key_prefix_pattern?: string;
}

interface DagRunWaitQuery {
  readonly interval?: number;
  readonly result?: string | readonly string[];
}

interface DagRunClearBody {
  readonly dry_run?: boolean;
  readonly only_failed?: boolean;
  readonly only_new?: boolean;
  readonly run_on_latest_version?: boolean | null;
  readonly note?: string | null;
}

interface BulkDagRunClearEntry {
  readonly dag_run_id: string;
  readonly dag_id?: string | null;
  readonly state?: 'success' | 'queued' | 'failed' | null;
  readonly note?: string | null;
}

interface BulkDagRunEntity {
  readonly dag_run_id: string;
  readonly dag_id?: string | null;
  readonly state?: 'queued' | 'success' | 'failed' | null;
  readonly note?: string | null;
}

interface BulkDagRunCreateAction {
  readonly action: 'create';
  readonly entities: readonly BulkDagRunEntity[];
  readonly action_on_existence?: 'fail' | 'skip' | 'overwrite';
}

interface BulkDagRunUpdateAction {
  readonly action: 'update';
  readonly entities: readonly BulkDagRunEntity[];
  readonly update_mask?: readonly string[] | null;
  readonly action_on_non_existence?: 'fail' | 'skip';
}

interface BulkDagRunDeleteAction {
  readonly action: 'delete';
  readonly entities: readonly (string | BulkDagRunEntity)[];
  readonly action_on_non_existence?: 'fail' | 'skip';
}

type BulkDagRunAction = BulkDagRunCreateAction | BulkDagRunUpdateAction | BulkDagRunDeleteAction;

interface BulkDagRunBody {
  readonly actions: readonly BulkDagRunAction[];
}

interface BulkDagRunClearBody extends DagRunClearBody {
  readonly partition_key?: string | null;
  readonly partition_date_start?: string | null;
  readonly partition_date_end?: string | null;
  readonly dag_runs?: readonly BulkDagRunClearEntry[];
}

interface ClearDagRunPartitionsBody {
  readonly partition_key?: string | null;
  readonly partition_date_start?: string | null;
  readonly partition_date_end?: string | null;
  readonly run_id?: string | null;
  readonly clear_task_instances?: boolean;
  readonly dry_run?: boolean;
}

interface DagStatsQuery {
  readonly dag_ids?: string | readonly string[];
}

interface ProviderPath {
  readonly provider_name: string;
}

interface ConfigListQuery {
  readonly section?: string;
}

interface ConfigOptionPath {
  readonly section: string;
  readonly option: string;
}

interface TaskListQuery {
  readonly order_by?: string;
}

interface XComListQuery extends PageQuery {
  readonly map_index?: number;
  readonly region_id?: string;
  readonly region_index?: number;
  readonly xcom_key?: string;
  readonly xcom_key_pattern?: string;
  readonly xcom_key_prefix_pattern?: string;
}

interface XComItemQuery {
  readonly map_index?: number;
  readonly region_id?: string;
  readonly region_index?: number;
}

interface XComReadQuery extends XComItemQuery {
  readonly deserialize?: boolean;
  readonly stringify?: boolean;
}

interface XComCreateBody {
  readonly key: string;
  readonly value: JsonValue;
  readonly map_index?: number;
  readonly region_id?: string;
  readonly region_index?: number;
}

interface XComUpdateBody {
  readonly value: JsonValue;
  readonly map_index?: number;
  readonly region_id?: string;
  readonly region_index?: number;
}

interface TaskStateStoreListQuery extends PageQuery {
  readonly map_index?: number;
  readonly region_id?: string;
  readonly region_index?: number;
}

interface TaskStateStoreItemQuery {
  readonly map_index?: number;
  readonly region_id?: string;
  readonly region_index?: number;
}

interface TaskStateStoreClearQuery extends TaskStateStoreItemQuery {
  readonly all_map_indices?: boolean;
}

interface TaskStateStoreWriteBody {
  readonly value: JsonValue;
  readonly expires_at?: string | null | 'default';
}

interface TaskStateStorePath extends TaskInstancePath {
  readonly '*': string;
}

interface DagTagListQuery extends PageQuery {
  readonly order_by?: string | readonly string[];
  readonly tag_name_pattern?: string;
  readonly tag_name_prefix_pattern?: string;
}

interface DagPath {
  readonly dag_id: string;
}

interface DagSchedulingStatePatchBody {
  readonly is_paused?: boolean | null;
  readonly scheduling_state?: DagSchedulingState | null;
}

interface DagSchedulingStatePatchQuery {
  readonly update_mask?: string | readonly string[];
}

interface DagSchedulingStateListPatchQuery extends DagSchedulingStatePatchQuery, PageQuery {
  readonly dag_id_pattern?: string;
  readonly dag_id_prefix_pattern?: string;
  readonly exclude_stale?: boolean;
  readonly paused?: boolean;
  readonly tags?: string | readonly string[];
  readonly tags_match_mode?: 'any' | 'all';
  readonly owners?: string | readonly string[];
}

interface BulkDagEntity extends DagSchedulingStatePatchBody {
  readonly dag_id: string;
}

interface BulkDagCreateAction {
  readonly action: 'create';
  readonly entities: readonly BulkDagEntity[];
  readonly action_on_existence?: 'fail' | 'skip' | 'overwrite';
}

interface BulkDagUpdateAction {
  readonly action: 'update';
  readonly entities: readonly BulkDagEntity[];
  readonly update_mask?: readonly string[] | null;
  readonly action_on_non_existence?: 'fail' | 'skip';
}

interface BulkDagDeleteAction {
  readonly action: 'delete';
  readonly entities: readonly (string | BulkDagEntity)[];
  readonly action_on_non_existence?: 'fail' | 'skip';
}

type BulkDagAction = BulkDagCreateAction | BulkDagUpdateAction | BulkDagDeleteAction;

interface BulkDagBody {
  readonly actions: readonly BulkDagAction[];
}

interface DagRunBatchListBody {
  readonly order_by?: string | null;
  readonly page_offset?: number;
  readonly page_limit?: number;
  readonly dag_ids?: readonly string[] | null;
  readonly states?: readonly (DagRunState | null)[] | null;
  readonly run_after_gte?: string | null;
  readonly run_after_gt?: string | null;
  readonly run_after_lte?: string | null;
  readonly run_after_lt?: string | null;
  readonly logical_date_gte?: string | null;
  readonly logical_date_gt?: string | null;
  readonly logical_date_lte?: string | null;
  readonly logical_date_lt?: string | null;
  readonly start_date_gte?: string | null;
  readonly start_date_gt?: string | null;
  readonly start_date_lte?: string | null;
  readonly start_date_lt?: string | null;
  readonly end_date_gte?: string | null;
  readonly end_date_gt?: string | null;
  readonly end_date_lte?: string | null;
  readonly end_date_lt?: string | null;
  readonly duration_gte?: number | null;
  readonly duration_gt?: number | null;
  readonly duration_lte?: number | null;
  readonly duration_lt?: number | null;
  readonly conf_contains?: string | null;
}

interface TaskInstanceBatchListBody {
  readonly dag_ids?: readonly string[] | null;
  readonly dag_run_ids?: readonly string[] | null;
  readonly task_ids?: readonly string[] | null;
  readonly state?: readonly (TaskState | 'awaiting_input' | null)[] | null;
  readonly run_after_gte?: string | null;
  readonly run_after_gt?: string | null;
  readonly run_after_lte?: string | null;
  readonly run_after_lt?: string | null;
  readonly logical_date_gte?: string | null;
  readonly logical_date_gt?: string | null;
  readonly logical_date_lte?: string | null;
  readonly logical_date_lt?: string | null;
  readonly start_date_gte?: string | null;
  readonly start_date_gt?: string | null;
  readonly start_date_lte?: string | null;
  readonly start_date_lt?: string | null;
  readonly end_date_gte?: string | null;
  readonly end_date_gt?: string | null;
  readonly end_date_lte?: string | null;
  readonly end_date_lt?: string | null;
  readonly duration_gte?: number | null;
  readonly duration_gt?: number | null;
  readonly duration_lte?: number | null;
  readonly duration_lt?: number | null;
  readonly pool?: readonly string[] | null;
  readonly queue?: readonly string[] | null;
  readonly executor?: readonly string[] | null;
  readonly page_offset?: number;
  readonly page_limit?: number;
  readonly order_by?: string | null;
}

interface DagVersionPath extends DagPath {
  readonly version_number: string;
}

interface DagBundlePath {
  readonly bundle_name: string;
}

interface DagImportErrorPath {
  readonly import_error_id: string;
}

interface DagFileTokenPath {
  readonly file_token: string;
}

interface DagBundleListQuery extends PageQuery {
  readonly order_by?: string | readonly string[];
  readonly bundle_name_pattern?: string;
  readonly bundle_name_prefix_pattern?: string;
}

interface DagBundleFileQuery extends PageQuery {
  readonly order_by?: string | readonly string[];
}

interface DagImportErrorListQuery extends PageQuery {
  readonly order_by?: string | readonly string[];
  readonly filename_pattern?: string;
  readonly filename_prefix_pattern?: string;
  readonly filename?: string;
  readonly bundle_name?: string;
}

interface DagWarningListQuery extends PageQuery {
  readonly dag_id?: string;
  readonly warning_type?: string;
  readonly order_by?: string | readonly string[];
}

interface DagVersionListQuery extends PageQuery {
  readonly version_number?: number;
  readonly bundle_name?: string;
  readonly bundle_version?: string | null;
  readonly order_by?: string | readonly string[];
}

interface DagSourceQuery {
  readonly version_number?: number;
}

interface DagVersionDiffQuery {
  readonly base_version_number: number;
  readonly target_version_number: number;
  readonly max_changes?: number;
}

interface TaskDefinitionPath extends DagPath {
  readonly task_id: string;
}

interface DagRunPath extends DagPath {
  readonly dag_run_id: string;
}

interface TaskGroupInstancePath extends DagRunPath {
  readonly group_id: string;
}

interface ClearTaskInstancesPath extends DagPath {}

type ClearTaskId = string | readonly [string, number];

interface ClearTaskInstancesBody {
  readonly dag_run_id?: string;
  readonly start_date?: string;
  readonly end_date?: string;
  readonly dry_run?: boolean;
  readonly only_failed?: boolean;
  readonly only_running?: boolean;
  readonly reset_dag_runs?: boolean;
  readonly task_ids?: readonly ClearTaskId[];
  readonly task_group_id?: string;
  readonly task_instance_ids?: readonly string[];
  readonly whole_expansion_ids?: readonly string[];
  readonly include_upstream?: boolean;
  readonly include_downstream?: boolean;
  readonly include_dependent_dags?: boolean | null;
  readonly include_past?: boolean;
  readonly include_future?: boolean;
  readonly prevent_running_task?: boolean;
  readonly keep_task_state?: boolean;
  readonly include_later_loop_iterations?: boolean;
  readonly run_on_latest_version?: boolean;
  readonly note?: string | null;
}

interface TaskInstancePath extends DagRunPath {
  readonly task_id: string;
}

interface MappedTaskInstancePath extends TaskInstancePath {
  readonly map_index: string;
}

interface TaskInstanceTryPath extends TaskInstancePath {
  readonly task_try_number: string;
}

interface HITLDetailTryPath extends MappedTaskInstancePath {
  readonly try_number: string;
}

interface TaskInstanceLogPath extends TaskInstancePath {
  readonly try_number: string;
}

interface TaskInstanceTriesQuery {
  readonly map_index?: number;
  readonly region_id?: string;
  readonly region_index?: number;
}

interface HITLDetailsQuery extends PageQuery {
  readonly response_received?: boolean;
  readonly task_id?: string;
  readonly map_index?: number;
  readonly region_id?: string;
  readonly region_index?: number;
  readonly dag_id_pattern?: string;
  readonly dag_id_prefix_pattern?: string;
  readonly task_id_pattern?: string;
  readonly task_id_prefix_pattern?: string;
  readonly subject_search?: string;
  readonly body_search?: string;
  readonly state?: string | readonly string[];
  readonly teams?: string | readonly string[];
  readonly responded_by_user_id?: string | readonly string[];
  readonly responded_by_user_name?: string | readonly string[];
  readonly created_at_gte?: string;
  readonly created_at_gt?: string;
  readonly created_at_lte?: string;
  readonly created_at_lt?: string;
  readonly order_by?: string | readonly string[];
}

interface UpdateHITLDetailBody {
  readonly chosen_options: readonly string[];
  readonly params_input?: Readonly<Record<string, JsonValue>>;
  readonly request_created_at?: string;
}

interface TaskInstanceDependenciesQuery extends TaskInstanceTriesQuery {}

interface TaskInstanceQuery extends TaskInstanceTriesQuery {}

interface TaskInstanceExtraLinksQuery extends TaskInstanceTriesQuery {
  readonly try_number?: number;
}

interface TaskInstancePatchQuery extends TaskInstanceTriesQuery {
  readonly update_mask?: string | readonly string[];
}

interface TaskInstancePatchBody {
  readonly new_state?: TaskInstanceManualState;
  readonly note?: string | null;
  readonly region_id?: string | null;
  readonly region_index?: number | null;
  readonly include_upstream?: boolean;
  readonly include_downstream?: boolean;
  readonly include_future?: boolean;
  readonly include_past?: boolean;
}

interface BulkTaskInstanceEntity extends TaskInstancePatchBody {
  readonly task_id: string;
  readonly map_index?: number | null;
  readonly dag_id?: string | null;
  readonly dag_run_id?: string | null;
}

interface BulkTaskInstanceCreateAction {
  readonly action: 'create';
  readonly entities: readonly BulkTaskInstanceEntity[];
  readonly action_on_existence?: 'fail' | 'skip' | 'overwrite';
}

interface BulkTaskInstanceUpdateAction {
  readonly action: 'update';
  readonly entities: readonly BulkTaskInstanceEntity[];
  readonly update_mask?: readonly string[] | null;
  readonly action_on_non_existence?: 'fail' | 'skip';
}

interface BulkTaskInstanceDeleteAction {
  readonly action: 'delete';
  readonly entities: readonly (string | BulkTaskInstanceEntity)[];
  readonly action_on_non_existence?: 'fail' | 'skip';
}

type BulkTaskInstanceAction =
  | BulkTaskInstanceCreateAction
  | BulkTaskInstanceUpdateAction
  | BulkTaskInstanceDeleteAction;

interface BulkTaskInstanceBody {
  readonly actions: readonly BulkTaskInstanceAction[];
}

interface BulkTaskInstanceApiResponse {
  create: BulkActionApiResponse | null;
  update: BulkActionApiResponse | null;
  delete: BulkActionApiResponse | null;
}

interface MappedTaskInstanceListQuery extends PageQuery {
  readonly task_id?: string | null;
  readonly loop_id?: string;
  readonly iteration?: number;
  readonly region_id?: string;
  readonly region_index?: number;
  readonly run_after_gte?: string;
  readonly run_after_gt?: string;
  readonly run_after_lte?: string;
  readonly run_after_lt?: string;
  readonly logical_date_gte?: string;
  readonly logical_date_gt?: string;
  readonly logical_date_lte?: string;
  readonly logical_date_lt?: string;
  readonly start_date_gte?: string;
  readonly start_date_gt?: string;
  readonly start_date_lte?: string;
  readonly start_date_lt?: string;
  readonly end_date_gte?: string;
  readonly end_date_gt?: string;
  readonly end_date_lte?: string;
  readonly end_date_lt?: string;
  readonly updated_at_gte?: string;
  readonly updated_at_gt?: string;
  readonly updated_at_lte?: string;
  readonly updated_at_lt?: string;
  readonly duration_gte?: number;
  readonly duration_gt?: number;
  readonly duration_lte?: number;
  readonly duration_lt?: number;
  readonly state?: string | readonly string[];
  readonly pool?: string | readonly string[];
  readonly pool_name_pattern?: string;
  readonly pool_name_prefix_pattern?: string;
  readonly queue?: string | readonly string[];
  readonly queue_name_pattern?: string;
  readonly queue_name_prefix_pattern?: string;
  readonly executor?: string | readonly string[];
  readonly version_number?: number | readonly number[];
  readonly try_number?: number | readonly number[];
  readonly operator?: string | readonly string[];
  readonly operator_name_pattern?: string;
  readonly operator_name_prefix_pattern?: string;
  readonly map_index?: number | readonly number[];
  readonly rendered_map_index_pattern?: string;
  readonly rendered_map_index_prefix_pattern?: string;
  readonly task_display_name_pattern?: string;
  readonly task_display_name_prefix_pattern?: string;
  readonly task_group_id?: string;
  readonly dag_id_pattern?: string;
  readonly dag_id_prefix_pattern?: string;
  readonly run_id_pattern?: string;
  readonly run_id_prefix_pattern?: string;
  readonly teams?: string | readonly string[];
  readonly cursor?: string;
  readonly order_by?: string | readonly string[];
}

interface TaskInstanceLogQuery extends TaskInstanceTriesQuery {
  readonly full_content?: boolean;
  readonly token?: string;
}

interface XComPath extends TaskInstancePath {
  readonly '*': string;
}

interface PoolPath {
  readonly pool_name?: string;
  readonly '*'?: string;
}

interface AssetPath {
  readonly asset_id: string;
}

interface DagAssetPath extends DagPath {
  readonly asset_id: string;
}

interface AssetStateStorePath extends AssetPath {
  readonly '*': string;
}

interface AssetStateStoreListQuery extends PageQuery {}

interface AssetStateStoreBody {
  readonly value: JsonValue;
}

interface AssetAliasPath {
  readonly asset_alias_id: string;
}

interface AssetEventListQuery extends PageQuery {
  readonly asset_id?: number;
  readonly extra?: string | readonly string[];
  readonly source_dag_id?: string;
  readonly source_task_id?: string;
  readonly source_run_id?: string;
  readonly source_map_index?: number;
  readonly source_task_instance_id?: string;
  readonly partition_key?: string;
  readonly partition_key_regexp_pattern?: string;
  readonly name_pattern?: string;
  readonly name_prefix_pattern?: string;
  readonly timestamp_gte?: string;
  readonly timestamp_gt?: string;
  readonly timestamp_lte?: string;
  readonly timestamp_lt?: string;
  readonly order_by?: string | readonly string[];
}

interface AssetQueuedEventQuery extends PageQuery {
  readonly before?: string;
}

interface BackfillPath {
  readonly backfill_id: string;
}

interface BackfillListQuery extends PageQuery {
  readonly dag_id: string;
  readonly order_by?: string | readonly string[];
}

interface BackfillDagRunListQuery extends PageQuery {
  readonly order_by?: string | readonly string[];
}

interface CreateBackfillBody {
  readonly dag_id: string;
  readonly from_date: string;
  readonly to_date: string;
  readonly run_backwards?: boolean;
  readonly dag_run_conf?: Readonly<Record<string, unknown>> | null;
  readonly reprocess_behavior?: BackfillReprocessBehavior;
  readonly max_active_runs?: number;
  readonly run_on_latest_version?: boolean;
  readonly drain_dag?: boolean;
}

interface PoolBodyFields {
  readonly slots: number;
  readonly description?: string | null;
  readonly include_deferred?: boolean;
  readonly team_name?: string | null;
}

type CreatePoolBody = PoolBodyFields & (
  | { readonly name: string; readonly pool?: never }
  | { readonly pool: string; readonly name?: never }
);

interface CreateAssetEventBody {
  readonly asset_id: number;
  readonly team_name?: string | null;
  readonly partition_key?: string | null;
  readonly partition_date?: string | null;
  readonly extra?: Readonly<Record<string, unknown>> | null;
}

interface MaterializeAssetBody {
  readonly dag_run_id?: string | null;
  readonly data_interval_start?: string | null;
  readonly data_interval_end?: string | null;
  readonly logical_date?: string | null;
  readonly run_after?: string | null;
  readonly conf?: Readonly<Record<string, unknown>> | null;
  readonly note?: string | null;
  readonly partition_key?: string | null;
  readonly bundle_version?: string | null;
  readonly drain_dag?: boolean;
}

interface UpdatePoolBody {
  readonly pool?: string | null;
  readonly name?: string | null;
  readonly slots?: number | null;
  readonly description?: string | null;
  readonly include_deferred?: boolean | null;
  readonly team_name?: string | null;
}

interface UpdatePoolQuery {
  readonly update_mask?: string | readonly string[];
}

type BulkPoolEntity = CreatePoolBody;

interface BulkPoolCreateAction {
  readonly action: 'create';
  readonly entities: readonly BulkPoolEntity[];
  readonly action_on_existence?: 'fail' | 'skip' | 'overwrite';
}

interface BulkPoolUpdateAction {
  readonly action: 'update';
  readonly entities: readonly BulkPoolEntity[];
  readonly update_mask?: readonly string[] | null;
  readonly action_on_non_existence?: 'fail' | 'skip';
}

interface BulkPoolDeleteAction {
  readonly action: 'delete';
  readonly entities: readonly (string | BulkPoolEntity)[];
  readonly action_on_non_existence?: 'fail' | 'skip';
}

type BulkPoolAction = BulkPoolCreateAction | BulkPoolUpdateAction | BulkPoolDeleteAction;

interface BulkPoolBody {
  readonly actions: readonly BulkPoolAction[];
}

interface TaskWorkloadPath {
  readonly workload_id: string;
}

interface TaskWorkloadResultChunkPath extends TaskWorkloadPath {
  readonly chunk_index: string;
}

interface TaskWorkloadVariablePath extends TaskWorkloadPath {
  readonly variable_key: string;
}

interface TaskWorkloadConnectionPath extends TaskWorkloadPath {
  readonly conn_id: string;
}

interface VariablePath {
  readonly '*': string;
}

interface ConnectionPath {
  readonly connection_id: string;
}

interface ConnectionListQuery extends PageQuery {
  readonly order_by?: string | readonly string[];
  readonly connection_id_pattern?: string;
  readonly connection_id_prefix_pattern?: string;
}

interface ConnectionBody {
  readonly connection_id: string;
  readonly conn_type: string;
  readonly description?: string | null;
  readonly host?: string | null;
  readonly login?: string | null;
  readonly schema?: string | null;
  readonly port?: number | null;
  readonly password?: string | null;
  readonly extra?: string | null;
  readonly team_name?: string | null;
}

interface ConnectionTestBody extends Omit<ConnectionBody, 'conn_type'> {
  readonly conn_type?: string | null;
}

interface EnqueueConnectionTestBody extends ConnectionBody {
  readonly commit_on_success?: boolean;
  readonly executor?: string | null;
  readonly queue?: string | null;
}

interface ClaimConnectionTestBody {
  readonly worker_id: string;
  readonly executor?: string;
  readonly queue?: string;
}

interface ConnectionApiResponse {
  readonly connection_id: string;
  readonly conn_type: string;
  readonly description: string | null;
  readonly host: string | null;
  readonly login: string | null;
  readonly schema: string | null;
  readonly port: number | null;
  readonly password: string | null;
  readonly extra: string | null;
  readonly team_name: string | null;
}

interface ConnectionUpdateQuery {
  readonly update_mask?: string | readonly string[];
}

interface BulkConnectionCreateAction {
  readonly action: 'create';
  readonly entities: readonly ConnectionBody[];
  readonly action_on_existence?: 'fail' | 'skip' | 'overwrite';
}

interface BulkConnectionUpdateAction {
  readonly action: 'update';
  readonly entities: readonly ConnectionBody[];
  readonly update_mask?: readonly string[] | null;
  readonly action_on_non_existence?: 'fail' | 'skip';
}

interface BulkConnectionDeleteAction {
  readonly action: 'delete';
  readonly entities: readonly (string | ConnectionBody)[];
  readonly action_on_non_existence?: 'fail' | 'skip';
}

type BulkConnectionAction =
  | BulkConnectionCreateAction
  | BulkConnectionUpdateAction
  | BulkConnectionDeleteAction;

type MutableConnectionChanges = {
  -readonly [Key in keyof Omit<ConnectionInput, 'connectionId'>]?: Omit<ConnectionInput, 'connectionId'>[Key]
};

const CONNECTION_UPDATE_FIELDS = new Set([
  'conn_type', 'description', 'host', 'login', 'schema', 'port', 'password', 'extra', 'team_name',
  'connection_id', 'conn_id',
]);

interface BulkConnectionBody {
  readonly actions: readonly BulkConnectionAction[];
}

interface BulkVariableCreateAction {
  readonly action: 'create';
  readonly entities: readonly VariableBody[];
  readonly action_on_existence?: 'fail' | 'skip' | 'overwrite';
}

interface BulkVariableUpdateAction {
  readonly action: 'update';
  readonly entities: readonly VariableBody[];
  readonly update_mask?: readonly string[] | null;
  readonly action_on_non_existence?: 'fail' | 'skip';
}

interface BulkVariableDeleteAction {
  readonly action: 'delete';
  readonly entities: readonly (string | VariableBody)[];
  readonly action_on_non_existence?: 'fail' | 'skip';
}

type BulkVariableAction = BulkVariableCreateAction | BulkVariableUpdateAction | BulkVariableDeleteAction;

interface BulkVariableBody {
  readonly actions: readonly BulkVariableAction[];
}

interface BulkActionApiResponse {
  readonly success: string[];
  readonly errors: Array<{ readonly error: string; readonly status_code?: number }>;
}

interface BulkVariableApiResponse {
  create: BulkActionApiResponse | null;
  update: BulkActionApiResponse | null;
  delete: BulkActionApiResponse | null;
}

interface BulkPoolApiResponse {
  create: BulkActionApiResponse | null;
  update: BulkActionApiResponse | null;
  delete: BulkActionApiResponse | null;
}

interface BulkDagApiResponse {
  create: BulkActionApiResponse | null;
  update: BulkActionApiResponse | null;
  delete: BulkActionApiResponse | null;
}

interface VariableListQuery extends PageQuery {
  readonly order_by?: string | readonly string[];
  readonly variable_key_pattern?: string;
  readonly variable_key_prefix_pattern?: string;
}

interface VariableBody {
  readonly key: string;
  readonly value: JsonValue;
  readonly description?: string | null;
  readonly team_name?: string | null;
}

interface VariableApiResponse {
  readonly key: string;
  readonly value: string;
  readonly description: string | null;
  readonly is_encrypted: boolean;
  readonly team_name: string | null;
}

interface VariableUpdateQuery {
  readonly update_mask?: string | readonly string[];
}

interface ClaimTaskWorkloadBody {
  readonly worker_id: string;
  readonly executor?: string;
  readonly queue?: string;
}

interface FinishTaskWorkloadBody {
  readonly state: 'succeeded' | 'failed' | 'cancelled';
  readonly result_payload?: string;
  readonly result_upload_id?: string;
  readonly result_chunk_count?: number;
  readonly result_payload_sha256?: string;
}

interface TaskWorkloadPayloadChunkBody {
  readonly upload_id: string;
  readonly chunk_index: number;
  readonly chunk_count: number;
  readonly payload_sha256: string;
  readonly payload_chunk: string;
}

interface ExecutionTaskInstanceMetadataBody {
  readonly hostname: string;
  readonly unixname: string | null;
  readonly pid: number;
}

interface ExecutionTaskLogBody {
  readonly stream: 'stdout' | 'stderr';
  readonly content: string;
}

interface ExecutionXComReadQuery {
  readonly task_id: string;
  readonly key: string;
}

interface ExecutionXComValueQuery {
  readonly dag_id: string;
  readonly run_id: string;
  readonly task_id: string;
  readonly key: string;
  readonly map_index?: number;
  readonly include_prior_dates?: boolean;
  readonly region_id?: string;
  readonly region_index?: number;
}

interface ExecutionXComWriteBody {
  readonly key: string;
  readonly value_payload?: string;
  readonly value_upload_id?: string;
  readonly dag_id?: string;
  readonly run_id?: string;
  readonly task_id?: string;
  readonly map_index?: number;
  readonly region_id?: string;
  readonly region_index?: number;
}

interface ExecutionTaskStateStoreQuery {
  readonly key?: string;
  readonly exists_only?: boolean;
}

interface ExecutionTaskStateStoreWriteBody {
  readonly key: string;
  readonly value: unknown;
  readonly expires_at?: string | null | 'default';
}

interface ExecutionAssetStateStoreQuery {
  readonly asset_uri?: string;
  readonly asset_name?: string;
  readonly key?: string;
  readonly exists_only?: boolean;
}

interface ExecutionAssetStateStoreBody {
  readonly asset_uri?: string;
  readonly asset_name?: string;
  readonly key: string;
  readonly value: JsonValue;
}

interface ExecutionVariableWriteBody {
  readonly value: string;
  readonly description?: string | null;
}

interface TriggerDagRunBody {
  readonly dag_run_id?: string | null;
  readonly logical_date: string | null;
  readonly data_interval_start?: string | null;
  readonly data_interval_end?: string | null;
  readonly run_after?: string | null;
  readonly partition_key?: string | null;
  readonly conf?: Readonly<Record<string, unknown>> | null;
  readonly note?: string | null;
  readonly bundle_version?: string | null;
  readonly drain_dag?: boolean;
}

interface PatchDagRunBody {
  readonly note?: string | null;
  readonly state?: 'queued' | 'success' | 'failed' | null;
}

interface PatchDagRunQuery {
  readonly update_mask?: string | readonly string[];
}

interface JobApiResponse {
  readonly id: number;
  readonly dag_id: string | null;
  readonly state: string;
  readonly job_type: string;
  readonly start_date: string;
  readonly end_date: string | null;
  readonly latest_heartbeat: string;
  readonly executor_class: string | null;
  readonly hostname: string;
  readonly unixname: string | null;
  readonly team_names: readonly string[];
  readonly bundle_names: readonly string[] | null;
  readonly dag_display_name: string | null;
}

interface DagApiResponse {
  readonly dag_id: string;
  readonly dag_display_name: string;
  readonly is_paused: boolean;
  readonly scheduling_state: 'active' | 'draining' | 'paused';
  readonly is_stale: boolean;
  readonly last_parsed_time: string | null;
  readonly last_parse_duration: number | null;
  readonly last_expired: string | null;
  readonly bundle_name: string | null;
  readonly bundle_version: string | null;
  readonly relative_fileloc: string | null;
  readonly fileloc: string | null;
  readonly description: string | null;
  readonly timetable_summary: string | null;
  readonly timetable_description: string | null;
  readonly timetable_partitioned: boolean;
  readonly timetable_periodic: boolean;
  readonly tags: readonly { readonly name: string; readonly dag_id: string; readonly dag_display_name: string }[];
  readonly max_active_tasks: number;
  readonly max_active_runs: number | null;
  readonly max_consecutive_failed_dag_runs: number;
  readonly has_task_concurrency_limits: boolean;
  readonly has_on_success_callback: boolean;
  readonly has_on_failure_callback: boolean;
  readonly has_import_errors: boolean;
  readonly next_dagrun_logical_date: string | null;
  readonly next_dagrun_data_interval_start: string | null;
  readonly next_dagrun_data_interval_end: string | null;
  readonly next_dagrun_run_after: string | null;
  readonly allowed_run_types: readonly string[] | null;
  readonly owners: readonly string[];
  readonly is_backfillable: boolean;
  readonly file_token: string;
  readonly latest_dag_version: DagVersionApiResponse | null;
}

type DagAssetExpressionApiResponse =
  | { readonly asset: { readonly uri: string | null; readonly name: string | null; readonly group: string } }
  | { readonly alias: { readonly name: string; readonly group: string } }
  | { readonly and: readonly DagAssetExpressionApiResponse[] }
  | { readonly or: readonly DagAssetExpressionApiResponse[] };

interface DagDetailsApiResponse extends DagApiResponse {
  readonly catchup: boolean;
  readonly concurrency: number;
  readonly fail_fast: boolean;
  readonly dag_run_timeout: string | null;
  readonly asset_expression: DagAssetExpressionApiResponse | null;
  readonly doc_md: string | null;
  readonly start_date: string | null;
  readonly end_date: string | null;
  readonly is_paused_upon_creation: boolean | null;
  readonly params: Readonly<Record<string, unknown>> | null;
  readonly render_template_as_native_obj: boolean;
  readonly template_search_path: readonly string[] | null;
  readonly timezone: string | null;
  readonly last_parsed: string | null;
  readonly default_args: Readonly<Record<string, unknown>> | null;
  readonly rerun_with_latest_version: boolean | null;
  readonly owner_links: Readonly<Record<string, string>> | null;
  readonly is_favorite: boolean;
  readonly active_runs_count: number;
  readonly team_name: string | null;
}

interface TimeDeltaApiResponse {
  readonly __type: 'TimeDelta';
  readonly days: number;
  readonly seconds: number;
  readonly microseconds: number;
}

interface TaskApiResponse {
  readonly task_id: string;
  readonly task_display_name: string;
  readonly owner: string;
  readonly start_date: string | null;
  readonly end_date: string | null;
  readonly trigger_rule: string;
  readonly depends_on_past: boolean;
  readonly wait_for_downstream: boolean;
  readonly retries: number;
  readonly executor: string | null;
  readonly queue: string;
  readonly pool: string;
  readonly pool_slots: number;
  readonly max_active_tis_per_dag: number | null;
  readonly max_active_tis_per_dagrun: number | null;
  readonly execution_timeout: TimeDeltaApiResponse | null;
  readonly retry_delay: TimeDeltaApiResponse;
  readonly retry_exponential_backoff: number;
  readonly max_retry_delay: TimeDeltaApiResponse | null;
  readonly has_on_execute_callback: boolean;
  readonly has_on_success_callback: boolean;
  readonly has_on_failure_callback: boolean;
  readonly has_on_retry_callback: boolean;
  readonly has_on_skipped_callback: boolean;
  readonly priority_weight: number;
  readonly weight_rule: string;
  readonly is_setup: boolean;
  readonly is_teardown: boolean;
  readonly on_failure_fail_dagrun: boolean;
  readonly ui_color: string;
  readonly ui_fgcolor: string;
  readonly template_fields: readonly string[];
  readonly downstream_task_ids: readonly string[];
  readonly doc_md: string | null;
  readonly operator_name: string;
  readonly params: Readonly<Record<string, unknown>>;
  readonly is_mapped: boolean;
  readonly do_xcom_push: boolean;
  readonly multiple_outputs: boolean;
  readonly extra_links: readonly string[];
}

interface DagRunApiResponse {
  readonly dag_run_id: string;
  readonly dag_id: string;
  readonly logical_date: string | null;
  readonly queued_at: string;
  readonly start_date: string | null;
  readonly end_date: string | null;
  readonly duration: number | null;
  readonly data_interval_start: string | null;
  readonly data_interval_end: string | null;
  readonly run_after: string;
  readonly last_scheduling_decision: string | null;
  readonly run_type: string;
  readonly state: string;
  readonly triggered_by: string | null;
  readonly triggering_user_name: string | null;
  readonly conf: Readonly<Record<string, unknown>> | null;
  readonly note: string | null;
  readonly dag_versions: readonly DagVersionApiResponse[];
  readonly bundle_version: string | null;
  readonly dag_display_name: string;
  readonly partition_key: string | null;
  readonly partition_date: string | null;
  readonly team_name: string | null;
}

interface DagVersionApiResponse {
  readonly id: string;
  readonly version_number: number;
  readonly dag_id: string;
  readonly bundle_name: string | null;
  readonly bundle_version: string | null;
  readonly created_at: string;
  readonly dag_display_name: string;
  readonly bundle_url: null;
}

interface PoolApiResponse {
  readonly name: string;
  readonly slots: number;
  readonly description: string | null;
  readonly include_deferred: boolean;
  readonly occupied_slots: number;
  readonly running_slots: number;
  readonly queued_slots: number;
  readonly scheduled_slots: number;
  readonly open_slots: number;
  readonly deferred_slots: number;
  readonly team_name: string | null;
}

interface AssetApiResponse {
  readonly id: number;
  readonly uri: string;
  readonly name: string;
  readonly group: string;
  readonly extra: Readonly<Record<string, unknown>>;
  readonly created_at: string;
  readonly updated_at: string;
  readonly scheduled_dags: readonly {
    readonly dag_id: string;
    readonly created_at: string;
    readonly updated_at: string;
    readonly team_name: string | null;
  }[];
  readonly producing_tasks: readonly AssetTaskReferenceApiResponse[];
  readonly consuming_tasks: readonly AssetTaskReferenceApiResponse[];
  readonly aliases: readonly AssetAliasApiSummary[];
  readonly watchers: readonly {
    readonly name: string;
    readonly trigger_id: number;
    readonly created_date: string;
  }[];
  readonly last_asset_event: { readonly id: number | null; readonly timestamp: string | null };
}

interface AssetAliasApiSummary {
  readonly id: number;
  readonly name: string;
  readonly group: string;
}

interface AssetTaskReferenceApiResponse {
  readonly dag_id: string;
  readonly task_id: string;
  readonly created_at: string;
  readonly updated_at: string;
  readonly team_name?: string | null;
}

interface AssetEventApiResponse {
  readonly id: number;
  readonly asset_id: number;
  readonly uri: string;
  readonly name: string;
  readonly group: string;
  readonly extra: Readonly<Record<string, unknown>>;
  readonly source_task_id: string | null;
  readonly source_dag_id: string | null;
  readonly source_run_id: string | null;
  readonly source_map_index: number;
  readonly source_task_instance_id: string | null;
  readonly source_region_id: string | null;
  readonly source_region_index: number | null;
  readonly timestamp: string;
  readonly partition_key: string | null;
  readonly partition_date: string | null;
  readonly created_dagruns: readonly {
    readonly run_id: string;
    readonly dag_id: string;
    readonly logical_date: string | null;
    readonly start_date: string | null;
    readonly end_date: string | null;
    readonly state: string;
    readonly data_interval_start: string | null;
    readonly data_interval_end: string | null;
    readonly partition_key: string | null;
    readonly partition_date: string | null;
  }[];
}

interface BackfillApiResponse {
  readonly id: number;
  readonly dag_id: string;
  readonly from_date: string;
  readonly to_date: string;
  readonly dag_run_conf: Readonly<Record<string, unknown>>;
  readonly is_paused: boolean;
  readonly reprocess_behavior: BackfillReprocessBehavior;
  readonly max_active_runs: number;
  readonly run_on_latest_version: boolean;
  readonly created_at: string;
  readonly completed_at: string | null;
  readonly updated_at: string;
  readonly dag_display_name: string;
}

const paginationSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
    },
    additionalProperties: true,
  },
} as const;

const assetListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      name_pattern: { type: 'string', maxLength: 2_000 },
      name_prefix_pattern: { type: 'string', maxLength: 2_000 },
      uri: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      uri_pattern: { type: 'string', maxLength: 2_000 },
      uri_prefix_pattern: { type: 'string', maxLength: 2_000 },
      dag_ids: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      only_active: { type: 'boolean' },
      order_by: { anyOf: [
        { type: 'string', pattern: '^-?(id|name|uri|created_at|updated_at)$' },
        { type: 'array', maxItems: 10, items: { type: 'string', pattern: '^-?(id|name|uri|created_at|updated_at)$' } },
      ] },
    },
    additionalProperties: true,
  },
} as const;

const assetAliasListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      name_pattern: { type: 'string', maxLength: 2_000 },
      name_prefix_pattern: { type: 'string', maxLength: 2_000 },
      order_by: { anyOf: [
        { type: 'string', pattern: '^-?(id|name)$' },
        { type: 'array', maxItems: 10, items: { type: 'string', pattern: '^-?(id|name)$' } },
      ] },
    },
    additionalProperties: true,
  },
} as const;

const dagOrderByQuerySchema = {
  anyOf: [
    { type: 'string', pattern: '^-?(dag_id|dag_display_name|next_dagrun|last_run_state|last_run_start_date)$' },
    {
      type: 'array',
      items: { type: 'string', pattern: '^-?(dag_id|dag_display_name|next_dagrun|last_run_state|last_run_start_date)$' },
    },
  ],
} as const;

const dagListSchema = {
  querystring: {
    ...paginationSchema.querystring,
    properties: {
      ...paginationSchema.querystring.properties,
      is_scheduled: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
      is_favorite: { type: 'boolean' },
      tags: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
      tags_match_mode: { anyOf: [{ type: 'string', enum: ['any', 'all'] }, { type: 'null' }] },
      owners: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
      dag_id_pattern: { anyOf: [{ type: 'string', maxLength: 2_000 }, { type: 'null' }] },
      dag_id_prefix_pattern: { anyOf: [{ type: 'string', maxLength: 2_000 }, { type: 'null' }] },
      dag_display_name_pattern: { anyOf: [{ type: 'string', maxLength: 2_000 }, { type: 'null' }] },
      dag_display_name_prefix_pattern: { anyOf: [{ type: 'string', maxLength: 2_000 }, { type: 'null' }] },
      exclude_stale: { type: 'boolean', default: true },
      paused: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
      has_import_errors: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
      last_dag_run_state: {
        anyOf: [{ type: 'string', enum: ['queued', 'running', 'success', 'failed'] }, { type: 'null' }],
      },
      bundle_name: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      bundle_version: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      has_asset_schedule: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
      asset_dependency: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      dag_run_start_date_gte: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      dag_run_start_date_gt: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      dag_run_start_date_lte: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      dag_run_start_date_lt: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      dag_run_end_date_gte: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      dag_run_end_date_gt: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      dag_run_end_date_lte: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      dag_run_end_date_lt: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      dag_run_state: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
      order_by: dagOrderByQuerySchema,
      timetable_type: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
    },
    additionalProperties: false,
  },
} as const;

const dagSchedulingStatePatchSchema = {
  body: {
    type: 'object',
    properties: {
      is_paused: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
      scheduling_state: {
        anyOf: [{ type: 'string', enum: ['active', 'draining', 'paused'] }, { type: 'null' }],
      },
    },
    additionalProperties: false,
  },
  querystring: {
    type: 'object',
    properties: {
      update_mask: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
    },
    additionalProperties: false,
  },
} as const;

const dagSchedulingStateListPatchSchema = {
  body: dagSchedulingStatePatchSchema.body,
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      update_mask: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
      dag_id_pattern: { type: 'string', maxLength: 2_000 },
      dag_id_prefix_pattern: { type: 'string', maxLength: 2_000 },
      exclude_stale: { type: 'boolean' },
      paused: { type: 'boolean' },
      tags: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
      tags_match_mode: { type: 'string', enum: ['any', 'all'] },
      owners: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
    },
    additionalProperties: false,
  },
} as const;

const bulkDagEntitySchema = {
  type: 'object',
  properties: {
    dag_id: { type: 'string', minLength: 1, maxLength: 250, pattern: '\\S' },
    is_paused: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
    scheduling_state: {
      anyOf: [{ type: 'string', enum: ['active', 'draining', 'paused'] }, { type: 'null' }],
    },
  },
  required: ['dag_id'],
  additionalProperties: false,
} as const;

const bulkDagSchema = {
  body: {
    type: 'object',
    properties: {
      actions: {
        type: 'array',
        items: {
          type: 'object',
          discriminator: { propertyName: 'action' },
          oneOf: [
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'create' },
                entities: { type: 'array', items: bulkDagEntitySchema },
                action_on_existence: { type: 'string', enum: ['fail', 'skip', 'overwrite'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'update' },
                entities: { type: 'array', items: bulkDagEntitySchema },
                update_mask: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'delete' },
                entities: {
                  type: 'array',
                  items: { anyOf: [{ type: 'string' }, bulkDagEntitySchema] },
                },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
          ],
        },
      },
    },
    required: ['actions'],
    additionalProperties: false,
  },
} as const;

const nullableApiDateTimeSchema = {
  anyOf: [
    { type: 'string', format: 'date-time' },
    { type: 'null' },
  ],
} as const;

const dagRunBatchListSchema = {
  body: {
    type: 'object',
    properties: {
      order_by: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      page_offset: { type: 'integer', minimum: 0, maximum: Number.MAX_SAFE_INTEGER },
      page_limit: { type: 'integer', minimum: 0, maximum: Number.MAX_SAFE_INTEGER },
      dag_ids: {
        anyOf: [
          { type: 'array', items: { type: 'string' } },
          { type: 'null' },
        ],
      },
      states: {
        anyOf: [
          {
            type: 'array',
            items: {
              anyOf: [
                { type: 'string', enum: ['queued', 'running', 'success', 'failed'] },
                { type: 'null' },
              ],
            },
          },
          { type: 'null' },
        ],
      },
      run_after_gte: nullableApiDateTimeSchema,
      run_after_gt: nullableApiDateTimeSchema,
      run_after_lte: nullableApiDateTimeSchema,
      run_after_lt: nullableApiDateTimeSchema,
      logical_date_gte: nullableApiDateTimeSchema,
      logical_date_gt: nullableApiDateTimeSchema,
      logical_date_lte: nullableApiDateTimeSchema,
      logical_date_lt: nullableApiDateTimeSchema,
      start_date_gte: nullableApiDateTimeSchema,
      start_date_gt: nullableApiDateTimeSchema,
      start_date_lte: nullableApiDateTimeSchema,
      start_date_lt: nullableApiDateTimeSchema,
      end_date_gte: nullableApiDateTimeSchema,
      end_date_gt: nullableApiDateTimeSchema,
      end_date_lte: nullableApiDateTimeSchema,
      end_date_lt: nullableApiDateTimeSchema,
      duration_gte: { anyOf: [{ type: 'number' }, { type: 'null' }] },
      duration_gt: { anyOf: [{ type: 'number' }, { type: 'null' }] },
      duration_lte: { anyOf: [{ type: 'number' }, { type: 'null' }] },
      duration_lt: { anyOf: [{ type: 'number' }, { type: 'null' }] },
      conf_contains: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    },
    additionalProperties: false,
  },
} as const;

const taskInstanceBatchListSchema = {
  body: {
    type: 'object',
    properties: {
      dag_ids: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
      dag_run_ids: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
      task_ids: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
      state: {
        anyOf: [
          {
            type: 'array',
            items: {
              anyOf: [
                {
                  type: 'string',
                  enum: [
                    'scheduled', 'queued', 'running', 'success', 'restarting', 'failed',
                    'up_for_retry', 'up_for_reschedule', 'upstream_failed', 'skipped',
                    'deferred', 'removed', 'awaiting_input',
                  ],
                },
                { type: 'null' },
              ],
            },
          },
          { type: 'null' },
        ],
      },
      run_after_gte: nullableApiDateTimeSchema,
      run_after_gt: nullableApiDateTimeSchema,
      run_after_lte: nullableApiDateTimeSchema,
      run_after_lt: nullableApiDateTimeSchema,
      logical_date_gte: nullableApiDateTimeSchema,
      logical_date_gt: nullableApiDateTimeSchema,
      logical_date_lte: nullableApiDateTimeSchema,
      logical_date_lt: nullableApiDateTimeSchema,
      start_date_gte: nullableApiDateTimeSchema,
      start_date_gt: nullableApiDateTimeSchema,
      start_date_lte: nullableApiDateTimeSchema,
      start_date_lt: nullableApiDateTimeSchema,
      end_date_gte: nullableApiDateTimeSchema,
      end_date_gt: nullableApiDateTimeSchema,
      end_date_lte: nullableApiDateTimeSchema,
      end_date_lt: nullableApiDateTimeSchema,
      duration_gte: { anyOf: [{ type: 'number' }, { type: 'null' }] },
      duration_gt: { anyOf: [{ type: 'number' }, { type: 'null' }] },
      duration_lte: { anyOf: [{ type: 'number' }, { type: 'null' }] },
      duration_lt: { anyOf: [{ type: 'number' }, { type: 'null' }] },
      pool: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
      queue: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
      executor: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
      page_offset: { type: 'integer', minimum: 0, maximum: Number.MAX_SAFE_INTEGER },
      page_limit: { type: 'integer', minimum: 0, maximum: Number.MAX_SAFE_INTEGER },
      order_by: {
        anyOf: [
          {
            type: 'string',
            pattern: '^-?(id|state|duration|start_date|end_date|map_index)$',
          },
          { type: 'null' },
        ],
      },
    },
    additionalProperties: false,
  },
} as const;

const stringOrArrayQuerySchema = {
  anyOf: [
    { type: 'string' },
    { type: 'array', items: { type: 'string' } },
  ],
} as const;

const dagRunListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      cursor: { type: 'string' },
      order_by: stringOrArrayQuerySchema,
      teams: stringOrArrayQuerySchema,
      tags: stringOrArrayQuerySchema,
      tags_match_mode: { type: 'string', enum: ['any', 'all'] },
      triggering_user_name_pattern: { type: 'string', maxLength: 2_000 },
      triggering_user_name_prefix_pattern: { type: 'string', maxLength: 2_000 },
      state: stringOrArrayQuerySchema,
      run_type: stringOrArrayQuerySchema,
      dag_version: stringOrArrayQuerySchema,
      bundle_version: { type: 'string' },
      conf_contains: { type: 'string' },
      run_after_gte: { type: 'string', format: 'date-time' },
      run_after_gt: { type: 'string', format: 'date-time' },
      run_after_lte: { type: 'string', format: 'date-time' },
      run_after_lt: { type: 'string', format: 'date-time' },
      logical_date_gte: { type: 'string', format: 'date-time' },
      logical_date_gt: { type: 'string', format: 'date-time' },
      logical_date_lte: { type: 'string', format: 'date-time' },
      logical_date_lt: { type: 'string', format: 'date-time' },
      start_date_gte: { type: 'string', format: 'date-time' },
      start_date_gt: { type: 'string', format: 'date-time' },
      start_date_lte: { type: 'string', format: 'date-time' },
      start_date_lt: { type: 'string', format: 'date-time' },
      end_date_gte: { type: 'string', format: 'date-time' },
      end_date_gt: { type: 'string', format: 'date-time' },
      end_date_lte: { type: 'string', format: 'date-time' },
      end_date_lt: { type: 'string', format: 'date-time' },
      updated_at_gte: { type: 'string', format: 'date-time' },
      updated_at_gt: { type: 'string', format: 'date-time' },
      updated_at_lte: { type: 'string', format: 'date-time' },
      updated_at_lt: { type: 'string', format: 'date-time' },
      partition_date_gte: { type: 'string', format: 'date' },
      partition_date_lte: { type: 'string', format: 'date' },
      consuming_asset_pattern: { type: 'string' },
      duration_gte: { type: 'number' },
      duration_gt: { type: 'number' },
      duration_lte: { type: 'number' },
      duration_lt: { type: 'number' },
      dag_id_pattern: { type: 'string', maxLength: 2_000 },
      dag_id_prefix_pattern: { type: 'string', maxLength: 2_000 },
      run_id_pattern: { type: 'string', maxLength: 2_000 },
      run_id_prefix_pattern: { type: 'string', maxLength: 2_000 },
      partition_key_pattern: { type: 'string', maxLength: 2_000 },
      partition_key_prefix_pattern: { type: 'string', maxLength: 2_000 },
    },
    additionalProperties: true,
  },
} as const;

const dagRunWaitSchema = {
  querystring: {
    type: 'object',
    properties: {
      interval: { type: 'number', exclusiveMinimum: 0 },
      result: {
        anyOf: [
          { type: 'string', maxLength: 250 },
          { type: 'array', items: { type: 'string', maxLength: 250 } },
        ],
      },
    },
    required: ['interval'],
    additionalProperties: false,
  },
} as const;

const dagRunClearSchema = {
  body: {
    type: 'object',
    properties: {
      dry_run: { type: 'boolean', default: true },
      only_failed: { type: 'boolean', default: false },
      only_new: { type: 'boolean', default: false },
      run_on_latest_version: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
      note: { anyOf: [{ type: 'string', maxLength: 1000 }, { type: 'null' }] },
    },
    additionalProperties: false,
  },
} as const;

const bulkDagRunClearSchema = {
  body: {
    type: 'object',
    properties: {
      partition_key: { anyOf: [{ type: 'string', maxLength: MAX_PARTITION_KEY_LENGTH }, { type: 'null' }] },
      partition_date_start: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      partition_date_end: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      dry_run: { type: 'boolean', default: true },
      only_failed: { type: 'boolean', default: false },
      only_new: { type: 'boolean', default: false },
      run_on_latest_version: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
      note: { anyOf: [{ type: 'string', maxLength: 1000 }, { type: 'null' }] },
      dag_runs: {
        type: 'array',
        items: {
          type: 'object',
          properties: {
            dag_run_id: { type: 'string', minLength: 1, maxLength: 250 },
            dag_id: { anyOf: [{ type: 'string', maxLength: 250 }, { type: 'null' }] },
            state: { anyOf: [{ type: 'string', enum: ['success', 'queued', 'failed'] }, { type: 'null' }] },
            note: { anyOf: [{ type: 'string', maxLength: 1000 }, { type: 'null' }] },
          },
          required: ['dag_run_id'],
          additionalProperties: false,
        },
      },
    },
    additionalProperties: false,
  },
} as const;

const clearDagRunPartitionsSchema = {
  body: {
    type: 'object',
    properties: {
      partition_key: { anyOf: [{ type: 'string', maxLength: MAX_PARTITION_KEY_LENGTH }, { type: 'null' }] },
      partition_date_start: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      partition_date_end: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      run_id: { anyOf: [{ type: 'string', maxLength: 250 }, { type: 'null' }] },
      clear_task_instances: { type: 'boolean', default: false },
      dry_run: { type: 'boolean', default: true },
    },
    additionalProperties: false,
  },
} as const;

const providerListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, default: 50 },
      offset: { type: 'integer', minimum: 0, default: 0 },
    },
    additionalProperties: false,
  },
} as const;

const triggerListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10000, default: 50 },
      offset: { type: 'integer', minimum: 0, default: 0 },
      order_by: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      kind: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      status: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      triggerer_hostname: { type: 'string' }, dag_id: { type: 'string' },
      asset_id: { type: 'integer', minimum: 1 }, scheduled_dag_id: { type: 'string' },
      teams: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
    },
    additionalProperties: false,
  },
} as const;

const eventLogListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 1, default: 50 },
      offset: { type: 'integer', minimum: 0, default: 0 },
      order_by: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      dag_id: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      task_id: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      task_instance_id: { anyOf: [{ type: 'string', format: 'uuid' }, { type: 'null' }] },
      run_id: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      map_index: { anyOf: [{ type: 'integer', minimum: -1 }, { type: 'null' }] },
      try_number: { anyOf: [{ type: 'integer', minimum: 1 }, { type: 'null' }] },
      region_id: { type: 'string', format: 'uuid' },
      region_index: { type: 'integer', minimum: -1 },
      owner: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      event: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      included_events: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      excluded_events: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      before: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      after: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      dag_id_pattern: { type: 'string' },
      task_id_pattern: { type: 'string' },
      run_id_pattern: { type: 'string' },
      owner_pattern: { type: 'string' },
      owner_display_name_pattern: { type: 'string' },
      event_pattern: { type: 'string' },
      dag_id_prefix_pattern: { type: 'string' },
      task_id_prefix_pattern: { type: 'string' },
      run_id_prefix_pattern: { type: 'string' },
      owner_prefix_pattern: { type: 'string' },
      owner_display_name_prefix_pattern: { type: 'string' },
      event_prefix_pattern: { type: 'string' },
      teams: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      cursor: { type: 'string' },
    },
    additionalProperties: false,
  },
} as const;

const eventLogPathSchema = {
  params: {
    type: 'object',
    properties: { event_log_id: { type: 'integer', minimum: 1 } },
    required: ['event_log_id'],
    additionalProperties: false,
  },
} as const;

const jobListSchema = {
  querystring: {
    type: 'object',
    properties: {
      start_date_gte: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      start_date_gt: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      start_date_lte: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      start_date_lt: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      end_date_gte: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      end_date_gt: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      end_date_lte: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      end_date_lt: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      limit: { type: 'integer', minimum: 0, default: 50 },
      offset: { type: 'integer', minimum: 0, default: 0 },
      order_by: {
        anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }],
      },
      job_state: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      dag_id: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      job_type: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      hostname: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      executor_class: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      teams: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      is_alive: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
    },
    additionalProperties: false,
  },
} as const;

const providerPathSchema = {
  params: {
    type: 'object',
    properties: {
      provider_name: { type: 'string', minLength: 1, maxLength: 250 },
    },
    required: ['provider_name'],
    additionalProperties: false,
  },
} as const;

const airflowPackageVersion = readAirflowPackageVersion();

const dagBundleListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      order_by: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      bundle_name_pattern: { type: 'string', maxLength: 2_000 },
      bundle_name_prefix_pattern: { type: 'string', maxLength: 2_000 },
    },
    additionalProperties: false,
  },
} as const;

const dagBundleFileListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
    },
    additionalProperties: false,
  },
} as const;

const dagImportErrorListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000, default: 50 },
      offset: { type: 'integer', minimum: 0, default: 0 },
      order_by: {
        anyOf: [
          { type: 'string', enum: [
            'id', '-id', 'timestamp', '-timestamp', 'filename', '-filename',
            'source_reference', '-source_reference', 'bundle_name', '-bundle_name',
            'stacktrace', '-stacktrace', 'import_error_id', '-import_error_id',
          ] },
          { type: 'array', items: { type: 'string', enum: [
            'id', '-id', 'timestamp', '-timestamp', 'filename', '-filename',
            'source_reference', '-source_reference', 'bundle_name', '-bundle_name',
            'stacktrace', '-stacktrace', 'import_error_id', '-import_error_id',
          ] } },
        ],
      },
      filename_pattern: { type: 'string', maxLength: 2_000 },
      filename_prefix_pattern: { type: 'string', maxLength: 2_000 },
      filename: { type: 'string', maxLength: 2_000 },
      bundle_name: { type: 'string', maxLength: 250 },
    },
    additionalProperties: false,
  },
} as const;

const dagWarningListSchema = {
  querystring: {
    type: 'object',
    properties: {
      dag_id: { type: 'string', maxLength: 250 },
      warning_type: {
        anyOf: [
          { type: 'string', enum: DAG_WARNING_TYPES },
          { type: 'string', maxLength: 50, pattern: '^[a-z][a-z0-9_]*:[a-z0-9_.-]+$' },
        ],
      },
      limit: { type: 'integer', minimum: 0, maximum: 10_000, default: 50 },
      offset: { type: 'integer', minimum: 0, default: 0 },
      order_by: {
        anyOf: [
          { type: 'string', enum: [
            'dag_id', '-dag_id', 'warning_type', '-warning_type', 'message', '-message', 'timestamp', '-timestamp',
          ] },
          { type: 'array', items: { type: 'string', enum: [
            'dag_id', '-dag_id', 'warning_type', '-warning_type', 'message', '-message', 'timestamp', '-timestamp',
          ] } },
        ],
      },
    },
    additionalProperties: false,
  },
} as const;

const dagVersionListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      version_number: { type: 'integer', minimum: 1 },
      bundle_name: { type: 'string' },
      bundle_version: { type: ['string', 'null'] },
      order_by: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
    },
    additionalProperties: false,
  },
} as const;

const dagSourceSchema = {
  querystring: {
    type: 'object',
    properties: { version_number: { type: 'integer', minimum: 1 } },
    additionalProperties: false,
  },
} as const;

const dagVersionDiffSchema = {
  querystring: {
    type: 'object',
    properties: {
      base_version_number: { type: 'integer', minimum: 1 },
      target_version_number: { type: 'integer', minimum: 1 },
      max_changes: { type: 'integer', minimum: 1, maximum: 5_000, default: 500 },
    },
    required: ['base_version_number', 'target_version_number'],
    additionalProperties: false,
  },
} as const;

const loopRegionQuery = {
  properties: {
    region_id: { type: 'string', minLength: 1, maxLength: 250 },
    region_index: { type: 'integer', minimum: 1 },
  },
  oneOf: [
    { not: { anyOf: [{ required: ['region_id'] }, { required: ['region_index'] }] } },
    { required: ['region_id', 'region_index'] },
  ],
} as const;

const xcomListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      map_index: { type: 'integer', minimum: -1 },
      xcom_key: { type: 'string', minLength: 1, maxLength: 512 },
      xcom_key_pattern: { type: 'string', maxLength: 2_000 },
      xcom_key_prefix_pattern: { type: 'string', maxLength: 2_000 },
      ...loopRegionQuery.properties,
    },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const xcomItemSchema = {
  querystring: {
    type: 'object',
    properties: { map_index: { type: 'integer', minimum: -1 }, ...loopRegionQuery.properties },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const xcomReadSchema = {
  querystring: {
    type: 'object',
    properties: {
      map_index: { type: 'integer', minimum: -1 },
      deserialize: { type: 'boolean' },
      stringify: { type: 'boolean' },
      ...loopRegionQuery.properties,
    },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const xcomCreateSchema = {
  body: {
    type: 'object',
    properties: {
      key: { type: 'string', minLength: 1, maxLength: 512 },
      value: {},
      map_index: { type: 'integer', minimum: -1 },
      region_id: loopRegionQuery.properties.region_id,
      region_index: loopRegionQuery.properties.region_index,
    },
    oneOf: loopRegionQuery.oneOf,
    required: ['key', 'value'],
    additionalProperties: false,
  },
} as const;

const mappedTaskInstanceListSchema = {
  querystring: {
    type: 'object',
    properties: {
      region_id: { type: 'string', format: 'uuid' },
      region_index: { type: 'integer', minimum: -1 },
      run_after_gte: { type: 'string', format: 'date-time' },
      run_after_gt: { type: 'string', format: 'date-time' },
      run_after_lte: { type: 'string', format: 'date-time' },
      run_after_lt: { type: 'string', format: 'date-time' },
      logical_date_gte: { type: 'string', format: 'date-time' },
      logical_date_gt: { type: 'string', format: 'date-time' },
      logical_date_lte: { type: 'string', format: 'date-time' },
      logical_date_lt: { type: 'string', format: 'date-time' },
      start_date_gte: { type: 'string', format: 'date-time' },
      start_date_gt: { type: 'string', format: 'date-time' },
      start_date_lte: { type: 'string', format: 'date-time' },
      start_date_lt: { type: 'string', format: 'date-time' },
      end_date_gte: { type: 'string', format: 'date-time' },
      end_date_gt: { type: 'string', format: 'date-time' },
      end_date_lte: { type: 'string', format: 'date-time' },
      end_date_lt: { type: 'string', format: 'date-time' },
      updated_at_gte: { type: 'string', format: 'date-time' },
      updated_at_gt: { type: 'string', format: 'date-time' },
      updated_at_lte: { type: 'string', format: 'date-time' },
      updated_at_lt: { type: 'string', format: 'date-time' },
      duration_gte: { type: 'number' },
      duration_gt: { type: 'number' },
      duration_lte: { type: 'number' },
      duration_lt: { type: 'number' },
      state: { type: 'array', items: { type: 'string' } },
      pool: { type: 'array', items: { type: 'string' } },
      pool_name_pattern: { type: 'string', maxLength: 2_000 },
      pool_name_prefix_pattern: { type: 'string', maxLength: 2_000 },
      queue: { type: 'array', items: { type: 'string' } },
      queue_name_pattern: { type: 'string', maxLength: 2_000 },
      queue_name_prefix_pattern: { type: 'string', maxLength: 2_000 },
      executor: { type: 'array', items: { type: 'string' } },
      version_number: { type: 'array', items: { type: 'integer', minimum: 1 } },
      try_number: { type: 'array', items: { type: 'integer', minimum: 0 } },
      operator: { type: 'array', items: { type: 'string' } },
      operator_name_pattern: { type: 'string', maxLength: 2_000 },
      operator_name_prefix_pattern: { type: 'string', maxLength: 2_000 },
      map_index: { type: 'array', items: { type: 'integer', minimum: -1 } },
      rendered_map_index_pattern: { type: 'string', maxLength: 2_000 },
      rendered_map_index_prefix_pattern: { type: 'string', maxLength: 2_000 },
      limit: { type: 'integer', minimum: 0, maximum: 10_000, default: 50 },
      offset: { type: 'integer', minimum: 0, default: 0 },
      order_by: {
        type: 'array',
        maxItems: 10,
        items: {
          type: 'string',
          pattern: '^-?(id|state|duration|start_date|end_date|map_index|try_number|logical_date|run_after|data_interval_start|data_interval_end|rendered_map_index|operator)$',
        },
      },
    },
    additionalProperties: false,
  },
} as const;

const taskInstanceListSchema = {
  querystring: {
    type: 'object',
    properties: {
      ...mappedTaskInstanceListSchema.querystring.properties,
      task_id: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      loop_id: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      iteration: { anyOf: [{ type: 'integer', minimum: 1 }, { type: 'null' }] },
      cursor: { type: 'string' },
      task_display_name_pattern: { type: 'string', maxLength: 2_000 },
      task_display_name_prefix_pattern: { type: 'string', maxLength: 2_000 },
      task_group_id: { type: 'string', minLength: 1, maxLength: 250 },
      dag_id_pattern: { type: 'string', maxLength: 2_000 },
      dag_id_prefix_pattern: { type: 'string', maxLength: 2_000 },
      run_id_pattern: { type: 'string', maxLength: 2_000 },
      run_id_prefix_pattern: { type: 'string', maxLength: 2_000 },
      teams: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      order_by: {
        anyOf: [
          { type: 'string', pattern: '^-?(id|state|duration|start_date|end_date|map_index|try_number|logical_date|run_after|data_interval_start|data_interval_end|rendered_map_index|operator)$' },
          { type: 'array', maxItems: 10, items: { type: 'string', pattern: '^-?(id|state|duration|start_date|end_date|map_index|try_number|logical_date|run_after|data_interval_start|data_interval_end|rendered_map_index|operator)$' } },
        ],
      },
    },
    additionalProperties: false,
  },
} as const;

const taskInstanceTriesSchema = {
  querystring: {
    type: 'object',
    properties: { map_index: { type: 'integer', minimum: -1 }, ...loopRegionQuery.properties },
    additionalProperties: false,
  },
} as const;

const hitlDetailsSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000, default: 50 },
      offset: { type: 'integer', minimum: 0, default: 0 },
      response_received: { type: 'boolean' },
      task_id: { type: 'string' },
      map_index: { type: 'integer', minimum: -1 },
      ...loopRegionQuery.properties,
      region_index: { type: 'integer', minimum: -1 },
      dag_id_pattern: { type: 'string', maxLength: 2_000 },
      dag_id_prefix_pattern: { type: 'string', maxLength: 2_000 },
      task_id_pattern: { type: 'string', maxLength: 2_000 },
      task_id_prefix_pattern: { type: 'string', maxLength: 2_000 },
      subject_search: { type: 'string', maxLength: 2_000 },
      body_search: { type: 'string', maxLength: 2_000 },
      state: stringOrArrayQuerySchema,
      teams: stringOrArrayQuerySchema,
      responded_by_user_id: stringOrArrayQuerySchema,
      responded_by_user_name: stringOrArrayQuerySchema,
      created_at_gte: { type: 'string' },
      created_at_gt: { type: 'string' },
      created_at_lte: { type: 'string' },
      created_at_lt: { type: 'string' },
      order_by: stringOrArrayQuerySchema,
    },
    additionalProperties: false,
  },
} as const;

const hitlDetailTaskQuerySchema = {
  querystring: {
    type: 'object',
    properties: { ...loopRegionQuery.properties },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const updateHITLDetailSchema = {
  querystring: {
    type: 'object',
    properties: { ...loopRegionQuery.properties },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
  body: {
    type: 'object',
    required: ['chosen_options'],
    properties: {
      chosen_options: { type: 'array', minItems: 1, items: { type: 'string' } },
      params_input: { type: 'object', default: {} },
      request_created_at: { type: 'string', format: 'date-time' },
    },
    additionalProperties: false,
  },
} as const;

const deleteTaskInstanceSchema = {
  querystring: {
    type: 'object',
    properties: { map_index: { type: 'integer', minimum: -1 }, ...loopRegionQuery.properties },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const taskInstanceDependenciesSchema = {
  querystring: {
    type: 'object',
    properties: { map_index: { type: 'integer', minimum: -1 }, ...loopRegionQuery.properties },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const patchTaskInstanceSchema = {
  body: {
    type: 'object',
    properties: {
      new_state: { type: 'string', enum: ['success', 'failed', 'skipped'] },
      note: { anyOf: [{ type: 'string', maxLength: 1000 }, { type: 'null' }] },
      region_id: { anyOf: [loopRegionQuery.properties.region_id, { type: 'null' }] },
      region_index: { anyOf: [loopRegionQuery.properties.region_index, { type: 'null' }] },
      include_upstream: { type: 'boolean' },
      include_downstream: { type: 'boolean' },
      include_future: { type: 'boolean' },
      include_past: { type: 'boolean' },
    },
    additionalProperties: false,
  },
  querystring: {
    type: 'object',
    properties: {
      map_index: { type: 'integer', minimum: -1 },
      update_mask: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
      ...loopRegionQuery.properties,
    },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const patchTaskGroupInstanceSchema = {
  body: patchTaskInstanceSchema.body,
  querystring: {
    type: 'object',
    properties: {
      update_mask: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
      ...loopRegionQuery.properties,
    },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const taskInstanceLogSchema = {
  querystring: {
    type: 'object',
    properties: {
      full_content: { type: 'boolean' },
      token: { type: 'string', maxLength: 64 },
      map_index: { type: 'integer', minimum: -1 },
      ...loopRegionQuery.properties,
    },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const taskInstanceExternalLogUrlSchema = {
  querystring: {
    type: 'object',
    properties: {
      map_index: { type: 'integer', minimum: -1, default: -1 },
      ...loopRegionQuery.properties,
    },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const taskInstanceExtraLinksSchema = {
  querystring: {
    type: 'object',
    properties: {
      map_index: { type: 'integer', minimum: -1, default: -1 },
      try_number: { type: 'integer', minimum: 1 },
      ...loopRegionQuery.properties,
    },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const taskWorkloadLogSchema = {
  body: {
    type: 'object',
    properties: {
      stream: { type: 'string', enum: ['stdout', 'stderr'] },
      content: { type: 'string', maxLength: 1_048_576 },
    },
    required: ['stream', 'content'],
    additionalProperties: false,
  },
} as const;

const clearTaskInstancesSchema = {
  body: {
    type: 'object',
    properties: {
      dag_run_id: { type: 'string', minLength: 1, maxLength: 250 },
      start_date: { type: 'string', format: 'date-time' },
      end_date: { type: 'string', format: 'date-time' },
      dry_run: { type: 'boolean' },
      only_failed: { type: 'boolean' },
      only_running: { type: 'boolean' },
      reset_dag_runs: { type: 'boolean' },
      task_ids: {
        type: 'array',
        minItems: 1,
        items: {
          anyOf: [
            { type: 'string', minLength: 1, maxLength: 250 },
            {
              type: 'array',
              items: [
                { type: 'string', minLength: 1, maxLength: 250 },
                { type: 'integer', minimum: -1 },
              ],
              additionalItems: false,
              minItems: 2,
              maxItems: 2,
            },
          ],
        },
      },
      task_group_id: { type: 'string', minLength: 1, maxLength: 250 },
      task_instance_ids: {
        type: 'array',
        minItems: 1,
        uniqueItems: true,
        items: { type: 'string', format: 'uuid' },
      },
      whole_expansion_ids: {
        type: 'array',
        uniqueItems: true,
        items: { type: 'string', format: 'uuid' },
      },
      include_upstream: { type: 'boolean' },
      include_downstream: { type: 'boolean' },
      include_past: { type: 'boolean' },
      include_future: { type: 'boolean' },
      include_dependent_dags: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
      prevent_running_task: { type: 'boolean' },
      keep_task_state: { type: 'boolean' },
      include_later_loop_iterations: { type: 'boolean' },
      run_on_latest_version: { type: 'boolean' },
      note: { anyOf: [{ type: 'string', maxLength: 1000 }, { type: 'null' }] },
    },
    additionalProperties: false,
  },
} as const;

const xcomUpdateSchema = {
  body: {
    type: 'object',
    properties: {
      value: {},
      map_index: { type: 'integer', minimum: -1 },
      ...loopRegionQuery.properties,
    },
    oneOf: loopRegionQuery.oneOf,
    required: ['value'],
    additionalProperties: false,
  },
} as const;

const taskStateStoreListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      map_index: { type: 'integer', minimum: -1 },
      ...loopRegionQuery.properties,
    },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const taskStateStoreItemSchema = {
  querystring: {
    type: 'object',
    properties: { map_index: { type: 'integer', minimum: -1 }, ...loopRegionQuery.properties },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const taskStateStoreClearSchema = {
  querystring: {
    type: 'object',
    properties: {
      map_index: { type: 'integer', minimum: -1 },
      all_map_indices: { type: 'boolean' },
      ...loopRegionQuery.properties,
    },
    oneOf: loopRegionQuery.oneOf,
    additionalProperties: false,
  },
} as const;

const taskStateStoreWriteSchema = {
  body: {
    type: 'object',
    properties: {
      value: {},
      expires_at: {
        anyOf: [
          { type: 'string', format: 'date-time' },
          { type: 'string', enum: ['default'] },
          { type: 'null' },
        ],
      },
    },
    required: ['value'],
    additionalProperties: false,
  },
} as const;

const taskStateStoreValueSchema = {
  body: {
    type: 'object',
    properties: { value: {} },
    required: ['value'],
    additionalProperties: false,
  },
} as const;

const taskStateStorePathSchema = {
  params: {
    type: 'object',
    properties: {
      dag_id: { type: 'string', minLength: 1, maxLength: 250 },
      dag_run_id: { type: 'string', minLength: 1, maxLength: 250 },
      task_id: { type: 'string', minLength: 1, maxLength: 250 },
      '*': { type: 'string', minLength: 1, maxLength: 512 },
    },
    required: ['dag_id', 'dag_run_id', 'task_id', '*'],
    additionalProperties: false,
  },
} as const;

const dagStatsSchema = {
  querystring: {
    type: 'object',
    properties: {
      dag_ids: {
        anyOf: [
          { type: 'string', minLength: 1, maxLength: 250 },
          { type: 'array', items: { type: 'string', minLength: 1, maxLength: 250 } },
        ],
      },
    },
    additionalProperties: true,
  },
} as const;

const dagTagListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      order_by: {
        anyOf: [
          { type: 'string', enum: ['name', '-name'] },
          { type: 'array', items: { type: 'string', enum: ['name', '-name'] } },
        ],
      },
      tag_name_pattern: { type: 'string', maxLength: 2_000 },
      tag_name_prefix_pattern: { type: 'string', maxLength: 2_000 },
    },
    additionalProperties: true,
  },
} as const;

const taskListSchema = {
  querystring: {
    type: 'object',
    properties: {
      order_by: { type: 'string', enum: ['task_id', '-task_id'] },
    },
    additionalProperties: true,
  },
} as const;

const triggerDagRunSchema = {
  body: {
    type: 'object',
    properties: {
      dag_run_id: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      logical_date: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      data_interval_start: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      data_interval_end: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      run_after: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      partition_key: { anyOf: [{ type: 'string', minLength: 1, maxLength: MAX_PARTITION_KEY_LENGTH }, { type: 'null' }] },
      conf: { anyOf: [{ type: 'object', additionalProperties: true }, { type: 'null' }] },
      note: { anyOf: [{ type: 'string', maxLength: 1000 }, { type: 'null' }] },
      bundle_version: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      drain_dag: { type: 'boolean' },
    },
    required: ['logical_date'],
    additionalProperties: false,
  },
} as const;

const patchDagRunSchema = {
  body: {
    type: 'object',
    properties: {
      note: { anyOf: [{ type: 'string', maxLength: 1000 }, { type: 'null' }] },
      state: { anyOf: [{ type: 'string', enum: ['queued', 'success', 'failed'] }, { type: 'null' }] },
    },
    additionalProperties: false,
  },
  querystring: {
    type: 'object',
    properties: {
      update_mask: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
    },
    additionalProperties: false,
  },
} as const;

const bulkDagRunEntitySchema = {
  type: 'object',
  properties: {
    dag_run_id: { type: 'string' },
    dag_id: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    state: { anyOf: [{ type: 'string', enum: ['queued', 'success', 'failed'] }, { type: 'null' }] },
    note: { anyOf: [{ type: 'string', maxLength: 1000 }, { type: 'null' }] },
  },
  required: ['dag_run_id'],
  additionalProperties: false,
} as const;

const bulkDagRunSchema = {
  body: {
    type: 'object',
    properties: {
      actions: {
        type: 'array',
        items: {
          type: 'object',
          discriminator: { propertyName: 'action' },
          oneOf: [
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'create' },
                entities: { type: 'array', items: bulkDagRunEntitySchema },
                action_on_existence: { type: 'string', enum: ['fail', 'skip', 'overwrite'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'update' },
                entities: { type: 'array', items: bulkDagRunEntitySchema },
                update_mask: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'delete' },
                entities: {
                  type: 'array',
                  items: { anyOf: [{ type: 'string' }, bulkDagRunEntitySchema] },
                },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
          ],
        },
      },
    },
    required: ['actions'],
    additionalProperties: false,
  },
} as const;

const poolListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      pool_name_pattern: { type: 'string', maxLength: 2_000 },
      pool_name_prefix_pattern: { type: 'string', maxLength: 2_000 },
      order_by: { anyOf: [
        { type: 'string', pattern: '^-?(id|pool|name)$' },
        { type: 'array', maxItems: 10, items: { type: 'string', pattern: '^-?(id|pool|name)$' } },
      ] },
    },
    additionalProperties: true,
  },
} as const;

const taskWorkloadVariableParamsSchema = {
  type: 'object',
  properties: {
    workload_id: { type: 'string', minLength: 1, maxLength: 250 },
    variable_key: { type: 'string', minLength: 1, maxLength: 250 },
  },
  required: ['workload_id', 'variable_key'],
  additionalProperties: false,
} as const;

const taskWorkloadConnectionParamsSchema = {
  type: 'object',
  properties: {
    workload_id: { type: 'string', minLength: 1, maxLength: 250 },
    conn_id: { type: 'string', minLength: 1, maxLength: 250 },
  },
  required: ['workload_id', 'conn_id'],
  additionalProperties: false,
} as const;

const variableParamsSchema = {
  params: {
    type: 'object',
    properties: {
      '*': { type: 'string', minLength: 1, maxLength: 250 },
    },
    required: ['*'],
    additionalProperties: false,
  },
} as const;

const variableListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      order_by: {
        anyOf: [
          { type: 'string', enum: ['key', '-key', 'id', '-id'] },
          { type: 'array', items: { type: 'string', enum: ['key', '-key', 'id', '-id'] } },
        ],
      },
      variable_key_pattern: { type: 'string', maxLength: 2_000 },
      variable_key_prefix_pattern: { type: 'string', maxLength: 2_000 },
    },
    additionalProperties: true,
  },
} as const;

const variableBodySchema = {
  body: {
    type: 'object',
    properties: {
      key: { type: 'string', pattern: '\\S', maxLength: 250 },
      value: {
        anyOf: [
          { type: 'null' },
          { type: 'boolean' },
          { type: 'number' },
          { type: 'string' },
          { type: 'array' },
          { type: 'object' },
        ],
      },
      description: { anyOf: [{ type: 'string', maxLength: 5_000 }, { type: 'null' }] },
      team_name: { anyOf: [{ type: 'string', maxLength: 50 }, { type: 'null' }] },
    },
    required: ['key', 'value'],
    additionalProperties: false,
  },
} as const;

const connectionParamsSchema = {
  params: {
    type: 'object',
    properties: {
      connection_id: { type: 'string', minLength: 1, maxLength: 200, pattern: '^[\\w.-]+$' },
    },
    required: ['connection_id'],
    additionalProperties: false,
  },
} as const;

const connectionListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      order_by: {
        anyOf: [
          { type: 'string', enum: [
            'conn_id', '-conn_id', 'connection_id', '-connection_id', 'conn_type', '-conn_type',
            'description', '-description', 'host', '-host', 'port', '-port', 'id', '-id',
            'team_name', '-team_name',
          ] },
          { type: 'array', items: { type: 'string', enum: [
            'conn_id', '-conn_id', 'connection_id', '-connection_id', 'conn_type', '-conn_type',
            'description', '-description', 'host', '-host', 'port', '-port', 'id', '-id',
            'team_name', '-team_name',
          ] } },
        ],
      },
      connection_id_pattern: { type: 'string', maxLength: 2_000 },
      connection_id_prefix_pattern: { type: 'string', maxLength: 2_000 },
    },
    additionalProperties: true,
  },
} as const;

const connectionBodySchema = {
  body: {
    type: 'object',
    properties: {
      connection_id: { type: 'string', minLength: 1, maxLength: 200, pattern: '^[\\w.-]+$' },
      conn_type: { type: 'string' },
      description: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      host: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      login: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      schema: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      port: { anyOf: [{ type: 'integer' }, { type: 'null' }] },
      password: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      extra: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      team_name: { anyOf: [{ type: 'string', maxLength: 50 }, { type: 'null' }] },
    },
    required: ['connection_id', 'conn_type'],
    additionalProperties: false,
  },
} as const;

const connectionTestBodySchema = {
  body: {
    ...connectionBodySchema.body,
    properties: {
      ...connectionBodySchema.body.properties,
      conn_type: { type: ['string', 'null'] },
      description: { type: ['string', 'null'] },
      host: { type: ['string', 'null'] },
      login: { type: ['string', 'null'] },
      schema: { type: ['string', 'null'] },
      port: { type: ['integer', 'null'] },
      password: { type: ['string', 'null'] },
      extra: { type: ['string', 'null'] },
      team_name: { type: ['string', 'null'], maxLength: 50 },
    },
    required: ['connection_id'],
  },
} as const;

const enqueueConnectionTestBodySchema = {
  body: {
    ...connectionBodySchema.body,
    properties: {
      ...connectionBodySchema.body.properties,
      commit_on_success: { type: 'boolean', default: false },
      executor: {
        anyOf: [
          { type: 'string', minLength: 1, maxLength: 250, pattern: '\\S' },
          { type: 'null' },
        ],
      },
      queue: { anyOf: [{ type: 'string', minLength: 1, maxLength: 250, pattern: '\\S' }, { type: 'null' }] },
    },
  },
} as const;

const bulkConnectionSchema = {
  body: {
    type: 'object',
    properties: {
      actions: {
        type: 'array',
        items: {
          type: 'object',
          discriminator: { propertyName: 'action' },
          oneOf: [
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'create' },
                entities: { type: 'array', items: connectionBodySchema.body },
                action_on_existence: { type: 'string', enum: ['fail', 'skip', 'overwrite'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'update' },
                entities: { type: 'array', items: connectionBodySchema.body },
                update_mask: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'delete' },
                entities: {
                  type: 'array',
                  items: { anyOf: [{ type: 'string' }, connectionBodySchema.body] },
                },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
          ],
        },
      },
    },
    required: ['actions'],
    additionalProperties: false,
  },
} as const;

const bulkVariableSchema = {
  body: {
    type: 'object',
    properties: {
      actions: {
        type: 'array',
        items: {
          type: 'object',
          discriminator: { propertyName: 'action' },
          oneOf: [
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'create' },
                entities: { type: 'array', items: variableBodySchema.body },
                action_on_existence: { type: 'string', enum: ['fail', 'skip', 'overwrite'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'update' },
                entities: { type: 'array', items: variableBodySchema.body },
                update_mask: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'delete' },
                entities: {
                  type: 'array',
                  items: { anyOf: [{ type: 'string' }, variableBodySchema.body] },
                },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
          ],
        },
      },
    },
    required: ['actions'],
    additionalProperties: false,
  },
} as const;

const bulkPoolEntitySchema = {
  type: 'object',
  properties: {
    name: { type: 'string', pattern: '\\S', maxLength: 256 },
    pool: { type: 'string', pattern: '\\S', maxLength: 256 },
    slots: { type: 'integer', minimum: -1 },
    description: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    include_deferred: { type: 'boolean' },
    team_name: { anyOf: [{ type: 'string', maxLength: 50 }, { type: 'null' }] },
  },
  required: ['slots'],
  oneOf: [{ required: ['name'] }, { required: ['pool'] }],
  additionalProperties: false,
} as const;

const bulkPoolSchema = {
  body: {
    type: 'object',
    properties: {
      actions: {
        type: 'array',
        items: {
          type: 'object',
          discriminator: { propertyName: 'action' },
          oneOf: [
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'create' },
                entities: { type: 'array', items: bulkPoolEntitySchema },
                action_on_existence: { type: 'string', enum: ['fail', 'skip', 'overwrite'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'update' },
                entities: { type: 'array', items: bulkPoolEntitySchema },
                update_mask: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'delete' },
                entities: {
                  type: 'array',
                  items: { anyOf: [{ type: 'string' }, bulkPoolEntitySchema] },
                },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
          ],
        },
      },
    },
    required: ['actions'],
    additionalProperties: false,
  },
} as const;

const bulkTaskInstanceEntitySchema = {
  type: 'object',
  properties: {
    task_id: { type: 'string', minLength: 1, maxLength: 250 },
    dag_id: { anyOf: [{ type: 'string', minLength: 1, maxLength: 250 }, { type: 'null' }] },
    dag_run_id: { anyOf: [{ type: 'string', minLength: 1, maxLength: 250 }, { type: 'null' }] },
    map_index: { anyOf: [{ type: 'integer', minimum: -1 }, { type: 'null' }] },
    new_state: { type: 'string', enum: ['success', 'failed', 'skipped'] },
    note: { anyOf: [{ type: 'string', maxLength: 1000 }, { type: 'null' }] },
    region_id: { anyOf: [loopRegionQuery.properties.region_id, { type: 'null' }] },
    region_index: { anyOf: [loopRegionQuery.properties.region_index, { type: 'null' }] },
    include_upstream: { type: 'boolean' },
    include_downstream: { type: 'boolean' },
    include_future: { type: 'boolean' },
    include_past: { type: 'boolean' },
  },
  required: ['task_id'],
  additionalProperties: false,
} as const;

const bulkTaskInstanceSchema = {
  body: {
    type: 'object',
    properties: {
      actions: {
        type: 'array',
        items: {
          type: 'object',
          discriminator: { propertyName: 'action' },
          oneOf: [
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'create' },
                entities: { type: 'array', items: bulkTaskInstanceEntitySchema },
                action_on_existence: { type: 'string', enum: ['fail', 'skip', 'overwrite'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'update' },
                entities: { type: 'array', items: bulkTaskInstanceEntitySchema },
                update_mask: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: {
                action: { type: 'string', const: 'delete' },
                entities: {
                  type: 'array',
                  items: { anyOf: [{ type: 'string', minLength: 1 }, bulkTaskInstanceEntitySchema] },
                },
                action_on_non_existence: { type: 'string', enum: ['fail', 'skip'] },
              },
              required: ['action', 'entities'],
              additionalProperties: false,
            },
          ],
        },
      },
    },
    required: ['actions'],
    additionalProperties: false,
  },
} as const;

const connectionUpdateQuerySchema = {
  querystring: {
    type: 'object',
    properties: {
      update_mask: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
    },
    additionalProperties: true,
  },
} as const;

const variableUpdateQuerySchema = {
  querystring: {
    type: 'object',
    properties: {
      update_mask: {
        anyOf: [
          { type: 'string' },
          { type: 'array', items: { type: 'string' } },
        ],
      },
    },
    additionalProperties: true,
  },
} as const;

const assetEventListSchema = {
  querystring: {
    type: 'object',
    properties: {
      asset_id: { type: 'integer', minimum: 1 },
      extra: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      source_dag_id: { type: 'string' },
      source_task_id: { type: 'string' },
      source_run_id: { type: 'string' },
      source_map_index: { type: 'integer' },
      source_task_instance_id: { type: 'string' },
      partition_key: { type: 'string' },
      partition_key_regexp_pattern: { type: 'string' },
      name_pattern: { type: 'string' },
      name_prefix_pattern: { type: 'string' },
      timestamp_gte: { type: 'string' },
      timestamp_gt: { type: 'string' },
      timestamp_lte: { type: 'string' },
      timestamp_lt: { type: 'string' },
      order_by: { anyOf: [{ type: 'string' }, { type: 'array', items: { type: 'string' } }] },
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
    },
    additionalProperties: true,
  },
} as const;

const assetQueuedEventSchema = {
  querystring: {
    type: 'object',
    properties: {
      before: { type: 'string', format: 'date-time' },
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
    },
    additionalProperties: true,
  },
} as const;

const assetStateStoreListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
    },
    additionalProperties: true,
  },
} as const;

const assetStateStoreWriteSchema = {
  body: {
    type: 'object',
    properties: { value: {} },
    required: ['value'],
    additionalProperties: false,
  },
} as const;

const createAssetEventSchema = {
  body: {
    type: 'object',
    properties: {
      asset_id: { type: 'integer', minimum: 1 },
      team_name: { anyOf: [{ type: 'string', minLength: 3, maxLength: 50 }, { type: 'null' }] },
      partition_key: { anyOf: [{ type: 'string', minLength: 1, maxLength: MAX_PARTITION_KEY_LENGTH }, { type: 'null' }] },
      partition_date: { anyOf: [{ type: 'string', format: 'date-time' }, { type: 'null' }] },
      extra: { anyOf: [{ type: 'object', additionalProperties: true }, { type: 'null' }] },
    },
    required: ['asset_id'],
    additionalProperties: false,
  },
} as const;

const materializeAssetSchema = {
  body: {
    type: 'object',
    properties: {
      dag_run_id: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      data_interval_start: nullableApiDateTimeSchema,
      data_interval_end: nullableApiDateTimeSchema,
      logical_date: nullableApiDateTimeSchema,
      run_after: nullableApiDateTimeSchema,
      conf: { anyOf: [{ type: 'object', additionalProperties: true }, { type: 'null' }] },
      note: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      partition_key: { anyOf: [{ type: 'string', minLength: 1, maxLength: MAX_PARTITION_KEY_LENGTH }, { type: 'null' }] },
      bundle_version: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      drain_dag: { type: 'boolean' },
    },
    additionalProperties: false,
  },
} as const;

const createPoolSchema = { body: bulkPoolEntitySchema } as const;

const updatePoolSchema = {
  ...variableUpdateQuerySchema,
  body: {
    type: 'object',
    properties: {
      pool: { type: ['string', 'null'] },
      name: { type: ['string', 'null'] },
      slots: { type: ['integer', 'null'], minimum: -1 },
      description: { type: ['string', 'null'] },
      include_deferred: { type: ['boolean', 'null'] },
      team_name: { type: ['string', 'null'], maxLength: 50 },
    },
    not: { required: ['pool', 'name'] },
    additionalProperties: false,
  },
} as const;

const backfillListSchema = {
  querystring: {
    type: 'object',
    properties: {
      dag_id: { type: 'string', minLength: 1 },
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      order_by: stringOrArrayQuerySchema,
    },
    required: ['dag_id'],
    additionalProperties: false,
  },
} as const;

const backfillDagRunListSchema = {
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 0, maximum: 10_000 },
      offset: { type: 'integer', minimum: 0 },
      order_by: stringOrArrayQuerySchema,
    },
    additionalProperties: false,
  },
} as const;

const createBackfillSchema = {
  body: {
    type: 'object',
    properties: {
      dag_id: { type: 'string', minLength: 1, maxLength: 250 },
      from_date: { type: 'string', format: 'date-time' },
      to_date: { type: 'string', format: 'date-time' },
      run_backwards: { type: 'boolean' },
      dag_run_conf: { anyOf: [{ type: 'object', additionalProperties: true }, { type: 'null' }] },
      reprocess_behavior: { type: 'string', enum: ['none', 'failed', 'completed'] },
      max_active_runs: { type: 'integer', minimum: 1 },
      run_on_latest_version: { type: 'boolean' },
      drain_dag: { type: 'boolean' },
    },
    required: ['dag_id', 'from_date', 'to_date'],
    additionalProperties: false,
  },
} as const;

export class AirflowApiServer {
  readonly app: FastifyInstance;
  readonly host: string;
  readonly port: number;
  readonly #metadataStore: MetadataStore;
  readonly #apiToken: string | undefined;
  readonly #favoriteUserId: string;
  readonly #executionApiToken: string | undefined;
  readonly #executionApiSigningKey: string | undefined;
  readonly #fileTokenSigningKey: string;
  readonly #providerDefaultConnections: readonly ConnectionInput[];
  readonly #airflowProviders: ReturnType<typeof collectAirflowProviderMetadata>;
  readonly #connectionTestProviders: ReadonlyMap<string, ConnectionTestProvider>;
  readonly #taskExtraLinkProviders: ReadonlyMap<string, TaskExtraLinkProvider>;
  readonly #externalLogUrlProvider: ExternalLogUrlProvider | undefined;
  readonly #authRedirectProvider: AuthRedirectProvider | undefined;
  readonly #authManager: AuthManager | undefined;
  readonly #airflowPlugins: ReturnType<typeof collectAirflowPlugins>['plugins'];
  readonly #pluginImportErrors: ReturnType<typeof collectAirflowPlugins>['importErrors'];
  readonly #taskWorkloadLeaseDurationMs: number;
  readonly #componentHealthThresholdMs: number;
  readonly #regexpQueryTimeoutMs: number;
  readonly #metrics: MetricRecorder;
  readonly #requestStartedAt = new WeakMap<FastifyRequest, number>();
  readonly #authorizedRequests = new WeakSet<FastifyRequest>();
  readonly #authManagerUsers = new WeakMap<FastifyRequest, AuthManagerUser>();
  readonly #teamResourceOwners = new WeakMap<FastifyRequest, Map<string, { readonly teamName: string | null | undefined }>>();
  #listenPromise: Promise<string> | null = null;

  constructor(options: AirflowApiServerOptions) {
    this.host = options.host ?? '127.0.0.1';
    this.port = options.port ?? 8080;
    this.#metadataStore = options.metadataStore;
    this.#apiToken = options.apiToken ?? process.env.AIRFLOW_TS_API_TOKEN;
    this.#favoriteUserId = this.#apiToken === undefined
      ? 'anonymous'
      : createHash('sha256').update(this.#apiToken).digest('hex');
    this.#executionApiToken = options.executionApiToken ??
      process.env.AIRFLOW_TS_EXECUTION_API_TOKEN ?? this.#apiToken;
    const configuredSigningKey = options.executionApiSigningKey ?? process.env.AIRFLOW_TS_EXECUTION_API_SIGNING_KEY;
    this.#executionApiSigningKey = configuredSigningKey ?? (this.#executionApiToken === undefined
      ? undefined
      : createHash('sha256').update(this.#executionApiToken).digest('base64url'));
    this.#fileTokenSigningKey = this.#executionApiSigningKey ?? randomBytes(32).toString('base64url');
    this.#providerDefaultConnections = collectProviderDefaultConnections(options.connectionProviders);
    this.#airflowProviders = collectAirflowProviderMetadata(options.connectionProviders);
    this.#connectionTestProviders = createConnectionTestProviderMap([
      ...(options.connectionTestProviders ?? []),
      ...collectProviderConnectionTestProviders(options.connectionProviders),
    ]);
    this.#taskExtraLinkProviders = createTaskExtraLinkProviderMap(options.taskExtraLinkProviders);
    if (options.externalLogUrlProvider !== undefined && typeof options.externalLogUrlProvider !== 'function') {
      throw new TypeError('externalLogUrlProvider must be a function.');
    }
    this.#externalLogUrlProvider = options.externalLogUrlProvider;
    if (options.authRedirectProvider !== undefined &&
        (typeof options.authRedirectProvider !== 'object' || options.authRedirectProvider === null ||
          typeof options.authRedirectProvider.getLoginUrl !== 'function' ||
          (options.authRedirectProvider.getLogoutUrl !== undefined &&
            typeof options.authRedirectProvider.getLogoutUrl !== 'function'))) {
      throw new TypeError('authRedirectProvider must provide getLoginUrl and an optional getLogoutUrl function.');
    }
    this.#authRedirectProvider = options.authRedirectProvider;
    if (options.authManager !== undefined &&
        (typeof options.authManager !== 'object' || options.authManager === null ||
          typeof options.authManager.authenticate !== 'function' ||
          typeof options.authManager.authorizeRequest !== 'function' ||
          (options.authManager.authorizeTeam !== undefined && typeof options.authManager.authorizeTeam !== 'function') ||
          (options.authManager.createAccessToken !== undefined &&
            typeof options.authManager.createAccessToken !== 'function'))) {
      throw new TypeError('authManager must provide authenticate and authorizeRequest functions.');
    }
    this.#authManager = options.authManager;
    const pluginRegistry = collectAirflowPlugins(options.airflowPlugins, options.pluginImportErrors);
    this.#airflowPlugins = pluginRegistry.plugins;
    this.#pluginImportErrors = pluginRegistry.importErrors;
    this.#taskWorkloadLeaseDurationMs = options.taskWorkloadLeaseDurationMs ?? 60_000;
    const healthThresholdFromEnvironment = process.env.AIRFLOW_TS_COMPONENT_HEALTH_THRESHOLD_MS;
    this.#componentHealthThresholdMs = options.componentHealthThresholdMs ??
      (healthThresholdFromEnvironment === undefined ? 30_000 : Number(healthThresholdFromEnvironment));
    this.#regexpQueryTimeoutMs = options.regexpQueryTimeoutMs ?? getRegexpQueryTimeoutMs();
    this.#metrics = options.metrics ?? noopMetricRecorder;

    if (this.host.length === 0) {
      throw new TypeError('API host must not be empty.');
    }
    if (!Number.isSafeInteger(this.port) || this.port < 1 || this.port > 65_535) {
      throw new RangeError('API port must be an integer from 1 through 65535.');
    }
    if (this.#apiToken !== undefined && this.#apiToken.trim().length === 0) {
      throw new TypeError('API token must not be empty.');
    }
    if (this.#executionApiToken !== undefined && this.#executionApiToken.trim().length === 0) {
      throw new TypeError('Execution API token must not be empty.');
    }
    if (configuredSigningKey !== undefined && configuredSigningKey.length < 32) {
      throw new TypeError('Execution API signing key must contain at least 32 characters.');
    }
    if (!Number.isSafeInteger(this.#taskWorkloadLeaseDurationMs) || this.#taskWorkloadLeaseDurationMs < 3_000) {
      throw new RangeError('Task workload lease duration must be at least 3000 milliseconds.');
    }
    if (!Number.isSafeInteger(this.#componentHealthThresholdMs) || this.#componentHealthThresholdMs < 1) {
      throw new RangeError('Component health threshold must be a positive safe integer in milliseconds.');
    }
    if (!Number.isSafeInteger(this.#regexpQueryTimeoutMs) || this.#regexpQueryTimeoutMs < 0 || this.#regexpQueryTimeoutMs > 2_147_483_647) {
      throw new RangeError('Regexp query timeout must be an integer from 0 through 2147483647 milliseconds.');
    }

    this.app = Fastify({
      logger: options.logger ?? true,
      routerOptions: { maxParamLength: 16_384 },
      ajv: { customOptions: { discriminator: true } },
    });
    this.#registerRoutes();
  }

  async listen(): Promise<string> {
    if (!isLoopbackHost(this.host) && this.#apiToken === undefined && this.#authManager === undefined) {
      throw new Error('Configure an API token or authManager before binding the API server to a non-loopback host.');
    }
    if (this.#listenPromise === null) {
      this.#listenPromise = this.app.listen({ host: this.host, port: this.port });
    }
    return this.#listenPromise;
  }

  async close(): Promise<void> {
    await this.app.close();
  }

  #authManagerRequestContext(request: FastifyRequest): AuthManagerRequestContext {
    const path = request.url.split('?', 1)[0] ?? '';
    return {
      method: request.method,
      path,
      url: request.url,
      route: request.routeOptions.url ?? path,
      params: request.params as Readonly<Record<string, unknown>>,
      query: request.query as Readonly<Record<string, unknown>>,
      headers: request.headers as AuthManagerRequestContext['headers'],
      ...(request.body === undefined ? {} : { body: request.body }),
    };
  }

  #getFavoriteUserId(request: FastifyRequest): string {
    const user = this.#authManagerUsers.get(request);
    return user === undefined
      ? this.#favoriteUserId
      : `auth-user-sha256:${createHash('sha256').update(user.username).digest('hex')}`;
  }

  async #canAuthorizeTeam(
    request: FastifyRequest, resource: AuthManagerTeamResource, action: AuthManagerTeamAction, teamName: string | null,
  ): Promise<boolean> {
    const user = this.#authManagerUsers.get(request);
    if (teamName === null || user === undefined) return true;
    return await this.#authManager?.authorizeTeam?.(user, {
      teamName, resource, action, request: this.#authManagerRequestContext(request),
    }) === true;
  }

  async #visibleTeamNames(
    request: FastifyRequest, resource: AuthManagerTeamResource, action: AuthManagerTeamAction = 'read',
  ): Promise<readonly string[] | undefined> {
    if (this.#authManagerUsers.get(request) === undefined) return undefined;
    if (this.#authManager?.authorizeTeam === undefined) return [];
    const teams = await this.#metadataStore.listTeams();
    const visible: string[] = [];
    for (const team of teams) {
      if (await this.#canAuthorizeTeam(request, resource, action, team)) visible.push(team);
    }
    return visible;
  }

  async #visibleDagTeams(request: FastifyRequest, action: AuthManagerTeamAction = 'read'): Promise<readonly string[] | undefined> {
    if (getAirflowConfigBoolean('core', 'multi_team') !== true) return undefined;
    return this.#visibleTeamNames(request, 'dag', action);
  }

  async #canAuthorizeDag(request: FastifyRequest, dagId: string, action: AuthManagerTeamAction): Promise<boolean> {
    if (getAirflowConfigBoolean('core', 'multi_team') !== true || this.#authManagerUsers.get(request) === undefined) return true;
    return this.#canAuthorizeTeam(request, 'dag', action, await this.#metadataStore.getDagTeamName(dagId));
  }

  async #authorizeTeamDags(request: FastifyRequest): Promise<boolean> {
    if (getAirflowConfigBoolean('core', 'multi_team') !== true || this.#authManagerUsers.get(request) === undefined) return true;
    const route = request.routeOptions.url ?? '';
    const params = request.params as Readonly<Record<string, unknown>>;
    const query = request.query as Readonly<Record<string, unknown>>;
    const body = isPlainRecord(request.body) ? request.body : undefined;
    const action: AuthManagerTeamAction = request.method === 'GET' || route.endsWith('/list') || route.endsWith('/dry_run')
      ? 'read' : request.method === 'DELETE' ? 'delete' : 'update';
    const dagIds = new Set<string>();
    const addDag = (id: unknown): void => {
      if (typeof id === 'string' && id.length > 0 && id !== '~') dagIds.add(id);
    };
    if (route.startsWith('/api/v2/dags/:dag_id') || route.startsWith('/api/v2/dagSources/:dag_id')) addDag(params.dag_id);
    if (route.startsWith('/api/v2/backfills')) {
      addDag(query.dag_id);
      addDag(body?.dag_id);
      if (typeof params.backfill_id === 'string') {
        const id = parseBackfillId(params.backfill_id);
        const backfill = id === null ? null : await this.#metadataStore.getBackfillRecord(id);
        if (backfill !== null) addDag(backfill.dagId);
      }
    }
    if (route.startsWith('/api/v2/dagBundles/:bundle_name') && typeof params.bundle_name === 'string') {
      const bundle = await this.#metadataStore.getDagBundle(params.bundle_name);
      if (bundle !== null && !await this.#canAuthorizeTeam(request, 'dag', action, bundle.teamName)) return false;
    }
    if (route.startsWith('/api/v2/importErrors/:import_error_id') && typeof params.import_error_id === 'string') {
      const id = parsePositiveInteger(params.import_error_id);
      const error = id === null ? null : await this.#metadataStore.getDagImportError(id);
      if (error !== null) {
        const bundle = await this.#metadataStore.getDagBundle(error.bundleName);
        if (bundle !== null && !await this.#canAuthorizeTeam(request, 'dag', action, bundle.teamName)) return false;
      }
    }
    const bulkIds: string[] = [];
    const addEntity = (entity: unknown): void => {
      if (isPlainRecord(entity) && typeof entity.dag_id === 'string' && entity.dag_id !== '~' && entity.dag_id.length > 0) {
        bulkIds.push(entity.dag_id);
      }
    };
    if (route.startsWith('/api/v2/dags')) {
      if (Array.isArray(body?.actions)) {
        for (const entry of body.actions) if (isPlainRecord(entry) && Array.isArray(entry.entities)) entry.entities.forEach(addEntity);
      }
      if (Array.isArray(body?.dag_runs)) body.dag_runs.forEach(addEntity);
      for (const id of bulkIds) addDag(id);
    }
    if (params.dag_id === '~') {
      const listRoute = route === '/api/v2/dags/~/dagRuns/list' || route === '/api/v2/dags/~/dagRuns/~/taskInstances/list';
      const readRoute = request.method === 'GET' && (
        route === '/api/v2/dags/:dag_id/dagVersions' || route === '/api/v2/dags/:dag_id/dagRuns' ||
        route === '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances');
      if (!listRoute && !readRoute) {
        const entities = Array.isArray(body?.actions) ? body.actions.flatMap((entry) =>
          isPlainRecord(entry) && Array.isArray(entry.entities) ? entry.entities : [])
          : Array.isArray(body?.dag_runs) ? body.dag_runs : [];
        if (entities.length === 0 || bulkIds.length !== entities.length) return false;
      }
    }
    for (const dagId of dagIds) if (!await this.#canAuthorizeDag(request, dagId, action)) return false;
    return true;
  }

  #resourceExpectation(request: FastifyRequest, resource: AuthManagerTeamResource, name: string): TeamResourceExpectation | undefined {
    if (this.#authManagerUsers.get(request) === undefined) return undefined;
    return this.#teamResourceOwners.get(request)?.get(JSON.stringify([resource, name])) ?? { teamName: undefined };
  }

  async #authorizeTeamResources(request: FastifyRequest): Promise<boolean> {
    if (this.#authManagerUsers.get(request) === undefined) return true;
    const route = request.routeOptions.url ?? '';
    const match = /^\/api\/v2\/(pools|variables|connections)(?:\/(.*))?$/.exec(route);
    if (match === null) return true;
    const resource: AuthManagerTeamResource = match[1] === 'pools' ? 'pool' : match[1] === 'variables' ? 'variable' : 'connection';
    const suffix = match[2];
    if (suffix === undefined && request.method === 'GET') return true;
    if (resource === 'connection' && suffix === 'defaults') return true;
    if (resource === 'connection' && suffix === 'enqueue-test' && request.method === 'GET') return true;
    const owners = new Map<string, { readonly teamName: string | null | undefined }>();
    this.#teamResourceOwners.set(request, owners);
    const check = async (name: unknown, operation: AuthManagerTeamAction | 'createOrUpdate',
      body?: Readonly<Record<string, unknown>>): Promise<boolean> => {
      if (typeof name !== 'string' || name.length === 0) return true;
      const teamName = await this.#metadataStore.getResourceTeamName(resource, name);
      const action = operation === 'createOrUpdate' ? teamName === undefined ? 'create' : 'update' : operation;
      owners.set(JSON.stringify([resource, name]), { teamName });
      if (teamName != null && !await this.#canAuthorizeTeam(request, resource, action, teamName)) return false;
      if (action !== 'delete' && typeof body?.team_name === 'string' &&
          !await this.#canAuthorizeTeam(request, resource, action, body.team_name)) return false;
      return true;
    };
    const bodyName = (body: Readonly<Record<string, unknown>>): unknown =>
      resource === 'pool' ? body.name ?? body.pool : resource === 'variable' ? body.key : body.connection_id;
    const body = isPlainRecord(request.body) ? request.body : undefined;
    if (suffix === undefined && request.method === 'PATCH') {
      if (!Array.isArray(body?.actions)) return true;
      for (const entry of body.actions) {
        if (!isPlainRecord(entry) || !Array.isArray(entry.entities)) continue;
        const action = entry.action === 'delete' ? 'delete' : entry.action === 'create'
          ? entry.action_on_existence === 'overwrite' ? 'createOrUpdate' : 'create' : 'update';
        for (const entity of entry.entities) {
          if (!await check(typeof entity === 'string' ? entity : isPlainRecord(entity) ? bodyName(entity) : undefined,
            action, isPlainRecord(entity) ? entity : undefined)) return false;
        }
      }
      return true;
    }
    if (suffix === undefined && request.method === 'POST') return check(body && bodyName(body), 'create', body);
    if (resource === 'connection' && (suffix === 'test' || suffix === 'enqueue-test') && request.method === 'POST') {
      const action = suffix === 'enqueue-test' && body?.commit_on_success === true ? 'createOrUpdate' : 'read';
      return check(body?.connection_id, action, body);
    }
    const params = request.params as Readonly<Record<string, unknown>>;
    const name = params.pool_name ?? params.connection_id ?? params['*'];
    const action = request.method === 'GET' ? 'read' : request.method === 'DELETE' ? 'delete' : 'update';
    return check(name, action, body);
  }

  #getTriggeringUserName(request: FastifyRequest): string | null {
    const user = this.#authManagerUsers.get(request);
    if (user === undefined) return null;
    for (const name of [user.displayName, user.username]) {
      if (name !== undefined && name.trim().length > 0 && [...name].length <= 512) return name;
    }
    return null;
  }

  async #canReadTrigger(request: FastifyRequest, trigger: TriggerInspection, logs = false): Promise<boolean> {
    const user = this.#authManagerUsers.get(request);
    if (user === undefined || this.#authManager === undefined) return true;
    const task = trigger.task_instance;
    if (task === null) {
      const asset = trigger.asset_watchers[0];
      if (asset === undefined) {
        const callback = trigger.callback;
        if (callback?.dag_id == null || callback.dag_run_id == null) return false;
        if (!await this.#canAuthorizeDag(request, callback.dag_id, 'read')) return false;
        const path = `/api/v2/dags/${encodeURIComponent(callback.dag_id)}/dagRuns/${encodeURIComponent(callback.dag_run_id)}`;
        return this.#authManager.authorizeRequest(user, {
          ...this.#authManagerRequestContext(request), method: 'GET', path, url: path,
          route: '/api/v2/dags/:dag_id/dagRuns/:dag_run_id',
          params: { dag_id: callback.dag_id, dag_run_id: callback.dag_run_id }, query: {},
        });
      }
      const path = `/api/v2/assets/${asset.asset_id}`;
      return this.#authManager.authorizeRequest(user, {
        ...this.#authManagerRequestContext(request), method: 'GET', path, url: path,
        route: '/api/v2/assets/:asset_id', params: { asset_id: String(asset.asset_id) }, query: {},
      });
    }
    if (!await this.#canAuthorizeDag(request, task.dag_id, 'read')) return false;
    const params = { dag_id: task.dag_id, dag_run_id: task.dag_run_id, task_id: task.task_id };
    const base = `/api/v2/dags/${encodeURIComponent(task.dag_id)}/dagRuns/${encodeURIComponent(task.dag_run_id)}` +
      `/taskInstances/${encodeURIComponent(task.task_id)}`;
    const route = '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id';
    const context = this.#authManagerRequestContext(request);
    const allowed = await this.#authManager.authorizeRequest(user, {
      ...context, method: 'GET', path: base, url: base, route, params,
      query: { map_index: task.map_index },
    });
    if (!allowed || !logs) return allowed;
    const logPath = `${base}/logs/${task.try_number}`;
    return this.#authManager.authorizeRequest(user, {
      ...context, method: 'GET', path: logPath, url: logPath, route: route + '/logs/:try_number',
      params: { ...params, try_number: String(task.try_number) }, query: { map_index: task.map_index },
    });
  }

  async #canReadTriggerDag(request: FastifyRequest, dagId: string): Promise<boolean> {
    const user = this.#authManagerUsers.get(request);
    if (user === undefined || this.#authManager === undefined) return true;
    if (!await this.#canAuthorizeDag(request, dagId, 'read')) return false;
    const path = `/api/v2/dags/${encodeURIComponent(dagId)}`;
    return this.#authManager.authorizeRequest(user, {
      ...this.#authManagerRequestContext(request), method: 'GET', path, url: path,
      route: '/api/v2/dags/:dag_id', params: { dag_id: dagId }, query: {},
    });
  }

  async #canDrainDag(request: FastifyRequest, dagId: string): Promise<boolean> {
    const user = this.#authManagerUsers.get(request);
    if (user === undefined || this.#authManager === undefined) return true;
    if (!await this.#canAuthorizeDag(request, dagId, 'update')) return false;
    const path = `/api/v2/dags/${encodeURIComponent(dagId)}`;
    return this.#authManager.authorizeRequest(user, {
      ...this.#authManagerRequestContext(request), method: 'PATCH', path, url: path,
      route: '/api/v2/dags/:dag_id', params: { dag_id: dagId }, query: {}, body: { scheduling_state: 'draining' },
    });
  }

  async #canClearDependentDag(request: FastifyRequest, dagId: string): Promise<boolean> {
    const user = this.#authManagerUsers.get(request);
    if (user === undefined || this.#authManager === undefined) return true;
    if (!await this.#canAuthorizeDag(request, dagId, 'update')) return false;
    const path = `/api/v2/dags/${encodeURIComponent(dagId)}/clearTaskInstances`;
    return this.#authManager.authorizeRequest(user, {
      ...this.#authManagerRequestContext(request), method: 'POST', path, url: path,
      route: '/api/v2/dags/:dag_id/clearTaskInstances', params: { dag_id: dagId }, query: {}, body: {},
    });
  }

  async #serializeVisibleTrigger(request: FastifyRequest, trigger: TriggerInspection) {
    const { internal: _internal, ...detail } = trigger;
    const watchers = await Promise.all(detail.asset_watchers.map(async (watcher) => ({ ...watcher,
      scheduled_dag_ids: (await Promise.all(watcher.scheduled_dag_ids.map(async (id) =>
        await this.#canReadTriggerDag(request, id) ? id : null))).filter((id): id is string => id !== null),
    })));
    return { ...detail, asset_watchers: watchers };
  }

  async #listVisibleTriggers(request: FastifyRequest, options: TriggerInspectionOptions) {
    const user = this.#authManagerUsers.get(request);
    if (user === undefined || this.#authManager === undefined) {
      return listTriggerInspections(this.#metadataStore.db, options);
    }
    const visible: TriggerInspection[] = [];
    let offset = 0;
    const now = new Date();
    while (true) {
      const page = await listTriggerInspections(this.#metadataStore.db, { ...options, limit: 500, offset, now });
      for (const trigger of page.items) {
        if (await this.#canReadTrigger(request, trigger) &&
            (options.scheduledDagId === undefined || await this.#canReadTriggerDag(request, options.scheduledDagId))) {
          visible.push(trigger);
        }
      }
      offset += page.items.length;
      if (offset >= page.totalEntries || page.items.length === 0) break;
    }
    const start = options.offset ?? 0;
    return { items: visible.slice(start, start + (options.limit ?? 50)), totalEntries: visible.length };
  }

  #registerRoutes(): void {
    this.app.addHook('onRequest', async (request, reply) => {
      this.#requestStartedAt.set(request, performance.now());
      const requestPath = request.url.split('?', 1)[0] ?? '';
      if (requestPath.startsWith('/api/v2/execution/workloads')) {
        return;
      }
      if (isPublicApiRequest(request.method, requestPath)) {
        this.#authorizedRequests.add(request);
        return;
      }
      if (this.#apiToken !== undefined && hasBearerToken(request.headers.authorization, this.#apiToken)) {
        this.#authorizedRequests.add(request);
        return;
      }
      if (this.#authManager === undefined) {
        if (this.#apiToken === undefined) {
          this.#authorizedRequests.add(request);
          return;
        }
        return reply.code(401).send({ detail: 'Not authenticated' });
      }
      const user = await this.#authManager.authenticate(this.#authManagerRequestContext(request));
      if (!isAuthManagerUser(user)) {
        return reply.code(401).send({ detail: 'Not authenticated' });
      }
      this.#authManagerUsers.set(request, user);
    });
    this.app.addHook('preValidation', async (request, reply) => {
      const requestPath = request.url.split('?', 1)[0] ?? '';
      if (requestPath.startsWith('/api/v2/execution/workloads') ||
          isPublicApiRequest(request.method, requestPath) ||
          this.#authorizedRequests.has(request)) {
        return;
      }
      const user = this.#authManagerUsers.get(request);
      if (user === undefined || this.#authManager === undefined) {
        return reply.code(401).send({ detail: 'Not authenticated' });
      }
      if (await this.#authManager.authorizeRequest(user, this.#authManagerRequestContext(request)) !== true) {
        return reply.code(403).send({ detail: 'Not authorized' });
      }
      this.#authorizedRequests.add(request);
    });
    this.app.addHook('preHandler', async (request, reply) => {
      if (!await this.#authorizeTeamResources(request) || !await this.#authorizeTeamDags(request)) {
        return reply.code(403).send({ detail: 'Not authorized' });
      }
    });
    this.app.addHook('onResponse', async (request, reply) => {
      const attributes = {
        component: 'api_server',
        'http.request.method': request.method,
        'http.route': request.routeOptions.url ?? 'unmatched',
        'http.response.status_code': reply.statusCode,
      };
      this.#metrics.increment('api_server.requests', 1, attributes);
      const startedAt = this.#requestStartedAt.get(request);
      if (startedAt !== undefined) {
        this.#metrics.timing('api_server.request_duration', performance.now() - startedAt, attributes);
      }
      if (!this.#authorizedRequests.has(request) || !isAuditableApiMutation(request)) {
        return;
      }
      const authenticatedUser = this.#authManagerUsers.get(request);
      const favoriteUserId = this.#getFavoriteUserId(request);
      const owner = authenticatedUser === undefined
        ? this.#favoriteUserId === 'anonymous' ? 'anonymous' : `api-token-sha256:${this.#favoriteUserId}`
        : `auth-user:${favoriteUserId}`;
      const ownerDisplayName = authenticatedUser === undefined
        ? this.#favoriteUserId === 'anonymous' ? null : `API token ${this.#favoriteUserId.slice(0, 12)}`
        : authenticatedUser.displayName ?? authenticatedUser.username;
      try {
        let event = createApiActionEventLog(request, reply, owner, ownerDisplayName);
        if (event !== null) {
          if (event.dagId !== undefined && event.dagId !== null &&
            event.runId !== undefined && event.runId !== null &&
            event.taskId !== undefined && event.taskId !== null &&
            event.mapIndex !== undefined && event.mapIndex !== null) {
            const taskInstanceId = await this.#metadataStore.getTaskInstanceEventId({
              dagId: event.dagId,
              runId: event.runId,
              taskId: event.taskId,
              mapIndex: event.mapIndex,
              regionId: requestAuditString(request, 'region_id'),
              regionIndex: requestAuditInteger(request, 'region_index'),
            });
            event = { ...event, taskInstanceId };
          }
          await this.#metadataStore.appendEventLog(event);
        }
      } catch (error) {
        request.log.warn({ err: error }, 'Could not persist API event log.');
      }
    });

    this.app.post<{ Body: TaskWorkloadPayloadChunkBody }>(
      '/api/v2/execution/payload-chunks',
      {
        bodyLimit: 10 * 1024 * 1024,
        schema: {
          body: {
            type: 'object',
            properties: {
              upload_id: { type: 'string', pattern: '^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$' },
              chunk_index: { type: 'integer', minimum: 0, maximum: 2_147_483_646 },
              chunk_count: { type: 'integer', minimum: 1, maximum: 2_147_483_647 },
              payload_sha256: { type: 'string', pattern: '^[0-9a-f]{64}$' },
              payload_chunk: { type: 'string', minLength: 1, maxLength: 8 * 1024 * 1024 },
            },
            required: ['upload_id', 'chunk_index', 'chunk_count', 'payload_sha256', 'payload_chunk'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#apiToken !== undefined && !hasBearerToken(request.headers.authorization, this.#apiToken)) {
          return reply.code(401).send({ detail: 'Not authenticated' });
        }
        const result = await this.#metadataStore.stageTaskWorkloadInputPayloadChunk(
          request.body.upload_id,
          request.body.chunk_index,
          request.body.chunk_count,
          request.body.payload_sha256,
          request.body.payload_chunk,
        );
        return result === 'written'
          ? reply.code(204).send()
          : reply.code(400).send({ detail: 'Payload chunk conflicts with an existing upload.' });
      },
    );

    this.app.post<{ Body: TaskWorkloadInput }>(
      '/api/v2/execution/workloads',
      {
        bodyLimit: 16 * 1024 * 1024,
        schema: {
          body: {
            type: 'object',
            properties: {
              workloadId: { type: 'string', minLength: 1, maxLength: 250 },
              executionLease: { type: 'string', minLength: 1, maxLength: 250 },
              dagId: { type: 'string', minLength: 1, maxLength: 250 },
              runId: { type: 'string', minLength: 1, maxLength: 250 },
              taskId: { type: 'string', minLength: 1, maxLength: 250 },
              executor: { type: 'string', minLength: 1, maxLength: 250, pattern: '\\S', default: 'LocalExecutor' },
              queue: { type: 'string', minLength: 1, maxLength: 250, pattern: '\\S', default: 'default' },
              mapIndex: { type: 'integer', minimum: -1 },
              regionId: { type: 'string', minLength: 1, maxLength: 250 },
              regionIndex: { type: 'integer', minimum: 1 },
              tryNumber: { type: 'integer', minimum: 1 },
              bundleName: { type: 'string', minLength: 1, maxLength: 250 },
              bundleVersion: { type: 'string', pattern: '^[a-f0-9]{64}$' },
              payload: { type: 'string' },
              payloadUploadId: { type: 'string', pattern: '^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$' },
              payloadChunkCount: { type: 'integer', minimum: 1, maximum: 2_147_483_647 },
              payloadSha256: { type: 'string', pattern: '^[0-9a-f]{64}$' },
            },
            required: [
              'workloadId', 'dagId', 'runId', 'taskId', 'mapIndex', 'tryNumber',
              'bundleName', 'bundleVersion', 'payload',
            ],
            allOf: [
              {
                oneOf: [
                  {
                    properties: { payload: { type: 'string', minLength: 1 } },
                    not: { anyOf: [
                      { required: ['payloadUploadId'] },
                      { required: ['payloadChunkCount'] },
                      { required: ['payloadSha256'] },
                    ] },
                  },
                  {
                    properties: {
                      payload: { type: 'string', const: '' },
                      payloadUploadId: { type: 'string' },
                      payloadChunkCount: { type: 'integer' },
                      payloadSha256: { type: 'string' },
                    },
                    required: ['payloadUploadId', 'payloadChunkCount', 'payloadSha256'],
                  },
                ],
              },
            ],
            oneOf: [
              { not: { anyOf: [{ required: ['regionId'] }, { required: ['regionIndex'] }] } },
              { required: ['regionId', 'regionIndex'] },
            ],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#apiToken !== undefined && !hasBearerToken(request.headers.authorization, this.#apiToken)) {
          return reply.code(401).send({ detail: 'Not authenticated' });
        }
        try {
          const workload = await this.#metadataStore.enqueueTaskWorkload(request.body);
          return reply.code(202).send({ workloadId: workload.workloadId, state: workload.state });
        } catch (error) {
          if (error instanceof DagRunLeaseLostError) {
            return reply.code(409).send({ code: 'dag_run_lease_lost', detail: error.message });
          }
          if (error instanceof TaskWorkloadConflictError) {
            return reply.code(409).send({ detail: error.message });
          }
          if (error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Params: TaskWorkloadPath }>(
      '/api/v2/execution/workloads/:workload_id',
      async (request, reply) => {
        if (this.#apiToken !== undefined && !hasBearerToken(request.headers.authorization, this.#apiToken)) {
          return reply.code(401).send({ detail: 'Not authenticated' });
        }
        const workload = await this.#metadataStore.getTaskWorkload(request.params.workload_id);
        return workload === null
          ? reply.code(404).send({ detail: 'Task workload not found.' })
          : reply.send({
              workloadId: workload.workloadId,
              state: workload.state,
              resultPayload: workload.resultPayload,
              resultUploadId: workload.resultUploadId,
              resultChunkCount: workload.resultChunkCount,
              resultPayloadSha256: workload.resultPayloadSha256,
              updatedAt: workload.updatedAt,
              finishedAt: workload.finishedAt,
            });
      },
    );

    this.app.get<{ Params: TaskWorkloadResultChunkPath }>(
      '/api/v2/execution/workloads/:workload_id/payload/chunks/:chunk_index',
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        if (!/^(?:0|[1-9][0-9]*)$/.test(request.params.chunk_index)) {
          return reply.code(400).send({ detail: 'Payload chunk index must be a non-negative integer.' });
        }
        const chunkIndex = Number(request.params.chunk_index);
        if (!Number.isSafeInteger(chunkIndex)) {
          return reply.code(400).send({ detail: 'Payload chunk index must be a safe integer.' });
        }
        if (await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now) === null) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        const chunk = await this.#metadataStore.getTaskWorkloadInputPayloadChunk(
          claims.workloadId,
          claims.workerId,
          chunkIndex,
          now,
        );
        return chunk === null
          ? reply.code(404).send({ detail: 'Task workload input payload chunk not found.' })
          : reply.send(chunk);
      },
    );

    this.app.get<{ Params: TaskWorkloadResultChunkPath }>(
      '/api/v2/execution/workloads/:workload_id/result/chunks/:chunk_index',
      async (request, reply) => {
        if (this.#apiToken !== undefined && !hasBearerToken(request.headers.authorization, this.#apiToken)) {
          return reply.code(401).send({ detail: 'Not authenticated' });
        }
        if (!/^(?:0|[1-9][0-9]*)$/.test(request.params.chunk_index)) {
          return reply.code(400).send({ detail: 'Result chunk index must be a non-negative integer.' });
        }
        const chunkIndex = Number(request.params.chunk_index);
        if (!Number.isSafeInteger(chunkIndex)) {
          return reply.code(400).send({ detail: 'Result chunk index must be a safe integer.' });
        }
        const chunk = await this.#metadataStore.getTaskWorkloadResultChunk(
          request.params.workload_id,
          chunkIndex,
        );
        return chunk === null
          ? reply.code(404).send({ detail: 'Task workload result chunk not found.' })
          : reply.send(chunk);
      },
    );

    this.app.post<{ Params: TaskWorkloadPath; Body: TaskWorkloadInput | undefined }>(
      '/api/v2/execution/workloads/:workload_id/cancel',
      { bodyLimit: 16 * 1024 * 1024 },
      async (request, reply) => {
        if (this.#apiToken !== undefined && !hasBearerToken(request.headers.authorization, this.#apiToken)) {
          return reply.code(401).send({ detail: 'Not authenticated' });
        }
        try {
          const state = await this.#metadataStore.cancelTaskWorkload(request.params.workload_id, request.body);
          return state === null
            ? reply.code(404).send({ detail: 'Task workload not found.' })
            : reply.send({ state });
        } catch (error) {
          if (error instanceof TaskWorkloadConflictError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.post<{ Body: ClaimTaskWorkloadBody }>(
      '/api/v2/execution/workloads/claim',
      {
        schema: {
          body: {
            type: 'object',
            properties: {
              worker_id: { type: 'string', minLength: 1, maxLength: 250 },
              executor: { type: 'string', minLength: 1, maxLength: 250, pattern: '\\S', default: 'LocalExecutor' },
              queue: { type: 'string', minLength: 1, maxLength: 250, pattern: '\\S', default: 'default' },
            },
            required: ['worker_id'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiToken === undefined || this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API worker credentials are not configured.' });
        }
        if (!hasBearerToken(request.headers.authorization, this.#executionApiToken)) {
          return reply.code(401).send({ detail: 'Not authenticated' });
        }
        const now = new Date();
        const leaseExpiresAt = new Date(now.getTime() + this.#taskWorkloadLeaseDurationMs);
        const leaseOwner = createExecutionLeaseOwner(request.body.worker_id);
        const workload = await this.#metadataStore.claimNextTaskWorkload(
          leaseOwner,
          request.body.queue ?? 'default',
          now,
          leaseExpiresAt,
          request.body.executor ?? 'LocalExecutor',
        );
        if (workload === null) {
          return reply.code(204).send();
        }
        const bundle = await this.#metadataStore.getDagBundleSnapshot(workload.bundleName, workload.bundleVersion);
        if (bundle === null) {
          return reply.code(503).send({ detail: 'The pinned DAG bundle is not available.' });
        }
        const leaseToken = createTaskWorkloadLeaseToken(
          workload.workloadId,
          leaseOwner,
          leaseExpiresAt,
          this.#executionApiSigningKey,
        );
        const teamName = getAirflowConfigBoolean('core', 'multi_team') === true
          ? await this.#metadataStore.getDagTeamName(workload.dagId).catch(() => null) : null;
        return reply.send({
          workload,
          bundle,
          ...(teamName === null ? {} : { teamName }),
          leaseToken,
          leaseDurationMs: this.#taskWorkloadLeaseDurationMs,
        });
      },
    );

    this.app.post<{ Body: ClaimConnectionTestBody }>(
      '/api/v2/execution/workloads/connection-tests/claim',
      {
        schema: {
          body: {
            type: 'object',
            properties: {
              worker_id: { type: 'string', minLength: 1, maxLength: 250 },
              executor: { type: 'string', minLength: 1, maxLength: 250, pattern: '\\S', default: 'LocalExecutor' },
              queue: { type: 'string', minLength: 1, maxLength: 250, pattern: '\\S', default: 'default' },
            },
            required: ['worker_id'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiToken === undefined || this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API worker credentials are not configured.' });
        }
        if (!hasBearerToken(request.headers.authorization, this.#executionApiToken)) {
          return reply.code(401).send({ detail: 'Not authenticated' });
        }
        const now = new Date();
        await this.#metadataStore.expireConnectionTestRequests(now);
        const leaseExpiresAt = new Date(now.getTime() + this.#taskWorkloadLeaseDurationMs);
        const leaseOwner = createExecutionLeaseOwner(request.body.worker_id);
        const requestRecord = await this.#metadataStore.claimNextConnectionTestRequest(
          leaseOwner,
          request.body.queue ?? 'default',
          now,
          leaseExpiresAt,
          request.body.executor ?? 'LocalExecutor',
        );
        if (requestRecord === null) {
          return reply.code(204).send();
        }
        const leaseToken = createConnectionTestLeaseToken(
          requestRecord.requestId,
          leaseOwner,
          leaseExpiresAt,
          this.#executionApiSigningKey,
        );
        return reply.send({
          connectionTest: requestRecord,
          leaseToken,
          leaseDurationMs: this.#taskWorkloadLeaseDurationMs,
        });
      },
    );

    this.app.post<{ Params: { readonly request_id: string } }>(
      '/api/v2/execution/workloads/connection-tests/:request_id/heartbeat',
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyConnectionTestLeaseToken(
          request.headers.authorization, request.params.request_id, this.#executionApiSigningKey, now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Connection test lease is not authenticated.' });
        }
        const leaseExpiresAt = new Date(now.getTime() + this.#taskWorkloadLeaseDurationMs);
        const renewed = await this.#metadataStore.renewConnectionTestLease(
          claims.requestId,
          claims.workerId,
          now,
          leaseExpiresAt,
        );
        if (!renewed) {
          return reply.code(409).send({ detail: 'Connection test lease is no longer active.' });
        }
        return reply.send({
          leaseExpiresAt,
          leaseToken: createConnectionTestLeaseToken(
            claims.requestId,
            claims.workerId,
            leaseExpiresAt,
            this.#executionApiSigningKey,
          ),
        });
      },
    );

    this.app.post<{ Params: { readonly request_id: string } }>(
      '/api/v2/execution/workloads/connection-tests/:request_id/release',
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyConnectionTestLeaseToken(
          request.headers.authorization, request.params.request_id, this.#executionApiSigningKey, now,
        );
        if (claims === null) return reply.code(401).send({ detail: 'Connection test lease is not authenticated.' });
        return await this.#metadataStore.releaseConnectionTestLease(claims.requestId, claims.workerId, now)
          ? reply.code(204).send()
          : reply.code(409).send({ detail: 'Connection test lease is no longer active.' });
      },
    );

    this.app.post<{
      Params: { readonly request_id: string };
      Body: { readonly status: boolean; readonly message: string };
    }>(
      '/api/v2/execution/workloads/connection-tests/:request_id/result',
      {
        schema: {
          params: {
            type: 'object',
            properties: { request_id: { type: 'string', minLength: 1, maxLength: 250 } },
            required: ['request_id'],
            additionalProperties: false,
          },
          body: {
            type: 'object',
            properties: {
              status: { type: 'boolean' },
              message: { type: 'string', maxLength: 20_000 },
            },
            required: ['status', 'message'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyConnectionTestLeaseToken(
          request.headers.authorization,
          request.params.request_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Connection test lease is not authenticated.' });
        }
        const finished = await this.#metadataStore.finishConnectionTestRequest(
          claims.requestId,
          claims.workerId,
          request.body,
          now,
        );
        return finished
          ? reply.code(204).send()
          : reply.code(409).send({ detail: 'Connection test lease is no longer active.' });
      },
    );

    this.app.post<{ Params: TaskWorkloadPath }>(
      '/api/v2/execution/workloads/:workload_id/heartbeat',
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const leaseExpiresAt = new Date(now.getTime() + this.#taskWorkloadLeaseDurationMs);
        const renewed = await this.#metadataStore.renewTaskWorkloadLease(
          claims.workloadId,
          claims.workerId,
          now,
          leaseExpiresAt,
        );
        if (!renewed) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        return reply.send({
          leaseExpiresAt,
          cancelRequested: (await this.#metadataStore.getTaskWorkload(claims.workloadId))?.state === 'cancelling',
          leaseToken: createTaskWorkloadLeaseToken(
            claims.workloadId,
            claims.workerId,
            leaseExpiresAt,
            this.#executionApiSigningKey,
          ),
        });
      },
    );

    this.app.post<{ Params: TaskWorkloadPath; Body: ExternalTaskStateQuery }>(
      '/api/v2/execution/workloads/:workload_id/external-task-states',
      {
        schema: {
          body: {
            type: 'object',
            properties: {
              dagId: { type: 'string', minLength: 1, maxLength: 250 },
              logicalDates: {
                type: 'array', minItems: 1, maxItems: 500, items: { type: 'string', maxLength: 64 },
              },
              taskIds: {
                type: 'array', maxItems: 1000, items: { type: 'string', minLength: 1, maxLength: 250 },
              },
              taskGroupId: { type: 'string', minLength: 1, maxLength: 250 },
            },
            required: ['dagId', 'logicalDates'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization, request.params.workload_id, this.#executionApiSigningKey, now,
        );
        if (claims === null) return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        const scope = await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now);
        if (scope === null) return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        let query: ExternalTaskStateQuery;
        try {
          query = normalizeExternalTaskStateQuery(request.body);
        } catch (error) {
          return reply.code(400).send({ detail: error instanceof Error ? error.message : 'Invalid external task query.' });
        }
        return reply.send(await this.#metadataStore.getExternalTaskStates(query));
      },
    );

    this.app.post<{ Params: TaskWorkloadPath; Body: unknown }>(
      '/api/v2/execution/workloads/:workload_id/trigger-dag-run',
      { bodyLimit: 16 * 1024 * 1024 },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization, request.params.workload_id, this.#executionApiSigningKey, now,
        );
        if (claims === null) return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        const scope = await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now);
        if (scope === null) return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        try {
          return reply.send(await triggerDagRun(this.#metadataStore, normalizeTriggerDagRunRequest(request.body), {
            dagId: scope.dagId, runId: scope.runId, workloadId: claims.workloadId, workerId: claims.workerId,
          }));
        } catch (error) {
          if (error instanceof TriggerDagRunError) return reply.code(error.statusCode).send({ detail: error.message });
          if (error instanceof DagRunLeaseLostError) return reply.code(409).send({ detail: error.message });
          if (error instanceof TriggerDagPausedError) return reply.code(409).send({ detail: error.message });
          if (error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.post<{ Params: TaskWorkloadPath; Body: unknown }>(
      '/api/v2/execution/workloads/:workload_id/dag-run-state',
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization, request.params.workload_id, this.#executionApiSigningKey, now,
        );
        if (claims === null) return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        const scope = await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now);
        if (scope === null) return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        let identity;
        try {
          identity = normalizeDagRunIdentity(request.body);
        } catch (error) {
          return reply.code(400).send({ detail: error instanceof Error ? error.message : 'Invalid DAG run identity.' });
        }
        const run = await this.#metadataStore.getDagRun(identity.dagId, identity.runId);
        return reply.send({ state: run?.state ?? null });
      },
    );

    this.app.get<{ Params: TaskWorkloadPath; Querystring: ExecutionXComReadQuery }>(
      '/api/v2/execution/workloads/:workload_id/xcom',
      {
        schema: {
          querystring: {
            type: 'object',
            properties: {
              task_id: { type: 'string', minLength: 1, maxLength: 250 },
              key: { type: 'string', minLength: 1, maxLength: 512 },
            },
            required: ['task_id', 'key'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const workloadScope = await this.#metadataStore.getActiveTaskWorkloadScope(
          claims.workloadId,
          claims.workerId,
          now,
        );
        if (workloadScope === null) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        const entries = await this.#metadataStore.listTaskXComValues(
          workloadScope.dagId,
          workloadScope.runId,
          request.query.task_id,
          request.query.key,
        );
        return reply.send({ entries });
      },
    );

    this.app.get<{ Params: TaskWorkloadPath; Querystring: ExecutionXComValueQuery }>(
      '/api/v2/execution/workloads/:workload_id/xcom/value',
      {
        schema: {
          querystring: {
            type: 'object',
            properties: {
              dag_id: { type: 'string', minLength: 1, maxLength: 250 },
              run_id: { type: 'string', minLength: 1, maxLength: 250 },
              task_id: { type: 'string', minLength: 1, maxLength: 250 },
              key: { type: 'string', minLength: 1, maxLength: 512 },
              map_index: { type: 'integer', minimum: -1 },
              include_prior_dates: { type: 'boolean' },
              ...loopRegionQuery.properties,
            },
            oneOf: loopRegionQuery.oneOf,
            required: ['dag_id', 'run_id', 'task_id', 'key'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const workloadScope = await this.#metadataStore.getActiveTaskWorkloadScope(
          claims.workloadId,
          claims.workerId,
          now,
        );
        if (workloadScope === null) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        try {
          const value = await this.#metadataStore.getTaskClientXCom({
            dagId: request.query.dag_id,
            runId: request.query.run_id,
            taskId: request.query.task_id,
            key: request.query.key,
            mapIndex: request.query.map_index ?? null,
            regionId: request.query.region_id ?? null,
            regionIndex: request.query.region_index ?? null,
            includePriorDates: request.query.include_prior_dates ?? false,
          }, workloadScope.dagId);
          return reply.send({ value });
        } catch (error) {
          if (error instanceof TeamXComAccessError) return reply.code(403).send({ detail: error.message });
          throw error;
        }
      },
    );

    this.app.post<{ Params: TaskWorkloadPath; Body: ExecutionXComWriteBody }>(
      '/api/v2/execution/workloads/:workload_id/xcom',
      {
        bodyLimit: 16 * 1024 * 1024,
        schema: {
          body: {
            type: 'object',
            properties: {
              key: { type: 'string', minLength: 1, maxLength: 512 },
              value_payload: { type: 'string', minLength: 1 },
              value_upload_id: { type: 'string', pattern: '^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$' },
              dag_id: { type: 'string', minLength: 1, maxLength: 250 },
              run_id: { type: 'string', minLength: 1, maxLength: 250 },
              task_id: { type: 'string', minLength: 1, maxLength: 250 },
              map_index: { type: 'integer', minimum: -1 },
              region_id: loopRegionQuery.properties.region_id,
              region_index: loopRegionQuery.properties.region_index,
            },
            required: ['key'],
            allOf: [
              {
                oneOf: [
                  { required: ['value_payload'], not: { required: ['value_upload_id'] } },
                  { required: ['value_upload_id'], not: { required: ['value_payload'] } },
                ],
              },
              { oneOf: loopRegionQuery.oneOf },
            ],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const payloadUploadId = request.body.value_upload_id;
        let value: unknown;
        if (payloadUploadId !== undefined) {
          const decoded = await this.#metadataStore.decodeTaskWorkloadPayloadUpload(
            claims.workloadId,
            claims.workerId,
            payloadUploadId,
            now,
          );
          if (decoded === null) {
            return reply.code(400).send({ detail: 'XCom value payload upload is incomplete or invalid.' });
          }
          value = decoded.value;
        } else {
          try {
            value = decodeExecutionPayload(request.body.value_payload!);
          } catch {
            return reply.code(400).send({ detail: 'XCom value payload is invalid.' });
          }
        }
        const hasTarget = request.body.dag_id !== undefined ||
          request.body.run_id !== undefined ||
          request.body.task_id !== undefined ||
          request.body.map_index !== undefined ||
          request.body.region_id !== undefined ||
          request.body.region_index !== undefined;
        let target: {
          dagId: string;
          runId: string;
          taskId: string;
          mapIndex: number;
          regionId?: string | null;
          regionIndex?: number | null;
        } | undefined;
        if (hasTarget) {
          if (request.body.dag_id === undefined || request.body.run_id === undefined || request.body.task_id === undefined) {
            return reply.code(400).send({ detail: 'XCom target requires dag_id, run_id, and task_id.' });
          }
          const workload = await this.#metadataStore.getTaskWorkload(claims.workloadId);
          if (workload === null) {
            return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
          }
          target = {
            dagId: request.body.dag_id,
            runId: request.body.run_id,
            taskId: request.body.task_id,
            mapIndex: request.body.map_index ?? workload.mapIndex,
            regionId: request.body.region_id ?? null,
            regionIndex: request.body.region_index ?? null,
          };
        }
        const writtenAt = new Date();
        if (verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          writtenAt,
        ) === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        let writeResult;
        try {
          writeResult = await this.#metadataStore.saveTaskWorkloadXCom(
            claims.workloadId,
            claims.workerId,
            request.body.key,
            value,
            writtenAt,
            target,
          );
        } catch (error) {
          if (error instanceof TeamXComAccessError) return reply.code(403).send({ detail: error.message });
          throw error;
        }
        if (writeResult === 'written') {
          return reply.code(204).send();
        }
        if (writeResult === 'task_instance_not_found') {
          return reply.code(404).send({ detail: 'Target task instance was not found.' });
        }
        return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
      },
    );

    this.app.get<{ Params: TaskWorkloadPath; Querystring: ExecutionTaskStateStoreQuery }>(
      '/api/v2/execution/workloads/:workload_id/task-state-store',
      {
        schema: {
          querystring: {
            type: 'object',
            properties: {
              key: { type: 'string', minLength: 1, maxLength: 512 },
              exists_only: { type: 'boolean' },
            },
            required: ['key'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const scope = await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now);
        if (scope === null) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        if (request.query.exists_only === true) {
          const exists = await this.#metadataStore.hasTaskStateStoreEntry(
            scope.dagId,
            scope.runId,
            scope.taskId,
            scope.mapIndex,
            request.query.key!,
            scope.regionId ?? null,
            scope.regionIndex ?? null,
          );
          return reply.send({ exists });
        }
        const entry = await this.#metadataStore.getTaskStateStoreEntry(
          scope.dagId,
          scope.runId,
          scope.taskId,
          scope.mapIndex,
          request.query.key!,
          scope.regionId ?? null,
          scope.regionIndex ?? null,
        );
        return reply.send({ exists: entry !== null, value: entry?.value ?? null });
      },
    );

    this.app.put<{ Params: TaskWorkloadPath; Body: ExecutionTaskStateStoreWriteBody }>(
      '/api/v2/execution/workloads/:workload_id/task-state-store',
      {
        bodyLimit: 16 * 1024 * 1024,
        schema: {
          body: {
            type: 'object',
            properties: {
              key: { type: 'string', minLength: 1, maxLength: 512 },
              value: {},
              expires_at: {
                anyOf: [
                  { type: 'string', format: 'date-time' },
                  { type: 'string', enum: ['default'] },
                  { type: 'null' },
                ],
              },
            },
            required: ['key', 'value'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const valueSizeBytes = taskStateStoreValueSizeBytes(request.body.value);
        const valueLimitBytes = taskStateStoreValueMaxBytes();
        if (valueLimitBytes > 0 && valueSizeBytes > valueLimitBytes) {
          this.app.log.warn(
            {
              workload_id: request.params.workload_id,
              key: request.body.key,
              value_size_bytes: valueSizeBytes,
              max_value_storage_bytes: valueLimitBytes,
            },
            'Task state store value exceeds max_value_storage_bytes',
          );
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const written = await this.#metadataStore.saveTaskWorkloadTaskStateStoreEntry(
          claims.workloadId,
          claims.workerId,
          request.body.key,
          request.body.value,
          request.body.expires_at === undefined ? 'default' : request.body.expires_at,
          now,
        );
        if (written === 'written') {
          return reply.code(204).send();
        }
        if (written === 'task_instance_not_found') {
          return reply.code(404).send({ detail: 'Task instance was not found.' });
        }
        return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
      },
    );

    this.app.delete<{ Params: TaskWorkloadPath; Querystring: ExecutionTaskStateStoreQuery }>(
      '/api/v2/execution/workloads/:workload_id/task-state-store',
      {
        schema: {
          querystring: {
            type: 'object',
            properties: { key: { type: 'string', minLength: 1, maxLength: 512 } },
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const deleted = await this.#metadataStore.deleteTaskWorkloadTaskStateStoreEntry(
          claims.workloadId,
          claims.workerId,
          request.query.key,
          now,
        );
        return deleted
          ? reply.code(204).send()
          : reply.code(409).send({ detail: 'Workload lease is no longer active.' });
      },
    );

    const executionAssetStateStorePath = '/api/v2/execution/workloads/:workload_id/asset-state-store';
    this.app.get<{ Params: TaskWorkloadPath; Querystring: ExecutionAssetStateStoreQuery }>(
      executionAssetStateStorePath,
      {
        schema: {
          querystring: {
            type: 'object',
            properties: {
              asset_uri: { type: 'string', minLength: 1, maxLength: 2_000 },
              asset_name: { type: 'string', minLength: 1, maxLength: 2_000 },
              key: { type: 'string', minLength: 1, maxLength: 512 },
              exists_only: { type: 'boolean' },
            },
            required: ['key'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const scope = await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now);
        if (scope === null) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        const assetIdentifier = executionAssetIdentifier(request.query.asset_name, request.query.asset_uri);
        if (assetIdentifier === null) {
          return reply.code(422).send({ detail: 'Exactly one of asset_name or asset_uri is required.' });
        }
        const asset = assetIdentifier.kind === 'name'
          ? await this.#metadataStore.getAssetRecordByName(assetIdentifier.value)
          : await this.#metadataStore.getAssetRecordByUri(assetIdentifier.value);
        if (asset === null) {
          return notFound(reply, `Asset with ${assetIdentifier.kind} "${assetIdentifier.value}" was not found.`);
        }
        if (request.query.exists_only === true) {
          const exists = await this.#metadataStore.hasAssetStateStoreEntry(asset.assetId, request.query.key!);
          return reply.send({ exists });
        }
        const entry = await this.#metadataStore.getAssetStateStoreEntry(asset.assetId, request.query.key!);
        return reply.send({ exists: entry !== null, value: entry?.value ?? null });
      },
    );

    this.app.put<{ Params: TaskWorkloadPath; Body: ExecutionAssetStateStoreBody }>(
      executionAssetStateStorePath,
      {
        bodyLimit: 16 * 1024 * 1024,
        schema: {
          body: {
            type: 'object',
            properties: {
              asset_uri: { type: 'string', minLength: 1, maxLength: 2_000 },
              asset_name: { type: 'string', minLength: 1, maxLength: 2_000 },
              key: { type: 'string', minLength: 1, maxLength: 512 },
              value: {},
            },
            required: ['key', 'value'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const assetIdentifier = executionAssetIdentifier(request.body.asset_name, request.body.asset_uri);
        if (assetIdentifier === null) {
          return reply.code(422).send({ detail: 'Exactly one of asset_name or asset_uri is required.' });
        }
        const valueSizeBytes = taskStateStoreValueSizeBytes(request.body.value);
        const valueLimitBytes = taskStateStoreValueMaxBytes();
        if (valueLimitBytes > 0 && valueSizeBytes > valueLimitBytes) {
          return reply.code(422).send({
            detail: `value exceeds max_value_storage_bytes (${valueLimitBytes}); raise AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES or set it to 0 to disable the limit`,
          });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const scope = await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now);
        if (scope === null) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        try {
          const asset = assetIdentifier.kind === 'name'
            ? await this.#metadataStore.getAssetRecordByName(assetIdentifier.value)
            : await this.#metadataStore.getAssetRecordByUri(assetIdentifier.value);
          if (asset === null) {
            return notFound(reply, `Asset with ${assetIdentifier.kind} "${assetIdentifier.value}" was not found.`);
          }
          const written = await this.#metadataStore.setTaskAssetStateStoreEntry(
            scope,
            asset.uri,
            request.body.key,
            request.body.value,
            now,
          );
          return written
            ? reply.code(204).send()
            : notFound(reply, 'Asset or task instance was not found.');
        } catch (error) {
          if (error instanceof TypeError || error instanceof RangeError) {
            return reply.code(422).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.delete<{ Params: TaskWorkloadPath; Querystring: ExecutionAssetStateStoreQuery }>(
      executionAssetStateStorePath,
      {
        schema: {
          querystring: {
            type: 'object',
            properties: {
              asset_uri: { type: 'string', minLength: 1, maxLength: 2_000 },
              asset_name: { type: 'string', minLength: 1, maxLength: 2_000 },
              key: { type: 'string', minLength: 1, maxLength: 512 },
            },
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        if (await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now) === null) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        const assetIdentifier = executionAssetIdentifier(request.query.asset_name, request.query.asset_uri);
        if (assetIdentifier === null) {
          return reply.code(422).send({ detail: 'Exactly one of asset_name or asset_uri is required.' });
        }
        const asset = assetIdentifier.kind === 'name'
          ? await this.#metadataStore.getAssetRecordByName(assetIdentifier.value)
          : await this.#metadataStore.getAssetRecordByUri(assetIdentifier.value);
        if (asset === null) {
          return notFound(reply, `Asset with ${assetIdentifier.kind} "${assetIdentifier.value}" was not found.`);
        }
        if (request.query.key === undefined) {
          await this.#metadataStore.clearAssetStateStore(asset.assetId);
        } else {
          await this.#metadataStore.deleteAssetStateStoreEntry(asset.assetId, request.query.key);
        }
        return reply.code(204).send();
      },
    );

    this.app.get<{ Params: TaskWorkloadVariablePath }>(
      '/api/v2/execution/workloads/:workload_id/variables/:variable_key',
      { schema: { params: taskWorkloadVariableParamsSchema } },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const scope = await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now);
        if (scope === null) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        const teamName = await this.#metadataStore.getDagTeamName(scope.dagId);
        const environmentValue = getVariableFromEnvironment(request.params.variable_key, process.env, teamName);
        if (environmentValue !== undefined) {
          return reply.send({ value: environmentValue });
        }
        return reply.send({ value: await this.#metadataStore.getTaskVariable(request.params.variable_key, teamName) });
      },
    );

    this.app.put<{ Params: TaskWorkloadVariablePath; Body: ExecutionVariableWriteBody }>(
      '/api/v2/execution/workloads/:workload_id/variables/:variable_key',
      {
        schema: {
          params: taskWorkloadVariableParamsSchema,
          body: {
            type: 'object',
            properties: {
              value: { type: 'string' },
              description: { anyOf: [{ type: 'string', maxLength: 5000 }, { type: 'null' }] },
            },
            required: ['value'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        let written: boolean;
        try {
          written = await this.#metadataStore.setTaskWorkloadVariable(
            claims.workloadId, claims.workerId, request.params.variable_key,
            request.body.value, request.body.description, now,
          );
        } catch (error) {
          if (error instanceof TeamResourceAccessError) return reply.code(403).send({ detail: error.message });
          throw error;
        }
        return written
          ? reply.code(204).send()
          : reply.code(409).send({ detail: 'Workload lease is no longer active.' });
      },
    );

    this.app.delete<{ Params: TaskWorkloadVariablePath }>(
      '/api/v2/execution/workloads/:workload_id/variables/:variable_key',
      { schema: { params: taskWorkloadVariableParamsSchema } },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        let deleted: boolean;
        try {
          deleted = await this.#metadataStore.deleteTaskWorkloadVariable(
            claims.workloadId, claims.workerId, request.params.variable_key, now,
          );
        } catch (error) {
          if (error instanceof TeamResourceAccessError) return reply.code(403).send({ detail: error.message });
          throw error;
        }
        return deleted
          ? reply.code(204).send()
          : reply.code(409).send({ detail: 'Workload lease is no longer active.' });
      },
    );

    this.app.get<{ Params: TaskWorkloadConnectionPath }>(
      '/api/v2/execution/workloads/:workload_id/connections/:conn_id',
      { schema: { params: taskWorkloadConnectionParamsSchema } },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const scope = await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now);
        if (scope === null) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        const teamName = await this.#metadataStore.getDagTeamName(scope.dagId);
        const connection = getConnectionFromEnvironment(request.params.conn_id, process.env, teamName)
          ?? await this.#metadataStore.getTaskConnection(request.params.conn_id, teamName);
        return reply.send({ connection });
      },
    );

    this.app.post<{ Params: TaskWorkloadPath; Body: ExecutionTaskLogBody }>(
      '/api/v2/execution/workloads/:workload_id/logs',
      { bodyLimit: 2 * 1024 * 1024, schema: taskWorkloadLogSchema },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const written = await this.#metadataStore.appendTaskWorkloadLog(
          claims.workloadId,
          claims.workerId,
          request.body.stream,
          request.body.content,
          now,
        );
        return written
          ? reply.code(204).send()
          : reply.code(409).send({ detail: 'Workload lease is no longer active.' });
      },
    );

    this.app.post<{ Params: TaskWorkloadPath; Body: { fields: Record<string, unknown> } }>(
      '/api/v2/execution/workloads/:workload_id/rendered-fields',
      {
        schema: {
          body: {
            type: 'object',
            properties: { fields: { type: 'object' } },
            required: ['fields'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization, request.params.workload_id, this.#executionApiSigningKey, now,
        );
        if (claims === null) return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        const scope = await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now);
        if (scope === null) return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        const recorded = await this.#metadataStore.recordTaskInstanceRenderedFields(scope, request.body.fields);
        return recorded
          ? reply.code(204).send()
          : reply.code(409).send({ detail: 'Task instance is no longer running in this workload.' });
      },
    );

    this.app.post<{ Params: TaskWorkloadPath; Body: ExecutionTaskInstanceMetadataBody }>(
      '/api/v2/execution/workloads/:workload_id/task-instance-metadata',
      {
        schema: {
          body: {
            type: 'object',
            properties: {
              hostname: { type: 'string', minLength: 1, maxLength: 1000 },
              unixname: { anyOf: [{ type: 'string', maxLength: 1000 }, { type: 'null' }] },
              pid: { type: 'integer', minimum: 1 },
            },
            required: ['hostname', 'unixname', 'pid'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const scope = await this.#metadataStore.getActiveTaskWorkloadScope(claims.workloadId, claims.workerId, now);
        if (scope === null) {
          return reply.code(409).send({ detail: 'Workload lease is no longer active.' });
        }
        const recorded = await this.#metadataStore.recordTaskInstanceExecutionMetadata(
          scope,
          request.body,
          now,
        );
        return recorded
          ? reply.code(204).send()
          : reply.code(409).send({ detail: 'Task instance is no longer running in this workload.' });
      },
    );

    this.app.post<{ Params: TaskWorkloadPath }>(
      '/api/v2/execution/workloads/:workload_id/release',
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization, request.params.workload_id, this.#executionApiSigningKey, now,
        );
        if (claims === null) return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        return await this.#metadataStore.releaseTaskWorkloadLease(claims.workloadId, claims.workerId, now)
          ? reply.code(204).send()
          : reply.code(409).send({ detail: 'Workload lease is no longer active.' });
      },
    );

    this.app.post<{ Params: TaskWorkloadPath; Body: TaskWorkloadPayloadChunkBody }>(
      '/api/v2/execution/workloads/:workload_id/payload-chunks',
      {
        bodyLimit: 10 * 1024 * 1024,
        schema: {
          body: {
            type: 'object',
            properties: {
              upload_id: { type: 'string', pattern: '^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$' },
              chunk_index: { type: 'integer', minimum: 0, maximum: 2_147_483_646 },
              chunk_count: { type: 'integer', minimum: 1, maximum: 2_147_483_647 },
              payload_sha256: { type: 'string', pattern: '^[0-9a-f]{64}$' },
              payload_chunk: { type: 'string', minLength: 1, maxLength: 8 * 1024 * 1024 },
            },
            required: ['upload_id', 'chunk_index', 'chunk_count', 'payload_sha256', 'payload_chunk'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const result = await this.#metadataStore.saveTaskWorkloadPayloadChunk(
          claims.workloadId,
          claims.workerId,
          request.body.upload_id,
          request.body.chunk_index,
          request.body.chunk_count,
          request.body.payload_sha256,
          request.body.payload_chunk,
          now,
        );
        if (result === 'written') return reply.code(204).send();
        return result === 'conflict'
          ? reply.code(400).send({ detail: 'Payload chunk conflicts with an existing upload.' })
          : reply.code(409).send({ detail: 'Workload lease is no longer active.' });
      },
    );

    this.app.post<{ Params: TaskWorkloadPath; Body: FinishTaskWorkloadBody }>(
      '/api/v2/execution/workloads/:workload_id/result',
      {
        bodyLimit: 16 * 1024 * 1024,
        schema: {
          body: {
            type: 'object',
            oneOf: [
              {
                type: 'object',
                properties: {
                  state: { type: 'string', enum: ['succeeded', 'failed'] },
                  result_payload: { type: 'string', minLength: 1 },
                },
                required: ['state', 'result_payload'],
                additionalProperties: false,
              },
              {
                type: 'object',
                properties: {
                  state: { type: 'string', enum: ['succeeded', 'failed'] },
                  result_upload_id: { type: 'string', pattern: '^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$' },
                  result_chunk_count: { type: 'integer', minimum: 1, maximum: 2_147_483_647 },
                  result_payload_sha256: { type: 'string', pattern: '^[0-9a-f]{64}$' },
                },
                required: ['state', 'result_upload_id', 'result_chunk_count', 'result_payload_sha256'],
                additionalProperties: false,
              },
              {
                type: 'object',
                properties: {
                  state: { type: 'string', const: 'cancelled' },
                  result_payload: { type: 'string', const: '' },
                },
                required: ['state', 'result_payload'],
                additionalProperties: false,
              },
            ],
          },
        },
      },
      async (request, reply) => {
        if (this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API signing is not configured.' });
        }
        const now = new Date();
        const claims = verifyTaskWorkloadLeaseToken(
          request.headers.authorization,
          request.params.workload_id,
          this.#executionApiSigningKey,
          now,
        );
        if (claims === null) {
          return reply.code(401).send({ detail: 'Workload lease is not authenticated.' });
        }
        const resultUpload: TaskWorkloadPayloadUploadReference | undefined = request.body.result_upload_id === undefined
          ? undefined
          : {
            uploadId: request.body.result_upload_id,
            chunkCount: request.body.result_chunk_count!,
            payloadSha256: request.body.result_payload_sha256!,
          };
        const finished = await this.#metadataStore.finishTaskWorkloadWithState(
          claims.workloadId,
          claims.workerId,
          request.body.state,
          request.body.result_payload ?? null,
          now,
          resultUpload,
        );
        return finished !== null
          ? reply.header('x-task-workload-state', finished).code(204).send()
          : reply.code(409).send({ detail: 'Workload lease is no longer active.' });
      },
    );

    this.app.get<{ Querystring: JobListQuery }>(
      '/api/v2/jobs',
      { schema: jobListSchema },
      async (request, reply) => {
        try {
          const query = request.query;
          const startDateRange = {
            gte: parseApiDate(query.start_date_gte, 'start_date_gte'),
            gt: parseApiDate(query.start_date_gt, 'start_date_gt'),
            lte: parseApiDate(query.start_date_lte, 'start_date_lte'),
            lt: parseApiDate(query.start_date_lt, 'start_date_lt'),
          };
          const endDateRange = {
            gte: parseApiDate(query.end_date_gte, 'end_date_gte'),
            gt: parseApiDate(query.end_date_gt, 'end_date_gt'),
            lte: parseApiDate(query.end_date_lte, 'end_date_lte'),
            lt: parseApiDate(query.end_date_lt, 'end_date_lt'),
          };
          const now = new Date();
          const jobs: readonly JobApiResponse[] = serializeComponentJobs(await this.#metadataStore.listComponentJobs());
          const isInDateRange = (
            value: string | null,
            range: { readonly gte: Date | null; readonly gt: Date | null; readonly lte: Date | null; readonly lt: Date | null },
          ): boolean => {
            if (range.gte === null && range.gt === null && range.lte === null && range.lt === null) {
              return true;
            }
            if (value === null) {
              return false;
            }
            const timestamp = new Date(value).getTime();
            return (range.gte === null || timestamp >= range.gte.getTime()) &&
              (range.gt === null || timestamp > range.gt.getTime()) &&
              (range.lte === null || timestamp <= range.lte.getTime()) &&
              (range.lt === null || timestamp < range.lt.getTime());
          };
          const teams = queryStringValues(query.teams) ?? [];
          let filtered = jobs.filter((job) => {
            const alive = job.state === 'running' &&
              new Date(job.latest_heartbeat).getTime() >= now.getTime() - this.#componentHealthThresholdMs;
            return (query.job_state == null || query.job_state === job.state) &&
              (query.dag_id == null || query.dag_id === job.dag_id) &&
              (query.job_type == null || query.job_type === job.job_type) &&
              (query.hostname == null || query.hostname === job.hostname) &&
              (query.executor_class == null || query.executor_class === job.executor_class) &&
              (query.is_alive == null || query.is_alive === alive) &&
              (teams.length === 0 || teams.every((team) => job.team_names.includes(team))) &&
              isInDateRange(job.start_date, startDateRange) && isInDateRange(job.end_date, endDateRange);
          });
          const orderBy = queryStringValues(query.order_by) ?? ['id'];
          const sortValues: Readonly<Record<string, (job: JobApiResponse) => string | number | null>> = {
            id: (job) => job.id,
            dag_id: (job) => job.dag_id,
            state: (job) => job.state,
            job_type: (job) => job.job_type,
            start_date: (job) => job.start_date,
            end_date: (job) => job.end_date,
            latest_heartbeat: (job) => job.latest_heartbeat,
            executor_class: (job) => job.executor_class,
            hostname: (job) => job.hostname,
            unixname: (job) => job.unixname,
          };
          for (const order of orderBy) {
            const field = order.startsWith('-') ? order.slice(1) : order;
            if (sortValues[field] === undefined) {
              return reply.code(400).send({ detail: 'Unsupported jobs order_by field: ' + order + '.' });
            }
          }
          filtered = filtered.sort((left, right) => {
            for (const order of orderBy) {
              const descending = order.startsWith('-');
              const getValue = sortValues[descending ? order.slice(1) : order]!;
              const leftValue = getValue(left);
              const rightValue = getValue(right);
              if (leftValue === rightValue) {
                continue;
              }
              if (leftValue === null) {
                return descending ? -1 : 1;
              }
              if (rightValue === null) {
                return descending ? 1 : -1;
              }
              const comparison = typeof leftValue === 'number' && typeof rightValue === 'number'
                ? leftValue - rightValue
                : String(leftValue).localeCompare(String(rightValue));
              if (comparison !== 0) {
                return descending ? -comparison : comparison;
              }
            }
            return 0;
          });
          const offset = query.offset ?? 0;
          const limit = query.limit ?? 50;
          return reply.send({ jobs: filtered.slice(offset, offset + limit), total_entries: filtered.length });
        } catch (error) {
          if (error instanceof ApiInputError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Querystring: TriggerListQuery }>(
      '/api/v2/triggers', { schema: triggerListSchema }, async (request, reply) => {
        const query = request.query;
        const array = (value: string | readonly string[] | undefined): readonly string[] | undefined =>
          value === undefined ? undefined : typeof value === 'string' ? [value] : value;
        const kind = array(query.kind);
        const status = array(query.status);
        if (kind?.some((value) => !['task', 'callback', 'asset_watcher'].includes(value)) ||
            status?.some((value) => !['pending', 'running', 'failing', 'orphaned'].includes(value))) {
          return reply.code(400).send({ detail: 'Invalid trigger kind or status.' });
        }
        try {
          await this.#metadataStore.initialize();
          const page = await this.#listVisibleTriggers(request, {
            limit: query.limit ?? 50, offset: query.offset ?? 0,
            orderBy: queryOrderBy(query.order_by, 'id'),
            ...(kind === undefined ? {} : { kind }),
            ...(status === undefined ? {} : { status: status as readonly TriggerStatus[] }),
            ...(query.triggerer_hostname === undefined ? {} : { triggererHostname: query.triggerer_hostname }),
            ...(query.dag_id === undefined ? {} : { dagId: query.dag_id }),
            ...(query.asset_id === undefined ? {} : { assetId: query.asset_id }),
            ...(query.scheduled_dag_id === undefined ? {} : { scheduledDagId: query.scheduled_dag_id }),
            ...(query.teams === undefined ? {} : { teams: array(query.teams)! }),
            heartbeatThresholdMs: this.#componentHealthThresholdMs,
          });
          return { triggers: await Promise.all(page.items.map((trigger) => this.#serializeVisibleTrigger(request, trigger))),
            total_entries: page.totalEntries };
        } catch (error) {
          if (error instanceof RangeError) return reply.code(400).send({ detail: error.message });
          throw error;
        }
      },
    );

    this.app.get<{ Params: { trigger_id: string } }>('/api/v2/triggers/:trigger_id', async (request, reply) => {
      const id = parsePositiveInteger(request.params.trigger_id);
      if (id === null) return reply.code(400).send({ detail: 'trigger_id must be a positive integer.' });
      await this.#metadataStore.initialize();
      const page = await listTriggerInspections(this.#metadataStore.db, {
        id, limit: 1, heartbeatThresholdMs: this.#componentHealthThresholdMs,
      });
      const trigger = page.items[0];
      if (trigger === undefined || !(await this.#canReadTrigger(request, trigger))) return notFound(reply, 'Trigger was not found.');
      return this.#serializeVisibleTrigger(request, trigger);
    });

    this.app.get<{ Params: { trigger_id: string }; Querystring: { tail_lines?: number; token?: string } }>(
      '/api/v2/triggers/:trigger_id/logs', {
        schema: { querystring: { type: 'object', properties: {
          tail_lines: { type: 'integer', minimum: 1, maximum: 10000, default: 200 },
          token: { type: 'string', maxLength: 512 },
        }, additionalProperties: false } },
      }, async (request, reply) => {
        const id = parsePositiveInteger(request.params.trigger_id);
        if (id === null) return reply.code(400).send({ detail: 'trigger_id must be a positive integer.' });
        await this.#metadataStore.initialize();
        const page = await listTriggerInspections(this.#metadataStore.db, {
          id, limit: 1, heartbeatThresholdMs: this.#componentHealthThresholdMs,
        });
        const trigger = page.items[0];
        if (trigger === undefined || !(await this.#canReadTrigger(request, trigger, true))) return notFound(reply, 'Trigger was not found.');
        const hasLiveTriggerer = trigger.internal.owner !== null &&
          (trigger.status === 'running' || trigger.status === 'failing');
        let after = 0;
        if (request.query.token !== undefined) {
          const decoded = Buffer.from(request.query.token, 'base64url').toString('utf8');
          const parts = decoded.split(':');
          if (parts.length !== 3 || parts[0] !== String(id) || !/^[1-9]\d*$/.test(parts[2] ?? '') ||
              !Number.isSafeInteger(Number(parts[2]))) {
            return reply.code(400).send({ detail: 'Invalid trigger log token.' });
          }
          if (parts[1] !== trigger.internal.owner || !hasLiveTriggerer) {
            return { content: [], continuation_token: null };
          }
          after = Number(parts[2]);
        }
        const logs = await readTriggerLogs(this.#metadataStore.db, trigger.internal.triggerId,
          request.query.tail_lines ?? 200, after, trigger.internal.kind);
        const last = logs.at(-1)?.id ?? after;
        const continuation = hasLiveTriggerer && last > 0
          ? Buffer.from(`${id}:${trigger.internal.owner}:${last}`).toString('base64url') : null;
        if (request.headers.accept?.includes('application/x-ndjson')) {
          return reply.type('application/x-ndjson; charset=utf-8')
            .send(logs.map(({ content }) => JSON.stringify({ content })).join('\n') + (logs.length ? '\n' : ''));
        }
        return { content: logs.map(({ content }) => content), continuation_token: continuation };
      },
    );

    this.app.get('/api/v2/monitor/health', async (_request, reply) => {
      let databaseStatus: 'healthy' | 'unhealthy' = 'healthy';
      let schedulerHeartbeats: readonly ComponentHeartbeatRecord[] = [];
      let triggererHeartbeats: readonly ComponentHeartbeatRecord[] = [];
      const observedAt = new Date();
      try {
        await this.#metadataStore.checkHealth();
        [schedulerHeartbeats, triggererHeartbeats] = await Promise.all([
          this.#metadataStore.listComponentHeartbeats('scheduler'),
          this.#metadataStore.listComponentHeartbeats('triggerer'),
        ]);
      } catch (error) {
        databaseStatus = 'unhealthy';
        reply.log.error({ err: error }, 'Metadata database health check failed.');
      }
      return {
        metadatabase: { status: databaseStatus },
        scheduler: serializeComponentHealth(
          'scheduler',
          schedulerHeartbeats,
          observedAt,
          this.#componentHealthThresholdMs,
        ),
        triggerer: serializeComponentHealth(
          'triggerer',
          triggererHeartbeats,
          observedAt,
          this.#componentHealthThresholdMs,
        ),
        dag_processor: null,
        executor: null,
      };
    });

    this.app.get('/api/v2/version', async () => ({
      version: airflowPackageVersion,
      git_version: process.env.AIRFLOW_TS_GIT_VERSION?.trim() || null,
    }));

    this.app.get('/api/v2/auth/cli/metadata', async () =>
      serializeCliLoginMethods(await this.#authManager?.getCliLoginMethods?.()));

    this.app.post('/auth/token', async (request, reply) => {
      const manager = this.#authManager;
      if (manager === undefined) {
        return reply.code(503).send({ detail: 'An authentication manager is not configured.' });
      }
      if (manager.createAccessToken === undefined) {
        return reply.code(501).send({ detail: 'The authentication manager does not issue access tokens.' });
      }
      const token = await manager.createAccessToken(request.body, this.#authManagerRequestContext(request));
      if (token === null) {
        return reply.code(401).send({ detail: 'Invalid credentials' });
      }
      if (typeof token.accessToken !== 'string' || token.accessToken.trim().length === 0 ||
          (token.tokenType !== undefined && typeof token.tokenType !== 'string') ||
          (token.expiresInSeconds !== undefined &&
            (!Number.isSafeInteger(token.expiresInSeconds) || token.expiresInSeconds < 0))) {
        throw new TypeError('authManager.createAccessToken returned an invalid token.');
      }
      return reply.send({
        access_token: token.accessToken,
        token_type: token.tokenType ?? 'Bearer',
        ...(token.expiresInSeconds === undefined ? {} : { expires_in: token.expiresInSeconds }),
      });
    });

    this.app.get<{ Querystring: { readonly next?: string } }>(
      '/api/v2/auth/login',
      async (request, reply) => {
        const provider = this.#authRedirectProvider;
        if (provider === undefined) {
          return reply.code(503).send({ detail: 'An authentication redirect provider is not configured.' });
        }
        const baseUrl = getRequestBaseUrl(request);
        const nextValue: unknown = request.query.next;
        if (nextValue !== undefined && typeof nextValue !== 'string') {
          return reply.code(400).send({ detail: 'The next query parameter must be a string.' });
        }
        const next = nextValue as string | undefined;
        if (next !== undefined && next.length > 0 && !isSafeAuthNextUrl(next, baseUrl)) {
          return reply.code(400).send({ detail: 'Invalid or unsafe next URL' });
        }
        const context = { baseUrl, requestUrl: request.url };
        const loginUrl = validateAuthRedirectUrl(await provider.getLoginUrl(context), baseUrl);
        const redirectUrl = next === undefined || next.length === 0
          ? loginUrl
          : addAuthRedirectQueryParameter(loginUrl, 'next', next, baseUrl);
        return reply.redirect(redirectUrl, 307);
      },
    );

    this.app.get('/api/v2/auth/logout', async (request, reply) => {
      const provider = this.#authRedirectProvider;
      if (provider === undefined) {
        return reply.code(503).send({ detail: 'An authentication redirect provider is not configured.' });
      }
      const context = { baseUrl: getRequestBaseUrl(request), requestUrl: request.url };
      const logoutUrl = await provider.getLogoutUrl?.(context);
      const redirectUrl = logoutUrl == null || logoutUrl.length === 0
        ? validateAuthRedirectUrl(await provider.getLoginUrl(context), context.baseUrl)
        : validateAuthRedirectUrl(logoutUrl, context.baseUrl);
      return reply.redirect(redirectUrl, 307);
    });

    this.app.get<{ Params: { readonly event_log_id: number } }>(
      '/api/v2/eventLogs/:event_log_id',
      { schema: eventLogPathSchema },
      async (request, reply) => {
        const record = await this.#metadataStore.getEventLog(request.params.event_log_id);
        if (record === null) {
          return notFound(
            reply,
            `The Event Log with id: \`${request.params.event_log_id}\` was not found.`,
          );
        }
        const names = await this.#metadataStore.getDagDisplayNames(record.dagId === null ? [] : [record.dagId]);
        return serializeEventLogRecord(record, record.dagId === null ? null : names.get(record.dagId) ?? record.dagId);
      },
    );

    this.app.get<{ Querystring: EventLogListQuery }>(
      '/api/v2/eventLogs',
      { schema: eventLogListSchema },
      async (request, reply) => {
        try {
          const query = request.query;
          const cursorMode = query.cursor !== undefined;
          const pageLimit = query.limit ?? 50;
          const orderBy = queryStringValues(query.order_by);
          if (cursorMode && orderBy?.some((field) => field.replace(/^-/, '') === 'extra')) {
            return reply.code(400).send({ detail: 'Sorting by `extra` is not supported with cursor pagination.' });
          }
          const page = await this.#metadataStore.listEventLogs({
            boundedTotalEntries: cursorMode,
            limit: pageLimit,
            offset: query.offset,
            cursor: query.cursor,
            orderBy,
            dagId: query.dag_id,
            taskId: query.task_id,
            taskInstanceId: query.task_instance_id,
            runId: query.run_id,
            mapIndex: query.map_index,
            tryNumber: query.try_number,
            regionId: query.region_id,
            regionIndex: query.region_index,
            owner: query.owner,
            event: query.event,
            includedEvents: queryStringValues(query.included_events),
            excludedEvents: queryStringValues(query.excluded_events),
            before: parseApiDate(query.before, 'before') ?? undefined,
            after: parseApiDate(query.after, 'after') ?? undefined,
            teams: queryStringValues(query.teams),
            dagIdPattern: query.dag_id_pattern,
            taskIdPattern: query.task_id_pattern,
            runIdPattern: query.run_id_pattern,
            ownerPattern: query.owner_pattern,
            ownerDisplayNamePattern: query.owner_display_name_pattern,
            eventPattern: query.event_pattern,
            dagIdPrefixPattern: query.dag_id_prefix_pattern,
            taskIdPrefixPattern: query.task_id_prefix_pattern,
            runIdPrefixPattern: query.run_id_prefix_pattern,
            ownerPrefixPattern: query.owner_prefix_pattern,
            ownerDisplayNamePrefixPattern: query.owner_display_name_prefix_pattern,
            eventPrefixPattern: query.event_prefix_pattern,
          } as EventLogListOptions);
          const names = await this.#metadataStore.getDagDisplayNames(page.items.flatMap((record) =>
            record.dagId === null ? [] : [record.dagId]));
          return {
            event_logs: page.items.map((record) => serializeEventLogRecord(record,
              record.dagId === null ? null : names.get(record.dagId) ?? record.dagId)),
            total_entries: page.totalEntries,
            total_entries_limit: page.totalEntriesLimit,
            next_cursor: page.nextCursor,
            previous_cursor: page.previousCursor,
          };
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof RangeError || error instanceof TypeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Querystring: ConfigListQuery }>(
      '/api/v2/config',
      {
        schema: {
          querystring: {
            type: 'object',
            properties: { section: { type: 'string' } },
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        const responseType = configResponseType(request.headers.accept);
        if (responseType === null) {
          return reply.code(406).send({ detail: 'Only application/json or text/plain is supported' });
        }
        if (!isAirflowConfigExposed()) {
          return reply.code(403).send({
            detail: 'Your Airflow administrator chose not to expose the configuration, most likely for security reasons.',
          });
        }

        let sections = getAirflowRuntimeConfig(this.host, this.port);
        const requestedSection = request.query.section;
        if (requestedSection) {
          const section = sections.find(({ name }) => name === requestedSection);
          if (section === undefined) {
            return reply.code(404).send({ detail: `Section ${requestedSection} not found.` });
          }
          sections = [section];
        }
        return sendAirflowConfigResponse(reply, responseType, sections);
      },
    );

    this.app.get<{ Params: ConfigOptionPath }>(
      '/api/v2/config/section/:section/option/:option',
      {
        schema: {
          params: {
            type: 'object',
            properties: {
              section: { type: 'string' },
              option: { type: 'string' },
            },
            required: ['section', 'option'],
            additionalProperties: false,
          },
        },
      },
      async (request, reply) => {
        const responseType = configResponseType(request.headers.accept);
        if (responseType === null) {
          return reply.code(406).send({ detail: 'Only application/json or text/plain is supported' });
        }
        if (!isAirflowConfigExposed()) {
          return reply.code(403).send({
            detail: 'Your Airflow administrator chose not to expose the configuration, most likely for security reasons.',
          });
        }

        const section = getAirflowRuntimeConfig(this.host, this.port)
          .find(({ name }) => name === request.params.section);
        const option = section?.options.find(({ key }) =>
          key.toLowerCase() === request.params.option.toLowerCase());
        if (section === undefined || option === undefined) {
          return reply.code(404).send({
            detail: `Option [${request.params.section}/${request.params.option}] not found.`,
          });
        }
        return sendAirflowConfigResponse(reply, responseType, [{
          name: request.params.section,
          options: [{ key: request.params.option, value: option.value }],
        }]);
      },
    );

    this.app.get<{ Querystring: PageQuery }>(
      '/api/v2/plugins',
      { schema: providerListSchema },
      async (request) => {
        const limit = request.query.limit ?? 50;
        const offset = request.query.offset ?? 0;
        return {
          plugins: this.#airflowPlugins.slice(offset, offset + limit),
          total_entries: this.#airflowPlugins.length,
        };
      },
    );

    this.app.get(
      '/api/v2/plugins/importErrors',
      async () => {
        return {
          import_errors: this.#pluginImportErrors,
          total_entries: this.#pluginImportErrors.length,
        };
      },
    );

    this.app.get<{ Querystring: PageQuery }>(
      '/api/v2/providers',
      { schema: providerListSchema },
      async (request) => {
        const limit = request.query.limit ?? 50;
        const offset = request.query.offset ?? 0;
        return {
          providers: this.#airflowProviders.slice(offset, offset + limit).map(serializeAirflowProvider),
          total_entries: this.#airflowProviders.length,
        };
      },
    );

    this.app.get<{ Params: ProviderPath }>(
      '/api/v2/providers/:provider_name',
      { schema: providerPathSchema },
      async (request, reply) => {
        const provider = this.#airflowProviders.find(({ packageName }) =>
          packageName === request.params.provider_name);
        if (provider === undefined) {
          return reply.code(404).send({ detail: 'Provider not found.' });
        }
        return {
          ...serializeAirflowProvider(provider),
          provider_info: provider.providerInfo,
        };
      },
    );

    this.app.get<{ Querystring: ConnectionListQuery }>(
      '/api/v2/connections',
      { schema: connectionListSchema },
      async (request) => {
        const rawOrderBy = request.query.order_by;
        const visibleTeamNames = await this.#visibleTeamNames(request, 'connection');
        const page = await this.#metadataStore.listConnections({
          ...(visibleTeamNames === undefined ? {} : { visibleTeamNames }),
          limit: request.query.limit ?? 50,
          offset: request.query.offset ?? 0,
          ...(rawOrderBy === undefined
            ? {}
            : { orderBy: typeof rawOrderBy === 'string' ? [rawOrderBy] : rawOrderBy }),
          ...(request.query.connection_id_pattern === undefined
            ? {}
            : { connectionIdPattern: request.query.connection_id_pattern }),
          ...(request.query.connection_id_prefix_pattern === undefined
            ? {}
            : { connectionIdPrefixPattern: request.query.connection_id_prefix_pattern }),
        });
        return {
          connections: page.items.map(serializeConnection),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.post('/api/v2/connections/defaults', async (_request, reply) => {
      await this.#metadataStore.createDefaultConnections(this.#providerDefaultConnections);
      return reply.code(204).send();
    });

    this.app.post<{ Body: ConnectionTestBody }>(
      '/api/v2/connections/test',
      { schema: connectionTestBodySchema },
      async (request, reply) => {
        if (!isConnectionTestingEnabled()) {
          return reply.code(400).send({ detail: 'Connection testing is disabled.' });
        }
        const body = request.body;

        const hasConnectionFields = Object.keys(body)
          .some((field) => field !== 'connection_id' && field !== 'team_name');
        let connection: ConnectionResult;
        if (!hasConnectionFields) {
          try {
            const owner = await this.#metadataStore.getResourceTeamName('connection', body.connection_id);
            const teamName = Object.hasOwn(body, 'team_name') ? body.team_name ?? null : owner ?? null;
            if (!await this.#canAuthorizeTeam(request, 'connection', 'read', teamName)) {
              return reply.code(403).send({ detail: 'Not authorized' });
            }
            const fromEnvironment = getConnectionFromEnvironment(body.connection_id, process.env, teamName);
            const saved = fromEnvironment === null
              ? await this.#metadataStore.getTaskConnection(body.connection_id, teamName)
              : null;
            const resolved = fromEnvironment ?? saved;
            if (resolved === null) {
              return notFound(reply, `The Connection with connection_id: \`${body.connection_id}\` was not found.`);
            }
            connection = resolved;
          } catch (error) {
            return reply.code(422).send({ detail: error instanceof Error ? error.message : 'Connection is invalid.' });
          }
        } else {
          const requiredFields = ['conn_type', 'host', 'login', 'schema', 'port', 'password', 'extra'] as const;
          const missingFields = requiredFields.filter((field) => !Object.hasOwn(body, field));
          if (missingFields.length > 0) {
            return reply.code(422).send({
              detail: 'Send only `connection_id` to test the stored connection, or every field of the connection to test (null if unset). Missing: ' +
                `${missingFields.join(', ')}.`,
            });
          }
          if (body.conn_type == null) {
            return reply.code(422).send({
              detail: '`conn_type` is required to test the connection in the request.',
            });
          }
          let input: ConnectionInput;
          try {
            input = connectionInputFromBody({ ...body, conn_type: body.conn_type });
          } catch (error) {
            return reply.code(422).send({ detail: error instanceof Error ? error.message : 'Connection extra is invalid.' });
          }
          if (
            containsConnectionMask(input.password) ||
            (input.extra !== undefined && input.extra !== null && containsConnectionMask(input.extra))
          ) {
            return reply.code(422).send({
              detail: 'The connection to test contains masked values (`***`). Send only `connection_id` to test the stored connection, or include the credentials to test.',
            });
          }
          connection = connectionResultFromInput(input);
        }
        return reply.send(await testConnection(connection, this.#connectionTestProviders));
      },
    );

    this.app.get<{ Headers: { readonly 'airflow-connection-test-token': string } }>(
      '/api/v2/connections/enqueue-test',
      {
        schema: {
          headers: {
            type: 'object',
            properties: {
              'airflow-connection-test-token': { type: 'string', minLength: 1, maxLength: 512 },
            },
            required: ['airflow-connection-test-token'],
            additionalProperties: true,
          },
        },
      },
      async (request, reply) => {
        const token = request.headers['airflow-connection-test-token'];
        const now = new Date();
        await this.#metadataStore.expireConnectionTestRequests(now);
        const result = await this.#metadataStore.getConnectionTestRequest(hashConnectionTestToken(token));
        if (result === null) {
          return notFound(reply, 'Connection test request was not found.');
        }
        return reply.send({
          token,
          connection_id: result.connectionId,
          state: result.state,
          result_message: result.resultMessage,
          created_at: result.createdAt.toISOString(),
        });
      },
    );

    this.app.post<{ Body: EnqueueConnectionTestBody }>(
      '/api/v2/connections/enqueue-test',
      { schema: enqueueConnectionTestBodySchema },
      async (request, reply) => {
        if (!isConnectionTestingEnabled()) {
          return reply.code(400).send({ detail: 'Connection testing is disabled.' });
        }
        if (this.#executionApiToken === undefined || this.#executionApiSigningKey === undefined) {
          return reply.code(503).send({ detail: 'Execution API worker credentials are not configured.' });
        }
        let input: ConnectionInput;
        try {
          input = connectionInputFromBody(request.body);
        } catch (error) {
          return reply.code(422).send({ detail: error instanceof Error ? error.message : 'Connection extra is invalid.' });
        }
        const owner = await this.#metadataStore.getResourceTeamName('connection', input.connectionId);
        if (request.body.commit_on_success === true && owner !== undefined &&
            Object.hasOwn(request.body, 'team_name') && (input.teamName ?? null) !== owner) {
          return reply.code(409).send({ detail: 'Change connection ownership before queuing the test.' });
        }
        if (!Object.hasOwn(request.body, 'team_name') && owner !== undefined) input = { ...input, teamName: owner };
        const token = randomBytes(32).toString('base64url');
        const queued = await applyResourceMutation(() => this.#metadataStore.enqueueConnectionTestRequest(
          input,
          hashConnectionTestToken(token),
          request.body.commit_on_success ?? false,
          request.body.queue ?? 'default',
          new Date(),
          request.body.executor ?? 'LocalExecutor',
          this.#resourceExpectation(request, 'connection', input.connectionId),
        ));
        if ('error' in queued) return reply.code(queued.error.status_code).send({ detail: queued.error.error });
        return reply.code(202).send({
          token,
          connection_id: input.connectionId,
          state: 'queued',
        });
      },
    );

    this.app.post<{ Body: ConnectionBody }>(
      '/api/v2/connections',
      { schema: connectionBodySchema },
      async (request, reply) => {
        let input: ConnectionInput;
        try {
          input = connectionInputFromBody(request.body);
        } catch (error) {
          return reply.code(422).send({ detail: error instanceof Error ? error.message : 'Connection extra is invalid.' });
        }
        const change = await applyResourceMutation(() => this.#metadataStore.createConnection(input));
        if ('error' in change) return reply.code(change.error.status_code).send({ detail: change.error.error });
        const connection = change.value;
        if (connection !== null && !await this.#canAuthorizeTeam(request, 'connection', 'create', connection.teamName)) {
          return reply.code(403).send({ detail: 'Not authorized' });
        }
        return connection === null
          ? reply.code(409).send({ detail: 'A connection with this connection_id already exists.' })
          : reply.code(201).send(serializeConnection(connection));
      },
    );

    this.app.patch<{ Body: BulkConnectionBody }>(
      '/api/v2/connections',
      { schema: bulkConnectionSchema },
      async (request, reply) => {
        const normalizedBodies = new Map<ConnectionBody, ConnectionInput>();
        for (const action of request.body.actions) {
          if (action.action === 'delete') continue;
          for (const body of action.entities) {
            try {
              normalizedBodies.set(body, connectionInputFromBody(body));
            } catch (error) {
              return reply.code(422).send({ detail: error instanceof Error ? error.message : 'Connection extra is invalid.' });
            }
          }
          if (action.action === 'update') {
            const updateMask = action.update_mask ?? undefined;
            if (updateMask?.some((field) => !isSupportedConnectionUpdateField(field))) {
              return reply.code(400).send({ detail: 'The connection update mask contains an unsupported field.' });
            }
          }
        }

        const response: {
          create: BulkActionApiResponse | null;
          update: BulkActionApiResponse | null;
          delete: BulkActionApiResponse | null;
        } = { create: null, update: null, delete: null };
        for (const action of request.body.actions) {
          const result = response[action.action] ?? { success: [], errors: [] };
          response[action.action] = result;
          if (action.action === 'create') {
            const policy = action.action_on_existence ?? 'fail';
            const ids = action.entities.map((body) => body.connection_id);
            const seenIds = new Set<string>();
            const duplicateIds = ids.filter((id) => {
              if (seenIds.has(id)) return true;
              seenIds.add(id);
              return false;
            });
            const existingIds: string[] = [];
            for (const id of new Set(ids)) {
              if (await this.#metadataStore.getConnection(id) !== null) existingIds.push(id);
            }
            const conflicts = [...new Set([...existingIds, ...duplicateIds])];
            if (policy === 'fail' && conflicts.length > 0) {
              result.errors.push({
                error: `The connections with these connection_ids: ${conflicts} already exist.`,
                status_code: 409,
              });
              continue;
            }
            for (const body of action.entities) {
              const input = normalizedBodies.get(body)!;
              const existing = await this.#metadataStore.getConnection(body.connection_id);
              if (existing !== null) {
                if (policy === 'skip') continue;
                const updated = await applyBulkResourceMutation(() => this.#metadataStore.updateConnection(
                  body.connection_id,
                  connectionChangesFromBody(body, input, existing),
                  this.#resourceExpectation(request, 'connection', body.connection_id),
                ), result);
                if (updated !== null) result.success.push(body.connection_id);
                continue;
              }
              const errorCount = result.errors.length;
              const created = await applyBulkResourceMutation(() => this.#metadataStore.createConnection(input), result);
              if (created === null) {
                if (result.errors.length === errorCount) {
                  result.errors.push({
                    error: `The connection with connection_id: \`${body.connection_id}\` already exists.`,
                    status_code: 409,
                  });
                }
              } else {
                result.success.push(body.connection_id);
              }
            }
          } else if (action.action === 'update') {
            const policy = action.action_on_non_existence ?? 'fail';
            const ids = action.entities.map((body) => body.connection_id);
            const existingIds: string[] = [];
            for (const id of new Set(ids)) {
              if (await this.#metadataStore.getConnection(id) !== null) existingIds.push(id);
            }
            const missingIds = [...new Set(ids)].filter((id) => !existingIds.includes(id));
            if (policy === 'fail' && missingIds.length > 0) {
              result.errors.push({
                error: `The connections with these connection_ids: ${missingIds} were not found.`,
                status_code: 404,
              });
              continue;
            }
            const updateMask = action.update_mask === null || action.update_mask?.length === 0
              ? undefined
              : action.update_mask;
            for (const body of action.entities) {
              const existing = await this.#metadataStore.getConnection(body.connection_id);
              if (existing === null) continue;
              const updated = await applyBulkResourceMutation(() => this.#metadataStore.updateConnection(
                body.connection_id,
                connectionChangesFromBody(body, normalizedBodies.get(body)!, existing, updateMask ?? undefined),
                this.#resourceExpectation(request, 'connection', body.connection_id),
              ), result);
              if (updated !== null) result.success.push(body.connection_id);
            }
          } else {
            const policy = action.action_on_non_existence ?? 'fail';
            const ids = action.entities.map(connectionIdFromBulkDelete);
            const uniqueIds = [...new Set(ids)];
            const existingIds: string[] = [];
            for (const id of uniqueIds) {
              if (await this.#metadataStore.getConnection(id) !== null) existingIds.push(id);
            }
            const missingIds = uniqueIds.filter((id) => !existingIds.includes(id));
            if (policy === 'fail' && missingIds.length > 0) {
              result.errors.push({
                error: `The connections with these connection_ids: ${missingIds} were not found.`,
                status_code: 404,
              });
              continue;
            }
            for (const id of ids) {
              const deleted = await applyBulkResourceMutation(() => this.#metadataStore.deleteConnection(
                id, this.#resourceExpectation(request, 'connection', id),
              ), result);
              if (deleted) result.success.push(id);
            }
          }
        }
        return response;
      },
    );

    this.app.get<{ Params: ConnectionPath }>(
      '/api/v2/connections/:connection_id',
      { schema: connectionParamsSchema },
      async (request, reply) => {
        const connection = await this.#metadataStore.getConnection(request.params.connection_id);
        if (connection !== null && !await this.#canAuthorizeTeam(request, 'connection', 'read', connection.teamName)) {
          return reply.code(403).send({ detail: 'Not authorized' });
        }
        return connection === null
          ? notFound(reply, `The Connection with connection_id: \`${request.params.connection_id}\` was not found.`)
          : reply.send(serializeConnection(connection));
      },
    );

    this.app.patch<{ Params: ConnectionPath; Querystring: ConnectionUpdateQuery; Body: ConnectionBody }>(
      '/api/v2/connections/:connection_id',
      {
        schema: {
          ...connectionParamsSchema,
          ...connectionBodySchema,
          ...connectionUpdateQuerySchema,
        },
      },
      async (request, reply) => {
        const connectionId = request.params.connection_id;
        if (request.body.connection_id !== connectionId) {
          return reply.code(400).send({ detail: 'The connection_id in the request body does not match the URL parameter.' });
        }
        const updateMask = request.query.update_mask === undefined
          ? undefined
          : typeof request.query.update_mask === 'string'
            ? [request.query.update_mask]
            : request.query.update_mask;
        if (updateMask?.some((field) => !isSupportedConnectionUpdateField(field))) {
          return reply.code(400).send({ detail: 'The connection update mask contains an unsupported field.' });
        }
        const existing = await this.#metadataStore.getConnection(connectionId);
        if (existing === null) {
          return notFound(reply, `The Connection with connection_id: \`${connectionId}\` was not found.`);
        }
        let normalized: ConnectionInput;
        try {
          normalized = connectionInputFromBody(request.body);
        } catch (error) {
          return reply.code(422).send({ detail: error instanceof Error ? error.message : 'Connection extra is invalid.' });
        }
        const changes = connectionChangesFromBody(request.body, normalized, existing, updateMask);
        const change = await applyResourceMutation(() => this.#metadataStore.updateConnection(
          connectionId, changes, this.#resourceExpectation(request, 'connection', connectionId),
        ));
        if ('error' in change) return reply.code(change.error.status_code).send({ detail: change.error.error });
        const connection = change.value;
        if (connection !== null && !await this.#canAuthorizeTeam(request, 'connection', 'update', connection.teamName)) {
          return reply.code(403).send({ detail: 'Not authorized' });
        }
        return connection === null
          ? notFound(reply, `The Connection with connection_id: \`${connectionId}\` was not found.`)
          : reply.send(serializeConnection(connection));
      },
    );

    this.app.delete<{ Params: ConnectionPath }>(
      '/api/v2/connections/:connection_id',
      { schema: connectionParamsSchema },
      async (request, reply) => {
        const deleted = await this.#metadataStore.deleteConnection(
          request.params.connection_id, this.#resourceExpectation(request, 'connection', request.params.connection_id),
        );
        return deleted
          ? reply.code(204).send()
          : notFound(reply, `The Connection with connection_id: \`${request.params.connection_id}\` was not found.`);
      },
    );

    this.app.get<{ Querystring: VariableListQuery }>(
      '/api/v2/variables',
      { schema: variableListSchema },
      async (request) => {
        const orderBy = request.query.order_by;
        const primaryOrder = Array.isArray(orderBy) ? orderBy[0] : orderBy;
        const descending = primaryOrder === '-key' || primaryOrder === '-id';
        const visibleTeamNames = await this.#visibleTeamNames(request, 'variable');
        const page = await this.#metadataStore.listVariables({
          ...(visibleTeamNames === undefined ? {} : { visibleTeamNames }),
          limit: request.query.limit ?? 50,
          offset: request.query.offset ?? 0,
          ...(request.query.variable_key_pattern === undefined
            ? {}
            : { variableKeyPattern: request.query.variable_key_pattern }),
          ...(request.query.variable_key_prefix_pattern === undefined
            ? {}
            : { variableKeyPrefixPattern: request.query.variable_key_prefix_pattern }),
          descending,
        });
        return {
          variables: page.items.map(serializeVariable),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.post<{ Body: VariableBody }>(
      '/api/v2/variables',
      { schema: variableBodySchema },
      async (request, reply) => {
        const value = serializeVariableValue(request.body.value);
        const change = await applyResourceMutation(() => this.#metadataStore.createVariable(
          request.body.key,
          value,
          request.body.description,
          new Date(), request.body.team_name ?? null,
        ));
        if ('error' in change) return reply.code(change.error.status_code).send({ detail: change.error.error });
        const variable = change.value;
        if (variable !== null && !await this.#canAuthorizeTeam(request, 'variable', 'create', variable.teamName)) {
          return reply.code(403).send({ detail: 'Not authorized' });
        }
        return variable === null
          ? reply.code(409).send({ detail: 'A variable with this key already exists.' })
          : reply.code(201).send(serializeVariable(variable));
      },
    );

    this.app.patch<{ Body: BulkVariableBody }>(
      '/api/v2/variables',
      { schema: bulkVariableSchema },
      async (request) => {
        const response: BulkVariableApiResponse = { create: null, update: null, delete: null };
        for (const action of request.body.actions) {
          const result = response[action.action] ?? { success: [], errors: [] };
          response[action.action] = result;

          if (action.action === 'create') {
            const policy = action.action_on_existence ?? 'fail';
            const existingKeys = new Set<string>();
            for (const key of new Set(action.entities.map(({ key }) => key))) {
              if (await this.#metadataStore.getVariable(key) !== null) {
                existingKeys.add(key);
              }
            }
            if (policy === 'fail' && existingKeys.size > 0) {
              result.errors.push({
                error: `The variables with these keys: ${[...existingKeys]} already exist.`,
                status_code: 409,
              });
              continue;
            }
            for (const body of action.entities) {
              if (existingKeys.has(body.key) && policy === 'skip') {
                continue;
              }
              const value = serializeVariableValue(body.value);
              if (existingKeys.has(body.key)) {
                const updated = await applyBulkResourceMutation(async () => this.#metadataStore.updateVariable(body.key,
                  await resolveVariableUpdateValue(this.#metadataStore, body.key, value), body.description ?? null,
                  new Date(), body.team_name, this.#resourceExpectation(request, 'variable', body.key)), result);
                if (updated !== null) result.success.push(body.key);
              } else {
                const errorCount = result.errors.length;
                const created = await applyBulkResourceMutation(() => this.#metadataStore.createVariable(
                  body.key, value, body.description, new Date(), body.team_name ?? null), result);
                if (created !== null) result.success.push(body.key);
                else if (result.errors.length === errorCount) {
                  result.errors.push({ error: 'A variable with this key already exists.', status_code: 409 });
                }
              }
            }
            continue;
          }

          if (action.action === 'update') {
            const policy = action.action_on_non_existence ?? 'fail';
            const existingKeys = new Set<string>();
            for (const key of new Set(action.entities.map(({ key }) => key))) {
              if (await this.#metadataStore.getVariable(key) !== null) {
                existingKeys.add(key);
              }
            }
            const missingKeys = [...new Set(action.entities.map(({ key }) => key))]
              .filter((key) => !existingKeys.has(key));
            if (policy === 'fail' && missingKeys.length > 0) {
              result.errors.push({
                error: `The variables with these keys: ${missingKeys} were not found.`,
                status_code: 404,
              });
              continue;
            }
            const updateMask = action.update_mask == null || action.update_mask.length === 0
              ? undefined
              : action.update_mask;
            if (updateMask?.includes('key')) {
              result.errors.push({
                error: "Update not allowed: the following fields are immutable and cannot be modified: {'key'}",
                status_code: 400,
              });
              continue;
            }
            for (const body of action.entities) {
              if (!existingKeys.has(body.key)) {
                continue;
              }
              const value = updateMask === undefined || updateMask.includes('value')
                ? await resolveVariableUpdateValue(this.#metadataStore, body.key, serializeVariableValue(body.value))
                : undefined;
              const description = updateMask === undefined || updateMask.includes('description')
                ? body.description
                : undefined;
              const updated = await applyBulkResourceMutation(() => this.#metadataStore.updateVariable(
                body.key, value, description, new Date(),
                updateMask === undefined || updateMask.includes('team_name') ? body.team_name : undefined,
                this.#resourceExpectation(request, 'variable', body.key),
              ), result);
              if (updated !== null) {
                result.success.push(body.key);
              }
            }
            continue;
          }

          const policy = action.action_on_non_existence ?? 'fail';
          const keys = action.entities.map((entity) => typeof entity === 'string' ? entity : entity.key);
          const uniqueKeys = [...new Set(keys)];
          const existingKeys = new Set<string>();
          for (const key of uniqueKeys) {
            if (await this.#metadataStore.getVariable(key) !== null) {
              existingKeys.add(key);
            }
          }
          const missingKeys = uniqueKeys.filter((key) => !existingKeys.has(key));
          if (policy === 'fail' && missingKeys.length > 0) {
            result.errors.push({
              error: `The variables with these keys: ${missingKeys} were not found.`,
              status_code: 404,
            });
            continue;
          }
          for (const key of uniqueKeys) {
            if (!existingKeys.has(key)) {
              continue;
            }
            if (await applyBulkResourceMutation(() => this.#metadataStore.deleteVariable(
              key, this.#resourceExpectation(request, 'variable', key),
            ), result)) {
              result.success.push(key);
            }
          }
        }
        return response;
      },
    );

    this.app.get<{ Params: VariablePath }>(
      '/api/v2/variables/*',
      { schema: variableParamsSchema },
      async (request, reply) => {
        const variable = await this.#metadataStore.getVariable(request.params['*']);
        if (variable !== null && !await this.#canAuthorizeTeam(request, 'variable', 'read', variable.teamName)) {
          return reply.code(403).send({ detail: 'Not authorized' });
        }
        return variable === null
          ? notFound(reply, 'Variable "' + request.params['*'] + '" was not found.')
          : reply.send(serializeVariable(variable));
      },
    );

    this.app.patch<{ Params: VariablePath; Querystring: VariableUpdateQuery; Body: VariableBody }>(
      '/api/v2/variables/*',
      {
        schema: {
          ...variableParamsSchema,
          ...variableBodySchema,
          ...variableUpdateQuerySchema,
        },
      },
      async (request, reply) => {
        const key = request.params['*'];
        if (request.body.key !== key) {
          return reply.code(400).send({ detail: 'The variable key must match the request path.' });
        }
        const updateMask = request.query.update_mask === undefined
          ? undefined
          : Array.isArray(request.query.update_mask)
            ? request.query.update_mask
            : [request.query.update_mask];
        if (updateMask?.some((field) => !['key', 'value', 'description', 'team_name'].includes(field))) {
          return reply.code(400).send({ detail: 'The variable update mask contains an unsupported field.' });
        }
        const change = await applyResourceMutation(async () => this.#metadataStore.updateVariable(
          key,
          updateMask === undefined || updateMask.includes('value')
            ? await resolveVariableUpdateValue(this.#metadataStore, key, serializeVariableValue(request.body.value))
            : undefined,
          updateMask === undefined || updateMask.includes('description')
            ? request.body.description
            : undefined,
          new Date(),
          updateMask === undefined || updateMask.includes('team_name') ? request.body.team_name : undefined,
          this.#resourceExpectation(request, 'variable', key),
        ));
        if ('error' in change) return reply.code(change.error.status_code).send({ detail: change.error.error });
        const variable = change.value;
        if (variable !== null && !await this.#canAuthorizeTeam(request, 'variable', 'update', variable.teamName)) {
          return reply.code(403).send({ detail: 'Not authorized' });
        }
        return variable === null
          ? notFound(reply, 'Variable "' + key + '" was not found.')
          : reply.send(serializeVariable(variable));
      },
    );

    this.app.delete<{ Params: VariablePath }>(
      '/api/v2/variables/*',
      { schema: variableParamsSchema },
      async (request, reply) => {
        const deleted = await this.#metadataStore.deleteVariable(
          request.params['*'], this.#resourceExpectation(request, 'variable', request.params['*']),
        );
        return deleted
          ? reply.code(204).send()
          : notFound(reply, 'Variable "' + request.params['*'] + '" was not found.');
      },
    );

    this.app.get<{ Querystring: PoolListQuery }>('/api/v2/pools', { schema: poolListSchema }, async (request) => {
      const query = request.query;
      const visibleTeamNames = await this.#visibleTeamNames(request, 'pool');
      const page = await this.#metadataStore.listPools({
        ...(visibleTeamNames === undefined ? {} : { visibleTeamNames }),
        ...(query.limit === undefined ? {} : { limit: query.limit }),
        ...(query.offset === undefined ? {} : { offset: query.offset }),
        ...(query.pool_name_pattern === undefined ? {} : { namePattern: query.pool_name_pattern }),
        ...(query.pool_name_prefix_pattern === undefined ? {} : { namePrefixPattern: query.pool_name_prefix_pattern }),
        orderBy: queryStringValues(query.order_by) ?? ['id'],
      });
      return {
        pools: page.items.map(serializePool),
        total_entries: page.totalEntries,
      };
    });

    this.app.patch<{ Body: BulkPoolBody }>(
      '/api/v2/pools',
      { schema: bulkPoolSchema },
      async (request) => {
        const response: BulkPoolApiResponse = { create: null, update: null, delete: null };
        for (const action of request.body.actions) {
          const result = response[action.action] ?? { success: [], errors: [] };
          response[action.action] = result;

          if (action.action === 'create') {
            const policy = action.action_on_existence ?? 'fail';
            const names = action.entities.map(poolBodyName);
            const seenNames = new Set<string>();
            const duplicateNames = names.filter((name) => {
              if (seenNames.has(name)) return true;
              seenNames.add(name);
              return false;
            });
            const existingNames: string[] = [];
            for (const name of new Set(names)) {
              if (await this.#metadataStore.getPoolRecord(name) !== null) existingNames.push(name);
            }
            const conflicts = [...new Set([...existingNames, ...duplicateNames])];
            if (policy === 'fail' && conflicts.length > 0) {
              result.errors.push({
                error: `The pools with these pool names: ${conflicts} already exist.`,
                status_code: 409,
              });
              continue;
            }
            for (const body of action.entities) {
              const name = poolBodyName(body);
              const existing = await this.#metadataStore.getPoolRecord(name);
              if (existing !== null) {
                if (policy === 'skip') continue;
                if (policy === 'fail') {
                  result.errors.push({
                    error: `The pool with name: \`${name}\` already exists.`,
                    status_code: 409,
                  });
                  continue;
                }
                const updated = await applyBulkResourceMutation(() => this.#metadataStore.updatePool(name, {
                  slots: body.slots,
                  ...(body.description === undefined ? {} : { description: body.description }),
                  ...(body.include_deferred === undefined ? {} : { includeDeferred: body.include_deferred }),
                  ...(body.team_name === undefined ? {} : { teamName: body.team_name }),
                }, this.#resourceExpectation(request, 'pool', name)), result);
                if (updated) result.success.push(name);
                continue;
              }
              const created = await applyBulkResourceMutation(() => this.#metadataStore.tryCreatePool({
                poolName: name,
                slots: body.slots,
                description: body.description ?? null,
                includeDeferred: body.include_deferred ?? false,
                teamName: body.team_name ?? null,
              }), result);
              if (created === null) continue;
              if (created) {
                result.success.push(name);
              } else if (policy === 'skip') {
                continue;
              } else if (policy === 'overwrite') {
                const updated = await applyBulkResourceMutation(() => this.#metadataStore.updatePool(name, {
                  slots: body.slots,
                  ...(body.description === undefined ? {} : { description: body.description }),
                  ...(body.include_deferred === undefined ? {} : { includeDeferred: body.include_deferred }),
                  ...(body.team_name === undefined ? {} : { teamName: body.team_name }),
                }, this.#resourceExpectation(request, 'pool', name)), result);
                if (updated) result.success.push(name);
              } else {
                result.errors.push({
                  error: `The pool with name: \`${name}\` already exists.`,
                  status_code: 409,
                });
              }
            }
            continue;
          }

          if (action.action === 'update') {
            const policy = action.action_on_non_existence ?? 'fail';
            const names = [...new Set(action.entities.map(poolBodyName))];
            const existingNames = new Set<string>();
            for (const name of names) {
              if (await this.#metadataStore.getPoolRecord(name) !== null) existingNames.add(name);
            }
            const missingNames = names.filter((name) => !existingNames.has(name));
            if (policy === 'fail' && missingNames.length > 0) {
              result.errors.push({
                error: `The pools with these pool names: ${missingNames} were not found.`,
                status_code: 404,
              });
              continue;
            }
            const updateMask = action.update_mask;
            for (const body of action.entities) {
              const name = poolBodyName(body);
              if (!existingNames.has(name)) continue;
              if (name === 'default_pool' &&
                  (updateMask == null || updateMask.length === 0 ||
                    updateMask.some((field) => !['slots', 'include_deferred'].includes(field.trim())))) {
                result.errors.push({
                  error: 'Only slots and included_deferred can be modified on Default Pool',
                  status_code: 400,
                });
                break;
              }
              const useField = (field: string): boolean =>
                updateMask == null || updateMask.length === 0 || updateMask.includes(field);
              const changes = {
                ...(useField('slots') ? { slots: body.slots } : {}),
                ...(!useField('description') || body.description === undefined
                  ? {}
                  : { description: body.description }),
                ...(!useField('include_deferred') || body.include_deferred === undefined
                  ? {}
                  : { include_deferred: body.include_deferred }),
              };
              const updated = await applyBulkResourceMutation(() => this.#metadataStore.updatePool(name, {
                ...(changes.slots === undefined ? {} : { slots: changes.slots }),
                ...(changes.description === undefined ? {} : { description: changes.description }),
                ...(changes.include_deferred === undefined ? {} : { includeDeferred: changes.include_deferred }),
                ...(!useField('team_name') || body.team_name === undefined ? {} : { teamName: body.team_name }),
              }, this.#resourceExpectation(request, 'pool', name)), result);
              if (updated) result.success.push(name);
            }
            continue;
          }

          const names = [...new Set(action.entities.map((entity) =>
            typeof entity === 'string' ? entity : poolBodyName(entity)))];
          if (names.includes('default_pool')) {
            result.errors.push({ error: "Default Pool can't be deleted", status_code: 400 });
            continue;
          }
          const policy = action.action_on_non_existence ?? 'fail';
          const existingNames = new Set<string>();
          for (const name of names) {
            if (await this.#metadataStore.getPoolRecord(name) !== null) existingNames.add(name);
          }
          const missingNames = names.filter((name) => !existingNames.has(name));
          if (policy === 'fail' && missingNames.length > 0) {
            result.errors.push({
              error: `The pools with these pool names: ${missingNames} were not found.`,
              status_code: 404,
            });
            continue;
          }
          for (const name of names) {
            if (!existingNames.has(name)) continue;
            const deleted = await applyBulkResourceMutation(() => this.#metadataStore.deletePool(
              name, this.#resourceExpectation(request, 'pool', name),
            ), result);
            if (deleted === null) continue;
            if (deleted) {
              result.success.push(name);
            } else {
              result.errors.push({ error: `Pool \`${name}\` has active or scheduled tasks.`, status_code: 409 });
            }
          }
        }
        return response;
      },
    );

    const readPool = async (request: FastifyRequest<{ Params: PoolPath }>, reply: FastifyReply) => {
      const name = poolNameFromPath(request.params);
      if (name === null) return notFound(reply, 'Pool was not found.');
      const pool = await this.#metadataStore.getPoolRecord(name);
      if (pool !== null && !await this.#canAuthorizeTeam(request, 'pool', 'read', pool.teamName ?? null)) {
        return reply.code(403).send({ detail: 'Not authorized' });
      }
      return pool === null ? notFound(reply, 'Pool "' + name + '" was not found.') : serializePool(pool);
    };
    this.app.get<{ Params: PoolPath }>('/api/v2/pools/:pool_name', readPool);
    this.app.get<{ Params: PoolPath }>('/api/v2/pools/*', readPool);

    this.app.post<{ Body: CreatePoolBody }>('/api/v2/pools', { schema: createPoolSchema }, async (request, reply) => {
      const name = poolBodyName(request.body);
      if (name.trim().length === 0) {
        return reply.code(400).send({ detail: 'Pool name must not be empty.' });
      }
      const change = await applyResourceMutation(() => this.#metadataStore.tryCreatePool({
        poolName: name,
        slots: request.body.slots,
        description: request.body.description ?? null,
        includeDeferred: request.body.include_deferred ?? false,
        teamName: request.body.team_name ?? null,
      }));
      if ('error' in change) return reply.code(change.error.status_code).send({ detail: change.error.error });
      if (!change.value) {
        return reply.code(409).send({ detail: 'A pool with this name already exists.' });
      }
      const pool = await this.#metadataStore.getPoolRecord(name);
      if (pool === null) {
        return reply.code(500).send({ detail: 'The created pool could not be read.' });
      }
      if (!await this.#canAuthorizeTeam(request, 'pool', 'create', pool.teamName ?? null)) {
        return reply.code(403).send({ detail: 'Not authorized' });
      }
      return reply.code(201).send(serializePool(pool));
    });

    const patchPool = async (
      request: FastifyRequest<{ Params: PoolPath; Body: UpdatePoolBody; Querystring: UpdatePoolQuery }>, reply: FastifyReply,
    ) => {
      const name = poolNameFromPath(request.params);
      if (name === null) return notFound(reply, 'Pool was not found.');
      const body = request.body;
      const bodyName = body.pool ?? body.name;
      if (bodyName != null && bodyName !== name) {
        return reply.code(400).send({ detail: 'The pool name must match the request path.' });
      }
      const mask = queryStringValues(request.query.update_mask);
      if (name === 'default_pool' && (mask === undefined || mask.length === 0 ||
          mask.some((field) => !['slots', 'include_deferred'].includes(field.trim())))) {
        return reply.code(400).send({ detail: 'Only slots and include_deferred can be modified on the default pool.' });
      }
      const useField = (field: string): boolean => mask === undefined || mask.length === 0 || mask.includes(field);
      if ((useField('slots') && body.slots === null) ||
          (useField('include_deferred') && body.include_deferred === null)) {
        return reply.code(422).send({ detail: 'Pool slots and include_deferred cannot be null.' });
      }
      const change = await applyResourceMutation(() => this.#metadataStore.updatePool(name, {
        ...(!useField('slots') || body.slots == null ? {} : { slots: body.slots }),
        ...(!useField('description') || body.description === undefined ? {} : { description: body.description }),
        ...(!useField('include_deferred') || body.include_deferred == null
          ? {}
          : { includeDeferred: body.include_deferred }),
        ...(!useField('team_name') || body.team_name === undefined ? {} : { teamName: body.team_name }),
      }, this.#resourceExpectation(request, 'pool', name)));
      if ('error' in change) return reply.code(change.error.status_code).send({ detail: change.error.error });
      if (!change.value) {
        return notFound(reply, 'Pool "' + name + '" was not found.');
      }
      const pool = await this.#metadataStore.getPoolRecord(name);
      if (pool !== null && !await this.#canAuthorizeTeam(request, 'pool', 'update', pool.teamName ?? null)) {
        return reply.code(403).send({ detail: 'Not authorized' });
      }
      return pool === null ? notFound(reply, 'Pool "' + name + '" was not found.') : serializePool(pool);
    };
    this.app.patch<{ Params: PoolPath; Body: UpdatePoolBody; Querystring: UpdatePoolQuery }>(
      '/api/v2/pools/:pool_name', { schema: updatePoolSchema }, patchPool,
    );
    this.app.patch<{ Params: PoolPath; Body: UpdatePoolBody; Querystring: UpdatePoolQuery }>(
      '/api/v2/pools/*', { schema: updatePoolSchema }, patchPool,
    );

    const deletePool = async (request: FastifyRequest<{ Params: PoolPath }>, reply: FastifyReply) => {
      const name = poolNameFromPath(request.params);
      if (name === null) return notFound(reply, 'Pool was not found.');
      if (name === 'default_pool') {
        return reply.code(400).send({ detail: 'The default_pool cannot be deleted.' });
      }
      const pool = await this.#metadataStore.getPoolRecord(name);
      if (pool === null) {
        return notFound(reply, 'Pool "' + name + '" was not found.');
      }
      if (pool.occupiedSlots + pool.scheduledSlots > 0) {
        return reply.code(409).send({ detail: 'A pool with active or scheduled tasks cannot be deleted.' });
      }
      const deleted = await this.#metadataStore.deletePool(name, this.#resourceExpectation(request, 'pool', name));
      if (!deleted) {
        return reply.code(409).send({ detail: 'A pool with active or scheduled tasks cannot be deleted.' });
      }
      return reply.code(204).send();
    };
    this.app.delete<{ Params: PoolPath }>('/api/v2/pools/:pool_name', deletePool);
    this.app.delete<{ Params: PoolPath }>('/api/v2/pools/*', deletePool);

    this.app.get<{ Querystring: AssetListQuery }>(
      '/api/v2/assets',
      { schema: assetListSchema },
      async (request) => {
        const query = request.query;
        const dagIds = queryStringValues(query.dag_ids) ?? [];
        const page = await this.#metadataStore.listAssets({
          ...(query.limit === undefined ? {} : { limit: query.limit }),
          ...(query.offset === undefined ? {} : { offset: query.offset }),
          ...(query.name_pattern === undefined ? {} : { namePattern: query.name_pattern }),
          ...(query.name_prefix_pattern === undefined ? {} : { namePrefixPattern: query.name_prefix_pattern }),
          ...(query.uri_pattern === undefined ? {} : { uriPattern: query.uri_pattern }),
          ...(query.uri_prefix_pattern === undefined ? {} : { uriPrefixPattern: query.uri_prefix_pattern }),
          uri: queryStringValues(query.uri) ?? [],
          dagIds: dagIds.length === 1 ? dagIds[0]!.split(',') : dagIds,
          onlyActive: query.only_active ?? true,
          orderBy: queryStringValues(query.order_by) ?? ['id'],
        });
        const uris = page.items.map((asset) => asset.uri);
        const [references, aliases, metadata] = await Promise.all([
          listAssetReferencesForUris(this.#metadataStore, uris),
          this.#metadataStore.listAssetAliasesForAssetUris(uris),
          this.#metadataStore.getAssetResponseMetadataForUris(uris),
        ]);
        return {
          assets: page.items.map((asset) =>
            serializeAsset(asset, references.get(asset.uri), aliases.get(asset.uri), metadata.get(asset.uri)),
          ),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.get<{ Querystring: AssetAliasListQuery }>(
      '/api/v2/assets/aliases',
      { schema: assetAliasListSchema },
      async (request) => {
        const query = request.query;
        const page = await this.#metadataStore.listAssetAliases({
          ...(query.limit === undefined ? {} : { limit: query.limit }),
          ...(query.offset === undefined ? {} : { offset: query.offset }),
          ...(query.name_pattern === undefined ? {} : { namePattern: query.name_pattern }),
          ...(query.name_prefix_pattern === undefined ? {} : { namePrefixPattern: query.name_prefix_pattern }),
          orderBy: queryStringValues(query.order_by) ?? ['id'],
        });
        return {
          asset_aliases: page.items.map(serializeAssetAlias),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.get<{ Params: AssetAliasPath }>(
      '/api/v2/assets/aliases/:asset_alias_id',
      async (request, reply) => {
        const assetAliasId = parseAssetId(request.params.asset_alias_id);
        if (assetAliasId === null) {
          return reply.code(400).send({ detail: 'asset_alias_id must be a positive integer.' });
        }
        const alias = await this.#metadataStore.getAssetAliasRecord(assetAliasId);
        return alias === null
          ? notFound(reply, `Asset alias "${assetAliasId}" was not found.`)
          : serializeAssetAlias(alias);
      },
    );

    this.app.get<{ Params: AssetPath }>('/api/v2/assets/:asset_id', async (request, reply) => {
      const assetId = parseAssetId(request.params.asset_id);
      if (assetId === null) {
        return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
      }
      const asset = await this.#metadataStore.getAssetRecord(assetId);
      if (asset === null) {
        return notFound(reply, `Asset "${assetId}" was not found.`);
      }
      const [references, aliases, metadata] = await Promise.all([
        listAssetReferencesForUris(this.#metadataStore, [asset.uri]),
        this.#metadataStore.listAssetAliasesForAssetUris([asset.uri]),
        this.#metadataStore.getAssetResponseMetadataForUris([asset.uri]),
      ]);
      return serializeAsset(asset, references.get(asset.uri), aliases.get(asset.uri), metadata.get(asset.uri));
    });

    this.app.post<{ Params: AssetPath; Body: MaterializeAssetBody }>(
      '/api/v2/assets/:asset_id/materialize',
      { schema: materializeAssetSchema },
      async (request, reply) => {
        const assetId = parseAssetId(request.params.asset_id);
        if (assetId === null) return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
        try {
          const producer = await resolveAssetMaterializer(this.#metadataStore, assetId);
          if (request.body.drain_dag === true && !(await this.#canDrainDag(request, producer.definition.dagId))) {
            return reply.code(403).send({ detail: 'Draining requires permission to edit the DAG.' });
          }
          const { dag, record } = await createAssetMaterializationDagRun(this.#metadataStore, {
            dagId: producer.definition.dagId,
            runId: request.body.dag_run_id ?? null,
            logicalDate: parseApiDate(request.body.logical_date, 'logical_date'),
            dataIntervalStart: parseApiDate(request.body.data_interval_start, 'data_interval_start'),
            dataIntervalEnd: parseApiDate(request.body.data_interval_end, 'data_interval_end'),
            runAfter: parseApiDate(request.body.run_after, 'run_after'),
            partitionKey: request.body.partition_key ?? null,
            conf: request.body.conf ?? {},
            note: request.body.note ?? null,
            bundleVersion: request.body.bundle_version ?? null,
            drainDag: request.body.drain_dag ?? false,
            triggeredBy: 'rest_api',
            triggeringUserName: this.#getTriggeringUserName(request),
          });
          return reply.code(200).send(await serializeDagRunWithVersions(this.#metadataStore, record, dag));
        } catch (error) {
          if (error instanceof AssetMaterializationError || error instanceof ManualDagRunError) {
            return reply.code(error.statusCode).send({ detail: error.message });
          }
          if (error instanceof ApiInputError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Querystring: AssetEventListQuery }>(
      '/api/v2/assets/events',
      { schema: assetEventListSchema },
      async (request, reply) => {
        const filters = queryStringValues(request.query.extra) ?? [];
        const entries: [string, string][] = [];
        for (const filter of filters) {
          const separator = filter.indexOf('=');
          if (separator < 0) {
            return reply.code(422).send({ detail: "Invalid extra parameter format. Expected 'key=value'." });
          }
          entries.push([filter.slice(0, separator), filter.slice(separator + 1)]);
        }
        const query = request.query;
        let page;
        try {
          page = await this.#metadataStore.listAssetEventRecords(query.asset_id, {
            ...query, extra: Object.fromEntries(entries),
            sourceDagId: query.source_dag_id, sourceTaskId: query.source_task_id,
            sourceRunId: query.source_run_id, sourceMapIndex: query.source_map_index,
            sourceTaskInstanceId: query.source_task_instance_id,
            partitionKey: query.partition_key,
            partitionKeyRegexpPattern: query.partition_key_regexp_pattern, regexpQueryTimeoutMs: this.#regexpQueryTimeoutMs,
            namePattern: query.name_pattern, namePrefixPattern: query.name_prefix_pattern,
            timestampGte: parseApiDate(query.timestamp_gte, 'timestamp_gte') ?? undefined,
            timestampGt: parseApiDate(query.timestamp_gt, 'timestamp_gt') ?? undefined,
            timestampLte: parseApiDate(query.timestamp_lte, 'timestamp_lte') ?? undefined,
            timestampLt: parseApiDate(query.timestamp_lt, 'timestamp_lt') ?? undefined,
            orderBy: query.order_by === undefined ? undefined : queryOrderBy(query.order_by, 'timestamp'),
          });
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
        const references = await this.#metadataStore.getAssetEventDagRunReferences(
          page.items.map((event) => event.eventId),
        );
        return {
          asset_events: page.items.map((event) =>
            serializeAssetEvent(event, references.get(event.eventId) ?? []),
          ),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.post<{ Body: CreateAssetEventBody }>(
      '/api/v2/assets/events',
      { schema: createAssetEventSchema },
      async (request, reply) => {
        if (request.body.team_name != null && !await this.#canAuthorizeTeam(request, 'asset', 'create', request.body.team_name)) {
          return reply.code(403).send({ detail: 'Not authorized' });
        }
        const assetRecord = await this.#metadataStore.getAssetRecord(request.body.asset_id);
        if (assetRecord === null) {
          return notFound(reply, `Asset "${request.body.asset_id}" was not found.`);
        }
        try {
          const asset = new Asset(assetRecord.uri, {
            ...(assetRecord.name === null ? {} : { name: assetRecord.name }),
            extra: assetRecord.extra,
          });
          const event = await this.#metadataStore.createAssetEvent({
            asset,
            sourceTeamName: request.body.team_name ?? null,
            extra: request.body.extra ?? {},
            partitionKey: request.body.partition_key ?? null,
            partitionDate: parseApiDate(request.body.partition_date, 'partition_date'),
          });
          const references = await this.#metadataStore.getAssetEventDagRunReferences([event.eventId]);
          return reply.code(200).send(
            serializeAssetEvent(event, references.get(event.eventId) ?? []),
          );
        } catch (error) {
          if (error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Params: AssetPath; Querystring: AssetQueuedEventQuery }>(
      '/api/v2/assets/:asset_id/queuedEvents',
      { schema: assetQueuedEventSchema },
      async (request, reply) => {
        const assetId = parseAssetId(request.params.asset_id);
        if (assetId === null) {
          return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
        }
        try {
          const before = parseApiDate(request.query.before, 'before') ?? undefined;
          const page = await this.#metadataStore.listQueuedAssetEvents({
            assetId,
            limit: request.query.limit ?? 50,
            offset: request.query.offset ?? 0,
            ...(before === undefined ? {} : { before }),
          });
          const names = await this.#metadataStore.getDagDisplayNames(page.items.map((event) => event.dagId));
          return {
            queued_events: page.items.map((event) => serializeQueuedAssetEvent(event, names.get(event.dagId))),
            total_entries: page.totalEntries,
          };
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.delete<{ Params: AssetPath; Querystring: AssetQueuedEventQuery }>(
      '/api/v2/assets/:asset_id/queuedEvents',
      { schema: assetQueuedEventSchema },
      async (request, reply) => {
        const assetId = parseAssetId(request.params.asset_id);
        if (assetId === null) {
          return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
        }
        try {
          const before = parseApiDate(request.query.before, 'before') ?? undefined;
          const deleted = await this.#metadataStore.deleteQueuedAssetEvents({
            assetId,
            ...(before === undefined ? {} : { before }),
          });
          return deleted === 0
            ? notFound(reply, 'Queue event with asset_id: `' + assetId + '` was not found')
            : reply.code(204).send();
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Params: DagPath; Querystring: AssetQueuedEventQuery }>(
      '/api/v2/dags/:dag_id/assets/queuedEvents',
      { schema: assetQueuedEventSchema },
      async (request, reply) => {
        try {
          const before = parseApiDate(request.query.before, 'before') ?? undefined;
          const page = await this.#metadataStore.listQueuedAssetEvents({
            dagId: request.params.dag_id,
            limit: request.query.limit ?? 50,
            offset: request.query.offset ?? 0,
            ...(before === undefined ? {} : { before }),
          });
          const names = await this.#metadataStore.getDagDisplayNames(page.items.map((event) => event.dagId));
          return {
            queued_events: page.items.map((event) => serializeQueuedAssetEvent(event, names.get(event.dagId))),
            total_entries: page.totalEntries,
          };
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.delete<{ Params: DagPath; Querystring: AssetQueuedEventQuery }>(
      '/api/v2/dags/:dag_id/assets/queuedEvents',
      { schema: assetQueuedEventSchema },
      async (request, reply) => {
        try {
          const before = parseApiDate(request.query.before, 'before') ?? undefined;
          const deleted = await this.#metadataStore.deleteQueuedAssetEvents({
            dagId: request.params.dag_id,
            ...(before === undefined ? {} : { before }),
          });
          return deleted === 0
            ? notFound(reply, 'Queue event with dag_id: `' + request.params.dag_id + '` was not found')
            : reply.code(204).send();
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Params: DagAssetPath; Querystring: AssetQueuedEventQuery }>(
      '/api/v2/dags/:dag_id/assets/:asset_id/queuedEvents',
      { schema: assetQueuedEventSchema },
      async (request, reply) => {
        const assetId = parseAssetId(request.params.asset_id);
        if (assetId === null) {
          return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
        }
        try {
          const before = parseApiDate(request.query.before, 'before') ?? undefined;
          const queuedEvent = await this.#metadataStore.getQueuedAssetEvent(
            request.params.dag_id,
            assetId,
            before,
          );
          if (queuedEvent === null) {
            return notFound(
              reply,
              'Queued event with dag_id: `' + request.params.dag_id + '` and asset_id: `' + assetId + '` was not found',
            );
          }
          const names = await this.#metadataStore.getDagDisplayNames([queuedEvent.dagId]);
          return serializeQueuedAssetEvent(queuedEvent, names.get(queuedEvent.dagId));
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.delete<{ Params: DagAssetPath; Querystring: AssetQueuedEventQuery }>(
      '/api/v2/dags/:dag_id/assets/:asset_id/queuedEvents',
      { schema: assetQueuedEventSchema },
      async (request, reply) => {
        const assetId = parseAssetId(request.params.asset_id);
        if (assetId === null) {
          return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
        }
        try {
          const before = parseApiDate(request.query.before, 'before') ?? undefined;
          const deleted = await this.#metadataStore.deleteQueuedAssetEvents({
            dagId: request.params.dag_id,
            assetId,
            ...(before === undefined ? {} : { before }),
          });
          return deleted === 0
            ? notFound(
                reply,
                'Queued event with dag_id: `' + request.params.dag_id + '` and asset_id: `' + assetId + '` was not found',
              )
            : reply.code(204).send();
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    const assetStateStorePath = '/api/v2/assets/:asset_id/state-store';
    this.app.get<{ Params: AssetPath; Querystring: AssetStateStoreListQuery }>(
      assetStateStorePath,
      { schema: assetStateStoreListSchema },
      async (request, reply) => {
        const assetId = parseAssetId(request.params.asset_id);
        if (assetId === null) {
          return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
        }
        if (await this.#metadataStore.getAssetRecord(assetId) === null) {
          return notFound(reply, `Asset with id ${assetId} not found`);
        }
        const page = await this.#metadataStore.listAssetStateStoreEntries(assetId, {
          limit: request.query.limit ?? 50,
          offset: request.query.offset ?? 0,
        });
        return {
          asset_state_store: page.items.map(serializeAssetStateStoreEntry),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.delete<{ Params: AssetPath }>(assetStateStorePath, async (request, reply) => {
      const assetId = parseAssetId(request.params.asset_id);
      if (assetId === null) {
        return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
      }
      if (await this.#metadataStore.getAssetRecord(assetId) === null) {
        return notFound(reply, `Asset with id ${assetId} not found`);
      }
      await this.#metadataStore.clearAssetStateStore(assetId);
      return reply.code(204).send();
    });

    this.app.get<{ Params: AssetStateStorePath }>(`${assetStateStorePath}/*`, async (request, reply) => {
      const assetId = parseAssetId(request.params.asset_id);
      if (assetId === null) {
        return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
      }
      if (await this.#metadataStore.getAssetRecord(assetId) === null) {
        return notFound(reply, `Asset with id ${assetId} not found`);
      }
      const key = request.params['*'];
      const entry = await this.#metadataStore.getAssetStateStoreEntry(assetId, key);
      return entry === null
        ? notFound(reply, `Asset state store key '${key}' not found`)
        : serializeAssetStateStoreEntry(entry);
    });

    this.app.put<{ Params: AssetStateStorePath; Body: AssetStateStoreBody }>(
      `${assetStateStorePath}/*`,
      { bodyLimit: 16 * 1024 * 1024, schema: assetStateStoreWriteSchema },
      async (request, reply) => {
        const assetId = parseAssetId(request.params.asset_id);
        if (assetId === null) {
          return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
        }
        if (await this.#metadataStore.getAssetRecord(assetId) === null) {
          return notFound(reply, `Asset with id ${assetId} not found`);
        }
        try {
          const written = await this.#metadataStore.setAssetStateStoreEntry(
            assetId,
            request.params['*'],
            request.body.value,
            { kind: 'api' },
          );
          return written ? reply.code(204).send() : notFound(reply, `Asset with id ${assetId} not found`);
        } catch (error) {
          if (error instanceof TypeError || error instanceof RangeError) {
            return reply.code(422).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.delete<{ Params: AssetStateStorePath }>(`${assetStateStorePath}/*`, async (request, reply) => {
      const assetId = parseAssetId(request.params.asset_id);
      if (assetId === null) {
        return reply.code(400).send({ detail: 'asset_id must be a positive integer.' });
      }
      if (await this.#metadataStore.getAssetRecord(assetId) === null) {
        return notFound(reply, `Asset with id ${assetId} not found`);
      }
      await this.#metadataStore.deleteAssetStateStoreEntry(assetId, request.params['*']);
      return reply.code(204).send();
    });

    this.app.get<{ Querystring: BackfillListQuery }>(
      '/api/v2/backfills',
      { schema: backfillListSchema },
      async (request, reply) => {
        const dag = await this.#metadataStore.getDagDefinitionRecord(request.query.dag_id);
        if (dag === null) {
          return notFound(reply, 'DAG "' + request.query.dag_id + '" was not found.');
        }
        try {
          const page = await this.#metadataStore.listBackfills(request.query.dag_id, {
            ...request.query, orderBy: queryStringValues(request.query.order_by),
          });
          return {
            backfills: page.items.map((backfill) => serializeBackfill(backfill, dag)),
            total_entries: page.totalEntries,
          };
        } catch (error) {
          if (error instanceof RangeError) return reply.code(400).send({ detail: error.message });
          throw error;
        }
      },
    );

    this.app.post<{ Body: CreateBackfillBody }>(
      '/api/v2/backfills/dry_run',
      { schema: createBackfillSchema },
      async (request, reply) => {
        const dag = await this.#metadataStore.getDagDefinitionRecord(request.body.dag_id);
        if (dag === null) {
          return notFound(reply, 'DAG "' + request.body.dag_id + '" was not found.');
        }
        try {
          const options = toBackfillOptions(request.body, dag.definition.rerunWithLatestVersion);
          validateDagRunConfParams(dag.definition, options.dagRunConf ?? {});
          const runInfos = planBackfillRuns(
            dag.definition,
            options.fromDate,
            options.toDate,
            options.runBackwards,
            new Date(),
            options.reprocessBehavior,
            parseBackfillPartitionWallBounds(request.body),
          );
          const eligibleRuns = await this.#metadataStore.previewBackfill(
            options.dagId,
            runInfos,
            options.reprocessBehavior ?? 'none',
          );
          return {
            backfills: eligibleRuns.map((runInfo) => ({
              logical_date: runInfo.logicalDate?.toISOString() ?? null,
              partition_key: runInfo.partitionKey ?? null,
              partition_date: runInfo.partitionDate?.toISOString() ?? null,
            })),
            total_entries: eligibleRuns.length,
          };
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.post<{ Body: CreateBackfillBody }>(
      '/api/v2/backfills',
      { schema: createBackfillSchema },
      async (request, reply) => {
        const dag = await this.#metadataStore.getDagDefinitionRecord(request.body.dag_id);
        if (dag === null) {
          return notFound(reply, 'DAG "' + request.body.dag_id + '" was not found.');
        }
        if (request.body.drain_dag === true && !(await this.#canDrainDag(request, request.body.dag_id))) {
          return reply.code(403).send({ detail: 'Draining requires permission to edit the DAG.' });
        }
        try {
          const options = toBackfillOptions(request.body, dag.definition.rerunWithLatestVersion);
          validateDagRunConfParams(dag.definition, options.dagRunConf ?? {});
          const runInfos = planBackfillRuns(
            dag.definition,
            options.fromDate,
            options.toDate,
            options.runBackwards,
            new Date(),
            options.reprocessBehavior,
            parseBackfillPartitionWallBounds(request.body),
          );
          const backfill = await this.#metadataStore.createBackfill(options, runInfos);
          return reply.code(200).send(serializeBackfill(backfill, dag));
        } catch (error) {
          if (error instanceof BackfillAlreadyActiveError || error instanceof BackfillRunIdConflictError) {
            return reply.code(409).send({ detail: error.message });
          }
          if (error instanceof BackfillNoRunsError) {
            return reply.code(422).send({ detail: error.message });
          }
          if (error instanceof ApiInputError || error instanceof TypeError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Params: BackfillPath }>(
      '/api/v2/backfills/:backfill_id',
      async (request, reply) => {
        const backfillId = parseBackfillId(request.params.backfill_id);
        if (backfillId === null) {
          return reply.code(400).send({ detail: 'backfill_id must be a positive integer.' });
        }
        const backfill = await this.#metadataStore.getBackfillRecord(backfillId);
        if (backfill === null) {
          return notFound(reply, 'Backfill "' + request.params.backfill_id + '" was not found.');
        }
        const dag = await this.#metadataStore.getDagDefinitionRecord(backfill.dagId);
        return dag === null ? notFound(reply, 'Backfill "' + backfillId + '" was not found.') : serializeBackfill(backfill, dag);
      },
    );

    this.app.get<{ Params: BackfillPath; Querystring: BackfillDagRunListQuery }>(
      '/api/v2/backfills/:backfill_id/dag_runs',
      { schema: backfillDagRunListSchema },
      async (request, reply) => {
        const backfillId = parseBackfillId(request.params.backfill_id);
        if (backfillId === null) {
          return reply.code(400).send({ detail: 'backfill_id must be a positive integer.' });
        }
        const backfill = await this.#metadataStore.getBackfillRecord(backfillId);
        if (backfill === null) {
          return notFound(reply, 'Backfill "' + request.params.backfill_id + '" was not found.');
        }
        const dag = await this.#metadataStore.getDagDefinitionRecord(backfill.dagId);
        if (dag === null) {
          return notFound(reply, 'Backfill "' + backfillId + '" was not found.');
        }
        try {
          const page = await this.#metadataStore.listBackfillDagRunRecords(backfillId, {
            ...request.query, orderBy: queryStringValues(request.query.order_by),
          });
          return {
            backfill_dag_runs: page.items.map(serializeBackfillDagRun),
            total_entries: page.totalEntries,
          };
        } catch (error) {
          if (error instanceof RangeError) return reply.code(400).send({ detail: error.message });
          throw error;
        }
      },
    );

    this.app.put<{ Params: BackfillPath }>(
      '/api/v2/backfills/:backfill_id/pause',
      async (request, reply) => this.#setBackfillPaused(request.params.backfill_id, true, reply),
    );

    this.app.put<{ Params: BackfillPath }>(
      '/api/v2/backfills/:backfill_id/unpause',
      async (request, reply) => this.#setBackfillPaused(request.params.backfill_id, false, reply),
    );

    this.app.put<{ Params: BackfillPath }>(
      '/api/v2/backfills/:backfill_id/cancel',
      async (request, reply) => {
        const backfillId = parseBackfillId(request.params.backfill_id);
        if (backfillId === null) {
          return reply.code(400).send({ detail: 'backfill_id must be a positive integer.' });
        }
        let backfill: BackfillRecord | null;
        try {
          backfill = await this.#metadataStore.cancelBackfill(backfillId);
        } catch (error) {
          if (error instanceof BackfillAlreadyCompletedError) {
            return reply.code(409).send({ detail: error.message });
          }
          throw error;
        }
        if (backfill === null) {
          return notFound(reply, 'Backfill "' + request.params.backfill_id + '" was not found.');
        }
        const dag = await this.#metadataStore.getDagDefinitionRecord(backfill.dagId);
        return dag === null ? notFound(reply, 'Backfill "' + backfillId + '" was not found.') : serializeBackfill(backfill, dag);
      },
    );

    this.app.get<{ Querystring: DagBundleListQuery }>(
      '/api/v2/dagBundles',
      { schema: dagBundleListSchema },
      async (request) => {
        const page = await this.#metadataStore.listDagBundles({
          visibleTeams: await this.#visibleDagTeams(request),
          ...(request.query.limit === undefined ? {} : { limit: request.query.limit }),
          ...(request.query.offset === undefined ? {} : { offset: request.query.offset }),
          orderBy: queryOrderBy(request.query.order_by, 'name'),
          ...(request.query.bundle_name_pattern === undefined
            ? {}
            : { bundleNamePattern: request.query.bundle_name_pattern }),
          ...(request.query.bundle_name_prefix_pattern === undefined
            ? {}
            : { bundleNamePrefixPattern: request.query.bundle_name_prefix_pattern }),
        });
        return {
          dag_bundles: page.items.map((bundle) => serializeDagBundle(bundle, false)),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.get<{ Params: DagBundlePath }>(
      '/api/v2/dagBundles/:bundle_name',
      async (request, reply) => {
        const bundle = await this.#metadataStore.getDagBundle(request.params.bundle_name);
        return bundle === null
          ? notFound(reply, 'DAG bundle "' + request.params.bundle_name + '" was not found.')
          : serializeDagBundle(bundle, true);
      },
    );

    this.app.get<{ Params: DagBundlePath; Querystring: DagBundleFileQuery }>(
      '/api/v2/dagBundles/:bundle_name/files',
      { schema: dagBundleFileListSchema },
      async (request, reply) => {
        const page = await this.#metadataStore.listDagBundleFiles(request.params.bundle_name, {
          ...(request.query.limit === undefined ? {} : { limit: request.query.limit }),
          ...(request.query.offset === undefined ? {} : { offset: request.query.offset }),
        });
        return page === null
          ? notFound(reply, 'DAG bundle "' + request.params.bundle_name + '" was not found.')
          : {
              dag_bundle_files: page.items.map(serializeDagBundleFile),
              total_entries: page.totalEntries,
            };
      },
    );

    this.app.get<{ Querystring: DagWarningListQuery }>(
      '/api/v2/dagWarnings',
      { schema: dagWarningListSchema },
      async (request) => {
        const page = await this.#metadataStore.listDagWarnings({
          visibleTeams: await this.#visibleDagTeams(request),
          ...(request.query.limit === undefined ? {} : { limit: request.query.limit }),
          ...(request.query.offset === undefined ? {} : { offset: request.query.offset }),
          orderBy: queryOrderBy(request.query.order_by, 'dag_id'),
          ...(request.query.dag_id === undefined ? {} : { dagId: request.query.dag_id }),
          ...(request.query.warning_type === undefined ? {} : { warningType: request.query.warning_type }),
        });
        const names = await this.#metadataStore.getDagDisplayNames(page.items.map((warning) => warning.dagId));
        return {
          dag_warnings: page.items.map((warning) => serializeDagWarning(warning, names.get(warning.dagId))),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.get<{ Querystring: DagImportErrorListQuery }>(
      '/api/v2/importErrors',
      { schema: dagImportErrorListSchema },
      async (request) => {
        const options: DagImportErrorListOptions = {
          ...(request.query.limit === undefined ? {} : { limit: request.query.limit }),
          ...(request.query.offset === undefined ? {} : { offset: request.query.offset }),
          orderBy: queryOrderBy(request.query.order_by, 'id'),
          ...(request.query.filename_pattern === undefined
            ? {}
            : { filenamePattern: request.query.filename_pattern }),
          ...(request.query.filename_prefix_pattern === undefined
            ? {}
            : { filenamePrefixPattern: request.query.filename_prefix_pattern }),
          ...(request.query.filename === undefined ? {} : { filename: request.query.filename }),
          ...(request.query.bundle_name === undefined ? {} : { bundleName: request.query.bundle_name }),
        };
        const page = await this.#metadataStore.listDagImportErrors({ ...options, visibleTeams: await this.#visibleDagTeams(request) });
        return {
          import_errors: page.items.map((importError) => serializeDagImportError(importError, this.#fileTokenSigningKey)),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.get<{ Params: DagImportErrorPath }>(
      '/api/v2/importErrors/:import_error_id',
      async (request, reply) => {
        const importErrorId = parsePositiveInteger(request.params.import_error_id);
        if (importErrorId === null) {
          return reply.code(422).send({ detail: 'import_error_id must be a positive integer.' });
        }
        const importError = await this.#metadataStore.getDagImportError(importErrorId);
        return importError === null
          ? notFound(reply, 'Import error "' + importErrorId + '" was not found.')
          : serializeDagImportError(importError, this.#fileTokenSigningKey);
      },
    );

    this.app.put<{ Params: DagFileTokenPath }>(
      '/api/v2/parseDagFile/:file_token',
      async (request, reply) => {
        const claims = decodeDagFileToken(request.params.file_token, this.#fileTokenSigningKey);
        if (claims === null) {
          return notFound(reply, 'DAG file token was not found.');
        }
        const bundle = await this.#metadataStore.getDagBundle(claims.bundle_name);
        if (bundle !== null && getAirflowConfigBoolean('core', 'multi_team') === true &&
            !await this.#canAuthorizeTeam(request, 'dag', 'update', bundle.teamName)) {
          return reply.code(403).send({ detail: 'Not authorized' });
        }
        if (bundle === null || !bundle.active || bundle.version === null) {
          return notFound(reply, 'DAG file was not found in an active bundle.');
        }
        const snapshot = await this.#metadataStore.getDagBundleSnapshot(claims.bundle_name, bundle.version);
        if (snapshot === null) {
          return notFound(reply, 'DAG file was not found in an active bundle.');
        }
        const fileExists = (await readDagBundleArchiveFiles(snapshot))
          .some((file) => file.relativeFileloc === claims.relative_fileloc);
        if (!fileExists) {
          return notFound(reply, 'DAG file was not found in an active bundle.');
        }
        await this.#metadataStore.enqueueDagFileReparseRequest(claims.bundle_name, claims.relative_fileloc);
        return reply.code(201).send({});
      },
    );

    this.app.patch<{ Body: BulkDagBody }>(
      '/api/v2/dags/bulk',
      { schema: bulkDagSchema },
      async (request) => {
        const response: BulkDagApiResponse = { create: null, update: null, delete: null };
        for (const action of request.body.actions) {
          const result = response[action.action] ?? { success: [], errors: [] };
          response[action.action] = result;
          if (action.action === 'create') {
            result.errors.push({
              error: 'DAG bulk create is not supported.',
              status_code: 405,
            });
            continue;
          }
          if (action.action === 'delete') {
            result.errors.push({
              error: 'DAG bulk delete is not supported. Use the delete DAG endpoint instead.',
              status_code: 405,
            });
            continue;
          }
          const updateMask = action.update_mask ?? undefined;
          if (updateMask !== undefined && updateMask !== null && updateMask.length > 0 &&
            (updateMask.length !== 1 || !['is_paused', 'scheduling_state'].includes(updateMask[0] ?? ''))) {
            result.errors.push({
              error: 'Only one of `is_paused` or `scheduling_state` can be updated through the REST API.',
              status_code: 400,
            });
            continue;
          }
          let updates: { dagId: string; schedulingState: DagSchedulingState }[];
          try {
            updates = action.entities.map((entity) => ({
              dagId: entity.dag_id,
              schedulingState: resolveDagSchedulingState(entity, updateMask ?? undefined),
            }));
          } catch (error) {
            if (error instanceof DagSchedulingStatePatchError) {
              result.errors.push({ error: error.message, status_code: error.statusCode });
              continue;
            }
            throw error;
          }
          const policy = action.action_on_non_existence ?? 'fail';
          const updateResult = await this.#metadataStore.setDagSchedulingStates(updates, policy);
          if (policy === 'fail' && updateResult.missingDagIds.length > 0) {
            result.errors.push({
              error: `The DAGs with these ids: ${[...updateResult.missingDagIds].sort()} were not found.`,
              status_code: 404,
            });
            continue;
          }
          result.success.push(...updateResult.updatedDagIds);
        }
        return response;
      },
    );

    this.app.get<{ Querystring: DagListQuery }>(
      '/api/v2/dags',
      { schema: dagListSchema },
      async (request) => {
        const dagRunStartDateGte = parseApiDate(request.query.dag_run_start_date_gte, 'dag_run_start_date_gte');
        const dagRunStartDateGt = parseApiDate(request.query.dag_run_start_date_gt, 'dag_run_start_date_gt');
        const dagRunStartDateLte = parseApiDate(request.query.dag_run_start_date_lte, 'dag_run_start_date_lte');
        const dagRunStartDateLt = parseApiDate(request.query.dag_run_start_date_lt, 'dag_run_start_date_lt');
        const dagRunEndDateGte = parseApiDate(request.query.dag_run_end_date_gte, 'dag_run_end_date_gte');
        const dagRunEndDateGt = parseApiDate(request.query.dag_run_end_date_gt, 'dag_run_end_date_gt');
        const dagRunEndDateLte = parseApiDate(request.query.dag_run_end_date_lte, 'dag_run_end_date_lte');
        const dagRunEndDateLt = parseApiDate(request.query.dag_run_end_date_lt, 'dag_run_end_date_lt');
        const page = await this.#metadataStore.listDagDefinitions({
          visibleTeams: await this.#visibleDagTeams(request),
          ...(request.query.limit === undefined ? {} : { limit: request.query.limit }),
          ...(request.query.offset === undefined ? {} : { offset: request.query.offset }),
          ...(request.query.is_favorite === undefined ? {} : { isFavorite: request.query.is_favorite }),
          ...(request.query.is_scheduled == null ? {} : { isScheduled: request.query.is_scheduled }),
          ...(request.query.tags_match_mode == null ? {} : { tagsMatchMode: request.query.tags_match_mode }),
          tags: queryStringValues(request.query.tags) ?? [],
          owners: queryStringValues(request.query.owners) ?? [],
          ...(request.query.dag_id_pattern == null ? {} : { dagIdPattern: request.query.dag_id_pattern }),
          ...(request.query.dag_id_prefix_pattern == null
            ? {}
            : { dagIdPrefixPattern: request.query.dag_id_prefix_pattern }),
          ...(request.query.dag_display_name_pattern == null
            ? {}
            : { dagDisplayNamePattern: request.query.dag_display_name_pattern }),
          ...(request.query.dag_display_name_prefix_pattern == null
            ? {}
            : { dagDisplayNamePrefixPattern: request.query.dag_display_name_prefix_pattern }),
          excludeStale: request.query.exclude_stale ?? true,
          ...(request.query.paused == null ? {} : { paused: request.query.paused }),
          ...(request.query.has_import_errors == null
            ? {}
            : { hasImportErrors: request.query.has_import_errors }),
          ...(request.query.last_dag_run_state == null
            ? {}
            : { lastDagRunState: request.query.last_dag_run_state }),
          ...(request.query.bundle_name === undefined ? {} : { bundleName: request.query.bundle_name }),
          ...(request.query.bundle_version === undefined ? {} : { bundleVersion: request.query.bundle_version }),
          ...(request.query.has_asset_schedule == null
            ? {}
            : { hasAssetSchedule: request.query.has_asset_schedule }),
          ...(request.query.asset_dependency === undefined
            ? {}
            : { assetDependency: request.query.asset_dependency }),
          ...(dagRunStartDateGte === null ? {} : { dagRunStartDateGte }),
          ...(dagRunStartDateGt === null ? {} : { dagRunStartDateGt }),
          ...(dagRunStartDateLte === null ? {} : { dagRunStartDateLte }),
          ...(dagRunStartDateLt === null ? {} : { dagRunStartDateLt }),
          ...(dagRunEndDateGte === null ? {} : { dagRunEndDateGte }),
          ...(dagRunEndDateGt === null ? {} : { dagRunEndDateGt }),
          ...(dagRunEndDateLte === null ? {} : { dagRunEndDateLte }),
          ...(dagRunEndDateLt === null ? {} : { dagRunEndDateLt }),
          dagRunStates: parseDagRunStateFilters(request.query.dag_run_state) ?? [],
          orderBy: queryStringValues(request.query.order_by) ?? ['dag_id'],
          timetableTypes: queryStringValues(request.query.timetable_type) ?? [],
        }, this.#getFavoriteUserId(request));
        const latestVersions = await this.#metadataStore.getLatestDagVersions(
          page.items.map((record) => record.definition.dagId),
        );
        return {
          dags: page.items.map((record) => serializeDag(
            record,
            latestVersions.get(record.definition.dagId) ?? null,
            this.#fileTokenSigningKey,
          )),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.patch<{
      Querystring: DagSchedulingStateListPatchQuery;
      Body: DagSchedulingStatePatchBody;
    }>(
      '/api/v2/dags',
      { schema: dagSchedulingStateListPatchSchema },
      async (request, reply) => {
        let schedulingState: DagSchedulingState;
        try {
          schedulingState = resolveDagSchedulingState(request.body, request.query.update_mask);
        } catch (error) {
          if (error instanceof DagSchedulingStatePatchError) {
            return reply.code(error.statusCode).send({ detail: error.message });
          }
          throw error;
        }
        const options: DagSchedulingStateFilterOptions = {
          visibleTeams: await this.#visibleDagTeams(request, 'update'),
          ...(request.query.limit === undefined ? {} : { limit: request.query.limit }),
          ...(request.query.offset === undefined ? {} : { offset: request.query.offset }),
          ...(request.query.dag_id_pattern === undefined ? {} : { dagIdPattern: request.query.dag_id_pattern }),
          ...(request.query.dag_id_prefix_pattern === undefined
            ? {}
            : { dagIdPrefixPattern: request.query.dag_id_prefix_pattern }),
          ...(request.query.exclude_stale === undefined ? {} : { excludeStale: request.query.exclude_stale }),
          ...(request.query.paused === undefined ? {} : { paused: request.query.paused }),
          ...(request.query.tags_match_mode === undefined ? {} : { tagsMatchMode: request.query.tags_match_mode }),
          tags: queryStringValues(request.query.tags) ?? [],
          owners: queryStringValues(request.query.owners) ?? [],
        };
        const page = await this.#metadataStore.setDagSchedulingStateForFilter(schedulingState, options);
        const latestVersions = await this.#metadataStore.getLatestDagVersions(
          page.items.map((record) => record.definition.dagId),
        );
        return {
          dags: page.items.map((record) => serializeDag(
            record,
            latestVersions.get(record.definition.dagId) ?? null,
            this.#fileTokenSigningKey,
          )),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.get<{ Querystring: DagStatsQuery }>(
      '/api/v2/dagStats',
      { schema: dagStatsSchema },
      async (request) => {
        const dagIds = request.query.dag_ids === undefined
          ? undefined
          : typeof request.query.dag_ids === 'string'
            ? [request.query.dag_ids]
            : request.query.dag_ids;
        const records = await this.#metadataStore.listDagRunStats(dagIds, await this.#visibleDagTeams(request));
        const names = await this.#metadataStore.getDagDisplayNames(records.map((record) => record.dagId));
        return {
          dags: records.map((record) => ({
            dag_id: record.dagId,
            dag_display_name: names.get(record.dagId) ?? record.dagId,
            stats: record.states.map(({ state, count }) => ({ state, count })),
          })),
          total_entries: records.length,
        };
      },
    );

    this.app.get<{ Querystring: DagTagListQuery }>(
      '/api/v2/dagTags',
      { schema: dagTagListSchema },
      async (request) => {
        const orderBy = firstQueryValue(request.query.order_by, 'name');
        const options = {
          ...(request.query.limit === undefined ? {} : { limit: request.query.limit }),
          ...(request.query.offset === undefined ? {} : { offset: request.query.offset }),
          ...(request.query.tag_name_pattern === undefined
            ? {}
            : { tagNamePattern: request.query.tag_name_pattern }),
          ...(request.query.tag_name_prefix_pattern === undefined
            ? {}
            : { tagNamePrefixPattern: request.query.tag_name_prefix_pattern }),
          descending: orderBy === '-name',
        };
        const page = await this.#metadataStore.listDagTags({ ...options, visibleTeams: await this.#visibleDagTeams(request) });
        return {
          tags: page.items,
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.get<{ Params: DagPath }>('/api/v2/dags/:dag_id', async (request, reply) => {
      const record = await this.#metadataStore.getDagDefinitionRecord(request.params.dag_id);
      if (record === null) {
        return notFound(reply, 'DAG "' + request.params.dag_id + '" was not found.');
      }
      const latestVersion = await this.#metadataStore.getDagVersion(record.definition.dagId, record.versionNumber);
      return serializeDag(record, latestVersion, this.#fileTokenSigningKey);
    });

    this.app.get<{ Params: DagPath }>(
      '/api/v2/dags/:dag_id/details',
      async (request, reply) => {
        const record = await this.#metadataStore.getDagDefinitionRecord(request.params.dag_id);
        if (record === null) {
          return notFound(reply, 'DAG "' + request.params.dag_id + '" was not found.');
        }
        const [latestVersion, activeRunsCount, isFavorite] = await Promise.all([
          this.#metadataStore.getDagVersion(record.definition.dagId, record.versionNumber),
          this.#metadataStore.countRunningDagRuns(record.definition.dagId),
          this.#metadataStore.isDagFavorite(this.#getFavoriteUserId(request), record.definition.dagId),
        ]);
        return serializeDagDetails(
          record,
          latestVersion,
          this.#fileTokenSigningKey,
          activeRunsCount,
          isFavorite,
        );
      },
    );

    this.app.post<{ Params: DagPath }>(
      '/api/v2/dags/:dag_id/favorite',
      async (request, reply) => {
        const dag = await this.#metadataStore.getDagDefinitionRecord(request.params.dag_id);
        if (dag === null) {
          return notFound(reply, `Dag with id '${request.params.dag_id}' not found`);
        }
        const created = await this.#metadataStore.addDagFavorite(
          this.#getFavoriteUserId(request),
          dag.definition.dagId,
        );
        if (!created) {
          return reply.code(409).send({ detail: 'Dag is already marked as favorite' });
        }
        return reply.code(204).send();
      },
    );

    this.app.post<{ Params: DagPath }>(
      '/api/v2/dags/:dag_id/unfavorite',
      async (request, reply) => {
        const dag = await this.#metadataStore.getDagDefinitionRecord(request.params.dag_id);
        if (dag === null) {
          return notFound(reply, `Dag with id '${request.params.dag_id}' not found`);
        }
        const removed = await this.#metadataStore.removeDagFavorite(
          this.#getFavoriteUserId(request),
          dag.definition.dagId,
        );
        if (!removed) {
          return reply.code(409).send({ detail: 'Dag is not marked as favorite' });
        }
        return reply.code(204).send();
      },
    );

    this.app.delete<{ Params: DagPath }>(
      '/api/v2/dags/:dag_id',
      async (request, reply) => {
        const result = await this.#metadataStore.deleteDagDefinition(request.params.dag_id);
        if (result === 'not_found') {
          return notFound(reply, `Dag with id: ${request.params.dag_id} was not found`);
        }
        if (result === 'conflict') {
          return reply.code(409).send({
            detail: `Task instances of dag with id: '${request.params.dag_id}' are still running`,
          });
        }
        return reply.code(204).send();
      },
    );

    this.app.patch<{
      Params: DagPath;
      Querystring: DagSchedulingStatePatchQuery;
      Body: DagSchedulingStatePatchBody;
    }>(
      '/api/v2/dags/:dag_id',
      { schema: dagSchedulingStatePatchSchema },
      async (request, reply) => {
        let schedulingState: DagSchedulingState;
        try {
          schedulingState = resolveDagSchedulingState(request.body, request.query.update_mask);
        } catch (error) {
          if (error instanceof DagSchedulingStatePatchError) {
            return reply.code(error.statusCode).send({ detail: error.message });
          }
          throw error;
        }
        const updated = await this.#metadataStore.setDagSchedulingState(request.params.dag_id, schedulingState);
        if (!updated) {
          return notFound(reply, 'DAG "' + request.params.dag_id + '" was not found.');
        }
        const record = await this.#metadataStore.getDagDefinitionRecord(request.params.dag_id);
        if (record === null) {
          return notFound(reply, 'DAG "' + request.params.dag_id + '" was not found.');
        }
        const latestVersion = await this.#metadataStore.getDagVersion(record.definition.dagId, record.versionNumber);
        return serializeDag(record, latestVersion, this.#fileTokenSigningKey);
      },
    );

    this.app.get<{ Params: DagPath; Querystring: DagVersionListQuery }>(
      '/api/v2/dags/:dag_id/dagVersions',
      { schema: dagVersionListSchema },
      async (request, reply) => {
        const dagId = request.params.dag_id === '~' ? null : request.params.dag_id;
        if (dagId !== null && await this.#metadataStore.getDagDefinitionRecord(dagId) === null) {
          return notFound(reply, 'DAG "' + dagId + '" was not found.');
        }
        const options: DagVersionListOptions = {
          visibleTeams: await this.#visibleDagTeams(request),
          ...(request.query.limit === undefined ? {} : { limit: request.query.limit }),
          ...(request.query.offset === undefined ? {} : { offset: request.query.offset }),
          orderBy: queryOrderBy(request.query.order_by, 'id'),
          ...(request.query.version_number === undefined ? {} : { versionNumber: request.query.version_number }),
          ...(request.query.bundle_name === undefined ? {} : { bundleName: request.query.bundle_name }),
          ...(request.query.bundle_version == null ? {} : { bundleVersion: request.query.bundle_version }),
        };
        const page = await this.#metadataStore.listDagVersions(dagId, options);
        const names = await this.#metadataStore.getDagDisplayNames(page.items.map((version) => version.dagId));
        return {
          dag_versions: page.items.map((version) => serializeDagVersion(version, names.get(version.dagId))),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.get<{ Params: DagPath; Querystring: DagVersionDiffQuery }>(
      '/api/v2/dags/:dag_id/dagVersions/diff',
      { schema: dagVersionDiffSchema },
      async (request, reply) => {
        const [base, target] = await Promise.all([
          this.#metadataStore.getDagVersion(request.params.dag_id, request.query.base_version_number),
          this.#metadataStore.getDagVersion(request.params.dag_id, request.query.target_version_number),
        ]);
        if (base === null || target === null) {
          return notFound(reply, 'One or both DAG versions were not found.');
        }
        return buildDagVersionDiff(
          {
            definition: base.versionData,
            bundleName: base.bundleName,
            bundleVersion: base.bundleVersion,
            relativeFileloc: base.relativeFileloc,
          },
          {
            definition: target.versionData,
            bundleName: target.bundleName,
            bundleVersion: target.bundleVersion,
            relativeFileloc: target.relativeFileloc,
          },
          base.versionNumber,
          target.versionNumber,
          request.query.max_changes ?? 500,
        );
      },
    );

    this.app.get<{ Params: DagVersionPath }>(
      '/api/v2/dags/:dag_id/dagVersions/:version_number',
      async (request, reply) => {
        const versionNumber = parsePositiveInteger(request.params.version_number);
        if (versionNumber === null) {
          return reply.code(422).send({ detail: 'version_number must be a positive integer.' });
        }
        const version = await this.#metadataStore.getDagVersion(request.params.dag_id, versionNumber);
        if (version === null) {
          return notFound(reply, 'DAG version "' + request.params.dag_id + '/' + versionNumber + '" was not found.');
        }
        const names = await this.#metadataStore.getDagDisplayNames([version.dagId]);
        return serializeDagVersion(version, names.get(version.dagId));
      },
    );

    this.app.get<{ Params: DagPath; Querystring: DagSourceQuery }>(
      '/api/v2/dagSources/:dag_id',
      { schema: dagSourceSchema },
      async (request, reply) => {
        const accept = request.headers.accept ?? '*/*';
        const contentType = dagSourceContentType(accept);
        if (contentType === null) {
          return reply.code(406).send({ detail: 'The requested source response type is not supported.' });
        }
        let versionNumber = request.query.version_number;
        if (versionNumber === undefined) {
          const dag = await this.#metadataStore.getDagDefinitionRecord(request.params.dag_id);
          if (dag === null) {
            return notFound(reply, 'DAG "' + request.params.dag_id + '" was not found.');
          }
          versionNumber = dag.versionNumber;
        }
        const version = await this.#metadataStore.getDagVersion(request.params.dag_id, versionNumber);
        if (version === null || version.bundleName === null || version.bundleVersion === null || version.relativeFileloc === null) {
          return notFound(reply, 'DAG source for version "' + request.params.dag_id + '/' + versionNumber + '" was not found.');
        }
        const bundle = await this.#metadataStore.getDagBundleSnapshot(version.bundleName, version.bundleVersion);
        if (bundle === null) {
          return notFound(reply, 'DAG source for version "' + request.params.dag_id + '/' + versionNumber + '" was not found.');
        }
        const sourceFile = (await readDagBundleArchiveFiles(bundle))
          .find((file) => file.relativeFileloc === version.relativeFileloc);
        if (sourceFile === undefined) {
          return notFound(reply, 'DAG source file "' + version.relativeFileloc + '" was not found in its bundle.');
        }
        if (contentType === 'text/plain') {
          return reply.type('text/plain; charset=utf-8').send(sourceFile.content);
        }
        const names = await this.#metadataStore.getDagDisplayNames([version.dagId]);
        return reply.send({
          content: sourceFile.content,
          dag_id: request.params.dag_id,
          version_number: version.versionNumber,
          dag_display_name: names.get(version.dagId) ?? version.dagId,
          language: version.sourceLanguage ?? dagSourceLanguage(version.relativeFileloc),
        });
      },
    );

    this.app.get<{ Params: DagPath; Querystring: TaskListQuery }>(
      '/api/v2/dags/:dag_id/tasks',
      { schema: taskListSchema },
      async (request, reply) => {
        const record = await this.#metadataStore.getDagDefinitionRecord(request.params.dag_id);
        if (record === null) {
          return notFound(reply, 'DAG "' + request.params.dag_id + '" was not found.');
        }
        const descending = request.query.order_by === '-task_id';
        const tasks = [...record.definition.tasks].sort((left, right) =>
          compareIdentifiers(left.taskId, right.taskId) * (descending ? -1 : 1),
        );
        const downstreamTaskIds = getDownstreamTaskIds(record.definition);
        const defaultPoolName = await this.#metadataStore.getDefaultTaskPoolForDag(record.definition.dagId);
        return {
          tasks: tasks.map((task) => serializeTaskDefinition(
            task,
            record.definition,
            downstreamTaskIds.get(task.taskId) ?? [],
            defaultPoolName,
          )),
          total_entries: tasks.length,
        };
      },
    );

    this.app.get<{ Params: TaskDefinitionPath }>(
      '/api/v2/dags/:dag_id/tasks/:task_id',
      async (request, reply) => {
        const record = await this.#metadataStore.getDagDefinitionRecord(request.params.dag_id);
        if (record === null) {
          return notFound(reply, 'DAG "' + request.params.dag_id + '" was not found.');
        }
        const task = record.definition.tasks.find((candidate) => candidate.taskId === request.params.task_id);
        if (task === undefined) {
          return notFound(
            reply,
            'Task "' + request.params.dag_id + '/' + request.params.task_id + '" was not found.',
          );
        }
        return serializeTaskDefinition(
          task,
          record.definition,
          getDownstreamTaskIds(record.definition).get(task.taskId) ?? [],
          await this.#metadataStore.getDefaultTaskPoolForDag(record.definition.dagId),
        );
      },
    );

    this.app.post<{ Params: DagPath; Body: TriggerDagRunBody }>(
      '/api/v2/dags/:dag_id/dagRuns',
      { schema: triggerDagRunSchema },
      async (request, reply) => {
        if (request.body.drain_dag === true && !(await this.#canDrainDag(request, request.params.dag_id))) {
          return reply.code(403).send({ detail: 'Draining requires permission to edit the DAG.' });
        }
        try {
          const { dag, record } = await createManualDagRun(this.#metadataStore, {
            dagId: request.params.dag_id,
            runId: request.body.dag_run_id ?? null,
            logicalDate: parseApiDate(request.body.logical_date, 'logical_date'),
            dataIntervalStart: parseApiDate(request.body.data_interval_start, 'data_interval_start'),
            dataIntervalEnd: parseApiDate(request.body.data_interval_end, 'data_interval_end'),
            runAfter: parseApiDate(request.body.run_after, 'run_after'),
            partitionKey: request.body.partition_key ?? null,
            conf: request.body.conf ?? {},
            note: request.body.note ?? null,
            bundleVersion: request.body.bundle_version ?? null,
            drainDag: request.body.drain_dag ?? false,
            triggeredBy: request.headers.referer ? 'ui' : 'rest_api',
            triggeringUserName: this.#getTriggeringUserName(request),
          });
          return reply.code(200).send(await serializeDagRunWithVersions(this.#metadataStore, record, dag));
        } catch (error) {
          if (error instanceof ManualDagRunError) return reply.code(error.statusCode).send({ detail: error.message });
          if (error instanceof ApiInputError || error instanceof DagRunTypeNotAllowedError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Params: DagPath; Querystring: DagRunListQuery }>(
      '/api/v2/dags/:dag_id/dagRuns',
      { schema: dagRunListSchema },
      async (request, reply) => {
        const dagId = request.params.dag_id;
        const dag = dagId === '~' ? null : await this.#metadataStore.getDagDefinitionRecord(dagId);
        if (dagId !== '~' && dag === null) {
          return notFound(reply, 'DAG "' + dagId + '" was not found.');
        }
        try {
          const query = request.query;
          const partitionDateGte = parseApiCalendarDate(query.partition_date_gte, 'partition_date_gte');
          const partitionDateLte = parseApiCalendarDate(query.partition_date_lte, 'partition_date_lte');
          let partitionDateGteBound: Date | undefined;
          let partitionDateLtBound: Date | undefined;
          if (partitionDateGte !== null || partitionDateLte !== null) {
            if (dagId === '~') {
              throw new ApiInputError('partition_date_gte and partition_date_lte require a specific dag_id.');
            }
            const timetable = dag?.definition.timetableDefinition ?? null;
            if (timetable?.type !== 'cron_partition' && timetable?.type !== 'partitioned_asset') {
              throw new ApiInputError(
                `Dag with dag_id: '${dagId}' is not partitioned; ` +
                  'partition_date_gte and partition_date_lte are not supported.',
              );
            }
            const timezone = timetable.type === 'cron_partition' ? timetable.timezone : 'UTC';
            if (partitionDateGte !== null) {
              partitionDateGteBound = localCalendarDayStart(partitionDateGte, timezone);
            }
            if (partitionDateLte !== null) {
              partitionDateLtBound = localCalendarDayStart(addCalendarDays(partitionDateLte, 1), timezone);
            }
          }
          const page = await this.#metadataStore.listDagRunBatchRecords({
            visibleTeams: await this.#visibleDagTeams(request),
            pageLimit: query.limit ?? 50,
            pageOffset: query.offset ?? 0,
            cursor: query.cursor,
            dagIds: dagId === '~' ? undefined : [dagId],
            teams: queryStringValues(query.teams),
            tags: queryStringValues(query.tags),
            tagsMatchMode: query.tags_match_mode,
            triggeringUserNamePattern: query.triggering_user_name_pattern,
            triggeringUserNamePrefixPattern: query.triggering_user_name_prefix_pattern,
            states: parseDagRunStateFilters(query.state),
            runTypes: parseDagRunTypeFilters(query.run_type),
            dagVersions: parseDagVersionFilters(query.dag_version),
            bundleVersion: query.bundle_version,
            confContains: query.conf_contains,
            orderBy: query.order_by,
            orderByType: 'get',
            runAfterGte: parseApiDate(query.run_after_gte, 'run_after_gte') ?? undefined,
            runAfterGt: parseApiDate(query.run_after_gt, 'run_after_gt') ?? undefined,
            runAfterLte: parseApiDate(query.run_after_lte, 'run_after_lte') ?? undefined,
            runAfterLt: parseApiDate(query.run_after_lt, 'run_after_lt') ?? undefined,
            logicalDateGte: parseApiDate(query.logical_date_gte, 'logical_date_gte') ?? undefined,
            logicalDateGt: parseApiDate(query.logical_date_gt, 'logical_date_gt') ?? undefined,
            logicalDateLte: parseApiDate(query.logical_date_lte, 'logical_date_lte') ?? undefined,
            logicalDateLt: parseApiDate(query.logical_date_lt, 'logical_date_lt') ?? undefined,
            startDateGte: parseApiDate(query.start_date_gte, 'start_date_gte') ?? undefined,
            startDateGt: parseApiDate(query.start_date_gt, 'start_date_gt') ?? undefined,
            startDateLte: parseApiDate(query.start_date_lte, 'start_date_lte') ?? undefined,
            startDateLt: parseApiDate(query.start_date_lt, 'start_date_lt') ?? undefined,
            endDateGte: parseApiDate(query.end_date_gte, 'end_date_gte') ?? undefined,
            endDateGt: parseApiDate(query.end_date_gt, 'end_date_gt') ?? undefined,
            endDateLte: parseApiDate(query.end_date_lte, 'end_date_lte') ?? undefined,
            endDateLt: parseApiDate(query.end_date_lt, 'end_date_lt') ?? undefined,
            updatedAtGte: parseApiDate(query.updated_at_gte, 'updated_at_gte') ?? undefined,
            updatedAtGt: parseApiDate(query.updated_at_gt, 'updated_at_gt') ?? undefined,
            updatedAtLte: parseApiDate(query.updated_at_lte, 'updated_at_lte') ?? undefined,
            updatedAtLt: parseApiDate(query.updated_at_lt, 'updated_at_lt') ?? undefined,
            partitionDateGte: partitionDateGteBound,
            partitionDateLt: partitionDateLtBound,
            durationGte: query.duration_gte,
            durationGt: query.duration_gt,
            durationLte: query.duration_lte,
            durationLt: query.duration_lt,
            dagIdPattern: query.dag_id_pattern,
            dagIdPrefixPattern: query.dag_id_prefix_pattern,
            runIdPattern: query.run_id_pattern,
            runIdPrefixPattern: query.run_id_prefix_pattern,
            partitionKeyPattern: query.partition_key_pattern,
            partitionKeyPrefixPattern: query.partition_key_prefix_pattern,
            consumingAssetPattern: query.consuming_asset_pattern,
          });
          const records = await this.#metadataStore.attachDagRunVersions(page.items);
          const display = dag === null
            ? await this.#metadataStore.getDagRunDisplayMetadata(records.map((record) => record.dagRun.dagId))
            : undefined;
          return {
            dag_runs: records.map((record) => serializeDagRun(record, dag ?? undefined, display?.get(record.dagRun.dagId))),
            total_entries: page.totalEntries,
            total_entries_limit: page.totalEntriesLimit,
            next_cursor: page.nextCursor,
            previous_cursor: page.previousCursor,
          };
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof RangeError || error instanceof TypeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.post<{ Body: DagRunBatchListBody }>(
      '/api/v2/dags/~/dagRuns/list',
      { schema: dagRunBatchListSchema },
      async (request, reply) => {
        const body = request.body ?? {};
        try {
          const options: DagRunBatchListOptions = {
            visibleTeams: await this.#visibleDagTeams(request),
            pageOffset: body.page_offset ?? 0,
            pageLimit: body.page_limit ?? 100,
            dagIds: body.dag_ids ?? undefined,
            states: body.states ?? undefined,
            orderBy: body.order_by ?? undefined,
            runAfterGte: parseApiDate(body.run_after_gte, 'run_after_gte') ?? undefined,
            runAfterGt: parseApiDate(body.run_after_gt, 'run_after_gt') ?? undefined,
            runAfterLte: parseApiDate(body.run_after_lte, 'run_after_lte') ?? undefined,
            runAfterLt: parseApiDate(body.run_after_lt, 'run_after_lt') ?? undefined,
            logicalDateGte: parseApiDate(body.logical_date_gte, 'logical_date_gte') ?? undefined,
            logicalDateGt: parseApiDate(body.logical_date_gt, 'logical_date_gt') ?? undefined,
            logicalDateLte: parseApiDate(body.logical_date_lte, 'logical_date_lte') ?? undefined,
            logicalDateLt: parseApiDate(body.logical_date_lt, 'logical_date_lt') ?? undefined,
            startDateGte: parseApiDate(body.start_date_gte, 'start_date_gte') ?? undefined,
            startDateGt: parseApiDate(body.start_date_gt, 'start_date_gt') ?? undefined,
            startDateLte: parseApiDate(body.start_date_lte, 'start_date_lte') ?? undefined,
            startDateLt: parseApiDate(body.start_date_lt, 'start_date_lt') ?? undefined,
            endDateGte: parseApiDate(body.end_date_gte, 'end_date_gte') ?? undefined,
            endDateGt: parseApiDate(body.end_date_gt, 'end_date_gt') ?? undefined,
            endDateLte: parseApiDate(body.end_date_lte, 'end_date_lte') ?? undefined,
            endDateLt: parseApiDate(body.end_date_lt, 'end_date_lt') ?? undefined,
            durationGte: body.duration_gte ?? undefined,
            durationGt: body.duration_gt ?? undefined,
            durationLte: body.duration_lte ?? undefined,
            durationLt: body.duration_lt ?? undefined,
            confContains: body.conf_contains ?? undefined,
          };
          const page = await this.#metadataStore.listDagRunBatchRecords(options);
          const records = await this.#metadataStore.attachDagRunVersions(page.items);
          const display = await this.#metadataStore.getDagRunDisplayMetadata(records.map((record) => record.dagRun.dagId));
          return {
            dag_runs: records.map((record) => serializeDagRun(record, undefined, display.get(record.dagRun.dagId))),
            total_entries: page.totalEntries,
            total_entries_limit: null,
            next_cursor: null,
            previous_cursor: null,
          };
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof RangeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.post<{ Body: TaskInstanceBatchListBody }>(
      '/api/v2/dags/~/dagRuns/~/taskInstances/list',
      { schema: taskInstanceBatchListSchema },
      async (request, reply) => {
        const body = request.body ?? {};
        try {
          const options: TaskInstanceBatchListOptions = {
            visibleTeams: await this.#visibleDagTeams(request),
            dagIds: nonEmptyFilterValues(body.dag_ids),
            dagRunIds: nonEmptyFilterValues(body.dag_run_ids),
            taskIds: nonEmptyFilterValues(body.task_ids),
            states: nonEmptyFilterValues(body.state),
            runAfterGte: parseApiDate(body.run_after_gte, 'run_after_gte') ?? undefined,
            runAfterGt: parseApiDate(body.run_after_gt, 'run_after_gt') ?? undefined,
            runAfterLte: parseApiDate(body.run_after_lte, 'run_after_lte') ?? undefined,
            runAfterLt: parseApiDate(body.run_after_lt, 'run_after_lt') ?? undefined,
            logicalDateGte: parseApiDate(body.logical_date_gte, 'logical_date_gte') ?? undefined,
            logicalDateGt: parseApiDate(body.logical_date_gt, 'logical_date_gt') ?? undefined,
            logicalDateLte: parseApiDate(body.logical_date_lte, 'logical_date_lte') ?? undefined,
            logicalDateLt: parseApiDate(body.logical_date_lt, 'logical_date_lt') ?? undefined,
            startDateGte: parseApiDate(body.start_date_gte, 'start_date_gte') ?? undefined,
            startDateGt: parseApiDate(body.start_date_gt, 'start_date_gt') ?? undefined,
            startDateLte: parseApiDate(body.start_date_lte, 'start_date_lte') ?? undefined,
            startDateLt: parseApiDate(body.start_date_lt, 'start_date_lt') ?? undefined,
            endDateGte: parseApiDate(body.end_date_gte, 'end_date_gte') ?? undefined,
            endDateGt: parseApiDate(body.end_date_gt, 'end_date_gt') ?? undefined,
            endDateLte: parseApiDate(body.end_date_lte, 'end_date_lte') ?? undefined,
            endDateLt: parseApiDate(body.end_date_lt, 'end_date_lt') ?? undefined,
            durationGte: body.duration_gte ?? undefined,
            durationGt: body.duration_gt ?? undefined,
            durationLte: body.duration_lte ?? undefined,
            durationLt: body.duration_lt ?? undefined,
            pools: nonEmptyFilterValues(body.pool),
            queues: nonEmptyFilterValues(body.queue),
            executors: nonEmptyFilterValues(body.executor),
          };
          const pageOffset = body.page_offset ?? 0;
          const pageLimit = body.page_limit ?? 100;
          const { items: page, totalEntries } = pageLimit === 0
            ? { items: [], totalEntries: await this.#metadataStore.countTaskInstancesBatch(options) }
            : await selectTaskInstanceBatchPage(
              (visit) => this.#metadataStore.visitTaskInstanceSummariesBatch(options, visit),
              pageOffset, pageLimit, body.order_by ?? 'id',
            );
          const runRecords = await this.#metadataStore.getDagRunRecordsByIdentities(page.map((instance) => ({
            dagId: instance.dagId,
            runId: instance.runId,
          })));
          const [versionedRuns, dagRecords] = await Promise.all([
            this.#metadataStore.attachDagRunVersions(runRecords),
            this.#metadataStore.getDagDefinitionRecordsByIds(page.map((instance) => instance.dagId)),
          ]);
          const runsByIdentity = new Map(versionedRuns.map((run) => [
            JSON.stringify([run.dagRun.dagId, run.dagRun.runId]),
            run,
          ]));
          const dagsById = dagRecords;
          return {
            task_instances: page.map((instance) => {
              const run = runsByIdentity.get(JSON.stringify([instance.dagId, instance.runId]));
              if (run === undefined) {
                throw new Error('Task instance refers to a missing DAG run.');
              }
              return serializeTaskInstance(instance, run, dagsById.get(instance.dagId) ?? null);
            }),
            total_entries: totalEntries,
            total_entries_limit: null,
            next_cursor: null,
            previous_cursor: null,
          };
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof RangeError || error instanceof TypeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Params: DagRunPath; Querystring: DagRunWaitQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/wait',
      { attachValidation: true, schema: dagRunWaitSchema },
      async (request, reply) => {
        if (request.validationError !== undefined) {
          return reply.code(422).send({ detail: request.validationError.message });
        }
        const interval = request.query.interval;
        if (interval === undefined || !Number.isFinite(interval) || interval <= 0) {
          return reply.code(422).send({ detail: 'interval must be a finite number greater than zero.' });
        }
        const dagId = request.params.dag_id;
        const runId = request.params.dag_run_id;
        const record = await this.#metadataStore.getDagRunRecord(dagId, runId);
        if (record === null) {
          return notFound(reply, 'The DagRun with dag_id: `' + dagId + '` and run_id: `' + runId + '` was not found');
        }
        const resultTaskIds = request.query.result === undefined
          ? undefined
          : [...new Set(queryStringValues(request.query.result)!.filter((taskId) => taskId.trim().length > 0))];
        const versionedRun = await withDagRunVersions(this.#metadataStore, record);
        if (resultTaskIds !== undefined && resultTaskIds.length > 0) {
          const dag = await this.#metadataStore.getDagDefinitionRecord(dagId);
          const definitions = (versionedRun.dagVersions ?? []).map((version) => version.versionData);
          if (definitions.length === 0 && dag !== null) {
            definitions.push(dag.definition);
          }
          const loopTaskId = resultTaskIds.find((taskId) => definitions.some((definition) =>
            definition.tasks.some((task) => task.taskId === taskId && task.loopGroupId != null),
          ));
          if (loopTaskId !== undefined) {
            return reply.code(409).send({
              detail: `Cannot collect loop task ${JSON.stringify(loopTaskId)} as a DAG run result; ` +
                'publish the result through a task outside the loop.',
            });
          }
        }

        const abortController = new AbortController();
        const metadataStore = this.#metadataStore;
        const abortOnClose = (): void => abortController.abort();
        reply.raw.once('close', abortOnClose);
        const stream = Readable.from((async function* () {
          try {
            let current = record;
            while (!abortController.signal.aborted) {
              const state = current.dagRun.state;
              const terminal = state === 'success' || state === 'failed';
              const response: { state: DagRunState; results?: Readonly<Record<string, unknown>> } = { state };
              if (terminal && (resultTaskIds === undefined || resultTaskIds.length > 0)) {
                const values = await metadataStore.listDagRunResultXComValues(dagId, runId, resultTaskIds);
                const results = serializeDagRunWaitResults(values);
                if (Object.keys(results).length > 0) {
                  response.results = results;
                }
              }
              yield JSON.stringify(response) + '\n';
              if (terminal) {
                return;
              }
              await waitForDagRunInterval(interval, abortController.signal);
              if (abortController.signal.aborted) {
                return;
              }
              const updated = await metadataStore.getDagRunRecord(dagId, runId);
              if (updated === null) {
                return;
              }
              current = updated;
            }
          } finally {
            reply.raw.off('close', abortOnClose);
          }
        })());
        return reply
          .type('application/x-ndjson; charset=utf-8')
          .header('cache-control', 'no-cache, no-transform')
          .header('x-accel-buffering', 'no')
          .send(stream);
      },
    );

    this.app.post<{ Params: DagRunPath; Body: DagRunClearBody }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/clear',
      { schema: dagRunClearSchema },
      async (request, reply) => {
        if (request.body.only_new === true && request.body.only_failed === true) {
          return reply.code(422).send({ detail: 'only_new and only_failed are mutually exclusive.' });
        }
        const [dag, record] = await Promise.all([
          this.#metadataStore.getDagDefinitionRecord(request.params.dag_id),
          this.#metadataStore.getDagRunRecord(request.params.dag_id, request.params.dag_run_id),
        ]);
        if (dag === null || record === null) {
          return notFound(
            reply,
            'DAG run "' + request.params.dag_id + '/' + request.params.dag_run_id + '" was not found.',
          );
        }
        const body = request.body;
        const dryRun = body.dry_run ?? true;
        const onlyFailed = body.only_failed ?? false;
        const onlyNew = body.only_new ?? false;
        const runOnLatestVersion = body.run_on_latest_version ??
          dag.definition.rerunWithLatestVersion ??
          getAirflowConfigBoolean('core', 'rerun_with_latest_version') ??
          false;
        let responseCode = 200;

        if (onlyNew) {
          const instances = await this.#metadataStore.listTaskInstances(
            request.params.dag_id,
            request.params.dag_run_id,
          );
          const existingTaskIds = new Set(instances.map((instance) => instance.taskId));
          const newTasks = dag.definition.tasks
            .filter((task) => !existingTaskIds.has(task.taskId))
            .sort((left, right) => left.taskId.localeCompare(right.taskId));
          if (dryRun) {
            const taskInstances = newTasks.map((task) => ({
              task_id: task.taskId,
              task_display_name: task.taskId,
            }));
            return {
              task_instances: taskInstances,
              total_entries: taskInstances.length,
              total_entries_limit: null,
              next_cursor: null,
              previous_cursor: null,
            };
          }

          const cleared = await this.#metadataStore.clearDagRunToLatestVersion(
            request.params.dag_id,
            request.params.dag_run_id,
            dag.definition.tasks,
          );
          if (cleared === 'not_found') {
            return notFound(reply, 'The DAG run was not found.');
          }
          if (cleared === 'conflict') {
            return reply.code(409).send({ detail: 'The DAG run changed while the clear was being prepared.' });
          }
        } else {
          const versionedRun = await withDagRunVersions(this.#metadataStore, record);
          const pinnedDefinition = versionedRun.dagVersions?.find((version) =>
            version.id === getDagRunDefinitionVersionId(record.dagRun),
          )?.versionData ?? dag.definition;
          const clearDefinition = runOnLatestVersion || record.dagRun.bundleVersioningDisabled
            ? dag.definition : pinnedDefinition;
          const instances = await this.#metadataStore.listTaskInstances(
            request.params.dag_id,
            request.params.dag_run_id,
          );
          const selectedInstances = onlyFailed
            ? instances.filter((instance) => instance.state === 'failed' || instance.state === 'upstream_failed')
            : instances;
          if (dryRun) {
            return {
              task_instances: selectedInstances.map((instance) =>
                serializeTaskInstance(instance, versionedRun, dag)),
              total_entries: selectedInstances.length,
              total_entries_limit: null,
              next_cursor: null,
              previous_cursor: null,
            };
          }

          const targets: TaskInstanceClearTarget[] = selectedInstances.map((instance) => {
            const task = clearDefinition.tasks.find((definition) => definition.taskId === instance.taskId);
            const loopGroupId = task?.loopGroupId ?? null;
            const loopGroup = loopGroupId === null
              ? undefined
              : clearDefinition.taskGroups.find((group) => group.groupId === loopGroupId && group.loop !== null);
            return {
              dagId: instance.dagId,
              runId: instance.runId,
              taskId: instance.taskId,
              mapIndex: instance.mapIndex,
              regionId: instance.regionId ?? null,
              regionIndex: instance.regionIndex ?? null,
              ...(loopGroup === undefined ? {} : {
                loopGroupId: loopGroup.groupId,
                loopGateTaskId: loopGroup.loop!.gateTaskId,
                loopTaskIds: clearDefinition.tasks
                  .filter((definition) => definition.loopGroupId === loopGroup.groupId)
                  .map((definition) => definition.taskId),
              }),
              maxTries: (task?.retries ?? 0) + 1,
              expectedTryNumber: instance.tryNumber,
              expectedState: instance.state,
            };
          });
          const cleared = await this.#metadataStore.clearTaskInstances(targets, {
            resetDagRuns: true,
            runOnLatestVersion,
            keepTaskState: true,
            includeLaterLoopIterations: !onlyFailed,
          });
          if (cleared.state === 'not_found') {
            return notFound(reply, 'The DAG run was not found.');
          }
          if (cleared.state === 'conflict') {
            return reply.code(409).send({ detail: 'The DAG run changed while the clear was being prepared.' });
          }
          if (cleared.state === 'pending') {
            responseCode = 202;
          }
        }

        if (body.note !== undefined && body.note !== null) {
          await this.#metadataStore.updateDagRunNote(
            request.params.dag_id,
            request.params.dag_run_id,
            body.note,
          );
        }
        const updated = await this.#metadataStore.getDagRunRecord(
          request.params.dag_id,
          request.params.dag_run_id,
        );
        if (updated === null) {
          return notFound(reply, 'The DAG run was not found after clearing.');
        }
        return reply.code(responseCode).send(
          await serializeDagRunWithVersions(this.#metadataStore, updated, dag),
        );
      },
    );

    this.app.post<{ Params: DagPath; Body: BulkDagRunClearBody }>(
      '/api/v2/dags/:dag_id/clearDagRuns',
      { attachValidation: true, schema: bulkDagRunClearSchema },
      async (request, reply) => {
        if (request.validationError !== undefined) {
          return reply.code(422).send({ detail: request.validationError.message });
        }
        const body = request.body;
        if (body.only_new === true && body.only_failed === true) {
          return reply.code(422).send({ detail: 'only_new and only_failed are mutually exclusive.' });
        }
        const requestedRuns = body.dag_runs ?? [];
        const partitionKey = body.partition_key ?? null;
        const partitionDateStart = parseApiDate(body.partition_date_start, 'partition_date_start');
        const partitionDateEnd = parseApiDate(body.partition_date_end, 'partition_date_end');
        if (partitionDateStart !== null && partitionDateEnd !== null &&
            partitionDateStart.getTime() > partitionDateEnd.getTime()) {
          return reply.code(400).send({ detail: 'partition_date_end must be at or after partition_date_start.' });
        }
        const partitionMode = requestedRuns.length === 0 && (
          partitionKey !== null || partitionDateStart !== null || partitionDateEnd !== null
        );
        const selectedRuns = new Map<string, { dagId: string; runId: string; record?: DagRunRecord }>();
        if (partitionMode) {
          if (request.params.dag_id === '~') {
            return reply.code(400).send({ detail: 'Partition selectors require a concrete dag_id; "~" is not supported.' });
          }
          const dag = await this.#metadataStore.getDagDefinitionRecord(request.params.dag_id);
          if (dag === null) {
            return notFound(reply, 'The DAG was not found.');
          }
          const allRuns = await listAllDagRunRecords(this.#metadataStore, request.params.dag_id);
          const matchingRuns = partitionKey !== null
            ? allRuns.filter((run) => run.dagRun.partitionKey === partitionKey)
            : allRuns.filter((run) => {
              const partitionDate = run.dagRun.partitionDate;
              return partitionDate !== null &&
                (partitionDateStart === null || partitionDate.getTime() >= partitionDateStart.getTime()) &&
                (partitionDateEnd === null || partitionDate.getTime() <= partitionDateEnd.getTime());
            });
          matchingRuns.sort((left, right) =>
            (left.dagRun.partitionDate?.getTime() ?? Number.NEGATIVE_INFINITY) -
              (right.dagRun.partitionDate?.getTime() ?? Number.NEGATIVE_INFINITY) ||
            left.dagRun.runId.localeCompare(right.dagRun.runId));
          for (const record of matchingRuns) {
            selectedRuns.set(JSON.stringify([record.dagRun.dagId, record.dagRun.runId]), {
              dagId: record.dagRun.dagId,
              runId: record.dagRun.runId,
              record,
            });
          }
        } else {
          for (const run of requestedRuns) {
            let runDagId: string;
            if (request.params.dag_id === '~') {
              if (run.dag_id == null || run.dag_id.length === 0 || run.dag_id === '~') {
                return reply.code(400).send({
                  detail: `When the URL dag_id is '~', every entry must provide a concrete dag_id (missing on dag_run_id: ${JSON.stringify(run.dag_run_id)}).`,
                });
              }
              runDagId = run.dag_id;
            } else {
              runDagId = run.dag_id || request.params.dag_id;
              if (runDagId !== request.params.dag_id) {
                return reply.code(400).send({
                  detail: `Entry dag_id ${JSON.stringify(runDagId)} does not match the URL dag_id ${JSON.stringify(request.params.dag_id)}.`,
                });
              }
            }
            selectedRuns.set(JSON.stringify([runDagId, run.dag_run_id]), { dagId: runDagId, runId: run.dag_run_id });
          }
        }

        const selections = [...selectedRuns.values()];
        const dagRecords = await Promise.all(selections.map(async (selection) => {
          const dag = await this.#metadataStore.getDagDefinitionRecord(selection.dagId);
          return [selection.dagId, dag] as const;
        }));
        const dagsById = new Map(dagRecords);
        if (dagRecords.some(([, dag]) => dag === null)) {
          return notFound(reply, 'The DAG was not found.');
        }
        const runRecords: DagRunRecord[] = [];
        for (const selection of selections) {
          const record = selection.record ?? await this.#metadataStore.getDagRunRecord(
            selection.dagId,
            selection.runId,
          );
          if (record === null || record === undefined) {
            return notFound(reply, 'The DAG run was not found.');
          }
          runRecords.push(record);
        }

        if (body.dry_run ?? true) {
          const taskInstances: Record<string, unknown>[] = [];
          for (let index = 0; index < runRecords.length; index += 1) {
            const record = runRecords[index];
            if (record === undefined) {
              continue;
            }
            const dag = dagsById.get(record.dagRun.dagId);
            if (dag === null || dag === undefined) {
              return notFound(reply, 'The DAG was not found.');
            }
            taskInstances.push(...await previewDagRunClear(this.#metadataStore, dag, record, {
              onlyFailed: body.only_failed ?? false,
              onlyNew: body.only_new ?? false,
            }));
          }
          return {
            task_instances: taskInstances,
            total_entries: taskInstances.length,
            total_entries_limit: null,
            next_cursor: null,
            previous_cursor: null,
          };
        }

        let responseCode = 200;
        const clearedRuns: DagRunRecord[] = [];
        for (const record of runRecords) {
          const dag = dagsById.get(record.dagRun.dagId);
          if (dag === null || dag === undefined) {
            return notFound(reply, 'The DAG was not found.');
          }
          const cleared = await clearDagRun(this.#metadataStore, dag, record, {
            onlyFailed: body.only_failed ?? false,
            onlyNew: body.only_new ?? false,
            keepTaskState: true,
            runOnLatestVersion: resolveDagRunClearLatestVersion(dag, body),
            ...(body.note === undefined ? {} : { note: body.note }),
          });
          if (cleared.state === 'not_found') {
            return notFound(reply, 'The DAG run was not found.');
          }
          if (cleared.state === 'conflict') {
            return reply.code(409).send({ detail: 'A selected DAG run changed while the clear was being prepared.' });
          }
          if (cleared.state === 'pending') {
            responseCode = 202;
          }
          if (cleared.record !== undefined) {
            clearedRuns.push(cleared.record);
          }
        }
        return reply.code(responseCode).send({
          dag_runs: await Promise.all(clearedRuns.map((record) =>
            serializeDagRunWithVersions(
              this.#metadataStore,
              record,
              dagsById.get(record.dagRun.dagId) ?? undefined,
            ))),
          total_entries: clearedRuns.length,
        });
      },
    );

    this.app.post<{ Params: DagPath; Body: ClearDagRunPartitionsBody }>(
      '/api/v2/dags/:dag_id/clearPartitions',
      { schema: clearDagRunPartitionsSchema },
      async (request, reply) => {
        const dagId = request.params.dag_id;
        const dag = await this.#metadataStore.getDagDefinitionRecord(dagId);
        if (dag === null) {
          return notFound(reply, 'The DAG was not found.');
        }
        const body = request.body;
        const partitionDateStart = parseApiDate(body.partition_date_start, 'partition_date_start');
        const partitionDateEnd = parseApiDate(body.partition_date_end, 'partition_date_end');
        if (partitionDateStart !== null && partitionDateEnd !== null &&
            partitionDateStart.getTime() > partitionDateEnd.getTime()) {
          return reply.code(400).send({ detail: 'partition_date_end must be at or after partition_date_start.' });
        }
        const allRuns = await listAllDagRunRecords(this.#metadataStore, dagId);
        let selectedRuns: DagRunRecord[];
        if (body.run_id != null) {
          selectedRuns = allRuns.filter((record) => record.dagRun.runId === body.run_id);
        } else if (body.partition_key != null) {
          selectedRuns = allRuns.filter((record) => record.dagRun.partitionKey === body.partition_key);
        } else {
          selectedRuns = allRuns.filter((record) => {
            const run = record.dagRun;
            if (run.partitionKey === null && run.partitionDate === null) {
              return false;
            }
            if (partitionDateStart === null && partitionDateEnd === null) {
              return true;
            }
            return run.partitionDate !== null &&
              (partitionDateStart === null || run.partitionDate.getTime() >= partitionDateStart.getTime()) &&
              (partitionDateEnd === null || run.partitionDate.getTime() <= partitionDateEnd.getTime());
          });
        }

        const dryRun = body.dry_run ?? true;
        const clearTaskInstances = body.clear_task_instances ?? false;
        let dagRunsCleared = selectedRuns.filter((record) =>
          record.dagRun.partitionKey !== null || record.dagRun.partitionDate !== null,
        ).length;
        let taskInstancesCleared = 0;
        if (dryRun) {
          if (clearTaskInstances) {
            const pages = await Promise.all(selectedRuns.map((record) =>
              this.#metadataStore.listTaskInstances(dagId, record.dagRun.runId)));
            taskInstancesCleared = pages.reduce((count, instances) => count + instances.length, 0);
          }
          return { dag_runs_cleared: dagRunsCleared, task_instances_cleared: taskInstancesCleared, dry_run: true };
        }

        let responseCode = 200;
        if (clearTaskInstances) {
          for (const record of selectedRuns) {
            const versionedRun = await withDagRunVersions(this.#metadataStore, record);
            const pinnedDefinition = record.dagRun.bundleVersioningDisabled ? dag.definition : versionedRun.dagVersions?.find((version) =>
              version.id === getDagRunDefinitionVersionId(record.dagRun),
            )?.versionData ?? dag.definition;
            const instances = await this.#metadataStore.listTaskInstances(dagId, record.dagRun.runId);
            const targets: TaskInstanceClearTarget[] = instances.map((instance) => {
              const task = pinnedDefinition.tasks.find((definition) => definition.taskId === instance.taskId);
              return {
                dagId,
                runId: record.dagRun.runId,
                taskId: instance.taskId,
                mapIndex: instance.mapIndex,
                regionId: instance.regionId ?? null,
                regionIndex: instance.regionIndex ?? null,
                maxTries: (task?.retries ?? 0) + 1,
                expectedTryNumber: instance.tryNumber,
                expectedState: instance.state,
              };
            });
            const cleared = await this.#metadataStore.clearTaskInstances(targets, {
              resetDagRuns: true,
              keepTaskState: false,
            });
            if (cleared.state === 'not_found') {
              return notFound(reply, 'The DAG run was not found.');
            }
            if (cleared.state === 'conflict') {
              return reply.code(409).send({ detail: 'A selected DAG run changed while the clear was being prepared.' });
            }
            if (cleared.state === 'pending') {
              responseCode = 202;
            }
            taskInstancesCleared += cleared.taskInstances.length;
          }
        }
        dagRunsCleared = await this.#metadataStore.clearDagRunPartitionFields(
          dagId,
          selectedRuns.map((record) => record.dagRun.runId),
        );
        return reply.code(responseCode).send({
          dag_runs_cleared: dagRunsCleared,
          task_instances_cleared: taskInstancesCleared,
          dry_run: false,
        });
      },
    );

    this.app.get<{ Params: DagRunPath }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id',
      async (request, reply) => {
        const [dag, record] = await Promise.all([
          this.#metadataStore.getDagDefinitionRecord(request.params.dag_id),
          this.#metadataStore.getDagRunRecord(request.params.dag_id, request.params.dag_run_id),
        ]);
        if (dag === null || record === null) {
          return notFound(
            reply,
            'DAG run "' + request.params.dag_id + '/' + request.params.dag_run_id + '" was not found.',
          );
        }
        return serializeDagRunWithVersions(this.#metadataStore, record, dag);
      },
    );

    this.app.patch<{ Params: DagPath; Body: BulkDagRunBody }>(
      '/api/v2/dags/:dag_id/dagRuns',
      { schema: bulkDagRunSchema },
      async (request) => this.#handleBulkDagRuns(request.params.dag_id, request.body),
    );

    this.app.patch<{ Params: DagRunPath; Querystring: PatchDagRunQuery; Body: PatchDagRunBody }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id',
      { schema: patchDagRunSchema },
      async (request, reply) => {
        const [dag, record] = await Promise.all([
          this.#metadataStore.getDagDefinitionRecord(request.params.dag_id),
          this.#metadataStore.getDagRunRecord(request.params.dag_id, request.params.dag_run_id),
        ]);
        if (dag === null || record === null) {
          return notFound(
            reply,
            'DAG run "' + request.params.dag_id + '/' + request.params.dag_run_id + '" was not found.',
          );
        }
        const updateMask = queryStringValues(request.query.update_mask);
        const restrictToMask = updateMask !== undefined && updateMask.length > 0;
        const updateNote = Object.hasOwn(request.body, 'note') &&
          (!restrictToMask || updateMask.includes('note'));
        const updateState = request.body.state != null &&
          (!restrictToMask || updateMask.includes('state'));
        if (!updateNote && !updateState) {
          return serializeDagRunWithVersions(this.#metadataStore, record, dag);
        }
        let updated = record;
        if (updateNote) {
          const noted = await this.#metadataStore.updateDagRunNote(
            request.params.dag_id,
            request.params.dag_run_id,
            request.body.note ?? null,
          );
          if (noted === null) {
            return notFound(
              reply,
              'DAG run "' + request.params.dag_id + '/' + request.params.dag_run_id + '" was not found.',
            );
          }
          updated = noted;
        }
        if (updateState) {
          const result = await this.#setDagRunState(
            request.params.dag_id,
            request.params.dag_run_id,
            request.body.state!,
          );
          if (result === 'not_found') {
            return notFound(
              reply,
              'DAG run "' + request.params.dag_id + '/' + request.params.dag_run_id + '" was not found.',
            );
          }
          if (result === 'conflict') {
            return reply.code(409).send({ detail: 'The DAG run changed before its state could be updated.' });
          }
          const stateUpdated = await this.#metadataStore.getDagRunRecord(
            request.params.dag_id,
            request.params.dag_run_id,
          );
          if (stateUpdated === null) {
            return notFound(
              reply,
              'DAG run "' + request.params.dag_id + '/' + request.params.dag_run_id + '" was not found.',
            );
          }
          updated = stateUpdated;
        }
        return serializeDagRunWithVersions(this.#metadataStore, updated, dag);
      },
    );

    this.app.delete<{ Params: DagRunPath }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id',
      async (request, reply) => {
        const result = await this.#metadataStore.deleteDagRun(
          request.params.dag_id,
          request.params.dag_run_id,
        );
        if (result === 'not_found') {
          return notFound(
            reply,
            'DAG run "' + request.params.dag_id + '/' + request.params.dag_run_id + '" was not found.',
          );
        }
        if (result === 'conflict') {
          return reply.code(409).send({
            detail: 'The DagRun with dag_id: `' + request.params.dag_id + '` and run_id: `' +
              request.params.dag_run_id + '` cannot be deleted in running state',
          });
        }
        return reply.code(204).send();
      },
    );

    this.app.get<{ Params: DagRunPath }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/upstreamAssetEvents',
      async (request, reply) => {
        const run = await this.#metadataStore.getDagRunRecord(
          request.params.dag_id,
          request.params.dag_run_id,
        );
        if (run === null) {
          return notFound(
            reply,
            'DAG run "' + request.params.dag_id + '/' + request.params.dag_run_id + '" was not found.',
          );
        }
        const events = await this.#metadataStore.getAssetEventRecordsForDagRun(
          request.params.dag_id,
          request.params.dag_run_id,
        );
        const references = await this.#metadataStore.getAssetEventDagRunReferences(
          events.map((event) => event.eventId),
        );
        return {
          asset_events: events.map((event) =>
            serializeAssetEvent(event, references.get(event.eventId) ?? []),
          ),
          total_entries: events.length,
        };
      },
    );

    this.app.patch<{ Params: DagRunPath; Body: BulkTaskInstanceBody }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances',
      { schema: bulkTaskInstanceSchema },
      async (request) => this.#bulkTaskInstances(
        request.params.dag_id,
        request.params.dag_run_id,
        request.body,
      ),
    );

    this.app.patch<{
      Params: TaskGroupInstancePath;
      Querystring: TaskInstancePatchQuery;
      Body: TaskInstancePatchBody;
    }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskGroupInstances/:group_id',
      { schema: patchTaskGroupInstanceSchema },
      async (request, reply) => {
        try {
          return await this.#patchTaskGroupInstances(
            request.params.dag_id,
            request.params.dag_run_id,
            request.params.group_id,
            request.query,
            request.body,
          );
        } catch (error) {
          return this.#sendTaskInstanceApiError(error, reply);
        }
      },
    );

    this.app.patch<{
      Params: TaskGroupInstancePath;
      Querystring: TaskInstancePatchQuery;
      Body: TaskInstancePatchBody;
    }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskGroupInstances/:group_id/dry_run',
      { schema: patchTaskGroupInstanceSchema },
      async (request, reply) => {
        try {
          return await this.#patchTaskGroupInstances(
            request.params.dag_id,
            request.params.dag_run_id,
            request.params.group_id,
            request.query,
            request.body,
            true,
          );
        } catch (error) {
          return this.#sendTaskInstanceApiError(error, reply);
        }
      },
    );

    this.app.get<{ Params: TaskInstancePath; Querystring: MappedTaskInstanceListQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/listMapped',
      { schema: mappedTaskInstanceListSchema },
      async (request, reply) => {
        const query = request.query;
        if (query.region_index !== undefined && query.region_id === undefined) {
          return reply.code(400).send({ detail: 'region_index requires region_id' });
        }
        const [dag, run] = await Promise.all([
          this.#metadataStore.getDagDefinitionRecord(request.params.dag_id),
          this.#metadataStore.getDagRunRecord(request.params.dag_id, request.params.dag_run_id),
        ]);
        if (dag === null || run === null) {
          return notFound(
            reply,
            'DAG run "' + request.params.dag_id + '/' + request.params.dag_run_id + '" was not found.',
          );
        }
        const versionedRun = await withDagRunVersions(this.#metadataStore, run);
        const runDagVersion = versionedRun.dagVersions?.find(
          (version) => version.id === getDagRunDefinitionVersionId(versionedRun.dagRun),
        );
        const runDefinition = runDagVersion?.versionData ?? dag.definition;
        const task = runDefinition.tasks.find((candidate) => candidate.taskId === request.params.task_id);
        if (task === undefined) {
          return notFound(reply, 'Task id ' + request.params.task_id + ' not found');
        }
        if (task.mappedGroupId == null && (task.mappingInputs?.length ?? 0) === 0) {
          return notFound(reply, 'Task id ' + request.params.task_id + ' is not mapped');
        }

        const instances = await this.#metadataStore.listTaskInstancesForTask(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
        );
        const versionNumbers = new Map(
          (versionedRun.dagVersions ?? []).map((version) => [version.id, version.versionNumber]),
        );
        let filtered: TaskInstance[];
        try {
          filtered = filterMappedTaskInstances(instances, query, versionedRun, versionNumbers);
          const orderBy = queryOrderBy(query.order_by, 'map_index');
          filtered.sort((left, right) => compareTaskInstancesForApi(
            left,
            right,
            orderBy,
            versionedRun,
            runDefinition,
            this.#metadataStore.databaseDialect !== 'sqlite',
          ));
        } catch (error) {
          if (error instanceof ApiValidationError) {
            return reply.code(422).send({ detail: error.message });
          }
          if (error instanceof ApiInputError || error instanceof RangeError || error instanceof TypeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
        const offset = query.offset ?? 0;
        const limit = query.limit ?? 50;
        return {
          task_instances: filtered.slice(offset, offset + limit).map((instance) =>
            serializeTaskInstance(instance, versionedRun, dag),
          ),
          total_entries: filtered.length,
          total_entries_limit: null,
          next_cursor: null,
          previous_cursor: null,
        };
      },
    );

    this.app.get<{ Params: DagRunPath; Querystring: MappedTaskInstanceListQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances',
      { schema: taskInstanceListSchema },
      async (request, reply) => {
        const query = request.query;
        const { dag_id: dagId, dag_run_id: runId } = request.params;
        if (query.region_index !== undefined && query.region_id === undefined) {
          return reply.code(400).send({ detail: 'region_index requires region_id' });
        }
        if (query.iteration !== undefined && query.loop_id === undefined) {
          return reply.code(400).send({ detail: 'iteration requires loop_id' });
        }
        if (query.loop_id !== undefined && (dagId === '~' || runId === '~')) {
          return reply.code(400).send({ detail: 'loop_id requires a specific Dag run' });
        }
        if (runId !== '~' && dagId === '~') {
          return reply.code(400).send({ detail: 'dag_id is required when dag_run_id is specified' });
        }
        try {
          const states = parseTaskInstanceStateFilters(query.state);
          if (runId !== '~') {
            const run = await this.#metadataStore.getDagRunRecord(dagId, runId);
            if (run === null) {
              return notFound(reply, `DagRun with dag_id: \`${dagId}\` and run_id: \`${runId}\` was not found`);
            }
          }
          const instances = await this.#metadataStore.listTaskInstancesBatch({
            visibleTeams: await this.#visibleDagTeams(request),
            dagIds: dagId === '~' ? undefined : [dagId],
            dagRunIds: runId === '~' ? undefined : [runId],
            taskIds: query.task_id == null ? undefined : [query.task_id],
            states,
            runAfterGte: parseApiDate(query.run_after_gte, 'run_after_gte') ?? undefined,
            runAfterGt: parseApiDate(query.run_after_gt, 'run_after_gt') ?? undefined,
            runAfterLte: parseApiDate(query.run_after_lte, 'run_after_lte') ?? undefined,
            runAfterLt: parseApiDate(query.run_after_lt, 'run_after_lt') ?? undefined,
            logicalDateGte: parseApiDate(query.logical_date_gte, 'logical_date_gte') ?? undefined,
            logicalDateGt: parseApiDate(query.logical_date_gt, 'logical_date_gt') ?? undefined,
            logicalDateLte: parseApiDate(query.logical_date_lte, 'logical_date_lte') ?? undefined,
            logicalDateLt: parseApiDate(query.logical_date_lt, 'logical_date_lt') ?? undefined,
            endDateGte: parseApiDate(query.end_date_gte, 'end_date_gte') ?? undefined,
            endDateGt: parseApiDate(query.end_date_gt, 'end_date_gt') ?? undefined,
            endDateLte: parseApiDate(query.end_date_lte, 'end_date_lte') ?? undefined,
            endDateLt: parseApiDate(query.end_date_lt, 'end_date_lt') ?? undefined,
            durationGte: query.duration_gte,
            durationGt: query.duration_gt,
            durationLte: query.duration_lte,
            durationLt: query.duration_lt,
            pools: queryStringValues(query.pool),
            queues: queryStringValues(query.queue),
            executors: queryStringValues(query.executor),
          });
          const runRecords = await this.#metadataStore.getDagRunRecordsByIdentities(instances.map((instance) => ({
            dagId: instance.dagId,
            runId: instance.runId,
          })));
          const versionedRuns = await this.#metadataStore.attachDagRunVersions(runRecords);
          const runByIdentity = new Map(versionedRuns.map((run) => [
            JSON.stringify([run.dagRun.dagId, run.dagRun.runId]),
            run,
          ]));
          const dagIds = [...new Set(instances.map((instance) => instance.dagId))];
          const dagById = await this.#metadataStore.getDagDefinitionRecordsByIds(dagIds);
          const rows = instances.flatMap((instance) => {
            const run = runByIdentity.get(JSON.stringify([instance.dagId, instance.runId]));
            return run === undefined ? [] : [{ id: taskInstanceUuid(instance), instance, run, dag: dagById.get(instance.dagId) ?? null }];
          });
          const filteredRows = filterTaskInstanceCollectionRows(rows, query);
          const page = paginateTaskInstanceCollectionRows(
            filteredRows,
            query,
            this.#metadataStore.databaseDialect !== 'sqlite',
          );
          return {
            task_instances: page.items.map(({ instance, run, dag }) =>
              serializeTaskInstance(instance, run, dag)),
            total_entries: page.totalEntries,
            total_entries_limit: page.totalEntriesLimit,
            next_cursor: page.nextCursor,
            previous_cursor: page.previousCursor,
          };
        } catch (error) {
          if (error instanceof ApiValidationError) {
            return reply.code(422).send({ detail: error.message });
          }
          if (error instanceof ApiInputError || error instanceof RangeError || error instanceof TypeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.post<{ Params: ClearTaskInstancesPath; Body: ClearTaskInstancesBody }>(
      '/api/v2/dags/:dag_id/clearTaskInstances',
      { schema: clearTaskInstancesSchema },
      async (request, reply) => {
        const body = request.body;
        const hasRunId = body.dag_run_id !== undefined;
        const hasDateWindow = body.start_date !== undefined || body.end_date !== undefined;
        if (hasRunId === hasDateWindow) {
          return reply.code(400).send({ detail: 'Provide dag_run_id or a start_date/end_date range.' });
        }
        const onlyFailed = body.only_failed ?? true;
        if (onlyFailed && body.only_running === true) {
          return reply.code(400).send({ detail: 'only_failed and only_running cannot both be true.' });
        }
        if (body.task_ids !== undefined && body.task_group_id !== undefined) {
          return reply.code(400).send({ detail: 'Only one of task_ids or task_group_id may be provided.' });
        }
        if (body.task_instance_ids !== undefined) {
          if (body.task_ids !== undefined || body.task_group_id !== undefined) {
            return reply.code(400).send({ detail: 'task_instance_ids cannot be combined with task_ids or task_group_id.' });
          }
          if (body.dag_run_id === undefined || body.include_past === true || body.include_future === true) {
            return reply.code(400).send({ detail: 'task_instance_ids require one dag_run_id without include_past or include_future.' });
          }
          const requestedIds = new Set(body.task_instance_ids.map((id) => id.toLowerCase()));
          if (requestedIds.size !== body.task_instance_ids.length) {
            return reply.code(400).send({ detail: 'task_instance_ids must not contain duplicates.' });
          }
          const selectedIdSet = new Set(requestedIds);
          if ((body.whole_expansion_ids ?? []).some((id) => !selectedIdSet.has(id.toLowerCase()))) {
            return reply.code(400).send({ detail: 'whole_expansion_ids must be a subset of task_instance_ids.' });
          }
        } else if ((body.whole_expansion_ids ?? []).length > 0) {
          return reply.code(400).send({ detail: 'whole_expansion_ids require task_instance_ids.' });
        }
        if (hasDateWindow && (body.include_past === true || body.include_future === true)) {
          return reply.code(400).send({ detail: 'include_past and include_future require dag_run_id.' });
        }
        const dag = await this.#metadataStore.getDagDefinitionRecord(request.params.dag_id);
        if (dag === null) {
          return notFound(reply, 'The DAG was not found.');
        }
        let runs: DagRunRecord[];
        if (body.dag_run_id !== undefined) {
          const anchor = await this.#metadataStore.getDagRunRecord(request.params.dag_id, body.dag_run_id);
          if (anchor === null) {
            return notFound(reply, 'The DAG run was not found.');
          }
          if (body.include_past === true || body.include_future === true) {
            const anchorLogicalDate = anchor.dagRun.logicalDate;
            if (anchorLogicalDate === null) {
              return reply.code(400).send({ detail: 'include_past and include_future require a DAG run with a logical date.' });
            }
            const allRuns = await listAllDagRunRecords(this.#metadataStore, request.params.dag_id);
            runs = allRuns.filter((candidate) => {
              if (candidate.dagRun.logicalDate === null) {
                return false;
              }
              const candidateDate = candidate.dagRun.logicalDate.getTime();
              const anchorDate = anchorLogicalDate.getTime();
              return candidate.dagRun.runId === anchor.dagRun.runId ||
                (body.include_past === true && candidateDate < anchorDate) ||
                (body.include_future === true && candidateDate > anchorDate);
            });
          } else {
            runs = [anchor];
          }
        } else {
          const startDate = parseApiDate(body.start_date, 'start_date');
          const endDate = parseApiDate(body.end_date, 'end_date');
          if (body.start_date !== undefined && startDate === null) {
            return reply.code(400).send({ detail: 'start_date must be a valid timestamp.' });
          }
          if (body.end_date !== undefined && endDate === null) {
            return reply.code(400).send({ detail: 'end_date must be a valid timestamp.' });
          }
          if (startDate !== null && endDate !== null && startDate.getTime() > endDate.getTime()) {
            return reply.code(400).send({ detail: 'end_date must be at or after start_date.' });
          }
          const allRuns = await listAllDagRunRecords(this.#metadataStore, request.params.dag_id);
          runs = allRuns.filter((candidate) => {
            const logicalDate = candidate.dagRun.logicalDate;
            return logicalDate !== null &&
              (startDate === null || logicalDate.getTime() >= startDate.getTime()) &&
              (endDate === null || logicalDate.getTime() <= endDate.getTime());
          });
        }

        // A specific run supplies the graph used to select tasks and dependencies.
        // The latest-version option controls the version used when they rerun.
        const anchorRun = body.dag_run_id === undefined ? undefined : runs[0];
        const anchorVersions = anchorRun === undefined
          ? undefined
          : await withDagRunVersions(this.#metadataStore, anchorRun);
        const selectionDefinition = anchorVersions?.dagVersions?.find((version) =>
          version.id === getDagRunDefinitionVersionId(anchorRun?.dagRun),
        )?.versionData ?? dag.definition;
        const definitions = selectionDefinition.tasks;
        const taskIds = new Set<string>();
        let directInstances: TaskInstance[] = [];
        const wholeExpansionInstances: TaskInstance[] = [];
        const mapIndexes = new Map<string, Set<number> | null>();
        const includeTask = (taskId: string, mapIndex: number | null): void => {
          taskIds.add(taskId);
          if (!mapIndexes.has(taskId)) {
            mapIndexes.set(taskId, mapIndex === null ? null : new Set([mapIndex]));
          } else if (mapIndexes.get(taskId) === null || mapIndex === null) {
            mapIndexes.set(taskId, null);
          } else {
            mapIndexes.get(taskId)?.add(mapIndex);
          }
        };

        if (body.task_instance_ids === undefined) {
          if (body.task_ids !== undefined) {
            for (const selector of body.task_ids) {
              const taskId = typeof selector === 'string' ? selector : selector[0];
              const mapIndex = typeof selector === 'string' ? null : selector[1];
              if (!definitions.some((task) => task.taskId === taskId)) {
                return reply.code(400).send({ detail: 'Task "' + taskId + '" is not part of DAG "' + dag.definition.dagId + '".' });
              }
              includeTask(taskId, mapIndex);
            }
          } else if (body.task_group_id !== undefined) {
            const group = selectionDefinition.taskGroups.find((candidate) => candidate.groupId === body.task_group_id);
            if (group === undefined) {
              return reply.code(400).send({ detail: 'Task group "' + body.task_group_id + '" is not part of DAG "' + dag.definition.dagId + '".' });
            }
            const groupTaskIds = new Set(getTaskGroupTaskIds(selectionDefinition, group.groupId) ?? []);
            for (const task of definitions) {
              if (groupTaskIds.has(task.taskId)) {
                includeTask(task.taskId, null);
              }
            }
          } else {
            for (const task of definitions) {
              includeTask(task.taskId, null);
            }
          }
        }

        const allInstances = (await Promise.all(runs.map((candidate) => this.#metadataStore.listTaskInstances(
          request.params.dag_id,
          candidate.dagRun.runId,
        )))).flat();
        if (body.task_instance_ids !== undefined) {
          const requestedIds = new Set(body.task_instance_ids.map((id) => id.toLowerCase()));
          directInstances = allInstances.filter((instance) => requestedIds.has(taskInstanceUuid(instance)));
          if (new Set(directInstances.map(taskInstanceUuid)).size !== requestedIds.size) {
            return reply.code(404).send({ detail: 'Selected task execution is not current in this DAG run.' });
          }
          const wholeExpansionIds = new Set((body.whole_expansion_ids ?? []).map((id) => id.toLowerCase()));
          for (const instance of directInstances) {
            includeTask(instance.taskId, instance.mapIndex);
            if (wholeExpansionIds.has(taskInstanceUuid(instance))) {
              wholeExpansionInstances.push(instance);
              includeTask(instance.taskId, null);
            }
          }
        }
        const selectedInstances = selectTaskInstancesForClear(selectionDefinition, allInstances, {
          taskIds, mapIndexes, onlyFailed, onlyRunning: body.only_running === true,
          includeUpstream: body.include_upstream === true, includeDownstream: body.include_downstream === true,
          explicitInstances: body.task_instance_ids !== undefined, directInstances, wholeExpansionInstances,
        });
        const runById = new Map(runs.map((candidate) => [candidate.dagRun.runId, candidate]));
        let dependents: Awaited<ReturnType<typeof planDependentTaskClears>> = [];
        if ((body.include_dependent_dags ?? body.include_downstream ?? false) && selectedInstances.length > 0) {
          try {
            dependents = await planDependentTaskClears(this.#metadataStore, selectedInstances, dag, runs, {
              onlyFailed,
              onlyRunning: body.only_running === true,
              canClearDag: (dagId) => this.#canClearDependentDag(request, dagId),
            });
          } catch (error) {
            if (error instanceof ExternalClearDepthExceeded) return reply.code(400).send({ detail: error.message });
            throw error;
          }
        }
        const selections = [
          ...selectedInstances.map((instance) => ({
            instance, run: runById.get(instance.runId)!, dag, definition: selectionDefinition,
          })),
          ...dependents,
        ];
        if (body.prevent_running_task === true && selections.some(({ instance }) => instance.state === 'running')) {
          return reply.code(409).send({ detail: 'The selected task instances include a running task.' });
        }
        const selectionByInstance = new Map(selections.map((selection) => [clearTaskInstanceKey(selection.instance), selection]));
        const clearRunKey = (dagId: string, runId: string): string => JSON.stringify([dagId, runId]);
        const selectedRuns = [...new Map(selections.map(({ run }) => [
          clearRunKey(run.dagRun.dagId, run.dagRun.runId), run,
        ])).values()];
        const serializeSelection = (instances: readonly TaskInstance[], records: readonly DagRunRecord[]) => {
          const runsByKey = new Map(records.map((run) => [clearRunKey(run.dagRun.dagId, run.dagRun.runId), run]));
          return instances.flatMap((instance) => {
            const selection = selectionByInstance.get(clearTaskInstanceKey(instance));
            const run = runsByKey.get(clearRunKey(instance.dagId, instance.runId));
            return selection === undefined || run === undefined ? [] : [serializeTaskInstance(instance, run, selection.dag)];
          });
        };
        if (body.dry_run ?? true) {
          const versionedRuns = await this.#metadataStore.attachDagRunVersions(selectedRuns);
          return reply.send({
            task_instances: serializeSelection(selections.map(({ instance }) => instance), versionedRuns),
            total_entries: selections.length,
            total_entries_limit: null,
            next_cursor: null,
            previous_cursor: null,
          });
        }

        const targets: readonly TaskInstanceClearTarget[] = selections.map(({ instance, dag: selectedDag, definition }) =>
          createTaskInstanceClearTarget(instance, definition, body.run_on_latest_version ??
            selectedDag.definition.rerunWithLatestVersion ??
            getAirflowConfigBoolean('core', 'rerun_with_latest_version') ?? false));
        const cleared = await this.#metadataStore.clearTaskInstances(targets, {
          resetDagRuns: body.reset_dag_runs ?? true,
          keepTaskState: body.keep_task_state ?? false,
          includeLaterLoopIterations: (body.include_later_loop_iterations ?? true) &&
            !onlyFailed && body.only_running !== true,
          ...(typeof body.note === 'string' ? { note: body.note } : {}),
        });
        if (cleared.state === 'not_found') {
          return notFound(reply, 'The DAG run was not found.');
        }
        if (cleared.state === 'conflict') {
          return reply.code(409).send({ detail: 'The selected task instances changed while the clear was being prepared.' });
        }
        const updatedRuns = await Promise.all(selectedRuns.map((candidate) =>
          this.#metadataStore.getDagRunRecord(candidate.dagRun.dagId, candidate.dagRun.runId)));
        const versionedUpdatedRuns = await this.#metadataStore.attachDagRunVersions(updatedRuns.flatMap((updatedRun) =>
          updatedRun === null ? [] : [updatedRun]));
        const response = {
          task_instances: serializeSelection(cleared.taskInstances, versionedUpdatedRuns),
          total_entries: cleared.taskInstances.length,
          total_entries_limit: null,
          next_cursor: null,
          previous_cursor: null,
        };
        return reply.code(cleared.state === 'pending' ? 202 : 200).send(response);
      },
    );

    this.app.get<{ Params: TaskInstancePath; Querystring: TaskInstanceTriesQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/tries',
      { schema: taskInstanceTriesSchema },
      async (request, reply) => this.#getTaskInstanceAttempts(
        request.params.dag_id,
        request.params.dag_run_id,
        request.params.task_id,
        request.query.map_index ?? -1,
        reply,
        request.query.region_id ?? null,
        request.query.region_index ?? null,
      ),
    );

    this.app.get<{ Params: MappedTaskInstancePath; Querystring: TaskInstanceTriesQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/:map_index/tries',
      { schema: taskInstanceTriesSchema },
      async (request, reply) => {
        const mapIndex = Number(request.params.map_index);
        if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
          return reply.code(400).send({ detail: 'map_index must be an integer greater than or equal to -1.' });
        }
        return this.#getTaskInstanceAttempts(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          reply,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
        );
      },
    );

    this.app.get<{ Params: DagRunPath; Querystring: HITLDetailsQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/hitlDetails',
      { schema: hitlDetailsSchema },
      async (request, reply) => {
        try {
          return await this.#getHITLDetails(request.params.dag_id, request.params.dag_run_id, request.query, reply);
        } catch (error) {
          if (error instanceof ApiInputError || error instanceof RangeError || error instanceof TypeError) {
            return reply.code(400).send({ detail: error.message });
          }
          throw error;
        }
      },
    );

    this.app.get<{ Params: MappedTaskInstancePath; Querystring: TaskInstanceTriesQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/:map_index/hitlDetails',
      { schema: hitlDetailTaskQuerySchema },
      async (request, reply) => {
        const mapIndex = parseTaskMapIndex(request.params.map_index);
        if (mapIndex === null) {
          return reply.code(400).send({ detail: 'map_index must be an integer greater than or equal to -1.' });
        }
        return this.#getHITLDetail(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
          reply,
        );
      },
    );

    this.app.patch<{
      Params: MappedTaskInstancePath;
      Querystring: TaskInstanceTriesQuery;
      Body: UpdateHITLDetailBody;
    }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/:map_index/hitlDetails',
      { schema: updateHITLDetailSchema },
      async (request, reply) => {
        const mapIndex = parseTaskMapIndex(request.params.map_index);
        if (mapIndex === null) {
          return reply.code(400).send({ detail: 'map_index must be an integer greater than or equal to -1.' });
        }
        return this.#updateHITLDetail(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
          request.body,
          reply,
          request,
        );
      },
    );

    this.app.get<{ Params: HITLDetailTryPath; Querystring: TaskInstanceTriesQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/:map_index/hitlDetails/tries/:try_number',
      { schema: taskInstanceTriesSchema },
      async (request, reply) => {
        const mapIndex = parseTaskMapIndex(request.params.map_index);
        const tryNumber = parseTaskTryNumber(request.params.try_number);
        if (mapIndex === null || tryNumber === null) {
          return reply.code(400).send({ detail: 'map_index and try_number must be non-negative integers.' });
        }
        return this.#getHITLDetailForTry(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          tryNumber,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
          reply,
        );
      },
    );

    this.app.get<{ Params: TaskInstancePath; Querystring: TaskInstanceDependenciesQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/dependencies',
      { schema: taskInstanceDependenciesSchema },
      async (request, reply) => this.#getTaskInstanceDependencies(
        request.params.dag_id,
        request.params.dag_run_id,
        request.params.task_id,
        request.query.map_index ?? -1,
        reply,
        request.query.region_id ?? null,
        request.query.region_index ?? null,
      ),
    );

    this.app.get<{ Params: MappedTaskInstancePath; Querystring: TaskInstanceDependenciesQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/:map_index/dependencies',
      { schema: taskInstanceDependenciesSchema },
      async (request, reply) => {
        const mapIndex = Number(request.params.map_index);
        if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
          return reply.code(400).send({ detail: 'map_index must be an integer greater than or equal to -1.' });
        }
        return this.#getTaskInstanceDependencies(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          reply,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
        );
      },
    );

    this.app.get<{
      Params: TaskInstanceTryPath;
      Querystring: TaskInstanceTriesQuery;
    }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/tries/:task_try_number',
      { schema: taskInstanceTriesSchema },
      async (request, reply) => {
        const tryNumber = parseTaskTryNumber(request.params.task_try_number);
        if (tryNumber === null) {
          return reply.code(400).send({ detail: 'task_try_number must be a non-negative integer.' });
        }
        return this.#getTaskInstanceAttempt(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          request.query.map_index ?? -1,
          tryNumber,
          reply,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
        );
      },
    );

    this.app.get<{
      Params: MappedTaskInstancePath & Pick<TaskInstanceTryPath, 'task_try_number'>;
      Querystring: TaskInstanceTriesQuery;
    }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/:map_index/tries/:task_try_number',
      { schema: taskInstanceTriesSchema },
      async (request, reply) => {
        const mapIndex = Number(request.params.map_index);
        const tryNumber = parseTaskTryNumber(request.params.task_try_number);
        if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
          return reply.code(400).send({ detail: 'map_index must be an integer greater than or equal to -1.' });
        }
        if (tryNumber === null) {
          return reply.code(400).send({ detail: 'task_try_number must be a non-negative integer.' });
        }
        return this.#getTaskInstanceAttempt(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          tryNumber,
          reply,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
        );
      },
    );

    this.app.get<{ Params: TaskInstanceLogPath; Querystring: TaskInstanceLogQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/logs/:try_number',
      { schema: taskInstanceLogSchema },
      async (request, reply) => {
        const tryNumber = parseTaskTryNumber(request.params.try_number);
        if (tryNumber === null) {
          return reply.code(400).send({ detail: 'try_number must be a non-negative integer.' });
        }
        const context = await this.#getTaskInstanceLogContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          request.query.map_index ?? -1,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
        );
        if (!context) {
          return notFound(reply, 'Task instance was not found.');
        }
        const afterLogId = parseTaskLogCursor(request.query.token);
        if (afterLogId === null) {
          return reply.code(400).send({ detail: 'token must be a non-negative log cursor.' });
        }
        const page = await this.#metadataStore.listTaskInstanceLogRecords(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          request.query.map_index ?? -1,
          tryNumber,
          afterLogId,
          100,
          request.query.full_content ?? false,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
        );
        return sendTaskInstanceLogs(reply, page.items, page.nextCursor, request.headers.accept);
      },
    );

    this.app.get<{ Params: TaskInstanceLogPath; Querystring: TaskInstanceTriesQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/externalLogUrl/:try_number',
      { schema: taskInstanceExternalLogUrlSchema },
      async (request, reply) => {
        const tryNumber = parseTaskTryNumber(request.params.try_number);
        if (tryNumber === null || tryNumber < 1) {
          return reply.code(400).send({ detail: 'try_number must be a positive integer.' });
        }
        const mapIndex = request.query.map_index ?? -1;
        if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
          return reply.code(400).send({ detail: 'map_index must be an integer greater than or equal to -1.' });
        }
        return this.#getExternalLogUrl(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          tryNumber,
          mapIndex,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
          reply,
        );
      },
    );

    this.app.get<{ Params: TaskInstancePath; Querystring: TaskInstanceQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id',
      { schema: taskInstanceTriesSchema },
      async (request, reply) =>
        this.#getTaskInstance(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          request.query.map_index ?? -1,
          reply,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
        ),
    );

    this.app.get<{ Params: MappedTaskInstancePath; Querystring: TaskInstanceQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/:map_index',
      { schema: taskInstanceTriesSchema },
      async (request, reply) => {
        const mapIndex = Number(request.params.map_index);
        if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
          return reply.code(400).send({ detail: 'map_index must be an integer greater than or equal to -1.' });
        }
        return this.#getTaskInstance(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          reply,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
        );
      },
    );

    this.app.get<{ Params: TaskInstancePath; Querystring: TaskInstanceExtraLinksQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/links',
      { schema: taskInstanceExtraLinksSchema },
      async (request, reply) => {
        const mapIndex = request.query.map_index ?? -1;
        const regionId = request.query.region_id ?? null;
        const regionIndex = request.query.region_index ?? null;
        const [dag, run, instance] = await Promise.all([
          this.#metadataStore.getDagDefinitionRecord(request.params.dag_id),
          this.#metadataStore.getDagRunRecord(request.params.dag_id, request.params.dag_run_id),
          this.#metadataStore.getTaskInstance(
            request.params.dag_id,
            request.params.dag_run_id,
            request.params.task_id,
            mapIndex,
            regionId,
            regionIndex,
          ),
        ]);
        if (dag === null || run === null || instance === null) {
          return notFound(reply, 'The DAG, DAG run, or task instance was not found.');
        }
        const versionedRun = await withDagRunVersions(this.#metadataStore, run);
        const taskVersion = instance.dagVersionId == null
          ? undefined
          : versionedRun.dagVersions?.find((version) => version.id === instance.dagVersionId);
        const runVersion = versionedRun.dagVersions?.find(
          (version) => version.id === getDagRunDefinitionVersionId(run.dagRun),
        );
        const definition = taskVersion?.versionData ?? runVersion?.versionData ?? dag.definition;
        const taskDefinition = definition.tasks.find((task) => task.taskId === request.params.task_id);
        if (taskDefinition === undefined) {
          return notFound(reply, `Task "${request.params.task_id}" was not found in DAG "${request.params.dag_id}".`);
        }
        const taskInstance = request.query.try_number === undefined
          ? instance
          : Object.freeze({ ...instance, tryNumber: request.query.try_number });
        const linkNames = taskDefinition.extraLinks ?? [];
        const extraLinks = Object.fromEntries(await Promise.all(linkNames.map(async (name) => {
          const provider = this.#taskExtraLinkProviders.get(name);
          if (provider === undefined) {
            return [name, null] as const;
          }
          try {
            const url = await provider.getLink({
              dagRun: run.dagRun,
              dagRunConf: run.conf,
              taskInstance,
            });
            if (url !== null && typeof url !== 'string') {
              throw new TypeError(`Task extra link provider "${name}" must return a URL or null.`);
            }
            return [name, url] as const;
          } catch (error) {
            request.log.error({
              err: error,
              dag_id: request.params.dag_id,
              dag_run_id: request.params.dag_run_id,
              task_id: request.params.task_id,
              extra_link: name,
            }, 'Task extra link provider failed.');
            return [name, null] as const;
          }
        })));
        return { extra_links: extraLinks, total_entries: linkNames.length };
      },
    );

    this.app.delete<{ Params: TaskInstancePath; Querystring: TaskInstanceQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id',
      { schema: deleteTaskInstanceSchema },
      async (request, reply) => this.#deleteTaskInstance(
        request.params.dag_id,
        request.params.dag_run_id,
        request.params.task_id,
        request.query.map_index ?? -1,
        request.query.region_id ?? null,
        request.query.region_index ?? null,
        reply,
      ),
    );

    this.app.patch<{
      Params: TaskInstancePath;
      Querystring: TaskInstancePatchQuery;
      Body: TaskInstancePatchBody;
    }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id',
      { schema: patchTaskInstanceSchema },
      async (request, reply) => {
        try {
          return await this.#patchTaskInstance(
            request.params.dag_id,
            request.params.dag_run_id,
            request.params.task_id,
            request.query.map_index ?? null,
            request.query,
            request.body,
          );
        } catch (error) {
          return this.#sendTaskInstanceApiError(error, reply);
        }
      },
    );

    this.app.patch<{
      Params: TaskInstancePath;
      Querystring: TaskInstancePatchQuery;
      Body: TaskInstancePatchBody;
    }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/dry_run',
      { schema: patchTaskInstanceSchema },
      async (request, reply) => {
        try {
          return await this.#patchTaskInstance(
            request.params.dag_id,
            request.params.dag_run_id,
            request.params.task_id,
            request.query.map_index ?? null,
            request.query,
            request.body,
            true,
          );
        } catch (error) {
          return this.#sendTaskInstanceApiError(error, reply);
        }
      },
    );

    this.app.patch<{
      Params: MappedTaskInstancePath;
      Querystring: TaskInstancePatchQuery;
      Body: TaskInstancePatchBody;
    }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/:map_index/dry_run',
      { schema: patchTaskInstanceSchema },
      async (request, reply) => {
        const mapIndex = parseTaskMapIndex(request.params.map_index);
        if (mapIndex === null) {
          return reply.code(400).send({ detail: 'map_index must be an integer greater than or equal to -1.' });
        }
        if (request.query.map_index !== undefined && request.query.map_index !== mapIndex) {
          return reply.code(400).send({ detail: 'The path and query map_index values must match.' });
        }
        try {
          return await this.#patchTaskInstance(
            request.params.dag_id,
            request.params.dag_run_id,
            request.params.task_id,
            mapIndex,
            request.query,
            request.body,
            true,
          );
        } catch (error) {
          return this.#sendTaskInstanceApiError(error, reply);
        }
      },
    );

    this.app.patch<{
      Params: MappedTaskInstancePath;
      Querystring: TaskInstancePatchQuery;
      Body: TaskInstancePatchBody;
    }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/:map_index',
      { schema: patchTaskInstanceSchema },
      async (request, reply) => {
        const mapIndex = parseTaskMapIndex(request.params.map_index);
        if (mapIndex === null) {
          return reply.code(400).send({ detail: 'map_index must be an integer greater than or equal to -1.' });
        }
        if (request.query.map_index !== undefined && request.query.map_index !== mapIndex) {
          return reply.code(400).send({ detail: 'The path and query map_index values must match.' });
        }
        try {
          return await this.#patchTaskInstance(
            request.params.dag_id,
            request.params.dag_run_id,
            request.params.task_id,
            mapIndex,
            request.query,
            request.body,
          );
        } catch (error) {
          return this.#sendTaskInstanceApiError(error, reply);
        }
      },
    );

    this.app.get<{ Params: TaskInstancePath; Querystring: XComListQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/xcomEntries',
      { schema: xcomListSchema },
      async (request, reply) => {
        const context = await this.#getXComContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, or task was not found.');
        }
        const page = await this.#metadataStore.listTaskXComEntries(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          {
            ...(request.query.limit === undefined ? {} : { limit: request.query.limit }),
            ...(request.query.offset === undefined ? {} : { offset: request.query.offset }),
            ...(request.query.map_index === undefined ? {} : { mapIndex: request.query.map_index }),
            ...(request.query.xcom_key === undefined ? {} : { key: request.query.xcom_key }),
            ...(request.query.xcom_key_pattern === undefined ? {} : { keyPattern: request.query.xcom_key_pattern }),
            ...(request.query.xcom_key_prefix_pattern === undefined
              ? {}
              : { keyPrefixPattern: request.query.xcom_key_prefix_pattern }),
            ...(request.query.region_id === undefined ? {} : { regionId: request.query.region_id }),
            ...(request.query.region_index === undefined ? {} : { regionIndex: request.query.region_index }),
          },
        );
        return {
          xcom_entries: page.items.map((entry) => serializeXComEntry(entry, context.run, context.dag)),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.post<{ Params: TaskInstancePath; Body: XComCreateBody }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/xcomEntries',
      { bodyLimit: 16 * 1024 * 1024, schema: xcomCreateSchema },
      async (request, reply) => {
        if (request.body.key.startsWith('_airflow_loop_')) {
          return reply.code(400).send({ detail: 'Reserved loop XCom key' });
        }
        const forbiddenValueKeys = findReservedXComValueKeys(request.body.value);
        if (forbiddenValueKeys !== null) {
          return reply.code(422).send({
            detail: `${forbiddenValueKeys.path} contains reserved serialization keys: ${forbiddenValueKeys.keys.join(', ')}. These keys are reserved for internal use.`,
          });
        }
        const context = await this.#getXComContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, or task was not found.');
        }
        const mapIndex = request.body.map_index ?? -1;
        const regionId = request.body.region_id ?? null;
        const regionIndex = request.body.region_index ?? null;
        const instance = await this.#metadataStore.getTaskInstance(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          regionId,
          regionIndex,
        );
        if (instance === null) {
          return notFound(reply, 'The task instance was not found.');
        }
        const record: XComRecord = Object.freeze({
          dagId: request.params.dag_id,
          runId: request.params.dag_run_id,
          taskId: request.params.task_id,
          mapIndex,
          regionId,
          regionIndex,
          key: request.body.key,
          tryNumber: instance.tryNumber,
          value: request.body.value,
          createdAt: new Date(),
        });
        const created = await this.#metadataStore.createXComRecord(record);
        if (!created) {
          return reply.code(409).send({ detail: 'An XCom entry with this key and map index already exists.' });
        }
        return reply.code(201).send(serializeXComEntry(record, context.run, context.dag));
      },
    );

    this.app.get<{ Params: XComPath; Querystring: XComReadQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/xcomEntries/*',
      { schema: xcomReadSchema },
      async (request, reply) => {
        const context = await this.#getXComContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, or task was not found.');
        }
        const record = await this.#metadataStore.getXComRecord(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          request.params['*'],
          request.query.map_index ?? -1,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
        );
        if (record === null) {
          return notFound(reply, 'XCom entry was not found.');
        }
        return serializeXComEntry(record, context.run, context.dag, {
          deserialize: request.query.deserialize ?? false,
          stringify: request.query.stringify ?? false,
        });
      },
    );

    this.app.patch<{ Params: XComPath; Body: XComUpdateBody }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/xcomEntries/*',
      { bodyLimit: 16 * 1024 * 1024, schema: xcomUpdateSchema },
      async (request, reply) => {
        if (request.params['*'].startsWith('_airflow_loop_')) {
          return reply.code(400).send({ detail: 'Reserved loop XCom key' });
        }
        const forbiddenValueKeys = findReservedXComValueKeys(request.body.value);
        if (forbiddenValueKeys !== null) {
          return reply.code(422).send({
            detail: `${forbiddenValueKeys.path} contains reserved serialization keys: ${forbiddenValueKeys.keys.join(', ')}. These keys are reserved for internal use.`,
          });
        }
        const context = await this.#getXComContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, or task was not found.');
        }
        const record = await this.#metadataStore.updateXComValue(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          request.body.map_index ?? -1,
          request.params['*'],
          request.body.value,
          undefined,
          request.body.region_id ?? null,
          request.body.region_index ?? null,
        );
        if (record === null) {
          return notFound(reply, 'XCom entry was not found.');
        }
        return serializeXComEntry(record, context.run, context.dag);
      },
    );

    this.app.delete<{ Params: XComPath; Querystring: XComItemQuery }>(
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/xcomEntries/*',
      { schema: xcomItemSchema },
      async (request, reply) => {
        const context = await this.#getXComContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, or task was not found.');
        }
        const deleted = await this.#metadataStore.deleteXComRecord(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          request.params['*'],
          request.query.map_index ?? -1,
          request.query.region_id ?? null,
          request.query.region_index ?? null,
        );
        if (!deleted) {
          return notFound(reply, 'XCom entry was not found.');
        }
        return reply.code(204).send();
      },
    );

    const taskStateStorePath =
      '/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/state-store';

    this.app.get<{ Params: TaskInstancePath; Querystring: TaskStateStoreListQuery }>(
      taskStateStorePath,
      { schema: taskStateStoreListSchema },
      async (request, reply) => {
        const mapIndex = request.query.map_index ?? -1;
        const regionId = request.query.region_id ?? null;
        const regionIndex = request.query.region_index ?? null;
        const context = await this.#getTaskStateStoreContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          regionId,
          regionIndex,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, task, or task instance was not found.');
        }
        const page = await this.#metadataStore.listTaskStateStoreEntries(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          {
            ...(request.query.limit === undefined ? {} : { limit: request.query.limit }),
            ...(request.query.offset === undefined ? {} : { offset: request.query.offset }),
          },
          regionId,
          regionIndex,
        );
        return {
          task_state_store: page.items.map(serializeTaskStateStoreEntry),
          total_entries: page.totalEntries,
        };
      },
    );

    this.app.get<{ Params: TaskStateStorePath; Querystring: TaskStateStoreItemQuery }>(
      `${taskStateStorePath}/*`,
      { schema: { ...taskStateStorePathSchema, ...taskStateStoreItemSchema } },
      async (request, reply) => {
        const mapIndex = request.query.map_index ?? -1;
        const regionId = request.query.region_id ?? null;
        const regionIndex = request.query.region_index ?? null;
        const context = await this.#getTaskStateStoreContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          regionId,
          regionIndex,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, task, or task instance was not found.');
        }
        const entry = await this.#metadataStore.getTaskStateStoreEntry(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          request.params['*'],
          regionId,
          regionIndex,
        );
        if (entry === null) {
          return notFound(reply, `Task state store key "${request.params['*']}" was not found.`);
        }
        return serializeTaskStateStoreEntry(entry);
      },
    );

    this.app.put<{ Params: TaskStateStorePath; Querystring: TaskStateStoreItemQuery; Body: TaskStateStoreWriteBody }>(
      `${taskStateStorePath}/*`,
      {
        bodyLimit: 16 * 1024 * 1024,
        schema: { ...taskStateStorePathSchema, ...taskStateStoreItemSchema, ...taskStateStoreWriteSchema },
      },
      async (request, reply) => {
        const valueSizeBytes = taskStateStoreValueSizeBytes(request.body.value);
        const valueLimitBytes = taskStateStoreValueMaxBytes();
        if (valueLimitBytes > 0 && valueSizeBytes > valueLimitBytes) {
          return reply.code(422).send({
            detail: `value exceeds max_value_storage_bytes (${valueLimitBytes}); raise AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES or set it to 0 to disable the limit`,
          });
        }
        const mapIndex = request.query.map_index ?? -1;
        const regionId = request.query.region_id ?? null;
        const regionIndex = request.query.region_index ?? null;
        const context = await this.#getTaskStateStoreContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          regionId,
          regionIndex,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, task, or task instance was not found.');
        }
        const written = await this.#metadataStore.setTaskStateStoreEntry(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          request.params['*'],
          request.body.value,
          request.body.expires_at === undefined ? 'default' : request.body.expires_at,
          undefined,
          regionId,
          regionIndex,
        );
        if (!written) {
          return notFound(reply, 'The task instance was not found.');
        }
        return reply.code(204).send();
      },
    );

    this.app.patch<{ Params: TaskStateStorePath; Querystring: TaskStateStoreItemQuery; Body: { value: JsonValue } }>(
      `${taskStateStorePath}/*`,
      {
        bodyLimit: 16 * 1024 * 1024,
        schema: { ...taskStateStorePathSchema, ...taskStateStoreItemSchema, ...taskStateStoreValueSchema },
      },
      async (request, reply) => {
        const valueSizeBytes = taskStateStoreValueSizeBytes(request.body.value);
        const valueLimitBytes = taskStateStoreValueMaxBytes();
        if (valueLimitBytes > 0 && valueSizeBytes > valueLimitBytes) {
          return reply.code(422).send({
            detail: `value exceeds max_value_storage_bytes (${valueLimitBytes}); raise AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES or set it to 0 to disable the limit`,
          });
        }
        const mapIndex = request.query.map_index ?? -1;
        const regionId = request.query.region_id ?? null;
        const regionIndex = request.query.region_index ?? null;
        const context = await this.#getTaskStateStoreContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          regionId,
          regionIndex,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, task, or task instance was not found.');
        }
        const updated = await this.#metadataStore.updateTaskStateStoreEntry(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          request.params['*'],
          request.body.value,
          undefined,
          regionId,
          regionIndex,
        );
        if (!updated) {
          return notFound(reply, `Task state store key "${request.params['*']}" was not found.`);
        }
        return reply.code(200).send(null);
      },
    );

    this.app.delete<{ Params: TaskStateStorePath; Querystring: TaskStateStoreItemQuery }>(
      `${taskStateStorePath}/*`,
      { schema: { ...taskStateStorePathSchema, ...taskStateStoreItemSchema } },
      async (request, reply) => {
        const mapIndex = request.query.map_index ?? -1;
        const regionId = request.query.region_id ?? null;
        const regionIndex = request.query.region_index ?? null;
        const context = await this.#getTaskStateStoreContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          regionId,
          regionIndex,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, task, or task instance was not found.');
        }
        await this.#metadataStore.deleteTaskStateStoreEntry(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          mapIndex,
          request.params['*'],
          regionId,
          regionIndex,
        );
        return reply.code(204).send();
      },
    );

    this.app.delete<{ Params: TaskInstancePath; Querystring: TaskStateStoreClearQuery }>(
      taskStateStorePath,
      { schema: taskStateStoreClearSchema },
      async (request, reply) => {
        const allMapIndices = request.query.all_map_indices ?? false;
        const mapIndex = request.query.map_index ?? -1;
        const regionId = request.query.region_id ?? null;
        const regionIndex = request.query.region_index ?? null;
        const context = await this.#getTaskStateStoreContext(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          allMapIndices ? null : mapIndex,
          regionId,
          regionIndex,
        );
        if (context === null) {
          return notFound(reply, 'The DAG, DAG run, task, or task instance was not found.');
        }
        await this.#metadataStore.clearTaskStateStore(
          request.params.dag_id,
          request.params.dag_run_id,
          request.params.task_id,
          allMapIndices ? null : mapIndex,
          regionId,
          regionIndex,
        );
        return reply.code(204).send();
      },
    );
  }

  async #getXComContext(
    dagId: string,
    runId: string,
    taskId: string,
  ): Promise<{ readonly dag: DagDefinitionRecord; readonly run: DagRunRecord } | null> {
    const [dag, run] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
    ]);
    if (dag === null || run === null || !dag.definition.tasks.some((task) => task.taskId === taskId)) {
      return null;
    }
    return { dag, run };
  }

  async #getTaskStateStoreContext(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number | null,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<{ readonly dag: DagDefinitionRecord; readonly run: DagRunRecord } | null> {
    const context = await this.#getXComContext(dagId, runId, taskId);
    if (context === null || !(await this.#metadataStore.hasTaskInstance(
      dagId, runId, taskId, mapIndex, regionId, regionIndex,
    ))) {
      return null;
    }
    return context;
  }

  async #getHITLDetails(
    dagId: string,
    runId: string,
    query: HITLDetailsQuery,
    reply: FastifyReply,
  ): Promise<unknown> {
    if (query.region_index !== undefined && query.region_id === undefined) {
      return reply.code(400).send({ detail: 'region_index requires region_id.' });
    }
    const page = await this.#metadataStore.listHITLDetails(dagId, runId, {
      limit: query.limit ?? 50,
      offset: query.offset ?? 0,
      ...(query.response_received === undefined ? {} : { responseReceived: query.response_received }),
      ...(query.task_id === undefined ? {} : { taskId: query.task_id }),
      ...(query.map_index === undefined ? {} : { mapIndex: query.map_index }),
      ...(query.region_id === undefined ? {} : { regionId: query.region_id }),
      ...(query.region_index === undefined ? {} : { regionIndex: query.region_index }),
      dagIdPattern: query.dag_id_pattern,
      dagIdPrefixPattern: query.dag_id_prefix_pattern,
      taskIdPattern: query.task_id_pattern,
      taskIdPrefixPattern: query.task_id_prefix_pattern,
      subjectSearch: query.subject_search,
      bodySearch: query.body_search,
      states: parseTaskInstanceStateFilters(query.state),
      teams: queryStringValues(query.teams),
      respondedByUserIds: queryStringValues(query.responded_by_user_id),
      respondedByUserNames: queryStringValues(query.responded_by_user_name),
      createdAtGte: parseApiDate(query.created_at_gte, 'created_at_gte') ?? undefined,
      createdAtGt: parseApiDate(query.created_at_gt, 'created_at_gt') ?? undefined,
      createdAtLte: parseApiDate(query.created_at_lte, 'created_at_lte') ?? undefined,
      createdAtLt: parseApiDate(query.created_at_lt, 'created_at_lt') ?? undefined,
      orderBy: queryStringValues(query.order_by),
    });
    const [runs, attempts, dagsById] = await Promise.all([
      this.#metadataStore.getDagRunRecordsByIdentities(page.items),
      this.#metadataStore.getHITLTaskInstanceAttempts(page.items),
      this.#metadataStore.getDagDefinitionRecordsByIds(page.items.map((detail) => detail.dagId)),
    ]);
    const versionedRuns = await this.#metadataStore.attachDagRunVersions(runs);
    const runsById = new Map(versionedRuns.map((run) => [
      JSON.stringify([run.dagRun.dagId, run.dagRun.runId]), run,
    ]));
    const attemptsById = new Map(attempts.map((attempt) => [createTaskInstanceId(attempt), attempt]));
    const details = page.items.flatMap((detail) => {
      const run = runsById.get(JSON.stringify([detail.dagId, detail.runId]));
      const attempt = attemptsById.get(createTaskInstanceId(detail));
      return run === undefined || attempt === undefined ? [] : [
        serializeHITLDetail(detail, serializeTaskInstance(attempt, run, dagsById.get(detail.dagId) ?? null)),
      ];
    });
    return {
      hitl_details: details,
      total_entries: page.totalEntries,
    };
  }

  async #getHITLDetail(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    regionId: string | null,
    regionIndex: number | null,
    reply: FastifyReply,
  ): Promise<unknown> {
    const [dag, run, detail] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
      this.#metadataStore.getHITLDetail(dagId, runId, taskId, mapIndex, regionId, regionIndex),
    ]);
    if (dag === null || run === null || detail === null) {
      return notFound(reply, 'Human-in-the-loop detail was not found.');
    }
    const [versionedRun, taskInstance] = await Promise.all([
      withDagRunVersions(this.#metadataStore, run),
      this.#metadataStore.getTaskInstanceAttempt(
        dagId, runId, taskId, mapIndex, detail.tryNumber, regionId, regionIndex,
      ),
    ]);
    if (taskInstance === null) {
      return notFound(reply, 'The task instance was not found.');
    }
    return serializeHITLDetail(detail, serializeTaskInstance(taskInstance, versionedRun, dag));
  }

  async #getHITLDetailForTry(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    tryNumber: number,
    regionId: string | null,
    regionIndex: number | null,
    reply: FastifyReply,
  ): Promise<unknown> {
    const [dag, run, detail, taskInstance] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
      this.#metadataStore.getHITLDetailForTry(
        dagId, runId, taskId, mapIndex, tryNumber, regionId, regionIndex,
      ),
      this.#metadataStore.getTaskInstanceAttempt(
        dagId, runId, taskId, mapIndex, tryNumber, regionId, regionIndex,
      ),
    ]);
    if (dag === null || run === null || detail === null || taskInstance === null) {
      return notFound(reply, 'Human-in-the-loop detail history was not found.');
    }
    const versionedRun = await withDagRunVersions(this.#metadataStore, run);
    return serializeHITLDetail(detail, serializeTaskInstanceHistory(taskInstance, versionedRun, dag));
  }

  async #updateHITLDetail(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    regionId: string | null,
    regionIndex: number | null,
    body: UpdateHITLDetailBody,
    reply: FastifyReply,
    request: FastifyRequest,
  ): Promise<unknown> {
    if ((regionId === null) !== (regionIndex === null)) {
      return reply.code(400).send({ detail: 'region_id and region_index must be supplied together.' });
    }
    const detail = await this.#metadataStore.getHITLDetail(
      dagId, runId, taskId, mapIndex, regionId, regionIndex,
    );
    if (detail === null) {
      return notFound(reply, 'Human-in-the-loop detail was not found.');
    }
    const respondent: HITLUser = Object.freeze({
      id: this.#getFavoriteUserId(request),
      name: this.#authManagerUsers.get(request)?.displayName ??
        this.#authManagerUsers.get(request)?.username ??
        (this.#favoriteUserId === 'anonymous' ? 'Anonymous API user' : 'API token'),
    });
    if (detail.assignedUsers.length > 0 &&
        !detail.assignedUsers.some((assignedUser) => assignedUser.id === respondent.id)) {
      return reply.code(403).send({ detail: 'The API user is not assigned to this task.' });
    }
    try {
      const response = await this.#metadataStore.submitHITLResponse({
        dagId,
        runId,
        taskId,
        mapIndex,
        regionId,
        regionIndex,
        chosenOptions: body.chosen_options,
        paramsInput: body.params_input ?? {},
        requestCreatedAt: body.request_created_at === undefined
          ? null
          : new Date(body.request_created_at),
        respondedByUser: respondent,
      });
      return {
        responded_by: response.respondedByUser,
        responded_at: response.respondedAt?.toISOString() ?? null,
        chosen_options: response.chosenOptions,
        params_input: response.paramsInput,
      };
    } catch (error) {
      if (error instanceof HITLDetailConflictError) {
        return reply.code(409).send({ detail: error.message });
      }
      if (error instanceof TypeError || error instanceof RangeError) {
        return reply.code(400).send({ detail: error.message });
      }
      throw error;
    }
  }

  async #getExternalLogUrl(
    dagId: string,
    runId: string,
    taskId: string,
    tryNumber: number,
    mapIndex: number,
    regionId: string | null,
    regionIndex: number | null,
    reply: FastifyReply,
  ): Promise<unknown> {
    const provider = this.#externalLogUrlProvider;
    if (provider === undefined) {
      return reply.code(400).send({ detail: 'Task log handler does not support external logs.' });
    }
    const [run, taskInstance] = await Promise.all([
      this.#metadataStore.getDagRunRecord(dagId, runId),
      this.#metadataStore.getTaskInstanceAttempt(
        dagId, runId, taskId, mapIndex, tryNumber, regionId, regionIndex,
      ),
    ]);
    if (run === null || taskInstance === null) {
      return notFound(reply, 'Task instance was not found.');
    }
    const url = await provider({
      dagRun: run.dagRun,
      dagRunConf: run.conf,
      taskInstance,
      tryNumber,
    });
    if (url === null) {
      return reply.code(400).send({ detail: 'Task log handler does not support external logs.' });
    }
    if (typeof url !== 'string') {
      throw new TypeError('externalLogUrlProvider must return a URL or null.');
    }
    return { url };
  }

  async #getTaskInstanceAttempts(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    reply: FastifyReply,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<unknown> {
    const [dag, run, instance] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
      this.#metadataStore.getTaskInstance(dagId, runId, taskId, mapIndex, regionId, regionIndex, true),
    ]);
    if (dag === null || run === null || instance === null) {
      return notFound(reply, 'Task instance "' + dagId + '/' + runId + '/' + taskId + '/' + mapIndex + '" was not found.');
    }
    const versionedRun = await withDagRunVersions(this.#metadataStore, run);
    const attempts = await this.#metadataStore.getTaskInstanceAttempts(
      dagId, runId, taskId, mapIndex, regionId, regionIndex,
    );
    return {
      task_instances: attempts.map((attempt) => serializeTaskInstanceHistory(attempt, versionedRun, dag)),
      total_entries: attempts.length,
    };
  }

  async #getTaskInstanceAttempt(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    tryNumber: number,
    reply: FastifyReply,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<unknown> {
    const [dag, run, attempt] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
      this.#metadataStore.getTaskInstanceAttempt(
        dagId, runId, taskId, mapIndex, tryNumber, regionId, regionIndex,
      ),
    ]);
    if (dag === null || run === null || attempt === null) {
      return notFound(reply, 'Task try "' + dagId + '/' + runId + '/' + taskId + '/' + tryNumber + '" was not found.');
    }
    const versionedRun = await withDagRunVersions(this.#metadataStore, run);
    return serializeTaskInstanceHistory(attempt, versionedRun, dag);
  }

  async #getTaskInstanceLogContext(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<boolean> {
    const [dag, run, instance] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
      this.#metadataStore.getTaskInstance(dagId, runId, taskId, mapIndex, regionId, regionIndex, true),
    ]);
    return dag !== null && run !== null && instance !== null;
  }

  async #getTaskInstance(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    reply: FastifyReply,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<unknown> {
    const [dag, run, instance] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
      this.#metadataStore.getTaskInstance(dagId, runId, taskId, mapIndex, regionId, regionIndex),
    ]);
    if (dag === null || run === null || instance === null) {
      return notFound(reply, 'Task instance "' + dagId + '/' + runId + '/' + taskId + '/' + mapIndex + '" was not found.');
    }
    const versionedRun = await withDagRunVersions(this.#metadataStore, run);
    return serializeTaskInstance(instance, versionedRun, dag);
  }

  async #deleteTaskInstance(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    regionId: string | null,
    regionIndex: number | null,
    reply: FastifyReply,
  ): Promise<unknown> {
    if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
      return reply.code(400).send({ detail: 'map_index must be an integer greater than or equal to -1.' });
    }
    if ((regionId === null) !== (regionIndex === null)) {
      return reply.code(400).send({ detail: 'region_id and region_index must be supplied together.' });
    }

    const [dag, run] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
    ]);
    if (dag === null || run === null) {
      return notFound(reply, 'The DAG or DAG run was not found.');
    }
    const taskInstances = (await this.#metadataStore.listTaskInstances(dagId, runId))
      .filter((instance) => instance.taskId === taskId);
    if (taskInstances.length === 0) {
      return notFound(reply, 'The task instance was not found.');
    }

    const versionedRun = await withDagRunVersions(this.#metadataStore, run);
    const runVersion = versionedRun.dagVersions?.find(
      (version) => version.id === getDagRunDefinitionVersionId(versionedRun.dagRun),
    );
    const definitionsById = new Map((versionedRun.dagVersions ?? []).map((version) => [
      version.id,
      version.versionData,
    ]));
    const currentTaskDefinition = dag.definition.tasks.find((task) => task.taskId === taskId);
    if (regionId === null && currentTaskDefinition === undefined) {
      return notFound(reply, 'Task id ' + taskId + ' was not found in DAG ' + dagId + '.');
    }
    if (regionId === null) {
      const taskWasInLoop = taskInstances.some((instance) => {
        if (instance.regionId !== null && instance.regionId !== undefined) {
          return true;
        }
        if (instance.dagVersionId == null) {
          return false;
        }
        const instanceDefinition = definitionsById.get(instance.dagVersionId) ??
          runVersion?.versionData ?? dag.definition;
        return instanceDefinition.tasks.find((task) => task.taskId === taskId)?.loopGroupId != null;
      });
      if (currentTaskDefinition?.loopGroupId != null || taskWasInLoop) {
        return reply.code(400).send({ detail: 'Select a region and index for this task instance.' });
      }
    }

    const selectedInstances = taskInstances.filter((instance) =>
      instance.mapIndex === mapIndex &&
      instance.regionId === regionId &&
      instance.regionIndex === regionIndex,
    );
    const instance = selectedInstances[0];
    if (instance === undefined) {
      return notFound(reply, 'The task instance was not found.');
    }

    const taskVersion = versionedRun.dagVersions?.find((version) => version.id === instance.dagVersionId);
    const definition = regionId === null
      ? dag.definition
      : taskVersion?.versionData ?? runVersion?.versionData ?? dag.definition;
    if (!definition.tasks.some((task) => task.taskId === taskId)) {
      return notFound(reply, 'Task id ' + taskId + ' was not found in DAG ' + dagId + '.');
    }

    const result = await this.#metadataStore.deleteTaskInstance(instance);
    if (result === 'not_found') {
      return notFound(reply, 'The task instance was not found.');
    }
    if (result === 'conflict') {
      return reply.code(409).send({ detail: 'The task instance changed before it could be deleted.' });
    }
    return reply.code(200).send();
  }

  async #handleBulkDagRuns(pathDagId: string, request: BulkDagRunBody): Promise<BulkDagApiResponse> {
    const response: BulkDagApiResponse = { create: null, update: null, delete: null };
    for (const action of request.actions) {
      const result = response[action.action] ?? { success: [], errors: [] };
      response[action.action] = result;
      if (action.action === 'create') {
        result.errors.push({
          error: 'Dag Runs bulk create is not supported. Use the trigger Dag Run endpoint instead.',
          status_code: 405,
        });
        continue;
      }

      if (action.action === 'update') {
        const entitiesByIdentity = new Map<string, {
          readonly dagId: string;
          readonly runId: string;
          readonly entity: BulkDagRunEntity;
        }>();
        for (const entity of action.entities) {
          const dagId = entity.dag_id || pathDagId;
          const runId = entity.dag_run_id;
          if (dagId === '~' || runId === '~') {
            result.errors.push({
              error: pathDagId === '~'
                ? 'When using wildcard in path, dag_id must be specified in request body for dag_run_id: ' + runId
                : 'A concrete dag_id and dag_run_id must be specified for bulk DAG run updates.',
              status_code: 400,
            });
            continue;
          }
          entitiesByIdentity.set(JSON.stringify([dagId, runId]), { dagId, runId, entity });
        }
        if (entitiesByIdentity.size === 0) {
          continue;
        }

        const entities = [...entitiesByIdentity.values()];
        const records = await this.#metadataStore.getDagRunRecordsByIdentities(entities.map(({ dagId, runId }) => ({
          dagId,
          runId,
        })));
        const recordsByIdentity = new Map(records.map((record) => [
          JSON.stringify([record.dagRun.dagId, record.dagRun.runId]),
          record,
        ]));
        const missing = entities.filter(({ dagId, runId }) =>
          !recordsByIdentity.has(JSON.stringify([dagId, runId])),
        );
        const policy = action.action_on_non_existence ?? 'fail';
        if (policy === 'fail' && missing.length > 0) {
          const identifiers = missing
            .map(({ dagId, runId }) => [dagId, runId] as const)
            .sort(([leftDagId, leftRunId], [rightDagId, rightRunId]) =>
              leftDagId.localeCompare(rightDagId) || leftRunId.localeCompare(rightRunId));
          result.errors.push({
            error: 'The DagRuns with these identifiers: ' + JSON.stringify(identifiers) + ' were not found.',
            status_code: 404,
          });
          continue;
        }

        for (const { dagId, runId, entity } of entities) {
          const identity = JSON.stringify([dagId, runId]);
          if (!recordsByIdentity.has(identity)) {
            continue;
          }
          if (entity.note != null) {
            const noted = await this.#metadataStore.updateDagRunNote(dagId, runId, entity.note);
            if (noted === null) {
              result.errors.push({
                error: `The DagRun with dag_id: \`${dagId}\` and run_id: \`${runId}\` was not found.`,
                status_code: 404,
              });
              break;
            }
          }
          if (entity.state != null) {
            const updated = await this.#setDagRunState(dagId, runId, entity.state);
            if (updated === 'not_found') {
              result.errors.push({
                error: `The DagRun with dag_id: \`${dagId}\` and run_id: \`${runId}\` was not found.`,
                status_code: 404,
              });
              break;
            }
            if (updated === 'conflict') {
              result.errors.push({
                error: `The DagRun with dag_id: \`${dagId}\` and run_id: \`${runId}\` changed before its state could be updated.`,
                status_code: 409,
              });
              break;
            }
          }
          result.success.push(dagId + '.' + runId);
        }
        continue;
      }

      const entitiesByIdentity = new Map<string, { readonly dagId: string; readonly runId: string }>();
      for (const entity of action.entities) {
        const dagId = typeof entity === 'string' ? pathDagId : entity.dag_id || pathDagId;
        const runId = typeof entity === 'string' ? entity : entity.dag_run_id;
        if (dagId === '~' || runId === '~') {
          result.errors.push({
            error: typeof entity === 'string'
              ? 'When using wildcard in path, dag_id must be specified in BulkDAGRunBody object, not as string for dag_run_id: ' + runId
              : 'When using wildcard in path, dag_id must be specified in request body for dag_run_id: ' + runId,
            status_code: 400,
          });
          continue;
        }
        entitiesByIdentity.set(JSON.stringify([dagId, runId]), { dagId, runId });
      }
      if (entitiesByIdentity.size === 0) {
        continue;
      }

      const entities = [...entitiesByIdentity.values()];
      const records = await this.#metadataStore.getDagRunRecordsByIdentities(entities);
      const recordsByIdentity = new Map(records.map((record) => [
        JSON.stringify([record.dagRun.dagId, record.dagRun.runId]),
        record,
      ]));
      const missing = entities.filter(({ dagId, runId }) =>
        !recordsByIdentity.has(JSON.stringify([dagId, runId])),
      );
      const policy = action.action_on_non_existence ?? 'fail';
      if (policy === 'fail' && missing.length > 0) {
        const identifiers = missing
          .map(({ dagId, runId }) => [dagId, runId] as const)
          .sort(([leftDagId, leftRunId], [rightDagId, rightRunId]) =>
            leftDagId.localeCompare(rightDagId) || leftRunId.localeCompare(rightRunId));
        result.errors.push({
          error: 'The DagRuns with these identifiers: ' + JSON.stringify(identifiers) + ' were not found.',
          status_code: 404,
        });
        continue;
      }

      for (const { dagId, runId } of entities.sort((left, right) =>
        left.dagId.localeCompare(right.dagId) || left.runId.localeCompare(right.runId))) {
        const existing = recordsByIdentity.get(JSON.stringify([dagId, runId]));
        if (existing === undefined) {
          continue;
        }
        if (existing.dagRun.state === 'running') {
          result.errors.push({
            error: `The DagRun with dag_id: \`${dagId}\` and run_id: \`${runId}\` cannot be deleted in running state`,
            status_code: 409,
          });
          continue;
        }
        const deleted = await this.#metadataStore.deleteDagRun(dagId, runId);
        if (deleted === 'deleted') {
          result.success.push(dagId + '.' + runId);
        } else if (deleted === 'conflict') {
          result.errors.push({
            error: `The DagRun with dag_id: \`${dagId}\` and run_id: \`${runId}\` cannot be deleted in running state`,
            status_code: 409,
          });
        } else if (policy === 'fail') {
          result.errors.push({
            error: `The DagRun with dag_id: \`${dagId}\` and run_id: \`${runId}\` was not found.`,
            status_code: 404,
          });
        }
      }
    }
    return response;
  }

  async #setDagRunState(
    dagId: string,
    runId: string,
    state: Exclude<DagRunState, 'running'>,
  ): Promise<'updated' | 'not_found' | 'conflict'> {
    const [dag, record] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
    ]);
    if (dag === null || record === null) {
      return 'not_found';
    }
    const versionedRecord = await withDagRunVersions(this.#metadataStore, record);
    const runVersion = versionedRecord.dagVersions?.find(
      (version) => version.id === getDagRunDefinitionVersionId(versionedRecord.dagRun),
    );
    const definition = runVersion?.versionData ?? dag.definition;
    return this.#metadataStore.setDagRunState(dagId, runId, state, definition.tasks, new Date());
  }

  async #bulkTaskInstances(
    pathDagId: string,
    pathRunId: string,
    request: BulkTaskInstanceBody,
  ): Promise<BulkTaskInstanceApiResponse> {
    const response: BulkTaskInstanceApiResponse = { create: null, update: null, delete: null };
    for (const action of request.actions) {
      const result = response[action.action] ?? { success: [], errors: [] };
      response[action.action] = result;
      if (action.action === 'create') {
        result.errors.push({ error: 'Task instances bulk create is not supported', status_code: 405 });
        continue;
      }

      if (action.action === 'update') {
        const entitiesByIdentity = new Map<string, BulkTaskInstanceEntity>();
        for (const entity of action.entities) {
          const dagId = entity.dag_id ?? pathDagId;
          const runId = entity.dag_run_id ?? pathRunId;
          const identity = JSON.stringify([
            dagId,
            runId,
            entity.task_id,
            entity.map_index ?? null,
            entity.region_id ?? null,
            entity.region_index ?? null,
          ]);
          entitiesByIdentity.set(identity, entity);
        }

        for (const entity of entitiesByIdentity.values()) {
          const dagId = entity.dag_id ?? pathDagId;
          const runId = entity.dag_run_id ?? pathRunId;
          if (dagId === '~' || runId === '~') {
            result.errors.push({
              error: 'When using wildcard in path, dag_id and dag_run_id must be specified for each task instance.',
              status_code: 400,
            });
            break;
          }
          if ((entity.region_id == null) !== (entity.region_index == null)) {
            result.errors.push({ error: 'region_id and region_index must be supplied together.', status_code: 400 });
            break;
          }

          let selected = (await this.#metadataStore.listTaskInstances(dagId, runId))
            .filter((instance) => instance.taskId === entity.task_id);
          if (entity.region_id != null && entity.region_index != null) {
            selected = selected.filter((instance) =>
              instance.regionId === entity.region_id && instance.regionIndex === entity.region_index,
            );
          } else if (selected.some((instance) => instance.regionId != null)) {
            result.errors.push({ error: 'Select region coordinates for loop task instances.', status_code: 409 });
            break;
          }
          if (entity.map_index != null) {
            selected = selected.filter((instance) => instance.mapIndex === entity.map_index);
          }
          if (selected.length === 0) {
            if ((action.action_on_non_existence ?? 'fail') === 'fail') {
              result.errors.push({
                error: `No task instance found for dag_id: ${dagId}, run_id: ${runId}, task_id: ${entity.task_id}`,
                status_code: 404,
              });
              break;
            }
            continue;
          }

          const mapIndexes = [...new Set(selected.map((instance) => instance.mapIndex))].sort((a, b) => a - b);
          const query: TaskInstancePatchQuery = action.update_mask == null
            ? {}
            : { update_mask: action.update_mask };
          for (const mapIndex of mapIndexes) {
            const target = selected.find((instance) => instance.mapIndex === mapIndex)!;
            try {
              await this.#patchTaskInstance(
                dagId,
                runId,
                entity.task_id,
                mapIndex,
                query,
                entity,
              );
              result.success.push(taskInstanceBulkSuccessKey(target));
            } catch (error) {
              if (!(error instanceof TaskInstanceApiError)) {
                throw error;
              }
              if (error.statusCode === 404 && (action.action_on_non_existence ?? 'fail') === 'skip') {
                continue;
              }
              const statusCode = error.statusCode === 400 && error.message.includes('region and index')
                ? 409
                : error.statusCode;
              result.errors.push({ error: error.message, status_code: statusCode });
              break;
            }
          }
        }
        continue;
      }

      const deleteEntitiesByIdentity = new Map<string, string | BulkTaskInstanceEntity>();
      for (const entity of action.entities) {
        const taskId = typeof entity === 'string' ? entity : entity.task_id;
        const dagId = typeof entity === 'string' ? pathDagId : entity.dag_id ?? pathDagId;
        const runId = typeof entity === 'string' ? pathRunId : entity.dag_run_id ?? pathRunId;
        const identity = typeof entity === 'string'
          ? JSON.stringify([dagId, runId, taskId, null, null, null])
          : JSON.stringify([
            dagId,
            runId,
            taskId,
            entity.map_index ?? null,
            entity.region_id ?? null,
            entity.region_index ?? null,
          ]);
        deleteEntitiesByIdentity.set(identity, entity);
      }

      for (const entity of deleteEntitiesByIdentity.values()) {
        const taskId = typeof entity === 'string' ? entity : entity.task_id;
        const dagId = typeof entity === 'string' ? pathDagId : entity.dag_id ?? pathDagId;
        const runId = typeof entity === 'string' ? pathRunId : entity.dag_run_id ?? pathRunId;
        if (dagId === '~' || runId === '~') {
          result.errors.push({
            error: 'When using wildcard in path, dag_id and dag_run_id must be specified for each task instance.',
            status_code: 400,
          });
          continue;
        }
        const mapIndex = typeof entity === 'string' ? null : entity.map_index ?? null;
        const regionId = typeof entity === 'string' ? null : entity.region_id ?? null;
        const regionIndex = typeof entity === 'string' ? null : entity.region_index ?? null;
        if ((regionId === null) !== (regionIndex === null)) {
          result.errors.push({ error: 'region_id and region_index must be supplied together.', status_code: 400 });
          continue;
        }

        let selected = (await this.#metadataStore.listTaskInstances(dagId, runId))
          .filter((instance) => instance.taskId === taskId);
        if (regionId !== null && regionIndex !== null) {
          selected = selected.filter((instance) =>
            instance.regionId === regionId && instance.regionIndex === regionIndex,
          );
        } else if (selected.some((instance) => instance.regionId != null)) {
          result.errors.push({ error: 'Select region coordinates for loop task instances.', status_code: 409 });
          continue;
        }
        if (mapIndex !== null) {
          selected = selected.filter((instance) => instance.mapIndex === mapIndex);
        }
        if (selected.length === 0) {
          if ((action.action_on_non_existence ?? 'fail') === 'fail') {
            result.errors.push({
              error: `No task instance found for dag_id: ${dagId}, run_id: ${runId}, task_id: ${taskId}`,
              status_code: 404,
            });
            continue;
          }
          continue;
        }

        for (const instance of selected) {
          const deleted = await this.#metadataStore.deleteTaskInstance(instance);
          if (deleted === 'deleted') {
            result.success.push(taskInstanceBulkSuccessKey(instance));
          } else if (deleted === 'not_found' && (action.action_on_non_existence ?? 'fail') === 'skip') {
            continue;
          } else {
            result.errors.push({
              error: deleted === 'not_found'
                ? `Task instance ${dagId}/${runId}/${taskId}[${instance.mapIndex}] was not found.`
                : `Task instance ${dagId}/${runId}/${taskId}[${instance.mapIndex}] changed before it could be deleted.`,
              status_code: deleted === 'not_found' ? 404 : 409,
            });
          }
        }
      }
    }
    return response;
  }

  #sendTaskInstanceApiError(error: unknown, reply: FastifyReply): unknown {
    if (!(error instanceof TaskInstanceApiError)) {
      throw error;
    }
    return reply.code(error.statusCode).send({ detail: error.message });
  }

  async #patchTaskInstance(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number | null,
    query: TaskInstancePatchQuery,
    body: TaskInstancePatchBody,
    dryRun = false,
  ): Promise<unknown> {
    const bodyRegionId = body.region_id ?? null;
    const bodyRegionIndex = body.region_index ?? null;
    const hasQueryRegion = query.region_id !== undefined || query.region_index !== undefined;
    const hasBodyRegion = bodyRegionId !== null || bodyRegionIndex !== null;
    if (hasQueryRegion && (query.region_id === undefined || query.region_index === undefined)) {
      throw new TaskInstanceApiError(400, 'region_id and region_index must be supplied together.');
    }
    if (hasQueryRegion && hasBodyRegion &&
        (bodyRegionId !== query.region_id || bodyRegionIndex !== query.region_index)) {
      throw new TaskInstanceApiError(400, 'Body and query loop coordinates must match.');
    }
    const regionId = hasQueryRegion ? query.region_id! : bodyRegionId;
    const regionIndex = hasQueryRegion ? query.region_index! : bodyRegionIndex;
    if ((regionId === null) !== (regionIndex === null)) {
      throw new TaskInstanceApiError(400, 'region_id and region_index must be supplied together.');
    }
    const includePast = body.include_past ?? false;
    const includeFuture = body.include_future ?? false;
    if (regionId !== null && (includePast || includeFuture)) {
      throw new TaskInstanceApiError(400, 'Regional selection requires one explicit DAG run.');
    }

    const updateMask = queryStringValues(query.update_mask);
    const restrictToMask = updateMask !== undefined && updateMask.length > 0;
    const updateState = Object.hasOwn(body, 'new_state') &&
      (!restrictToMask || updateMask.includes('new_state'));
    const updateNote = Object.hasOwn(body, 'note') &&
      (!restrictToMask || updateMask.includes('note')) &&
      (restrictToMask || body.note !== null);
    const [dag, run] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
    ]);
    if (dag === null || run === null) {
      throw new TaskInstanceApiError(404, 'The DAG or DAG run was not found.');
    }
    const anchorInstances = await this.#metadataStore.listTaskInstances(dagId, runId);
    const taskInstances = anchorInstances.filter((instance) => instance.taskId === taskId);
    if (taskInstances.length === 0) {
      throw new TaskInstanceApiError(404, 'The task instance was not found.');
    }

    const versionedRun = await withDagRunVersions(this.#metadataStore, run);
    const runVersion = versionedRun.dagVersions?.find(
      (version) => version.id === getDagRunDefinitionVersionId(versionedRun.dagRun),
    );
    const definitionsById = new Map((versionedRun.dagVersions ?? []).map((version) => [
      version.id,
      version.versionData,
    ]));
    const currentTaskDefinition = dag.definition.tasks.find((task) => task.taskId === taskId);
    if (regionId === null && currentTaskDefinition === undefined) {
      throw new TaskInstanceApiError(404, 'Task id ' + taskId + ' was not found in DAG ' + dagId + '.');
    }
    if (regionId === null) {
      const taskWasInLoop = taskInstances.some((instance) => {
        if (instance.dagVersionId == null) {
          return false;
        }
        const instanceDefinition = definitionsById.get(instance.dagVersionId) ??
          runVersion?.versionData ?? dag.definition;
        return instanceDefinition.tasks.find((task) => task.taskId === taskId)?.loopGroupId != null;
      });
      if (currentTaskDefinition?.loopGroupId != null || taskWasInLoop) {
        throw new TaskInstanceApiError(400, 'Select a region and index for this task instance.');
      }
    }

    const mapScopedTaskInstances = taskInstances.filter((instance) =>
      mapIndex === null || instance.mapIndex === mapIndex,
    );
    const selectedInstances = mapScopedTaskInstances.filter((instance) =>
      instance.regionId === regionId && instance.regionIndex === regionIndex,
    );
    if (selectedInstances.length === 0) {
      throw new TaskInstanceApiError(404, 'The task instance was not found.');
    }

    const taskVersion = versionedRun.dagVersions?.find(
      (version) => version.id === selectedInstances[0]?.dagVersionId,
    );
    const definition = regionId === null
      ? dag.definition
      : taskVersion?.versionData ?? runVersion?.versionData ?? dag.definition;
    const taskDefinition = definition.tasks.find((task) => task.taskId === taskId);
    if (taskDefinition === undefined) {
      throw new TaskInstanceApiError(404, 'Task id ' + taskId + ' was not found in DAG ' + dagId + '.');
    }

    let selectedRuns = [run];
    const anchorLogicalDate = run.dagRun.logicalDate;
    if (updateState && (includePast || includeFuture) && anchorLogicalDate !== null) {
      const allRuns = await listAllDagRunRecords(this.#metadataStore, dagId);
      selectedRuns = selectTaskInstanceDagRuns(
        definition,
        run,
        allRuns,
        includePast,
        includeFuture,
      );
    }

    const taskIds = selectTaskInstanceTaskIdsForState(
      definition,
      taskId,
      body.include_upstream ?? false,
      body.include_downstream ?? false,
    );
    const taskDefinitions = new Map(definition.tasks.map((task) => [task.taskId, task]));
    const selectedRunInstances = updateState
      ? (await Promise.all(selectedRuns.map((selectedRun) =>
        this.#metadataStore.listTaskInstances(dagId, selectedRun.dagRun.runId),
      ))).flat()
      : [];
    const stateTargets = updateState
      ? selectedRunInstances.filter((instance) => {
        if (!taskIds.has(instance.taskId)) {
          return false;
        }
        const candidateDefinition = taskDefinitions.get(instance.taskId);
        if (instance.taskId === taskId) {
          return (mapIndex === null || instance.mapIndex === mapIndex) &&
            instance.regionId === regionId && instance.regionIndex === regionIndex;
        }
        if (regionId !== null) {
          if (candidateDefinition?.loopGroupId === taskDefinition.loopGroupId) {
            return instance.regionId === regionId && instance.regionIndex === regionIndex;
          }
          return instance.regionId === null && instance.regionIndex === null;
        }
        return candidateDefinition?.loopGroupId != null ||
          instance.regionId === null && instance.regionIndex === null;
      })
      : [];
    const failedDownstreamTargets = updateState && regionId === null
      ? selectFailedDownstreamTaskInstanceTargets(
        definition,
        [taskId],
        selectedRunInstances,
        stateTargets,
        body.new_state!,
      )
      : [];

    if (!updateState && !updateNote) {
      return serializeTaskInstanceCollection(
        selectedInstances,
        [versionedRun],
        dag,
      );
    }

    if (dryRun) {
      const responseInstances = updateState
        ? stateTargets.filter((instance) => instance.state !== body.new_state)
        : selectedInstances;
      const responseRunRecords = await this.#metadataStore.getDagRunRecordsByIdentities(responseInstances.map((instance) => ({
        dagId: instance.dagId,
        runId: instance.runId,
      })));
      const responseRuns = await this.#metadataStore.attachDagRunVersions(responseRunRecords);
      return serializeTaskInstanceCollection(responseInstances, responseRuns, dag);
    }

    const patched = await this.#metadataStore.patchTaskInstances(
      updateNote ? selectedInstances : [],
      stateTargets,
      {
        ...(updateState && body.new_state !== undefined ? { newState: body.new_state } : {}),
        ...(updateNote ? { note: body.note ?? null } : {}),
        ...(failedDownstreamTargets.length === 0 ? {} : { failedDownstreamTargets }),
      },
    );
    if (patched.state === 'not_found') {
      throw new TaskInstanceApiError(404, 'The task instance was not found.');
    }
    if (patched.state === 'conflict') {
      throw new TaskInstanceApiError(409, 'The task instances changed state before the update completed.');
    }

    const patchedById = new Map(patched.taskInstances.map((instance) => [taskInstanceUuid(instance), instance]));
    const changedStateTargetIds = new Set(stateTargets
      .filter((instance) => instance.state !== body.new_state)
      .map(taskInstanceUuid));
    const responseInstances = regionId !== null && updateState
      ? patched.taskInstances.filter((instance) => changedStateTargetIds.has(taskInstanceUuid(instance)))
      : selectedInstances.map((instance) => patchedById.get(taskInstanceUuid(instance)) ?? instance);
    const responseRunRecords = await this.#metadataStore.getDagRunRecordsByIdentities(responseInstances.map((instance) => ({
      dagId: instance.dagId,
      runId: instance.runId,
    })));
    const responseRuns = await this.#metadataStore.attachDagRunVersions(responseRunRecords);
    return serializeTaskInstanceCollection(responseInstances, responseRuns, dag);
  }

  async #patchTaskGroupInstances(
    dagId: string,
    runId: string,
    groupId: string,
    query: TaskInstancePatchQuery,
    body: TaskInstancePatchBody,
    dryRun = false,
  ): Promise<unknown> {
    const bodyRegionId = body.region_id ?? null;
    const bodyRegionIndex = body.region_index ?? null;
    const hasQueryRegion = query.region_id !== undefined || query.region_index !== undefined;
    const hasBodyRegion = bodyRegionId !== null || bodyRegionIndex !== null;
    if (hasQueryRegion && (query.region_id === undefined || query.region_index === undefined)) {
      throw new TaskInstanceApiError(400, 'region_id and region_index must be supplied together.');
    }
    if (hasQueryRegion && hasBodyRegion &&
        (bodyRegionId !== query.region_id || bodyRegionIndex !== query.region_index)) {
      throw new TaskInstanceApiError(400, 'Body and query loop coordinates must match.');
    }
    const regionId = hasQueryRegion ? query.region_id! : bodyRegionId;
    const regionIndex = hasQueryRegion ? query.region_index! : bodyRegionIndex;
    if ((regionId === null) !== (regionIndex === null)) {
      throw new TaskInstanceApiError(400, 'region_id and region_index must be supplied together.');
    }
    const includePast = body.include_past ?? false;
    const includeFuture = body.include_future ?? false;
    if (regionId !== null && (includePast || includeFuture)) {
      throw new TaskInstanceApiError(400, 'Regional selection requires one explicit DAG run.');
    }

    const updateMask = queryStringValues(query.update_mask);
    const restrictToMask = updateMask !== undefined && updateMask.length > 0;
    const updateState = Object.hasOwn(body, 'new_state') &&
      (!restrictToMask || updateMask.includes('new_state'));
    const updateNote = Object.hasOwn(body, 'note') &&
      (!restrictToMask || updateMask.includes('note')) &&
      (restrictToMask || body.note !== null);
    const [dag, run] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
    ]);
    if (dag === null || run === null) {
      throw new TaskInstanceApiError(404, 'The DAG or DAG run was not found.');
    }

    const groupTaskIds = getTaskGroupTaskIds(dag.definition, groupId);
    if (groupTaskIds === null) {
      throw new TaskInstanceApiError(404, 'Task group ' + groupId + ' was not found in DAG ' + dagId + '.');
    }
    const groupTaskIdSet = new Set(groupTaskIds);
    const groupTaskDefinitions = dag.definition.tasks.filter((task) => groupTaskIdSet.has(task.taskId));
    const [anchorInstances, trajectories] = await Promise.all([
      this.#metadataStore.listTaskInstances(dagId, runId),
      this.#metadataStore.listTaskLoopTrajectories(dagId, runId),
    ]);
    let selectedGroupInstances = anchorInstances.filter((instance) => groupTaskIdSet.has(instance.taskId));
    if (selectedGroupInstances.length === 0) {
      throw new TaskInstanceApiError(404, 'No task instances found for task group ' + groupId + '.');
    }

    let regionalLoopGroupId: string | null = null;
    if (regionId === null) {
      const taskDefinitions = new Map(dag.definition.tasks.map((task) => [task.taskId, task]));
      if (selectedGroupInstances.some((instance) =>
        instance.regionId !== null &&
        taskDefinitions.get(instance.taskId)?.loopGroupId != null,
      )) {
        throw new TaskInstanceApiError(400, 'Select a region and index for this loop group.');
      }
    } else {
      const trajectory = trajectories.find((candidate) => candidate.regionId === regionId);
      if (trajectory === undefined) {
        throw new TaskInstanceApiError(404, 'Selected loop region was not found.');
      }
      regionalLoopGroupId = trajectory.groupId;
      const regionalGroupTaskIds = new Set(groupTaskDefinitions
        .filter((task) => task.loopGroupId === regionalLoopGroupId)
        .map((task) => task.taskId));
      if (regionalGroupTaskIds.size === 0) {
        throw new TaskInstanceApiError(400, 'Group coordinates must identify an enclosing loop pass.');
      }
      selectedGroupInstances = selectedGroupInstances.filter((instance) =>
        regionalGroupTaskIds.has(instance.taskId) &&
        instance.regionId === regionId &&
        instance.regionIndex === regionIndex,
      );
      if (selectedGroupInstances.length === 0) {
        throw new TaskInstanceApiError(404, 'No task instances found for the selected task group loop pass.');
      }
    }

    if (!updateState && !updateNote) {
      const versionedRun = await withDagRunVersions(this.#metadataStore, run);
      return serializeTaskInstanceCollection(selectedGroupInstances, [versionedRun], dag);
    }

    let selectedRuns = [run];
    if (updateState && (includePast || includeFuture) && run.dagRun.logicalDate !== null) {
      selectedRuns = selectTaskInstanceDagRuns(
        dag.definition,
        run,
        await listAllDagRunRecords(this.#metadataStore, dagId),
        includePast,
        includeFuture,
      );
    }

    const stateTaskIds = updateState
      ? selectTaskInstanceTaskIdsForState(
        dag.definition,
        groupTaskIds,
        body.include_upstream ?? false,
        body.include_downstream ?? false,
      )
      : new Set<string>();
    const taskDefinitionsById = new Map(dag.definition.tasks.map((task) => [task.taskId, task]));
    const selectedRunInstances = updateState
      ? (await Promise.all(selectedRuns.map((selectedRun) =>
        this.#metadataStore.listTaskInstances(dagId, selectedRun.dagRun.runId),
      ))).flat()
      : [];
    const stateTargets = updateState
      ? selectedRunInstances.filter((instance) => {
        if (!stateTaskIds.has(instance.taskId)) {
          return false;
        }
        const taskDefinition = taskDefinitionsById.get(instance.taskId);
        if (regionId !== null) {
          if (taskDefinition?.loopGroupId === regionalLoopGroupId) {
            return instance.regionId === regionId && instance.regionIndex === regionIndex;
          }
          return instance.regionId === null && instance.regionIndex === null;
        }
        return taskDefinition?.loopGroupId != null ||
          instance.regionId === null && instance.regionIndex === null;
      })
      : [];
    const failedDownstreamTargets = updateState && regionId === null
      ? selectFailedDownstreamTaskInstanceTargets(
        dag.definition,
        groupTaskIds,
        selectedRunInstances,
        stateTargets,
        body.new_state!,
      )
      : [];

    if (dryRun) {
      const responseInstances = updateState
        ? stateTargets.filter((instance) => instance.state !== body.new_state)
        : selectedGroupInstances;
      const responseRuns = await this.#metadataStore.getDagRunRecordsByIdentities(
        responseInstances.map((instance) => ({ dagId: instance.dagId, runId: instance.runId })),
      );
      return serializeTaskInstanceCollection(
        responseInstances,
        await this.#metadataStore.attachDagRunVersions(responseRuns),
        dag,
      );
    }

    const patched = await this.#metadataStore.patchTaskInstances(
      updateNote ? selectedGroupInstances : [],
      stateTargets,
      {
        ...(updateState ? { newState: body.new_state! } : {}),
        ...(updateNote ? { note: body.note ?? null } : {}),
        ...(failedDownstreamTargets.length === 0 ? {} : { failedDownstreamTargets }),
      },
    );
    if (patched.state === 'not_found') {
      throw new TaskInstanceApiError(404, 'A selected task instance was not found.');
    }
    if (patched.state === 'conflict') {
      throw new TaskInstanceApiError(409, 'The selected task instances changed before the update completed.');
    }
    const responseRuns = await this.#metadataStore.getDagRunRecordsByIdentities(
      patched.taskInstances.map((instance) => ({ dagId: instance.dagId, runId: instance.runId })),
    );
    return serializeTaskInstanceCollection(
      patched.taskInstances,
      await this.#metadataStore.attachDagRunVersions(responseRuns),
      dag,
    );
  }

  async #getTaskInstanceDependencies(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    reply: FastifyReply,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<unknown> {
    const [dag, run, instance] = await Promise.all([
      this.#metadataStore.getDagDefinitionRecord(dagId),
      this.#metadataStore.getDagRunRecord(dagId, runId),
      this.#metadataStore.getTaskInstance(dagId, runId, taskId, mapIndex, regionId, regionIndex),
    ]);
    if (dag === null || run === null || instance === null) {
      return notFound(reply, 'Task instance "' + dagId + '/' + runId + '/' + taskId + '/' + mapIndex + '" was not found.');
    }
    return { dependencies: await getTaskInstanceDependencies(this.#metadataStore, dag, run, instance) };
  }

  async #setBackfillPaused(backfillIdValue: string, isPaused: boolean, reply: FastifyReply): Promise<unknown> {
    const backfillId = parseBackfillId(backfillIdValue);
    if (backfillId === null) {
      return reply.code(400).send({ detail: 'backfill_id must be a positive integer.' });
    }
    const backfill = await this.#metadataStore.getBackfillRecord(backfillId);
    if (backfill === null) {
      return notFound(reply, 'Backfill "' + backfillIdValue + '" was not found.');
    }
    if (backfill.state !== 'active') {
      return reply.code(409).send({ detail: 'Only active backfills can be paused or unpaused.' });
    }
    const updated = await this.#metadataStore.setBackfillPaused(backfillId, isPaused);
    if (!updated) {
      return reply.code(409).send({ detail: 'The backfill changed state before the request completed.' });
    }
    const [current, dag] = await Promise.all([
      this.#metadataStore.getBackfillRecord(backfillId),
      this.#metadataStore.getDagDefinitionRecord(backfill.dagId),
    ]);
    if (current === null || dag === null) {
      return notFound(reply, 'Backfill "' + backfillIdValue + '" was not found.');
    }
    return serializeBackfill(current, dag);
  }
}

function serializeTaskDefinition(
  task: DagDefinitionRecord['definition']['tasks'][number],
  definition: DagDefinitionRecord['definition'],
  downstreamTaskIds: readonly string[],
  defaultPoolName: string,
): TaskApiResponse {
  return {
    task_id: task.taskId,
    task_display_name: task.taskDisplayName ?? task.taskId,
    owner: task.owner ?? 'airflow',
    start_date: task.startDate === undefined ? definition.startDate : task.startDate,
    end_date: task.endDate === undefined ? definition.endDate : task.endDate,
    trigger_rule: task.triggerRule,
    executor: task.executor ?? null,
    depends_on_past: task.dependsOnPast === true || task.waitForDownstream === true,
    wait_for_downstream: task.waitForDownstream ?? false,
    retries: task.retries,
    queue: task.queue ?? 'default',
    pool: isDefaultTaskPool(task) ? defaultPoolName : task.pool,
    pool_slots: task.poolSlots,
    max_active_tis_per_dag: task.maxActiveTisPerDag ?? null,
    max_active_tis_per_dagrun: task.maxActiveTisPerDagRun ?? null,
    execution_timeout: task.executionTimeoutMs == null ? null : serializeTimeDelta(task.executionTimeoutMs),
    retry_delay: serializeTimeDelta(task.retryDelayMs),
    retry_exponential_backoff: task.retryExponentialBackoff ?? 0,
    max_retry_delay: task.maxRetryDelayMs == null ? null : serializeTimeDelta(task.maxRetryDelayMs),
    has_on_execute_callback: task.hasOnExecuteCallback ?? false,
    has_on_success_callback: task.hasOnSuccessCallback ?? false,
    has_on_failure_callback: task.hasOnFailureCallback ?? false,
    has_on_retry_callback: task.hasOnRetryCallback ?? false,
    has_on_skipped_callback: task.hasOnSkippedCallback ?? false,
    priority_weight: task.priorityWeight,
    weight_rule: task.weightRule,
    is_setup: task.setup,
    is_teardown: task.teardown,
    on_failure_fail_dagrun: task.onFailureFailDagRun ?? false,
    ui_color: '#fff',
    ui_fgcolor: '#000',
    template_fields: Object.freeze([...(task.templateFields ?? [])]),
    downstream_task_ids: Object.freeze([...downstreamTaskIds]),
    doc_md: null,
    operator_name: getTaskOperatorName(task),
    params: getParamDefaults(mergeParamDefinitions(definition.params ?? {}, task.params ?? {})),
    is_mapped: task.mappingInputs.length > 0 || task.mappedGroupId != null,
    do_xcom_push: task.doXcomPush ?? true,
    multiple_outputs: task.multipleOutputs ?? false,
    extra_links: Object.freeze([...(task.extraLinks ?? [])]),
  };
}

function getTaskOperatorName(task: TaskDefinition | undefined): string {
  if (task?.operatorName != null) {
    return task.operatorName;
  }
  if (
    task?.controlFlow?.kind === 'branch' ||
    task?.controlFlow?.kind === 'condition' ||
    task?.controlFlow?.kind === 'switch'
  ) {
    return 'BranchPythonOperator';
  }
  if (task?.controlFlow?.kind === 'shortCircuit') {
    return 'ShortCircuitOperator';
  }
  return 'Task';
}

function validateDagRunConfParams(
  definition: DagDefinitionRecord['definition'],
  dagRunConf: Readonly<Record<string, unknown>>,
): void {
  if (!(getAirflowConfigBoolean('core', 'dag_run_conf_overrides_params') ?? true)) {
    return;
  }
  try {
    resolveParamValues(definition.params ?? {}, dagRunConf);
  } catch (error) {
    if (error instanceof ParamValidationError) {
      throw new ApiInputError(error.message);
    }
    throw error;
  }
}

function serializeTimeDelta(milliseconds: number): TimeDeltaApiResponse {
  const millisecondsPerDay = 86_400_000;
  const days = Math.floor(milliseconds / millisecondsPerDay);
  const remainderMilliseconds = milliseconds % millisecondsPerDay;
  const seconds = Math.floor(remainderMilliseconds / 1_000);
  return {
    __type: 'TimeDelta',
    days,
    seconds,
    microseconds: (remainderMilliseconds - seconds * 1_000) * 1_000,
  };
}

function getDownstreamTaskIds(
  definition: DagDefinitionRecord['definition'],
): ReadonlyMap<string, readonly string[]> {
  return getTaskDownstreamIndex(getTaskDefinitionIndex(definition.tasks));
}

function selectTaskInstanceTaskIdsForState(
  definition: DagDefinitionRecord['definition'],
  taskIds: string | readonly string[],
  includeUpstream: boolean,
  includeDownstream: boolean,
): ReadonlySet<string> {
  const taskById = new Map(definition.tasks.map((task) => [task.taskId, task]));
  const downstream = getDownstreamTaskIds(definition);
  const roots = typeof taskIds === 'string' ? [taskIds] : [...taskIds];
  const selected = new Set<string>(roots);
  const collectRelatives = (
    roots: readonly string[],
    relativesFor: (taskId: string) => readonly string[],
    shouldSelect: (taskId: string) => boolean = () => true,
  ): void => {
    const visited = new Set(roots);
    const pending = [...roots];
    while (pending.length > 0) {
      const current = pending.pop();
      if (current === undefined) {
        continue;
      }
      for (const relatedTaskId of relativesFor(current)) {
        if (!visited.has(relatedTaskId)) {
          visited.add(relatedTaskId);
          pending.push(relatedTaskId);
        }
        if (shouldSelect(relatedTaskId)) {
          selected.add(relatedTaskId);
        }
      }
    }
  };
  if (includeUpstream) {
    collectRelatives(roots, (current) => taskById.get(current)?.upstreamTaskIds ?? []);
  }
  if (includeDownstream) {
    collectRelatives(
      roots,
      (current) => downstream.get(current) ?? [],
      (relatedTaskId) => taskById.get(relatedTaskId)?.teardown !== true,
    );
  }
  return selected;
}

function getTaskGroupTaskIds(
  definition: DagDefinitionRecord['definition'],
  groupId: string,
): readonly string[] | null {
  const groupsById = new Map(definition.taskGroups.map((group) => [group.groupId, group]));
  if (!groupsById.has(groupId)) {
    return null;
  }
  const taskIds = new Set<string>();
  const visitedGroups = new Set<string>();
  const pending = [groupId];
  while (pending.length > 0) {
    const current = pending.pop();
    if (current === undefined || visitedGroups.has(current)) {
      continue;
    }
    visitedGroups.add(current);
    const group = groupsById.get(current);
    if (group === undefined) {
      continue;
    }
    for (const taskId of group.taskIds) {
      taskIds.add(taskId);
    }
    pending.push(...group.childGroupIds);
  }
  return Object.freeze([...taskIds]);
}

const taskGroupTaskIdsCache = new WeakMap<object, Map<string, ReadonlySet<string>>>();

function taskBelongsToTaskGroup(
  definition: DAGDefinition,
  taskId: string,
  groupId: string,
): boolean {
  let groupTaskIdsById = taskGroupTaskIdsCache.get(definition);
  if (groupTaskIdsById === undefined) {
    groupTaskIdsById = new Map<string, ReadonlySet<string>>();
    taskGroupTaskIdsCache.set(definition, groupTaskIdsById);
  }
  let groupTaskIds = groupTaskIdsById.get(groupId);
  if (groupTaskIds === undefined) {
    groupTaskIds = new Set(getTaskGroupTaskIds(definition, groupId) ?? []);
    groupTaskIdsById.set(groupId, groupTaskIds);
  }
  return groupTaskIds.has(taskId);
}

function selectTaskInstanceDagRuns(
  definition: DagDefinitionRecord['definition'],
  anchorRun: DagRunRecord,
  allRuns: readonly DagRunRecord[],
  includePast: boolean,
  includeFuture: boolean,
): DagRunRecord[] {
  const anchorDate = anchorRun.dagRun.logicalDate;
  if (anchorDate === null) {
    return [anchorRun];
  }
  const datedRuns = allRuns.filter((candidate) => candidate.dagRun.logicalDate !== null);
  const firstDate = datedRuns.reduce((first, candidate) => {
    const candidateDate = candidate.dagRun.logicalDate!;
    return candidateDate.getTime() < first.getTime() ? candidateDate : first;
  }, anchorDate);
  const lastDate = datedRuns.reduce((last, candidate) => {
    const candidateDate = candidate.dagRun.logicalDate!;
    return candidateDate.getTime() > last.getTime() ? candidateDate : last;
  }, anchorDate);
  const startDate = includePast ? firstDate : anchorDate;
  const endDate = includeFuture ? lastDate : anchorDate;
  const timetableDefinition = definition.timetableDefinition ?? inferTimetableDefinition(
    definition.schedule,
    definition.scheduleDescription,
    definition.timezone,
  );
  const timetable = deserializeTimetable(timetableDefinition, definition.assetScheduleDefinition);

  if (timetable === null || timetableDefinition?.type === 'partitioned_asset' ||
      timetableDefinition?.type === 'partitioned_at_runtime') {
    return datedRuns.filter((candidate) => {
      const candidateDate = candidate.dagRun.logicalDate!.getTime();
      return candidateDate >= startDate.getTime() && candidateDate <= endDate.getTime();
    });
  }
  if (timetable.partitioned === true) {
    return [anchorRun];
  }
  if (!timetable.periodic) {
    return [anchorRun];
  }

  const scheduleStart = timetableDefinition?.type === 'custom'
    ? getScheduleBounds(definition).earliest
    : definition.startDate === null ? null : new Date(definition.startDate);
  const restriction = logicalDateRestriction(
    timetable, startDate, endDate, endDate,
    scheduleStart !== null && scheduleStart <= startDate ? scheduleStart : null, null,
  );
  const scheduledLogicalDates = new Set<number>([anchorDate.getTime()]);
  let cursor: DagRunInfo | null = null;
  while (restriction !== null) {
    const next = nextTimetableRunInfo(timetable, cursor, restriction);
    if (next === null) {
      break;
    }
    if (next.logicalDate === null) throw new TypeError('A time-based timetable requires a logical date.');
    const logicalDate = next.logicalDate.getTime();
    if (cursor !== null && next.runAfter.getTime() <= cursor.runAfter.getTime()) {
      throw new Error('Task state timetable did not advance beyond the previous run.');
    }
    if (logicalDate > endDate.getTime()) {
      break;
    }
    if (logicalDate >= startDate.getTime()) {
      scheduledLogicalDates.add(logicalDate);
    }
    cursor = next;
  }

  const selectedRuns = datedRuns.filter(({ dagRun }) => {
    const logicalDate = dagRun.logicalDate!.getTime();
    return logicalDate >= startDate.getTime() && logicalDate <= endDate.getTime() &&
      (dagRun.runType === 'scheduled' || dagRun.runType === 'backfill' || scheduledLogicalDates.has(logicalDate));
  });
  if (!selectedRuns.some((candidate) => candidate.dagRun.runId === anchorRun.dagRun.runId)) {
    selectedRuns.push(anchorRun);
  }
  return selectedRuns;
}

function selectTaskInstanceDownstreamTaskIds(
  definition: DagDefinitionRecord['definition'],
  rootTaskIds: readonly string[],
): ReadonlySet<string> {
  const downstream = getDownstreamTaskIds(definition);
  const visited = new Set(rootTaskIds);
  const selected = new Set<string>();
  const pending = [...rootTaskIds];
  while (pending.length > 0) {
    const current = pending.pop();
    if (current === undefined) {
      continue;
    }
    for (const taskId of downstream.get(current) ?? []) {
      if (!visited.has(taskId)) {
        visited.add(taskId);
        pending.push(taskId);
      }
      selected.add(taskId);
    }
  }
  return selected;
}

function selectFailedDownstreamTaskInstanceTargets(
  definition: DagDefinitionRecord['definition'],
  rootTaskIds: readonly string[],
  instances: readonly TaskInstance[],
  stateTargets: readonly TaskInstance[],
  newState: TaskInstanceManualState,
): readonly TaskInstanceClearTarget[] {
  const downstreamTaskIds = selectTaskInstanceDownstreamTaskIds(definition, rootTaskIds);
  const stateTargetIds = new Set(stateTargets.map(taskInstanceUuid));
  const definitionsByTaskId = new Map(definition.tasks.map((task) => [task.taskId, task]));
  return instances.flatMap((instance) => {
    if (!downstreamTaskIds.has(instance.taskId)) {
      return [];
    }
    const isStateTarget = stateTargetIds.has(taskInstanceUuid(instance));
    const shouldClear = isStateTarget
      ? newState === 'failed'
      : instance.state === 'failed' || instance.state === 'upstream_failed';
    if (!shouldClear) {
      return [];
    }
    return [{
      dagId: instance.dagId,
      runId: instance.runId,
      taskId: instance.taskId,
      mapIndex: instance.mapIndex,
      regionId: instance.regionId ?? null,
      regionIndex: instance.regionIndex ?? null,
      maxTries: (definitionsByTaskId.get(instance.taskId)?.retries ?? 0) + 1,
      expectedTryNumber: instance.tryNumber,
      expectedState: instance.state,
    }];
  });
}

function serializeTaskInstanceCollection(
  instances: readonly TaskInstance[],
  runs: readonly DagRunRecord[],
  dag: DagDefinitionRecord,
): Record<string, unknown> {
  const runsByIdentity = new Map(runs.map((run) => [
    JSON.stringify([run.dagRun.dagId, run.dagRun.runId]),
    run,
  ]));
  return {
    task_instances: instances.map((instance) => {
      const run = runsByIdentity.get(JSON.stringify([instance.dagId, instance.runId]));
      if (run === undefined) {
        throw new Error('Task instance refers to a missing DAG run.');
      }
      return serializeTaskInstance(instance, run, dag);
    }),
    total_entries: instances.length,
    total_entries_limit: null,
    next_cursor: null,
    previous_cursor: null,
  };
}

function compareIdentifiers(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function queryOrderBy(value: string | readonly string[] | undefined, fallback: string): readonly string[] {
  if (value === undefined) {
    return [fallback];
  }
  return typeof value === 'string' ? [value] : value;
}

function parsePositiveInteger(value: string): number | null {
  if (!/^[1-9]\d*$/.test(value)) {
    return null;
  }
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) ? parsed : null;
}

function dagSourceContentType(accept: string): 'application/json' | 'text/plain' | null {
  const accepted = accept.split(',').map((part, index) => {
    const [mediaTypeRaw, ...parameters] = part.trim().toLowerCase().split(';');
    const mediaType = mediaTypeRaw?.trim() ?? '';
    const qualityText = parameters.find((parameter) => parameter.trim().startsWith('q='))?.trim().slice(2);
    const quality = qualityText === undefined ? 1 : Number(qualityText);
    return { mediaType, quality: Number.isFinite(quality) ? Math.max(0, Math.min(1, quality)) : 0, index };
  }).filter((item) => item.quality > 0);
  const supported = ['application/json', 'text/plain'] as const;
  const candidates = supported.flatMap((mediaType, preference) => {
    const matching = accepted
      .filter((item) => item.mediaType === mediaType || item.mediaType === '*/*' || item.mediaType === mediaType.split('/')[0] + '/*')
      .sort((left, right) => {
        const specificity = (value: string) => value === mediaType ? 2 : value === '*/*' ? 0 : 1;
        return specificity(right.mediaType) - specificity(left.mediaType) ||
          right.quality - left.quality || left.index - right.index;
      })[0];
    return matching === undefined ? [] : [{ mediaType, quality: matching.quality, preference }];
  });
  candidates.sort((left, right) => right.quality - left.quality || left.preference - right.preference);
  return candidates[0]?.mediaType ?? null;
}

function dagSourceLanguage(relativeFileloc: string): string | null {
  const extension = relativeFileloc.slice(relativeFileloc.lastIndexOf('.')).toLowerCase();
  if (extension === '.mjs' || extension === '.cjs' || extension === '.js') {
    return 'javascript';
  }
  if (extension === '.ts' || extension === '.mts' || extension === '.cts' || extension === '.tsx') {
    return 'typescript';
  }
  if (extension === '.yaml' || extension === '.yml') return 'yaml';
  return null;
}

function serializeDag(
  record: DagDefinitionRecord,
  latestVersion: DagVersionRecord | null,
  fileTokenSigningKey: string,
): DagApiResponse {
  const { definition, updatedAt } = record;
  const hasTimetable = definition.schedule !== null || definition.scheduleDescription !== null;
  const periodic = definition.timetablePeriodic ?? (hasTimetable && definition.schedule !== '@once');
  return {
    dag_id: definition.dagId,
    dag_display_name: definition.dagDisplayName ?? definition.dagId,
    is_paused: record.schedulingState === 'paused',
    scheduling_state: record.schedulingState,
    is_stale: record.isStale,
    last_parsed_time: updatedAt.toISOString(),
    last_parse_duration: null,
    last_expired: null,
    bundle_name: record.bundleName,
    bundle_version: record.bundleVersion,
    relative_fileloc: record.relativeFileloc,
    fileloc: record.sourceFile,
    description: definition.description.length === 0 ? null : definition.description,
    timetable_summary: definition.schedule,
    timetable_description: definition.scheduleDescription,
    timetable_partitioned: definition.timetablePartitioned ?? (
      definition.timetableDefinition?.type === 'cron_partition' ||
      definition.timetableDefinition?.type === 'partitioned_asset'
    ),
    timetable_periodic: periodic,
    tags: definition.tags.map((name) => ({
      name,
      dag_id: definition.dagId,
      dag_display_name: definition.dagDisplayName ?? definition.dagId,
    })),
    max_active_tasks: definition.maxActiveTasks,
    max_active_runs: definition.maxActiveRuns,
    max_consecutive_failed_dag_runs: definition.maxConsecutiveFailedDagRuns ?? 0,
    has_task_concurrency_limits: definition.tasks.some(
      (task) => (task.pool ?? 'default_pool') !== 'default_pool' || (task.poolSlots ?? 1) !== 1 ||
        task.maxActiveTisPerDag != null || task.maxActiveTisPerDagRun != null,
    ),
    has_on_success_callback: definition.hasOnSuccessCallback ?? false,
    has_on_failure_callback: definition.hasOnFailureCallback ?? false,
    has_import_errors: record.hasImportErrors,
    next_dagrun_logical_date: record.nextRunInfo?.logicalDate?.toISOString() ?? null,
    next_dagrun_data_interval_start: record.nextRunInfo?.dataInterval?.start.toISOString() ?? null,
    next_dagrun_data_interval_end: record.nextRunInfo?.dataInterval?.end.toISOString() ?? null,
    next_dagrun_run_after: record.nextRunInfo?.runAfter.toISOString() ?? null,
    allowed_run_types: definition.allowedRunTypes ?? null,
    owners: definition.owners ?? [],
    is_backfillable: periodic && isDagRunTypeAllowed(definition.allowedRunTypes, 'backfill'),
    file_token: record.bundleName === null || record.relativeFileloc === null
      ? ''
      : createDagFileToken(record.bundleName, record.relativeFileloc, fileTokenSigningKey),
    latest_dag_version: latestVersion === null ? null : serializeDagVersion(
      latestVersion, definition.dagDisplayName ?? definition.dagId,
    ),
  };
}

function serializeDagDetails(
  record: DagDefinitionRecord,
  latestVersion: DagVersionRecord | null,
  fileTokenSigningKey: string,
  activeRunsCount: number,
  isFavorite: boolean,
): DagDetailsApiResponse {
  const definition = record.definition;
  return {
    ...serializeDag(record, latestVersion, fileTokenSigningKey),
    catchup: definition.catchup,
    concurrency: definition.maxActiveTasks,
    fail_fast: definition.failFast ?? false,
    dag_run_timeout: serializeDagRunTimeout(definition.dagRunTimeoutMs),
    asset_expression: serializeDagAssetExpression(definition.assetScheduleDefinition),
    doc_md: definition.docMd ?? null,
    start_date: definition.startDate,
    end_date: definition.endDate,
    is_paused_upon_creation: definition.isPausedUponCreation ?? null,
    params: definition.params ?? null,
    render_template_as_native_obj: definition.renderTemplateAsNativeObj ?? false,
    template_search_path: definition.templateSearchPath ?? null,
    timezone: definition.timezone,
    last_parsed: record.updatedAt.toISOString(),
    default_args: definition.defaultArgs ?? null,
    rerun_with_latest_version: definition.rerunWithLatestVersion ?? null,
    owner_links: definition.ownerLinks ?? null,
    is_favorite: isFavorite,
    active_runs_count: activeRunsCount,
    team_name: record.teamName,
  };
}

function serializeDagAssetExpression(
  expression: AssetScheduleDefinition | null,
): DagAssetExpressionApiResponse | null {
  if (expression === null) {
    return null;
  }
  if (expression.type === 'asset') {
    return {
      asset: {
        uri: expression.asset.uri,
        name: expression.asset.name,
        group: 'asset',
      },
    };
  }
  if (expression.type === 'asset_alias') {
    return { alias: { name: expression.alias.name, group: 'asset' } };
  }
  return expression.type === 'and'
    ? { and: expression.operands.map((operand) => serializeDagAssetExpression(operand)!) }
    : { or: expression.operands.map((operand) => serializeDagAssetExpression(operand)!) };
}

function serializeDagRunTimeout(timeoutMs: number | null | undefined): string | null {
  if (timeoutMs === null || timeoutMs === undefined) {
    return null;
  }
  if (!Number.isSafeInteger(timeoutMs)) {
    throw new TypeError('DAG dagRunTimeoutMs must be a safe integer.');
  }
  const absoluteMs = Math.abs(timeoutMs);
  const days = Math.floor(absoluteMs / 86_400_000);
  let remainingMs = absoluteMs % 86_400_000;
  const hours = Math.floor(remainingMs / 3_600_000);
  remainingMs %= 3_600_000;
  const minutes = Math.floor(remainingMs / 60_000);
  remainingMs %= 60_000;
  const seconds = remainingMs / 1_000;
  const timeParts = [
    hours === 0 ? '' : `${hours}H`,
    minutes === 0 ? '' : `${minutes}M`,
    seconds === 0 && (hours !== 0 || minutes !== 0 || days !== 0)
      ? ''
      : `${Number(seconds.toFixed(3))}S`,
  ].join('');
  const duration = `P${days === 0 ? '' : `${days}D`}${timeParts.length === 0 ? '' : `T${timeParts}`}`;
  return (timeoutMs < 0 ? '-' : '') + (duration === 'P' ? 'PT0S' : duration);
}

class DagSchedulingStatePatchError extends Error {
  constructor(message: string, readonly statusCode: 400 | 422) {
    super(message);
    this.name = 'DagSchedulingStatePatchError';
  }
}

function resolveDagSchedulingState(
  body: DagSchedulingStatePatchBody,
  rawUpdateMask?: string | readonly string[] | null,
): DagSchedulingState {
  const providedFields = [
    ...(body.is_paused === undefined || body.is_paused === null ? [] : ['is_paused']),
    ...(body.scheduling_state === undefined || body.scheduling_state === null ? [] : ['scheduling_state']),
  ];
  if (providedFields.length !== 1) {
    throw new DagSchedulingStatePatchError(
      'Exactly one of `is_paused` or `scheduling_state` must be provided.',
      422,
    );
  }
  const updateMask = typeof rawUpdateMask === 'string'
    ? [rawUpdateMask]
    : rawUpdateMask ?? undefined;
  if (updateMask !== undefined && updateMask.length > 0) {
    if (updateMask.length !== 1 || !['is_paused', 'scheduling_state'].includes(updateMask[0] ?? '')) {
      throw new DagSchedulingStatePatchError(
        'Only one of `is_paused` or `scheduling_state` can be updated through the REST API.',
        400,
      );
    }
    if (updateMask[0] !== providedFields[0]) {
      throw new DagSchedulingStatePatchError(
        'The update_mask field must be provided in the request body.',
        422,
      );
    }
  }
  if (providedFields[0] === 'is_paused') {
    return body.is_paused ? 'paused' : 'active';
  }
  return body.scheduling_state as DagSchedulingState;
}

function serializeDagBundle(bundle: DagBundleRecord, includeDagCount: boolean): Record<string, unknown> {
  return {
    name: bundle.name,
    active: bundle.active,
    version: bundle.version,
    last_refreshed: bundle.lastRefreshed.toISOString(),
    bundle_url: bundle.bundleUrl,
    team_name: bundle.teamName,
    import_error_count: bundle.importErrorCount,
    ...(includeDagCount ? { dag_count: bundle.dagCount } : {}),
  };
}

function serializeDagBundleFile(file: DagBundleFileRecord): Record<string, unknown> {
  return {
    relative_fileloc: file.relativeFileloc,
    dag_count: file.dagCount,
    last_parsed_time: file.lastParsedTime?.toISOString() ?? null,
    last_parse_duration: null,
    import_error_count: file.importErrorCount,
  };
}

function serializeDagImportError(
  importError: DagImportErrorRecord,
  fileTokenSigningKey: string,
): Record<string, unknown> {
  return {
    import_error_id: importError.id,
    timestamp: importError.createdAt.toISOString(),
    filename: importError.filename,
    source_reference: importError.sourceReference,
    bundle_name: importError.bundleName,
    stack_trace: importError.stackTrace,
    file_token: createDagFileToken(importError.bundleName, importError.filename, fileTokenSigningKey),
  };
}

function serializeDagWarning(warning: DagWarningRecord, displayName = warning.dagDisplayName): Record<string, unknown> {
  return {
    dag_id: warning.dagId,
    warning_type: warning.warningType,
    message: warning.message,
    timestamp: warning.timestamp.toISOString(),
    dag_display_name: displayName,
  };
}

function createDagFileToken(bundleName: string, relativeFileloc: string, signingKey: string): string {
  const payload = Buffer.from(JSON.stringify({
    bundle_name: bundleName,
    relative_fileloc: relativeFileloc,
  })).toString('base64url');
  const signature = createHmac('sha256', signingKey).update(payload).digest('base64url');
  return `${payload}.${signature}`;
}

function decodeDagFileToken(token: string, signingKey: string): {
  readonly bundle_name: string;
  readonly relative_fileloc: string;
} | null {
  if (token.length === 0 || token.length > 16_384) {
    return null;
  }
  const parts = token.split('.');
  const payload = parts[0];
  const encodedSignature = parts[1];
  if (
    parts.length !== 2 || payload === undefined || encodedSignature === undefined ||
    !/^[A-Za-z0-9_-]+$/.test(payload) || !/^[A-Za-z0-9_-]+$/.test(encodedSignature)
  ) {
    return null;
  }
  const payloadBytes = Buffer.from(payload, 'base64url');
  const signature = Buffer.from(encodedSignature, 'base64url');
  if (
    payloadBytes.toString('base64url') !== payload || signature.toString('base64url') !== encodedSignature ||
    signature.length !== 32
  ) {
    return null;
  }
  const expectedSignature = createHmac('sha256', signingKey).update(payload).digest();
  if (!timingSafeEqual(signature, expectedSignature)) {
    return null;
  }
  let claims: unknown;
  try {
    claims = JSON.parse(payloadBytes.toString('utf8')) as unknown;
  } catch {
    return null;
  }
  if (
    !isPlainRecord(claims) || Object.keys(claims).length !== 2 ||
    typeof claims.bundle_name !== 'string' || claims.bundle_name.trim().length === 0 ||
    claims.bundle_name.length > 250 || !isSafeRelativeDagFileloc(claims.relative_fileloc)
  ) {
    return null;
  }
  return {
    bundle_name: claims.bundle_name,
    relative_fileloc: claims.relative_fileloc,
  };
}

function isSafeRelativeDagFileloc(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= 2_000 &&
    !value.startsWith('/') && !value.includes('\\') &&
    value.split('/').every((segment) => segment.length > 0 && segment !== '.' && segment !== '..');
}

function serializeDagVersion(
  version: DagVersionRecord,
  displayName = version.versionData.dagDisplayName ?? version.dagId,
): DagVersionApiResponse {
  return {
    id: version.id,
    version_number: version.versionNumber,
    dag_id: version.dagId,
    bundle_name: version.bundleName,
    bundle_version: version.bundleVersion,
    created_at: version.createdAt.toISOString(),
    dag_display_name: displayName,
    bundle_url: null,
  };
}

function configResponseType(acceptHeader: string | readonly string[] | undefined): 'json' | 'text' | null {
  const accept = Array.isArray(acceptHeader) ? acceptHeader[0] ?? '*/*' : acceptHeader ?? '*/*';
  if (accept.startsWith('*/*') || accept.startsWith('application/json')) {
    return 'json';
  }
  if (accept.startsWith('text/plain')) {
    return 'text';
  }
  return null;
}

function sendAirflowConfigResponse(
  reply: FastifyReply,
  responseType: 'json' | 'text',
  sections: readonly AirflowRuntimeConfigSection[],
): FastifyReply {
  if (responseType === 'text') {
    const text = sections
      .map(({ name, options }) =>
        `[${name}]\n${options.map(({ key, value }) => `${key} = ${value}`).join('\n')}\n`,
      )
      .join('\n');
    return reply.type('text/plain').send(text);
  }
  return reply.type('application/json').send({ sections });
}

function serializeBackfill(backfill: BackfillRecord, dag: DagDefinitionRecord): BackfillApiResponse {
  return {
    id: backfill.id,
    dag_id: backfill.dagId,
    from_date: backfill.fromDate.toISOString(),
    to_date: backfill.toDate.toISOString(),
    dag_run_conf: backfill.dagRunConf,
    is_paused: backfill.isPaused,
    reprocess_behavior: backfill.reprocessBehavior,
    max_active_runs: backfill.maxActiveRuns,
    run_on_latest_version: backfill.runOnLatestVersion,
    created_at: backfill.createdAt.toISOString(),
    completed_at: backfill.completedAt?.toISOString() ?? null,
    updated_at: backfill.updatedAt.toISOString(),
    dag_display_name: dag.definition.dagDisplayName ?? dag.definition.dagId,
  };
}

function serializeBackfillDagRun(record: BackfillDagRunRecord): Record<string, unknown> {
  return {
    id: record.id,
    backfill_id: record.backfillId,
    dag_id: record.dagId,
    dag_run_id: record.dagRunId,
    logical_date: record.logicalDate?.toISOString() ?? null,
    partition_key: record.partitionKey,
    partition_date: record.partitionDate?.toISOString() ?? null,
    sort_ordinal: record.sortOrdinal,
    exception_reason: record.exceptionReason,
    dag_run_state: record.dagRunState,
  };
}

async function applyResourceMutation<T>(
  mutation: () => Promise<T>,
): Promise<{ readonly value: T } | { readonly error: { readonly error: string; readonly status_code: number } }> {
  try {
    return { value: await mutation() };
  } catch (error) {
    if (error instanceof TeamOwnershipConflictError || error instanceof TypeError || error instanceof RangeError) {
      return { error: { error: error.message, status_code: error instanceof TeamOwnershipConflictError ? 409 : 400 } };
    }
    throw error;
  }
}

async function applyBulkResourceMutation<T>(
  mutation: () => Promise<T>, result: BulkActionApiResponse,
): Promise<T | null> {
  const change = await applyResourceMutation(mutation);
  if ('error' in change) {
    result.errors.push(change.error);
    return null;
  }
  return change.value;
}

function serializePool(pool: PoolRecord): PoolApiResponse {
  return {
    name: pool.poolName,
    slots: pool.slots,
    description: pool.description,
    include_deferred: pool.includeDeferred,
    occupied_slots: pool.occupiedSlots,
    running_slots: pool.runningSlots,
    queued_slots: pool.queuedSlots,
    scheduled_slots: pool.scheduledSlots,
    open_slots: pool.openSlots,
    deferred_slots: pool.deferredSlots,
    team_name: pool.teamName ?? null,
  };
}

function serializeVariable(variable: VariableRecord): VariableApiResponse {
  return {
    key: variable.key,
    value: redactVariableValue(variable.key, variable.value),
    description: variable.description,
    is_encrypted: variable.isEncrypted,
    team_name: variable.teamName,
  };
}

async function resolveVariableUpdateValue(store: MetadataStore, key: string, value: string): Promise<string> {
  if (!getHideSensitiveVarConnFields() || !value.includes('***')) return value;
  const existing = await store.getVariable(key);
  return existing === null ? value : restoreMaskedVariableValue(key, value, existing.value);
}

function serializeConnection(connection: ConnectionRecord): ConnectionApiResponse {
  return {
    connection_id: connection.connectionId,
    conn_type: connection.connType,
    description: connection.description,
    host: connection.host,
    login: connection.login,
    schema: connection.schema,
    port: connection.port,
    password: connection.password === null || connection.password === '' ? connection.password : '***',
    extra: connection.extra === null
      ? null
      : JSON.stringify(redactConnectionExtra(connection.extra)),
    team_name: connection.teamName,
  };
}

function serializeAirflowProvider(
  provider: ReturnType<typeof collectAirflowProviderMetadata>[number],
): {
  readonly package_name: string;
  readonly description: string;
  readonly version: string;
  readonly documentation_url: string | null;
} {
  return {
    package_name: provider.packageName,
    description: provider.description,
    version: provider.version,
    documentation_url: provider.documentationUrl,
  };
}

function readAirflowPackageVersion(): string {
  const manifest: unknown = JSON.parse(
    readFileSync(new URL('../../package.json', import.meta.url), 'utf8'),
  );
  if (typeof manifest !== 'object' || manifest === null || !('version' in manifest) ||
      typeof manifest.version !== 'string' || manifest.version.trim().length === 0) {
    throw new TypeError('The airflow-typescript package must declare a non-empty version.');
  }
  return manifest.version;
}

function connectionInputFromBody(body: ConnectionBody): ConnectionInput {
  const input: {
    connectionId: string;
    connType: string;
    description?: string | null;
    host?: string | null;
    login?: string | null;
    schema?: string | null;
    password?: string | null;
    port?: number | null;
    extra?: Readonly<Record<string, unknown>> | null;
    teamName?: string | null;
  } = {
    connectionId: body.connection_id,
    connType: body.conn_type,
  };
  if (Object.hasOwn(body, 'description')) input.description = body.description ?? null;
  if (Object.hasOwn(body, 'host')) input.host = body.host ?? null;
  if (Object.hasOwn(body, 'login')) input.login = body.login ?? null;
  if (Object.hasOwn(body, 'schema')) input.schema = body.schema ?? null;
  if (Object.hasOwn(body, 'password')) input.password = body.password ?? null;
  if (Object.hasOwn(body, 'port')) input.port = body.port ?? null;
  if (Object.hasOwn(body, 'team_name')) input.teamName = body.team_name ?? null;
  if (Object.hasOwn(body, 'extra')) input.extra = parseConnectionExtra(body.extra) ?? null;
  return input;
}

function connectionResultFromInput(input: ConnectionInput): ConnectionResult {
  return Object.freeze({
    id: input.connectionId,
    type: input.connType,
    description: input.description ?? null,
    host: input.host ?? null,
    schema: input.schema ?? null,
    login: input.login ?? null,
    password: input.password ?? null,
    port: input.port ?? null,
    extra: input.extra ?? null,
  });
}

function hashConnectionTestToken(token: string): string {
  return createHash('sha256').update(token).digest('hex');
}

function connectionBodyFieldName(field: keyof ConnectionInput): keyof ConnectionBody {
  switch (field) {
    case 'connectionId': return 'connection_id';
    case 'connType': return 'conn_type';
    case 'teamName': return 'team_name';
    default: return field;
  }
}

function isSupportedConnectionUpdateField(field: string): boolean {
  return CONNECTION_UPDATE_FIELDS.has(field);
}

function connectionIdFromBulkDelete(entity: string | ConnectionBody): string {
  return typeof entity === 'string' ? entity : entity.connection_id;
}

function connectionChangesFromBody(
  body: ConnectionBody,
  normalized: ConnectionInput,
  existing: ConnectionRecord,
  updateMask?: readonly string[],
): MutableConnectionChanges {
  const changes: MutableConnectionChanges = {};
  const shouldUpdate = (field: keyof ConnectionInput) =>
    updateMask === undefined
      ? Object.hasOwn(body, connectionBodyFieldName(field))
      : updateMask.includes(
          field === 'connectionId'
            ? 'connection_id'
            : field === 'connType'
              ? 'conn_type'
              : field === 'teamName'
                ? 'team_name'
                : field,
        );
  if (shouldUpdate('connType')) changes.connType = normalized.connType;
  if (shouldUpdate('description') && normalized.description !== undefined) changes.description = normalized.description;
  if (shouldUpdate('host') && normalized.host !== undefined) changes.host = normalized.host;
  if (shouldUpdate('login') && normalized.login !== undefined) changes.login = normalized.login;
  if (shouldUpdate('schema') && normalized.schema !== undefined) changes.schema = normalized.schema;
  if (shouldUpdate('port') && normalized.port !== undefined) changes.port = normalized.port;
  if (shouldUpdate('teamName') && normalized.teamName !== undefined) changes.teamName = normalized.teamName;
  const passwordSelected = updateMask === undefined
    ? Object.hasOwn(body, 'password')
    : updateMask.includes('password');
  if (passwordSelected && body.password !== '***') {
    changes.password = body.password ?? null;
  }
  const extraSelected = updateMask === undefined
    ? Object.hasOwn(body, 'extra')
    : updateMask.includes('extra');
  if (extraSelected) {
    if (!Object.hasOwn(body, 'extra') || !isPlainRecord(normalized.extra)) {
      changes.extra = null;
    } else {
      changes.extra = mergeMaskedConnectionExtra(normalized.extra, existing.extra);
    }
  }
  return changes;
}

function parseConnectionExtra(extra: string | null | undefined): Readonly<Record<string, unknown>> | null | undefined {
  if (extra === undefined) return undefined;
  if (extra === null) return null;
  if (extra === '') return Object.freeze({});
  let value: unknown;
  try {
    value = JSON.parse(extra);
  } catch {
    throw new TypeError('Connection extra must be a JSON object.');
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError('Connection extra must be a JSON object.');
  }
  return Object.freeze(structuredClone(value as Record<string, unknown>));
}

function containsConnectionMask(value: unknown): boolean {
  if (typeof value === 'string') {
    return value.includes('***');
  }
  if (Array.isArray(value)) {
    return value.some(containsConnectionMask);
  }
  if (isPlainRecord(value)) {
    return Object.values(value).some(containsConnectionMask);
  }
  return false;
}

function redactConnectionExtra(extra: Readonly<Record<string, unknown>>): Readonly<Record<string, unknown>> {
  return redactConnectionValue(extra) as Readonly<Record<string, unknown>>;
}

function mergeMaskedConnectionExtra(
  updated: Readonly<Record<string, unknown>>,
  stored: Readonly<Record<string, unknown>> | null,
): Readonly<Record<string, unknown>> {
  if (stored === null) return updated;
  return mergeConnectionValue(updated, stored) as Readonly<Record<string, unknown>>;
}

function redactConnectionValue(value: unknown, key?: string): unknown {
  if (key !== undefined && isSensitiveConnectionField(key) && value !== null && value !== '') {
    return '***';
  }
  if (isPlainRecord(value)) {
    const result: Record<string, unknown> = {};
    for (const [childKey, child] of Object.entries(value)) {
      result[childKey] = redactConnectionValue(child, childKey);
    }
    return Object.freeze(result);
  }
  if (Array.isArray(value)) {
    return value.map((item) => redactConnectionValue(item));
  }
  return value;
}

function mergeConnectionValue(updated: unknown, stored: unknown, key?: string): unknown {
  if (key !== undefined && isSensitiveConnectionField(key) && updated === '***') {
    return stored;
  }
  if (isPlainRecord(updated) && isPlainRecord(stored)) {
    const result: Record<string, unknown> = {};
    for (const [childKey, child] of Object.entries(updated)) {
      result[childKey] = mergeConnectionValue(child, stored[childKey], childKey);
    }
    return Object.freeze(result);
  }
  if (Array.isArray(updated) && Array.isArray(stored)) {
    return updated.map((item, index) => mergeConnectionValue(item, stored[index]));
  }
  return updated;
}

function isSensitiveConnectionField(key: string): boolean {
  return /(?:password|passwd|secret|token|credential|authorization|cookie|api[_-]?key|access[_-]?key|private[_-]?key)/i.test(key);
}

function isPlainRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function serializeVariableValue(value: JsonValue): string {
  if (typeof value === 'string') {
    return value;
  }
  const serialized = JSON.stringify(value, null, 2);
  if (serialized === undefined) {
    throw new TypeError('Airflow variable values must be JSON serializable.');
  }
  return serialized;
}

interface AssetApiReferences {
  readonly scheduledDags: readonly AssetApiResponse['scheduled_dags'][number][];
  readonly producingTasks: readonly AssetTaskReferenceApiResponse[];
  readonly consumingTasks: readonly AssetTaskReferenceApiResponse[];
}

async function listAssetReferencesForUris(
  metadataStore: MetadataStore,
  assetUris: readonly string[],
): Promise<ReadonlyMap<string, AssetApiReferences>> {
  const references = new Map<string, {
    scheduledDags: AssetApiResponse['scheduled_dags'][number][];
    producingTasks: AssetTaskReferenceApiResponse[];
    consumingTasks: AssetTaskReferenceApiResponse[];
  }>();
  for (const reference of await metadataStore.listAssetDagReferencesForUris(assetUris)) {
    const current = references.get(reference.assetUri) ?? { scheduledDags: [], producingTasks: [], consumingTasks: [] };
    const dagReference = {
      dag_id: reference.dagId,
      created_at: reference.createdAt.toISOString(),
      updated_at: reference.updatedAt.toISOString(),
    };
    if (reference.kind === 'schedule') current.scheduledDags.push({ ...dagReference, team_name: reference.teamName });
    else if (reference.kind === 'outlet') {
      current.producingTasks.push({ ...dagReference, task_id: reference.taskId, team_name: reference.teamName });
    }
    else current.consumingTasks.push({ ...dagReference, task_id: reference.taskId });
    references.set(reference.assetUri, current);
  }
  return new Map([...references].map(([uri, value]) => [uri, Object.freeze({
    scheduledDags: Object.freeze(value.scheduledDags),
    producingTasks: Object.freeze(value.producingTasks),
    consumingTasks: Object.freeze(value.consumingTasks),
  })]));
}

function serializeAssetAlias(alias: AssetAliasRecord): AssetAliasApiSummary {
  return { id: alias.assetAliasId, name: alias.name, group: 'asset' };
}

function serializeAsset(
  asset: AssetRecord,
  references?: AssetApiReferences,
  aliases?: readonly AssetAliasRecord[],
  metadata?: AssetResponseMetadata,
): AssetApiResponse {
  return {
    id: asset.assetId,
    uri: asset.uri,
    name: asset.name ?? asset.uri,
    group: 'asset',
    extra: redactAssetExtra(asset.extra),
    created_at: asset.createdAt.toISOString(),
    updated_at: asset.updatedAt.toISOString(),
    scheduled_dags: references?.scheduledDags ?? [],
    producing_tasks: references?.producingTasks ?? [],
    consuming_tasks: references?.consumingTasks ?? [],
    aliases: (aliases ?? []).map(serializeAssetAlias),
    watchers: (metadata?.watchers ?? []).map((watcher) => ({
      name: watcher.name,
      trigger_id: watcher.triggerId,
      created_date: watcher.createdAt.toISOString(),
    })),
    last_asset_event: {
      id: metadata?.lastEvent?.id ?? null,
      timestamp: metadata?.lastEvent?.timestamp.toISOString() ?? null,
    },
  };
}

function serializeAssetEvent(
  event: AssetEventRecord,
  createdDagRuns: readonly AssetEventDagRunReference[] = [],
): AssetEventApiResponse {
  return {
    id: event.id,
    asset_id: event.assetId,
    uri: event.asset.uri,
    name: event.asset.name ?? event.asset.uri,
    group: 'asset',
    extra: redactAssetExtra(event.extra),
    source_task_id: event.sourceTaskId,
    source_dag_id: event.sourceDagId,
    source_run_id: event.sourceRunId,
    source_map_index: event.sourceMapIndex ?? -1,
    source_task_instance_id: event.sourceTaskInstanceId,
    source_region_id: event.sourceRegionId ?? null,
    source_region_index: event.sourceRegionIndex ?? null,
    timestamp: event.timestamp.toISOString(),
    partition_key: event.partitionKey,
    partition_date: event.partitionDate?.toISOString() ?? null,
    created_dagruns: createdDagRuns.map((run) => ({
      run_id: run.runId,
      dag_id: run.dagId,
      logical_date: run.logicalDate?.toISOString() ?? null,
      start_date: run.startDate?.toISOString() ?? null,
      end_date: run.endDate?.toISOString() ?? null,
      state: run.state,
      data_interval_start: run.dataIntervalStart?.toISOString() ?? null,
      data_interval_end: run.dataIntervalEnd?.toISOString() ?? null,
      partition_key: run.partitionKey,
      partition_date: run.partitionDate?.toISOString() ?? null,
    })),
  };
}

function serializeQueuedAssetEvent(
  event: AssetQueuedEventRecord, displayName = event.dagDisplayName,
): Readonly<Record<string, unknown>> {
  return {
    dag_id: event.dagId,
    asset_id: event.assetId,
    created_at: event.createdAt.toISOString(),
    dag_display_name: displayName,
  };
}

function serializeAssetStateStoreEntry(entry: AssetStateStoreEntry): Readonly<Record<string, unknown>> {
  const writer = entry.lastUpdatedBy;
  return {
    key: entry.key,
    value: entry.value,
    updated_at: entry.updatedAt.toISOString(),
    last_updated_by: writer === null
      ? null
      : {
          kind: writer.kind,
          dag_id: writer.dagId,
          run_id: writer.runId,
          task_id: writer.taskId,
          map_index: writer.mapIndex,
          task_instance_id: writer.taskInstanceId,
          region_id: writer.regionId,
          region_index: writer.regionIndex,
          try_number: writer.tryNumber,
        },
  };
}

async function waitForDagRunInterval(intervalSeconds: number, signal: AbortSignal): Promise<void> {
  let remainingMilliseconds = intervalSeconds * 1_000;
  while (remainingMilliseconds > 0 && !signal.aborted) {
    const waitMilliseconds = Math.min(remainingMilliseconds, 2_147_483_647);
    try {
      await sleep(waitMilliseconds, undefined, { signal });
    } catch (error) {
      if (signal.aborted) {
        return;
      }
      throw error;
    }
    remainingMilliseconds -= waitMilliseconds;
  }
}

function serializeDagRunWaitResults(
  values: readonly DagRunResultXComValue[],
): Readonly<Record<string, unknown>> {
  const valuesByTask = new Map<string, DagRunResultXComValue[]>();
  for (const value of values) {
    const entries = valuesByTask.get(value.taskId) ?? [];
    entries.push(value);
    valuesByTask.set(value.taskId, entries);
  }
  return Object.fromEntries([...valuesByTask]
    .sort(([left], [right]) => compareIdentifiers(left, right))
    .map(([taskId, entries]) => {
      const ordered = [...entries].sort((left, right) => left.mapIndex - right.mapIndex);
      const first = ordered[0];
      const value = ordered.length === 1 && first !== undefined && first.mapIndex < 0
        ? first.value
        : ordered.map((entry) => entry.value);
      return [taskId, value];
    }));
}

function serializeDagRun(
  record: Pick<DagRunRecord, 'dagRun' | 'conf' | 'note' | 'backfillId' | 'dagVersions'>,
  dag?: DagDefinitionRecord,
  display?: { readonly dagDisplayName: string; readonly teamName: string | null },
): DagRunApiResponse {
  const { dagRun, conf } = record;
  const endDate = dagRun.endDate?.toISOString() ?? null;
  const startDate = dagRun.startDate?.toISOString() ?? null;
  const duration =
    dagRun.endDate === null || dagRun.startDate === null
      ? null
      : (dagRun.endDate.getTime() - dagRun.startDate.getTime()) / 1000;
  const dagDisplayName = dag?.definition.dagDisplayName ?? display?.dagDisplayName ?? dagRun.dagId;
  return {
    dag_run_id: dagRun.runId,
    dag_id: dagRun.dagId,
    logical_date: dagRun.logicalDate?.toISOString() ?? null,
    queued_at: dagRun.queuedAt.toISOString(),
    start_date: startDate,
    end_date: endDate,
    duration,
    data_interval_start: dagRun.dataIntervalStart?.toISOString() ?? null,
    data_interval_end: dagRun.dataIntervalEnd?.toISOString() ?? null,
    run_after: dagRun.runAfter.toISOString(),
    last_scheduling_decision: null,
    run_type: dagRun.runType,
    state: dagRun.state,
    triggered_by: dagRun.triggeredBy ?? null,
    triggering_user_name: dagRun.triggeringUserName ?? null,
    conf,
    note: record.note,
    dag_versions: record.dagVersions?.map((version) => serializeDagVersion(version, dagDisplayName)) ?? [],
    bundle_version: dagRun.bundleVersion ?? null,
    dag_display_name: dagDisplayName,
    partition_key: dagRun.partitionKey,
    partition_date: dagRun.partitionDate?.toISOString() ?? null,
    team_name: dag?.teamName ?? display?.teamName ?? null,
  };
}

async function serializeDagRunWithVersions(
  metadataStore: MetadataStore,
  record: DagRunRecord,
  dag?: DagDefinitionRecord,
): Promise<DagRunApiResponse> {
  const [versionedRecord, display] = await Promise.all([
    withDagRunVersions(metadataStore, record),
    dag === undefined ? metadataStore.getDagRunDisplayMetadata([record.dagRun.dagId]) : undefined,
  ]);
  return serializeDagRun(versionedRecord, dag, display?.get(record.dagRun.dagId));
}

async function withDagRunVersions(
  metadataStore: MetadataStore,
  record: DagRunRecord,
): Promise<DagRunRecord> {
  const [versionedRecord] = await metadataStore.attachDagRunVersions([record]);
  if (versionedRecord === undefined) {
    throw new Error('DAG run version attachment returned no record.');
  }
  return versionedRecord;
}

class ApiInputError extends Error {}
class ApiValidationError extends ApiInputError {}

async function listAllDagRunRecords(
  metadataStore: MetadataStore,
  dagId: string,
): Promise<DagRunRecord[]> {
  const records: DagRunRecord[] = [];
  let offset = 0;
  let totalEntries = 0;
  do {
    const page = await metadataStore.listDagRunRecords(dagId, { limit: 10_000, offset });
    records.push(...page.items);
    totalEntries = page.totalEntries;
    offset += page.items.length;
  } while (offset < totalEntries && offset > 0);
  return records;
}

function resolveDagRunClearLatestVersion(dag: DagDefinitionRecord, body: DagRunClearBody): boolean {
  return body.run_on_latest_version ??
    dag.definition.rerunWithLatestVersion ??
    getAirflowConfigBoolean('core', 'rerun_with_latest_version') ??
    false;
}

async function previewDagRunClear(
  metadataStore: MetadataStore,
  dag: DagDefinitionRecord,
  record: DagRunRecord,
  options: { readonly onlyFailed: boolean; readonly onlyNew: boolean },
): Promise<readonly Record<string, unknown>[]> {
  const instances = await metadataStore.listTaskInstances(record.dagRun.dagId, record.dagRun.runId);
  if (options.onlyNew) {
    const existingTaskIds = new Set(instances.map((instance) => instance.taskId));
    return dag.definition.tasks
      .filter((task) => !existingTaskIds.has(task.taskId))
      .sort((left, right) => left.taskId.localeCompare(right.taskId))
      .map((task) => ({ task_id: task.taskId, task_display_name: task.taskId }));
  }
  const selected = options.onlyFailed
    ? instances.filter((instance) => instance.state === 'failed' || instance.state === 'upstream_failed')
    : instances;
  const versionedRun = await withDagRunVersions(metadataStore, record);
  return selected.map((instance) => serializeTaskInstance(instance, versionedRun, dag));
}

function parseApiDate(value: string | null | undefined, field: string): Date | null {
  if (value === undefined || value === null) {
    return null;
  }
  const parsed = new Date(value);
  if (Number.isNaN(parsed.getTime())) {
    throw new ApiInputError(field + ' must be a valid date-time.');
  }
  return parsed;
}

interface ApiCalendarDate {
  readonly year: number;
  readonly month: number;
  readonly day: number;
}

function parseApiCalendarDate(value: string | undefined, field: string): ApiCalendarDate | null {
  if (value === undefined) {
    return null;
  }
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value);
  if (match === null) {
    throw new ApiInputError(`${field} must be a valid date.`);
  }
  const date = {
    year: Number(match[1]),
    month: Number(match[2]),
    day: Number(match[3]),
  };
  if (date.year < 1 || date.month < 1 || date.month > 12 || date.day < 1) {
    throw new ApiInputError(`${field} must be a valid date.`);
  }
  const normalized = utcCalendarDate(date);
  if (
    normalized.getUTCFullYear() !== date.year ||
    normalized.getUTCMonth() + 1 !== date.month ||
    normalized.getUTCDate() !== date.day
  ) {
    throw new ApiInputError(`${field} must be a valid date.`);
  }
  return date;
}

function addCalendarDays(date: ApiCalendarDate, days: number): ApiCalendarDate {
  const shifted = new Date(utcCalendarDate(date).getTime());
  shifted.setUTCDate(shifted.getUTCDate() + days);
  return {
    year: shifted.getUTCFullYear(),
    month: shifted.getUTCMonth() + 1,
    day: shifted.getUTCDate(),
  };
}

function utcCalendarDate(date: ApiCalendarDate): Date {
  const result = new Date(0);
  result.setUTCFullYear(date.year, date.month - 1, date.day);
  result.setUTCHours(0, 0, 0, 0);
  return result;
}

function localCalendarDayStart(date: ApiCalendarDate, timezone: string): Date {
  const wallClock = utcCalendarDate(date).getTime();
  const formatter = new Intl.DateTimeFormat('en-US', {
    calendar: 'gregory',
    day: '2-digit',
    hour: '2-digit',
    hourCycle: 'h23',
    minute: '2-digit',
    month: '2-digit',
    numberingSystem: 'latn',
    second: '2-digit',
    timeZone: timezone,
    year: 'numeric',
  });
  const fieldsAt = (timestamp: number): ApiCalendarDate & {
    readonly hour: number;
    readonly minute: number;
    readonly second: number;
  } => {
    const fields = Object.fromEntries(
      formatter.formatToParts(new Date(timestamp)).map((part) => [part.type, part.value]),
    );
    return {
      year: Number(fields.year),
      month: Number(fields.month),
      day: Number(fields.day),
      hour: Number(fields.hour),
      minute: Number(fields.minute),
      second: Number(fields.second),
    };
  };
  const wallClockAt = (timestamp: number): number => {
    const fields = fieldsAt(timestamp);
    const local = new Date(0);
    local.setUTCFullYear(fields.year, fields.month - 1, fields.day);
    local.setUTCHours(fields.hour, fields.minute, fields.second, 0);
    return local.getTime();
  };

  const offsets = new Set<number>();
  for (const sample of [-36, -12, 0, 12, 36]) {
    const timestamp = wallClock + sample * 60 * 60 * 1_000;
    offsets.add(wallClockAt(timestamp) - timestamp);
  }
  const candidates = [...offsets].map((offset) => wallClock - offset);
  const exact = candidates.filter((candidate) => {
    const fields = fieldsAt(candidate);
    return fields.year === date.year && fields.month === date.month && fields.day === date.day &&
      fields.hour === 0 && fields.minute === 0 && fields.second === 0;
  });
  if (exact.length > 0) {
    return new Date(Math.min(...exact));
  }

  const afterGap = candidates
    .map((candidate) => ({ candidate, localTime: wallClockAt(candidate) }))
    .filter(({ localTime }) => localTime >= wallClock)
    .sort((left, right) => left.localTime - right.localTime || left.candidate - right.candidate);
  const firstValidTime = afterGap[0]?.candidate;
  if (firstValidTime === undefined) {
    throw new ApiInputError(`Could not resolve the start of ${date.year}-${date.month}-${date.day} in ${timezone}.`);
  }
  return new Date(firstValidTime);
}

function poolBodyName(body: CreatePoolBody): string {
  const name = body.name ?? body.pool;
  if (name === undefined) throw new TypeError('Pool name is required.');
  return name;
}

function poolNameFromPath(path: PoolPath): string | null {
  const name = path.pool_name ?? path['*'];
  return name !== undefined && name.trim().length > 0 && name.length <= 256 ? name : null;
}

function queryStringValues(value: string | readonly string[] | undefined): readonly string[] | undefined {
  if (value === undefined) {
    return undefined;
  }
  return typeof value === 'string' ? [value] : [...value];
}

function nonEmptyFilterValues<T>(values: readonly T[] | null | undefined): readonly T[] | undefined {
  return values?.length ? values : undefined;
}

function queryNumberValues(value: number | readonly number[] | undefined): readonly number[] | undefined {
  if (value === undefined) {
    return undefined;
  }
  return typeof value === 'number' ? [value] : [...value];
}

interface ApiDateRange {
  readonly gte: Date | null;
  readonly gt: Date | null;
  readonly lte: Date | null;
  readonly lt: Date | null;
}

function parseApiDateRange(query: MappedTaskInstanceListQuery, prefix: string): ApiDateRange {
  const values = query as unknown as Readonly<Record<string, string | undefined>>;
  const gteField = prefix + '_gte';
  const gtField = prefix + '_gt';
  const lteField = prefix + '_lte';
  const ltField = prefix + '_lt';
  return {
    gte: parseApiDate(values[gteField], gteField),
    gt: parseApiDate(values[gtField], gtField),
    lte: parseApiDate(values[lteField], lteField),
    lt: parseApiDate(values[ltField], ltField),
  };
}

function matchesApiDateRange(value: Date | null, range: ApiDateRange): boolean {
  if (value === null) {
    return range.gte === null && range.gt === null && range.lte === null && range.lt === null;
  }
  const timestamp = value.getTime();
  return (range.gte === null || timestamp >= range.gte.getTime()) &&
    (range.gt === null || timestamp > range.gt.getTime()) &&
    (range.lte === null || timestamp <= range.lte.getTime()) &&
    (range.lt === null || timestamp < range.lt.getTime());
}

function matchesNullableApiDateRange(
  value: Date | null,
  range: ApiDateRange,
  nullAllowsLowerBounds: boolean,
  now: Date,
): boolean {
  if (value !== null) {
    return matchesApiDateRange(value, range);
  }
  const hasLowerBound = range.gte !== null || range.gt !== null;
  if (hasLowerBound && !nullAllowsLowerBounds) {
    return false;
  }
  const timestamp = now.getTime();
  return (range.lte === null || timestamp <= range.lte.getTime()) &&
    (range.lt === null || timestamp < range.lt.getTime());
}

function matchesApiNumberRange(
  value: number | null,
  query: MappedTaskInstanceListQuery,
  prefix: 'duration',
): boolean {
  const values = query as unknown as Readonly<Record<string, number | undefined>>;
  const gte = values[prefix + '_gte'];
  const gt = values[prefix + '_gt'];
  const lte = values[prefix + '_lte'];
  const lt = values[prefix + '_lt'];
  if (value === null) {
    return gte === undefined && gt === undefined && lte === undefined && lt === undefined;
  }
  return (gte === undefined || value >= gte) &&
    (gt === undefined || value > gt) &&
    (lte === undefined || value <= lte) &&
    (lt === undefined || value < lt);
}

function matchesApiTextPattern(value: string, pattern: string | undefined, prefix: boolean): boolean {
  if (pattern === undefined || pattern === '~') {
    return true;
  }
  return pattern.split('|').some((candidate) => {
    let term = candidate.trim();
    if (prefix) {
      term = term.replace(/[^\p{L}\p{N}]+$/u, '');
    }
    if (term.length === 0 || term === '~') {
      return true;
    }
    let expression = '';
    for (const character of term) {
      if (!prefix && character === '%') {
        expression += '[\\s\\S]*';
      } else if (!prefix && character === '_') {
        expression += '[\\s\\S]';
      } else if ('.\\^$*+?()[]{}'.includes(character)) {
        expression += '\\' + character;
      } else {
        expression += character;
      }
    }
    return new RegExp((prefix ? '^' : '') + expression, prefix ? '' : 'i').test(value);
  });
}

const taskInstanceApiStates: readonly TaskState[] = [
  'scheduled', 'queued', 'running', 'success', 'restarting', 'failed',
  'up_for_retry', 'up_for_reschedule', 'upstream_failed', 'skipped', 'deferred', 'awaiting_input', 'removed',
];

function parseTaskInstanceStateFilters(
  value: string | readonly string[] | undefined,
): readonly TaskState[] | undefined {
  const values = queryStringValues(value);
  if (values === undefined) return undefined;
  return values.map((state) => {
    if (state === 'none' || state === 'no_status') return 'none';
    if (!taskInstanceApiStates.includes(state as TaskState)) {
      throw new ApiValidationError(
        'Invalid value for state. Valid values are ' + taskInstanceApiStates.join(', ') + '.',
      );
    }
    return state as TaskState;
  });
}

function filterMappedTaskInstances(
  instances: readonly TaskInstance[],
  query: MappedTaskInstanceListQuery,
  run: DagRunRecord,
  versionNumbers: ReadonlyMap<string, number>,
  includeUnmapped = false,
  fallbackDefinition?: DAGDefinition | null,
): TaskInstance[] {
  const matches = createMappedTaskInstanceMatcher(query);
  return instances.filter((instance) => matches(instance, run, versionNumbers, includeUnmapped, fallbackDefinition));
}

function createTaskDefinitionLookup() {
  const versionsByRun = new WeakMap<DagRunRecord, ReadonlyMap<string, DAGDefinition>>();
  return (instance: TaskInstance, run: DagRunRecord, fallback?: DAGDefinition | null) => {
    let definition = fallback ?? null;
    if (instance.dagVersionId != null) {
      let versions = versionsByRun.get(run);
      if (versions === undefined) {
        versions = new Map((run.dagVersions ?? []).map((version) => [version.id, version.versionData]));
        versionsByRun.set(run, versions);
      }
      definition = versions.get(instance.dagVersionId) ?? definition;
    }
    if (definition === null) return { definition, task: undefined };
    return { definition, task: getTaskDefinitionIndex(definition.tasks).tasks.get(instance.taskId) };
  };
}

function createMappedTaskInstanceMatcher(query: MappedTaskInstanceListQuery) {
  const stateFilters = parseTaskInstanceStateFilters(query.state);
  const poolFilters = queryStringValues(query.pool);
  const queueFilters = queryStringValues(query.queue);
  const executorFilters = queryStringValues(query.executor);
  const versionFilters = queryNumberValues(query.version_number);
  const tryFilters = queryNumberValues(query.try_number);
  const mapFilters = queryNumberValues(query.map_index);
  const operatorFilters = queryStringValues(query.operator);
  const dateRanges = {
    run_after: parseApiDateRange(query, 'run_after'),
    logical_date: parseApiDateRange(query, 'logical_date'),
    start_date: parseApiDateRange(query, 'start_date'),
    end_date: parseApiDateRange(query, 'end_date'),
    updated_at: parseApiDateRange(query, 'updated_at'),
  };
  const now = new Date();
  const findTaskDefinition = createTaskDefinitionLookup();
  return (
    instance: TaskInstance,
    run: DagRunRecord,
    versionNumbers: ReadonlyMap<string, number>,
    includeUnmapped: boolean,
    fallbackDefinition?: DAGDefinition | null,
  ): boolean => {
    if ((!includeUnmapped && instance.mapIndex < 0) ||
        (query.task_id !== undefined && instance.taskId !== query.task_id) ||
        (query.region_id !== undefined && instance.regionId !== query.region_id)) {
      return false;
    }
    if (query.region_index !== undefined && (instance.regionIndex ?? -1) !== query.region_index) {
      return false;
    }
    if (stateFilters !== undefined && !stateFilters.includes(instance.state)) {
      return false;
    }
    if (poolFilters !== undefined && !poolFilters.includes(instance.pool)) {
      return false;
    }
    if (query.pool_name_pattern !== undefined &&
        !matchesApiTextPattern(instance.pool, query.pool_name_pattern, false)) {
      return false;
    }
    if (query.pool_name_prefix_pattern !== undefined &&
        !matchesApiTextPattern(instance.pool, query.pool_name_prefix_pattern, true)) {
      return false;
    }
    if (queueFilters !== undefined && !queueFilters.includes(instance.queue)) {
      return false;
    }
    if (query.queue_name_pattern !== undefined &&
        !matchesApiTextPattern(instance.queue, query.queue_name_pattern, false)) {
      return false;
    }
    if (query.queue_name_prefix_pattern !== undefined &&
        !matchesApiTextPattern(instance.queue, query.queue_name_prefix_pattern, true)) {
      return false;
    }
    if (executorFilters !== undefined && !executorFilters.includes(instance.executor ?? 'LocalExecutor')) {
      return false;
    }
    const versionNumber = instance.dagVersionId === undefined || instance.dagVersionId === null
      ? undefined
      : versionNumbers.get(instance.dagVersionId);
    if (versionFilters !== undefined && (versionNumber === undefined || !versionFilters.includes(versionNumber))) {
      return false;
    }
    if (tryFilters !== undefined && !tryFilters.includes(instance.tryNumber)) {
      return false;
    }
    if (operatorFilters !== undefined || query.operator_name_pattern !== undefined ||
        query.operator_name_prefix_pattern !== undefined) {
      const taskDefinition = findTaskDefinition(instance, run, fallbackDefinition).task;
      const operatorName = getTaskOperatorName(taskDefinition);
      if (operatorFilters !== undefined && !operatorFilters.includes(operatorName)) return false;
      if (!matchesApiTextPattern(operatorName, query.operator_name_pattern, false) ||
          !matchesApiTextPattern(operatorName, query.operator_name_prefix_pattern, true)) return false;
    }
    if (mapFilters !== undefined && !mapFilters.includes(instance.mapIndex)) {
      return false;
    }
    if (!matchesTaskInstanceTextPattern(
      instance.renderedMapIndex ?? null,
      query.rendered_map_index_pattern,
      false,
    )) {
      return false;
    }
    if (!matchesTaskInstanceTextPattern(
      instance.renderedMapIndex ?? null,
      query.rendered_map_index_prefix_pattern,
      true,
    )) {
      return false;
    }
    if (!matchesApiDateRange(run.dagRun.runAfter, dateRanges.run_after) ||
        !matchesApiDateRange(run.dagRun.logicalDate, dateRanges.logical_date) ||
        !matchesNullableApiDateRange(
          instance.startDate,
          dateRanges.start_date,
          instance.endDate === null,
          now,
        ) ||
        !matchesNullableApiDateRange(instance.endDate, dateRanges.end_date, true, now) ||
        !matchesApiDateRange(instance.updatedAt ?? null, dateRanges.updated_at)) {
      return false;
    }
    return matchesApiNumberRange(
      instance.durationMs === null ? null : instance.durationMs / 1000,
      query,
      'duration',
    );
  };
}

function matchesTaskInstanceTextPattern(
  value: string | null,
  pattern: string | undefined,
  prefix: boolean,
): boolean {
  return pattern === undefined || pattern.split('|').some((candidate) => {
    const term = candidate.trim();
    if (term === '~') {
      return true;
    }
    if (term.length === 0) {
      return true;
    }
    return value !== null && matchesApiTextPattern(value, term, prefix);
  });
}

function compareTaskInstancesForApi(
  left: TaskInstance,
  right: TaskInstance,
  orderBy: readonly string[],
  run: DagRunRecord,
  fallbackDefinition?: DAGDefinition,
  isPostgres = false,
): number {
  for (const sort of orderBy) {
    const descending = sort.startsWith('-');
    const field = sort.replace(/^-/, '');
    const leftValue = taskInstanceApiSortValue(field, left, run, fallbackDefinition);
    const rightValue = taskInstanceApiSortValue(field, right, run, fallbackDefinition);
    let compared = 0;
    if (leftValue === null || rightValue === null) {
      if (leftValue === rightValue) continue;
      const nullsLast = isPostgres ? !descending : descending;
      return leftValue === null
        ? (nullsLast ? 1 : -1)
        : (nullsLast ? -1 : 1);
    } else if (typeof leftValue === 'number' && typeof rightValue === 'number') {
      compared = leftValue - rightValue;
    } else {
      compared = compareIdentifiers(String(leftValue), String(rightValue));
    }
    if (compared !== 0) {
      return descending ? -compared : compared;
    }
  }
  const tieBreaker = compareIdentifiers(taskInstanceUuid(left), taskInstanceUuid(right));
  return orderBy[0]?.startsWith('-') === true ? -tieBreaker : tieBreaker;
}

interface TaskInstanceBatchSortEntry {
  readonly instance: TaskInstance;
  readonly id: string;
  readonly value: string | number | null;
}

async function selectTaskInstanceBatchPage(
  scan: (visit: (instance: TaskInstance) => void) => Promise<void>,
  offset: number,
  limit: number,
  orderBy: string,
): Promise<{ readonly items: readonly TaskInstance[]; readonly totalEntries: number }> {
  const descending = orderBy.startsWith('-');
  const field = descending ? orderBy.slice(1) : orderBy;
  const capacity = limit === 0 ? 0 : Math.min(Number.MAX_SAFE_INTEGER, offset + limit);
  const heap: TaskInstanceBatchSortEntry[] = [];
  const compare = (left: TaskInstanceBatchSortEntry, right: TaskInstanceBatchSortEntry): number => {
    const compared = compareTaskInstanceBatchValues(left.value, right.value);
    return compared === 0 ? left.id.localeCompare(right.id) : descending ? -compared : compared;
  };
  let totalEntries = 0;
  await scan((instance) => {
    totalEntries++;
    if (capacity === 0) return;
    const id = taskInstanceUuid(instance);
    const entry = { instance, id, value: taskInstanceBatchSortValue(instance, id, field) };
    if (heap.length < capacity) {
      heap.push(entry);
      let index = heap.length - 1;
      while (index > 0) {
        const parent = Math.floor((index - 1) / 2);
        if (compare(heap[index]!, heap[parent]!) <= 0) break;
        [heap[index], heap[parent]] = [heap[parent]!, heap[index]!];
        index = parent;
      }
    } else if (compare(entry, heap[0]!) < 0) {
      heap[0] = entry;
      let index = 0;
      for (;;) {
        const left = index * 2 + 1;
        if (left >= heap.length) break;
        const right = left + 1;
        const child = right < heap.length && compare(heap[right]!, heap[left]!) > 0 ? right : left;
        if (compare(heap[child]!, heap[index]!) <= 0) break;
        [heap[index], heap[child]] = [heap[child]!, heap[index]!];
        index = child;
      }
    }
  });
  heap.sort(compare);
  return { items: heap.slice(offset).map((entry) => entry.instance), totalEntries };
}

function taskInstanceBatchSortValue(instance: TaskInstance, id: string, field: string): string | number | null {
  switch (field) {
    case 'state': return instance.state === 'none' ? null : instance.state;
    case 'duration': return instance.durationMs === null ? null : instance.durationMs / 1000;
    case 'start_date': return instance.startDate?.getTime() ?? null;
    case 'end_date': return instance.endDate?.getTime() ?? null;
    case 'map_index': return instance.mapIndex;
    default: return id;
  }
}

function compareTaskInstanceBatchValues(leftValue: string | number | null, rightValue: string | number | null): number {
  let compared = 0;
  if (leftValue === null || rightValue === null) {
    compared = leftValue === rightValue ? 0 : leftValue === null ? 1 : -1;
  } else if (typeof leftValue === 'number' && typeof rightValue === 'number') {
    compared = leftValue - rightValue;
  } else {
    compared = String(leftValue).localeCompare(String(rightValue));
  }
  return compared;
}

function taskInstanceApiSortValue(
  field: string,
  instance: TaskInstance,
  run: DagRunRecord,
  fallbackDefinition?: DAGDefinition,
): string | number | null {
  switch (field) {
    case 'id':
      return taskInstanceUuid(instance);
    case 'state':
      return instance.state === 'none' ? null : instance.state;
    case 'duration':
      return instance.durationMs === null ? null : instance.durationMs / 1000;
    case 'start_date':
      return instance.startDate?.getTime() ?? null;
    case 'end_date':
      return instance.endDate?.getTime() ?? null;
    case 'map_index':
      return instance.mapIndex;
    case 'try_number':
      return instance.tryNumber;
    case 'logical_date':
      return run.dagRun.logicalDate?.getTime() ?? null;
    case 'run_after':
      return run.dagRun.runAfter.getTime();
    case 'data_interval_start':
      return run.dagRun.dataIntervalStart?.getTime() ?? null;
    case 'data_interval_end':
      return run.dagRun.dataIntervalEnd?.getTime() ?? null;
    case 'rendered_map_index':
      return instance.renderedMapIndex ?? null;
    case 'operator': {
      const definition = run.dagVersions
        ?.find((version) => version.id === instance.dagVersionId)
        ?.versionData ?? fallbackDefinition;
      const task = definition?.tasks.find((candidate) => candidate.taskId === instance.taskId);
      return getTaskOperatorName(task);
    }
    default:
      return null;
  }
}

interface TaskInstanceCollectionRow {
  readonly id: string;
  readonly instance: TaskInstance;
  readonly run: DagRunRecord;
  readonly dag: DagDefinitionRecord | null;
}

interface TaskInstanceCollectionSortField {
  readonly name: string;
  readonly descending: boolean;
}

type TaskInstanceCollectionCursorValue = Date | string | number | null;

interface TaskInstanceCollectionCursor {
  readonly values: readonly TaskInstanceCollectionCursorValue[] | null;
  readonly backward: boolean;
}

function filterTaskInstanceCollectionRows(
  rows: readonly TaskInstanceCollectionRow[],
  query: MappedTaskInstanceListQuery,
): TaskInstanceCollectionRow[] {
  const teams = queryStringValues(query.teams);
  const matches = createMappedTaskInstanceMatcher(query);
  const findTaskDefinition = createTaskDefinitionLookup();
  const versionNumbersByRun = new Map<DagRunRecord, ReadonlyMap<string, number>>();
  const noVersions = new Map<string, number>();
  const needsTask = query.task_display_name_pattern !== undefined ||
    query.task_display_name_prefix_pattern !== undefined || query.loop_id !== undefined ||
    query.task_group_id !== undefined;
  return rows.filter((row) => {
    let versionNumbers: ReadonlyMap<string, number> = noVersions;
    if (query.version_number !== undefined) {
      versionNumbers = versionNumbersByRun.get(row.run) ??
        new Map((row.run.dagVersions ?? []).map((version) => [version.id, version.versionNumber]));
      versionNumbersByRun.set(row.run, versionNumbers);
    }
    if (!matches(row.instance, row.run, versionNumbers, true, row.dag?.definition)) return false;
    const { definition, task } = needsTask
      ? findTaskDefinition(row.instance, row.run, row.dag?.definition)
      : { definition: null, task: undefined };
    if (!matchesApiTextPattern(row.instance.dagId, query.dag_id_pattern, false) ||
        !matchesApiTextPattern(row.instance.dagId, query.dag_id_prefix_pattern, true) ||
        !matchesApiTextPattern(row.instance.runId, query.run_id_pattern, false) ||
        !matchesApiTextPattern(row.instance.runId, query.run_id_prefix_pattern, true) ||
        !matchesApiTextPattern(task?.taskDisplayName ?? row.instance.taskId, query.task_display_name_pattern, false) ||
        !matchesApiTextPattern(task?.taskDisplayName ?? row.instance.taskId, query.task_display_name_prefix_pattern, true)) {
      return false;
    }
    if (query.loop_id !== undefined && task?.loopGroupId !== query.loop_id) {
      return false;
    }
    if (query.iteration !== undefined && row.instance.regionIndex !== query.iteration) {
      return false;
    }
    if (query.task_group_id !== undefined) {
      if (definition === null || task === undefined ||
          !taskBelongsToTaskGroup(definition, task.taskId, query.task_group_id)) {
        return false;
      }
    }
    if (teams !== undefined) {
      const teamName = row.dag?.teamName ?? null;
      if (teamName === null || !teams.includes(teamName)) {
        return false;
      }
    }
    return true;
  });
}

function resolveTaskInstanceCollectionSortFields(
  orderBy: readonly string[],
): readonly TaskInstanceCollectionSortField[] {
  const allowed = new Set([
    'id', 'state', 'duration', 'start_date', 'end_date', 'map_index', 'try_number', 'logical_date',
    'run_after', 'data_interval_start', 'data_interval_end', 'rendered_map_index', 'operator',
  ]);
  if (orderBy.length > 10) {
    throw new RangeError('Ordering with more than 10 parameters is not allowed.');
  }
  const fields = orderBy.map((value) => {
    const descending = value.startsWith('-');
    const name = descending ? value.slice(1) : value;
    if (!allowed.has(name)) {
      throw new RangeError('order_by contains an unsupported task instance field.');
    }
    return name === 'rendered_map_index'
      ? [{ name, descending }, { name: 'map_index', descending }]
      : [{ name, descending }];
  }).flat();
  if (!fields.some((field) => field.name === 'id')) {
    fields.push({ name: 'id', descending: fields[0]?.descending ?? false });
  }
  return fields;
}

function taskInstanceCollectionCursorValue(
  field: TaskInstanceCollectionSortField,
  row: TaskInstanceCollectionRow,
  findTaskDefinition: ReturnType<typeof createTaskDefinitionLookup>,
): TaskInstanceCollectionCursorValue {
  const { instance, run } = row;
  switch (field.name) {
    case 'id': return row.id;
    case 'state': return instance.state === 'none' ? null : instance.state;
    case 'duration': return instance.durationMs === null ? null : instance.durationMs / 1000;
    case 'start_date': return instance.startDate;
    case 'end_date': return instance.endDate;
    case 'map_index': return instance.mapIndex;
    case 'try_number': return instance.tryNumber;
    case 'logical_date': return run.dagRun.logicalDate;
    case 'run_after': return run.dagRun.runAfter;
    case 'data_interval_start': return run.dagRun.dataIntervalStart;
    case 'data_interval_end': return run.dagRun.dataIntervalEnd;
    case 'rendered_map_index': return instance.renderedMapIndex ?? null;
    case 'operator': {
      return getTaskOperatorName(findTaskDefinition(instance, run, row.dag?.definition).task);
    }
    default: throw new RangeError('order_by contains an unsupported task instance field.');
  }
}

function normalizeTaskInstanceCursorValue(
  field: TaskInstanceCollectionSortField,
  value: unknown,
): TaskInstanceCollectionCursorValue {
  if (value === null) return null;
  if (['start_date', 'end_date', 'logical_date', 'run_after', 'data_interval_start', 'data_interval_end'].includes(field.name)) {
    if (value instanceof Date && !Number.isNaN(value.getTime())) return value;
    if (typeof value === 'string' && !Number.isNaN(Date.parse(value))) return new Date(value);
    throw new RangeError('Invalid cursor token.');
  }
  if (['duration', 'map_index', 'try_number'].includes(field.name)) {
    if (typeof value === 'number' && Number.isFinite(value)) return value;
    throw new RangeError('Invalid cursor token.');
  }
  if (typeof value === 'string') return value;
  throw new RangeError('Invalid cursor token.');
}

function decodeTaskInstanceCollectionCursor(
  cursor: string,
  fields: readonly TaskInstanceCollectionSortField[],
): TaskInstanceCollectionCursor {
  if (cursor === '') return { values: null, backward: false };
  const backward = cursor.startsWith('~');
  const token = backward ? cursor.slice(1) : cursor;
  if (!/^[A-Za-z0-9_-]+={0,2}$/.test(token)) {
    throw new RangeError('Invalid cursor token.');
  }
  let decoded: unknown;
  try {
    decoded = decodeMessagePack(Buffer.from(token, 'base64url'));
  } catch {
    throw new RangeError('Invalid cursor token.');
  }
  if (!Array.isArray(decoded)) throw new RangeError('Invalid cursor token structure.');
  if (decoded.length !== fields.length) throw new RangeError('Cursor token does not match current query shape.');
  return {
    values: decoded.map((value, index) => normalizeTaskInstanceCursorValue(fields[index]!, value)),
    backward,
  };
}

function encodeTaskInstanceCollectionCursor(
  row: TaskInstanceCollectionRow,
  fields: readonly TaskInstanceCollectionSortField[],
  findTaskDefinition: ReturnType<typeof createTaskDefinitionLookup>,
): string {
  return Buffer.from(encodeMessagePack(fields.map((field) => taskInstanceCollectionCursorValue(field, row, findTaskDefinition))))
    .toString('base64url');
}

function compareTaskInstanceCursorValue(
  left: TaskInstanceCollectionCursorValue,
  right: TaskInstanceCollectionCursorValue,
  field: TaskInstanceCollectionSortField,
  isPostgres: boolean,
): number {
  if (left === null || right === null) {
    if (left === right) return 0;
    const nullsLast = isPostgres ? !field.descending : field.descending;
    return left === null ? (nullsLast ? 1 : -1) : (nullsLast ? -1 : 1);
  }
  const leftValue = left instanceof Date ? left.getTime() : left;
  const rightValue = right instanceof Date ? right.getTime() : right;
  let compared = typeof leftValue === 'number' && typeof rightValue === 'number'
    ? leftValue - rightValue
    : compareIdentifiers(String(leftValue), String(rightValue));
  if (field.descending) compared = -compared;
  return compared;
}

function compareTaskInstanceCollectionRows(
  left: TaskInstanceCollectionRow,
  right: TaskInstanceCollectionRow,
  fields: readonly TaskInstanceCollectionSortField[],
  isPostgres: boolean,
  findTaskDefinition: ReturnType<typeof createTaskDefinitionLookup>,
): number {
  for (const field of fields) {
    const compared = compareTaskInstanceCursorValue(
      taskInstanceCollectionCursorValue(field, left, findTaskDefinition),
      taskInstanceCollectionCursorValue(field, right, findTaskDefinition),
      field,
      isPostgres,
    );
    if (compared !== 0) return compared;
  }
  return 0;
}

function paginateTaskInstanceCollectionRows(
  rows: readonly TaskInstanceCollectionRow[],
  query: MappedTaskInstanceListQuery,
  isPostgres: boolean,
) {
  const limit = query.limit ?? 50;
  const offset = query.offset ?? 0;
  if (!Number.isSafeInteger(limit) || limit < 0 || limit > 10_000) {
    throw new RangeError('limit must be a safe integer from 0 through 10000.');
  }
  if (!Number.isSafeInteger(offset) || offset < 0) {
    throw new RangeError('offset must be a non-negative safe integer.');
  }
  const cursorMode = query.cursor !== undefined;
  if (cursorMode && limit < 1) throw new RangeError('limit must be at least 1 for cursor pagination.');
  const orderBy = queryOrderBy(query.order_by, 'map_index');
  const fields = resolveTaskInstanceCollectionSortFields(orderBy);
  const findTaskDefinition = createTaskDefinitionLookup();
  const sorted = [...rows].sort((left, right) =>
    compareTaskInstanceCollectionRows(left, right, fields, isPostgres, findTaskDefinition),
  );
  if (!cursorMode) {
    return {
      items: sorted.slice(offset, offset + limit),
      totalEntries: sorted.length,
      totalEntriesLimit: null,
      nextCursor: null,
      previousCursor: null,
    };
  }
  const cursor = decodeTaskInstanceCollectionCursor(query.cursor!, fields);
  let candidates = sorted;
  if (cursor.values !== null) {
    candidates = sorted.filter((row) => {
      const comparison = compareTaskInstanceCollectionRowsToCursor(row, cursor.values!, fields, isPostgres, findTaskDefinition);
      return cursor.backward ? comparison < 0 : comparison > 0;
    });
  }
  if (cursor.backward) candidates = [...candidates].reverse();
  const fetched = candidates.slice(0, limit + 1);
  const hasMore = fetched.length > limit;
  const pageRows = fetched.slice(0, limit);
  if (cursor.backward) pageRows.reverse();
  const hasPrevious = cursor.backward ? hasMore : query.cursor !== '';
  const hasNext = cursor.backward ? true : hasMore;
  return {
    items: pageRows,
    totalEntries: Math.min(sorted.length, 50_000),
    totalEntriesLimit: 50_000,
    nextCursor: hasNext && pageRows.length > 0
      ? encodeTaskInstanceCollectionCursor(pageRows.at(-1)!, fields, findTaskDefinition)
      : null,
    previousCursor: hasPrevious && pageRows.length > 0
      ? `~${encodeTaskInstanceCollectionCursor(pageRows[0]!, fields, findTaskDefinition)}`
      : null,
  };
}

function compareTaskInstanceCollectionRowsToCursor(
  row: TaskInstanceCollectionRow,
  values: readonly TaskInstanceCollectionCursorValue[],
  fields: readonly TaskInstanceCollectionSortField[],
  isPostgres: boolean,
  findTaskDefinition: ReturnType<typeof createTaskDefinitionLookup>,
): number {
  for (let index = 0; index < fields.length; index += 1) {
    const field = fields[index]!;
    const compared = compareTaskInstanceCursorValue(
      taskInstanceCollectionCursorValue(field, row, findTaskDefinition),
      values[index]!,
      field,
      isPostgres,
    );
    if (compared !== 0) return compared;
  }
  return 0;
}

function parseDagRunStateFilters(
  value: string | readonly string[] | undefined,
): readonly (DagRunState | null)[] | undefined {
  const values = queryStringValues(value);
  if (values === undefined) {
    return undefined;
  }
  const supported = new Set<DagRunState>(['queued', 'running', 'success', 'failed']);
  return values.map((state) => {
    if (state === 'none') {
      return null;
    }
    if (!supported.has(state as DagRunState)) {
      throw new ApiInputError('state contains an unsupported DAG run state.');
    }
    return state as DagRunState;
  });
}

function parseDagRunTypeFilters(
  value: string | readonly string[] | undefined,
): readonly (DagRunType | null)[] | undefined {
  const values = queryStringValues(value);
  if (values === undefined) {
    return undefined;
  }
  const supported = new Set<DagRunType>([
    'manual',
    'operator_triggered',
    'scheduled',
    'backfill',
    'asset_triggered',
    'asset_materialization',
  ]);
  return values.map((runType) => {
    if (runType === 'none') {
      return null;
    }
    if (!supported.has(runType as DagRunType)) {
      throw new ApiInputError('run_type contains an unsupported DAG run type.');
    }
    return runType as DagRunType;
  });
}

function parseDagVersionFilters(value: string | readonly string[] | undefined): readonly number[] | undefined {
  const values = queryStringValues(value);
  if (values === undefined) {
    return undefined;
  }
  return values.map((value) => {
    const versionNumber = Number(value);
    if (!/^[1-9]\d*$/.test(value) || !Number.isSafeInteger(versionNumber)) {
      throw new ApiInputError('dag_version must contain positive safe integers.');
    }
    return versionNumber;
  });
}

function toBackfillOptions(
  body: CreateBackfillBody,
  dagRerunWithLatestVersion?: boolean | null,
): BackfillOptions {
  const fromDate = parseApiDate(body.from_date, 'from_date');
  const toDate = parseApiDate(body.to_date, 'to_date');
  if (fromDate === null || toDate === null) {
    throw new ApiInputError('from_date and to_date are required.');
  }
  return Object.freeze({
    dagId: body.dag_id,
    fromDate,
    toDate,
    ...(body.dag_run_conf == null ? {} : { dagRunConf: body.dag_run_conf }),
    reprocessBehavior: body.reprocess_behavior ?? 'none',
    maxActiveRuns: body.max_active_runs ?? 10,
    runBackwards: body.run_backwards ?? false,
    drainDag: body.drain_dag ?? false,
    runOnLatestVersion: body.run_on_latest_version ??
      dagRerunWithLatestVersion ??
      getAirflowConfigBoolean('core', 'rerun_with_latest_version') ??
      true,
  });
}

function parseBackfillPartitionWallBounds(body: CreateBackfillBody): { readonly earliest: Date; readonly latest: Date } {
  // Keep the supplied clock fields when the timetable localizes partition bounds.
  const wallDate = (value: string, field: string): Date => {
    const date = new Date(value.replace(/(?:z|[+-]\d{2}:?\d{2})$/i, 'Z'));
    if (Number.isNaN(date.getTime())) throw new ApiInputError(field + ' must be a valid date-time.');
    return date;
  };
  return { earliest: wallDate(body.from_date, 'from_date'), latest: wallDate(body.to_date, 'to_date') };
}

function parseBackfillId(value: string): number | null {
  if (!/^[1-9]\d*$/.test(value)) {
    return null;
  }
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) ? parsed : null;
}

function parseTaskMapIndex(value: string): number | null {
  if (!/^-?(?:0|[1-9]\d*)$/.test(value)) {
    return null;
  }
  const mapIndex = Number(value);
  return Number.isSafeInteger(mapIndex) && mapIndex >= -1 ? mapIndex : null;
}

function parseAssetId(value: string): number | null {
  if (!/^\d+$/.test(value)) {
    return null;
  }
  const assetId = Number(value);
  return Number.isSafeInteger(assetId) && assetId > 0 ? assetId : null;
}

function executionAssetIdentifier(
  assetName: string | undefined,
  assetUri: string | undefined,
): { readonly kind: 'name' | 'uri'; readonly value: string } | null {
  if (assetName !== undefined && assetUri === undefined) {
    return { kind: 'name', value: assetName };
  }
  if (assetUri !== undefined && assetName === undefined) {
    return { kind: 'uri', value: assetUri };
  }
  return null;
}

function serializeTaskInstance(
  instance: TaskInstance,
  run: DagRunRecord,
  dag: DagDefinitionRecord | null,
): Record<string, unknown> {
  const dagVersion = run.dagVersions?.find((version) => version.id === instance.dagVersionId) ?? null;
  const definition = dagVersion?.versionData ?? dag?.definition ?? null;
  const taskDefinition = definition === null ? undefined : getTaskDefinitionIndex(definition.tasks).tasks.get(instance.taskId);
  const operatorName = getTaskOperatorName(taskDefinition);
  const dagDisplayName = dag?.definition.dagDisplayName ?? definition?.dagDisplayName ?? instance.dagId;
  return {
    id: taskInstanceUuid(instance),
    task_id: instance.taskId,
    dag_id: instance.dagId,
    dag_run_id: instance.runId,
    map_index: instance.mapIndex,
    in_loop: instance.regionId != null && instance.regionIndex != null,
    region_id: instance.regionId ?? null,
    region_index: instance.regionIndex ?? null,
    loop_iteration: instance.regionId == null ? null : instance.regionIndex ?? null,
    logical_date: run.dagRun.logicalDate?.toISOString() ?? null,
    run_after: run.dagRun.runAfter.toISOString(),
    start_date: instance.startDate?.toISOString() ?? null,
    end_date: instance.endDate?.toISOString() ?? null,
    updated_at: instance.updatedAt?.toISOString() ?? null,
    duration: instance.durationMs === null ? null : instance.durationMs / 1000,
    state: instance.state === 'none' ? null : instance.state,
    try_number: instance.tryNumber,
    max_tries: Math.max(0, instance.maxTries - 1),
    task_display_name: taskDefinition?.taskDisplayName ?? instance.taskId,
    dag_display_name: dagDisplayName,
    hostname: instance.hostname ?? null,
    unixname: instance.unixname ?? null,
    pool: instance.pool,
    pool_slots: instance.poolSlots,
    queue: instance.queue,
    priority_weight: definition === null ? 1 : effectiveTaskPriorityWeight(definition.tasks, instance.taskId),
    operator: operatorName,
    operator_name: operatorName,
    queued_when: instance.queuedWhen?.toISOString() ?? null,
    scheduled_when: instance.scheduledWhen?.toISOString() ?? null,
    pid: instance.pid ?? null,
    executor: instance.executor ?? 'LocalExecutor',
    executor_config: '{}',
    note: instance.note ?? null,
    rendered_map_index: instance.renderedMapIndex ?? null,
    rendered_fields: instance.renderedFields ?? {},
    trigger: instance.state === 'deferred' ? serializeTaskInstanceTrigger(instance.trigger) : null,
    triggerer_job: null,
    dag_version: dagVersion === null ? null : serializeDagVersion(dagVersion, dagDisplayName),
    team_name: dag?.teamName ?? null,
    state_reason: instance.retryReason ?? null,
    retry_at: instance.nextRunAt?.toISOString() ?? null,
    reschedule_count: instance.rescheduleCount ?? 0,
  };
}

function serializeTaskInstanceTrigger(trigger: TaskInstance['trigger']): Record<string, unknown> | null {
  if (trigger == null) {
    return null;
  }
  return {
    id: trigger.id,
    classpath: trigger.classpath,
    kwargs: '{}',
    created_date: trigger.createdAt.toISOString(),
    queue: null,
    triggerer_id: trigger.triggererInstanceId === null
      ? null
      : componentJobId(trigger.triggererInstanceId),
  };
}

function serializeHITLDetail(
  detail: HITLDetailRecord,
  taskInstance: Record<string, unknown>,
): Record<string, unknown> {
  return {
    options: detail.options,
    subject: detail.subject,
    body: detail.body,
    defaults: detail.defaults,
    multiple: detail.multiple,
    params: Object.fromEntries(Object.entries(detail.params).map(([key, value]) => [
      key,
      isSerializedHITLParam(value)
        ? value
        : { value, description: null, schema: {} },
    ])),
    assigned_users: detail.assignedUsers,
    created_at: detail.createdAt.toISOString(),
    responded_by_user: detail.respondedByUser,
    responded_at: detail.respondedAt?.toISOString() ?? null,
    chosen_options: detail.chosenOptions,
    params_input: detail.paramsInput,
    response_received: detail.responseReceived,
    task_instance: taskInstance,
  };
}

function isSerializedHITLParam(value: JsonValue): value is Readonly<Record<string, JsonValue>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    'value' in value && 'description' in value && 'schema' in value;
}

function serializeTaskInstanceHistory(
  instance: TaskInstance,
  run: DagRunRecord,
  dag: DagDefinitionRecord,
): Record<string, unknown> {
  const taskInstance = serializeTaskInstance(instance, run, dag);
  return {
    id: taskInstance.id,
    task_id: taskInstance.task_id,
    dag_id: taskInstance.dag_id,
    dag_run_id: taskInstance.dag_run_id,
    map_index: taskInstance.map_index,
    in_loop: taskInstance.in_loop,
    region_id: taskInstance.region_id,
    region_index: taskInstance.region_index,
    loop_iteration: taskInstance.loop_iteration,
    start_date: taskInstance.start_date,
    end_date: taskInstance.end_date,
    updated_at: taskInstance.updated_at,
    duration: taskInstance.duration,
    state: taskInstance.state,
    try_number: taskInstance.try_number,
    max_tries: taskInstance.max_tries,
    task_display_name: taskInstance.task_display_name,
    dag_display_name: taskInstance.dag_display_name,
    hostname: taskInstance.hostname,
    unixname: taskInstance.unixname,
    pool: taskInstance.pool,
    pool_slots: taskInstance.pool_slots,
    queue: taskInstance.queue,
    priority_weight: taskInstance.priority_weight,
    operator: taskInstance.operator,
    operator_name: taskInstance.operator_name,
    queued_when: taskInstance.queued_when,
    scheduled_when: taskInstance.scheduled_when,
    pid: taskInstance.pid,
    executor: taskInstance.executor,
    executor_config: taskInstance.executor_config,
    dag_version: taskInstance.dag_version,
    note: taskInstance.note,
    rendered_fields: taskInstance.rendered_fields,
    state_reason: taskInstance.state_reason,
    retry_at: taskInstance.retry_at,
  };
}

function sendTaskInstanceLogs(
  reply: FastifyReply,
  records: readonly TaskInstanceLogRecord[],
  continuationToken: string | null,
  accept: string | undefined,
): unknown {
  const accepts = (accept ?? '*/*').split(',').map((value) => value.trim().toLowerCase());
  const wantsNdjson = accepts.some((value) => value.split(';', 1)[0] === 'application/x-ndjson');
  if (wantsNdjson) {
    const content = records.map((record) => JSON.stringify({ content: record.content })).join('\n');
    return reply
      .type('application/x-ndjson; charset=utf-8')
      .send(content.length === 0 ? '' : content + '\n');
  }
  return reply.send({
    content: records.map((record) => record.content),
    continuation_token: continuationToken,
  });
}

function parseTaskTryNumber(value: string): number | null {
  if (!/^(0|[1-9]\d*)$/.test(value)) {
    return null;
  }
  const tryNumber = Number(value);
  return Number.isSafeInteger(tryNumber) ? tryNumber : null;
}

function parseTaskLogCursor(value: string | undefined): number | null {
  if (value === undefined) {
    return 0;
  }
  if (!/^(0|[1-9]\d*)$/.test(value)) {
    return null;
  }
  const cursor = Number(value);
  return Number.isSafeInteger(cursor) ? cursor : null;
}

function serializeXComEntry(
  record: XComEntryRecord | XComRecord,
  run: DagRunRecord,
  dag: DagDefinitionRecord,
  options: { readonly deserialize?: boolean; readonly stringify?: boolean } = {},
): Record<string, unknown> {
  const task = dag.definition.tasks.find((definition) => definition.taskId === record.taskId);
  const response: Record<string, unknown> = {
    key: record.key,
    timestamp: record.createdAt.toISOString(),
    logical_date: run.dagRun.logicalDate?.toISOString() ?? null,
    map_index: record.mapIndex,
    task_id: record.taskId,
    region_id: record.regionId ?? null,
    region_index: record.regionIndex ?? null,
    dag_id: record.dagId,
    run_id: record.runId,
    dag_display_name: dag.definition.dagDisplayName ?? dag.definition.dagId,
    task_display_name: task?.taskDisplayName ?? record.taskId,
    run_after: run.dagRun.runAfter.toISOString(),
    team_name: dag.teamName,
  };
  if ('value' in record) {
    let value = record.value;
    if (options.deserialize ?? false) {
      value = deserializeAirflowXComValue(value);
    }
    if (options.stringify ?? false) {
      value = stringifyXComValue(value);
    }
    response.value = value;
  }
  return response;
}

function serializeTaskStateStoreEntry(entry: TaskStateStoreEntry): Record<string, unknown> {
  return {
    key: entry.key,
    value: entry.value,
    updated_at: entry.updatedAt.toISOString(),
    expires_at: entry.expiresAt?.toISOString() ?? null,
  };
}

function taskStateStoreValueSizeBytes(value: unknown): number {
  const serialized = JSON.stringify(value);
  if (serialized === undefined) {
    throw new TypeError('Task state store values must be JSON serializable.');
  }
  return Buffer.byteLength(serialized, 'utf8');
}

function taskStateStoreValueMaxBytes(): number {
  const raw = process.env.AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES ?? '65535';
  const maxBytes = Number(raw);
  if (raw.trim() === '' || !Number.isSafeInteger(maxBytes) || maxBytes < 0) {
    throw new RangeError('AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES must be a non-negative whole number.');
  }
  return maxBytes;
}

function deserializeAirflowXComValue(value: unknown): unknown {
  let decoded = value;
  if (typeof value === 'string') {
    try {
      decoded = JSON.parse(value) as unknown;
    } catch {
      return value;
    }
  }
  return stringifyAirflowSerializedXComValue(decoded);
}

function stringifyAirflowSerializedXComValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(stringifyAirflowSerializedXComValue);
  }
  if (value === null || typeof value !== 'object') {
    return value;
  }
  const entries = Object.entries(value).map(([key, item]) => [key, stringifyAirflowSerializedXComValue(item)] as const);
  const record = Object.fromEntries(entries);
  const className = record.__classname__;
  const version = record.__version__;
  if (typeof className !== 'string' || typeof version !== 'number') {
    return record;
  }
  const data = record.__data__;
  const shortName = className.split('.').at(-1) ?? className;
  if (className.startsWith('airflow.')) {
    if (className.startsWith('airflow.sdk.definitions.asset.') && data !== null && typeof data === 'object') {
      const args = Object.entries(data).map(([key, item]) => `${key}=${pythonRepr(item)}`).join(', ');
      return `${shortName}(${args})`;
    }
    if (data !== null && typeof data === 'object') {
      const locator = (data as Record<string, unknown>).path ?? (data as Record<string, unknown>).uri;
      if (typeof locator === 'string') {
        return `${shortName}(${pythonRepr(locator)})`;
      }
    }
    return `${shortName}(...)`;
  }
  if (typeof data === 'string' || typeof data === 'number' || typeof data === 'boolean') {
    return `${className}@version=${version}(${String(data)})`;
  }
  if (Array.isArray(data)) {
    return `${className}@version=${version}(${data.map((item) => stringifyXComValue(item)).join(',')})`;
  }
  if (data !== null && typeof data === 'object') {
    const fields = Object.entries(data).map(([key, item]) => `${key}=${pythonRepr(item)}`).join(', ');
    return `${className}@version=${version}(${fields})`;
  }
  return `${className}@version=${version}()`;
}

function stringifyXComValue(value: unknown): string | null {
  if (value === null) {
    return null;
  }
  if (typeof value === 'string') {
    return value;
  }
  if (typeof value === 'boolean') {
    return value ? 'True' : 'False';
  }
  if (typeof value === 'number') {
    return String(value);
  }
  return pythonRepr(value);
}

function pythonRepr(value: unknown): string {
  if (typeof value === 'string') {
    return `'${value.replaceAll('\\', '\\\\').replaceAll("'", "\\'").replaceAll('\n', '\\n').replaceAll('\r', '\\r').replaceAll('\t', '\\t')}'`;
  }
  if (value === null) {
    return 'None';
  }
  if (typeof value === 'boolean') {
    return value ? 'True' : 'False';
  }
  if (typeof value === 'number') {
    return String(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map(pythonRepr).join(', ')}]`;
  }
  if (typeof value === 'object') {
    const fields = Object.entries(value).map(([key, item]) => `${pythonRepr(key)}: ${pythonRepr(item)}`).join(', ');
    return `{${fields}}`;
  }
  return String(value);
}

interface TaskDefinitionIndex {
  readonly tasks: ReadonlyMap<string, TaskDefinition>;
  readonly weights: Map<string, number>;
  downstream?: ReadonlyMap<string, readonly string[]>;
}

const taskDefinitionIndexes = new WeakMap<readonly TaskDefinition[], TaskDefinitionIndex>();

function getTaskDefinitionIndex(tasks: readonly TaskDefinition[]): TaskDefinitionIndex {
  let index = taskDefinitionIndexes.get(tasks);
  if (index === undefined) {
    index = { tasks: new Map(tasks.map((task) => [task.taskId, task])), weights: new Map() };
    taskDefinitionIndexes.set(tasks, index);
  }
  return index;
}

function getTaskDownstreamIndex(index: TaskDefinitionIndex): ReadonlyMap<string, readonly string[]> {
  if (index.downstream !== undefined) return index.downstream;
  const downstream = new Map<string, string[]>([...index.tasks.keys()].map((taskId) => [taskId, []]));
  for (const task of index.tasks.values()) {
    for (const upstreamTaskId of task.upstreamTaskIds) {
      downstream.get(upstreamTaskId)?.push(task.taskId);
    }
  }
  for (const taskIds of downstream.values()) taskIds.sort(compareIdentifiers);
  index.downstream = downstream;
  return downstream;
}

function effectiveTaskPriorityWeight(tasks: readonly TaskDefinition[], taskId: string): number {
  const index = getTaskDefinitionIndex(tasks);
  const cached = index.weights.get(taskId);
  if (cached !== undefined) return cached;
  const task = index.tasks.get(taskId);
  if (task === undefined) {
    return 1;
  }
  const weightRule = task.weightRule ?? 'downstream';
  const descendants = weightRule === 'downstream' ? getTaskDownstreamIndex(index) : null;
  const related = new Set<string>();
  const pending = weightRule === 'upstream' ? [...task.upstreamTaskIds] : [...(descendants?.get(taskId) ?? [])];
  if (weightRule !== 'absolute') {
    while (pending.length > 0) {
      const relatedTaskId = pending.pop();
      if (relatedTaskId === undefined || related.has(relatedTaskId)) {
        continue;
      }
      related.add(relatedTaskId);
      const relatedTask = index.tasks.get(relatedTaskId);
      pending.push(...(weightRule === 'upstream'
        ? relatedTask?.upstreamTaskIds ?? []
        : descendants?.get(relatedTaskId) ?? []));
    }
  }
  const rawWeight = (task.priorityWeight ?? 1) + [...related].reduce(
    (total, relatedTaskId) => total + (index.tasks.get(relatedTaskId)?.priorityWeight ?? 1),
    0,
  );
  const weight = Math.min(2_147_483_647, Math.max(-2_147_483_648, rawWeight));
  index.weights.set(taskId, weight);
  return weight;
}

function taskInstanceUuid(instance: TaskInstance): string {
  return createTaskInstanceId(instance);
}

function taskInstanceBulkSuccessKey(instance: TaskInstance): string {
  if (instance.regionId != null) {
    return taskInstanceUuid(instance);
  }
  return `${instance.dagId}.${instance.runId}.${instance.taskId}[${instance.mapIndex}]`;
}

function hasBearerToken(authorization: string | undefined, expectedToken: string): boolean {
  if (authorization === undefined || !authorization.startsWith('Bearer ')) {
    return false;
  }
  const received = Buffer.from(authorization.slice('Bearer '.length));
  const expected = Buffer.from(expectedToken);
  return received.length === expected.length && timingSafeEqual(received, expected);
}

function isPublicApiRequest(method: string, path: string): boolean {
  return path === '/api/v2/monitor/health' || path === '/api/v2/version' ||
    (method === 'GET' && (path === '/api/v2/auth/login' || path === '/api/v2/auth/logout' ||
      path === '/api/v2/auth/cli/metadata')) ||
    (method === 'POST' && path === '/auth/token');
}

function isAuthManagerUser(value: unknown): value is AuthManagerUser {
  if (typeof value !== 'object' || value === null ||
      typeof (value as AuthManagerUser).username !== 'string' ||
      (value as AuthManagerUser).username.trim().length === 0) {
    return false;
  }
  const user = value as AuthManagerUser;
  return (user.displayName === undefined || typeof user.displayName === 'string') &&
    (user.roles === undefined ||
      (Array.isArray(user.roles) && user.roles.every((role) => typeof role === 'string')));
}

function isAuditableApiMutation(request: FastifyRequest): boolean {
  if (!['POST', 'PUT', 'PATCH', 'DELETE'].includes(request.method.toUpperCase())) {
    return false;
  }
  const route = request.routeOptions.url;
  return route !== undefined && route.startsWith('/api/v2/') &&
    !route.startsWith('/api/v2/execution/') &&
    route !== '/api/v2/monitor/health' && route !== '/api/v2/version';
}

function createApiActionEventLog(
  request: FastifyRequest,
  reply: FastifyReply,
  owner: string,
  ownerDisplayName: string | null,
): EventLogInput | null {
  const route = request.routeOptions.url;
  if (route === undefined) {
    return null;
  }
  const pathParams = asAuditRecord(request.params);
  const query = asAuditRecord(request.query);
  const body = asAuditRecord(request.body);
  if ((route.endsWith('/dagRuns/:dag_run_id/clear') || route.endsWith('/clearTaskInstances')) &&
      body.dry_run !== false) {
    return null;
  }
  const taskId = auditString(pathParams.task_id);
  const dagId = auditString(pathParams.dag_id);
  const runId = auditString(pathParams.run_id) ?? auditString(pathParams.dag_run_id);
  const mapIndex = taskId === null
    ? null
    : auditInteger(pathParams.map_index) ?? auditInteger(query.map_index) ?? auditInteger(body.map_index) ?? -1;
  const tryNumber = auditInteger(pathParams.try_number) ?? auditInteger(pathParams.task_try_number) ??
    auditInteger(query.try_number) ?? auditInteger(body.try_number);
  const logicalDateValue = query.logical_date ?? body.logical_date;
  const logicalDate = auditDate(logicalDateValue);
  const sanitizedContext = {
    method: request.method.toUpperCase(),
    route,
    status_code: reply.statusCode,
    path_params: sanitizeAuditValue(pathParams, '', route),
    query: sanitizeAuditValue(query, '', route),
    ...(request.body === undefined ? {} : { body: sanitizeAuditValue(request.body, '', route) }),
  };
  let extra = JSON.stringify(sanitizedContext);
  if (extra.length > 64_000) {
    extra = JSON.stringify({
      method: request.method.toUpperCase(),
      route,
      status_code: reply.statusCode,
      request_context: 'omitted because it exceeded 64000 characters',
    });
  }
  return {
    when: new Date(),
    dagId,
    taskId,
    runId,
    mapIndex,
    tryNumber,
    regionId: requestAuditString(request, 'region_id'),
    regionIndex: requestAuditInteger(request, 'region_index'),
    event: apiEventName(request.method, route),
    logicalDate,
    owner,
    ownerDisplayName,
    extra,
  };
}

function apiEventName(method: string, route: string): string {
  const normalizedRoute = route
    .replace(/^\/api\/v2\//, '')
    .replace(/:[^/]+/g, 'param')
    .replace(/[^a-zA-Z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '')
    .toLowerCase();
  const prefix = `api_${method.toLowerCase()}_`;
  const normalized = prefix + normalizedRoute;
  if (normalized.length <= 60) {
    return normalized;
  }
  const suffix = createHash('sha256').update(route).digest('hex').slice(0, 10);
  return normalized.slice(0, 49) + '_' + suffix;
}

function serializeEventLogRecord(record: EventLogRecord, dagDisplayName: string | null = record.dagId) {
  return {
    event_log_id: record.eventLogId,
    when: record.when.toISOString(),
    task_instance_id: record.taskInstanceId,
    dag_id: record.dagId,
    task_id: record.taskId,
    run_id: record.runId,
    map_index: record.mapIndex,
    try_number: record.tryNumber,
    event: record.event,
    logical_date: record.logicalDate?.toISOString() ?? null,
    owner: record.owner,
    owner_display_name: record.ownerDisplayName ?? record.owner,
    extra: record.extra,
    dag_display_name: dagDisplayName,
    task_display_name: record.taskId,
    team_name: record.teamName,
  };
}

function requestAuditString(request: FastifyRequest, key: string): string | null {
  for (const source of [request.params, request.query, request.body]) {
    const value = asAuditRecord(source)[key];
    if (typeof value === 'string') {
      return value;
    }
  }
  return null;
}

function requestAuditInteger(request: FastifyRequest, key: string): number | null {
  for (const source of [request.params, request.query, request.body]) {
    const value = auditInteger(asAuditRecord(source)[key]);
    if (value !== null) {
      return value;
    }
  }
  return null;
}

function asAuditRecord(value: unknown): Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
}

function auditString(value: unknown): string | null {
  return typeof value === 'string' && value.length > 0 ? value : null;
}

function auditInteger(value: unknown): number | null {
  if (typeof value === 'number' && Number.isSafeInteger(value)) {
    return value;
  }
  if (typeof value === 'string' && /^-?\d+$/.test(value)) {
    const parsed = Number(value);
    return Number.isSafeInteger(parsed) ? parsed : null;
  }
  return null;
}

function auditDate(value: unknown): Date | null {
  if (typeof value !== 'string' || value.length === 0) {
    return null;
  }
  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}

function sanitizeAuditValue(value: unknown, key: string, route: string, depth = 0): unknown {
  if (isSensitiveAuditKey(key)) {
    return '***';
  }
  const normalizedRoute = route.toLowerCase();
  const routeKey = normalizedRoute.replace(/[^a-z]/g, '');
  if ((normalizedRoute.includes('/variables') || normalizedRoute.includes('/xcomentries') ||
      routeKey.includes('statestore')) && ['value', 'val'].includes(key.toLowerCase())) {
    return '***';
  }
  if (key === 'conf' || key === 'dag_run_conf') {
    return '[redacted]';
  }
  if (normalizedRoute.includes('/connections') && key === 'extra') {
    return sanitizeConnectionAuditExtra(value);
  }
  if (depth >= 8) {
    return '[truncated]';
  }
  if (typeof value === 'string') {
    return value.length > 8_192 ? `${value.slice(0, 8_192)}[truncated]` : value;
  }
  if (Array.isArray(value)) {
    return value.length > 100
      ? [...value.slice(0, 100).map((item) => sanitizeAuditValue(item, key, route, depth + 1)), '[truncated]']
      : value.map((item) => sanitizeAuditValue(item, key, route, depth + 1));
  }
  if (typeof value === 'object' && value !== null) {
    const entries = Object.entries(value as Record<string, unknown>);
    return Object.fromEntries([
      ...entries.slice(0, 100).map(([childKey, childValue]) => [
        childKey,
        sanitizeAuditValue(childValue, childKey, route, depth + 1),
      ]),
      ...(entries.length > 100 ? [['truncated', true]] : []),
    ]);
  }
  return value;
}

function sanitizeConnectionAuditExtra(value: unknown): unknown {
  let parsed = value;
  if (typeof value === 'string') {
    try {
      parsed = JSON.parse(value) as unknown;
    } catch {
      return value.length === 0 ? value : '[redacted]';
    }
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return parsed === null ? null : '[redacted]';
  }
  return Object.fromEntries(Object.keys(parsed as Record<string, unknown>).map((field) => [field, '***']));
}

function isSensitiveAuditKey(key: string): boolean {
  return /(?:password|passwd|secret|token|credential|authorization|cookie|api[_-]?key|access[_-]?key|private[_-]?key)/i.test(key);
}

function getRequestBaseUrl(request: FastifyRequest): string {
  const host = request.headers.host;
  if (host === undefined || host.length === 0 || /[\r\n\s/\\]/.test(host)) {
    throw new TypeError('The request Host header is invalid.');
  }
  return new URL(`${request.protocol}://${host}/`).origin + '/';
}

function isSafeAuthNextUrl(target: string, baseUrl: string): boolean {
  const givenUrl = target.trim();
  if (givenUrl.length === 0 || givenUrl.startsWith('//') || /[\u0000-\u001F\u007F]/.test(givenUrl)) {
    return false;
  }
  let decodedUrl: string;
  try {
    decodedUrl = decodeURIComponent(givenUrl).trim();
  } catch {
    return false;
  }
  const normalizedUrl = decodedUrl.replace(/\\/g, '/');
  if (normalizedUrl.length === 0 || normalizedUrl.startsWith('//') || /[\u0000-\u001F\u007F]/.test(normalizedUrl)) {
    return false;
  }
  if (/^[A-Za-z][A-Za-z\d+.-]*:/.test(normalizedUrl) && !/^https?:\/\/[^/]+/i.test(normalizedUrl)) {
    return false;
  }
  try {
    const base = new URL(baseUrl);
    const targetUrl = new URL(normalizedUrl, base);
    return (targetUrl.protocol === 'http:' || targetUrl.protocol === 'https:') &&
      targetUrl.origin === base.origin && targetUrl.username.length === 0 && targetUrl.password.length === 0;
  } catch {
    return false;
  }
}

function validateAuthRedirectUrl(target: string, baseUrl: string): string {
  const value = target.trim();
  if (value.length === 0 || /[\u0000-\u001F\u007F]/.test(value)) {
    throw new TypeError('Authentication redirect URLs must be non-empty URLs without control characters.');
  }
  let parsed: URL;
  try {
    parsed = new URL(value, baseUrl);
  } catch {
    throw new TypeError('Authentication redirect URLs must be valid URLs.');
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new TypeError('Authentication redirect URLs must use HTTP or HTTPS.');
  }
  if (/^[A-Za-z][A-Za-z\d+.-]*:/.test(value) || value.startsWith('//')) {
    return parsed.href;
  }
  return `${parsed.pathname}${parsed.search}${parsed.hash}`;
}

function addAuthRedirectQueryParameter(target: string, key: string, value: string, baseUrl: string): string {
  const isAbsolute = /^[A-Za-z][A-Za-z\d+.-]*:/.test(target);
  const parsed = new URL(target, baseUrl);
  parsed.searchParams.set(key, value);
  return isAbsolute ? parsed.href : `${parsed.pathname}${parsed.search}${parsed.hash}`;
}

function createExecutionLeaseOwner(workerId: string): string {
  if (workerId.trim().length === 0) throw new TypeError('Worker identifier must not be empty.');
  return `${workerId.slice(0, 213)}:${randomUUID()}`;
}

interface TaskWorkloadLeaseClaims {
  readonly workloadId: string;
  readonly workerId: string;
  readonly expiresAt: number;
}

function createTaskWorkloadLeaseToken(
  workloadId: string,
  workerId: string,
  expiresAt: Date,
  signingKey: string,
): string {
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');
  const payload = Buffer.from(JSON.stringify({
    aud: 'airflow-ts-task-workload',
    sub: workloadId,
    worker_id: workerId,
    exp: Math.ceil(expiresAt.getTime() / 1000),
    jti: randomUUID(),
  })).toString('base64url');
  const unsignedToken = `${header}.${payload}`;
  const signature = createHmac('sha256', signingKey).update(unsignedToken).digest('base64url');
  return `${unsignedToken}.${signature}`;
}

function verifyTaskWorkloadLeaseToken(
  authorization: string | undefined,
  expectedWorkloadId: string,
  signingKey: string,
  now: Date,
): TaskWorkloadLeaseClaims | null {
  const token = authorization?.startsWith('Bearer ') === true ? authorization.slice(7) : '';
  const parts = token.split('.');
  if (parts.length !== 3) {
    return null;
  }
  const unsignedToken = `${parts[0]}.${parts[1]}`;
  const expectedSignature = createHmac('sha256', signingKey).update(unsignedToken).digest();
  let receivedSignature: Buffer;
  try {
    receivedSignature = Buffer.from(parts[2] ?? '', 'base64url');
  } catch {
    return null;
  }
  if (receivedSignature.length !== expectedSignature.length || !timingSafeEqual(receivedSignature, expectedSignature)) {
    return null;
  }
  try {
    const header = JSON.parse(Buffer.from(parts[0] ?? '', 'base64url').toString('utf8')) as { alg?: unknown; typ?: unknown };
    const payload = JSON.parse(Buffer.from(parts[1] ?? '', 'base64url').toString('utf8')) as Record<string, unknown>;
    if (
      header.alg !== 'HS256' || header.typ !== 'JWT' ||
      payload.aud !== 'airflow-ts-task-workload' ||
      payload.sub !== expectedWorkloadId ||
      typeof payload.worker_id !== 'string' || payload.worker_id.length === 0 ||
      typeof payload.exp !== 'number' || !Number.isSafeInteger(payload.exp) ||
      payload.exp <= Math.floor(now.getTime() / 1000)
    ) {
      return null;
    }
    return Object.freeze({
      workloadId: expectedWorkloadId,
      workerId: payload.worker_id,
      expiresAt: payload.exp,
    });
  } catch {
    return null;
  }
}

interface ConnectionTestLeaseClaims {
  readonly requestId: string;
  readonly workerId: string;
  readonly expiresAt: number;
}

function createConnectionTestLeaseToken(
  requestId: string,
  workerId: string,
  expiresAt: Date,
  signingKey: string,
): string {
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');
  const payload = Buffer.from(JSON.stringify({
    aud: 'airflow-ts-connection-test',
    sub: requestId,
    worker_id: workerId,
    exp: Math.ceil(expiresAt.getTime() / 1000),
    jti: randomUUID(),
  })).toString('base64url');
  const unsignedToken = `${header}.${payload}`;
  const signature = createHmac('sha256', signingKey).update(unsignedToken).digest('base64url');
  return `${unsignedToken}.${signature}`;
}

function verifyConnectionTestLeaseToken(
  authorization: string | undefined,
  expectedRequestId: string,
  signingKey: string,
  now: Date,
): ConnectionTestLeaseClaims | null {
  const token = authorization?.startsWith('Bearer ') === true ? authorization.slice(7) : '';
  const parts = token.split('.');
  if (parts.length !== 3) {
    return null;
  }
  const unsignedToken = `${parts[0]}.${parts[1]}`;
  const expectedSignature = createHmac('sha256', signingKey).update(unsignedToken).digest();
  let receivedSignature: Buffer;
  try {
    receivedSignature = Buffer.from(parts[2] ?? '', 'base64url');
  } catch {
    return null;
  }
  if (receivedSignature.length !== expectedSignature.length || !timingSafeEqual(receivedSignature, expectedSignature)) {
    return null;
  }
  try {
    const header = JSON.parse(Buffer.from(parts[0] ?? '', 'base64url').toString('utf8')) as { alg?: unknown; typ?: unknown };
    const payload = JSON.parse(Buffer.from(parts[1] ?? '', 'base64url').toString('utf8')) as Record<string, unknown>;
    if (
      header.alg !== 'HS256' || header.typ !== 'JWT' ||
      payload.aud !== 'airflow-ts-connection-test' ||
      payload.sub !== expectedRequestId ||
      typeof payload.worker_id !== 'string' || payload.worker_id.length === 0 ||
      typeof payload.exp !== 'number' || !Number.isSafeInteger(payload.exp) ||
      payload.exp <= Math.floor(now.getTime() / 1000)
    ) {
      return null;
    }
    return Object.freeze({
      requestId: expectedRequestId,
      workerId: payload.worker_id,
      expiresAt: payload.exp,
    });
  } catch {
    return null;
  }
}

function serializeComponentHealth(
  component: 'scheduler' | 'triggerer',
  heartbeats: readonly ComponentHeartbeatRecord[],
  observedAt: Date,
  thresholdMs: number,
): Readonly<Record<string, unknown>> {
  const liveHeartbeats = heartbeats.filter(
    (heartbeat) => observedAt.getTime() - heartbeat.heartbeatAt.getTime() <= thresholdMs,
  );
  const latestHeartbeat = heartbeats[0]?.heartbeatAt.toISOString() ?? null;
  const status = liveHeartbeats.length > 0 ? 'healthy' : 'unhealthy';
  const detailedStatus = liveHeartbeats.length > 0 ? 'healthy' : 'down';
  if (component === 'scheduler') {
    return Object.freeze({
      status,
      latest_scheduler_heartbeat: latestHeartbeat,
      detailed_status: detailedStatus,
      instances: liveHeartbeats.length === 0
        ? null
        : Object.freeze(liveHeartbeats.map((heartbeat) => Object.freeze({
            hostname: heartbeat.hostname,
            latest_scheduler_heartbeat: heartbeat.heartbeatAt.toISOString(),
          }))),
    });
  }
  return Object.freeze({
    status,
    latest_triggerer_heartbeat: latestHeartbeat,
    detailed_status: detailedStatus,
    instances: liveHeartbeats.length === 0
      ? null
      : Object.freeze(liveHeartbeats.map((heartbeat) => Object.freeze({
          hostname: heartbeat.hostname,
          latest_triggerer_heartbeat: heartbeat.heartbeatAt.toISOString(),
          team_names: Object.freeze([]),
        }))),
  });
}

function firstQueryValue(value: string | readonly string[] | undefined, fallback: string): string {
  return typeof value === 'string' ? value : value?.[0] ?? fallback;
}

function isLoopbackHost(host: string): boolean {
  const normalized = host.toLowerCase().replace(/^\[|\]$/g, '');
  if (normalized === 'localhost' || normalized === '::1') {
    return true;
  }
  if (isIP(normalized) !== 4) {
    return false;
  }
  return Number(normalized.split('.', 1)[0]) === 127;
}

function isConnectionTestingEnabled(): boolean {
  return process.env.AIRFLOW__CORE__TEST_CONNECTION?.trim().toLowerCase() === 'enabled';
}

function notFound(reply: FastifyReply, detail: string): unknown {
  return reply.code(404).send({ detail });
}

class TaskInstanceApiError extends Error {
  constructor(readonly statusCode: number, message: string) {
    super(message);
  }
}
