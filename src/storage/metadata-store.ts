import Database from 'better-sqlite3';
import { createHash, randomUUID } from 'node:crypto';
import { Worker } from 'node:worker_threads';
import { isAbsolute, relative, resolve, sep } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { decode as decodeMessagePack, encode as encodeMessagePack } from '@msgpack/msgpack';
import { Kysely, PostgresDialect, SqliteAdapter, sql } from 'kysely';
import { RetryingSqliteDialect } from './sqlite-dialect.js';
import type { Expression, Insertable, RawBuilder, Selectable, Transaction, UpdateObject } from 'kysely';
import { Migrator } from 'kysely/migration';
import { normalizeAssetExtra } from '../assets.js';
import { createTaskInstanceId } from '../task-instance-id.js';
import { Asset } from '../assets.js';
import { isValidPartitionKey, validatePartitionKey } from '../partition-key.js';
import { getPartitionedAssetFingerprint } from '../partition-mappers/fingerprint.js';
import { assertDagRunTypeAllowed, getDagRunDefinitionVersionId, isDagRunTypeAllowed, resolveDagRunTriggeredBy } from '../dag-run-types.js';
import { hasDisallowedDoubleDots, validateDagRunId } from '../dag-run-id.js';
import { createTaskInstanceClearTarget } from '../task-clear-selection.js';
import { TriggerDagPausedError } from '../trigger-dag-run-types.js';
import type { TriggerDagRunParent } from '../trigger-dag-run-types.js';
import type {
  AssetDefinition,
  AssetEvent,
  AssetEventInput,
  AssetWatcherDefinition,
  AssetScheduleReference,
  AssetScheduleDefinition,
} from '../assets.js';
import type { TaskExecutionMetadata } from '../context.js';
import type {
  ConnectionResult,
  DagRun,
  DagRunEvent,
  DagRunState,
  DagRunType,
  TaskFailure,
  TaskInstance,
  TaskState,
} from '../types.js';
import {
  BackfillAlreadyActiveError,
  BackfillAlreadyCompletedError,
  BackfillNoRunsError,
  BackfillRunIdConflictError,
  validateBackfillDependencies,
} from '../backfill.js';
import type { BackfillOptions, BackfillRecord, BackfillReprocessBehavior } from '../backfill.js';
import type { DAG, DAGDefinition, TaskDefinition } from '../dag.js';
import { DAG_SOURCE_WARNING_TYPES, getDagDefinitionWarnings, isDagWarningType } from '../dag-warnings.js';
import type { DagWarningInput, DagWarningType } from '../dag-warnings.js';
import { readDagBundleArchiveFiles } from '../dag-directory.js';
import type { DagImportError } from '../dag-directory.js';
import type { DagBundleSnapshot } from '../dag-directory.js';
import { deserializeTimetable, inferTimetableDefinition } from '../timetable/serialization.js';
import { CronPartitionTimetable, shiftCronOccurrenceWithinSchedule } from '../timetable/cron.js';
import { generateTimetableRunId } from '../timetable/run-id.js';
import type { DagRunInfo, Timetable } from '../timetable/types.js';
import { automatedRunInfo, nextScheduledRunInfo, usesTimeScheduleCursor } from '../schedule-preview.js';
import type { TaskClientGetXComRequest, TaskClientSetXComRequest } from '../task-client.js';
import { normalizeExternalTaskStateQuery } from '../external-task-states.js';
import type { ExternalTaskStateQuery, ExternalTaskStateSnapshot, ExternalTaskStateRun } from '../external-task-states.js';
import {
  cloneJsonRecord,
  findHITLReservedSerializationKey,
  normalizeHITLRequest,
  validateHITLParamsInput,
} from '../hitl.js';
import type { HITLRequest, HITLResponse, HITLResumeEvent, HITLUser } from '../hitl.js';
import type { EventTriggerSpecification, JsonValue, TriggerSpecification } from '../triggers.js';
import {
  cloneJsonValue,
  normalizeEventTriggerSpecification,
  normalizeTriggerSpecification,
} from '../triggers.js';
import type { MetadataDatabase, XComRecord } from './schema.js';
import { metadataMigrationProvider } from './migrations.js';
import { decryptFernetValue, encryptFernetValue, requireFernetKey } from './fernet.js';
import {
  getDagsArePausedAtCreation,
  getAirflowConfigBoolean,
  getAirflowConfigEnvironmentValue,
  getDefaultPoolTaskSlotCount,
  getDefaultMaxConsecutiveFailedDagRuns,
  resolveMetadataDatabaseUrl,
} from '../config.js';
import { ExecutorConfiguration } from '../executor/executor-configuration.js';
import { normalizeTriggerQueues } from '../trigger-queues.js';
import { Pool } from 'pg';
import Cursor from 'pg-cursor';
import { decodeStoredTaskId, encodeStoredTaskId } from './task-identity.js';
import { TaskSlotClaimExpiredError } from '../task-concurrency.js';
import type { TaskConcurrencyIdentity } from '../task-concurrency.js';
import { assetDagReferenceKey, collectAssetDagReferences } from './asset-dag-references.js';
import type { AssetDagReferenceKind } from './asset-dag-references.js';
import { assetEventSourceIdentity } from './asset-event-identity.js';
import {
  decodeExecutionPayloadChunkStream,
  EXECUTION_PAYLOAD_CHUNK_SIZE,
  executionPayloadSha256,
  isValidExecutionPayloadChunk,
} from '../executor/execution-api.js';
import { DagRunDefinitionChangedError, DagRunLeaseLostError, DagRunPausedError } from '../dag-run-lease.js';
import { isTerminalTaskState } from '../trigger-rules.js';
import { isRenderedFields, sanitizeRenderedFields } from '../rendered-fields.js';
import { defaultTeamPoolName, isDefaultTaskPool, validateTeamName } from '../team-ownership.js';
import {
  DagSourceConflictError,
  HITLDetailConflictError,
  TaskWorkloadConflictError,
  TeamOwnershipConflictError,
  TeamResourceAccessError,
  TeamXComAccessError,
} from '../error-definitions.js';


export interface MetadataPageOptions {
  readonly limit?: number;
  readonly offset?: number;
}

export interface BackfillPageOptions extends MetadataPageOptions {
  readonly orderBy?: readonly string[] | undefined;
}

export interface DagRunSchedulingScope {
  readonly dagIds: readonly string[];
  readonly bundleName?: string;
}

export interface EventLogInput {
  readonly when: Date;
  readonly taskInstanceId?: string | null;
  readonly dagId?: string | null;
  readonly taskId?: string | null;
  readonly runId?: string | null;
  readonly mapIndex?: number | null;
  readonly tryNumber?: number | null;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly event: string;
  readonly logicalDate?: Date | null;
  readonly owner?: string | null;
  readonly ownerDisplayName?: string | null;
  readonly extra?: string | null;
  readonly teamName?: string | null;
}

export interface EventLogRecord extends EventLogInput {
  readonly eventLogId: number;
  readonly taskInstanceId: string | null;
  readonly dagId: string | null;
  readonly taskId: string | null;
  readonly runId: string | null;
  readonly mapIndex: number | null;
  readonly tryNumber: number | null;
  readonly regionId: string | null;
  readonly regionIndex: number | null;
  readonly logicalDate: Date | null;
  readonly owner: string | null;
  readonly ownerDisplayName: string | null;
  readonly extra: string | null;
  readonly teamName: string | null;
}

export interface EventLogListOptions extends MetadataPageOptions {
  readonly boundedTotalEntries?: boolean;
  readonly cursor?: string;
  readonly dagId?: string | null;
  readonly taskId?: string | null;
  readonly taskInstanceId?: string | null;
  readonly runId?: string | null;
  readonly mapIndex?: number | null;
  readonly tryNumber?: number | null;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly owner?: string | null;
  readonly event?: string | null;
  readonly includedEvents?: readonly string[];
  readonly excludedEvents?: readonly string[];
  readonly before?: Date;
  readonly after?: Date;
  readonly teams?: readonly string[];
  readonly dagIdPattern?: string;
  readonly taskIdPattern?: string;
  readonly runIdPattern?: string;
  readonly ownerPattern?: string;
  readonly ownerDisplayNamePattern?: string;
  readonly eventPattern?: string;
  readonly dagIdPrefixPattern?: string;
  readonly taskIdPrefixPattern?: string;
  readonly runIdPrefixPattern?: string;
  readonly ownerPrefixPattern?: string;
  readonly ownerDisplayNamePrefixPattern?: string;
  readonly eventPrefixPattern?: string;
  readonly orderBy?: readonly string[];
}

export interface EventLogListPage extends MetadataPage<EventLogRecord> {
  readonly totalEntriesLimit: number | null;
  readonly nextCursor: string | null;
  readonly previousCursor: string | null;
}

export interface HITLDetailRecord {
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly regionId: string | null;
  readonly regionIndex: number | null;
  readonly tryNumber: number;
  readonly requestIndex: number;
  readonly subject: string;
  readonly options: readonly string[];
  readonly body: string | null;
  readonly defaults: readonly string[] | null;
  readonly multiple: boolean;
  readonly params: Readonly<Record<string, JsonValue>>;
  readonly assignedUsers: readonly HITLUser[];
  readonly createdAt: Date;
  readonly respondedAt: Date | null;
  readonly respondedByUser: HITLUser | null;
  readonly chosenOptions: readonly string[] | null;
  readonly paramsInput: Readonly<Record<string, JsonValue>>;
  readonly timedOut: boolean;
  readonly responseReceived: boolean;
}

export interface HITLDetailListOptions extends MetadataPageOptions {
  readonly responseReceived?: boolean;
  readonly taskId?: string;
  readonly mapIndex?: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly dagIdPattern?: string | undefined;
  readonly dagIdPrefixPattern?: string | undefined;
  readonly taskIdPattern?: string | undefined;
  readonly taskIdPrefixPattern?: string | undefined;
  readonly subjectSearch?: string | undefined;
  readonly bodySearch?: string | undefined;
  readonly states?: readonly TaskState[] | undefined;
  readonly teams?: readonly string[] | undefined;
  readonly respondedByUserIds?: readonly string[] | undefined;
  readonly respondedByUserNames?: readonly string[] | undefined;
  readonly createdAtGte?: Date | undefined;
  readonly createdAtGt?: Date | undefined;
  readonly createdAtLte?: Date | undefined;
  readonly createdAtLt?: Date | undefined;
  readonly orderBy?: readonly string[] | undefined;
}

export interface HITLResponseInput {
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly chosenOptions: readonly string[];
  readonly paramsInput: Readonly<Record<string, JsonValue>>;
  readonly requestCreatedAt?: Date | null;
  readonly respondedByUser: HITLUser;
  readonly respondedAt?: Date;
}

export interface HITLRequestInput {
  readonly requestIndex: number;
  readonly request: HITLRequest;
}

export { HITLDetailConflictError } from '../error-definitions.js';

export interface DagRunBatchListOptions {
  readonly pageLimit?: number;
  readonly pageOffset?: number;
  readonly cursor?: string | undefined;
  readonly dagIds?: readonly string[] | undefined;
  readonly teams?: readonly string[] | undefined;
  readonly visibleTeams?: readonly string[] | undefined;
  readonly tags?: readonly string[] | undefined;
  readonly tagsMatchMode?: 'any' | 'all' | undefined;
  readonly triggeringUserNamePattern?: string | undefined;
  readonly triggeringUserNamePrefixPattern?: string | undefined;
  readonly states?: readonly (DagRunState | null)[] | undefined;
  readonly orderBy?: string | readonly string[] | null | undefined;
  readonly orderByType?: 'batch' | 'get';
  readonly runTypes?: readonly (DagRunType | null)[] | undefined;
  readonly bundleVersion?: string | null | undefined;
  readonly dagVersions?: readonly number[] | undefined;
  readonly dagIdPattern?: string | undefined;
  readonly dagIdPrefixPattern?: string | undefined;
  readonly runIdPattern?: string | undefined;
  readonly runIdPrefixPattern?: string | undefined;
  readonly partitionKeyPattern?: string | undefined;
  readonly partitionKey?: string | undefined;
  readonly partitionKeyPrefixPattern?: string | undefined;
  readonly consumingAssetPattern?: string | undefined;
  readonly partitionDateGte?: Date | undefined;
  readonly partitionDateLt?: Date | undefined;
  readonly updatedAtGte?: Date | undefined;
  readonly updatedAtGt?: Date | undefined;
  readonly updatedAtLte?: Date | undefined;
  readonly updatedAtLt?: Date | undefined;
  readonly runAfterGte?: Date | undefined;
  readonly runAfterGt?: Date | undefined;
  readonly runAfterLte?: Date | undefined;
  readonly runAfterLt?: Date | undefined;
  readonly logicalDateGte?: Date | undefined;
  readonly logicalDateGt?: Date | undefined;
  readonly logicalDateLte?: Date | undefined;
  readonly logicalDateLt?: Date | undefined;
  readonly startDateGte?: Date | undefined;
  readonly startDateGt?: Date | undefined;
  readonly startDateLte?: Date | undefined;
  readonly startDateLt?: Date | undefined;
  readonly endDateGte?: Date | undefined;
  readonly endDateGt?: Date | undefined;
  readonly endDateLte?: Date | undefined;
  readonly endDateLt?: Date | undefined;
  readonly durationGte?: number | undefined;
  readonly durationGt?: number | undefined;
  readonly durationLte?: number | undefined;
  readonly durationLt?: number | undefined;
  readonly confContains?: string | null | undefined;
}

export interface TaskInstanceBatchListOptions {
  readonly dagIds?: readonly string[] | undefined;
  readonly visibleTeams?: readonly string[] | undefined;
  readonly dagRunIds?: readonly string[] | undefined;
  readonly taskIds?: readonly string[] | undefined;
  readonly states?: readonly (TaskState | 'awaiting_input' | null)[] | undefined;
  readonly runAfterGte?: Date | undefined;
  readonly runAfterGt?: Date | undefined;
  readonly runAfterLte?: Date | undefined;
  readonly runAfterLt?: Date | undefined;
  readonly logicalDateGte?: Date | undefined;
  readonly logicalDateGt?: Date | undefined;
  readonly logicalDateLte?: Date | undefined;
  readonly logicalDateLt?: Date | undefined;
  readonly startDateGte?: Date | undefined;
  readonly startDateGt?: Date | undefined;
  readonly startDateLte?: Date | undefined;
  readonly startDateLt?: Date | undefined;
  readonly endDateGte?: Date | undefined;
  readonly endDateGt?: Date | undefined;
  readonly endDateLte?: Date | undefined;
  readonly endDateLt?: Date | undefined;
  readonly durationGte?: number | undefined;
  readonly durationGt?: number | undefined;
  readonly durationLte?: number | undefined;
  readonly durationLt?: number | undefined;
  readonly pools?: readonly string[] | undefined;
  readonly queues?: readonly string[] | undefined;
  readonly executors?: readonly string[] | undefined;
}

export interface DagRunIdentity {
  readonly dagId: string;
  readonly runId: string;
}

export interface DagTagListOptions extends MetadataPageOptions {
  readonly visibleTeams?: readonly string[] | undefined;
  readonly tagNamePattern?: string;
  readonly tagNamePrefixPattern?: string;
  readonly descending?: boolean;
}

export interface VariableListOptions extends MetadataPageOptions {
  readonly visibleTeamNames?: readonly string[];
  readonly variableKeyPattern?: string;
  readonly variableKeyPrefixPattern?: string;
  readonly descending?: boolean;
}

export interface ConnectionListOptions extends MetadataPageOptions {
  readonly visibleTeamNames?: readonly string[];
  readonly connectionIdPattern?: string;
  readonly connectionIdPrefixPattern?: string;
  readonly orderBy?: readonly string[];
}

export interface ConnectionInput {
  readonly connectionId: string;
  readonly connType: string;
  readonly description?: string | null;
  readonly host?: string | null;
  readonly login?: string | null;
  readonly schema?: string | null;
  readonly password?: string | null;
  readonly port?: number | null;
  readonly extra?: Readonly<Record<string, unknown>> | null;
  readonly teamName?: string | null;
}

export interface ConnectionRecord {
  readonly id: number;
  readonly connectionId: string;
  readonly connType: string;
  readonly description: string | null;
  readonly host: string | null;
  readonly login: string | null;
  readonly schema: string | null;
  readonly password: string | null;
  readonly port: number | null;
  readonly extra: Readonly<Record<string, unknown>> | null;
  readonly teamName: string | null;
  readonly isEncrypted: boolean;
  readonly isExtraEncrypted: boolean;
}

export type ConnectionTestRequestState = 'queued' | 'running' | 'success' | 'failed';

export interface ConnectionTestRequestRecord {
  readonly connectionId: string;
  readonly state: ConnectionTestRequestState;
  readonly resultMessage: string | null;
  readonly createdAt: Date;
}

export interface ClaimedConnectionTestRequest {
  readonly requestId: string;
  readonly connection: ConnectionInput;
  readonly commitOnSuccess: boolean;
}

export interface MetadataPage<T> {
  readonly items: readonly T[];
  readonly totalEntries: number;
}

export interface DagRunBatchListPage extends MetadataPage<DagRunRecord> {
  readonly totalEntriesLimit: number | null;
  readonly nextCursor: string | null;
  readonly previousCursor: string | null;
}

export interface XComEntryRecord {
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly loopTaskIds?: readonly string[];
  readonly key: string;
  readonly createdAt: Date;
}

export interface DagRunResultXComValue {
  readonly taskId: string;
  readonly mapIndex: number;
  readonly value: unknown;
}

export interface XComEntryListOptions extends MetadataPageOptions {
  readonly mapIndex?: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly key?: string;
  readonly keyPattern?: string;
  readonly keyPrefixPattern?: string;
}

export interface DagDefinitionRecord {
  readonly definition: DAGDefinition;
  readonly teamName: string | null;
  readonly nextRunInfo: DagRunInfo | null;
  readonly updatedAt: Date;
  readonly schedulingState: DagSchedulingState;
  readonly sourceRoot: string | null;
  readonly sourceFile: string | null;
  readonly relativeFileloc: string | null;
  readonly isStale: boolean;
  readonly hasImportErrors: boolean;
  readonly bundleName: string | null;
  readonly bundleVersion: string | null;
  readonly versionNumber: number;
}

export interface TimeScheduleCursor {
  readonly evaluatedAt: Date;
  readonly versionNumber: number;
}

export interface DagDefinitionListOptions extends MetadataPageOptions {
  readonly visibleTeams?: readonly string[] | undefined;
  readonly isFavorite?: boolean;
  readonly isScheduled?: boolean;
  readonly tags?: readonly string[];
  readonly tagsMatchMode?: 'any' | 'all';
  readonly owners?: readonly string[];
  readonly dagIdPattern?: string;
  readonly dagIdPrefixPattern?: string;
  readonly dagDisplayNamePattern?: string;
  readonly dagDisplayNamePrefixPattern?: string;
  readonly excludeStale?: boolean;
  readonly paused?: boolean;
  readonly schedulingState?: DagSchedulingState;
  readonly hasImportErrors?: boolean;
  readonly lastDagRunState?: DagRunState;
  readonly bundleName?: string | null;
  readonly bundleVersion?: string | null;
  readonly hasAssetSchedule?: boolean;
  readonly assetDependency?: string | null;
  readonly dagRunStartDateGte?: Date;
  readonly dagRunStartDateGt?: Date;
  readonly dagRunStartDateLte?: Date;
  readonly dagRunStartDateLt?: Date;
  readonly dagRunEndDateGte?: Date;
  readonly dagRunEndDateGt?: Date;
  readonly dagRunEndDateLte?: Date;
  readonly dagRunEndDateLt?: Date;
  readonly dagRunStates?: readonly (DagRunState | null)[];
  readonly orderBy?: readonly string[];
  readonly timetableTypes?: readonly string[];
}

export type DeleteDagDefinitionResult = 'deleted' | 'not_found' | 'conflict';

export type DagSchedulingState = 'active' | 'draining' | 'paused';

export interface DagSchedulingStateFilterOptions extends MetadataPageOptions {
  readonly visibleTeams?: readonly string[] | undefined;
  readonly dagIdPattern?: string;
  readonly dagIdPrefixPattern?: string;
  readonly excludeStale?: boolean;
  readonly paused?: boolean;
  readonly tags?: readonly string[];
  readonly tagsMatchMode?: 'any' | 'all';
  readonly owners?: readonly string[];
}

export interface DagSourceLocation {
  readonly root: string;
  readonly file: string;
  readonly sourceLanguage?: string | null;
  readonly bundleName?: string | null;
  readonly bundleVersion?: string | null;
}

export { DagSourceConflictError } from '../error-definitions.js';

export { TaskWorkloadConflictError } from '../error-definitions.js';

export interface DagBundleVersionRecord extends DagBundleSnapshot {
  readonly createdAt: Date;
  readonly lastRefreshed: Date;
}

export interface DagVersionRecord {
  readonly id: string;
  readonly dagId: string;
  readonly versionNumber: number;
  readonly bundleName: string | null;
  readonly bundleVersion: string | null;
  readonly relativeFileloc: string | null;
  readonly sourceLanguage: string | null;
  readonly versionData: DAGDefinition;
  readonly createdAt: Date;
}

export interface DagVersionListOptions extends MetadataPageOptions {
  readonly visibleTeams?: readonly string[] | undefined;
  readonly orderBy?: readonly string[];
  readonly versionNumber?: number;
  readonly bundleName?: string;
  readonly bundleVersion?: string;
  readonly bundleNamePattern?: string;
  readonly bundleNamePrefixPattern?: string;
}

export interface DagImportErrorListOptions extends MetadataPageOptions {
  readonly visibleTeams?: readonly string[] | undefined;
  readonly orderBy?: readonly string[];
  readonly filename?: string;
  readonly filenamePattern?: string;
  readonly filenamePrefixPattern?: string;
  readonly bundleName?: string;
}

export interface DagWarningRecord {
  readonly dagId: string;
  readonly warningType: DagWarningType;
  readonly message: string;
  readonly timestamp: Date;
  readonly dagDisplayName: string;
}

export interface DagWarningListOptions extends MetadataPageOptions {
  readonly visibleTeams?: readonly string[] | undefined;
  readonly orderBy?: readonly string[];
  readonly dagId?: string;
  readonly warningType?: string;
}

export interface DagImportErrorRecord {
  readonly id: number;
  readonly createdAt: Date;
  readonly filename: string;
  readonly sourceReference: null;
  readonly bundleName: string;
  readonly stackTrace: string;
}

export interface DagFileReparseRequestRecord {
  readonly bundleName: string;
  readonly relativeFileloc: string;
  readonly requestedAt: Date;
}

export interface DagBundleRecord {
  readonly name: string;
  readonly active: boolean;
  readonly version: string | null;
  readonly lastRefreshed: Date;
  readonly bundleUrl: string | null;
  readonly teamName: string | null;
  readonly importErrorCount: number;
  readonly dagCount: number;
}

export interface DagBundleFileRecord {
  readonly relativeFileloc: string;
  readonly dagCount: number;
  readonly lastParsedTime: Date | null;
  readonly importErrorCount: number;
}

export type TaskWorkloadState = 'queued' | 'running' | 'cancelling' | 'succeeded' | 'failed' | 'cancelled';
export type TaskWorkloadCompletionState = Extract<TaskWorkloadState, 'succeeded' | 'failed' | 'cancelled'>;

export interface TaskInstanceClearTarget {
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly loopGroupId?: string | null;
  readonly loopGateTaskId?: string | null;
  readonly loopTaskIds?: readonly string[];
  readonly maxTries: number;
  readonly runOnLatestVersion?: boolean;
  readonly expectedTryNumber?: number;
  readonly expectedState?: TaskInstance['state'];
}

export interface TaskInstanceClearResult {
  readonly state: 'cleared' | 'pending' | 'conflict' | 'not_found';
  readonly taskInstances: readonly TaskInstance[];
}

export type DagRunClearLatestResult = 'cleared' | 'unchanged' | 'conflict' | 'not_found';

export type DagRunStateMutationResult = 'updated' | 'not_found' | 'conflict';

export interface DagRunStateMutationOptions {
  readonly timedOut?: boolean;
  readonly expectedDagVersionId?: string | null;
}

export type TaskInstanceManualState = Extract<TaskState, 'success' | 'failed' | 'skipped'>;

export interface TaskInstancePatchResult {
  readonly state: 'updated' | 'not_found' | 'conflict';
  readonly taskInstances: readonly TaskInstance[];
}

export type TaskInstanceDeleteResult = 'deleted' | 'not_found' | 'conflict';

export interface TaskWorkloadInput {
  readonly executionLease?: string;
  readonly workloadId: string;
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly executor?: string;
  readonly queue?: string;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly tryNumber: number;
  readonly bundleName: string;
  readonly bundleVersion: string;
  readonly payload: string;
  readonly payloadUploadId?: string;
  readonly payloadChunkCount?: number;
  readonly payloadSha256?: string;
}

export interface TaskWorkloadRecord extends Omit<
  TaskWorkloadInput,
  'payloadUploadId' | 'payloadChunkCount' | 'payloadSha256'
> {
  readonly queue: string;
  readonly state: TaskWorkloadState;
  readonly workerId: string | null;
  readonly leaseExpiresAt: Date | null;
  readonly resultPayload: string | null;
  readonly payloadUploadId: string | null;
  readonly payloadChunkCount: number | null;
  readonly payloadSha256: string | null;
  readonly resultUploadId: string | null;
  readonly resultChunkCount: number | null;
  readonly resultPayloadSha256: string | null;
  readonly createdAt: Date;
  readonly updatedAt: Date;
  readonly finishedAt: Date | null;
}

export interface TaskWorkloadExecutionScope {
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly tryNumber: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
}

export type TaskWorkloadXComWriteResult = 'written' | 'lease_inactive' | 'task_instance_not_found';
export type TaskWorkloadPayloadChunkWriteResult = 'written' | 'lease_inactive' | 'conflict';

export interface TaskWorkloadResultChunk {
  readonly chunkIndex: number;
  readonly chunkCount: number;
  readonly payloadSha256: string;
  readonly payloadChunk: string;
}

export interface TaskWorkloadPayloadUploadReference {
  readonly uploadId: string;
  readonly chunkCount: number;
  readonly payloadSha256: string;
}

export interface TaskStateStoreEntry {
  readonly key: string;
  readonly value: JsonValue;
  readonly updatedAt: Date;
  readonly expiresAt: Date | null;
}

export interface ExpiredTaskStateStoreEntry {
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly key: string;
}

export interface VariableRecord {
  readonly key: string;
  readonly value: string;
  readonly isEncrypted: boolean;
  readonly description: string | null;
  readonly updatedAt: Date;
  readonly teamName: string | null;
}

export interface FernetRotationResult {
  readonly variables: number;
  readonly connections: number;
  readonly triggerArguments: number;
  readonly connectionTests: number;
}

export interface PoolConfiguration {
  readonly poolName: string;
  readonly slots: number;
  readonly description: string | null;
  readonly includeDeferred: boolean;
  readonly teamName?: string | null;
}

export { TeamOwnershipConflictError } from '../error-definitions.js';

export interface TeamResourceExpectation {
  readonly teamName: string | null | undefined;
}

export { TeamResourceAccessError } from '../error-definitions.js';

export { TeamXComAccessError } from '../error-definitions.js';

export interface PoolRecord extends PoolConfiguration {
  readonly occupiedSlots: number;
  readonly runningSlots: number;
  readonly queuedSlots: number;
  readonly scheduledSlots: number;
  readonly deferredSlots: number;
  readonly openSlots: number;
}

export interface PoolListOptions extends MetadataPageOptions {
  readonly visibleTeamNames?: readonly string[];
  readonly namePattern?: string;
  readonly namePrefixPattern?: string;
  readonly orderBy?: readonly string[];
}

export interface AssetRecord {
  readonly assetId: number;
  readonly uri: string;
  readonly name: string | null;
  readonly extra: Readonly<Record<string, unknown>>;
  readonly createdAt: Date;
  readonly updatedAt: Date;
}

export interface AssetResponseMetadata {
  readonly watchers: readonly {
    readonly name: string;
    readonly triggerId: number;
    readonly createdAt: Date;
  }[];
  readonly lastEvent: { readonly id: number; readonly timestamp: Date } | null;
}

export interface AssetListOptions extends MetadataPageOptions {
  readonly namePattern?: string;
  readonly namePrefixPattern?: string;
  readonly uri?: readonly string[];
  readonly uriPattern?: string;
  readonly uriPrefixPattern?: string;
  readonly dagIds?: readonly string[];
  readonly onlyActive?: boolean;
  readonly orderBy?: readonly string[];
}

export interface AssetDagReferenceRecord {
  readonly assetUri: string;
  readonly dagId: string;
  readonly kind: AssetDagReferenceKind;
  readonly taskId: string;
  readonly teamName: string | null;
  readonly createdAt: Date;
  readonly updatedAt: Date;
}

export interface AssetAliasRecord {
  readonly assetAliasId: number;
  readonly name: string;
  readonly createdAt: Date;
  readonly updatedAt: Date;
}

export interface AssetAliasListOptions extends MetadataPageOptions {
  readonly namePattern?: string;
  readonly namePrefixPattern?: string;
  readonly orderBy?: readonly string[];
}

export interface AssetEventRecord extends AssetEvent {
  readonly id: number;
  readonly assetId: number;
}

export interface AssetEventListOptions extends MetadataPageOptions {
  readonly extra?: Readonly<Record<string, string>>;
  readonly sourceDagId?: string | undefined;
  readonly sourceTaskId?: string | undefined;
  readonly sourceRunId?: string | undefined;
  readonly sourceMapIndex?: number | undefined;
  readonly sourceTaskInstanceId?: string | undefined;
  readonly partitionKey?: string | undefined;
  readonly namePattern?: string | undefined;
  readonly namePrefixPattern?: string | undefined;
  readonly partitionKeyRegexpPattern?: string | undefined;
  readonly regexpQueryTimeoutMs?: number | undefined;
  readonly timestampGte?: Date | undefined;
  readonly timestampGt?: Date | undefined;
  readonly timestampLte?: Date | undefined;
  readonly timestampLt?: Date | undefined;
  readonly orderBy?: readonly string[] | undefined;
}

export interface AssetQueuedEventRecord {
  readonly dagId: string;
  readonly assetId: number;
  readonly createdAt: Date;
  readonly dagDisplayName: string;
}

export interface AssetStateStoreLastUpdatedBy {
  readonly kind: 'task' | 'watcher' | 'api';
  readonly dagId: string | null;
  readonly runId: string | null;
  readonly taskId: string | null;
  readonly mapIndex: number | null;
  readonly taskInstanceId: string | null;
  readonly regionId: string | null;
  readonly regionIndex: number | null;
  readonly tryNumber: number | null;
}

export interface AssetStateStoreEntry {
  readonly key: string;
  readonly value: JsonValue;
  readonly updatedAt: Date;
  readonly lastUpdatedBy: AssetStateStoreLastUpdatedBy | null;
}

export interface AssetStateStoreWriterInput {
  readonly kind: 'task' | 'watcher' | 'api';
  readonly dagId?: string | null;
  readonly runId?: string | null;
  readonly taskId?: string | null;
  readonly mapIndex?: number | null;
  readonly taskInstanceId?: string | null;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly tryNumber?: number | null;
}

export interface AssetStateStoreTaskScope {
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
}

export interface AssetQueuedEventListOptions extends MetadataPageOptions {
  readonly assetId?: number;
  readonly dagId?: string;
  readonly before?: Date;
}

export interface AssetEventDagRunReference {
  readonly dagId: string;
  readonly runId: string;
  readonly logicalDate: Date | null;
  readonly partitionKey: string | null;
  readonly partitionDate: Date | null;
  readonly startDate: Date | null;
  readonly endDate: Date | null;
  readonly state: DagRunState;
  readonly dataIntervalStart: Date | null;
  readonly dataIntervalEnd: Date | null;
}

export interface PartitionedAssetKeyLogInput {
  readonly eventId: string;
  readonly referenceKey: string;
  readonly sourcePartitionKey: string;
  readonly targetPartitionKey: string;
}

export interface PartitionedAssetRunMappingInput {
  readonly partitionKey: string;
  readonly clauseKey: string;
  readonly partitionDate: Date | null;
  readonly runAfter: Date;
  readonly batchAssetEvents: boolean;
  readonly keyLogs: readonly PartitionedAssetKeyLogInput[];
}

export interface PartitionedAssetKeyLogRecord extends PartitionedAssetKeyLogInput {
  readonly partitionDagRunId: number;
  readonly createdAt: Date;
}

export interface PartitionedAssetPendingRunRecord {
  readonly id: number;
  readonly dagId: string;
  readonly partitionKey: string;
  readonly partitionDate: Date | null;
  readonly runAfter: Date;
  readonly createdAt: Date;
  readonly keyLogs: readonly PartitionedAssetKeyLogRecord[];
}

export interface DagRunRecord {
  readonly id: number;
  readonly dagRun: DagRun;
  readonly conf: Readonly<Record<string, unknown>>;
  readonly note: string | null;
  readonly backfillId: number | null;
  readonly dagVersions?: readonly DagVersionRecord[];
}

export interface DagRunExecutionLeaseGuard {
  readonly dagId: string;
  readonly runId: string;
  readonly token: string;
}

export interface DagRunDeadlinePlanInput {
  readonly name: string;
  readonly reference: import('../deadlines.js').DeadlineReferenceDefinition;
  readonly intervalMs: number;
  readonly callbackKind: 'sync' | 'async';
  readonly queue: string | null;
  readonly deadlineAt: Date | null;
  readonly state: 'waiting' | 'pending' | 'skipped';
}

export interface DagRunDeadlineRecord {
  readonly dagId: string;
  readonly runId: string;
  readonly name: string;
  readonly reference: import('../deadlines.js').DeadlineReferenceDefinition;
  readonly intervalMs: number;
  readonly callbackKind: 'sync' | 'async';
  readonly queue: string | null;
  readonly deadlineAt: Date | null;
  readonly nextAttemptAt: Date | null;
  readonly state: 'waiting' | 'pending' | 'running' | 'delivered' | 'skipped';
  readonly attempts: number;
  readonly leaseOwner: string | null;
  readonly leaseExpiresAt: Date | null;
  readonly lastError: import('../types.js').TaskFailure | null;
  readonly completedAt: Date | null;
}

export interface DagRunDeadlinePage {
  readonly items: readonly DagRunDeadlineRecord[];
  readonly nextCursor: number | null;
}

export interface UnplannedDagRunPage {
  readonly items: readonly DagRunRecord[];
  readonly nextCursor: number | null;
}

export interface DagRunDeadlinePlanningTarget {
  readonly dagId: string;
  readonly runId: string;
  readonly dagVersionId: string | null;
  readonly recordId: number;
  readonly queuedAt: Date;
  readonly startDate: Date | null;
  readonly state: DagRunState;
}

export interface WaitingDagRunDeadlineCursor {
  readonly dagId: string;
  readonly runId: string;
  readonly name: string;
}

export interface DueDagRunDeadlineCursor extends WaitingDagRunDeadlineCursor {
  readonly nextAttemptAt: Date;
}

export interface WaitingDagRunDeadlinePage {
  readonly items: readonly DagRunDeadlineRecord[];
  readonly nextCursor: WaitingDagRunDeadlineCursor | null;
}

export type DeleteDagRunResult = 'deleted' | 'not_found' | 'conflict';

export type TaskInstanceLogStream = 'stdout' | 'stderr';

export interface TaskInstanceLogRecord {
  readonly logId: number;
  readonly stream: TaskInstanceLogStream;
  readonly content: string;
  readonly createdAt: Date;
}

export interface TaskInstanceLogPage {
  readonly items: readonly TaskInstanceLogRecord[];
  readonly nextCursor: string | null;
}

export interface DagRunStateCount {
  readonly state: DagRunState;
  readonly count: number;
}

export interface DagStatsRecord {
  readonly dagId: string;
  readonly states: readonly DagRunStateCount[];
}

export type TaskTriggerState = 'waiting' | 'running' | 'fired' | 'failed' | 'claimed' | 'consumed';

export type AssetWatcherState = 'waiting' | 'running' | 'failed';

export interface AssetWatcherRecord {
  readonly watcherId: string;
  readonly asset: AssetDefinition;
  readonly name: string;
  readonly specification: EventTriggerSpecification;
  readonly state: AssetWatcherState;
  readonly consecutiveFailures: number;
  readonly nextAttemptAt: Date | null;
  readonly error: TaskFailure | null;
  readonly leaseOwner: string | null;
  readonly leaseExpiresAt: Date | null;
  readonly createdAt: Date;
  readonly updatedAt: Date;
}

export type AirflowComponentName = 'scheduler' | 'triggerer' | 'dag_processor';

export interface ComponentHeartbeatInput {
  readonly instanceId: string;
  readonly component: AirflowComponentName;
  readonly hostname: string;
  readonly heartbeatAt?: Date;
}

export interface ComponentHeartbeatRecord {
  readonly instanceId: string;
  readonly component: AirflowComponentName;
  readonly hostname: string;
  readonly startedAt: Date;
  readonly heartbeatAt: Date;
}

export interface ComponentJobRecord extends ComponentHeartbeatRecord {
  readonly stoppedAt: Date | null;
}

export interface TaskTriggerRecord {
  readonly triggerId: string;
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly specification: TriggerSpecification;
  readonly state: TaskTriggerState;
  readonly event: JsonValue | null;
  readonly error: TaskFailure | null;
  readonly timeoutAt: Date | null;
  readonly timeoutError?: TaskFailure | null;
  readonly leaseOwner: string | null;
  readonly leaseExpiresAt: Date | null;
  readonly createdAt: Date;
}

export interface TaskLoopTrajectoryRecord {
  readonly dagId: string;
  readonly runId: string;
  readonly groupId: string;
  readonly regionId: string;
  readonly trajectory: number;
  readonly forkedFromRegionId: string | null;
  readonly resumesFromIndex: number | null;
  readonly supersededAt: Date | null;
  readonly createdAt: Date;
}

export interface BackfillDagRunRecord {
  readonly id: number;
  readonly backfillId: number;
  readonly dagId: string;
  readonly dagRunId: string | null;
  readonly logicalDate: Date | null;
  readonly partitionKey: string | null;
  readonly partitionDate: Date | null;
  readonly sortOrdinal: number;
  readonly exceptionReason: string | null;
  readonly dagRunState: DagRunState | null;
}

const STAGED_TASK_WORKLOAD_PAYLOAD_RETENTION_MS = 7 * 24 * 60 * 60 * 1_000;
const STAGED_TASK_WORKLOAD_PAYLOAD_CLEANUP_INTERVAL_MS = 15 * 60 * 1_000;

export class MetadataStore {
  readonly db: Kysely<MetadataDatabase>;
  readonly #sqliteDialect: RetryingSqliteDialect | undefined;
  #initializePromise: Promise<void> | null = null;
  #nextStagedPayloadCleanupAtMs = 0;

  constructor(db: Kysely<MetadataDatabase>, sqliteDialect?: RetryingSqliteDialect) {
    this.db = db;
    this.#sqliteDialect = sqliteDialect;
  }

  get databaseDialect(): 'sqlite' | 'postgresql' {
    return this.db.getExecutor().adapter instanceof SqliteAdapter ? 'sqlite' : 'postgresql';
  }

  async initialize(): Promise<void> {
    if (this.#initializePromise === null) {
      this.#initializePromise = this.#migrate();
    }
    try {
      await this.#initializePromise;
    } catch (error) {
      this.#initializePromise = null;
      throw error;
    }
  }

  async #cleanupExpiredStagedTaskWorkloadPayloadChunks(now: Date): Promise<void> {
    const nowMs = now.getTime();
    if (nowMs < this.#nextStagedPayloadCleanupAtMs) return;
    this.#nextStagedPayloadCleanupAtMs = nowMs + STAGED_TASK_WORKLOAD_PAYLOAD_CLEANUP_INTERVAL_MS;
    const expiredBefore = new Date(nowMs - STAGED_TASK_WORKLOAD_PAYLOAD_RETENTION_MS).toISOString();
    try {
      await this.db.deleteFrom('task_workload_payload_chunks')
        .where('workload_id', 'is', null)
        .where('created_at', '<', expiredBefore)
        .execute();
    } catch (error) {
      this.#nextStagedPayloadCleanupAtMs = 0;
      throw error;
    }
  }

  async close(): Promise<void> {
    await this.db.destroy();
  }

  async getOwnedDagDefinitionIds(
    dagIds: readonly string[], source?: Pick<DagSourceLocation, 'root' | 'bundleName'>,
  ): Promise<Set<string>> {
    await this.initialize();
    const owned = new Set<string>();
    const claimant = dagSourceOwner(source?.bundleName ?? null, source?.root ?? null);
    for (let offset = 0; offset < dagIds.length; offset += 500) {
      const rows = await this.db.selectFrom('dags')
        .select(['dag_id', 'source_root', 'bundle_name', 'is_stale'])
        .where('dag_id', 'in', dagIds.slice(offset, offset + 500)).execute();
      for (const row of rows) {
        if (row.is_stale === 0 && dagSourceOwner(row.bundle_name, row.source_root) === claimant) {
          owned.add(row.dag_id);
        }
      }
    }
    return owned;
  }

  async saveDagDefinition(
    definition: DAGDefinition,
    updatedAt = new Date(),
    source?: DagSourceLocation,
    bundleSnapshot?: DagBundleSnapshot,
    timetable?: Timetable | null,
  ): Promise<void> {
    if (hasDisallowedDoubleDots(definition.dagId)) {
      throw new TypeError('DAG ID must not contain consecutive dots.');
    }
    await this.initialize();
    if (source?.sourceLanguage != null &&
        (typeof source.sourceLanguage !== 'string' || source.sourceLanguage.trim().length === 0 ||
          source.sourceLanguage.length > 64)) {
      throw new TypeError('DAG source language must be a non-empty string of at most 64 characters.');
    }
    const definitionJson = serializeJson(definition, 'DAG definition');
    const updatedAtIso = updatedAt.toISOString();
    if (bundleSnapshot !== undefined) {
      if (
        source === undefined ||
        source.bundleName !== bundleSnapshot.bundleName ||
        source.bundleVersion !== bundleSnapshot.bundleVersion
      ) {
        throw new TypeError('DAG source and bundle snapshot versions must match.');
      }
      await this.saveDagBundleSnapshot(bundleSnapshot, updatedAt);
    }
    const values = {
      dag_id: definition.dagId,
      description: definition.description,
      tags_json: serializeJson(definition.tags, 'DAG tags'),
      schedule: definition.schedule,
      schedule_description: definition.scheduleDescription,
      start_date: definition.startDate,
      end_date: definition.endDate,
      catchup: definition.catchup ? 1 : 0,
      timezone: definition.timezone,
      definition_json: definitionJson,
      updated_at: updatedAtIso,
      is_paused: (definition.isPausedUponCreation ?? getDagsArePausedAtCreation()) ? 1 : 0,
      source_root: source?.root ?? null,
      source_file: source?.file ?? null,
      source_language: source?.sourceLanguage ?? null,
      is_stale: 0,
      bundle_name: source?.bundleName ?? null,
      bundle_version: source?.bundleVersion ?? null,
      disable_bundle_versioning: definition.disableBundleVersioning ? 1 : 0,
      version_number: 1,
    };
    const current = await this.db.transaction().execute(async (transaction) => {
      if (this.databaseDialect === 'postgresql') {
        await sql`select pg_advisory_xact_lock(1835101543, hashtext(${definition.dagId}))`.execute(transaction);
      }
      let existingQuery = transaction
        .selectFrom('dags')
        .select([
          'definition_json', 'updated_at', 'source_root', 'source_file', 'source_language', 'is_stale', 'bundle_name',
          'bundle_version', 'version_number', 'time_schedule_cursor_at', 'next_run_info_json',
        ])
        .where('dag_id', '=', definition.dagId);
      if (this.databaseDialect === 'postgresql') existingQuery = existingQuery.forUpdate();
      const existing = await existingQuery.executeTakeFirst();
      if (existing !== undefined && existing.is_stale === 0) {
        const owner = dagSourceOwner(existing.bundle_name, existing.source_root);
        const claimant = dagSourceOwner(source?.bundleName ?? null, source?.root ?? null);
        if (owner !== claimant) throw new DagSourceConflictError(definition.dagId, owner, claimant);
      }
      const sourceMatches = source === undefined
        ? existing?.bundle_name === null && existing.bundle_version === null && existing.source_language === null
        : existing?.source_root === source.root && existing.source_file === source.file &&
          existing.source_language === (source.sourceLanguage ?? null) &&
          existing.bundle_name === (source.bundleName ?? null) &&
          existing.bundle_version === (source.bundleVersion ?? null);
      const parseTimeMatches = source === undefined || existing?.updated_at === updatedAtIso;
      const isUnchanged = existing !== undefined &&
        existing.definition_json === definitionJson &&
        existing.is_stale === 0 &&
        sourceMatches &&
        parseTimeMatches;
      if (isUnchanged && existing.next_run_info_json !== null) {
        await syncDagAssetReferences(transaction, definition);
        return existing;
      }

      const dagChanged = existing === undefined ||
        existing.definition_json !== definitionJson ||
        existing.bundle_name !== values.bundle_name ||
        existing.bundle_version !== values.bundle_version ||
        existing.source_root !== values.source_root || existing.source_file !== values.source_file ||
        existing.source_language !== values.source_language;
      const versionNumber = existing === undefined
        ? 1
        : existing.version_number + (dagChanged ? 1 : 0);
      const resetTimeCursor = existing?.is_stale === 1 ||
        (existing?.time_schedule_cursor_at != null &&
          timeScheduleDefinitionKey(parseJson<DAGDefinition>(existing.definition_json, 'DAG definition')) !==
            timeScheduleDefinitionKey(definition));
      // Custom timetable code runs in the scheduler after publication.
      const previewTimetable = definition.timetableDefinition?.type === 'custom'
        ? undefined
        : timetable === undefined ? resolvePreviewTimetable(definition) : timetable;
      const nextRunInfoJson = previewTimetable === undefined ? null : await calculateDagSchedulePreview(
        transaction, definition, previewTimetable, new Date(),
        resetTimeCursor ? null : existing?.time_schedule_cursor_at ?? null, true,
      );
      if (isUnchanged) {
        if (nextRunInfoJson !== null) {
          await transaction.updateTable('dags').set({ next_run_info_json: nextRunInfoJson })
            .where('dag_id', '=', definition.dagId).execute();
        }
        await syncDagAssetReferences(transaction, definition);
        return existing;
      }
      await transaction
        .insertInto('dags')
        .values({ ...values, version_number: versionNumber, next_run_info_json: nextRunInfoJson })
        .onConflict((conflict) =>
          conflict.column('dag_id').doUpdateSet({
            description: values.description,
            tags_json: values.tags_json,
            schedule: values.schedule,
            schedule_description: values.schedule_description,
            start_date: values.start_date,
            end_date: values.end_date,
            catchup: values.catchup,
            timezone: values.timezone,
            definition_json: values.definition_json,
            updated_at: values.updated_at,
            is_stale: values.is_stale,
            bundle_name: values.bundle_name,
            bundle_version: values.bundle_version,
            disable_bundle_versioning: values.disable_bundle_versioning,
            version_number: versionNumber,
            next_run_info_json: nextRunInfoJson,
            source_root: values.source_root,
            source_file: values.source_file,
            source_language: values.source_language,
            ...(resetTimeCursor ? { time_schedule_cursor_at: null } : {}),
          }),
        )
        .execute();

      if (dagChanged) {
        await transaction
          .insertInto('dag_versions')
          .values({
            id: randomUUID(),
            dag_id: definition.dagId,
            version_number: versionNumber,
            bundle_name: values.bundle_name,
            bundle_version: values.bundle_version,
            relative_fileloc: relativeDagFileloc(source),
            source_language: values.source_language,
            version_data_json: definitionJson,
            created_at: updatedAtIso,
          })
          .onConflict((conflict) => conflict.columns(['dag_id', 'version_number']).doNothing())
          .execute();
      }
      await syncDagAssetReferences(transaction, definition);
      return existing;
    });
    const aliasNames = collectDagAssetAliasNames(definition);
    await this.registerAssetAliases(aliasNames);
    await this.#syncDagAssetConsumers(
      definition.dagId,
      collectScheduledAssetReferences(definition.assetScheduleDefinition ?? null)
        .filter((reference): reference is Extract<AssetScheduleReference, { type: 'asset' }> => reference.type === 'asset')
        .map((reference) => reference.uri),
      current?.is_stale === 1,
    );
    await this.#syncDagAssetAliasConsumers(
      definition.dagId,
      collectScheduledAssetReferences(definition.assetScheduleDefinition ?? null)
        .filter((reference): reference is Extract<AssetScheduleReference, { type: 'asset_alias' }> => reference.type === 'asset_alias')
        .map((reference) => reference.name),
      current?.is_stale === 1,
    );
    await this.#refreshDagDefinitionWarnings();
  }

  async #refreshDagDefinitionWarnings(): Promise<void> {
    await this.initialize();
    const warningTypes = ['asset conflict', 'non-existent pool', 'pool ownership', 'task group cycle'] as const;
    await this.db.transaction().execute(async (transaction) => {
      if (this.databaseDialect === 'postgresql') {
        await sql`select pg_advisory_xact_lock(1835101542, 1730)`.execute(transaction);
      }
      const dagRows = await transaction
        .selectFrom('dags')
        .select(['dag_id', 'definition_json'])
        .select(dagTeamNameSelection)
        .where('is_stale', '=', 0)
        .execute();
      const poolRows = await transaction.selectFrom('pools').select(['pool_name', 'team_name']).execute();
      const knownPools = new Set(poolRows.map((pool) => pool.pool_name));
      const definitions = dagRows.map((row) => parseJson<DAGDefinition>(row.definition_json, 'DAG definition'));
      const ownership = {
        dagTeams: new Map(dagRows.map((dag) => [dag.dag_id, dag.team_name])),
        poolTeams: new Map(poolRows.map((pool) => [pool.pool_name, pool.team_name])),
      };
      const expected = new Map(getDagDefinitionWarnings(definitions, knownPools, ownership).map((warning) => [
        dagWarningKey(warning.dagId, warning.warningType),
        warning,
      ]));
      const existingRows = await transaction
        .selectFrom('dag_warning')
        .select(['dag_id', 'warning_type', 'message'])
        .where('warning_type', 'in', [...warningTypes])
        .execute();
      const existing = new Map(existingRows.map((row) => [
        dagWarningKey(row.dag_id, row.warning_type),
        row,
      ]));
      for (const row of existingRows) {
        if (!expected.has(dagWarningKey(row.dag_id, row.warning_type))) {
          await transaction
            .deleteFrom('dag_warning')
            .where('dag_id', '=', row.dag_id)
            .where('warning_type', '=', row.warning_type)
            .execute();
        }
      }
      const timestamp = new Date().toISOString();
      for (const warning of expected.values()) {
        const key = dagWarningKey(warning.dagId, warning.warningType);
        const current = existing.get(key);
        if (current?.message === warning.message) {
          continue;
        }
        if (current === undefined) {
          await transaction
            .insertInto('dag_warning')
            .values({
              dag_id: warning.dagId,
              warning_type: warning.warningType,
              message: warning.message,
              timestamp,
            })
            .execute();
        } else {
          await transaction
            .updateTable('dag_warning')
            .set({ message: warning.message })
            .where('dag_id', '=', warning.dagId)
            .where('warning_type', '=', warning.warningType)
            .execute();
        }
      }
    });
  }

  async createTeam(name: string): Promise<boolean> {
    validateTeamName(name);
    requireMultiTeamMode();
    await this.initialize();
    const created = await this.db.transaction().execute(async (transaction) => {
      await lockTaskSlotScheduling(transaction);
      const created = await transaction.insertInto('teams').values({ name })
        .onConflict((conflict) => conflict.column('name').doNothing()).returning('name').executeTakeFirst();
      if (created === undefined) return false;
      const poolName = defaultTeamPoolName(name);
      const pool = await transaction.insertInto('pools').values({
        pool_name: poolName, slots: getDefaultPoolTaskSlotCount(), description: 'Default pool for ' + name,
        include_deferred: 0, team_name: name,
      }).onConflict((conflict) => conflict.column('pool_name').doNothing()).returning('pool_name').executeTakeFirst();
      if (pool === undefined) throw new TeamOwnershipConflictError('The team default pool name is already in use.');
      await transaction.insertInto('pool_api_ids').values({ pool_name: poolName }).execute();
      return true;
    });
    if (created) await this.#refreshDagDefinitionWarnings();
    return created;
  }

  async listTeams(): Promise<readonly string[]> {
    await this.initialize();
    const rows = await this.db.selectFrom('teams').select('name').orderBy('name').execute();
    return Object.freeze(rows.map((row) => row.name));
  }

  async syncTeams(names: readonly string[]): Promise<readonly { name: string; teamCreated: boolean; poolCreated: boolean }[]> {
    requireMultiTeamMode();
    const teams = [...new Set(names)];
    for (const name of teams) validateTeamName(name);
    await this.initialize();
    const result = await this.db.transaction().execute(async (transaction) => {
      await lockTaskSlotScheduling(transaction);
      const results: { name: string; teamCreated: boolean; poolCreated: boolean }[] = [];
      for (const name of teams) {
        const team = await transaction.insertInto('teams').values({ name })
          .onConflict((conflict) => conflict.column('name').doNothing()).returning('name').executeTakeFirst();
        const poolName = defaultTeamPoolName(name);
        const pool = await transaction.selectFrom('pools').select('team_name')
          .where('pool_name', '=', poolName).executeTakeFirst();
        if (pool !== undefined && pool.team_name !== name) {
          throw new TeamOwnershipConflictError('Default pool "' + poolName + '" belongs to another scope.');
        }
        if (pool === undefined) {
          await transaction.insertInto('pools').values({
            pool_name: poolName, slots: getDefaultPoolTaskSlotCount(), description: 'Default pool for ' + name,
            include_deferred: 0, team_name: name,
          }).execute();
        }
        await transaction.insertInto('pool_api_ids').values({ pool_name: poolName })
          .onConflict((conflict) => conflict.column('pool_name').doNothing()).execute();
        results.push({ name, teamCreated: team !== undefined, poolCreated: pool === undefined });
      }
      return results;
    });
    if (result.some(({ teamCreated, poolCreated }) => teamCreated || poolCreated)) {
      await this.#refreshDagDefinitionWarnings();
    }
    return Object.freeze(result);
  }

  async getResourceTeamName(
    resource: 'pool' | 'variable' | 'connection', name: string,
  ): Promise<string | null | undefined> {
    await this.initialize();
    const row = resource === 'pool'
      ? await this.db.selectFrom('pools').select('team_name').where('pool_name', '=', name).executeTakeFirst()
      : resource === 'variable'
        ? await this.db.selectFrom('variables').select('team_name').where('variable_key', '=', name).executeTakeFirst()
        : await this.db.selectFrom('connections').select('team_name').where('conn_id', '=', name).executeTakeFirst();
    return row?.team_name;
  }

  async deleteTeam(name: string): Promise<boolean> {
    validateTeamName(name);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      await lockTaskSlotScheduling(transaction);
      await lockTeamResources(transaction);
      const team = await transaction.selectFrom('teams').select('name').where('name', '=', name).executeTakeFirst();
      if (team === undefined) return false;
      const bundle = await transaction.selectFrom('dag_bundles').select('name').where('team_name', '=', name).executeTakeFirst();
      const poolName = defaultTeamPoolName(name);
      const pool = await transaction.selectFrom('pools').select('pool_name')
        .where('team_name', '=', name).where('pool_name', '!=', poolName).executeTakeFirst();
      const variable = await transaction.selectFrom('variables').select('variable_key').where('team_name', '=', name).executeTakeFirst();
      const connection = await transaction.selectFrom('connections').select('conn_id').where('team_name', '=', name).executeTakeFirst();
      if (bundle !== undefined || pool !== undefined || variable !== undefined || connection !== undefined ||
          await isPoolInUse(transaction, poolName)) {
        throw new TeamOwnershipConflictError('The team still owns resources or its default pool is in use.');
      }
      await transaction.deleteFrom('pools').where('pool_name', '=', poolName).where('team_name', '=', name).execute();
      await transaction.deleteFrom('teams').where('name', '=', name).execute();
      return true;
    });
  }

  async setDagBundleTeam(bundleName: string, teamName: string | null): Promise<boolean> {
    validateNonEmptyString(bundleName, 'DAG bundle name', 250);
    if (teamName !== null) validateTeamName(teamName);
    await this.initialize();
    const updated = await this.db.transaction().execute(async (transaction) => {
      await lockDagBundleForTeamChange(transaction, bundleName);
      await lockTaskSlotScheduling(transaction);
      if (teamName !== null) await requireTeam(transaction, teamName);
      const bundle = await transaction.selectFrom('dag_bundles').select('team_name')
        .where('name', '=', bundleName).executeTakeFirst();
      if (bundle === undefined) return false;
      if (bundle.team_name === teamName) return true;
      await assertDagBundleTeamChangeAllowed(transaction, bundleName);
      await transaction.updateTable('dag_bundles').set({ team_name: teamName }).where('name', '=', bundleName).execute();
      await updateDagBundleAssetTeam(transaction, bundleName, teamName);
      return true;
    });
    if (updated) await this.#refreshDagDefinitionWarnings();
    return updated;
  }

  async getDagTeamName(dagId: string): Promise<string | null> {
    await this.initialize();
    const row = await this.db.selectFrom('dags as dag')
      .leftJoin('dag_bundles as bundle', 'bundle.name', 'dag.bundle_name')
      .select('bundle.team_name').where('dag.dag_id', '=', dagId).executeTakeFirst();
    return row?.team_name ?? null;
  }

  async getDefaultTaskPoolForDag(dagId: string): Promise<string> {
    const teamName = await this.getDagTeamName(dagId);
    return teamName === null ? 'default_pool' : defaultTeamPoolName(teamName);
  }

  async saveDagBundleSnapshot(bundle: DagBundleSnapshot, refreshedAt = new Date()): Promise<void> {
    if (
      typeof bundle.bundleName !== 'string' || bundle.bundleName.length === 0 ||
      typeof bundle.bundleVersion !== 'string' || !/^[a-f0-9]{64}$/.test(bundle.bundleVersion) ||
      typeof bundle.archive !== 'string' || bundle.archive.length === 0 ||
      Number.isNaN(refreshedAt.getTime())
    ) {
      throw new TypeError('DAG bundle snapshot is invalid.');
    }
    if (bundle.teamName !== undefined) validateTeamName(bundle.teamName);
    await this.initialize();
    const teamChanged = await this.db.transaction().execute(async (transaction) => {
      let assignTeam = false;
      if (bundle.teamName !== undefined) {
        await requireTeam(transaction, bundle.teamName);
        const existing = await transaction.selectFrom('dag_bundles').select('team_name')
          .where('name', '=', bundle.bundleName).executeTakeFirst();
        if (existing?.team_name !== bundle.teamName) {
          await lockDagBundleForTeamChange(transaction, bundle.bundleName);
          await lockTaskSlotScheduling(transaction);
          await requireTeam(transaction, bundle.teamName);
          const locked = await transaction.selectFrom('dag_bundles').select('team_name')
            .where('name', '=', bundle.bundleName).executeTakeFirst();
          if (locked !== undefined && locked.team_name !== bundle.teamName) {
            if (locked.team_name !== null) {
              throw new TeamOwnershipConflictError('The DAG bundle belongs to a different team.');
            }
            await assertDagBundleTeamChangeAllowed(transaction, bundle.bundleName);
          }
          assignTeam = locked?.team_name !== bundle.teamName;
        }
      }
      const result = await transaction.insertInto('dag_bundle_versions').values({
        bundle_name: bundle.bundleName, bundle_version: bundle.bundleVersion, archive: bundle.archive,
        created_at: refreshedAt.toISOString(), last_refreshed: refreshedAt.toISOString(),
      }).onConflict((conflict) => conflict.columns(['bundle_name', 'bundle_version']).doNothing()).executeTakeFirst();
      if ((result.numInsertedOrUpdatedRows ?? 0n) === 0n) {
        const existing = await transaction.selectFrom('dag_bundle_versions').select('archive')
          .where('bundle_name', '=', bundle.bundleName).where('bundle_version', '=', bundle.bundleVersion)
          .executeTakeFirst();
        if (existing === undefined || existing.archive !== bundle.archive) {
          throw new Error(`DAG bundle version "${bundle.bundleName}/${bundle.bundleVersion}" is immutable.`);
        }
        await transaction.updateTable('dag_bundle_versions').set({ last_refreshed: refreshedAt.toISOString() })
        .where('bundle_name', '=', bundle.bundleName)
          .where('bundle_version', '=', bundle.bundleVersion).execute();
      }
      await transaction.insertInto('dag_bundles').values({
        name: bundle.bundleName, active: 1, version: bundle.bundleVersion,
        last_refreshed: refreshedAt.toISOString(), team_name: bundle.teamName ?? null,
      }).onConflict((conflict) => conflict.column('name').doUpdateSet({
        active: 1, version: bundle.bundleVersion, last_refreshed: refreshedAt.toISOString(),
      })).execute();
      if (assignTeam && bundle.teamName !== undefined) {
        await transaction.updateTable('dag_bundles').set({ team_name: bundle.teamName })
          .where('name', '=', bundle.bundleName).execute();
        await updateDagBundleAssetTeam(transaction, bundle.bundleName, bundle.teamName);
      }
      return assignTeam;
    });
    if (teamChanged) await this.#refreshDagDefinitionWarnings();
  }

  async setActiveDagBundle(bundleName: string | null): Promise<void> {
    if (bundleName !== null && (typeof bundleName !== 'string' || bundleName.length === 0)) {
      throw new TypeError('DAG bundle name must not be empty.');
    }
    await this.initialize();
    let update = this.db.updateTable('dag_bundles').set({ active: 0 });
    if (bundleName !== null) {
      update = update.where('name', '!=', bundleName);
    }
    await update.execute();
    if (bundleName !== null) {
      await this.db.updateTable('dag_bundles').set({ active: 1 }).where('name', '=', bundleName).execute();
    }
  }

  async saveDagImportErrors(
    bundleName: string,
    bundleVersion: string,
    errors: readonly DagImportError[],
    observedAt = new Date(),
  ): Promise<void> {
    if (typeof bundleName !== 'string' || bundleName.length === 0) {
      throw new TypeError('DAG bundle name must not be empty.');
    }
    if (typeof bundleVersion !== 'string' || !/^[a-f0-9]{64}$/.test(bundleVersion)) {
      throw new TypeError('DAG bundle version must be a SHA-256 digest.');
    }
    if (!(observedAt instanceof Date) || Number.isNaN(observedAt.getTime())) {
      throw new TypeError('DAG import error time must be a valid Date.');
    }
    for (const error of errors) {
      if (
        typeof error.relativeFileloc !== 'string' || error.relativeFileloc.length === 0 ||
        error.relativeFileloc.startsWith('/') || error.relativeFileloc.split('/').includes('..') ||
        typeof error.message !== 'string' ||
        (error.stack !== null && typeof error.stack !== 'string')
      ) {
        throw new TypeError('DAG import error record is invalid.');
      }
    }
    const incoming = new Map(errors.map((error) => [
      error.relativeFileloc,
      serializeJson({ message: error.message, stack: error.stack }, 'DAG import error'),
    ]));
    if (incoming.size !== errors.length) {
      throw new TypeError('DAG import error file locations must be unique.');
    }
    await this.initialize();
    const createdAt = observedAt.toISOString();
    await this.db.transaction().execute(async (transaction) => {
      const existing = await transaction
        .selectFrom('dag_import_errors')
        .select(['bundle_version', 'relative_fileloc', 'error_json'])
        .where('bundle_name', '=', bundleName)
        .execute();
      const existingByFile = new Map(existing.map((error) => [error.relative_fileloc, error] as const));
      const unchanged = existingByFile.size === incoming.size && [...incoming].every(([fileloc, errorJson]) => {
        const current = existingByFile.get(fileloc);
        return current?.bundle_version === bundleVersion && current.error_json === errorJson;
      });
      if (unchanged) {
        return;
      }
      await transaction.deleteFrom('dag_import_errors').where('bundle_name', '=', bundleName).execute();
      if (errors.length > 0) {
        await transaction.insertInto('dag_import_errors').values(errors.map((error) => ({
          bundle_name: bundleName,
          bundle_version: bundleVersion,
          relative_fileloc: error.relativeFileloc,
          error_json: incoming.get(error.relativeFileloc) as string,
          created_at: createdAt,
        }))).execute();
      }
    });
  }

  async getDagBundleSnapshot(bundleName: string, bundleVersion: string): Promise<DagBundleVersionRecord | null> {
    if (typeof bundleName !== 'string' || bundleName.length === 0) {
      throw new TypeError('DAG bundle name must not be empty.');
    }
    if (typeof bundleVersion !== 'string' || !/^[a-f0-9]{64}$/.test(bundleVersion)) {
      throw new TypeError('DAG bundle version must be a SHA-256 digest.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('dag_bundle_versions')
      .selectAll()
      .where('bundle_name', '=', bundleName)
      .where('bundle_version', '=', bundleVersion)
      .executeTakeFirst();
    return row === undefined
      ? null
      : Object.freeze({
          bundleName: row.bundle_name,
          bundleVersion: row.bundle_version,
          archive: row.archive,
          createdAt: new Date(row.created_at),
          lastRefreshed: new Date(row.last_refreshed ?? row.created_at),
        });
  }

  async getLatestDagBundleSnapshot(bundleName: string): Promise<DagBundleVersionRecord | null> {
    if (typeof bundleName !== 'string' || bundleName.length === 0) {
      throw new TypeError('DAG bundle name must not be empty.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('dag_bundle_versions')
      .selectAll()
      .where('bundle_name', '=', bundleName)
      .orderBy('last_refreshed', 'desc')
      .orderBy('created_at', 'desc')
      .limit(1)
      .executeTakeFirst();
    return row === undefined ? null : mapDagBundleVersionRecord(row);
  }

  async listDagBundles(options: MetadataPageOptions & {
    readonly visibleTeams?: readonly string[] | undefined;
    readonly orderBy?: readonly string[];
    readonly bundleNamePattern?: string;
    readonly bundleNamePrefixPattern?: string;
  } = {}): Promise<MetadataPage<DagBundleRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    validateOptionalTagPattern(options.bundleNamePattern, 'bundleNamePattern');
    validateOptionalTagPattern(options.bundleNamePrefixPattern, 'bundleNamePrefixPattern');
    const orderBy = options.orderBy ?? ['name'];
    const allowedOrderFields = new Set(['name', 'version', 'last_refreshed', 'active', 'dag_count']);
    if (orderBy.length === 0 || orderBy.some((field) => !allowedOrderFields.has(field.replace(/^-/, '')))) {
      throw new TypeError('DAG bundle sort fields are not supported.');
    }
    await this.initialize();
    const bundles = await this.#listDagBundleSummaries();
    const matching = bundles.filter((bundle) =>
      (options.visibleTeams === undefined || bundle.teamName === null || options.visibleTeams.includes(bundle.teamName)) &&
      matchesTagPattern(bundle.name, options.bundleNamePattern, false) &&
      matchesTagPattern(bundle.name, options.bundleNamePrefixPattern, true),
    );
    matching.sort((left, right) => compareOrderedValues(left, right, orderBy, {
      name: (bundle) => bundle.name,
      version: (bundle) => bundle.version,
      last_refreshed: (bundle) => bundle.lastRefreshed.getTime(),
      active: (bundle) => bundle.active ? 1 : 0,
      dag_count: (bundle) => bundle.dagCount,
    }));
    return metadataPage(matching.slice(offset, offset + limit), matching.length);
  }

  async getDagBundle(bundleName: string): Promise<DagBundleRecord | null> {
    if (typeof bundleName !== 'string' || bundleName.length === 0) {
      throw new TypeError('DAG bundle name must not be empty.');
    }
    await this.initialize();
    return (await this.#listDagBundleSummaries()).find((bundle) => bundle.name === bundleName) ?? null;
  }

  async listDagBundleFiles(
    bundleName: string,
    options: MetadataPageOptions & { readonly orderBy?: readonly string[] } = {},
  ): Promise<MetadataPage<DagBundleFileRecord> | null> {
    if (typeof bundleName !== 'string' || bundleName.length === 0) {
      throw new TypeError('DAG bundle name must not be empty.');
    }
    const { limit, offset } = normalizePageOptions(options);
    const orderBy = options.orderBy ?? ['relative_fileloc'];
    if (orderBy.length === 0 || orderBy.some((field) => !['relative_fileloc', 'dag_count', 'last_parsed_time']
      .includes(field.replace(/^-/, '')))) {
      throw new TypeError('DAG bundle file sort fields are not supported.');
    }
    await this.initialize();
    const bundle = await this.getLatestDagBundleSnapshot(bundleName);
    if (bundle === null) {
      return null;
    }
    const files = await readDagBundleArchiveFiles(bundle);
    const dagRows = await this.db
      .selectFrom('dags')
      .select(['source_root', 'source_file', 'updated_at'])
      .where('bundle_name', '=', bundleName)
      .where('bundle_version', '=', bundle.bundleVersion)
      .where('is_stale', '=', 0)
      .execute();
    const importErrorRows = await this.db
      .selectFrom('dag_import_errors')
      .select('relative_fileloc')
      .where('bundle_name', '=', bundleName)
      .where('bundle_version', '=', bundle.bundleVersion)
      .execute();
    const errorCounts = new Map<string, number>();
    for (const row of importErrorRows) {
      errorCounts.set(row.relative_fileloc, (errorCounts.get(row.relative_fileloc) ?? 0) + 1);
    }
    const byFile = new Map<string, { dagCount: number; lastParsedTime: Date | null }>();
    for (const row of dagRows) {
      if (row.source_root === null || row.source_file === null) {
        continue;
      }
      const relativeFileloc = relativeDagFileloc({ root: row.source_root, file: row.source_file });
      if (relativeFileloc === null) {
        continue;
      }
      const current = byFile.get(relativeFileloc) ?? { dagCount: 0, lastParsedTime: null };
      current.dagCount += 1;
      const parsedAt = new Date(row.updated_at);
      if (current.lastParsedTime === null || parsedAt.getTime() > current.lastParsedTime.getTime()) {
        current.lastParsedTime = parsedAt;
      }
      byFile.set(relativeFileloc, current);
    }
    const matching = files.map(({ relativeFileloc }) => {
      const stats = byFile.get(relativeFileloc);
      return Object.freeze({
        relativeFileloc,
        dagCount: stats?.dagCount ?? 0,
        lastParsedTime: stats?.lastParsedTime ?? null,
        importErrorCount: errorCounts.get(relativeFileloc) ?? 0,
      });
    });
    matching.sort((left, right) => compareOrderedValues(left, right, orderBy, {
      relative_fileloc: (file) => file.relativeFileloc,
      dag_count: (file) => file.dagCount,
      last_parsed_time: (file) => file.lastParsedTime?.getTime() ?? -1,
    }));
    return metadataPage(matching.slice(offset, offset + limit), matching.length);
  }

  async listDagImportErrors(options: DagImportErrorListOptions = {}): Promise<MetadataPage<DagImportErrorRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    validateOptionalTagPattern(options.filenamePattern, 'filenamePattern');
    validateOptionalTagPattern(options.filenamePrefixPattern, 'filenamePrefixPattern');
    validateOptionalTagPattern(options.filename, 'filename');
    validateOptionalTagPattern(options.bundleName, 'bundleName');
    const orderBy = options.orderBy ?? ['id'];
    const allowedOrderFields = new Set([
      'id', 'timestamp', 'filename', 'source_reference', 'bundle_name', 'stacktrace', 'import_error_id',
    ]);
    if (orderBy.length === 0 || orderBy.some((field) => !allowedOrderFields.has(field.replace(/^-/, '')))) {
      throw new TypeError('DAG import error sort fields are not supported.');
    }
    await this.initialize();
    let query = this.db
      .selectFrom('dag_import_errors as error')
      .innerJoin('dag_bundles as bundle', (join) => join
        .onRef('error.bundle_name', '=', 'bundle.name')
        .onRef('error.bundle_version', '=', 'bundle.version'))
      .select([
        'error.id as id',
        'error.bundle_name as bundle_name',
        'error.relative_fileloc as relative_fileloc',
        'error.error_json as error_json',
        'error.created_at as created_at',
      ]);
    if (options.visibleTeams !== undefined) {
      query = query.where(teamVisibilityCondition('bundle.team_name', options.visibleTeams, this.databaseDialect === 'sqlite'));
    }
    const matching = (await query.execute())
      .map((row) => mapDagImportErrorRecord(row))
      .filter((error) =>
        (options.filename === undefined || error.filename === options.filename) &&
        (options.bundleName === undefined || error.bundleName === options.bundleName) &&
        matchesTagPattern(error.filename, options.filenamePattern, false) &&
        matchesTagPattern(error.filename, options.filenamePrefixPattern, true),
      );
    matching.sort((left, right) =>
      compareOrderedValues(left, right, orderBy, {
        id: (error) => error.id,
        import_error_id: (error) => error.id,
        timestamp: (error) => error.createdAt.getTime(),
        filename: (error) => error.filename,
        source_reference: () => null,
        bundle_name: (error) => error.bundleName,
        stacktrace: (error) => error.stackTrace,
      }) || left.id - right.id,
    );
    return metadataPage(matching.slice(offset, offset + limit), matching.length);
  }

  async getDagImportError(importErrorId: number): Promise<DagImportErrorRecord | null> {
    if (!Number.isSafeInteger(importErrorId) || importErrorId < 1) {
      throw new RangeError('DAG import error ID must be a positive safe integer.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('dag_import_errors as error')
      .innerJoin('dag_bundles as bundle', (join) => join
        .onRef('error.bundle_name', '=', 'bundle.name')
        .onRef('error.bundle_version', '=', 'bundle.version'))
      .select([
        'error.id as id',
        'error.bundle_name as bundle_name',
        'error.relative_fileloc as relative_fileloc',
        'error.error_json as error_json',
        'error.created_at as created_at',
      ])
      .where('error.id', '=', sql<number>`cast(${importErrorId} as bigint)`)
      .executeTakeFirst();
    return row === undefined ? null : mapDagImportErrorRecord(row);
  }

  async listDagWarnings(options: DagWarningListOptions = {}): Promise<MetadataPage<DagWarningRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    if (options.dagId !== undefined && (typeof options.dagId !== 'string' || options.dagId.length > 250)) {
      throw new TypeError('DAG warning dag_id must be a string no longer than 250 characters.');
    }
    if (options.warningType !== undefined && !isDagWarningType(options.warningType)) {
      throw new TypeError('DAG warning warning_type is not supported.');
    }
    const orderBy = options.orderBy ?? ['dag_id'];
    const sortColumns: Readonly<Record<string, string>> = {
      dag_id: 'warning.dag_id',
      warning_type: 'warning.warning_type',
      message: 'warning.message',
      timestamp: 'warning.timestamp',
    };
    if (orderBy.length === 0 || orderBy.some((field) => sortColumns[field.replace(/^-/, '')] === undefined)) {
      throw new TypeError('DAG warning order_by contains an unsupported field.');
    }
    await this.initialize();
    const applyFilters = (query: any): any => {
      if (options.visibleTeams !== undefined) {
        query = query.where(dagTeamVisibilityCondition('warning.dag_id', options.visibleTeams, this.databaseDialect === 'sqlite'));
      }
      if (options.dagId !== undefined) {
        query = query.where('warning.dag_id', '=', options.dagId);
      }
      if (options.warningType !== undefined) {
        query = query.where('warning.warning_type', '=', options.warningType);
      }
      return query;
    };
    const count = await applyFilters(this.db
      .selectFrom('dag_warning as warning')
      .innerJoin('dags as dag', 'dag.dag_id', 'warning.dag_id'))
      .select((expression: any) => expression.fn.countAll().as('count'))
      .executeTakeFirstOrThrow();
    let query: any = applyFilters(this.db
      .selectFrom('dag_warning as warning')
      .innerJoin('dags as dag', 'dag.dag_id', 'warning.dag_id')
      .select([
        'warning.dag_id as dag_id',
        'warning.warning_type as warning_type',
        'warning.message as message',
        'warning.timestamp as timestamp',
        'dag.dag_id as dag_display_name',
      ]));
    for (const field of orderBy) {
      query = query.orderBy(sortColumns[field.replace(/^-/, '')] as any, field.startsWith('-') ? 'desc' : 'asc');
    }
    query = query.orderBy('warning.dag_id').orderBy('warning.warning_type').limit(limit).offset(offset);
    const rows = await query.execute() as readonly {
      readonly dag_id: string;
      readonly warning_type: string;
      readonly message: string;
      readonly timestamp: string;
      readonly dag_display_name: string;
    }[];
    return metadataPage(rows.map((row) => Object.freeze({
      dagId: row.dag_id,
      warningType: row.warning_type as DagWarningType,
      message: row.message,
      timestamp: new Date(row.timestamp),
      dagDisplayName: row.dag_display_name,
    })), Number(count.count));
  }

  async syncDagSourceWarnings(
    warnings: readonly DagWarningInput[],
    now = new Date(),
    scope?: { readonly sourceRoot: string; readonly bundleName?: string },
  ): Promise<void> {
    if (!Array.isArray(warnings)) {
      throw new TypeError('DAG source warnings must be an array.');
    }
    if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
      throw new TypeError('DAG source warning time must be a valid Date.');
    }
    const expected = new Map<string, DagWarningInput>();
    for (const warning of warnings) {
      if (typeof warning !== 'object' || warning === null) {
        throw new TypeError('DAG source warning must be an object.');
      }
      validateNonEmptyString(warning.dagId, 'DAG source warning dag ID', 250);
      if (!DAG_SOURCE_WARNING_TYPES.includes(warning.warningType as typeof DAG_SOURCE_WARNING_TYPES[number])) {
        throw new TypeError('DAG source warning type is not supported.');
      }
      if (typeof warning.message !== 'string' || warning.message.length === 0) {
        throw new TypeError('DAG source warning message must not be empty.');
      }
      const key = dagWarningKey(warning.dagId, warning.warningType);
      if (expected.has(key)) {
        throw new TypeError(`DAG source warning "${warning.dagId}" / "${warning.warningType}" is duplicated.`);
      }
      expected.set(key, warning);
    }

    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      if (this.databaseDialect === 'postgresql') {
        await sql`select pg_advisory_xact_lock(1835101542, 1730)`.execute(transaction);
      }
      let dagQuery = transaction
        .selectFrom('dags')
        .select(['dag_id', 'is_stale']);
      if (scope !== undefined) {
        dagQuery = scope.bundleName === undefined
          ? dagQuery.where('source_root', '=', scope.sourceRoot).where('bundle_name', 'is', null)
          : dagQuery.where('bundle_name', '=', scope.bundleName);
      }
      const dagRows = await dagQuery.execute();
      const activeDagIds = new Set(dagRows.filter((row) => row.is_stale === 0).map((row) => row.dag_id));
      for (const [key, warning] of expected) {
        if (!activeDagIds.has(warning.dagId)) {
          expected.delete(key);
        }
      }
      let existingQuery = transaction
        .selectFrom('dag_warning')
        .select(['dag_id', 'warning_type', 'message'])
        .where('warning_type', 'in', [...DAG_SOURCE_WARNING_TYPES]);
      if (scope !== undefined) {
        if (dagRows.length === 0) return;
        const scopedDags = transaction.selectFrom('dags').select('dag_id');
        existingQuery = existingQuery.where('dag_id', 'in', scope.bundleName === undefined
          ? scopedDags.where('source_root', '=', scope.sourceRoot).where('bundle_name', 'is', null)
          : scopedDags.where('bundle_name', '=', scope.bundleName));
      }
      const existingRows = await existingQuery.execute();
      const existing = new Map(existingRows.map((row) => [
        dagWarningKey(row.dag_id, row.warning_type),
        row,
      ]));
      for (const row of existingRows) {
        if (!expected.has(dagWarningKey(row.dag_id, row.warning_type))) {
          await transaction
            .deleteFrom('dag_warning')
            .where('dag_id', '=', row.dag_id)
            .where('warning_type', '=', row.warning_type)
            .execute();
        }
      }
      const timestamp = now.toISOString();
      for (const [key, warning] of expected) {
        const current = existing.get(key);
        if (current?.message === warning.message) {
          continue;
        }
        if (current === undefined) {
          await transaction
            .insertInto('dag_warning')
            .values({
              dag_id: warning.dagId,
              warning_type: warning.warningType,
              message: warning.message,
              timestamp,
            })
            .execute();
        } else {
          await transaction
            .updateTable('dag_warning')
            .set({ message: warning.message })
            .where('dag_id', '=', warning.dagId)
            .where('warning_type', '=', warning.warningType)
            .execute();
        }
      }
    });
  }

  async enqueueDagFileReparseRequest(
    bundleName: string,
    relativeFileloc: string,
    requestedAt = new Date(),
  ): Promise<void> {
    await this.enqueueDagFileReparseRequests(bundleName, [relativeFileloc], requestedAt);
  }

  async enqueueDagFileReparseRequests(
    bundleName: string, relativeFilelocs: readonly string[], requestedAt = new Date(),
  ): Promise<void> {
    validateNonEmptyString(bundleName, 'DAG bundle name', 250);
    const files = [...new Set(relativeFilelocs)];
    for (const file of files) validateRelativeDagFileloc(file);
    if (!(requestedAt instanceof Date) || Number.isNaN(requestedAt.getTime())) {
      throw new TypeError('DAG file reparse request time must be a valid Date.');
    }
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      for (let offset = 0; offset < files.length; offset += 100) {
        await transaction.insertInto('dag_file_reparse_requests')
          .values(files.slice(offset, offset + 100).map((file) => ({
            bundle_name: bundleName, relative_fileloc: file, requested_at: requestedAt.toISOString(),
          })))
          .onConflict((conflict) => conflict.columns(['bundle_name', 'relative_fileloc']).doNothing()).execute();
      }
    });
  }

  async listDagFileReparseRequests(bundleName: string): Promise<readonly DagFileReparseRequestRecord[]> {
    validateNonEmptyString(bundleName, 'DAG bundle name', 250);
    await this.initialize();
    const rows = await this.db
      .selectFrom('dag_file_reparse_requests')
      .selectAll()
      .where('bundle_name', '=', bundleName)
      .orderBy('requested_at')
      .orderBy('relative_fileloc')
      .execute();
    return Object.freeze(rows.map((row) => Object.freeze({
      bundleName: row.bundle_name,
      relativeFileloc: row.relative_fileloc,
      requestedAt: new Date(row.requested_at),
    })));
  }

  async deleteDagFileReparseRequests(bundleName: string, relativeFilelocs: readonly string[]): Promise<void> {
    validateNonEmptyString(bundleName, 'DAG bundle name', 250);
    const uniqueFilelocs = [...new Set(relativeFilelocs)];
    for (const relativeFileloc of uniqueFilelocs) {
      validateRelativeDagFileloc(relativeFileloc);
    }
    if (uniqueFilelocs.length === 0) {
      return;
    }
    await this.initialize();
    for (let index = 0; index < uniqueFilelocs.length; index += 500) {
      const filelocs = uniqueFilelocs.slice(index, index + 500);
      await this.db
        .deleteFrom('dag_file_reparse_requests')
        .where('bundle_name', '=', bundleName)
        .where('relative_fileloc', 'in', filelocs)
        .execute();
    }
  }

  async listDagVersions(
    dagId: string | null,
    options: DagVersionListOptions = {},
  ): Promise<MetadataPage<DagVersionRecord>> {
    if (dagId !== null && (typeof dagId !== 'string' || dagId.length === 0)) {
      throw new TypeError('DAG ID must not be empty.');
    }
    const { limit, offset } = normalizePageOptions(options);
    validateOptionalTagPattern(options.bundleNamePattern, 'bundleNamePattern');
    validateOptionalTagPattern(options.bundleNamePrefixPattern, 'bundleNamePrefixPattern');
    const orderBy = options.orderBy ?? ['id'];
    const allowedOrderFields = new Set(['id', 'dag_id', 'version_number', 'bundle_name', 'bundle_version', 'created_at']);
    if (orderBy.length === 0 || orderBy.some((field) => !allowedOrderFields.has(field.replace(/^-/, '')))) {
      throw new TypeError('DAG version sort fields are not supported.');
    }
    await this.initialize();
    let query = this.db.selectFrom('dag_versions').selectAll();
    if (options.visibleTeams !== undefined) {
      query = query.where(dagTeamVisibilityCondition('dag_versions.dag_id', options.visibleTeams, this.databaseDialect === 'sqlite'));
    }
    if (dagId !== null) {
      query = query.where('dag_id', '=', dagId);
    }
    if (options.bundleName !== undefined) {
      query = query.where('bundle_name', '=', options.bundleName);
    }
    if (options.versionNumber !== undefined) {
      if (!Number.isSafeInteger(options.versionNumber) || options.versionNumber < 1) {
        throw new RangeError('DAG version number must be a positive safe integer.');
      }
      query = query.where('version_number', '=', options.versionNumber);
    }
    if (options.bundleVersion !== undefined) {
      query = query.where('bundle_version', '=', options.bundleVersion);
    }
    const rows = await query.execute();
    const matching = rows
      .map(mapDagVersionRecord)
      .filter((version) =>
        matchesTagPattern(version.bundleName ?? '', options.bundleNamePattern, false) &&
        matchesTagPattern(version.bundleName ?? '', options.bundleNamePrefixPattern, true),
      );
    matching.sort((left, right) => compareOrderedValues(left, right, orderBy, {
      id: (version) => version.id,
      dag_id: (version) => version.dagId,
      version_number: (version) => version.versionNumber,
      bundle_name: (version) => version.bundleName ?? '',
      bundle_version: (version) => version.bundleVersion ?? '',
      created_at: (version) => version.createdAt.getTime(),
    }));
    return metadataPage(matching.slice(offset, offset + limit), matching.length);
  }

  async getDagVersion(dagId: string, versionNumber: number): Promise<DagVersionRecord | null> {
    if (typeof dagId !== 'string' || dagId.length === 0) {
      throw new TypeError('DAG ID must not be empty.');
    }
    if (!Number.isSafeInteger(versionNumber) || versionNumber < 1) {
      throw new RangeError('DAG version number must be a positive safe integer.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('dag_versions')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('version_number', '=', versionNumber)
      .executeTakeFirst();
    return row === undefined ? null : mapDagVersionRecord(row);
  }

  async getDagVersionById(dagId: string, versionId: string): Promise<DagVersionRecord | null> {
    await this.initialize();
    const row = await this.db.selectFrom('dag_versions').selectAll()
      .where('dag_id', '=', dagId).where('id', '=', versionId).executeTakeFirst();
    return row === undefined ? null : mapDagVersionRecord(row);
  }

  async getLatestDagVersions(dagIds: readonly string[]): Promise<ReadonlyMap<string, DagVersionRecord>> {
    const uniqueDagIds = [...new Set(dagIds)];
    for (const dagId of uniqueDagIds) {
      if (typeof dagId !== 'string' || dagId.length === 0) {
        throw new TypeError('DAG ID must not be empty.');
      }
    }
    await this.initialize();
    if (uniqueDagIds.length === 0) {
      return new Map();
    }
    const latest = new Map<string, DagVersionRecord>();
    for (let offset = 0; offset < uniqueDagIds.length; offset += 500) {
      const ids = uniqueDagIds.slice(offset, offset + 500);
      const rows = await this.db.selectFrom('dag_versions as version')
        .innerJoin((query) => query.selectFrom('dag_versions')
          .select('dag_id')
          .select((expression) => expression.fn.max('version_number').as('version_number'))
          .where('dag_id', 'in', ids)
          .groupBy('dag_id').as('latest'), (join) => join
          .onRef('version.dag_id', '=', 'latest.dag_id')
          .onRef('version.version_number', '=', 'latest.version_number'))
        .selectAll('version').execute();
      for (const row of rows) {
        const version = mapDagVersionRecord(row);
        latest.set(version.dagId, version);
      }
    }
    return latest;
  }

  async #listDagBundleSummaries(): Promise<readonly DagBundleRecord[]> {
    const registryRows = await this.db.selectFrom('dag_bundles').selectAll().execute();
    const registryByName = new Map(registryRows.map((row) => [row.name, row] as const));
    const importErrorRows = await this.db
      .selectFrom('dag_import_errors')
      .select(['bundle_name', 'bundle_version'])
      .execute();
    const importErrorCounts = new Map<string, number>();
    for (const row of importErrorRows) {
      const key = row.bundle_name + '\u0000' + row.bundle_version;
      importErrorCounts.set(key, (importErrorCounts.get(key) ?? 0) + 1);
    }
    const bundleRows = await this.db
      .selectFrom('dag_bundle_versions')
      .select(['bundle_name', 'bundle_version', 'created_at', 'last_refreshed'])
      .orderBy('bundle_name')
      .orderBy('last_refreshed', 'desc')
      .orderBy('created_at', 'desc')
      .execute();
    const dagRows = await this.db
      .selectFrom('dags')
      .select(['bundle_name'])
      .where('bundle_name', 'is not', null)
      .where('is_stale', '=', 0)
      .execute();
    const dagCounts = new Map<string, number>();
    for (const dag of dagRows) {
      if (dag.bundle_name !== null) {
        dagCounts.set(dag.bundle_name, (dagCounts.get(dag.bundle_name) ?? 0) + 1);
      }
    }
    const latestByName = new Map<string, DagBundleRecord>();
    for (const row of bundleRows) {
      if (latestByName.has(row.bundle_name)) {
        continue;
      }
      const dagCount = dagCounts.get(row.bundle_name) ?? 0;
      const registry = registryByName.get(row.bundle_name);
      const version = registry?.version ?? row.bundle_version;
      latestByName.set(row.bundle_name, Object.freeze({
        name: row.bundle_name,
        active: registry?.active === 1,
        version,
        lastRefreshed: new Date(registry?.last_refreshed ?? row.last_refreshed ?? row.created_at),
        bundleUrl: null,
        teamName: registry?.team_name ?? null,
        importErrorCount: version === null
          ? 0
          : importErrorCounts.get(row.bundle_name + '\u0000' + version) ?? 0,
        dagCount,
      }));
    }
    return Object.freeze([...latestByName.values()]);
  }

  async enqueueTaskWorkload(input: TaskWorkloadInput, createdAt = new Date()): Promise<TaskWorkloadRecord> {
    validateTaskWorkloadInput(input, createdAt);
    await this.initialize();
    await this.#cleanupExpiredStagedTaskWorkloadPayloadChunks(createdAt);
    const createdAtIso = createdAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const existing = await transaction.selectFrom('task_workloads').selectAll()
        .where('workload_id', '=', input.workloadId).executeTakeFirst();
      if (existing !== undefined) {
        const record = mapTaskWorkloadRecord(existing);
        if (!sameTaskWorkloadInput(record, input)) {
          throw new TaskWorkloadConflictError(input.workloadId);
        }
        return record;
      }
      await lockDagRunExecutionLease(transaction, input.dagId, input.runId, input.executionLease);
      const inserted = await transaction.insertInto('task_workloads')
        .values({
          workload_id: input.workloadId,
          dag_id: input.dagId,
          run_id: input.runId,
          task_id: encodeStoredTaskId(input.taskId, input.regionId, input.regionIndex),
          executor: input.executor ?? 'LocalExecutor',
          queue: input.queue ?? 'default',
          map_index: input.mapIndex,
          try_number: input.tryNumber,
          bundle_name: input.bundleName,
          bundle_version: input.bundleVersion,
          payload: input.payload,
          payload_upload_id: input.payloadUploadId ?? null,
          payload_chunk_count: input.payloadChunkCount ?? null,
          payload_sha256: input.payloadSha256 ?? null,
          state: 'queued',
          worker_id: null,
          lease_expires_at: null,
          result_payload: null,
          created_at: createdAtIso,
          updated_at: createdAtIso,
          finished_at: null,
        })
        .onConflict((conflict) => conflict.column('workload_id').doNothing())
        .returningAll().executeTakeFirst();
      if (inserted === undefined) {
        const concurrent = await transaction.selectFrom('task_workloads').selectAll()
          .where('workload_id', '=', input.workloadId).executeTakeFirstOrThrow();
        const record = mapTaskWorkloadRecord(concurrent);
        if (!sameTaskWorkloadInput(record, input)) {
          throw new TaskWorkloadConflictError(input.workloadId);
        }
        return record;
      }
      if (input.payloadUploadId !== undefined) {
        await transaction.updateTable('task_workload_payload_chunks')
          .set({ workload_id: input.workloadId })
          .where('workload_id', 'is', null)
          .where('upload_id', '=', input.payloadUploadId)
          .execute();
        if (!await taskWorkloadPayloadUploadExists(
          transaction,
          this.#sqliteDialect,
          input.workloadId,
          input.payloadUploadId,
          input.payloadChunkCount!,
          input.payloadSha256!,
        )) {
          throw new TypeError('Task workload input payload upload is incomplete or invalid.');
        }
      }
      return mapTaskWorkloadRecord(inserted);
    });
  }

  async getTaskWorkload(workloadId: string): Promise<TaskWorkloadRecord | null> {
    validateNonEmptyString(workloadId, 'Task workload identifier');
    await this.initialize();
    const row = await this.db
      .selectFrom('task_workloads')
      .selectAll()
      .where('workload_id', '=', workloadId)
      .executeTakeFirst();
    return row === undefined ? null : mapTaskWorkloadRecord(row);
  }

  async cancelTaskWorkload(workloadId: string, input?: TaskWorkloadInput): Promise<TaskWorkloadState | null> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    const now = new Date();
    const timestamp = now.toISOString();
    if (input !== undefined) {
      validateTaskWorkloadInput(input, now);
      if (input.workloadId !== workloadId) throw new TypeError('Task workload identifiers must match.');
    }
    await this.initialize();
    await this.#cleanupExpiredStagedTaskWorkloadPayloadChunks(now);
    return this.db.transaction().execute(async (transaction) => {
      if (input !== undefined) {
        // A matching workload can be cancelled after its run lease expires.
        await transaction.insertInto('task_workloads').values({
          workload_id: workloadId, dag_id: input.dagId, run_id: input.runId,
          task_id: encodeStoredTaskId(input.taskId, input.regionId, input.regionIndex),
          executor: input.executor ?? 'LocalExecutor', queue: input.queue ?? 'default',
          map_index: input.mapIndex, try_number: input.tryNumber, bundle_name: input.bundleName,
          bundle_version: input.bundleVersion, payload: input.payload, state: 'cancelled',
          payload_upload_id: input.payloadUploadId ?? null,
          payload_chunk_count: input.payloadChunkCount ?? null,
          payload_sha256: input.payloadSha256 ?? null,
          worker_id: null, lease_expires_at: null, result_payload: '',
          created_at: timestamp, updated_at: timestamp, finished_at: timestamp,
        }).onConflict((conflict) => conflict.column('workload_id').doNothing()).execute();
        const row = await transaction.selectFrom('task_workloads').selectAll()
          .where('workload_id', '=', workloadId).executeTakeFirstOrThrow();
        if (!sameTaskWorkloadInput(mapTaskWorkloadRecord(row), input)) {
          throw new TaskWorkloadConflictError(workloadId);
        }
      }
      const cancelled = await transaction.updateTable('task_workloads').set({
        state: 'cancelled', result_payload: '', worker_id: null, lease_expires_at: null,
        result_upload_id: null, result_chunk_count: null, result_payload_sha256: null,
        updated_at: timestamp, finished_at: timestamp,
      }).where('workload_id', '=', workloadId)
        .where((expression) => expression.or([
          expression('state', '=', 'queued'),
          expression.and([
            expression('state', 'in', ['running', 'cancelling']),
            expression.or([expression('lease_expires_at', 'is', null), expression('lease_expires_at', '<=', timestamp)]),
          ]),
        ])).executeTakeFirst();
      if (cancelled.numUpdatedRows > 0n) {
        await transaction.deleteFrom('task_workload_payload_chunks').where('workload_id', '=', workloadId).execute();
      }
      await transaction.updateTable('task_workloads').set({ state: 'cancelling', updated_at: timestamp })
        .where('workload_id', '=', workloadId).where('state', '=', 'running').execute();
      const current = await transaction.selectFrom('task_workloads').select('state')
        .where('workload_id', '=', workloadId).executeTakeFirst();
      return current === undefined ? null : current.state as TaskWorkloadState;
    });
  }

  async getActiveTaskWorkloadScope(
    workloadId: string,
    workerId: string,
    now = new Date(),
  ): Promise<TaskWorkloadExecutionScope | null> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Task workload check time must be a valid Date.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('task_workloads')
      .select(['dag_id', 'run_id', 'task_id', 'map_index', 'try_number'])
      .where('workload_id', '=', workloadId)
      .where('state', '=', 'running')
      .where('worker_id', '=', workerId)
      .where('lease_expires_at', '>', now.toISOString())
      .executeTakeFirst();
    return row === undefined
      ? null
      : Object.freeze({
        dagId: row.dag_id,
        runId: row.run_id,
        ...decodeStoredTaskId(row.task_id),
        mapIndex: row.map_index,
        tryNumber: row.try_number,
      });
  }

  async claimNextTaskWorkload(
    workerId: string,
    queue: string,
    now: Date,
    leaseExpiresAt: Date,
    executor = 'LocalExecutor',
  ): Promise<TaskWorkloadRecord | null> {
    validateTriggerClaim('task workload', workerId, now, leaseExpiresAt);
    validateNonEmptyString(queue, 'Task workload queue', 250);
    validateNonEmptyString(executor, 'Task workload executor', 250);
    await this.initialize();
    await this.#cleanupExpiredStagedTaskWorkloadPayloadChunks(now);
    const nowIso = now.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const candidate = await transaction
        .selectFrom('task_workloads')
        .select(['workload_id', 'payload_upload_id'])
        .where((expression) => expression.or([
          expression('state', '=', 'queued'),
          expression.and([
            expression('state', '=', 'running'),
            expression('lease_expires_at', '<=', nowIso),
          ]),
        ]))
        .where('queue', '=', queue)
        .where('executor', '=', executor)
        .orderBy('created_at')
        .orderBy('workload_id')
        .limit(1)
        .executeTakeFirst();
      if (candidate === undefined) {
        return null;
      }
      const claimed = await transaction
        .updateTable('task_workloads')
        .set({
          state: 'running',
          worker_id: workerId,
          lease_expires_at: leaseExpiresAt.toISOString(),
          result_payload: null,
          result_upload_id: null,
          result_chunk_count: null,
          result_payload_sha256: null,
          updated_at: nowIso,
        })
        .where('workload_id', '=', candidate.workload_id)
        .where('queue', '=', queue)
        .where('executor', '=', executor)
        .where((expression) => expression.or([
          expression('state', '=', 'queued'),
          expression.and([
            expression('state', '=', 'running'),
            expression('lease_expires_at', '<=', nowIso),
          ]),
        ]))
        .executeTakeFirst();
      if (claimed.numUpdatedRows === 0n) {
        return null;
      }
      let staleChunks = transaction.deleteFrom('task_workload_payload_chunks')
        .where('workload_id', '=', candidate.workload_id);
      staleChunks = candidate.payload_upload_id === null
        ? staleChunks
        : staleChunks.where('upload_id', '!=', candidate.payload_upload_id);
      await staleChunks.execute();
      const row = await transaction
        .selectFrom('task_workloads')
        .selectAll()
        .where('workload_id', '=', candidate.workload_id)
        .executeTakeFirst();
      return row === undefined ? null : mapTaskWorkloadRecord(row);
    });
  }

  async renewTaskWorkloadLease(
    workloadId: string,
    workerId: string,
    now: Date,
    leaseExpiresAt: Date,
  ): Promise<boolean> {
    validateTaskWorkloadLease(workloadId, workerId, now, leaseExpiresAt);
    await this.initialize();
    const result = await this.db
      .updateTable('task_workloads')
      .set({ lease_expires_at: leaseExpiresAt.toISOString(), updated_at: now.toISOString() })
      .where('workload_id', '=', workloadId)
      .where('state', 'in', ['running', 'cancelling'])
      .where('worker_id', '=', workerId)
      .where('lease_expires_at', '>', now.toISOString())
      .executeTakeFirst();
    return result.numUpdatedRows > 0n;
  }

  async saveTaskWorkloadPayloadChunk(
    workloadId: string,
    workerId: string,
    uploadId: string,
    chunkIndex: number,
    chunkCount: number,
    payloadSha256: string,
    payloadChunk: string,
    writtenAt = new Date(),
  ): Promise<TaskWorkloadPayloadChunkWriteResult> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    validateTaskWorkloadPayloadChunk(uploadId, chunkIndex, chunkCount, payloadSha256, payloadChunk);
    if (Number.isNaN(writtenAt.getTime())) {
      throw new TypeError('Task workload payload chunk time must be a valid Date.');
    }
    await this.initialize();
    const writtenAtIso = writtenAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const lease = await transaction
        .updateTable('task_workloads')
        .set({ updated_at: writtenAtIso })
        .where('workload_id', '=', workloadId)
        .where('state', '=', 'running')
        .where('worker_id', '=', workerId)
        .where('lease_expires_at', '>', writtenAtIso)
        .executeTakeFirst();
      if (lease.numUpdatedRows === 0n) return 'lease_inactive';

      const existingUpload = await transaction
        .selectFrom('task_workload_payload_chunks')
        .select(['workload_id', 'chunk_count', 'payload_sha256'])
        .where('upload_id', '=', uploadId)
        .limit(1)
        .executeTakeFirst();
      if (existingUpload !== undefined &&
          (existingUpload.workload_id !== workloadId || existingUpload.chunk_count !== chunkCount ||
            existingUpload.payload_sha256 !== payloadSha256)) {
        return 'conflict';
      }

      await transaction
        .insertInto('task_workload_payload_chunks')
        .values({
          workload_id: workloadId,
          upload_id: uploadId,
          chunk_index: chunkIndex,
          chunk_count: chunkCount,
          payload_sha256: payloadSha256,
          payload_chunk: payloadChunk,
          created_at: writtenAtIso,
        })
        .onConflict((conflict) => conflict.columns(['upload_id', 'chunk_index']).doNothing())
        .execute();
      const stored = await transaction
        .selectFrom('task_workload_payload_chunks')
        .select(['workload_id', 'chunk_count', 'payload_sha256', 'payload_chunk'])
        .where('upload_id', '=', uploadId)
        .where('chunk_index', '=', chunkIndex)
        .executeTakeFirst();
      return stored !== undefined && stored.workload_id === workloadId && stored.chunk_count === chunkCount &&
        stored.payload_sha256 === payloadSha256 && stored.payload_chunk === payloadChunk
        ? 'written'
        : 'conflict';
    });
  }

  async stageTaskWorkloadInputPayloadChunk(
    uploadId: string,
    chunkIndex: number,
    chunkCount: number,
    payloadSha256: string,
    payloadChunk: string,
    writtenAt = new Date(),
  ): Promise<'written' | 'conflict'> {
    validateTaskWorkloadPayloadChunk(uploadId, chunkIndex, chunkCount, payloadSha256, payloadChunk);
    if (Number.isNaN(writtenAt.getTime())) {
      throw new TypeError('Task workload payload chunk time must be a valid Date.');
    }
    await this.initialize();
    await this.#cleanupExpiredStagedTaskWorkloadPayloadChunks(writtenAt);
    const writtenAtIso = writtenAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const existingUpload = await transaction
        .selectFrom('task_workload_payload_chunks')
        .select(['workload_id', 'chunk_count', 'payload_sha256'])
        .where('upload_id', '=', uploadId)
        .limit(1)
        .executeTakeFirst();
      if (existingUpload !== undefined &&
          (existingUpload.workload_id !== null || existingUpload.chunk_count !== chunkCount ||
            existingUpload.payload_sha256 !== payloadSha256)) {
        return 'conflict';
      }
      await transaction
        .insertInto('task_workload_payload_chunks')
        .values({
          workload_id: null,
          upload_id: uploadId,
          chunk_index: chunkIndex,
          chunk_count: chunkCount,
          payload_sha256: payloadSha256,
          payload_chunk: payloadChunk,
          created_at: writtenAtIso,
        })
        .onConflict((conflict) => conflict.columns(['upload_id', 'chunk_index']).doNothing())
        .execute();
      const stored = await transaction
        .selectFrom('task_workload_payload_chunks')
        .select(['workload_id', 'chunk_count', 'payload_sha256', 'payload_chunk'])
        .where('upload_id', '=', uploadId)
        .where('chunk_index', '=', chunkIndex)
        .executeTakeFirst();
      return stored !== undefined && stored.workload_id === null && stored.chunk_count === chunkCount &&
        stored.payload_sha256 === payloadSha256 && stored.payload_chunk === payloadChunk
        ? 'written'
        : 'conflict';
    });
  }

  async getTaskWorkloadPayloadUpload(
    workloadId: string,
    workerId: string,
    uploadId: string,
    now = new Date(),
  ): Promise<string | null> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    validateExecutionPayloadUploadId(uploadId);
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Task workload payload check time must be a valid Date.');
    }
    await this.initialize();
    const rows = await this.db
      .selectFrom('task_workload_payload_chunks as chunk')
      .innerJoin('task_workloads as workload', 'workload.workload_id', 'chunk.workload_id')
      .select([
        'chunk.chunk_index as chunk_index',
        'chunk.chunk_count as chunk_count',
        'chunk.payload_sha256 as payload_sha256',
        'chunk.payload_chunk as payload_chunk',
      ])
      .where('chunk.workload_id', '=', workloadId)
      .where('chunk.upload_id', '=', uploadId)
      .where('workload.state', '=', 'running')
      .where('workload.worker_id', '=', workerId)
      .where('workload.lease_expires_at', '>', now.toISOString())
      .orderBy('chunk.chunk_index')
      .execute();
    if (!isCompleteTaskWorkloadPayloadUpload(rows)) return null;
    const payload = rows.map((row) => row.payload_chunk).join('');
    return executionPayloadSha256(payload) === rows[0]?.payload_sha256 ? payload : null;
  }

  async decodeTaskWorkloadPayloadUpload(
    workloadId: string,
    workerId: string,
    uploadId: string,
    now = new Date(),
  ): Promise<{ readonly value: unknown } | null> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    validateExecutionPayloadUploadId(uploadId);
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Task workload payload check time must be a valid Date.');
    }
    await this.initialize();
    const rows = this.db
      .selectFrom('task_workload_payload_chunks as chunk')
      .innerJoin('task_workloads as workload', 'workload.workload_id', 'chunk.workload_id')
      .select([
        'chunk.chunk_index as chunk_index',
        'chunk.chunk_count as chunk_count',
        'chunk.payload_sha256 as payload_sha256',
        'chunk.payload_chunk as payload_chunk',
      ])
      .where('chunk.workload_id', '=', workloadId)
      .where('chunk.upload_id', '=', uploadId)
      .where('workload.state', '=', 'running')
      .where('workload.worker_id', '=', workerId)
      .where('workload.lease_expires_at', '>', now.toISOString())
      .orderBy('chunk.chunk_index')
      .stream(1);
    const first = await rows.next();
    if (first.done) return null;
    const chunkCount = first.value.chunk_count;
    const payloadSha256 = first.value.payload_sha256;
    if (first.value.chunk_index !== 0 || !Number.isSafeInteger(chunkCount) || chunkCount < 1 ||
        !/^[0-9a-f]{64}$/.test(payloadSha256)) {
      await rows.return?.();
      return null;
    }
    const payloadChunks = async function* (): AsyncGenerator<string> {
      let row = first.value;
      let chunkIndex = 0;
      try {
        while (true) {
          if (row.chunk_index !== chunkIndex || row.chunk_count !== chunkCount ||
              row.payload_sha256 !== payloadSha256) {
            throw new TypeError('Task workload XCom payload chunks are inconsistent.');
          }
          yield row.payload_chunk;
          chunkIndex++;
          let next: Awaited<ReturnType<typeof rows.next>>;
          try {
            next = await rows.next();
          } catch (error) {
            throw new Error('Could not read task workload XCom payload chunks.', { cause: error });
          }
          if (next.done) break;
          row = next.value;
        }
      } finally {
        try {
          await rows.return?.();
        } catch (error) {
          throw new Error('Could not close the task workload XCom payload stream.', { cause: error });
        }
      }
    };
    try {
      return {
        value: await decodeExecutionPayloadChunkStream(payloadChunks(), chunkCount, payloadSha256),
      };
    } catch (error) {
      if (error instanceof TypeError) return null;
      throw error;
    }
  }

  async getTaskWorkloadResultChunk(
    workloadId: string,
    chunkIndex: number,
  ): Promise<TaskWorkloadResultChunk | null> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    if (!Number.isSafeInteger(chunkIndex) || chunkIndex < 0) {
      throw new RangeError('Task workload result chunk index must be a non-negative safe integer.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('task_workloads as workload')
      .innerJoin('task_workload_payload_chunks as chunk', (join) => join
        .onRef('chunk.workload_id', '=', 'workload.workload_id')
        .onRef('chunk.upload_id', '=', 'workload.result_upload_id'))
      .select([
        'chunk.chunk_index as chunk_index',
        'chunk.chunk_count as chunk_count',
        'chunk.payload_sha256 as payload_sha256',
        'chunk.payload_chunk as payload_chunk',
        'workload.result_chunk_count as result_chunk_count',
        'workload.result_payload_sha256 as result_payload_sha256',
      ])
      .where('workload.workload_id', '=', workloadId)
      .where('workload.state', 'in', ['succeeded', 'failed'])
      .where('chunk.chunk_index', '=', chunkIndex)
      .executeTakeFirst();
    if (row === undefined || row.result_chunk_count === null || row.result_payload_sha256 === null ||
        row.chunk_index !== chunkIndex || row.chunk_count !== row.result_chunk_count ||
        row.payload_sha256 !== row.result_payload_sha256) {
      return null;
    }
    return Object.freeze({
      chunkIndex: row.chunk_index,
      chunkCount: row.chunk_count,
      payloadSha256: row.payload_sha256,
      payloadChunk: row.payload_chunk,
    });
  }

  async getTaskWorkloadInputPayloadChunk(
    workloadId: string,
    workerId: string,
    chunkIndex: number,
    now = new Date(),
  ): Promise<TaskWorkloadResultChunk | null> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    if (!Number.isSafeInteger(chunkIndex) || chunkIndex < 0) {
      throw new RangeError('Task workload input chunk index must be a non-negative safe integer.');
    }
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Task workload input chunk check time must be a valid Date.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('task_workloads as workload')
      .innerJoin('task_workload_payload_chunks as chunk', (join) => join
        .onRef('chunk.workload_id', '=', 'workload.workload_id')
        .onRef('chunk.upload_id', '=', 'workload.payload_upload_id'))
      .select([
        'chunk.chunk_index as chunk_index',
        'chunk.chunk_count as chunk_count',
        'chunk.payload_sha256 as payload_sha256',
        'chunk.payload_chunk as payload_chunk',
        'workload.payload_chunk_count as payload_chunk_count',
        'workload.payload_sha256 as workload_payload_sha256',
      ])
      .where('workload.workload_id', '=', workloadId)
      .where('workload.state', '=', 'running')
      .where('workload.worker_id', '=', workerId)
      .where('workload.lease_expires_at', '>', now.toISOString())
      .where('chunk.chunk_index', '=', chunkIndex)
      .executeTakeFirst();
    if (row === undefined || row.payload_chunk_count === null || row.workload_payload_sha256 === null ||
        row.chunk_index !== chunkIndex || row.chunk_count !== row.payload_chunk_count ||
        row.payload_sha256 !== row.workload_payload_sha256) {
      return null;
    }
    return Object.freeze({
      chunkIndex: row.chunk_index,
      chunkCount: row.chunk_count,
      payloadSha256: row.payload_sha256,
      payloadChunk: row.payload_chunk,
    });
  }

  async finishTaskWorkload(
    workloadId: string,
    workerId: string,
    state: TaskWorkloadCompletionState,
    resultPayload: string | null,
    finishedAt = new Date(),
    resultUpload?: TaskWorkloadPayloadUploadReference,
  ): Promise<boolean> {
    return await this.finishTaskWorkloadWithState(workloadId, workerId, state, resultPayload, finishedAt, resultUpload) !== null;
  }

  async finishTaskWorkloadWithState(
    workloadId: string,
    workerId: string,
    state: TaskWorkloadCompletionState,
    resultPayload: string | null,
    finishedAt = new Date(),
    resultUpload?: TaskWorkloadPayloadUploadReference,
  ): Promise<TaskWorkloadCompletionState | null> {
    validateTaskWorkloadLease(workloadId, workerId, finishedAt, new Date(finishedAt.getTime() + 1));
    if (state === 'cancelled') {
      if (resultPayload !== '') throw new TypeError('Cancelled task workloads must have an empty result payload.');
      if (resultUpload !== undefined) throw new TypeError('Cancelled task workloads cannot have a result upload.');
    } else if (resultUpload === undefined) {
      if (typeof resultPayload !== 'string' || resultPayload.length === 0) {
        throw new TypeError('Task workload result payload must not be empty.');
      }
    } else {
      if (resultPayload !== null) throw new TypeError('Chunked task workload results cannot include an inline payload.');
      validateTaskWorkloadPayloadUploadReference(resultUpload);
    }
    await this.initialize();
    const finishedAtIso = finishedAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      // Cancellation can change the state between the read and the update.
      for (let attempt = 0; attempt < 2; attempt++) {
        const workload = await transaction
          .selectFrom('task_workloads')
          .select([
            'state', 'result_payload', 'result_upload_id', 'result_chunk_count', 'result_payload_sha256',
            'worker_id', 'lease_expires_at',
          ])
          .where('workload_id', '=', workloadId)
          .executeTakeFirst();
        if (workload === undefined) return null;
        if (workload.state === 'cancelled') return state === 'cancelled' ? 'cancelled' : null;
        if (workload.state === 'succeeded' || workload.state === 'failed') {
          return workload.state === state && workload.result_payload === resultPayload &&
            workload.result_upload_id === (resultUpload?.uploadId ?? null) &&
            workload.result_chunk_count === (resultUpload?.chunkCount ?? null) &&
            workload.result_payload_sha256 === (resultUpload?.payloadSha256 ?? null) ? workload.state : null;
        }
        if (
          (workload.state !== 'running' && workload.state !== 'cancelling') ||
          workload.worker_id !== workerId ||
          workload.lease_expires_at === null ||
          workload.lease_expires_at <= finishedAtIso ||
          (state === 'cancelled' && workload.state !== 'cancelling')
        ) {
          return null;
        }
        if (workload.state !== 'cancelling' && resultUpload !== undefined && !await taskWorkloadPayloadUploadExists(
          transaction,
          this.#sqliteDialect,
          workloadId,
          resultUpload.uploadId,
          resultUpload.chunkCount,
          resultUpload.payloadSha256,
        )) {
          continue;
        }
        const finalState = workload.state === 'cancelling' ? 'cancelled' : state;
        const result = await transaction
          .updateTable('task_workloads')
          .set({
            state: finalState,
            result_payload: finalState === 'cancelled' ? '' : resultPayload,
            result_upload_id: finalState === 'cancelled' ? null : resultUpload?.uploadId ?? null,
            result_chunk_count: finalState === 'cancelled' ? null : resultUpload?.chunkCount ?? null,
            result_payload_sha256: finalState === 'cancelled' ? null : resultUpload?.payloadSha256 ?? null,
            worker_id: null,
            lease_expires_at: null,
            updated_at: finishedAtIso,
            finished_at: finishedAtIso,
          })
          .where('workload_id', '=', workloadId)
          .where('state', '=', workload.state)
          .where('worker_id', '=', workerId)
          .where('lease_expires_at', '>', finishedAtIso)
          .executeTakeFirst();
        if (result.numUpdatedRows > 0n) {
          if (finalState === 'cancelled' || resultUpload === undefined) {
            await transaction.deleteFrom('task_workload_payload_chunks')
              .where('workload_id', '=', workloadId)
              .execute();
          } else {
            await transaction.deleteFrom('task_workload_payload_chunks')
              .where('workload_id', '=', workloadId)
              .where('upload_id', '!=', resultUpload.uploadId)
              .execute();
          }
          return finalState;
        }
      }
      const completed = await transaction
        .selectFrom('task_workloads')
        .select(['state', 'result_payload', 'result_upload_id', 'result_chunk_count', 'result_payload_sha256'])
        .where('workload_id', '=', workloadId)
        .executeTakeFirst();
      if (completed?.state === 'cancelled') return state === 'cancelled' ? 'cancelled' : null;
      if (completed !== undefined && (completed.state === 'succeeded' || completed.state === 'failed') &&
          completed.state === state && completed.result_payload === resultPayload &&
          completed.result_upload_id === (resultUpload?.uploadId ?? null) &&
          completed.result_chunk_count === (resultUpload?.chunkCount ?? null) &&
          completed.result_payload_sha256 === (resultUpload?.payloadSha256 ?? null)) {
        return completed.state;
      }
      return null;
    });
  }

  async releaseTaskWorkloadLease(workloadId: string, workerId: string, now = new Date()): Promise<boolean> {
    validateTaskWorkloadLease(workloadId, workerId, now, new Date(now.getTime() + 1));
    await this.initialize();
    const timestamp = now.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const result = await transaction.updateTable('task_workloads').set({
        state: sql`case when state = 'cancelling' then 'cancelled' else 'queued' end`,
        result_payload: sql`case when state = 'cancelling' then '' else null end`,
        result_upload_id: null,
        result_chunk_count: null,
        result_payload_sha256: null,
        finished_at: sql`case when state = 'cancelling' then ${timestamp} else null end`,
        worker_id: null, lease_expires_at: null, updated_at: timestamp,
      }).where('workload_id', '=', workloadId).where('worker_id', '=', workerId)
        .where('state', 'in', ['running', 'cancelling']).where('lease_expires_at', '>', timestamp)
        .returning(['state', 'payload_upload_id']).executeTakeFirst();
      if (result === undefined) return false;
      let chunksToDelete = transaction.deleteFrom('task_workload_payload_chunks')
        .where('workload_id', '=', workloadId);
      chunksToDelete = result.state === 'cancelled' || result.payload_upload_id === null
        ? chunksToDelete
        : chunksToDelete.where('upload_id', '!=', result.payload_upload_id);
      await chunksToDelete.execute();
      return true;
    });
  }

  async clearDagRunToLatestVersion(
    dagId: string,
    runId: string,
    latestTasks: readonly TaskDefinition[],
    clearedAt = new Date(),
  ): Promise<DagRunClearLatestResult> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    if (!(clearedAt instanceof Date) || Number.isNaN(clearedAt.getTime())) {
      throw new TypeError('DAG run clear time must be a valid Date.');
    }
    const taskIds = new Set<string>();
    for (const task of latestTasks) {
      validateNonEmptyString(task.taskId, 'Task identifier', 250);
      if (taskIds.has(task.taskId)) {
        throw new TypeError('Latest DAG task identifiers must be unique.');
      }
      if (!Number.isSafeInteger(task.retries) || task.retries < 0 ||
          !Number.isSafeInteger(task.poolSlots) || task.poolSlots < 1) {
        throw new RangeError('Latest DAG task retry and pool settings are invalid.');
      }
      taskIds.add(task.taskId);
    }
    await this.initialize();
    const timestamp = clearedAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForScheduling(transaction, dagId))) return 'not_found';
      const run = await transaction
        .selectFrom('dag_runs')
        .selectAll()
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .executeTakeFirst();
      if (run === undefined) {
        return 'not_found';
      }
      const latestVersion = await getCurrentDagBundleVersion(transaction, dagId);
      if (latestVersion?.dagVersionId == null) return 'conflict';
      const storedVersion = await transaction.selectFrom('dag_versions').select('version_data_json')
        .where('dag_id', '=', dagId).where('id', '=', latestVersion.dagVersionId).executeTakeFirst();
      if (storedVersion === undefined) return 'conflict';
      const storedTasks = parseJson<DAGDefinition>(storedVersion.version_data_json, 'DAG version data').tasks;
      if (!isDeepStrictEqual(JSON.parse(JSON.stringify(latestTasks)), storedTasks)) return 'conflict';
      const currentTasks = await transaction
        .selectFrom('task_instances').where('is_current', '=', 1)
        .select('task_id')
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .execute();
      const existingTaskIds = new Set(currentTasks.map((instance) => decodeStoredTaskId(instance.task_id).taskId));
      const newTasks = storedTasks.filter((task) => !existingTaskIds.has(task.taskId));
      if (newTasks.length === 0) {
        return 'unchanged';
      }
      if (run.state === 'running') {
        return 'conflict';
      }
      const activeWorkload = await transaction
        .selectFrom('task_workloads')
        .select('workload_id')
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .where('state', 'in', ['queued', 'running', 'cancelling'])
        .executeTakeFirst();
      if (activeWorkload !== undefined) {
        return 'conflict';
      }
      const nextState = run.state === 'success' || run.state === 'failed' ? 'queued' : run.state;
      let runUpdate = transaction
        .updateTable('dag_runs')
        .set({
          created_dag_version_id: latestVersion.dagVersionId,
          execution_dag_version_id: null,
          deadline_planned: nextState !== 'queued' &&
            (run.execution_dag_version_id ?? run.created_dag_version_id) === latestVersion.dagVersionId
            ? run.deadline_planned : 0,
          bundle_name: latestVersion.bundleName,
          bundle_version: latestVersion.bundleVersioningDisabled ? null : latestVersion.bundleVersion,
          bundle_versioning_disabled: latestVersion.bundleVersioningDisabled ? 1 : 0,
          state: nextState,
          end_date: nextState === 'queued' ? null : run.end_date,
        })
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .where('state', '=', run.state);
      runUpdate = run.created_dag_version_id === null
        ? runUpdate.where('created_dag_version_id', 'is', null)
        : runUpdate.where('created_dag_version_id', '=', run.created_dag_version_id);
      const updated = await runUpdate.executeTakeFirst();
      if (updated.numUpdatedRows === 0n) {
        return 'conflict';
      }
      await transaction
        .updateTable('task_instances').where('is_current', '=', 1)
        .set({ dag_version_id: latestVersion.dagVersionId, updated_at: timestamp })
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .execute();

      const schedulableTasks = newTasks.filter((task) =>
        task.mappingInputs.length === 0 && task.mappedGroupId == null && task.loopGroupId == null,
      );
      if (schedulableTasks.length > 0) {
        const defaultPoolName = await getDefaultTaskPoolForDagInTransaction(transaction, dagId);
        const resolveExecutor = await getStoredTaskExecutorResolver(transaction, dagId);
        await transaction
          .insertInto('task_instances')
          .values(schedulableTasks.map((task) => ({
            dag_id: dagId,
            run_id: runId,
            task_id: encodeStoredTaskId(task.taskId, null, null),
            map_index: -1,
            dag_version_id: latestVersion.dagVersionId,
            state: 'none' as const,
            try_number: 0,
            max_tries: task.retries + 1,
            next_run_at: null,
            reschedule_count: 0,
            reschedule_started_at: null,
            retry_reason: null,
            start_date: null,
            end_date: null,
            updated_at: timestamp,
            duration_ms: null,
            result_json: null,
            error_json: null,
            note: null,
            executor: resolveExecutor(task.executor ?? null),
            queue: task.queue ?? 'default',
            pool_name: isDefaultTaskPool(task) ? defaultPoolName : task.pool,
            pool_slots: task.poolSlots,
          })))
          .execute();
      }
      if (nextState !== run.state) {
        await insertDagRunEvent(transaction, Object.freeze({
          type: 'dag_run_state',
          dagId,
          runId,
          state: nextState,
          timestamp: clearedAt,
        }));
      }
      return 'cleared';
    });
  }

  async clearDagRunPartitionFields(
    dagId: string,
    runIds: readonly string[],
    clearedAt = new Date(),
  ): Promise<number> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    if (!(clearedAt instanceof Date) || Number.isNaN(clearedAt.getTime())) {
      throw new TypeError('DAG run partition clear time must be a valid Date.');
    }
    const uniqueRunIds = [...new Set(runIds)];
    for (const runId of uniqueRunIds) {
      validateNonEmptyString(runId, 'DAG run identifier', 250);
    }
    if (uniqueRunIds.length === 0) {
      return 0;
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForScheduling(transaction, dagId))) return 0;
      let cleared = 0;
      for (const runId of uniqueRunIds) {
        const result = await transaction
          .updateTable('dag_runs')
          .set({ partition_key: null, partition_date: null })
          .where('dag_id', '=', dagId)
          .where('run_id', '=', runId)
          .where((expression) => expression.or([
            expression('partition_key', 'is not', null),
            expression('partition_date', 'is not', null),
          ]))
          .executeTakeFirst();
        cleared += Number(result.numUpdatedRows);
      }
      if (cleared > 0) await clearDagSchedulePreview(transaction, dagId);
      return cleared;
    });
  }

  async clearTaskInstances(
    targets: readonly TaskInstanceClearTarget[],
    options: {
      readonly resetDagRuns?: boolean;
      readonly clearedAt?: Date;
      readonly note?: string;
      readonly keepTaskState?: boolean;
      readonly includeLaterLoopIterations?: boolean;
      readonly runOnLatestVersion?: boolean;
    } = {},
  ): Promise<TaskInstanceClearResult> {
    return await this.#clearTaskInstances(targets, options);
  }

  async resetDagRunForTrigger(
    dagId: string, runId: string, parent: TriggerDagRunParent, failWhenDagIsPaused = false,
  ): Promise<boolean> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const now = new Date();
      const timestamp = now.toISOString();
      const existing = await transaction.selectFrom('dag_runs').select('run_id')
        .where('dag_id', '=', dagId).where('run_id', '=', runId).executeTakeFirst();
      if (existing === undefined) return false;

      const fenceTarget = async (): Promise<void> => {
        await transaction.insertInto('dag_run_execution_leases').values({
          dag_id: dagId, run_id: runId, token: randomUUID(), expires_at: new Date(0).toISOString(),
        }).onConflict((conflict) => conflict.columns(['dag_id', 'run_id'])
          .doUpdateSet({ expires_at: new Date(0).toISOString() })).execute();
      };
      const targetKey = JSON.stringify([dagId, runId]);
      const parentKey = JSON.stringify([parent.dagId, parent.runId]);
      if (targetKey < parentKey) await fenceTarget();
      await lockTriggerDagRunParent(transaction, parent);
      if (targetKey >= parentKey) await fenceTarget();
      if (!(await lockDagForScheduling(transaction, dagId))) return false;
      if (failWhenDagIsPaused) await assertTriggerDagUnpaused(transaction, dagId);
      const run = await transaction.selectFrom('dag_runs').selectAll()
        .where('dag_id', '=', dagId).where('run_id', '=', runId).executeTakeFirst();
      if (run === undefined) return false;
      const dag = await transaction.selectFrom('dags').select('definition_json')
        .where('dag_id', '=', dagId).executeTakeFirstOrThrow();
      const latestDefinition = parseJson<DAGDefinition>(dag.definition_json, 'DAG definition');
      const runOnLatestVersion = latestDefinition.rerunWithLatestVersion ??
        getAirflowConfigBoolean('core', 'rerun_with_latest_version') ?? false;
      const versionId = run.execution_dag_version_id ?? run.created_dag_version_id;
      const version = !runOnLatestVersion && !run.bundle_versioning_disabled && versionId !== null
        ? await transaction.selectFrom('dag_versions').select('version_data_json')
          .where('dag_id', '=', dagId).where('id', '=', versionId).executeTakeFirst()
        : undefined;
      const definition = version === undefined ? latestDefinition
        : parseJson<DAGDefinition>(version.version_data_json, 'DAG version data');

      await requestDagRunWorkloadCancellation(transaction, dagId, runId);
      const active = await transaction.selectFrom('task_instances').where('is_current', '=', 1).selectAll()
        .where('dag_id', '=', dagId).where('run_id', '=', runId)
        .where('state', 'in', ['running', 'queued', 'restarting']).execute();
      for (const row of active) {
        if (row.state === 'running') {
          const instance = mapTaskInstance(row);
          const event = Object.freeze({
            type: 'task_instance_state' as const, dagId, runId, taskId: instance.taskId,
            state: 'restarting' as const, tryNumber: row.try_number, timestamp: now, error: null,
          });
          await upsertTaskInstanceAttempt(transaction, instance, event, row.dag_version_id, versionId);
          await insertTaskInstanceEvent(transaction, {
            dagId, runId, taskId: row.task_id, mapIndex: row.map_index, state: 'restarting',
            tryNumber: row.try_number, timestamp, errorJson: null,
          });
        }
        await transaction.updateTable('task_instances').where('is_current', '=', 1)
          .set({ state: 'none', updated_at: timestamp })
          .where('dag_id', '=', dagId).where('run_id', '=', runId)
          .where('task_id', '=', row.task_id).where('map_index', '=', row.map_index)
          .where('state', '=', row.state).where('try_number', '=', row.try_number).execute();
      }
      await transaction.updateTable('dag_runs').set({ state: 'queued', end_date: null, deadline_planned: 0 })
        .where('dag_id', '=', dagId).where('run_id', '=', runId).execute();
      if (run.state !== 'queued') {
        await insertDagRunEvent(transaction, { type: 'dag_run_state', dagId, runId, state: 'queued', timestamp: now });
      }
      const rows = await transaction.selectFrom('task_instances').where('is_current', '=', 1).selectAll()
        .where('dag_id', '=', dagId).where('run_id', '=', runId).execute();
      const targets = rows.map((row) => createTaskInstanceClearTarget(mapTaskInstance(row), definition, runOnLatestVersion));
      const cleared = await this.#clearTaskInstances(targets, {
        resetDagRuns: true, keepTaskState: true, includeLaterLoopIterations: true,
        runOnLatestVersion, clearedAt: now,
      }, transaction, true);
      if (cleared.state !== 'cleared') throw new Error('The DAG run changed while it was being reset.');
      await lockTaskSlotScheduling(transaction);
      await transaction.deleteFrom('task_slot_claims').where('dag_id', '=', dagId).where('run_id', '=', runId).execute();
      return true;
    });
  }

  async #clearTaskInstances(
    targets: readonly TaskInstanceClearTarget[],
    options: NonNullable<Parameters<MetadataStore['clearTaskInstances']>[1]>,
    existingTransaction?: Transaction<MetadataDatabase>,
    fencedRunReset = false,
  ): Promise<TaskInstanceClearResult> {
    if (targets.length === 0) {
      return Object.freeze({ state: 'cleared', taskInstances: Object.freeze([]) });
    }
    const clearedAt = options.clearedAt ?? new Date();
    if (!(clearedAt instanceof Date) || Number.isNaN(clearedAt.getTime())) {
      throw new TypeError('Task clear time must be a valid Date.');
    }
    if (options.note !== undefined && [...options.note].length > 1000) {
      throw new RangeError('Task instance notes must be at most 1000 characters.');
    }
    if (options.runOnLatestVersion !== undefined && typeof options.runOnLatestVersion !== 'boolean') {
      throw new TypeError('Task clear runOnLatestVersion must be a boolean.');
    }
    const uniqueTargets = new Map<string, TaskInstanceClearTarget>();
    for (const target of targets) {
      validateNonEmptyString(target.dagId, 'DAG identifier', 250);
      validateNonEmptyString(target.runId, 'DAG run identifier', 250);
      validateNonEmptyString(target.taskId, 'Task identifier', 250);
      encodeStoredTaskId(target.taskId, target.regionId ?? null, target.regionIndex ?? null);
      if (target.loopGroupId != null) {
        validateNonEmptyString(target.loopGroupId, 'Task loop group identifier', 250);
      }
      for (const loopTaskId of target.loopTaskIds ?? []) {
        validateNonEmptyString(loopTaskId, 'Task identifier', 250);
      }
      if (!Number.isSafeInteger(target.mapIndex) || target.mapIndex < -1) {
        throw new RangeError('Task clear map index must be a safe integer greater than or equal to -1.');
      }
      if (!Number.isSafeInteger(target.maxTries) || target.maxTries < 1) {
        throw new RangeError('Task clear maxTries must be a positive safe integer.');
      }
      if (target.runOnLatestVersion !== undefined && typeof target.runOnLatestVersion !== 'boolean') {
        throw new TypeError('Task clear runOnLatestVersion must be a boolean.');
      }
      if (target.expectedTryNumber !== undefined &&
          (!Number.isSafeInteger(target.expectedTryNumber) || target.expectedTryNumber < 0)) {
        throw new RangeError('Task clear expected try number must be a non-negative safe integer.');
      }
      uniqueTargets.set(taskInstanceIdentity(target), target);
    }
    await this.initialize();
    const timestamp = clearedAt.toISOString();
    try {
      const clear = async (transaction: Transaction<MetadataDatabase>): Promise<TaskInstanceClearResult> => {
      const runKeys = new Map<string, { dagId: string; runId: string }>();
      for (const target of uniqueTargets.values()) {
        runKeys.set(dagRunIdentity(target.dagId, target.runId), { dagId: target.dagId, runId: target.runId });
      }
      const dagIds = [...new Set([...runKeys.values()].map((run) => run.dagId))].sort();
      for (const dagId of dagIds) {
        if (!(await lockDagForScheduling(transaction, dagId))) {
          return Object.freeze({ state: 'not_found', taskInstances: Object.freeze([]) });
        }
      }
      const runs = new Map<string, Selectable<MetadataDatabase['dag_runs']>>();
      for (const key of runKeys.values()) {
        const row = await transaction
          .selectFrom('dag_runs')
          .selectAll()
          .where('dag_id', '=', key.dagId)
          .where('run_id', '=', key.runId)
          .executeTakeFirst();
        if (row === undefined) {
          return Object.freeze({ state: 'not_found', taskInstances: Object.freeze([]) });
        }
        runs.set(dagRunIdentity(key.dagId, key.runId), row);
      }

      const rows: Selectable<MetadataDatabase['task_instances']>[] = [];
      for (const target of uniqueTargets.values()) {
        const row = await transaction
          .selectFrom('task_instances').where('is_current', '=', 1)
          .selectAll()
          .where('dag_id', '=', target.dagId)
          .where('run_id', '=', target.runId)
          .where('task_id', '=', encodeStoredTaskId(target.taskId, target.regionId, target.regionIndex))
          .where('map_index', '=', target.mapIndex)
          .executeTakeFirst();
        if (row !== undefined) {
          rows.push(row);
        }
      }
      const instances = Object.freeze(rows.map(mapTaskInstance));
      const rowsByIdentity = new Map(rows.map((row) => [taskInstanceIdentity({
        dagId: row.dag_id,
        runId: row.run_id,
        ...decodeStoredTaskId(row.task_id),
        mapIndex: row.map_index,
      }), row]));
      const hasStaleSelection = [...uniqueTargets].some(([identity, target]) => {
        const row = rowsByIdentity.get(identity);
        return row === undefined ||
          (target.expectedTryNumber !== undefined && row.try_number !== target.expectedTryNumber) ||
          (target.expectedState !== undefined && row.state !== target.expectedState);
      });
      if (hasStaleSelection) {
        return Object.freeze({ state: 'conflict', taskInstances: instances });
      }
      if (rows.length === 0) {
        return Object.freeze({ state: 'cleared', taskInstances: instances });
      }

      const restartTargets = new Map<string, TaskInstanceClearTarget>();
      if (options.includeLaterLoopIterations === true) {
        for (const target of uniqueTargets.values()) {
          if (target.loopGroupId == null || target.regionId == null || target.regionIndex == null ||
              target.taskId !== target.loopGateTaskId || (target.loopTaskIds?.length ?? 0) === 0) continue;
          const key = JSON.stringify([target.dagId, target.runId, target.loopGroupId]);
          const previous = restartTargets.get(key);
          if (previous === undefined || target.regionIndex < (previous.regionIndex ?? Infinity)) {
            restartTargets.set(key, target);
          }
        }
      }
      const laterRows: Selectable<MetadataDatabase['task_instances']>[] = [];
      if (restartTargets.size > 0) {
        for (const runKey of runKeys.values()) {
          const runRows = await transaction
            .selectFrom('task_instances').where('is_current', '=', 1)
            .selectAll()
            .where('dag_id', '=', runKey.dagId)
            .where('run_id', '=', runKey.runId)
            .execute();
          laterRows.push(...runRows.filter((row) => {
            const identity = decodeStoredTaskId(row.task_id);
            const regionIndex = identity.regionIndex;
            return regionIndex !== null &&
              [...restartTargets.values()].some((target) =>
              target.dagId === row.dag_id && target.runId === row.run_id &&
              target.loopGroupId != null && target.loopTaskIds?.includes(identity.taskId) === true &&
              target.regionIndex != null && regionIndex > target.regionIndex);
          }));
        }
      }
      const uniqueLaterRows = [...new Map(laterRows.map((row) => [JSON.stringify([
        row.dag_id, row.run_id, row.task_id, row.map_index,
      ]), row])).values()];
      if (uniqueLaterRows.some((row) => row.state === 'running' || row.state === 'restarting')) {
        return Object.freeze({ state: 'conflict', taskInstances: instances });
      }
      const supersededIdentities = new Set(uniqueLaterRows.map((row) => taskInstanceIdentity({
        dagId: row.dag_id, runId: row.run_id, ...decodeStoredTaskId(row.task_id), mapIndex: row.map_index,
      })));

      const currentVersionsByDag = new Map<string, Awaited<ReturnType<typeof getCurrentDagBundleVersion>>>();
      const latestByRun = new Map<string, boolean>();
      for (const target of uniqueTargets.values()) {
        const key = dagRunIdentity(target.dagId, target.runId);
        const latest = target.runOnLatestVersion ?? options.runOnLatestVersion ?? false;
        if (latestByRun.has(key) && latestByRun.get(key) !== latest) {
          throw new TypeError('Task clear version selection must be consistent within a DAG run.');
        }
        latestByRun.set(key, latest);
      }
      const pinRunsToLatestVersion = async (): Promise<void> => {
        for (const run of runs.values()) {
          const runOnLatestVersion = latestByRun.get(dagRunIdentity(run.dag_id, run.run_id)) === true;
          if (!runOnLatestVersion && run.bundle_versioning_disabled !== 1 &&
              run.created_dag_version_id !== null) {
            continue;
          }
          let currentVersion = currentVersionsByDag.get(run.dag_id);
          if (currentVersion === undefined) {
            currentVersion = await getCurrentDagBundleVersion(transaction, run.dag_id);
            currentVersionsByDag.set(run.dag_id, currentVersion);
          }
          if (currentVersion === null) {
            continue;
          }
          const bundleVersion = currentVersion.bundleVersioningDisabled ? null : currentVersion.bundleVersion;
          const keepUnversioned = run.bundle_versioning_disabled === 1 && !runOnLatestVersion;
          if (run.created_dag_version_id !== currentVersion.dagVersionId || run.execution_dag_version_id !== null ||
              run.bundle_name !== currentVersion.bundleName || run.bundle_version !== bundleVersion ||
              run.bundle_versioning_disabled !== Number(currentVersion.bundleVersioningDisabled) || keepUnversioned) {
            let update = transaction
              .updateTable('dag_runs')
              .set(keepUnversioned ? {
                execution_dag_version_id: currentVersion.dagVersionId,
                deadline_planned: (run.execution_dag_version_id ?? run.created_dag_version_id) === currentVersion.dagVersionId
                  ? run.deadline_planned : 0,
              } : {
                created_dag_version_id: currentVersion.dagVersionId,
                execution_dag_version_id: null,
                deadline_planned: (run.execution_dag_version_id ?? run.created_dag_version_id) === currentVersion.dagVersionId
                  ? run.deadline_planned : 0,
                bundle_name: currentVersion.bundleName,
                bundle_version: bundleVersion,
                bundle_versioning_disabled: currentVersion.bundleVersioningDisabled ? 1 : 0,
              })
              .where('dag_id', '=', run.dag_id)
              .where('run_id', '=', run.run_id)
              .where('state', '=', run.state);
            update = run.created_dag_version_id === null
              ? update.where('created_dag_version_id', 'is', null)
              : update.where('created_dag_version_id', '=', run.created_dag_version_id);
            const updated = await update.executeTakeFirst();
            if (updated.numUpdatedRows === 0n) {
              throw new TaskInstanceClearConflictError(instances);
            }
          }
          for (const row of rows) {
            if (row.dag_id !== run.dag_id || row.run_id !== run.run_id) {
              continue;
            }
            const updated = await transaction
              .updateTable('task_instances').where('is_current', '=', 1)
              .set({ dag_version_id: currentVersion.dagVersionId, updated_at: clearedAt.toISOString() })
              .where('dag_id', '=', row.dag_id)
              .where('run_id', '=', row.run_id)
              .where('task_id', '=', row.task_id)
              .where('map_index', '=', row.map_index)
              .where('try_number', '=', row.try_number)
              .where('state', '=', row.state)
              .executeTakeFirst();
            if (updated.numUpdatedRows === 0n) {
              throw new TaskInstanceClearConflictError(instances);
            }
            row.dag_version_id = currentVersion.dagVersionId;
          }
        }
      };

      const runningRuns = [...runs.values()].filter((run) => run.state === 'running');
      if (runningRuns.length > 0) {
        if (uniqueLaterRows.length > 0 || options.resetDagRuns === false || runningRuns.length !== runs.size || rows.some((row) => {
          const run = runs.get(dagRunIdentity(row.dag_id, row.run_id));
          return run?.state === 'running' && row.state !== 'running' && row.state !== 'queued';
        })) {
          return Object.freeze({ state: 'conflict', taskInstances: instances });
        }
        const workloadUpdates: Array<{ workloadId: string; state: TaskWorkloadState }> = [];
        for (const row of rows) {
          const workload = await transaction
            .selectFrom('task_workloads')
            .select(['workload_id', 'state', 'lease_expires_at'])
            .where('dag_id', '=', row.dag_id)
            .where('run_id', '=', row.run_id)
            .where('task_id', '=', row.task_id)
            .where('map_index', '=', row.map_index)
            .where('try_number', '=', row.try_number)
            .where('state', 'in', ['queued', 'running', 'cancelling'])
            .orderBy('created_at', 'desc')
            .executeTakeFirst();
          if (workload === undefined ||
              ((workload.state === 'running' || workload.state === 'cancelling') &&
                (workload.lease_expires_at === null || workload.lease_expires_at <= timestamp))) {
            return Object.freeze({ state: 'conflict', taskInstances: instances });
          }
          workloadUpdates.push({ workloadId: workload.workload_id, state: workload.state });
        }
        for (const workload of workloadUpdates) {
          if (workload.state === 'queued') {
            const cancelled = await transaction
              .updateTable('task_workloads')
              .set({
                state: 'cancelled',
                result_payload: '',
                result_upload_id: null,
                result_chunk_count: null,
                result_payload_sha256: null,
                worker_id: null,
                lease_expires_at: null,
                updated_at: timestamp,
                finished_at: timestamp,
              })
              .where('workload_id', '=', workload.workloadId)
              .where('state', '=', 'queued')
              .executeTakeFirst();
            if (cancelled.numUpdatedRows === 0n) {
              throw new TaskInstanceClearConflictError(instances);
            }
            await transaction.deleteFrom('task_workload_payload_chunks')
              .where('workload_id', '=', workload.workloadId)
              .execute();
          } else if (workload.state === 'running') {
            const cancelling = await transaction
              .updateTable('task_workloads')
              .set({ state: 'cancelling', updated_at: timestamp })
              .where('workload_id', '=', workload.workloadId)
              .where('state', '=', 'running')
              .where('lease_expires_at', '>', timestamp)
              .executeTakeFirst();
            if (cancelling.numUpdatedRows === 0n) {
              throw new TaskInstanceClearConflictError(instances);
            }
          }
        }
        await pinRunsToLatestVersion();
        if (options.keepTaskState !== true) {
          for (const row of rows) {
            await transaction
              .deleteFrom('task_state_store')
              .where('dag_id', '=', row.dag_id)
              .where('run_id', '=', row.run_id)
              .where('task_id', '=', row.task_id)
              .where('map_index', '=', row.map_index)
              .execute();
          }
        }
        if (options.note !== undefined) {
          for (const row of rows) {
            const updated = await transaction
              .updateTable('task_instances').where('is_current', '=', 1)
              .set({ note: options.note === '' ? null : options.note, updated_at: clearedAt.toISOString() })
              .where('dag_id', '=', row.dag_id)
              .where('run_id', '=', row.run_id)
              .where('task_id', '=', row.task_id)
              .where('map_index', '=', row.map_index)
              .where('try_number', '=', row.try_number)
              .where('state', '=', row.state)
              .executeTakeFirst();
            if (updated.numUpdatedRows === 0n) {
              throw new TaskInstanceClearConflictError(instances);
            }
          }
        }
        const pendingNote = options.note;
        const pendingInstances: readonly TaskInstance[] = Object.freeze(rows.map((row) => Object.freeze({
          ...mapTaskInstance(row),
          ...(pendingNote === undefined ? {} : { note: pendingNote === '' ? null : pendingNote }),
        })));
        return Object.freeze({ state: 'pending', taskInstances: pendingInstances });
      }

      if (rows.some((row) => row.state === 'running' || row.state === 'queued')) {
        return Object.freeze({ state: 'conflict', taskInstances: instances });
      }

      await pinRunsToLatestVersion();
      for (const run of runs.values()) {
        if (run.state === 'running') {
          return Object.freeze({ state: 'conflict', taskInstances: instances });
        }
        const nextState = options.resetDagRuns !== false && (run.state === 'success' || run.state === 'failed')
          ? 'queued'
          : run.state;
        const updated = await transaction
          .updateTable('dag_runs')
          .set({ state: nextState, end_date: nextState === 'queued' ? null : run.end_date,
            ...(nextState === 'queued' && run.state !== 'queued' ? { deadline_planned: 0 } : {}) })
          .where('dag_id', '=', run.dag_id)
          .where('run_id', '=', run.run_id)
          .where('state', '=', run.state)
          .executeTakeFirst();
        if (updated.numUpdatedRows === 0n) {
          throw new TaskInstanceClearConflictError(instances);
        }
        if (nextState !== run.state) {
          await insertDagRunEvent(transaction, Object.freeze({
            type: 'dag_run_state',
            dagId: run.dag_id,
            runId: run.run_id,
            state: nextState,
            timestamp: new Date(clearedAt),
          }));
        }
      }

      if (uniqueLaterRows.length > 0) await lockTaskSlotScheduling(transaction);
      for (const row of uniqueLaterRows) {
        const identity = {
          dag_id: row.dag_id,
          run_id: row.run_id,
          task_id: row.task_id,
          map_index: row.map_index,
        };
        await transaction.deleteFrom('task_slot_claims')
          .where('dag_id', '=', identity.dag_id).where('run_id', '=', identity.run_id)
          .where('task_id', '=', identity.task_id).where('map_index', '=', identity.map_index).execute();
        const cancellableWorkloads = await transaction.selectFrom('task_workloads')
          .select('workload_id')
          .where('dag_id', '=', identity.dag_id)
          .where('run_id', '=', identity.run_id)
          .where('task_id', '=', identity.task_id)
          .where('map_index', '=', identity.map_index)
          .where((expression) => expression.or([
            expression('state', '=', 'queued'),
            expression.and([
              expression('state', 'in', ['running', 'cancelling']),
              expression.or([expression('lease_expires_at', 'is', null), expression('lease_expires_at', '<=', timestamp)]),
            ]),
          ])).execute();
        await transaction.updateTable('task_workloads').set({ state: 'cancelled', updated_at: timestamp,
          finished_at: timestamp, worker_id: null, lease_expires_at: null, result_payload: '',
          result_upload_id: null, result_chunk_count: null, result_payload_sha256: null })
          .where('dag_id', '=', identity.dag_id)
          .where('run_id', '=', identity.run_id)
          .where('task_id', '=', identity.task_id)
          .where('map_index', '=', identity.map_index)
          .where((expression) => expression.or([
            expression('state', '=', 'queued'),
            expression.and([
              expression('state', 'in', ['running', 'cancelling']),
              expression.or([expression('lease_expires_at', 'is', null), expression('lease_expires_at', '<=', timestamp)]),
            ]),
          ]))
          .execute();
        if (cancellableWorkloads.length > 0) {
          await transaction.deleteFrom('task_workload_payload_chunks')
            .where('workload_id', 'in', cancellableWorkloads.map((workload) => workload.workload_id))
            .execute();
        }
        const activeWorkload = await transaction.selectFrom('task_workloads').select('workload_id')
          .where('dag_id', '=', identity.dag_id).where('run_id', '=', identity.run_id)
          .where('task_id', '=', identity.task_id).where('map_index', '=', identity.map_index)
          .where('state', 'in', ['running', 'cancelling']).executeTakeFirst();
        if (activeWorkload !== undefined && !fencedRunReset) throw new TaskInstanceClearConflictError(instances);
        await transaction.updateTable('task_triggers')
          .set({ state: 'consumed', lease_owner: null, lease_expires_at: null })
          .where('dag_id', '=', identity.dag_id)
          .where('run_id', '=', identity.run_id)
          .where('task_id', '=', identity.task_id)
          .where('map_index', '=', identity.map_index)
          .execute();
        await transaction.updateTable('task_instances').set({ is_current: 0 })
          .where('is_current', '=', 1)
          .where('dag_id', '=', identity.dag_id)
          .where('run_id', '=', identity.run_id)
          .where('task_id', '=', identity.task_id)
          .where('map_index', '=', identity.map_index)
          .execute();
      }

      if (options.includeLaterLoopIterations === true) {
        for (const target of restartTargets.values()) {
          const resumesFromIndex = target.regionIndex! + 1;
          await transaction
            .updateTable('task_loop_trajectories')
            .set({ superseded_at: timestamp })
            .where('dag_id', '=', target.dagId)
            .where('run_id', '=', target.runId)
            .where('group_id', '=', target.loopGroupId!)
            .where('resumes_from_index', '>', target.regionIndex!)
            .where('superseded_at', 'is', null)
            .execute();
          const maximum = await transaction
            .selectFrom('task_loop_trajectories')
            .select((expression) => expression.fn.max('trajectory').as('maximum'))
            .where('dag_id', '=', target.dagId)
            .where('run_id', '=', target.runId)
            .where('group_id', '=', target.loopGroupId!)
            .executeTakeFirstOrThrow();
          await transaction
            .insertInto('task_loop_trajectories')
            .values({
              dag_id: target.dagId,
              run_id: target.runId,
              group_id: target.loopGroupId!,
              region_id: randomUUID(),
              trajectory: Number(maximum.maximum ?? 0) + 1,
              forked_from_region_id: target.regionId!,
              resumes_from_index: resumesFromIndex,
              superseded_at: null,
              created_at: timestamp,
            })
            .execute();
        }
      }

      const clearedInstances: TaskInstance[] = [];
      for (const row of rows) {
        if (supersededIdentities.has(taskInstanceIdentity({
          dagId: row.dag_id, runId: row.run_id, ...decodeStoredTaskId(row.task_id), mapIndex: row.map_index,
        }))) continue;
        const target = uniqueTargets.get(taskInstanceIdentity({
          dagId: row.dag_id,
          runId: row.run_id,
          ...decodeStoredTaskId(row.task_id),
          mapIndex: row.map_index,
        }));
        if (target === undefined) {
          throw new Error('A selected task instance lost its clear configuration.');
        }
        const isPendingRetry = row.state === 'up_for_retry';
        const previousTryNumber = isPendingRetry ? Math.max(0, row.try_number - 1) : row.try_number;
        const nextTryNumber = isPendingRetry ? row.try_number : Math.max(1, row.try_number + 1);
        const nextMaxTries = previousTryNumber + target.maxTries;
        const updated = await transaction
          .updateTable('task_instances').where('is_current', '=', 1)
          .set({
            state: 'none',
            try_number: nextTryNumber,
            max_tries: nextMaxTries,
            next_run_at: null,
            reschedule_count: 0,
            reschedule_started_at: null,
            retry_reason: null,
            updated_at: clearedAt.toISOString(),
            start_date: null,
            end_date: null,
            hostname: null,
            unixname: null,
            pid: null,
            queued_when: null,
            scheduled_when: null,
            trigger_api_id: null,
            trigger_type: null,
            trigger_created_at: null,
            triggerer_instance_id: null,
            duration_ms: null,
            result_json: null,
            error_json: null,
            ...(options.note === undefined ? {} : { note: options.note === '' ? null : options.note }),
          })
          .where('dag_id', '=', row.dag_id)
          .where('run_id', '=', row.run_id)
          .where('task_id', '=', row.task_id)
          .where('map_index', '=', row.map_index)
          .where('state', '=', row.state)
          .where('try_number', '=', row.try_number)
          .executeTakeFirst();
        if (updated.numUpdatedRows === 0n) {
          throw new TaskInstanceClearConflictError(instances);
        }
        await transaction
          .deleteFrom('xcoms')
          .where('dag_id', '=', row.dag_id)
          .where('run_id', '=', row.run_id)
          .where('task_id', '=', row.task_id)
          .where('map_index', '=', row.map_index)
          .execute();
        if (options.keepTaskState !== true) {
          await transaction
            .deleteFrom('task_state_store')
            .where('dag_id', '=', row.dag_id)
            .where('run_id', '=', row.run_id)
            .where('task_id', '=', row.task_id)
            .where('map_index', '=', row.map_index)
            .execute();
        }
        await transaction
          .updateTable('task_triggers')
          .set({ state: 'consumed', lease_owner: null, lease_expires_at: null })
          .where('dag_id', '=', row.dag_id)
          .where('run_id', '=', row.run_id)
          .where('task_id', '=', row.task_id)
          .where('map_index', '=', row.map_index)
          .where('state', 'in', ['waiting', 'running', 'fired', 'failed', 'claimed'])
          .execute();
        await insertTaskInstanceEvent(transaction, {
          dagId: row.dag_id,
          runId: row.run_id,
          taskId: row.task_id,
          mapIndex: row.map_index,
          state: 'none',
          tryNumber: nextTryNumber,
          timestamp,
          errorJson: null,
        });
        clearedInstances.push(Object.freeze({
          ...mapTaskInstance(row),
          state: 'none',
          trigger: null,
          tryNumber: nextTryNumber,
          maxTries: nextMaxTries,
          nextRunAt: null,
          rescheduleCount: 0,
          rescheduleStartedAt: null,
          retryReason: null,
          updatedAt: clearedAt,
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
          note: options.note === undefined ? row.note : options.note === '' ? null : options.note,
        }));
      }
      return Object.freeze({ state: 'cleared', taskInstances: Object.freeze(clearedInstances) });
      };
      return await (existingTransaction === undefined ? this.db.transaction().execute(clear) : clear(existingTransaction));
    } catch (error) {
      if (error instanceof TaskInstanceClearConflictError) {
        return Object.freeze({ state: 'conflict', taskInstances: error.taskInstances });
      }
      throw error;
    }
  }

  async saveTaskWorkloadXCom(
    workloadId: string,
    workerId: string,
    key: string,
    value: unknown,
    writtenAt = new Date(),
    target?: Pick<TaskClientSetXComRequest,
      'dagId' | 'runId' | 'taskId' | 'mapIndex' | 'regionId' | 'regionIndex'>,
  ): Promise<TaskWorkloadXComWriteResult> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    validateXComKey(key);
    if (target !== undefined) {
      validateNonEmptyString(target.dagId, 'DAG ID', 250);
      validateNonEmptyString(target.runId, 'DAG run ID', 250);
      validateNonEmptyString(target.taskId, 'Task ID', 250);
      encodeStoredTaskId(target.taskId, target.regionId, target.regionIndex);
      if (!Number.isSafeInteger(target.mapIndex) || target.mapIndex < -1) {
        throw new RangeError('XCom map index must be a safe integer greater than or equal to -1.');
      }
    }
    if (Number.isNaN(writtenAt.getTime())) {
      throw new TypeError('XCom write time must be a valid Date.');
    }
    const valueJson = serializeJson(value, 'XCom value');
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (target !== undefined && getAirflowConfigBoolean('core', 'multi_team') === true) {
        const source = await transaction.selectFrom('task_workloads').select('dag_id')
          .where('workload_id', '=', workloadId).where('worker_id', '=', workerId)
          .where('state', '=', 'running').where('lease_expires_at', '>', new Date().toISOString())
          .executeTakeFirst();
        if (source === undefined) return 'lease_inactive';
        await assertTaskXComWriteAccess(transaction, source.dag_id, target.dagId);
      }
      const transactionWrittenAt = new Date(Math.max(writtenAt.getTime(), Date.now()));
      const writtenAtIso = transactionWrittenAt.toISOString();
      const lease = await transaction
        .updateTable('task_workloads')
        .set({ updated_at: writtenAtIso })
        .where('workload_id', '=', workloadId)
        .where('state', '=', 'running')
        .where('worker_id', '=', workerId)
        .where('lease_expires_at', '>', writtenAtIso)
        .executeTakeFirst();
      if (lease.numUpdatedRows === 0n) {
        return 'lease_inactive';
      }
      const workload = await transaction
        .selectFrom('task_workloads')
        .select(['dag_id', 'run_id', 'task_id', 'map_index', 'try_number'])
        .where('workload_id', '=', workloadId)
        .executeTakeFirst();
      if (workload === undefined) {
        return 'lease_inactive';
      }
      const workloadIdentity = decodeStoredTaskId(workload.task_id);
      const targetScope = target ?? {
        dagId: workload.dag_id,
        runId: workload.run_id,
        ...workloadIdentity,
        mapIndex: workload.map_index,
      };
      const storageTaskId = encodeStoredTaskId(targetScope.taskId, targetScope.regionId, targetScope.regionIndex);
      const targetTaskInstance = await transaction
        .selectFrom('task_instances').where('is_current', '=', 1)
        .select('try_number')
        .where('dag_id', '=', targetScope.dagId)
        .where('run_id', '=', targetScope.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', targetScope.mapIndex)
        .executeTakeFirst();
      if (targetTaskInstance === undefined) {
        return 'task_instance_not_found';
      }
      await transaction
        .insertInto('xcoms')
        .values({
          dag_id: targetScope.dagId,
          run_id: targetScope.runId,
          task_id: storageTaskId,
          map_index: targetScope.mapIndex,
          xcom_key: key,
          try_number: targetTaskInstance.try_number,
          value_json: valueJson,
          is_dag_result: 0,
          created_at: writtenAtIso,
        })
        .onConflict((conflict) => conflict
          .columns(['dag_id', 'run_id', 'task_id', 'map_index', 'xcom_key'])
          .doUpdateSet({
            try_number: targetTaskInstance.try_number,
            value_json: valueJson,
            is_dag_result: 0,
            created_at: writtenAtIso,
          }))
        .execute();
      return 'written';
    });
  }

  async saveTaskWorkloadTaskStateStoreEntry(
    workloadId: string,
    workerId: string,
    key: string,
    value: unknown,
    expiresAt: string | null | 'default' = 'default',
    writtenAt = new Date(),
  ): Promise<TaskWorkloadXComWriteResult> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    validateTaskStateStoreKey(key);
    if (Number.isNaN(writtenAt.getTime())) {
      throw new TypeError('Task state store write time must be a valid Date.');
    }
    const safeValue = cloneJsonValue(value, 'Task state store value');
    const valueJson = serializeJson(safeValue, 'Task state store value');
    const resolvedExpiresAt = resolveTaskStateStoreExpiry(expiresAt, writtenAt);
    await this.initialize();
    const writtenAtIso = writtenAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const lease = await transaction
        .updateTable('task_workloads')
        .set({ updated_at: writtenAtIso })
        .where('workload_id', '=', workloadId)
        .where('state', '=', 'running')
        .where('worker_id', '=', workerId)
        .where('lease_expires_at', '>', writtenAtIso)
        .executeTakeFirst();
      if (lease.numUpdatedRows === 0n) {
        return 'lease_inactive';
      }
      const workload = await transaction
        .selectFrom('task_workloads')
        .select(['dag_id', 'run_id', 'task_id', 'map_index'])
        .where('workload_id', '=', workloadId)
        .executeTakeFirst();
      if (workload === undefined) {
        return 'lease_inactive';
      }
      const taskInstance = await transaction
        .selectFrom('task_instances').where('is_current', '=', 1)
        .select('try_number')
        .where('dag_id', '=', workload.dag_id)
        .where('run_id', '=', workload.run_id)
        .where('task_id', '=', workload.task_id)
        .where('map_index', '=', workload.map_index)
        .executeTakeFirst();
      if (taskInstance === undefined) {
        return 'task_instance_not_found';
      }
      await transaction
        .insertInto('task_state_store')
        .values({
          dag_id: workload.dag_id,
          run_id: workload.run_id,
          task_id: workload.task_id,
          map_index: workload.map_index,
          key,
          value_json: valueJson,
          updated_at: writtenAtIso,
          expires_at: resolvedExpiresAt?.toISOString() ?? null,
        })
        .onConflict((conflict) => conflict
          .columns(['dag_id', 'run_id', 'task_id', 'map_index', 'key'])
          .doUpdateSet({
            value_json: valueJson,
            updated_at: writtenAtIso,
            expires_at: resolvedExpiresAt?.toISOString() ?? null,
          }))
        .execute();
      return 'written';
    });
  }

  async deleteTaskWorkloadTaskStateStoreEntry(
    workloadId: string,
    workerId: string,
    key: string | undefined,
    deletedAt = new Date(),
  ): Promise<boolean> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    if (key !== undefined) {
      validateTaskStateStoreKey(key);
    }
    if (Number.isNaN(deletedAt.getTime())) {
      throw new TypeError('Task state store delete time must be a valid Date.');
    }
    await this.initialize();
    const deletedAtIso = deletedAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const lease = await transaction
        .updateTable('task_workloads')
        .set({ updated_at: deletedAtIso })
        .where('workload_id', '=', workloadId)
        .where('state', '=', 'running')
        .where('worker_id', '=', workerId)
        .where('lease_expires_at', '>', deletedAtIso)
        .executeTakeFirst();
      if (lease.numUpdatedRows === 0n) {
        return false;
      }
      const workload = await transaction
        .selectFrom('task_workloads')
        .select(['dag_id', 'run_id', 'task_id', 'map_index'])
        .where('workload_id', '=', workloadId)
        .executeTakeFirst();
      if (workload === undefined) {
        return false;
      }
      let query = transaction
        .deleteFrom('task_state_store')
        .where('dag_id', '=', workload.dag_id)
        .where('run_id', '=', workload.run_id)
        .where('task_id', '=', workload.task_id)
        .where('map_index', '=', workload.map_index);
      if (key !== undefined) {
        query = query.where('key', '=', key);
      }
      await query.execute();
      return true;
    });
  }

  async getConnection(connectionId: string): Promise<ConnectionRecord | null> {
    validateConnectionId(connectionId);
    await this.initialize();
    const row = await this.db
      .selectFrom('connections')
      .selectAll()
      .where('conn_id', '=', connectionId)
      .executeTakeFirst();
    return row === undefined ? null : mapConnectionRecord(row);
  }

  async getTaskConnection(connectionId: string, teamName: string | null = null): Promise<ConnectionResult | null> {
    validateConnectionId(connectionId);
    await this.initialize();
    const row = await this.db.selectFrom('connections').selectAll().where('conn_id', '=', connectionId)
      .where((expression) => teamName === null
        ? expression('team_name', 'is', null)
        : expression.or([expression('team_name', 'is', null), expression('team_name', '=', teamName)]))
      .executeTakeFirst();
    const connection = row === undefined ? null : mapConnectionRecord(row);
    if (connection === null) {
      return null;
    }
    return Object.freeze({
      id: connection.connectionId,
      type: connection.connType,
      description: connection.description,
      host: connection.host,
      schema: connection.schema,
      login: connection.login,
      password: connection.password,
      port: connection.port,
      extra: connection.extra,
    });
  }

  async enqueueConnectionTestRequest(
    input: ConnectionInput,
    tokenHash: string,
    commitOnSuccess = false,
    queue = 'default',
    createdAt = new Date(),
    executor = 'LocalExecutor',
    expectedOwner?: TeamResourceExpectation,
  ): Promise<void> {
    validateConnectionInput(input);
    if (!/^[a-f0-9]{64}$/.test(tokenHash)) {
      throw new TypeError('Connection test polling token hash must be a SHA-256 digest.');
    }
    if (typeof commitOnSuccess !== 'boolean') {
      throw new TypeError('Connection test commitOnSuccess must be a boolean.');
    }
    validateNonEmptyString(queue, 'Connection test queue', 250);
    validateNonEmptyString(executor, 'Connection test executor', 250);
    if (!(createdAt instanceof Date) || Number.isNaN(createdAt.getTime())) {
      throw new TypeError('Connection test request time must be a valid Date.');
    }
    const timestamp = createdAt.toISOString();
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockTeamResources(transaction);
      const existing = await transaction.selectFrom('connections').select('team_name')
        .where('conn_id', '=', input.connectionId).executeTakeFirst();
      assertTeamResourceOwner(existing?.team_name, expectedOwner);
      if (input.teamName != null) await requireTeam(transaction, input.teamName);
      const encryptedPayload = encryptFernetValue(serializeJson({ connection: input, ownerExists: existing !== undefined },
        'Connection test request'));
      await transaction.insertInto('connection_test_requests')
      .values({
        request_id: randomUUID(),
        token_hash: tokenHash,
        connection_id: input.connectionId,
        executor,
        queue,
        connection_payload: encryptedPayload.value,
        connection_payload_encrypted: Number(encryptedPayload.encrypted),
        commit_on_success: Number(commitOnSuccess),
        state: 'queued',
        result_message: null,
        worker_id: null,
        lease_expires_at: null,
        created_at: timestamp,
        updated_at: timestamp,
        finished_at: null,
      })
      .execute();
    });
  }

  async getConnectionTestRequest(tokenHash: string): Promise<ConnectionTestRequestRecord | null> {
    if (!/^[a-f0-9]{64}$/.test(tokenHash)) {
      throw new TypeError('Connection test polling token hash must be a SHA-256 digest.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('connection_test_requests')
      .select(['connection_id', 'state', 'result_message', 'created_at'])
      .where('token_hash', '=', tokenHash)
      .executeTakeFirst();
    return row === undefined ? null : Object.freeze({
      connectionId: row.connection_id,
      state: validateConnectionTestRequestState(row.state),
      resultMessage: row.result_message,
      createdAt: new Date(row.created_at),
    });
  }

  async claimNextConnectionTestRequest(
    workerId: string,
    queue: string,
    now: Date,
    leaseExpiresAt: Date,
    executor = 'LocalExecutor',
  ): Promise<ClaimedConnectionTestRequest | null> {
    validateTriggerClaim('connection test request', workerId, now, leaseExpiresAt);
    validateNonEmptyString(queue, 'Connection test queue', 250);
    validateNonEmptyString(executor, 'Connection test executor', 250);
    await this.initialize();
    const nowIso = now.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const candidate = await transaction
        .selectFrom('connection_test_requests')
        .select('request_id')
        .where('state', '=', 'queued')
        .where('queue', '=', queue)
        .where('executor', '=', executor)
        .orderBy('created_at')
        .orderBy('request_id')
        .limit(1)
        .executeTakeFirst();
      if (candidate === undefined) {
        return null;
      }
      const claimed = await transaction
        .updateTable('connection_test_requests')
        .set({
          state: 'running',
          worker_id: workerId,
          lease_expires_at: leaseExpiresAt.toISOString(),
          updated_at: nowIso,
        })
        .where('request_id', '=', candidate.request_id)
        .where('state', '=', 'queued')
        .where('queue', '=', queue)
        .where('executor', '=', executor)
        .executeTakeFirst();
      if (claimed.numUpdatedRows === 0n) {
        return null;
      }
      const row = await transaction
        .selectFrom('connection_test_requests')
        .select(['connection_payload', 'connection_payload_encrypted', 'commit_on_success'])
        .where('request_id', '=', candidate.request_id)
        .executeTakeFirst();
      if (row === undefined) {
        return null;
      }
      const serialized = row.connection_payload_encrypted === 1
        ? decryptFernetValue(row.connection_payload)
        : row.connection_payload;
      return Object.freeze({
        requestId: candidate.request_id,
        connection: parseStoredConnectionTestPayload(serialized).connection,
        commitOnSuccess: row.commit_on_success === 1,
      });
    });
  }

  async finishConnectionTestRequest(
    requestId: string,
    workerId: string,
    result: { readonly status: boolean; readonly message: string },
    finishedAt = new Date(),
  ): Promise<boolean> {
    validateNonEmptyString(requestId, 'Connection test request identifier', 250);
    validateNonEmptyString(workerId, 'Connection test worker identifier', 250);
    if (typeof result.status !== 'boolean' || typeof result.message !== 'string') {
      throw new TypeError('Connection test result must contain a boolean status and a message.');
    }
    if (!(finishedAt instanceof Date) || Number.isNaN(finishedAt.getTime())) {
      throw new TypeError('Connection test completion time must be a valid Date.');
    }
    const finishedAtIso = finishedAt.toISOString();
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const row = await transaction
        .selectFrom('connection_test_requests')
        .selectAll()
        .where('request_id', '=', requestId)
        .executeTakeFirst();
      if (row === undefined) {
        return false;
      }
      let finalState: 'success' | 'failed' = result.status ? 'success' : 'failed';
      let message = result.message;
      const ownershipChangedMessage = 'Connection ownership changed before the test could be saved.';
      if (row.state !== 'running') {
        return (row.state === finalState && row.result_message === message) ||
          (result.status && row.state === 'failed' && row.result_message === ownershipChangedMessage);
      }
      if (row.worker_id !== workerId || row.lease_expires_at === null || row.lease_expires_at <= finishedAtIso) {
        return false;
      }
      let input: ConnectionInput | undefined;
      if (result.status && row.commit_on_success === 1) {
        await lockTeamResources(transaction);
        const serialized = row.connection_payload_encrypted === 1
          ? decryptFernetValue(row.connection_payload) : row.connection_payload;
        const payload = parseStoredConnectionTestPayload(serialized);
        input = payload.connection;
        const existing = await transaction.selectFrom('connections').select('team_name')
          .where('conn_id', '=', input.connectionId).executeTakeFirst();
        const team = input.teamName == null ? undefined : await transaction.selectFrom('teams').select('name')
          .where('name', '=', input.teamName).executeTakeFirst();
        if ((payload.ownerExists !== undefined && payload.ownerExists !== (existing !== undefined)) ||
            (existing !== undefined && existing.team_name !== (input.teamName ?? null)) ||
            (input.teamName != null && team === undefined)) {
          finalState = 'failed';
          message = ownershipChangedMessage;
        }
      }
      const updated = await transaction
        .updateTable('connection_test_requests')
        .set({
          state: finalState,
          result_message: message,
          connection_payload: '',
          connection_payload_encrypted: 0,
          worker_id: null,
          lease_expires_at: null,
          updated_at: finishedAtIso,
          finished_at: finishedAtIso,
        })
        .where('request_id', '=', requestId)
        .where('state', '=', 'running')
        .where('worker_id', '=', workerId)
        .where('lease_expires_at', '>', finishedAtIso)
        .executeTakeFirst();
      if (updated.numUpdatedRows === 0n) {
        const completed = await transaction
          .selectFrom('connection_test_requests')
          .select(['state', 'result_message'])
          .where('request_id', '=', requestId)
          .executeTakeFirst();
        return completed !== undefined && completed.state === finalState &&
          completed.result_message === message;
      }
      if (finalState === 'success' && input !== undefined) {
        const password = input.password == null ? { value: null, encrypted: false } : encryptFernetValue(input.password);
        const extraJson = input.extra == null ? null : JSON.stringify(input.extra);
        const extra = extraJson === null ? { value: null, encrypted: false } : encryptFernetValue(extraJson);
        await transaction
          .insertInto('connections')
          .values({
            conn_id: input.connectionId,
            conn_type: input.connType,
            description: input.description ?? null,
            host: input.host ?? null,
            login: input.login ?? null,
            schema: input.schema ?? null,
            password: password.value,
            port: input.port ?? null,
            extra: extra.value,
            is_encrypted: Number(password.encrypted),
            is_extra_encrypted: Number(extra.encrypted),
            team_name: input.teamName ?? null,
          })
          .onConflict((conflict) => conflict.column('conn_id').doUpdateSet({
            conn_type: input.connType,
            description: input.description ?? null,
            host: input.host ?? null,
            login: input.login ?? null,
            schema: input.schema ?? null,
            password: password.value,
            port: input.port ?? null,
            extra: extra.value,
            is_encrypted: Number(password.encrypted),
            is_extra_encrypted: Number(extra.encrypted),
            team_name: input.teamName ?? null,
          }))
          .execute();
      }
      return true;
    });
  }

  async renewConnectionTestLease(
    requestId: string,
    workerId: string,
    now: Date,
    leaseExpiresAt: Date,
  ): Promise<boolean> {
    validateNonEmptyString(requestId, 'Connection test request identifier', 250);
    validateTriggerClaim('connection test request', workerId, now, leaseExpiresAt);
    await this.initialize();
    const timestamp = now.toISOString();
    const result = await this.db.updateTable('connection_test_requests')
      .set({ lease_expires_at: leaseExpiresAt.toISOString(), updated_at: timestamp })
      .where('request_id', '=', requestId)
      .where('state', '=', 'running')
      .where('worker_id', '=', workerId)
      .where('lease_expires_at', '>', timestamp)
      .executeTakeFirst();
    return result.numUpdatedRows > 0n;
  }

  async releaseConnectionTestLease(requestId: string, workerId: string, now = new Date()): Promise<boolean> {
    validateNonEmptyString(requestId, 'Connection test request identifier', 250);
    validateNonEmptyString(workerId, 'Connection test worker identifier', 250);
    if (!(now instanceof Date) || Number.isNaN(now.getTime())) throw new TypeError('Invalid lease release time.');
    await this.initialize();
    const timestamp = now.toISOString();
    const result = await this.db.updateTable('connection_test_requests')
      .set({ state: 'queued', worker_id: null, lease_expires_at: null, updated_at: timestamp })
      .where('request_id', '=', requestId).where('worker_id', '=', workerId)
      .where('state', '=', 'running').where('lease_expires_at', '>', timestamp).executeTakeFirst();
    return result.numUpdatedRows > 0n;
  }

  async expireConnectionTestRequests(now = new Date()): Promise<number> {
    if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
      throw new TypeError('Connection test expiry time must be a valid Date.');
    }
    const nowIso = now.toISOString();
    await this.initialize();
    const result = await this.db
      .updateTable('connection_test_requests')
      .set({
        state: 'failed',
        result_message: 'Connection test timed out.',
        connection_payload: '',
        connection_payload_encrypted: 0,
        worker_id: null,
        lease_expires_at: null,
        updated_at: nowIso,
        finished_at: nowIso,
      })
      .where('state', '=', 'running')
      .where('lease_expires_at', '<=', nowIso)
      .executeTakeFirst();
    return Number(result.numUpdatedRows);
  }

  async listConnections(options: ConnectionListOptions = {}): Promise<MetadataPage<ConnectionRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    validateOptionalTagPattern(options.connectionIdPattern, 'connectionIdPattern');
    validateOptionalTagPattern(options.connectionIdPrefixPattern, 'connectionIdPrefixPattern');
    const orderBy = options.orderBy ?? ['id'];
    const allowedOrderFields = new Set([
      'conn_id', 'conn_type', 'description', 'host', 'port', 'id', 'team_name', 'connection_id',
    ]);
    if (orderBy.length === 0 || orderBy.some((field) => !allowedOrderFields.has(field.replace(/^-/, '')))) {
      throw new TypeError('Connection sort fields are not supported.');
    }
    await this.initialize();
    let query = this.db.selectFrom('connections').selectAll();
    if (options.visibleTeamNames !== undefined) {
      const names = [...options.visibleTeamNames];
      query = query.where((expression) => names.length === 0
        ? expression('team_name', 'is', null)
        : expression.or([expression('team_name', 'is', null), expression('team_name', 'in', names)]));
    }
    const rows = await query.execute();
    const matchingRows = rows
      .map(mapConnectionRecord)
      .filter((connection) =>
        matchesTagPattern(connection.connectionId, options.connectionIdPattern, false) &&
        matchesTagPattern(connection.connectionId, options.connectionIdPrefixPattern, true),
      );
    matchingRows.sort((left, right) => {
      for (const field of orderBy) {
        const descending = field.startsWith('-');
        const leftValue = connectionSortValue(left, field.replace(/^-/, ''));
        const rightValue = connectionSortValue(right, field.replace(/^-/, ''));
        const order = typeof leftValue === 'number' && typeof rightValue === 'number'
          ? leftValue - rightValue
          : String(leftValue ?? '').localeCompare(String(rightValue ?? ''));
        if (order !== 0) {
          return descending ? -order : order;
        }
      }
      return left.id - right.id;
    });
    return metadataPage(matchingRows.slice(offset, offset + limit), matchingRows.length);
  }

  async createConnection(input: ConnectionInput): Promise<ConnectionRecord | null> {
    validateConnectionInput(input);
    await this.initialize();
    const password = input.password == null ? { value: null, encrypted: false } : encryptFernetValue(input.password);
    const extraJson = input.extra == null ? null : JSON.stringify(input.extra);
    const extra = extraJson === null ? { value: null, encrypted: false } : encryptFernetValue(extraJson);
    const inserted = await this.db.transaction().execute(async (transaction) => {
      await lockTeamResources(transaction);
      if (input.teamName != null) {
        await requireTeam(transaction, input.teamName);
      }
      return transaction.insertInto('connections')
      .values({
        conn_id: input.connectionId,
        conn_type: input.connType,
        description: input.description ?? null,
        host: input.host ?? null,
        login: input.login ?? null,
        schema: input.schema ?? null,
        password: password.value,
        port: input.port ?? null,
        extra: extra.value,
        is_encrypted: Number(password.encrypted),
        is_extra_encrypted: Number(extra.encrypted),
        team_name: input.teamName ?? null,
      })
      .onConflict((conflict) => conflict.column('conn_id').doNothing())
      .executeTakeFirst();
    });
    if (inserted.numInsertedOrUpdatedRows === 0n) {
      return null;
    }
    const record = await this.getConnection(input.connectionId);
    if (record === null) {
      throw new Error('The created Airflow connection could not be read.');
    }
    return record;
  }

  async createDefaultConnections(inputs: readonly ConnectionInput[]): Promise<void> {
    if (!Array.isArray(inputs)) {
      throw new TypeError('Default connections must be provided as an array.');
    }
    const connectionIds = new Set<string>();
    for (const input of inputs) {
      validateConnectionInput(input);
      if (input.teamName != null) {
        throw new TypeError('Provider default connections must be global.');
      }
      if (connectionIds.has(input.connectionId)) {
        throw new TypeError(`Provider default connection "${input.connectionId}" is declared more than once.`);
      }
      connectionIds.add(input.connectionId);
    }
    if (inputs.length === 0) {
      return;
    }
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockTeamResources(transaction);
      for (const input of inputs) {
        const password = input.password == null
          ? { value: null, encrypted: false }
          : encryptFernetValue(input.password);
        const extraJson = input.extra == null ? null : JSON.stringify(input.extra);
        const extra = extraJson === null ? { value: null, encrypted: false } : encryptFernetValue(extraJson);
        await transaction
          .insertInto('connections')
          .values({
            conn_id: input.connectionId,
            conn_type: input.connType,
            description: input.description ?? null,
            host: input.host ?? null,
            login: input.login ?? null,
            schema: input.schema ?? null,
            password: password.value,
            port: input.port ?? null,
            extra: extra.value,
            is_encrypted: Number(password.encrypted),
            is_extra_encrypted: Number(extra.encrypted),
            team_name: null,
          })
          .onConflict((conflict) => conflict.column('conn_id').doNothing())
          .execute();
      }
    });
  }

  async updateConnection(
    connectionId: string,
    changes: Partial<Omit<ConnectionInput, 'connectionId'>>,
    expectedOwner?: TeamResourceExpectation,
  ): Promise<ConnectionRecord | null> {
    validateConnectionId(connectionId);
    validateConnectionChanges(changes);
    const existing = await this.getConnection(connectionId);
    if (existing === null) {
      return null;
    }
    const update: Partial<Omit<MetadataDatabase['connections'], 'id'>> = {};
    if (changes.connType !== undefined) update.conn_type = changes.connType;
    if (changes.description !== undefined) update.description = changes.description;
    if (changes.host !== undefined) update.host = changes.host;
    if (changes.login !== undefined) update.login = changes.login;
    if (changes.schema !== undefined) update.schema = changes.schema;
    if (changes.port !== undefined) update.port = changes.port;
    if (changes.teamName !== undefined) update.team_name = changes.teamName;
    if (changes.password !== undefined) {
      const password = changes.password === null ? { value: null, encrypted: false } : encryptFernetValue(changes.password);
      update.password = password.value;
      update.is_encrypted = Number(password.encrypted);
    }
    if (changes.extra !== undefined) {
      const extraJson = changes.extra === null ? null : JSON.stringify(changes.extra);
      const extra = extraJson === null ? { value: null, encrypted: false } : encryptFernetValue(extraJson);
      update.extra = extra.value;
      update.is_extra_encrypted = Number(extra.encrypted);
    }
    await this.db.transaction().execute(async (transaction) => {
      await lockTeamResources(transaction);
      const row = await transaction.selectFrom('connections').select('team_name')
        .where('conn_id', '=', connectionId).executeTakeFirst();
      assertTeamResourceOwner(row?.team_name, expectedOwner);
      if (row === undefined) return;
      if (changes.teamName != null) await requireTeam(transaction, changes.teamName);
      if (Object.keys(update).length > 0) {
        await transaction.updateTable('connections').set(update).where('conn_id', '=', connectionId).execute();
      }
    });
    return this.getConnection(connectionId);
  }

  async deleteConnection(connectionId: string, expectedOwner?: TeamResourceExpectation): Promise<boolean> {
    validateConnectionId(connectionId);
    await this.initialize();
    const result = await this.db.transaction().execute(async (transaction) => {
      await lockTeamResources(transaction);
      const row = await transaction.selectFrom('connections').select('team_name')
        .where('conn_id', '=', connectionId).executeTakeFirst();
      assertTeamResourceOwner(row?.team_name, expectedOwner);
      return transaction.deleteFrom('connections').where('conn_id', '=', connectionId).executeTakeFirst();
    });
    return result.numDeletedRows > 0n;
  }

  async getVariable(key: string): Promise<VariableRecord | null> {
    validateNonEmptyString(key, 'Variable key', 250);
    await this.initialize();
    const row = await this.db
      .selectFrom('variables')
      .selectAll()
      .where('variable_key', '=', key)
      .executeTakeFirst();
    return row === undefined ? null : mapVariableRecord(row);
  }

  async getTaskVariable(key: string, teamName: string | null): Promise<string | null> {
    validateNonEmptyString(key, 'Variable key', 250);
    await this.initialize();
    const row = await this.db.selectFrom('variables').selectAll().where('variable_key', '=', key)
      .where((expression) => teamName === null
        ? expression('team_name', 'is', null)
        : expression.or([expression('team_name', 'is', null), expression('team_name', '=', teamName)]))
      .executeTakeFirst();
    return row === undefined ? null : mapVariableRecord(row).value;
  }

  async setTaskVariable(
    dagId: string, runId: string, executionLease: string | undefined,
    key: string, value: string, description?: string | null,
  ): Promise<void> {
    const now = new Date();
    validateVariableInput(key, value, description, now);
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, dagId, runId, executionLease);
      await mutateTaskVariable(transaction, dagId, key, { value, description: description ?? null }, now);
    });
  }

  async deleteTaskVariable(
    dagId: string, runId: string, executionLease: string | undefined, key: string,
  ): Promise<void> {
    validateNonEmptyString(key, 'Variable key', 250);
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, dagId, runId, executionLease);
      await mutateTaskVariable(transaction, dagId, key, null, new Date());
    });
  }

  async listVariables(options: VariableListOptions = {}): Promise<MetadataPage<VariableRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    validateOptionalTagPattern(options.variableKeyPattern, 'variableKeyPattern');
    validateOptionalTagPattern(options.variableKeyPrefixPattern, 'variableKeyPrefixPattern');
    if (options.descending !== undefined && typeof options.descending !== 'boolean') {
      throw new TypeError('Variable sort direction must be a boolean.');
    }
    await this.initialize();
    let query = this.db.selectFrom('variables').selectAll();
    if (options.visibleTeamNames !== undefined) {
      const names = [...options.visibleTeamNames];
      query = query.where((expression) => names.length === 0
        ? expression('team_name', 'is', null)
        : expression.or([expression('team_name', 'is', null), expression('team_name', 'in', names)]));
    }
    const rows = await query.orderBy('variable_key').execute();
    const matchingRows = rows.filter((row) =>
      matchesTagPattern(row.variable_key, options.variableKeyPattern, false) &&
      matchesTagPattern(row.variable_key, options.variableKeyPrefixPattern, true),
    );
    if (options.descending) {
      matchingRows.reverse();
    }
    return metadataPage(
      matchingRows.slice(offset, offset + limit).map(mapVariableRecord),
      matchingRows.length,
    );
  }

  async createVariable(
    key: string,
    value: string,
    description?: string | null,
    updatedAt = new Date(),
    teamName: string | null = null,
  ): Promise<VariableRecord | null> {
    validateVariableInput(key, value, description, updatedAt);
    await this.initialize();
    const storedValue = encryptFernetValue(value);
    const inserted = await this.db.transaction().execute(async (transaction) => {
      await lockTeamResources(transaction);
      if (teamName !== null) {
        await requireTeam(transaction, teamName);
      }
      return transaction.insertInto('variables').values({
        variable_key: key, value: storedValue.value, is_encrypted: Number(storedValue.encrypted),
        description: description ?? null, updated_at: updatedAt.toISOString(), team_name: teamName,
      }).onConflict((conflict) => conflict.column('variable_key').doNothing()).executeTakeFirst();
    });
    if (inserted.numInsertedOrUpdatedRows === 0n) {
      return null;
    }
    const record = await this.getVariable(key);
    if (record === null) {
      throw new Error('The created Airflow variable could not be read.');
    }
    return record;
  }

  async updateVariable(
    key: string,
    value: string | undefined,
    description: string | null | undefined,
    updatedAt = new Date(),
    teamName?: string | null,
    expectedOwner?: TeamResourceExpectation,
  ): Promise<VariableRecord | null> {
    validateNonEmptyString(key, 'Variable key', 250);
    if (value !== undefined && typeof value !== 'string') {
      throw new TypeError('Airflow variable values must be strings.');
    }
    if (description !== undefined && description !== null &&
        (typeof description !== 'string' || description.length > 5_000)) {
      throw new TypeError('Airflow variable descriptions must be at most 5000 characters.');
    }
    if (!(updatedAt instanceof Date) || Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('Variable update time must be a valid Date.');
    }
    await this.initialize();
    const changes: {
      value?: string; is_encrypted?: number; description?: string | null; updated_at: string; team_name?: string | null;
    } = {
      updated_at: updatedAt.toISOString(),
    };
    if (value !== undefined) {
      const storedValue = encryptFernetValue(value);
      changes.value = storedValue.value;
      changes.is_encrypted = Number(storedValue.encrypted);
    }
    if (description !== undefined) {
      changes.description = description;
    }
    if (teamName !== undefined) changes.team_name = teamName;
    const updated = await this.db.transaction().execute(async (transaction) => {
      await lockTeamResources(transaction);
      const row = await transaction.selectFrom('variables').select('team_name')
        .where('variable_key', '=', key).executeTakeFirst();
      assertTeamResourceOwner(row?.team_name, expectedOwner);
      if (teamName != null) await requireTeam(transaction, teamName);
      return transaction.updateTable('variables').set(changes).where('variable_key', '=', key).executeTakeFirst();
    });
    if (updated.numUpdatedRows === 0n) {
      return null;
    }
    return this.getVariable(key);
  }

  async setVariable(
    key: string,
    value: string,
    description?: string | null,
    updatedAt = new Date(),
    teamName?: string | null,
  ): Promise<VariableRecord> {
    validateVariableInput(key, value, description, updatedAt);
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockTeamResources(transaction);
      if (teamName != null) await requireTeam(transaction, teamName);
      await upsertVariable(transaction, key, value, description ?? null, updatedAt.toISOString(), teamName ?? null);
      if (teamName !== undefined) {
        await transaction.updateTable('variables').set({ team_name: teamName }).where('variable_key', '=', key).execute();
      }
    });
    const record = await this.getVariable(key);
    if (record === null) {
      throw new Error(`Airflow variable "${key}" was not stored.`);
    }
    return record;
  }

  async deleteVariable(key: string, expectedOwner?: TeamResourceExpectation): Promise<boolean> {
    validateNonEmptyString(key, 'Variable key', 250);
    await this.initialize();
    const result = await this.db.transaction().execute(async (transaction) => {
      await lockTeamResources(transaction);
      const row = await transaction.selectFrom('variables').select('team_name')
        .where('variable_key', '=', key).executeTakeFirst();
      assertTeamResourceOwner(row?.team_name, expectedOwner);
      return transaction.deleteFrom('variables').where('variable_key', '=', key).executeTakeFirst();
    });
    return result.numDeletedRows > 0n;
  }

  async rotateFernetKey(dryRun = false): Promise<FernetRotationResult> {
    requireFernetKey();
    await this.initialize();
    const rotate = (value: string): string => {
      const plaintext = decryptFernetValue(value);
      if (dryRun) return value;
      const encrypted = encryptFernetValue(plaintext);
      if (!encrypted.encrypted) throw new Error('A Fernet key is required for rotation.');
      return encrypted.value;
    };
    const ensureUpdated = (count: bigint): void => {
      if (count !== 1n) throw new Error('Encrypted metadata changed during rotation. Retry the operation.');
    };
    return await this.db.transaction().execute(async (transaction) => {
      let variables = 0;
      let connections = 0;
      let triggerArguments = 0;
      let connectionTests = 0;
      const variableRows = await transaction.selectFrom('variables').select(['variable_key', 'value'])
        .where('is_encrypted', '=', 1).execute();
      for (const row of variableRows) {
        const value = rotate(row.value);
        if (!dryRun) {
          const result = await transaction.updateTable('variables').set({ value })
            .where('variable_key', '=', row.variable_key).where('is_encrypted', '=', 1)
            .where('value', '=', row.value).executeTakeFirst();
          ensureUpdated(result.numUpdatedRows);
        }
        variables++;
      }
      const connectionRows = await transaction.selectFrom('connections')
        .select(['conn_id', 'password', 'extra', 'is_encrypted', 'is_extra_encrypted'])
        .where((expression) => expression.or([
          expression('is_encrypted', '=', 1), expression('is_extra_encrypted', '=', 1),
        ])).execute();
      for (const row of connectionRows) {
        const changes: { password?: string; extra?: string } = {};
        if (row.is_encrypted === 1) {
          if (row.password === null) throw new Error('An encrypted connection password is missing.');
          changes.password = rotate(row.password);
        }
        if (row.is_extra_encrypted === 1) {
          if (row.extra === null) throw new Error('Encrypted connection extra is missing.');
          changes.extra = rotate(row.extra);
        }
        if (!dryRun) {
          let update = transaction.updateTable('connections').set(changes).where('conn_id', '=', row.conn_id);
          if (row.is_encrypted === 1) {
            update = update.where('is_encrypted', '=', 1).where('password', '=', row.password!);
          }
          if (row.is_extra_encrypted === 1) {
            update = update.where('is_extra_encrypted', '=', 1).where('extra', '=', row.extra!);
          }
          ensureUpdated((await update.executeTakeFirst()).numUpdatedRows);
        }
        connections++;
      }
      const triggerRows = await transaction.selectFrom('task_triggers').select(['trigger_id', 'args_json']).execute();
      for (const row of triggerRows) {
        let args: unknown;
        try { args = parseJson<unknown>(row.args_json, 'trigger arguments'); }
        catch { throw new Error('Stored task trigger arguments are invalid.'); }
        if (typeof args !== 'string') {
          if (args === null || typeof args !== 'object' || Array.isArray(args)) {
            throw new Error('Stored task trigger arguments are invalid.');
          }
          continue;
        }
        const argsJson = serializeJson(rotate(args), 'encrypted trigger arguments');
        if (!dryRun) {
          const result = await transaction.updateTable('task_triggers').set({ args_json: argsJson })
            .where('trigger_id', '=', row.trigger_id).where('args_json', '=', row.args_json).executeTakeFirst();
          ensureUpdated(result.numUpdatedRows);
        }
        triggerArguments++;
      }
      const testRows = await transaction.selectFrom('connection_test_requests')
        .select(['request_id', 'connection_payload']).where('connection_payload_encrypted', '=', 1).execute();
      for (const row of testRows) {
        const payload = rotate(row.connection_payload);
        if (!dryRun) {
          const result = await transaction.updateTable('connection_test_requests')
            .set({ connection_payload: payload }).where('request_id', '=', row.request_id)
            .where('connection_payload_encrypted', '=', 1).where('connection_payload', '=', row.connection_payload)
            .executeTakeFirst();
          ensureUpdated(result.numUpdatedRows);
        }
        connectionTests++;
      }
      return Object.freeze({ variables, connections, triggerArguments, connectionTests });
    });
  }

  async setTaskWorkloadVariable(
    workloadId: string,
    workerId: string,
    key: string,
    value: string,
    description?: string | null,
    updatedAt = new Date(),
  ): Promise<boolean> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    validateVariableInput(key, value, description, updatedAt);
    await this.initialize();
    const updatedAtIso = updatedAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const lease = await transaction
        .updateTable('task_workloads')
        .set({ updated_at: updatedAtIso })
        .where('workload_id', '=', workloadId)
        .where('state', '=', 'running')
        .where('worker_id', '=', workerId)
        .where('lease_expires_at', '>', updatedAtIso)
        .returning('dag_id')
        .executeTakeFirst();
      if (lease === undefined) {
        return false;
      }
      await mutateTaskVariable(transaction, lease.dag_id, key, { value, description: description ?? null }, updatedAt);
      return true;
    });
  }

  async deleteTaskWorkloadVariable(
    workloadId: string,
    workerId: string,
    key: string,
    deletedAt = new Date(),
  ): Promise<boolean> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    validateNonEmptyString(key, 'Variable key', 250);
    if (Number.isNaN(deletedAt.getTime())) {
      throw new TypeError('Variable deletion time must be a valid Date.');
    }
    await this.initialize();
    const deletedAtIso = deletedAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const lease = await transaction
        .updateTable('task_workloads')
        .set({ updated_at: deletedAtIso })
        .where('workload_id', '=', workloadId)
        .where('state', '=', 'running')
        .where('worker_id', '=', workerId)
        .where('lease_expires_at', '>', deletedAtIso)
        .returning('dag_id')
        .executeTakeFirst();
      if (lease === undefined) {
        return false;
      }
      await mutateTaskVariable(transaction, lease.dag_id, key, null, deletedAt);
      return true;
    });
  }

  async registerAssets(assets: readonly AssetDefinition[]): Promise<void> {
    if (assets.length === 0) {
      return;
    }
    await this.initialize();
    const now = new Date();
    await this.db.transaction().execute(async (transaction) => {
      for (const asset of assets) {
        await upsertAsset(transaction, asset, now);
      }
    });
  }

  async registerAssetAliases(aliasNames: readonly string[]): Promise<void> {
    if (aliasNames.length === 0) {
      return;
    }
    await this.initialize();
    const now = new Date().toISOString();
    await this.db.transaction().execute(async (transaction) => {
      for (const aliasName of new Set(aliasNames)) {
        await upsertAssetAlias(transaction, aliasName, now);
      }
    });
  }

  async #syncDagAssetConsumers(
    dagId: string,
    assetUris: readonly string[],
    resetExisting = false,
  ): Promise<void> {
    const targetUris = [...new Set(assetUris)];
    await this.db.transaction().execute(async (transaction) => {
      const existingRows = await transaction
        .selectFrom('asset_dag_consumers')
        .select('asset_uri')
        .where('dag_id', '=', dagId)
        .execute();
      const existingUris = new Set(existingRows.map((row) => row.asset_uri));
      if (resetExisting) {
        await transaction.deleteFrom('asset_dag_consumers').where('dag_id', '=', dagId).execute();
        existingUris.clear();
      }
      const targetSet = new Set(targetUris);
      const removedUris = [...existingUris].filter((uri) => !targetSet.has(uri));
      if (removedUris.length > 0) {
        await transaction
          .deleteFrom('asset_dag_consumers')
          .where('dag_id', '=', dagId)
          .where('asset_uri', 'in', removedUris)
          .execute();
      }
      const registeredAt = new Date().toISOString();
      for (const assetUri of targetUris) {
        if (existingUris.has(assetUri)) {
          continue;
        }
        await transaction
          .insertInto('asset_dag_consumers')
          .values({ dag_id: dagId, asset_uri: assetUri, registered_at: registeredAt })
          .onConflict((conflict) => conflict.columns(['dag_id', 'asset_uri']).doNothing())
          .execute();
      }
      if (resetExisting || removedUris.length > 0) {
        await deleteOrphanedAssetDagRunQueueRows(transaction, dagId);
      }
    });
  }

  async #syncDagAssetAliasConsumers(
    dagId: string,
    aliasNames: readonly string[],
    resetExisting = false,
  ): Promise<void> {
    const targets = [...new Set(aliasNames)];
    await this.db.transaction().execute(async (transaction) => {
      const existingRows = await transaction
        .selectFrom('asset_alias_dag_consumers')
        .select('alias_name')
        .where('dag_id', '=', dagId)
        .execute();
      const existing = new Set(existingRows.map((row) => row.alias_name));
      if (resetExisting) {
        await transaction.deleteFrom('asset_alias_dag_consumers').where('dag_id', '=', dagId).execute();
        existing.clear();
      }
      const targetSet = new Set(targets);
      const removed = [...existing].filter((name) => !targetSet.has(name));
      if (removed.length > 0) {
        await transaction.deleteFrom('asset_alias_dag_consumers')
          .where('dag_id', '=', dagId)
          .where('alias_name', 'in', removed)
          .execute();
      }
      const registeredAt = new Date().toISOString();
      for (const aliasName of targets) {
        await upsertAssetAlias(transaction, aliasName, registeredAt);
        if (existing.has(aliasName)) {
          continue;
        }
        await transaction.insertInto('asset_alias_dag_consumers')
          .values({ dag_id: dagId, alias_name: aliasName, registered_at: registeredAt })
          .onConflict((conflict) => conflict.columns(['dag_id', 'alias_name']).doNothing())
          .execute();
      }
      if (resetExisting || removed.length > 0) {
        await deleteOrphanedAssetDagRunQueueRows(transaction, dagId);
      }
    });
  }

  async listAssets(options: AssetListOptions = {}): Promise<MetadataPage<AssetRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    if (options.onlyActive !== undefined && typeof options.onlyActive !== 'boolean') {
      throw new TypeError('Asset onlyActive must be a boolean.');
    }
    for (const [name, pattern] of [
      ['namePattern', options.namePattern], ['namePrefixPattern', options.namePrefixPattern],
      ['uriPattern', options.uriPattern], ['uriPrefixPattern', options.uriPrefixPattern],
    ] as const) {
      if (pattern !== undefined && (typeof pattern !== 'string' || pattern.length > 2_000)) {
        throw new TypeError('Asset ' + name + ' must be a string no longer than 2000 characters.');
      }
    }
    const uris = [...new Set(options.uri ?? [])];
    const dagIds = [...new Set(options.dagIds ?? [])];
    if ([...uris, ...dagIds].some((value) => typeof value !== 'string')) {
      throw new TypeError('Asset URI and DAG ID filters must contain strings.');
    }
    const sortColumns: Readonly<Record<string, Expression<unknown>>> = {
      id: sql.ref('api_id.asset_id'),
      name: sql`coalesce(asset.name, asset.uri)`,
      uri: sql.ref('asset.uri'),
      created_at: sql.ref('asset.created_at'),
      updated_at: sql.ref('asset.updated_at'),
    };
    const orderBy = options.orderBy ?? ['id'];
    if (orderBy.length === 0 || orderBy.length > 10 || orderBy.some((field) =>
      typeof field !== 'string' || !Object.hasOwn(sortColumns, field.replace(/^-/, '')))) {
      throw new TypeError('Asset order_by contains an unsupported field.');
    }
    await this.initialize();
    let query = this.db.selectFrom('assets as asset')
      .innerJoin('asset_api_ids as api_id', 'api_id.asset_uri', 'asset.uri')
      .where((options.onlyActive ?? true)
        ? sql<boolean>`exists (
            select 1 from asset_dag_references as reference
            join dags as dag on dag.dag_id = reference.dag_id
            where reference.asset_id = api_id.asset_id and dag.is_stale = 0
          )`
        : sql<boolean>`1 = 1`);
    if (uris.length > 0) query = query.where('asset.uri', 'in', uris);
    if (dagIds.length > 0) {
      query = query.where(sql<boolean>`exists (
        select 1 from asset_dag_references as reference
        where reference.asset_id = api_id.asset_id
          and reference.dag_id in (${sql.join(dagIds)})
      )`);
    }
    for (const [column, pattern, prefix] of [
      [sql<string>`coalesce(asset.name, asset.uri)`, options.namePattern, false],
      [sql<string>`coalesce(asset.name, asset.uri)`, options.namePrefixPattern, true],
      [sql<string>`asset.uri`, options.uriPattern, false],
      [sql<string>`asset.uri`, options.uriPrefixPattern, true],
    ] as const) {
      if (pattern !== undefined) query = query.where(textPatternPredicate(column, pattern, prefix, this.databaseDialect === 'sqlite'));
    }
    const count = await query.select((expression) => expression.fn.countAll().as('count')).executeTakeFirstOrThrow();
    let page = query.select([
        'api_id.asset_id as asset_id',
        'asset.uri as uri',
        'asset.name as name',
        'asset.extra_json as extra_json',
        'asset.created_at as created_at',
        'asset.updated_at as updated_at',
      ]);
    for (const field of orderBy) {
      page = page.orderBy(sortColumns[field.replace(/^-/, '')]!, field.startsWith('-') ? 'desc' : 'asc');
    }
    if (!orderBy.some((field) => field.replace(/^-/, '') === 'id')) {
      page = page.orderBy('api_id.asset_id', orderBy[0]!.startsWith('-') ? 'desc' : 'asc');
    }
    const rows = await page.limit(limit).offset(offset).execute();
    return metadataPage(rows.map(mapAssetRecord), Number(count.count));
  }

  async listAssetDagReferencesForUris(assetUris: readonly string[]): Promise<readonly AssetDagReferenceRecord[]> {
    const uris = [...new Set(assetUris)];
    if (uris.length === 0) return Object.freeze([]);
    await this.initialize();
    const records: AssetDagReferenceRecord[] = [];
    for (let offset = 0; offset < uris.length; offset += 500) {
      const rows = await this.db.selectFrom('asset_dag_references as reference')
        .innerJoin('dags as dag', 'dag.dag_id', 'reference.dag_id')
        .innerJoin('asset_api_ids as asset', 'asset.asset_id', 'reference.asset_id')
        .selectAll('reference')
        .select('asset.asset_uri as asset_uri')
        .where('asset.asset_uri', 'in', uris.slice(offset, offset + 500))
        .where('dag.is_stale', '=', 0)
        .orderBy('reference.dag_id').orderBy('reference.reference_kind').orderBy('reference.task_id')
        .execute();
      for (const row of rows) records.push(Object.freeze({
        assetUri: row.asset_uri,
        dagId: row.dag_id,
        kind: row.reference_kind,
        taskId: row.task_id,
        teamName: row.team_name,
        createdAt: new Date(row.created_at),
        updatedAt: new Date(row.updated_at),
      }));
    }
    return Object.freeze(records);
  }

  async getAssetRecord(assetId: number): Promise<AssetRecord | null> {
    validateAssetId(assetId);
    await this.initialize();
    const row = await this.db
      .selectFrom('assets as asset')
      .innerJoin('asset_api_ids as api_id', 'api_id.asset_uri', 'asset.uri')
      .select([
        'api_id.asset_id as asset_id',
        'asset.uri as uri',
        'asset.name as name',
        'asset.extra_json as extra_json',
        'asset.created_at as created_at',
        'asset.updated_at as updated_at',
      ])
      .where('api_id.asset_id', '=', assetId)
      .executeTakeFirst();
    return row === undefined ? null : mapAssetRecord(row);
  }

  async getAssetRecordByUri(uri: string): Promise<AssetRecord | null> {
    validateNonEmptyString(uri, 'Asset URI', 2_000);
    await this.initialize();
    const row = await this.db
      .selectFrom('assets as asset')
      .innerJoin('asset_api_ids as api_id', 'api_id.asset_uri', 'asset.uri')
      .select([
        'api_id.asset_id as asset_id',
        'asset.uri as uri',
        'asset.name as name',
        'asset.extra_json as extra_json',
        'asset.created_at as created_at',
        'asset.updated_at as updated_at',
      ])
      .where('asset.uri', '=', uri)
      .executeTakeFirst();
    return row === undefined ? null : mapAssetRecord(row);
  }

  async getAssetRecordByName(name: string): Promise<AssetRecord | null> {
    validateNonEmptyString(name, 'Asset name', 2_000);
    await this.initialize();
    const row = await this.db
      .selectFrom('assets as asset')
      .innerJoin('asset_api_ids as api_id', 'api_id.asset_uri', 'asset.uri')
      .select([
        'api_id.asset_id as asset_id',
        'asset.uri as uri',
        'asset.name as name',
        'asset.extra_json as extra_json',
        'asset.created_at as created_at',
        'asset.updated_at as updated_at',
      ])
      .where('asset.name', '=', name)
      .executeTakeFirst();
    return row === undefined ? null : mapAssetRecord(row);
  }

  async listAssetAliases(options: AssetAliasListOptions = {}): Promise<MetadataPage<AssetAliasRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    for (const pattern of [options.namePattern, options.namePrefixPattern]) {
      if (pattern !== undefined && (typeof pattern !== 'string' || pattern.length > 2_000)) {
        throw new TypeError('Asset alias name patterns must be strings no longer than 2000 characters.');
      }
    }
    const orderBy = options.orderBy ?? ['id'];
    if (orderBy.length === 0 || orderBy.length > 10 ||
        orderBy.some((field) => typeof field !== 'string' || !['id', 'name'].includes(field.replace(/^-/, '')))) {
      throw new TypeError('Asset alias order_by contains an unsupported field.');
    }
    await this.initialize();
    let query = this.db.selectFrom('asset_aliases as alias')
      .innerJoin('asset_alias_api_ids as api_id', 'api_id.alias_name', 'alias.alias_name');
    for (const [pattern, prefix] of [[options.namePattern, false], [options.namePrefixPattern, true]] as const) {
      if (pattern !== undefined) {
        query = query.where(textPatternPredicate(sql<string>`alias.alias_name`, pattern, prefix,
          this.databaseDialect === 'sqlite'));
      }
    }
    const count = await query.select((expression) => expression.fn.countAll().as('count')).executeTakeFirstOrThrow();
    let page = query.select([
        'api_id.alias_id as alias_id',
        'alias.alias_name as alias_name',
        'alias.created_at as created_at',
        'alias.updated_at as updated_at',
      ]);
    for (const field of orderBy) {
      page = page.orderBy(field.replace(/^-/, '') === 'id' ? 'api_id.alias_id' : 'alias.alias_name',
        field.startsWith('-') ? 'desc' : 'asc');
    }
    if (!orderBy.some((field) => field.replace(/^-/, '') === 'id')) {
      page = page.orderBy('api_id.alias_id', orderBy[0]!.startsWith('-') ? 'desc' : 'asc');
    }
    const rows = await page.limit(limit).offset(offset).execute();
    return metadataPage(rows.map(mapAssetAliasRecord), Number(count.count));
  }

  async getAssetAliasRecord(assetAliasId: number): Promise<AssetAliasRecord | null> {
    validateAssetId(assetAliasId);
    await this.initialize();
    const row = await this.db.selectFrom('asset_aliases as alias')
      .innerJoin('asset_alias_api_ids as api_id', 'api_id.alias_name', 'alias.alias_name')
      .select([
        'api_id.alias_id as alias_id',
        'alias.alias_name as alias_name',
        'alias.created_at as created_at',
        'alias.updated_at as updated_at',
      ])
      .where('api_id.alias_id', '=', assetAliasId)
      .executeTakeFirst();
    return row === undefined ? null : mapAssetAliasRecord(row);
  }

  async listAssetAliasesForAssetUris(
    assetUris: readonly string[],
  ): Promise<ReadonlyMap<string, readonly AssetAliasRecord[]>> {
    if (assetUris.length === 0) {
      return new Map();
    }
    await this.initialize();
    const rows = await this.db.selectFrom('asset_alias_event_links as link')
      .innerJoin('asset_events as event', 'event.event_id', 'link.event_id')
      .innerJoin('asset_aliases as alias', 'alias.alias_name', 'link.alias_name')
      .innerJoin('asset_alias_api_ids as api_id', 'api_id.alias_name', 'alias.alias_name')
      .select([
        'event.asset_uri as asset_uri',
        'api_id.alias_id as alias_id',
        'alias.alias_name as alias_name',
        'alias.created_at as created_at',
        'alias.updated_at as updated_at',
      ])
      .where('event.asset_uri', 'in', [...new Set(assetUris)])
      .orderBy('api_id.alias_id')
      .execute();
    const aliasesByUri = new Map<string, Map<string, AssetAliasRecord>>();
    for (const row of rows) {
      const aliases = aliasesByUri.get(row.asset_uri) ?? new Map<string, AssetAliasRecord>();
      aliases.set(row.alias_name, mapAssetAliasRecord(row));
      aliasesByUri.set(row.asset_uri, aliases);
    }
    return new Map([...aliasesByUri].map(([uri, aliases]) => [uri, Object.freeze([...aliases.values()])]));
  }

  async getAssetResponseMetadataForUris(
    assetUris: readonly string[],
  ): Promise<ReadonlyMap<string, AssetResponseMetadata>> {
    const uris = [...new Set(assetUris)];
    if (uris.length === 0) return new Map();
    await this.initialize();
    const result = new Map<string, {
      watchers: { name: string; triggerId: number; createdAt: Date }[];
      lastEvent: AssetResponseMetadata['lastEvent'];
    }>();
    for (let offset = 0; offset < uris.length; offset += 500) {
      const batch = uris.slice(offset, offset + 500);
      const [assets, watchers] = await Promise.all([
        this.db.selectFrom('assets as asset')
          .select('asset.uri as asset_uri')
          .select((expression) => [
            expression.selectFrom('asset_events as event')
              .innerJoin('asset_event_api_ids as api_id', 'api_id.event_id', 'event.event_id')
              .select('api_id.id')
              .whereRef('event.asset_uri', '=', 'asset.uri')
              .orderBy('event.timestamp', 'desc').orderBy('api_id.id', 'desc')
              .limit(1).as('last_event_id'),
            expression.selectFrom('asset_events as event')
              .innerJoin('asset_event_api_ids as api_id', 'api_id.event_id', 'event.event_id')
              .select('event.timestamp')
              .whereRef('event.asset_uri', '=', 'asset.uri')
              .orderBy('event.timestamp', 'desc').orderBy('api_id.id', 'desc')
              .limit(1).as('last_event_timestamp'),
          ])
          .where('asset.uri', 'in', batch).execute(),
        this.db.selectFrom('asset_watchers as watcher')
          .innerJoin('trigger_api_ids as api_id', 'api_id.asset_watcher_id', 'watcher.watcher_id')
          .select([
            'watcher.asset_uri as asset_uri', 'watcher.watcher_name as name',
            'watcher.created_at as created_at', 'api_id.api_id as trigger_id',
          ])
          .where('watcher.asset_uri', 'in', batch)
          .orderBy('api_id.api_id').execute(),
      ]);
      for (const asset of assets) {
        result.set(asset.asset_uri, {
          watchers: [],
          lastEvent: asset.last_event_id === null || asset.last_event_timestamp === null
            ? null
            : Object.freeze({ id: asset.last_event_id, timestamp: new Date(asset.last_event_timestamp) }),
        });
      }
      for (const watcher of watchers) {
        result.get(watcher.asset_uri)?.watchers.push(Object.freeze({
          name: watcher.name,
          triggerId: watcher.trigger_id,
          createdAt: new Date(watcher.created_at),
        }));
      }
    }
    return new Map([...result].map(([uri, metadata]) => [uri, Object.freeze({
      watchers: Object.freeze(metadata.watchers),
      lastEvent: metadata.lastEvent,
    })]));
  }

  async syncAssetWatcherDefinitions(
    assets: readonly AssetDefinition[],
    syncedAt = new Date(),
  ): Promise<void> {
    await this.#syncAssetWatcherDefinitions(assets, syncedAt);
  }

  async syncRegisteredAssetWatcherDefinitions(syncedAt = new Date()): Promise<void> {
    await this.#syncAssetWatcherDefinitions(null, syncedAt);
  }

  async #syncAssetWatcherDefinitions(
    suppliedAssets: readonly AssetDefinition[] | null,
    syncedAt: Date,
  ): Promise<void> {
    if (Number.isNaN(syncedAt.getTime())) {
      throw new TypeError('Asset watcher sync time must be a valid Date.');
    }
    const timestamp = syncedAt.toISOString();
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      if (this.databaseDialect === 'postgresql') {
        // Serialize watcher reconciliation across independent processors.
        await sql`select pg_advisory_xact_lock(1835101542, 1729)`.execute(transaction);
      }
      let assets = suppliedAssets;
      if (assets === null) {
        const dags = await transaction.selectFrom('dags')
          .select('definition_json').where('is_stale', '=', 0).execute();
        assets = dags.flatMap((row) => parseJson<DAGDefinition>(row.definition_json, 'DAG definition').assets ?? []);
      }
      const desired = new Map<string, {
        readonly watcherId: string;
        readonly asset: AssetDefinition;
        readonly watcher: AssetWatcherDefinition;
        readonly specification: EventTriggerSpecification;
        readonly argsJson: string;
        readonly extraJson: string;
      }>();
      for (const asset of assets) {
        for (const watcher of asset.watchers ?? []) {
          const specification = normalizeEventTriggerSpecification(watcher.trigger);
          const watcherId = createHash('sha256')
            .update(asset.uri)
            .update('\u0000')
            .update(watcher.name)
            .digest('hex');
          const definition = {
            watcherId,
            asset,
            watcher,
            specification,
            argsJson: serializeJson(specification.args, 'asset watcher trigger arguments'),
            extraJson: serializeJson(
              normalizeAssetExtra(asset.extra, 'Asset extra'),
              'asset extra',
            ),
          };
          const previous = desired.get(watcherId);
          if (
            previous !== undefined &&
            (
              previous.specification.type !== specification.type ||
              previous.argsJson !== definition.argsJson
            )
          ) {
            throw new Error(
              `Asset "${asset.uri}" declares watcher "${watcher.name}" with different trigger specifications.`,
            );
          }
          desired.set(watcherId, definition);
        }
      }

      const rows = await transaction.selectFrom('asset_watchers').selectAll().execute();
      const existing = new Map(rows.map((row) => [row.watcher_id, row]));
      for (const row of rows) {
        if (!desired.has(row.watcher_id)) {
          await transaction
            .deleteFrom('asset_watchers')
            .where('watcher_id', '=', row.watcher_id)
            .execute();
        }
      }
      for (const definition of desired.values()) {
        const previous = existing.get(definition.watcherId);
        const assetName = definition.asset.name;
        if (previous === undefined) {
          await transaction
            .insertInto('asset_watchers')
            .values({
              watcher_id: definition.watcherId,
              asset_uri: definition.asset.uri,
              asset_name: assetName,
              asset_extra_json: definition.extraJson,
              watcher_name: definition.watcher.name,
              trigger_type: definition.specification.type,
              args_json: definition.argsJson,
              state: 'waiting',
              consecutive_failures: 0,
              next_attempt_at: null,
              error_json: null,
              lease_owner: null,
              lease_expires_at: null,
              created_at: timestamp,
              updated_at: timestamp,
            })
            .onConflict((conflict) => conflict.column('watcher_id').doNothing())
            .execute();
          const mapping = await transaction.insertInto('trigger_api_ids')
            .values({ asset_watcher_id: definition.watcherId })
            .onConflict((conflict) => conflict.column('asset_watcher_id').doNothing())
            .returning('api_id').executeTakeFirst();
          if (mapping !== undefined) await insertWatcherTriggerLog(transaction, definition.watcherId, 'created', timestamp);
          continue;
        }
        const triggerChanged =
          previous.trigger_type !== definition.specification.type ||
          previous.args_json !== definition.argsJson;
        const assetChanged =
          previous.asset_name !== assetName ||
          previous.asset_extra_json !== definition.extraJson;
        if (!triggerChanged && !assetChanged) {
          continue;
        }
        await transaction
          .updateTable('asset_watchers')
          .set({
            asset_name: assetName,
            asset_extra_json: definition.extraJson,
            watcher_name: definition.watcher.name,
            trigger_type: definition.specification.type,
            args_json: definition.argsJson,
            ...(triggerChanged ? {
              state: 'waiting' as const,
              consecutive_failures: 0,
              next_attempt_at: null,
              error_json: null,
              lease_owner: null,
              lease_expires_at: null,
            } : {}),
            updated_at: timestamp,
          })
          .where('watcher_id', '=', definition.watcherId)
          .execute();
      }
    });
  }

  async listAssetWatchersForExecution(
    now = new Date(),
    limit = 100,
  ): Promise<readonly AssetWatcherRecord[]> {
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Triggerer time must be a valid Date.');
    }
    validateLimit(limit);
    await this.initialize();
    const nowIso = now.toISOString();
    const rows = await this.db
      .selectFrom('asset_watchers')
      .selectAll()
      .where((expression) => expression.or([
        expression('state', '=', 'waiting'),
        expression.and([
          expression('state', '=', 'running'),
          expression('lease_expires_at', '<=', nowIso),
        ]),
        expression.and([
          expression('state', '=', 'failed'),
          expression('next_attempt_at', '<=', nowIso),
        ]),
      ]))
      .orderBy('created_at')
      .orderBy('watcher_id')
      .limit(limit)
      .execute();
    return Object.freeze(rows.map(mapAssetWatcherRecord));
  }

  async claimAssetWatcherForExecution(
    watcherId: string,
    owner: string,
    now: Date,
    leaseExpiresAt: Date,
    triggererId = owner,
  ): Promise<AssetWatcherRecord | null> {
    validateTriggerClaim(watcherId, owner, now, leaseExpiresAt);
    validateNonEmptyString(triggererId, 'Triggerer instance ID', 250);
    await this.initialize();
    const nowIso = now.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const claimed = await transaction
        .updateTable('asset_watchers')
        .set({
          state: 'running',
          lease_owner: owner,
          triggerer_instance_id: triggererId,
          lease_expires_at: leaseExpiresAt.toISOString(),
          next_attempt_at: null,
          updated_at: nowIso,
        })
        .where('watcher_id', '=', watcherId)
        .where((expression) => expression.or([
          expression('state', '=', 'waiting'),
          expression.and([
            expression('state', '=', 'running'),
            expression('lease_expires_at', '<=', nowIso),
          ]),
          expression.and([
            expression('state', '=', 'failed'),
            expression('next_attempt_at', '<=', nowIso),
          ]),
        ]))
        .executeTakeFirst();
      if (claimed.numUpdatedRows === 0n) {
        return null;
      }
      const row = await transaction
        .selectFrom('asset_watchers')
        .selectAll()
        .where('watcher_id', '=', watcherId)
        .executeTakeFirst();
      if (row === undefined) return null;
      await insertWatcherTriggerLog(transaction, watcherId, 'claimed', nowIso);
      return mapAssetWatcherRecord(row);
    });
  }

  async renewAssetWatcherLease(watcherId: string, owner: string, leaseExpiresAt: Date): Promise<boolean> {
    if (typeof watcherId !== 'string' || watcherId.length === 0) {
      throw new TypeError('Asset watcher identifier must not be empty.');
    }
    if (typeof owner !== 'string' || owner.length === 0) {
      throw new TypeError('Asset watcher lease owner must not be empty.');
    }
    if (Number.isNaN(leaseExpiresAt.getTime())) {
      throw new TypeError('Asset watcher lease expiration must be a valid Date.');
    }
    await this.initialize();
    const result = await this.db
      .updateTable('asset_watchers')
      .set({ lease_expires_at: leaseExpiresAt.toISOString() })
      .where('watcher_id', '=', watcherId)
      .where('state', '=', 'running')
      .where('lease_owner', '=', owner)
      .where('lease_expires_at', '>', new Date().toISOString())
      .executeTakeFirst();
    return result.numUpdatedRows > 0n;
  }

  async releaseAssetWatcherExecution(watcherId: string, owner: string): Promise<void> {
    await this.initialize();
    const now = new Date().toISOString();
    await updateWatcherWithLog(this.db, watcherId, owner, {
        state: 'waiting',
        next_attempt_at: null,
        lease_owner: null,
        lease_expires_at: null,
        updated_at: now,
      }, 'released', now);
  }

  async finishAssetWatcherExecution(
    watcherId: string,
    owner: string,
    finishedAt = new Date(),
  ): Promise<boolean> {
    if (Number.isNaN(finishedAt.getTime())) {
      throw new TypeError('Asset watcher finish time must be a valid Date.');
    }
    await this.initialize();
    return updateWatcherWithLog(this.db, watcherId, owner, {
        state: 'waiting',
        consecutive_failures: 0,
        next_attempt_at: null,
        error_json: null,
        lease_owner: null,
        lease_expires_at: null,
        updated_at: finishedAt.toISOString(),
      }, 'released', finishedAt.toISOString());
  }

  async failAssetWatcherExecution(
    watcherId: string,
    owner: string,
    error: TaskFailure,
    failedAt = new Date(),
    retryAt?: Date,
  ): Promise<boolean> {
    if (Number.isNaN(failedAt.getTime())) {
      throw new TypeError('Asset watcher failure time must be a valid Date.');
    }
    const nextAttemptAt = retryAt ?? new Date(failedAt.getTime() + 1000);
    if (Number.isNaN(nextAttemptAt.getTime())) {
      throw new TypeError('Asset watcher retry time must be a valid Date.');
    }
    await this.initialize();
    return updateWatcherWithLog(this.db, watcherId, owner, {
        state: 'failed',
        consecutive_failures: sql<number>`consecutive_failures + 1`,
        next_attempt_at: nextAttemptAt.toISOString(),
        error_json: serializeJson(error, 'asset watcher error'),
        lease_owner: null,
        lease_expires_at: null,
        updated_at: failedAt.toISOString(),
      }, 'failed', failedAt.toISOString());
  }

  async writeAssetWatcherTriggerLog(watcherId: string, owner: string, message: string): Promise<boolean> {
    validateTriggerLogMessage(message);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const now = new Date().toISOString();
      const locked = await transaction.updateTable('asset_watchers').set({ lease_owner: sql.ref('lease_owner') })
        .where('watcher_id', '=', watcherId).where('state', '=', 'running')
        .where('lease_owner', '=', owner).where('lease_expires_at', '>', now).executeTakeFirst();
      if (locked.numUpdatedRows === 0n) return false;
      await insertWatcherTriggerLog(transaction, watcherId, 'message', now, message);
      return true;
    });
  }

  async fireAssetWatcherEvent(
    watcherId: string,
    owner: string,
    payload: JsonValue,
    partitionKey: string | null = null,
    firedAt = new Date(),
  ): Promise<boolean> {
    if (Number.isNaN(firedAt.getTime())) {
      throw new TypeError('Asset watcher event time must be a valid Date.');
    }
    const safePayload = cloneJsonValue(payload, 'Asset watcher event payload');
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const locked = await transaction.updateTable('asset_watchers')
        .set({ lease_owner: sql.ref('lease_owner') })
        .where('watcher_id', '=', watcherId).where('state', '=', 'running')
        .where('lease_owner', '=', owner).where('lease_expires_at', '>', new Date().toISOString())
        .executeTakeFirst();
      if (locked.numUpdatedRows === 0n) return false;
      const row = await transaction
        .selectFrom('asset_watchers')
        .selectAll()
        .where('watcher_id', '=', watcherId)
        .where('state', '=', 'running')
        .where('lease_owner', '=', owner)
        .where('lease_expires_at', '>', firedAt.toISOString())
        .executeTakeFirst();
      if (row === undefined) {
        return false;
      }
      const assetExtra = parseJson<Readonly<Record<string, unknown>>>(
        row.asset_extra_json,
        'asset extra',
      );
      const asset = new Asset(row.asset_uri, {
        ...(row.asset_name === null ? {} : { name: row.asset_name }),
        extra: assetExtra,
      });
      await insertAssetEvent(transaction, {
        asset,
        eventId: randomUUID(),
        timestamp: firedAt,
        partitionKey,
        extra: Object.freeze({ from_trigger: true, payload: safePayload }),
      });
      await transaction.updateTable('asset_watchers')
        .set({ consecutive_failures: 0, error_json: null, updated_at: firedAt.toISOString() })
        .where('watcher_id', '=', watcherId).execute();
      await insertWatcherTriggerLog(transaction, watcherId, 'fired', firedAt.toISOString());
      return true;
    });
  }

  async createAssetEvent(input: AssetEventInput): Promise<AssetEventRecord> {
    await this.initialize();
    const timestamp = input.timestamp ?? new Date();
    if (Number.isNaN(timestamp.getTime())) {
      throw new TypeError('Asset event timestamp must be a valid Date.');
    }
    const eventId = input.eventId ?? randomUUID();
    if (eventId.length === 0) {
      throw new TypeError('Asset event ID must not be empty.');
    }
    return this.db.transaction().execute((transaction) =>
      insertAssetEvent(transaction, { ...input, eventId, timestamp }),
    );
  }

  async listAssetEventRecords(
    assetId?: number,
    options: AssetEventListOptions = {},
  ): Promise<MetadataPage<AssetEventRecord>> {
    await this.initialize();
    if (options.partitionKeyRegexpPattern === undefined) {
      return this.#listAssetEventRecords(this.db, assetId, options);
    }
    if (typeof options.partitionKeyRegexpPattern !== 'string') {
      throw new TypeError('Asset event partition key regular expression must be a string.');
    }
    const timeout = options.regexpQueryTimeoutMs ?? 0;
    if (!Number.isSafeInteger(timeout) || timeout <= 0 || timeout > 2_147_483_647) {
      throw new RangeError('Regexp query filters are disabled. Configure a positive regexp query timeout to enable them.');
    }
    if (this.databaseDialect === 'sqlite') {
      return this.#listAssetEventRecords(this.db, assetId, options);
    }
    try {
      return await this.db.transaction().execute(async (transaction) => {
        await sql`select set_config('statement_timeout', ${String(timeout)}, true)`.execute(transaction);
        await sql`select '' ~ ${options.partitionKeyRegexpPattern}`.execute(transaction);
        return this.#listAssetEventRecords(transaction, assetId, options);
      });
    } catch (error) {
      const code = (error as { code?: string } | null)?.code;
      if (code === '2201B') throw new TypeError('Invalid asset event partition key regular expression.');
      if (code === '57014') throw new RangeError('Asset event partition key regular expression exceeded its timeout.');
      throw error;
    }
  }

  async #listAssetEventRecords(
    database: Kysely<MetadataDatabase>, assetId: number | undefined, options: AssetEventListOptions,
  ): Promise<MetadataPage<AssetEventRecord>> {
    if (assetId !== undefined) {
      validateAssetId(assetId);
    }
    const { limit, offset } = normalizePageOptions(options);
    const sortFields = resolveAssetEventSortFields(options.orderBy);
    const filters = [
      ['event.source_dag_id', options.sourceDagId],
      ['event.source_run_id', options.sourceRunId],
      ['event.source_map_index', options.sourceMapIndex],
      ['event.source_task_instance_id', options.sourceTaskInstanceId === undefined
        ? undefined : normalizeAssetEventTaskInstanceId(options.sourceTaskInstanceId)],
      ['event.partition_key', options.partitionKey],
    ] as const;
    if (options.sourceMapIndex !== undefined && !Number.isSafeInteger(options.sourceMapIndex)) {
      throw new TypeError('Asset event source map index must be a safe integer.');
    }
    for (const [column, value] of filters) {
      if (value !== undefined && column !== 'event.source_map_index' && typeof value !== 'string') {
        throw new TypeError('Asset event source and partition filters must be strings.');
      }
    }
    if (options.sourceTaskId !== undefined && typeof options.sourceTaskId !== 'string') {
      throw new TypeError('Asset event source task ID must be a string.');
    }
    let countQuery: any = database
      .selectFrom('asset_events as event')
      .innerJoin('asset_api_ids as asset_api', 'asset_api.asset_uri', 'event.asset_uri');
    let pageQuery = selectAssetEvent(database);
    if (options.namePattern !== undefined || options.namePrefixPattern !== undefined) {
      countQuery = countQuery.innerJoin('assets as asset', 'asset.uri', 'event.asset_uri');
      for (const [pattern, prefix] of [[options.namePattern, false], [options.namePrefixPattern, true]] as const) {
        if (pattern !== undefined) {
          if (typeof pattern !== 'string') throw new TypeError('Asset event name patterns must be strings.');
          const predicate = assetEventNamePredicate(pattern, prefix, this.databaseDialect === 'sqlite');
          countQuery = countQuery.where(predicate);
          pageQuery = pageQuery.where(predicate);
        }
      }
    }
    if (assetId !== undefined) {
      countQuery = countQuery.where('asset_api.asset_id', '=', assetId);
      pageQuery = pageQuery.where('asset_api.asset_id', '=', assetId);
    }
    for (const [column, value] of filters) {
      if (value !== undefined) {
        countQuery = countQuery.where(column, '=', value);
        pageQuery = pageQuery.where(column, '=', value);
      }
    }
    if (options.sourceTaskId !== undefined) {
      const taskId = options.sourceTaskId;
      const prefix = taskId + '\u001f';
      const predicate = sql<boolean>`(
        event.source_task_id = ${taskId} or
        substr(event.source_task_id, 1, length(${prefix})) = ${prefix}
      )`;
      countQuery = countQuery.where(predicate);
      pageQuery = pageQuery.where(predicate);
    }
    for (const [operator, value] of [
      ['>=', options.timestampGte], ['>', options.timestampGt],
      ['<=', options.timestampLte], ['<', options.timestampLt],
    ] as const) {
      if (value !== undefined) {
        if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
          throw new TypeError('Asset event timestamp filters must be valid Dates.');
        }
        countQuery = countQuery.where('event.timestamp', operator, value.toISOString());
        pageQuery = pageQuery.where('event.timestamp', operator, value.toISOString());
      }
    }
    if (options.extra !== undefined) {
      if (options.extra === null || typeof options.extra !== 'object' || Array.isArray(options.extra) ||
          Object.values(options.extra).some((value) => typeof value !== 'string')) {
        throw new TypeError('Asset event extra filters must map keys to strings.');
      }
      for (const [key, value] of Object.entries(options.extra)) {
        const predicate = this.databaseDialect === 'sqlite'
          ? sql<boolean>`exists (
              select 1 from json_each(event.extra_json, '$.value') as entry
              where entry.key = ${key} and entry.type = 'text' and entry.value = ${value}
            )`
          : sql<boolean>`((cast(event.extra_json as jsonb) -> 'value') -> ${key}::text) = to_jsonb(${value}::text)`;
        countQuery = countQuery.where(predicate);
        pageQuery = pageQuery.where(predicate);
      }
    }
    if (options.partitionKeyRegexpPattern !== undefined && this.databaseDialect === 'postgresql') {
      const predicate = sql<boolean>`event.partition_key ~ ${options.partitionKeyRegexpPattern}`;
      countQuery = countQuery.where(predicate);
      pageQuery = pageQuery.where(predicate);
    }
    for (const { column, descending } of sortFields) {
      if (column !== 'event.timestamp') {
        pageQuery = pageQuery.orderBy(sql`case when ${sql.ref(column)} is null then 1 else 0 end`, descending ? 'desc' : 'asc');
      }
      pageQuery = pageQuery.orderBy(column, descending ? 'desc' : 'asc');
    }
    pageQuery = pageQuery.orderBy('event_api.id', sortFields[0]?.descending ? 'desc' : 'asc');
    if (options.partitionKeyRegexpPattern !== undefined && this.databaseDialect === 'sqlite') {
      const { rows, count } = await filterAssetEventRowsByRegex(
        pageQuery, options.partitionKeyRegexpPattern, options.regexpQueryTimeoutMs!, limit, offset,
      );
      return metadataPage(rows.map(mapAssetEventRecord), count);
    }
    const count = await countQuery
      .select((expression: any) => expression.fn.countAll().as('count'))
      .executeTakeFirstOrThrow();
    const rows = await pageQuery.limit(limit).offset(offset).execute();
    return metadataPage(rows.map(mapAssetEventRecord), Number(count.count));
  }

  async listQueuedAssetEvents(
    options: AssetQueuedEventListOptions = {},
  ): Promise<MetadataPage<AssetQueuedEventRecord>> {
    if (options.assetId !== undefined) {
      validateAssetId(options.assetId);
    }
    if (options.before !== undefined && Number.isNaN(options.before.getTime())) {
      throw new TypeError('Queued asset event cutoff must be a valid Date.');
    }
    const { limit, offset } = normalizePageOptions(options);
    await this.initialize();
    let countQuery: any = this.db
      .selectFrom('asset_dag_run_queue as queue')
      .innerJoin('asset_events as event', 'event.event_id', 'queue.asset_event_id')
      .innerJoin('asset_api_ids as asset_api', 'asset_api.asset_uri', 'event.asset_uri')
      .innerJoin('dags as dag', 'dag.dag_id', 'queue.target_dag_id');
    let pageQuery: any = countQuery.select([
      'queue.target_dag_id as dag_id',
      'asset_api.asset_id as asset_id',
      'queue.created_at as created_at',
      'dag.dag_id as dag_display_name',
    ]);
    if (options.assetId !== undefined) {
      countQuery = countQuery.where('asset_api.asset_id', '=', options.assetId);
      pageQuery = pageQuery.where('asset_api.asset_id', '=', options.assetId);
    }
    if (options.dagId !== undefined) {
      countQuery = countQuery.where('queue.target_dag_id', '=', options.dagId);
      pageQuery = pageQuery.where('queue.target_dag_id', '=', options.dagId);
    }
    if (options.before !== undefined) {
      const before = options.before.toISOString();
      countQuery = countQuery.where('queue.created_at', '<', before);
      pageQuery = pageQuery.where('queue.created_at', '<', before);
    }
    const count = await countQuery
      .select((expression: any) => expression.fn.countAll().as('count'))
      .executeTakeFirstOrThrow();
    const rows = await pageQuery
      .orderBy('queue.created_at')
      .orderBy('queue.target_dag_id')
      .orderBy('queue.asset_event_id')
      .limit(limit)
      .offset(offset)
      .execute();
    return metadataPage(rows.map((row: {
      readonly dag_id: string;
      readonly asset_id: number;
      readonly created_at: string;
      readonly dag_display_name: string;
    }) => Object.freeze({
      dagId: row.dag_id,
      assetId: row.asset_id,
      createdAt: new Date(row.created_at),
      dagDisplayName: row.dag_display_name,
    })), Number(count.count));
  }

  async getQueuedAssetEvent(
    dagId: string,
    assetId: number,
    before?: Date,
  ): Promise<AssetQueuedEventRecord | null> {
    const page = await this.listQueuedAssetEvents({
      dagId,
      assetId,
      ...(before === undefined ? {} : { before }),
      limit: 1,
    });
    return page.items[0] ?? null;
  }

  async deleteQueuedAssetEvents(options: Omit<AssetQueuedEventListOptions, 'limit' | 'offset'> = {}): Promise<number> {
    if (options.assetId !== undefined) {
      validateAssetId(options.assetId);
    }
    if (options.before !== undefined && Number.isNaN(options.before.getTime())) {
      throw new TypeError('Queued asset event cutoff must be a valid Date.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      let matchQuery: any = transaction
        .selectFrom('asset_dag_run_queue as queue')
        .innerJoin('asset_events as event', 'event.event_id', 'queue.asset_event_id')
        .innerJoin('asset_api_ids as asset_api', 'asset_api.asset_uri', 'event.asset_uri')
        .select(['queue.target_dag_id as target_dag_id', 'queue.asset_event_id as asset_event_id']);
      if (options.assetId !== undefined) {
        matchQuery = matchQuery.where('asset_api.asset_id', '=', options.assetId);
      }
      if (options.dagId !== undefined) {
        matchQuery = matchQuery.where('queue.target_dag_id', '=', options.dagId);
      }
      if (options.before !== undefined) {
        matchQuery = matchQuery.where('queue.created_at', '<', options.before.toISOString());
      }
      const queuedRows = await matchQuery.execute() as readonly {
        readonly target_dag_id: string;
        readonly asset_event_id: string;
      }[];
      if (queuedRows.length === 0) {
        return 0;
      }
      const dagIds = [...new Set(queuedRows.map((row) => row.target_dag_id))].sort();
      for (const dagId of dagIds) {
        if (!(await lockDagForScheduling(transaction, dagId))) {
          return 0;
        }
      }
      const deletedRows = await deleteAssetDagRunQueueRows(transaction, queuedRows);
      return deletedRows.length;
    });
  }

  async listAssetStateStoreEntries(
    assetId: number,
    options: MetadataPageOptions = {},
  ): Promise<MetadataPage<AssetStateStoreEntry>> {
    validateAssetId(assetId);
    const { limit, offset } = normalizePageOptions(options);
    await this.initialize();
    const [count, rows] = await Promise.all([
      this.db.selectFrom('asset_state_store')
        .where('asset_id', '=', assetId)
        .select((expression) => expression.fn.countAll().as('count'))
        .executeTakeFirstOrThrow(),
      this.db.selectFrom('asset_state_store')
        .selectAll()
        .where('asset_id', '=', assetId)
        .orderBy('key')
        .limit(limit)
        .offset(offset)
        .execute(),
    ]);
    return metadataPage(rows.map(mapAssetStateStoreEntry), Number(count.count));
  }

  async getAssetStateStoreEntry(assetId: number, key: string): Promise<AssetStateStoreEntry | null> {
    validateAssetId(assetId);
    validateAssetStateStoreKey(key);
    await this.initialize();
    const row = await this.db.selectFrom('asset_state_store')
      .selectAll()
      .where('asset_id', '=', assetId)
      .where('key', '=', key)
      .executeTakeFirst();
    return row === undefined ? null : mapAssetStateStoreEntry(row);
  }

  async hasAssetStateStoreEntry(assetId: number, key: string): Promise<boolean> {
    validateAssetId(assetId);
    validateAssetStateStoreKey(key);
    await this.initialize();
    const row = await this.db.selectFrom('asset_state_store')
      .select('key')
      .where('asset_id', '=', assetId)
      .where('key', '=', key)
      .executeTakeFirst();
    return row !== undefined;
  }

  async getAssetStateStoreEntryByUri(uri: string, key: string): Promise<AssetStateStoreEntry | null> {
    validateNonEmptyString(uri, 'Asset URI', 2_000);
    validateAssetStateStoreKey(key);
    await this.initialize();
    const row = await this.db.selectFrom('asset_state_store as state')
      .innerJoin('asset_api_ids as asset', 'asset.asset_id', 'state.asset_id')
      .selectAll('state')
      .where('asset.asset_uri', '=', uri)
      .where('state.key', '=', key)
      .executeTakeFirst();
    return row === undefined ? null : mapAssetStateStoreEntry(row);
  }

  async getWatcherAssetStateStoreEntry(
    watcherId: string,
    owner: string,
    key: string,
    now = new Date(),
  ): Promise<AssetStateStoreEntry | null> {
    validateNonEmptyString(watcherId, 'Asset watcher ID', 250);
    validateNonEmptyString(owner, 'Asset watcher lease owner', 250);
    validateAssetStateStoreKey(key);
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Asset watcher state-store time must be a valid Date.');
    }
    await this.initialize();
    const assetId = await getLeasedAssetWatcherAssetId(this.db, watcherId, owner, now.toISOString());
    if (assetId === null) {
      throw new Error('Asset watcher execution lease is no longer active.');
    }
    return await this.getAssetStateStoreEntry(assetId, key);
  }

  async hasWatcherAssetStateStoreEntry(
    watcherId: string,
    owner: string,
    key: string,
    now = new Date(),
  ): Promise<boolean> {
    validateNonEmptyString(watcherId, 'Asset watcher ID', 250);
    validateNonEmptyString(owner, 'Asset watcher lease owner', 250);
    validateAssetStateStoreKey(key);
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Asset watcher state-store time must be a valid Date.');
    }
    await this.initialize();
    const assetId = await getLeasedAssetWatcherAssetId(this.db, watcherId, owner, now.toISOString());
    if (assetId === null) {
      throw new Error('Asset watcher execution lease is no longer active.');
    }
    return await this.hasAssetStateStoreEntry(assetId, key);
  }

  async setAssetStateStoreEntry(
    assetId: number,
    key: string,
    value: unknown,
    writer: AssetStateStoreWriterInput = { kind: 'api' },
    updatedAt = new Date(),
  ): Promise<boolean> {
    validateAssetId(assetId);
    validateAssetStateStoreKey(key);
    validateAssetStateStoreWriter(writer);
    if (Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('Asset state store update time must be a valid Date.');
    }
    const valueJson = serializeAssetStateStoreValue(value);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const asset = await transaction.selectFrom('asset_api_ids')
        .select('asset_id')
        .where('asset_id', '=', assetId)
        .executeTakeFirst();
      if (asset === undefined) {
        return false;
      }
      await upsertAssetStateStoreEntry(transaction, assetId, key, valueJson, writer, updatedAt.toISOString());
      return true;
    });
  }

  async setTaskAssetStateStoreEntry(
    scope: AssetStateStoreTaskScope,
    assetUri: string,
    key: string,
    value: unknown,
    updatedAt = new Date(),
  ): Promise<boolean> {
    validateAssetStateStoreTaskScope(scope);
    validateNonEmptyString(assetUri, 'Asset URI', 2_000);
    validateAssetStateStoreKey(key);
    if (Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('Asset state store update time must be a valid Date.');
    }
    const valueJson = serializeAssetStateStoreValue(value);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const asset = await transaction.selectFrom('asset_api_ids')
        .select('asset_id')
        .where('asset_uri', '=', assetUri)
        .executeTakeFirst();
      if (asset === undefined) {
        return false;
      }
      const taskInstance = await transaction.selectFrom('task_instances').where('is_current', '=', 1)
        .select('try_number')
        .where('dag_id', '=', scope.dagId)
        .where('run_id', '=', scope.runId)
        .where('task_id', '=', encodeStoredTaskId(scope.taskId, scope.regionId, scope.regionIndex))
        .where('map_index', '=', scope.mapIndex)
        .executeTakeFirst();
      if (taskInstance === undefined) {
        return false;
      }
      const storedTaskId = encodeStoredTaskId(scope.taskId, scope.regionId, scope.regionIndex);
      await transaction.insertInto('task_instance_asset_state_ids')
        .values({
          dag_id: scope.dagId,
          run_id: scope.runId,
          task_id: storedTaskId,
          map_index: scope.mapIndex,
          task_instance_id: randomUUID(),
        })
        .onConflict((conflict) => conflict.columns(['dag_id', 'run_id', 'task_id', 'map_index']).doNothing())
        .execute();
      const taskIdentity = await transaction.selectFrom('task_instance_asset_state_ids')
        .select('task_instance_id')
        .where('dag_id', '=', scope.dagId)
        .where('run_id', '=', scope.runId)
        .where('task_id', '=', storedTaskId)
        .where('map_index', '=', scope.mapIndex)
        .executeTakeFirstOrThrow();
      const writer: AssetStateStoreWriterInput = {
        kind: 'task',
        dagId: scope.dagId,
        runId: scope.runId,
        taskId: scope.taskId,
        mapIndex: scope.mapIndex,
        taskInstanceId: taskIdentity.task_instance_id,
        regionId: scope.regionId ?? null,
        regionIndex: scope.regionIndex ?? null,
        tryNumber: taskInstance.try_number,
      };
      await upsertAssetStateStoreEntry(transaction, asset.asset_id, key, valueJson, writer, updatedAt.toISOString());
      return true;
    });
  }

  async setWatcherAssetStateStoreEntry(
    watcherId: string,
    owner: string,
    key: string,
    value: unknown,
    updatedAt = new Date(),
  ): Promise<void> {
    validateNonEmptyString(watcherId, 'Asset watcher ID', 250);
    validateNonEmptyString(owner, 'Asset watcher lease owner', 250);
    validateAssetStateStoreKey(key);
    if (Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('Asset state store update time must be a valid Date.');
    }
    const valueJson = serializeAssetStateStoreValue(value);
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      const assetId = await getLeasedAssetWatcherAssetId(transaction, watcherId, owner, new Date().toISOString(), true);
      if (assetId === null) {
        throw new Error('Asset watcher execution lease is no longer active.');
      }
      await upsertAssetStateStoreEntry(
        transaction,
        assetId,
        key,
        valueJson,
        { kind: 'watcher' },
        updatedAt.toISOString(),
      );
    });
  }

  async deleteWatcherAssetStateStoreEntry(
    watcherId: string,
    owner: string,
    key: string,
    now = new Date(),
  ): Promise<void> {
    validateNonEmptyString(watcherId, 'Asset watcher ID', 250);
    validateNonEmptyString(owner, 'Asset watcher lease owner', 250);
    validateAssetStateStoreKey(key);
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Asset watcher state-store time must be a valid Date.');
    }
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      const assetId = await getLeasedAssetWatcherAssetId(transaction, watcherId, owner, new Date().toISOString(), true);
      if (assetId === null) {
        throw new Error('Asset watcher execution lease is no longer active.');
      }
      await transaction.deleteFrom('asset_state_store')
        .where('asset_id', '=', assetId)
        .where('key', '=', key)
        .execute();
    });
  }

  async clearWatcherAssetStateStore(watcherId: string, owner: string, now = new Date()): Promise<void> {
    validateNonEmptyString(watcherId, 'Asset watcher ID', 250);
    validateNonEmptyString(owner, 'Asset watcher lease owner', 250);
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Asset watcher state-store time must be a valid Date.');
    }
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      const assetId = await getLeasedAssetWatcherAssetId(transaction, watcherId, owner, new Date().toISOString(), true);
      if (assetId === null) {
        throw new Error('Asset watcher execution lease is no longer active.');
      }
      await transaction.deleteFrom('asset_state_store').where('asset_id', '=', assetId).execute();
    });
  }

  async deleteAssetStateStoreEntry(assetId: number, key: string): Promise<void> {
    validateAssetId(assetId);
    validateAssetStateStoreKey(key);
    await this.initialize();
    await this.db.deleteFrom('asset_state_store')
      .where('asset_id', '=', assetId)
      .where('key', '=', key)
      .execute();
  }

  async clearAssetStateStore(assetId: number): Promise<void> {
    validateAssetId(assetId);
    await this.initialize();
    await this.db.deleteFrom('asset_state_store').where('asset_id', '=', assetId).execute();
  }

  async deleteTaskAssetStateStoreEntry(scope: AssetStateStoreTaskScope, assetUri: string, key: string): Promise<boolean> {
    validateAssetStateStoreTaskScope(scope);
    validateNonEmptyString(assetUri, 'Asset URI', 2_000);
    validateAssetStateStoreKey(key);
    const asset = await this.getAssetRecordByUri(assetUri);
    if (asset === null) {
      return false;
    }
    await this.deleteAssetStateStoreEntry(asset.assetId, key);
    return true;
  }

  async clearTaskAssetStateStore(scope: AssetStateStoreTaskScope, assetUri: string): Promise<boolean> {
    validateAssetStateStoreTaskScope(scope);
    validateNonEmptyString(assetUri, 'Asset URI', 2_000);
    const asset = await this.getAssetRecordByUri(assetUri);
    if (asset === null) {
      return false;
    }
    await this.clearAssetStateStore(asset.assetId);
    return true;
  }

  async listAssetEvents(assetUris: readonly string[]): Promise<readonly AssetEvent[]> {
    if (assetUris.length === 0) {
      return Object.freeze([]);
    }
    await this.initialize();
    const rows = await selectAssetEvent(this.db)
      .where('event.asset_uri', 'in', [...new Set(assetUris)])
      .orderBy('event.timestamp')
      .orderBy('event.event_id')
      .execute();
    return loadAssetEventAliases(this.db, rows.map(mapAssetEvent));
  }

  async listAssetEventsForAliases(aliasNames: readonly string[]): Promise<readonly AssetEvent[]> {
    if (aliasNames.length === 0) {
      return Object.freeze([]);
    }
    await this.initialize();
    const rows = await selectAssetEvent(this.db)
      .innerJoin('asset_alias_event_links as alias_link', 'alias_link.event_id', 'event.event_id')
      .where('alias_link.alias_name', 'in', [...new Set(aliasNames)])
      .orderBy('event.timestamp')
      .orderBy('event.event_id')
      .execute();
    const uniqueEvents = new Map<string, AssetEvent>();
    for (const row of rows as AssetEventQueryRow[]) {
      uniqueEvents.set(row.event_id, mapAssetEvent(row));
    }
    return loadAssetEventAliases(this.db, [...uniqueEvents.values()]);
  }

  async listUnconsumedAssetEvents(
    consumerDagId: string,
    references: readonly AssetScheduleReference[],
    catchup = true,
    includeHistorical = false,
  ): Promise<readonly AssetEvent[]> {
    if (references.length === 0) {
      return Object.freeze([]);
    }
    await this.initialize();
    const assetUris = [...new Set(references.filter((reference) => reference.type === 'asset').map((reference) => reference.uri))];
    const aliasNames = [...new Set(references.filter((reference) => reference.type === 'asset_alias').map((reference) => reference.name))];
    const accessChecks = [];
    if (assetUris.length > 0) {
      accessChecks.push(sql<boolean>`exists (
        select 1 from asset_dag_consumers as consumer
        where consumer.dag_id = ${consumerDagId}
          and consumer.asset_uri = event.asset_uri
          and consumer.asset_uri in (${sql.join(assetUris.map((uri) => sql`${uri}`))})
      )`);
    }
    if (aliasNames.length > 0) {
      accessChecks.push(sql<boolean>`exists (
        select 1 from asset_alias_dag_consumers as consumer
        inner join asset_alias_event_links as alias_link on alias_link.alias_name = consumer.alias_name
        where consumer.dag_id = ${consumerDagId}
          and alias_link.event_id = event.event_id
          and consumer.alias_name in (${sql.join(aliasNames.map((name) => sql`${name}`))})
      )`);
    }
    let query = selectAssetEvent(this.db)
      .where(sql<boolean>`(${sql.join(accessChecks, sql` or `)})`)
      .where(assetEventTeamAccess(sql`${consumerDagId}`, this.databaseDialect === 'sqlite'))
      .where(sql<boolean>`not exists (
        select 1 from asset_event_consumptions as consumption
        where consumption.event_id = event.event_id
          and consumption.consumer_dag_id = ${consumerDagId}
      )`);
    if (!catchup || !includeHistorical) {
      query = query.where(sql<boolean>`exists (
        select 1 from asset_dag_run_queue as queued_event
        where queued_event.target_dag_id = ${consumerDagId}
          and queued_event.asset_event_id = event.event_id
      )`);
    }
    query = query.where(sql<boolean>`not exists (
      select 1 from asset_partition_key_logs as key_log
      inner join asset_partition_dag_runs as partition_run
        on partition_run.id = key_log.partition_dag_run_id
      where key_log.event_id = event.event_id
        and partition_run.dag_id = ${consumerDagId}
    )`).where(sql<boolean>`not exists (
      select 1 from asset_partition_run_event_links as partition_consumption
      where partition_consumption.event_id = event.event_id
        and partition_consumption.consumer_dag_id = ${consumerDagId}
    )`);
    const rows = await query
      .orderBy('event.timestamp')
      .orderBy('event.event_id')
      .execute();
    return loadAssetEventAliases(this.db, rows.map(mapAssetEvent));
  }

  async listPartitionedAssetCandidateEvents(
    consumerDagId: string,
    references: readonly AssetScheduleReference[],
  ): Promise<readonly AssetEvent[]> {
    if (references.length === 0) {
      return Object.freeze([]);
    }
    await this.initialize();
    const assetUris = [...new Set(references.filter((reference) => reference.type === 'asset').map((reference) => reference.uri))];
    const aliasNames = [...new Set(references.filter((reference) => reference.type === 'asset_alias').map((reference) => reference.name))];
    const accessChecks = [];
    if (assetUris.length > 0) {
      accessChecks.push(sql<boolean>`exists (
        select 1 from asset_dag_consumers as consumer
        where consumer.dag_id = ${consumerDagId}
          and consumer.asset_uri = event.asset_uri
          and consumer.asset_uri in (${sql.join(assetUris.map((uri) => sql`${uri}`))})
      )`);
    }
    if (aliasNames.length > 0) {
      accessChecks.push(sql<boolean>`exists (
        select 1 from asset_alias_dag_consumers as consumer
        inner join asset_alias_event_links as alias_link on alias_link.alias_name = consumer.alias_name
        where consumer.dag_id = ${consumerDagId}
          and alias_link.event_id = event.event_id
          and consumer.alias_name in (${sql.join(aliasNames.map((name) => sql`${name}`))})
      )`);
    }
    const rows = await selectAssetEvent(this.db)
      .where('event.partition_key', 'is not', null)
      .where(sql<boolean>`(${sql.join(accessChecks, sql` or `)})`)
      .where(assetEventTeamAccess(sql`${consumerDagId}`, this.databaseDialect === 'sqlite'))
      .where(sql<boolean>`exists (
        select 1 from asset_dag_run_queue as queued_event
        where queued_event.target_dag_id = ${consumerDagId}
          and queued_event.asset_event_id = event.event_id
      )`)
      .where(sql<boolean>`not exists (
        select 1 from asset_event_consumptions as consumption
        where consumption.event_id = event.event_id
          and consumption.consumer_dag_id = ${consumerDagId}
      )`)
      .orderBy('event.timestamp')
      .orderBy('event.event_id')
      .execute();
    return loadAssetEventAliases(this.db, rows.map(mapAssetEvent));
  }

  async preparePartitionedAssetSchedule(dagId: string, fingerprint: string, now = new Date()): Promise<boolean> {
    if (!/^[a-f0-9]{64}$/u.test(fingerprint) || !(now instanceof Date) || Number.isNaN(now.getTime())) {
      throw new TypeError('Partition schedule preparation requires a fingerprint and a valid date.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForAutomaticScheduling(transaction, dagId, 'asset_triggered')) ||
          await getCurrentPartitionedAssetFingerprint(transaction, dagId) !== fingerprint) return false;
      const stale = await transaction.selectFrom('asset_partition_dag_runs').select('id')
        .where('dag_id', '=', dagId).where('created_dag_run_id', 'is', null)
        .where((expression) => expression.or([
          expression('rollup_fingerprint', 'is', null),
          expression('rollup_fingerprint', '!=', fingerprint),
        ])).limit(1).executeTakeFirst();
      if (stale === undefined) return true;
      await sql`insert into asset_dag_run_queue (target_dag_id, asset_event_id, created_at)
        select distinct pending.dag_id, event.event_id, ${now.toISOString()}
        from asset_partition_dag_runs as pending
        inner join asset_partition_key_logs as key_log on key_log.partition_dag_run_id = pending.id
        inner join asset_events as event on event.event_id = key_log.event_id
        inner join dags as dag on dag.dag_id = pending.dag_id
        where pending.dag_id = ${dagId} and pending.created_dag_run_id is null
          and (pending.rollup_fingerprint is null or pending.rollup_fingerprint <> ${fingerprint})
          and ${assetEventTeamAccess(sql.ref('pending.dag_id'), this.databaseDialect === 'sqlite')}
          and (
            exists (select 1 from asset_dag_consumers as consumer
              where consumer.dag_id = pending.dag_id and consumer.asset_uri = event.asset_uri
                and (dag.catchup <> 0 or event.timestamp >= consumer.registered_at))
            or exists (select 1 from asset_alias_dag_consumers as consumer
              inner join asset_alias_event_links as alias_link on alias_link.alias_name = consumer.alias_name
              where consumer.dag_id = pending.dag_id and alias_link.event_id = event.event_id
                and (dag.catchup <> 0 or event.timestamp >= consumer.registered_at))
          )
        on conflict (target_dag_id, asset_event_id) do nothing`.execute(transaction);
      await transaction.deleteFrom('asset_partition_dag_runs')
        .where('dag_id', '=', dagId).where('created_dag_run_id', 'is', null)
        .where((expression) => expression.or([
          expression('rollup_fingerprint', 'is', null),
          expression('rollup_fingerprint', '!=', fingerprint),
        ])).execute();
      return true;
    });
  }

  async recordPartitionedAssetRunMappings(
    dagId: string,
    mappings: readonly PartitionedAssetRunMappingInput[],
    createdAt = new Date(),
    fingerprint?: string,
    unmappedEventIds: readonly string[] = [],
  ): Promise<void> {
    if (typeof dagId !== 'string' || dagId.length === 0) {
      throw new TypeError('Partitioned asset mappings require a DAG ID.');
    }
    if (Number.isNaN(createdAt.getTime())) {
      throw new TypeError('Partitioned asset mapping time must be a valid Date.');
    }
    if (unmappedEventIds.some((eventId) => typeof eventId !== 'string' || eventId.length === 0)) {
      throw new TypeError('Unmapped asset event IDs must be non-empty strings.');
    }
    for (const mapping of mappings) {
      if (
        !isValidPartitionKey(mapping.partitionKey) ||
        typeof mapping.clauseKey !== 'string' ||
        mapping.clauseKey.length === 0 ||
        !(mapping.runAfter instanceof Date) ||
        Number.isNaN(mapping.runAfter.getTime()) ||
        (mapping.partitionDate !== null &&
          (!(mapping.partitionDate instanceof Date) || Number.isNaN(mapping.partitionDate.getTime()))) ||
        typeof mapping.batchAssetEvents !== 'boolean' ||
        !Array.isArray(mapping.keyLogs) ||
        mapping.keyLogs.length === 0
      ) {
        throw new TypeError('Partitioned asset run mappings are invalid.');
      }
      for (const keyLog of mapping.keyLogs) {
        if (
          typeof keyLog.eventId !== 'string' ||
          keyLog.eventId.length === 0 ||
          typeof keyLog.referenceKey !== 'string' ||
          keyLog.referenceKey.length === 0 ||
          !isValidPartitionKey(keyLog.sourcePartitionKey) ||
          typeof keyLog.targetPartitionKey !== 'string' ||
          keyLog.targetPartitionKey !== mapping.partitionKey
        ) {
          throw new TypeError('Partitioned asset key logs are invalid.');
        }
      }
    }
    if (mappings.length === 0 && unmappedEventIds.length === 0) {
      return;
    }
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForAutomaticScheduling(transaction, dagId, 'asset_triggered'))) {
        return;
      }
      if (fingerprint !== undefined && await getCurrentPartitionedAssetFingerprint(transaction, dagId) !== fingerprint) {
        return;
      }
      const timestamp = createdAt.toISOString();
      const normalizedBatches = new Set<string>();
      for (const mapping of mappings) {
        if (mapping.batchAssetEvents && !normalizedBatches.has(mapping.partitionKey)) {
          await mergePendingPartitionBatches(transaction, dagId, mapping.partitionKey, timestamp);
          normalizedBatches.add(mapping.partitionKey);
        }
        const eventIds = [...new Set(mapping.keyLogs.map((keyLog) => keyLog.eventId))].sort();
        const consumedEventIds = await getConsumedPartitionEventIds(transaction, dagId, mapping.partitionKey, eventIds);
        const keyLogs = mapping.keyLogs.filter((keyLog) => !consumedEventIds.has(keyLog.eventId));
        if (keyLogs.length === 0) continue;
        const existingByEvent = await getPendingPartitionEventRuns(transaction, dagId, mapping.partitionKey, eventIds);
        const latestBatch = mapping.batchAssetEvents
          ? await transaction.selectFrom('asset_partition_dag_runs').select('id')
            .where('dag_id', '=', dagId).where('partition_key', '=', mapping.partitionKey)
            .where('created_dag_run_id', 'is', null).orderBy('id', 'desc').executeTakeFirst()
          : undefined;
        const groups = new Map<string, { id: number | undefined; batchKey: string; logs: PartitionedAssetKeyLogInput[] }>();
        for (const keyLog of keyLogs) {
          const id = existingByEvent.get(keyLog.eventId) ?? latestBatch?.id;
          const batchKey = mapping.batchAssetEvents
            ? JSON.stringify([mapping.partitionKey])
            : JSON.stringify([mapping.partitionKey, [keyLog.eventId]]);
          const groupKey = id === undefined ? 'new:' + batchKey : 'pending:' + id;
          const group = groups.get(groupKey) ?? { id, batchKey, logs: [] };
          group.logs.push(keyLog);
          groups.set(groupKey, group);
        }
        for (const group of groups.values()) {
          let pendingId = group.id;
          if (pendingId === undefined) {
            const inserted = await transaction.insertInto('asset_partition_dag_runs').values({
              dag_id: dagId, partition_key: mapping.partitionKey,
              partition_date: mapping.partitionDate?.toISOString() ?? null,
              run_after: mapping.runAfter.toISOString(), batch_key: group.batchKey,
              rollup_fingerprint: fingerprint ?? null,
              created_dag_run_id: null, created_at: timestamp, updated_at: timestamp,
            }).returning('id').executeTakeFirstOrThrow();
            pendingId = inserted.id;
          }
          let added = false;
          for (const keyLog of group.logs) {
            const inserted = await transaction.insertInto('asset_partition_key_logs').values({
              partition_dag_run_id: pendingId, event_id: keyLog.eventId, reference_key: keyLog.referenceKey,
              source_partition_key: keyLog.sourcePartitionKey, target_partition_key: keyLog.targetPartitionKey,
              created_at: timestamp,
            }).onConflict((conflict) =>
              conflict.columns(['partition_dag_run_id', 'event_id', 'reference_key']).doNothing(),
            ).executeTakeFirst();
            if (inserted.numInsertedOrUpdatedRows !== 0n) added = true;
          }
          if (added) {
            const pending = await transaction.selectFrom('asset_partition_dag_runs')
              .select('partition_date').where('id', '=', pendingId).executeTakeFirstOrThrow();
            const incomingDate = mapping.partitionDate?.toISOString() ?? null;
            const partitionDate = pending.partition_date === null ? incomingDate :
              incomingDate !== null && incomingDate !== pending.partition_date ? null : pending.partition_date;
            const latest = await getPendingPartitionEventTime(transaction, pendingId);
            if (latest !== null) {
              await transaction.updateTable('asset_partition_dag_runs').set({
                partition_date: partitionDate, run_after: latest, updated_at: timestamp,
              }).where('id', '=', pendingId).execute();
            }
          }
        }
      }
      const handledEventIds = [...new Set([
        ...unmappedEventIds, ...mappings.flatMap((mapping) => mapping.keyLogs.map((log) => log.eventId)),
      ])];
      for (let offset = 0; offset < handledEventIds.length; offset += 500) {
        const batch = handledEventIds.slice(offset, offset + 500);
        const pending = await transaction.selectFrom('asset_partition_key_logs as key_log')
          .innerJoin('asset_partition_dag_runs as pending', 'pending.id', 'key_log.partition_dag_run_id')
          .select('key_log.event_id').distinct().where('pending.dag_id', '=', dagId)
          .where('pending.created_dag_run_id', 'is', null).where('key_log.event_id', 'in', batch).execute();
        const pendingIds = new Set(pending.map((row) => row.event_id));
        const completed = batch.filter((eventId) => !pendingIds.has(eventId));
        if (completed.length > 0) {
          await transaction.deleteFrom('asset_dag_run_queue').where('target_dag_id', '=', dagId)
            .where('asset_event_id', 'in', completed).execute();
        }
      }
    });
  }

  async mergePendingPartitionBatches(dagId: string, limit = 1000): Promise<void> {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 10_000) {
      throw new RangeError('Partition batch limit must be an integer from 1 through 10000.');
    }
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForScheduling(transaction, dagId))) return;
      const timestamp = new Date().toISOString();
      let afterId = 0;
      while (true) {
        const rows = await transaction.selectFrom('asset_partition_dag_runs')
          .select(['id', 'partition_key', 'batch_key'])
          .where('dag_id', '=', dagId).where('created_dag_run_id', 'is', null)
          .where('id', '>', afterId).orderBy('id').limit(limit).execute();
        const keys = new Set(rows.filter((row) => isLegacyPartitionBatchKey(row.batch_key, row.partition_key))
          .map((row) => row.partition_key));
        for (const key of keys) await mergePendingPartitionBatches(transaction, dagId, key, timestamp);
        if (rows.length < limit) return;
        afterId = rows.at(-1)!.id;
      }
    });
  }

  async listPendingPartitionedAssetRuns(
    dagId: string,
    limit = 1000,
    after?: Pick<PartitionedAssetPendingRunRecord, 'id' | 'runAfter'>,
  ): Promise<readonly PartitionedAssetPendingRunRecord[]> {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 10_000) {
      throw new RangeError('Partitioned asset pending-run limit must be an integer from 1 through 10000.');
    }
    if (after !== undefined && (!Number.isSafeInteger(after.id) || after.id < 1 ||
        !(after.runAfter instanceof Date) || Number.isNaN(after.runAfter.getTime()))) {
      throw new TypeError('Partitioned asset pending-run cursor must contain a valid ID and date.');
    }
    await this.initialize();
    let query = this.db
      .selectFrom('asset_partition_dag_runs')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('created_dag_run_id', 'is', null);
    if (after !== undefined) {
      const timestamp = after.runAfter.toISOString();
      query = query.where((expression) => expression.or([
        expression('run_after', '>', timestamp),
        expression.and([expression('run_after', '=', timestamp), expression('id', '>', after.id)]),
      ]));
    }
    const rows = await query
      .orderBy('run_after')
      .orderBy('id')
      .limit(limit)
      .execute();
    const logsByRun = new Map<number, Selectable<MetadataDatabase['asset_partition_key_logs']>[]>();
    for (let offset = 0; offset < rows.length; offset += 500) {
      const keyLogs = await this.db
        .selectFrom('asset_partition_key_logs')
        .selectAll()
        .where('partition_dag_run_id', 'in', rows.slice(offset, offset + 500).map((row) => row.id))
        .orderBy('created_at')
        .orderBy('event_id')
        .orderBy('reference_key')
        .execute();
      for (const keyLog of keyLogs) {
        const logs = logsByRun.get(keyLog.partition_dag_run_id) ?? [];
        logs.push(keyLog);
        logsByRun.set(keyLog.partition_dag_run_id, logs);
      }
    }
    const pendingRuns: PartitionedAssetPendingRunRecord[] = [];
    for (const row of rows) {
      const keyLogs = logsByRun.get(row.id) ?? [];
      pendingRuns.push(Object.freeze({
        id: row.id,
        dagId: row.dag_id,
        partitionKey: row.partition_key,
        partitionDate: row.partition_date === null ? null : new Date(row.partition_date),
        runAfter: new Date(row.run_after),
        createdAt: new Date(row.created_at),
        keyLogs: Object.freeze(keyLogs.map((keyLog) => Object.freeze({
          partitionDagRunId: keyLog.partition_dag_run_id,
          eventId: keyLog.event_id,
          referenceKey: keyLog.reference_key,
          sourcePartitionKey: keyLog.source_partition_key,
          targetPartitionKey: keyLog.target_partition_key,
          createdAt: new Date(keyLog.created_at),
        }))),
      }));
    }
    return Object.freeze(pendingRuns);
  }

  async listUnregisteredDagIds(dagIds: readonly string[]): Promise<readonly string[]> {
    if (!Array.isArray(dagIds) || dagIds.some((id) => typeof id !== 'string')) {
      throw new TypeError('DAG IDs must be an array of strings.');
    }
    await this.initialize();
    const ids = [...new Set(dagIds)];
    const registered = new Set<string>();
    for (let offset = 0; offset < ids.length; offset += 500) {
      const rows = await this.db.selectFrom('dags').select('dag_id')
        .where('dag_id', 'in', ids.slice(offset, offset + 500)).execute();
      for (const row of rows) registered.add(row.dag_id);
    }
    return Object.freeze(ids.filter((id) => !registered.has(id)));
  }

  async listPendingPartitionWarningDagIds(
    configuredDagIds: readonly string[],
    after: string | null = null,
    limit = 100,
  ): Promise<readonly string[]> {
    if (!Array.isArray(configuredDagIds) || configuredDagIds.some((id) => typeof id !== 'string') ||
        (after !== null && typeof after !== 'string')) {
      throw new TypeError('Pending partition warning DAG IDs and cursor must be strings.');
    }
    validateLimit(limit);
    await this.initialize();
    const ids = JSON.stringify([...new Set(configuredDagIds)]);
    const configured = this.databaseDialect === 'sqlite'
      ? sql`select value from json_each(${ids})`
      : sql`select jsonb_array_elements_text(cast(${ids} as jsonb))`;
    let query = this.db.selectFrom('dags as dag')
      .leftJoin('dag_warning as warning', (join) => join
        .onRef('warning.dag_id', '=', 'dag.dag_id')
        .on('warning.warning_type', '=', 'asset partition pending'))
      .select('dag.dag_id')
      .where(sql<boolean>`(dag.dag_id in (${configured}) or warning.dag_id is not null)`)
      .orderBy('dag.dag_id')
      .limit(limit);
    if (after !== null) query = query.where('dag.dag_id', '>', after);
    const rows = await query.execute();
    return Object.freeze(rows.map((row) => row.dag_id));
  }

  async refreshPendingPartitionedDagWarnings(
    timeouts: Readonly<Record<string, number>>,
    now = new Date(),
    batchDagIds?: readonly string[],
  ): Promise<void> {
    if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
      throw new TypeError('Pending partition warning time must be a valid Date.');
    }
    if (typeof timeouts !== 'object' || timeouts === null || Array.isArray(timeouts)) {
      throw new TypeError('Pending partition warning timeouts must be a DAG-to-seconds object.');
    }
    for (const [dagId, timeout] of Object.entries(timeouts)) {
      if (dagId.trim().length === 0 || typeof timeout !== 'number' || !Number.isFinite(timeout) || timeout <= 0) {
        throw new TypeError('Pending partition warning timeouts must use non-empty DAG IDs and positive finite seconds.');
      }
    }
    if (batchDagIds !== undefined &&
        (!Array.isArray(batchDagIds) || batchDagIds.some((id) => typeof id !== 'string'))) {
      throw new TypeError('Pending partition warning batch must be an array of DAG IDs.');
    }
    const batch = batchDagIds === undefined ? null : [...new Set(batchDagIds)];
    if (batch !== null && batch.length === 0) return;
    const selected = batch === null ? null : new Set(batch);
    const monitoredIds = Object.keys(timeouts).filter((id) => selected === null || selected.has(id));
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      const partitioned = this.databaseDialect === 'sqlite'
        ? sql<string>`json_extract(dag.definition_json, '$.value.timetableDefinition.type')`
        : sql<string>`(cast(dag.definition_json as jsonb) -> 'value' -> 'timetableDefinition' ->> 'type')`;
      const pendingRows = monitoredIds.length === 0
        ? []
        : await transaction
            .selectFrom('asset_partition_dag_runs as pending')
            .innerJoin('dags as dag', 'dag.dag_id', 'pending.dag_id')
            .select((expression) => [
              'pending.dag_id as dag_id',
              expression.fn.countAll<number>().as('pending_count'),
              expression.fn.min('pending.created_at').as('oldest_pending_at'),
            ])
            .where('pending.dag_id', 'in', monitoredIds)
            .where('pending.created_dag_run_id', 'is', null)
            .where(partitioned, '=', 'partitioned_asset')
            .where('dag.is_paused', '=', 0)
            .where('dag.is_draining', '=', 0)
            .where('dag.is_stale', '=', 0)
            .groupBy('pending.dag_id')
            .execute();
      const expected = new Map<string, string>();
      for (const row of pendingRows) {
        const timeout = timeouts[row.dag_id];
        const oldestPendingAt = row.oldest_pending_at === null ? null : new Date(row.oldest_pending_at);
        if (timeout === undefined || oldestPendingAt === null ||
          now.getTime() - oldestPendingAt.getTime() <= timeout * 1000) {
          continue;
        }
        const oldestText = oldestPendingAt.toISOString().replace(/Z$/u, '+00:00');
        expected.set(row.dag_id,
          `${Number(row.pending_count)} pending partitioned Dag runs; oldest pending since ${oldestText}. ` +
          `The configured wait threshold is ${timeout} seconds. ` +
          "Check this Dag's asset inputs and the scheduler's pending partition backlog; " +
          'older pending runs from other Dags can delay evaluation.',
        );
      }
      let existingQuery = transaction
        .selectFrom('dag_warning')
        .select(['dag_id', 'message'])
        .where('warning_type', '=', 'asset partition pending');
      if (batch !== null) existingQuery = existingQuery.where('dag_id', 'in', batch);
      const existingRows = await existingQuery.execute();
      const existing = new Map(existingRows.map((row) => [row.dag_id, row.message] as const));
      for (const row of existingRows) {
        if (!expected.has(row.dag_id)) {
          await transaction
            .deleteFrom('dag_warning')
            .where('dag_id', '=', row.dag_id)
            .where('warning_type', '=', 'asset partition pending')
            .execute();
        }
      }
      const timestamp = now.toISOString();
      for (const [dagId, message] of expected) {
        if (existing.get(dagId) === message) {
          continue;
        }
        await transaction.insertInto('dag_warning')
          .values({ dag_id: dagId, warning_type: 'asset partition pending', message, timestamp })
          .onConflict((conflict) => conflict.columns(['dag_id', 'warning_type']).doUpdateSet({ message }))
          .execute();
      }
    });
  }

  async tryCreatePartitionedAssetDagRun(
    partitionDagRunId: number,
    dagRun: DagRun,
    event: Extract<DagRunEvent, { type: 'dag_run_state' }>,
    conf: Readonly<Record<string, unknown>>,
    maxActiveRuns: number,
    assetEventIds: readonly string[],
    fingerprint?: string,
  ): Promise<boolean> {
    validateMaxActiveRuns(maxActiveRuns);
    if (
      !Number.isSafeInteger(partitionDagRunId) ||
      partitionDagRunId < 1 ||
      dagRun.runType !== 'asset_triggered' ||
      dagRun.logicalDate !== null ||
      dagRun.dataIntervalStart !== null ||
      dagRun.dataIntervalEnd !== null ||
      dagRun.partitionKey === null ||
      assetEventIds.length === 0
    ) {
      throw new TypeError('Partitioned asset DAG runs require a pending partition and asset events.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForAutomaticScheduling(transaction, dagRun.dagId, 'asset_triggered'))) {
        return false;
      }
      if (fingerprint !== undefined &&
          await getCurrentPartitionedAssetFingerprint(transaction, dagRun.dagId) !== fingerprint) return false;
      const pending = await transaction
        .selectFrom('asset_partition_dag_runs')
        .select(['id', 'partition_key', 'partition_date', 'created_dag_run_id', 'rollup_fingerprint'])
        .where('id', '=', partitionDagRunId)
        .where('dag_id', '=', dagRun.dagId)
        .executeTakeFirst();
      if (
        pending === undefined ||
        pending.created_dag_run_id !== null ||
        (fingerprint !== undefined && pending.rollup_fingerprint !== fingerprint) ||
        pending.partition_key !== dagRun.partitionKey ||
        pending.partition_date !== (dagRun.partitionDate?.toISOString() ?? null)
      ) {
        return false;
      }
      const activeRuns = await countDagRunsInStates(transaction, dagRun.dagId, ['queued', 'running']);
      if (activeRuns >= maxActiveRuns) {
        return false;
      }
      const uniqueEventIds = [...new Set(assetEventIds)];
      const selectedEventIds = new Set(uniqueEventIds);
      for (let offset = 0; offset < uniqueEventIds.length; offset += 500) {
        const batch = uniqueEventIds.slice(offset, offset + 500);
        const mappedEvents = await transaction.selectFrom('asset_partition_key_logs')
          .select('event_id').distinct().where('partition_dag_run_id', '=', partitionDagRunId)
          .where('event_id', 'in', batch).execute();
        if (mappedEvents.length !== batch.length) return false;
      }
      const consumed = [...await getConsumedPartitionEventIds(transaction, dagRun.dagId, dagRun.partitionKey, uniqueEventIds)];
      if (consumed.length > 0) {
        for (let offset = 0; offset < consumed.length; offset += 500) {
          await transaction.deleteFrom('asset_partition_key_logs').where('partition_dag_run_id', '=', partitionDagRunId)
            .where('event_id', 'in', consumed.slice(offset, offset + 500)).execute();
        }
        const latest = await getPendingPartitionEventTime(transaction, partitionDagRunId);
        if (latest === null) {
          await transaction.deleteFrom('asset_partition_dag_runs').where('id', '=', partitionDagRunId).execute();
        } else {
          await transaction.updateTable('asset_partition_dag_runs')
            .set({ run_after: latest, updated_at: event.timestamp.toISOString() })
            .where('id', '=', partitionDagRunId).execute();
        }
        return false;
      }
      const inserted = await transaction
        .insertInto('dag_runs')
        .values(toDagRunRow(dagRun, conf, null, null, await getCurrentDagBundleVersion(transaction, dagRun.dagId)))
        .onConflict((conflict) => conflict.columns(['dag_id', 'run_id']).doNothing())
        .executeTakeFirst();
      if (inserted.numInsertedOrUpdatedRows === 0n) {
        return false;
      }
      await insertDagRunEvent(transaction, event);
      const pendingEvents = await transaction.selectFrom('asset_partition_key_logs')
        .select('event_id').distinct().where('partition_dag_run_id', '=', partitionDagRunId).execute();
      const unusedEvents = pendingEvents.map((row) => row.event_id).filter((eventId) => !selectedEventIds.has(eventId));
      for (let offset = 0; offset < unusedEvents.length; offset += 500) {
        await transaction.deleteFrom('asset_partition_key_logs').where('partition_dag_run_id', '=', partitionDagRunId)
          .where('event_id', 'in', unusedEvents.slice(offset, offset + 500)).execute();
      }
      for (const eventId of uniqueEventIds) {
        await transaction
          .insertInto('asset_partition_run_event_links')
          .values({
            event_id: eventId,
            consumer_dag_id: dagRun.dagId,
            dag_id: dagRun.dagId,
            run_id: dagRun.runId,
            consumed_at: event.timestamp.toISOString(),
          })
          .execute();
      }
      await transaction.updateTable('asset_partition_dag_runs')
        .set({ created_dag_run_id: dagRun.runId, updated_at: event.timestamp.toISOString() })
        .where('id', '=', partitionDagRunId).execute();
      for (let offset = 0; offset < uniqueEventIds.length; offset += 500) {
        await transaction.deleteFrom('asset_dag_run_queue')
          .where('target_dag_id', '=', dagRun.dagId)
          .where('asset_event_id', 'in', uniqueEventIds.slice(offset, offset + 500))
          .where(sql<boolean>`not exists (
            select 1 from asset_partition_key_logs as key_log
            inner join asset_partition_dag_runs as pending on pending.id = key_log.partition_dag_run_id
            where pending.dag_id = ${dagRun.dagId} and pending.created_dag_run_id is null
              and key_log.event_id = asset_dag_run_queue.asset_event_id
          )`).execute();
      }
      return true;
    });
  }

  async getAssetEventsForDagRun(dagId: string, runId: string): Promise<readonly AssetEvent[]> {
    await this.initialize();
    const [consumedRows, partitionedRows] = await Promise.all([
      selectAssetEvent(this.db)
        .innerJoin('asset_event_consumptions as consumption', 'consumption.event_id', 'event.event_id')
        .where('consumption.dag_id', '=', dagId)
        .where('consumption.run_id', '=', runId)
        .execute(),
      selectAssetEvent(this.db)
        .innerJoin('asset_partition_run_event_links as consumption', 'consumption.event_id', 'event.event_id')
        .where('consumption.dag_id', '=', dagId)
        .where('consumption.run_id', '=', runId)
        .execute(),
    ]);
    const rowsByEventId = new Map<string, AssetEventQueryRow>();
    for (const row of [...consumedRows, ...partitionedRows] as AssetEventQueryRow[]) {
      rowsByEventId.set(row.event_id, row);
    }
    const rows = [...rowsByEventId.values()].sort(compareAssetEventRows);
    return loadAssetEventAliases(this.db, rows.map(mapAssetEvent));
  }

  async getAssetEventRecordsForDagRun(dagId: string, runId: string): Promise<readonly AssetEventRecord[]> {
    await this.initialize();
    const [consumedRows, partitionedRows] = await Promise.all([
      selectAssetEvent(this.db)
        .innerJoin('asset_event_consumptions as consumption', 'consumption.event_id', 'event.event_id')
        .where('consumption.dag_id', '=', dagId)
        .where('consumption.run_id', '=', runId)
        .execute(),
      selectAssetEvent(this.db)
        .innerJoin('asset_partition_run_event_links as consumption', 'consumption.event_id', 'event.event_id')
        .where('consumption.dag_id', '=', dagId)
        .where('consumption.run_id', '=', runId)
        .execute(),
    ]);
    const rowsByEventId = new Map<string, AssetEventQueryRow>();
    for (const row of [...consumedRows, ...partitionedRows] as AssetEventQueryRow[]) {
      rowsByEventId.set(row.event_id, row);
    }
    const rows = [...rowsByEventId.values()].sort(compareAssetEventRows);
    const events = await loadAssetEventAliases(this.db, rows.map(mapAssetEventRecord));
    return Object.freeze(events as readonly AssetEventRecord[]);
  }

  async getAssetEventDagRunReferences(
    eventIds: readonly string[],
  ): Promise<ReadonlyMap<string, readonly AssetEventDagRunReference[]>> {
    if (eventIds.length === 0) {
      return new Map();
    }
    await this.initialize();
    const eventIdSet = [...new Set(eventIds)];
    const [consumedRows, partitionedRows] = await Promise.all([
      this.db
        .selectFrom('asset_event_consumptions as consumption')
        .innerJoin('dag_runs as dag_run', (join) => join
          .onRef('dag_run.dag_id', '=', 'consumption.dag_id')
          .onRef('dag_run.run_id', '=', 'consumption.run_id'))
        .select([
          'consumption.event_id as event_id',
          'dag_run.dag_id as dag_id',
          'dag_run.run_id as run_id',
          'dag_run.logical_date as logical_date',
          'dag_run.partition_key as partition_key',
          'dag_run.partition_date as partition_date',
          'dag_run.start_date as start_date',
          'dag_run.end_date as end_date',
          'dag_run.state as state',
          'dag_run.data_interval_start as data_interval_start',
          'dag_run.data_interval_end as data_interval_end',
        ])
        .where('consumption.event_id', 'in', eventIdSet)
        .execute(),
      this.db
        .selectFrom('asset_partition_run_event_links as consumption')
        .innerJoin('dag_runs as dag_run', (join) => join
          .onRef('dag_run.dag_id', '=', 'consumption.dag_id')
          .onRef('dag_run.run_id', '=', 'consumption.run_id'))
        .select([
          'consumption.event_id as event_id',
          'dag_run.dag_id as dag_id',
          'dag_run.run_id as run_id',
          'dag_run.logical_date as logical_date',
          'dag_run.partition_key as partition_key',
          'dag_run.partition_date as partition_date',
          'dag_run.start_date as start_date',
          'dag_run.end_date as end_date',
          'dag_run.state as state',
          'dag_run.data_interval_start as data_interval_start',
          'dag_run.data_interval_end as data_interval_end',
        ])
        .where('consumption.event_id', 'in', eventIdSet)
        .execute(),
    ]);
    const rows = [...consumedRows, ...partitionedRows].sort((left, right) =>
      left.event_id.localeCompare(right.event_id) ||
      left.dag_id.localeCompare(right.dag_id) ||
      left.run_id.localeCompare(right.run_id),
    );
    const references = new Map<string, AssetEventDagRunReference[]>();
    for (const row of rows) {
      const items = references.get(row.event_id) ?? [];
      items.push(Object.freeze({
        dagId: row.dag_id,
        runId: row.run_id,
        logicalDate: row.logical_date === null ? null : new Date(row.logical_date),
        partitionKey: row.partition_key,
        partitionDate: row.partition_date === null ? null : new Date(row.partition_date),
        startDate: row.start_date === null ? null : new Date(row.start_date),
        endDate: row.end_date === null ? null : new Date(row.end_date),
        state: row.state,
        dataIntervalStart: row.data_interval_start === null ? null : new Date(row.data_interval_start),
        dataIntervalEnd: row.data_interval_end === null ? null : new Date(row.data_interval_end),
      }));
      references.set(row.event_id, items);
    }
    return new Map([...references].map(([eventId, items]) => [eventId, Object.freeze(items)]));
  }

  async tryCreateAssetTriggeredDagRun(
    dagRun: DagRun,
    event: Extract<DagRunEvent, { type: 'dag_run_state' }>,
    conf: Readonly<Record<string, unknown>>,
    maxActiveRuns: number,
    assetEventIds: readonly string[],
    queuedAssetEventIds: readonly string[] = assetEventIds,
  ): Promise<boolean> {
    validateMaxActiveRuns(maxActiveRuns);
    if (
      dagRun.runType !== 'asset_triggered' ||
      dagRun.logicalDate !== null ||
      dagRun.dataIntervalStart !== null ||
      dagRun.dataIntervalEnd !== null ||
      assetEventIds.length === 0
    ) {
      throw new TypeError('Asset-triggered DAG runs require asset events and no time interval.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForAutomaticScheduling(transaction, dagRun.dagId, 'asset_triggered'))) {
        return false;
      }
      const activeRuns = await countDagRunsInStates(transaction, dagRun.dagId, ['queued', 'running']);
      if (activeRuns >= maxActiveRuns) {
        return false;
      }
      if (!(await areAssetEventsAvailable(transaction, dagRun.dagId, assetEventIds, queuedAssetEventIds))) {
        return false;
      }
      const inserted = await transaction
        .insertInto('dag_runs')
        .values(toDagRunRow(dagRun, conf, null, null, await getCurrentDagBundleVersion(transaction, dagRun.dagId)))
        .onConflict((conflict) => conflict.columns(['dag_id', 'run_id']).doNothing())
        .executeTakeFirst();
      if (inserted.numInsertedOrUpdatedRows === 0n) {
        return false;
      }
      await insertDagRunEvent(transaction, event);
      const consumedAt = event.timestamp.toISOString();
      for (const eventId of new Set(assetEventIds)) {
        await transaction
          .insertInto('asset_event_consumptions')
          .values({
            event_id: eventId,
            consumer_dag_id: dagRun.dagId,
            dag_id: dagRun.dagId,
            run_id: dagRun.runId,
            consumed_at: consumedAt,
          })
          .execute();
      }
      const consumedIds = [...new Set(assetEventIds)];
      for (let offset = 0; offset < consumedIds.length; offset += 500) {
        await transaction.deleteFrom('asset_dag_run_queue')
          .where('target_dag_id', '=', dagRun.dagId)
          .where('asset_event_id', 'in', consumedIds.slice(offset, offset + 500)).execute();
      }
      return true;
    });
  }

  async syncDagSourceDefinitions(
    sourceRoot: string,
    filePaths: readonly string[],
    activeDagIds: readonly string[],
    bundleName?: string,
  ): Promise<void> {
    await this.initialize();
    const rows = bundleName === undefined
      ? await this.db
          .selectFrom('dags')
          .select(['dag_id', 'source_file'])
          .where('source_root', '=', sourceRoot)
          .where('bundle_name', 'is', null)
          .execute()
      : await this.db
          .selectFrom('dags')
          .select(['dag_id', 'source_file'])
          .where('bundle_name', '=', bundleName)
          .execute();
    const activeFiles = new Set(filePaths);
    const activeDags = new Set(activeDagIds);
    const staleDagIds = rows
      .filter((row) => row.source_file === null || !activeFiles.has(row.source_file) || !activeDags.has(row.dag_id))
      .map((row) => row.dag_id);
    if (staleDagIds.length === 0) {
      return;
    }
    let update = this.db
      .updateTable('dags')
      .set({ is_stale: 1 })
      .where('dag_id', 'in', staleDagIds);
    update = bundleName === undefined
      ? update.where('source_root', '=', sourceRoot).where('bundle_name', 'is', null)
      : update.where('bundle_name', '=', bundleName);
    await update.execute();
    await this.#refreshDagDefinitionWarnings();
  }

  async getPool(poolName: string): Promise<PoolConfiguration | null> {
    await this.initialize();
    const row = await this.db
      .selectFrom('pools')
      .selectAll()
      .where('pool_name', '=', poolName)
      .executeTakeFirst();
    return row === undefined ? null : mapPoolConfiguration(row);
  }

  async getPoolRecord(poolName: string): Promise<PoolRecord | null> {
    const pool = await this.getPool(poolName);
    if (pool === null) {
      return null;
    }
    const usage = await this.#getPoolUsage([poolName]);
    return withPoolUsage(pool, usage.get(poolName));
  }

  async listPools(options: PoolListOptions = {}): Promise<MetadataPage<PoolRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    for (const pattern of [options.namePattern, options.namePrefixPattern]) {
      if (pattern !== undefined && (typeof pattern !== 'string' || pattern.length > 2_000)) {
        throw new TypeError('Pool name patterns must be strings no longer than 2000 characters.');
      }
    }
    const orderBy = options.orderBy ?? ['id'];
    if (orderBy.length === 0 || orderBy.length > 10 || orderBy.some((field) =>
      typeof field !== 'string' || !['id', 'pool', 'name'].includes(field.replace(/^-/, '')))) {
      throw new TypeError('Pool order_by contains an unsupported field.');
    }
    await this.initialize();
    let query = this.db.selectFrom('pools as pool')
      .innerJoin('pool_api_ids as api_id', 'api_id.pool_name', 'pool.pool_name');
    if (options.visibleTeamNames !== undefined) {
      const names = [...options.visibleTeamNames];
      query = query.where((expression) => names.length === 0
        ? expression('pool.team_name', 'is', null)
        : expression.or([expression('pool.team_name', 'is', null), expression('pool.team_name', 'in', names)]));
    }
    for (const [pattern, prefix] of [[options.namePattern, false], [options.namePrefixPattern, true]] as const) {
      if (pattern !== undefined) {
        query = query.where(textPatternPredicate(sql<string>`pool.pool_name`, pattern, prefix,
          this.databaseDialect === 'sqlite'));
      }
    }
    const count = await query.select((expression) => expression.fn.countAll().as('count')).executeTakeFirstOrThrow();
    let page = query.select(['pool.pool_name as pool_name', 'pool.slots as slots',
      'pool.description as description', 'pool.include_deferred as include_deferred', 'pool.team_name as team_name']);
    for (const field of orderBy) {
      page = page.orderBy(field.replace(/^-/, '') === 'id' ? 'api_id.id' : 'pool.pool_name',
        field.startsWith('-') ? 'desc' : 'asc');
    }
    if (!orderBy.some((field) => field.replace(/^-/, '') === 'id')) {
      page = page.orderBy('api_id.id', orderBy[0]!.startsWith('-') ? 'desc' : 'asc');
    }
    const rows = await page.limit(limit).offset(offset).execute();
    const pools = rows.map(mapPoolConfiguration);
    const usage = await this.#getPoolUsage(pools.map((pool) => pool.poolName));
    return metadataPage(
      pools.map((pool) => withPoolUsage(pool, usage.get(pool.poolName))),
      Number(count.count),
    );
  }

  async tryCreatePool(pool: PoolConfiguration): Promise<boolean> {
    validatePoolConfiguration(pool);
    await this.initialize();
    const created = await this.db.transaction().execute(async (transaction) => {
      await lockTaskSlotScheduling(transaction);
      if (pool.teamName != null) await requireTeam(transaction, pool.teamName);
      const result = await transaction.insertInto('pools').values({
          pool_name: pool.poolName,
          slots: pool.slots,
          description: pool.description,
          include_deferred: pool.includeDeferred ? 1 : 0,
          team_name: pool.teamName ?? null,
        })
        .onConflict((conflict) => conflict.column('pool_name').doNothing()).executeTakeFirst();
      if ((result.numInsertedOrUpdatedRows ?? 0n) === 0n) return false;
      await transaction.insertInto('pool_api_ids').values({ pool_name: pool.poolName }).execute();
      return true;
    });
    if (created) {
      await this.#refreshDagDefinitionWarnings();
    }
    return created;
  }

  async updatePool(
    poolName: string,
    updates: Partial<Pick<PoolConfiguration, 'slots' | 'description' | 'includeDeferred' | 'teamName'>>,
    expectedOwner?: TeamResourceExpectation,
  ): Promise<boolean> {
    validatePoolName(poolName);
    if (updates.slots !== undefined) {
      validatePoolSlots(updates.slots);
    }
    if (updates.description !== undefined && updates.description !== null && typeof updates.description !== 'string') {
      throw new TypeError('Pool description must be a string or null.');
    }
    if (updates.includeDeferred !== undefined && typeof updates.includeDeferred !== 'boolean') {
      throw new TypeError('Pool includeDeferred must be a boolean.');
    }
    if (updates.teamName != null) validateTeamName(updates.teamName);
    await this.initialize();
    const values = {
      ...(updates.slots === undefined ? {} : { slots: updates.slots }),
      ...(updates.description === undefined ? {} : { description: updates.description }),
      ...(updates.includeDeferred === undefined ? {} : { include_deferred: updates.includeDeferred ? 1 : 0 }),
      ...(updates.teamName === undefined ? {} : { team_name: updates.teamName }),
    };
    const updated = await this.db.transaction().execute(async (transaction) => {
      await lockTaskSlotScheduling(transaction);
      const pool = await transaction.selectFrom('pools').select('team_name')
        .where('pool_name', '=', poolName).executeTakeFirst();
      assertTeamResourceOwner(pool?.team_name, expectedOwner);
      if (pool === undefined) return false;
      if (Object.keys(values).length === 0) return true;
      if (updates.teamName !== undefined && updates.teamName !== pool.team_name) {
        if (updates.teamName !== null) await requireTeam(transaction, updates.teamName);
        if (poolName === 'default_pool' || (pool.team_name !== null && poolName === defaultTeamPoolName(pool.team_name)) ||
            await isPoolInUse(transaction, poolName)) {
          throw new TeamOwnershipConflictError('The default or an in-use pool cannot change teams.');
        }
      }
      const result = await transaction.updateTable('pools').set(values).where('pool_name', '=', poolName).executeTakeFirst();
      return result.numUpdatedRows > 0n;
    });
    if (updated) {
      await this.#refreshDagDefinitionWarnings();
    }
    return updated;
  }

  async deletePool(poolName: string, expectedOwner?: TeamResourceExpectation): Promise<boolean> {
    validatePoolName(poolName);
    if (poolName === 'default_pool') {
      throw new TypeError('The default_pool cannot be deleted.');
    }
    await this.initialize();
    const deleted = await this.db.transaction().execute(async (transaction) => {
      await lockTaskSlotScheduling(transaction);
      const pool = await transaction.selectFrom('pools').select('team_name')
        .where('pool_name', '=', poolName).executeTakeFirst();
      assertTeamResourceOwner(pool?.team_name, expectedOwner);
      if (pool === undefined || (pool.team_name !== null && poolName === defaultTeamPoolName(pool.team_name)) ||
          await isPoolInUse(transaction, poolName)) return false;
      const result = await transaction.deleteFrom('pools').where('pool_name', '=', poolName).executeTakeFirst();
      return result.numDeletedRows > 0n;
    });
    if (deleted) {
      await this.#refreshDagDefinitionWarnings();
    }
    return deleted;
  }

  async refreshUnversionedDagRunVersions(
    scope?: DagRunSchedulingScope,
    defaultExecutorName = 'LocalExecutor',
    now = new Date(),
    resolveExecutorName?: (team: string | null, requested: string | null) => string,
    onExecutorError?: (error: unknown, dagId: string) => void,
  ): Promise<void> {
    if (Number.isNaN(now.getTime())) throw new TypeError('DAG version refresh time must be a valid Date.');
    await this.initialize();
    const timestamp = now.toISOString();
    let afterId = 0;
    for (;;) {
      const candidates = await this.db.selectFrom('dag_runs as run')
        .innerJoin('dags as dag', 'dag.dag_id', 'run.dag_id')
        .innerJoin('dag_versions as version', (join) => join
          .onRef('version.dag_id', '=', 'dag.dag_id')
          .onRef('version.version_number', '=', 'dag.version_number'))
        .select(['run.id', 'run.dag_id', 'run.run_id'])
        .where('run.id', '>', afterId)
        .where('run.bundle_versioning_disabled', '=', 1)
        .where('run.state', 'in', ['queued', 'running'])
        .where('dag.is_stale', '=', 0)
        .where(dagSchedulingScopeCondition(scope, 'run'))
        .where(sql<boolean>`(coalesce(run.execution_dag_version_id, run.created_dag_version_id, '') <> version.id
          or exists (
            select 1 from task_instances as ti where ti.dag_id = run.dag_id and ti.run_id = run.run_id
              and ti.is_current = 1 and ti.state in ('none', 'scheduled', 'queued', 'up_for_retry',
                'up_for_reschedule', 'deferred', 'awaiting_input')
              and (ti.dag_version_id is null or ti.dag_version_id <> version.id)
          ))`)
        .orderBy('run.id')
        .limit(100)
        .execute();
      if (candidates.length === 0) return;
      for (const candidate of candidates) {
        await this.db.transaction().execute(async (transaction) => {
          if (!(await lockDagForScheduling(transaction, candidate.dag_id))) return;
          const run = await transaction.selectFrom('dag_runs').selectAll()
            .where('dag_id', '=', candidate.dag_id).where('run_id', '=', candidate.run_id)
            .where('bundle_versioning_disabled', '=', 1).where('state', 'in', ['queued', 'running'])
            .executeTakeFirst();
          if (run === undefined) return;
          const latest = await getCurrentDagBundleVersion(transaction, run.dag_id);
          if (latest?.dagVersionId == null) return;
          const defaultPoolName = await getDefaultTaskPoolForDagInTransaction(transaction, run.dag_id);
          const teamName = await getDagTeamNameInTransaction(transaction, run.dag_id);
          const executorForTask = (requested: string | null): string => resolveExecutorName === undefined
            ? requested ?? defaultExecutorName : resolveExecutorName(teamName, requested);
          const version = await transaction.selectFrom('dag_versions').select('version_data_json')
            .where('dag_id', '=', run.dag_id).where('id', '=', latest.dagVersionId).executeTakeFirstOrThrow();
          const tasks = new Map(parseJson<DAGDefinition>(version.version_data_json, 'DAG definition').tasks
            .map((task) => [task.taskId, task]));
          try {
            for (const task of tasks.values()) executorForTask(task.executor ?? null);
          } catch (error) {
            if (onExecutorError === undefined) throw error;
            onExecutorError(error, run.dag_id);
            return;
          }
          if ((run.execution_dag_version_id ?? run.created_dag_version_id) !== latest.dagVersionId) {
            await transaction.updateTable('dag_runs')
              .set({ execution_dag_version_id: latest.dagVersionId, deadline_planned: 0 })
              .where('id', '=', run.id).execute();
          }
          const instances = await transaction.selectFrom('task_instances').where('is_current', '=', 1)
            .selectAll().where('dag_id', '=', run.dag_id).where('run_id', '=', run.run_id).execute();
          const firstUnfinishedMapped = new Map<string, number>();
          const occupiedPlainTasks = new Set<string>();
          for (const row of instances) {
            if (row.map_index < 0 || row.state === 'running' || row.state === 'restarting' ||
                (row.state !== 'removed' && isTerminalTaskState(row.state))) {
              occupiedPlainTasks.add(row.task_id);
            } else if (row.state !== 'removed') {
              firstUnfinishedMapped.set(row.task_id, Math.min(firstUnfinishedMapped.get(row.task_id) ?? Infinity, row.map_index));
            }
          }
          if (instances.some((row) => ['none', 'scheduled', 'queued'].includes(row.state))) {
            await lockTaskSlotScheduling(transaction);
          }
          for (const row of instances) {
            if (row.state === 'running' || row.state === 'restarting') continue;
            const identity = decodeStoredTaskId(row.task_id);
            const task = tasks.get(identity.taskId);
            const becamePlain = task !== undefined && row.map_index >= 0 &&
              task.mappingInputs.length === 0 && task.mappedGroupId == null;
            if (task !== undefined && !becamePlain && row.state !== 'removed' && row.dag_version_id === latest.dagVersionId) continue;
            if (task !== undefined && row.state !== 'removed' && isTerminalTaskState(row.state)) continue;
            if (task === undefined && isTerminalTaskState(row.state)) continue;
            if (row.state === 'removed' && task !== undefined &&
                (row.map_index >= 0 || (task.mappingInputs?.length ?? 0) > 0 || task.mappedGroupId != null)) continue;
            let update: UpdateObject<MetadataDatabase, 'task_instances', 'task_instances'>;
            if (task === undefined || becamePlain) {
              const durationMs = row.start_date === null ? null : Math.max(0, now.getTime() - new Date(row.start_date).getTime());
              update = {
                state: 'removed', next_run_at: null, trigger_api_id: null, trigger_type: null,
                trigger_created_at: null, triggerer_instance_id: null, updated_at: timestamp,
                end_date: timestamp, duration_ms: durationMs,
              };
            } else {
              const restored = row.state === 'removed';
              const tryNumber = restored && row.try_number > 0 ? row.try_number + 1 : row.try_number;
              update = {
                dag_version_id: latest.dagVersionId,
                executor: executorForTask(task.executor ?? null),
                queue: task.queue ?? 'default',
                pool_name: isDefaultTaskPool(task) ? defaultPoolName : task.pool,
                pool_slots: task.poolSlots,
                updated_at: timestamp,
                max_tries: tryNumber === 0 ? task.retries + 1 : Math.max(row.max_tries, tryNumber + task.retries),
                ...(row.state === 'queued' ? { state: 'scheduled' as const, queued_when: null, scheduled_when: timestamp } : {}),
                ...(restored ? {
                  state: 'none' as const, try_number: tryNumber,
                  max_tries: Math.max(row.max_tries, tryNumber + task.retries),
                  start_date: null, end_date: null, duration_ms: null, result_json: null, error_json: null,
                  hostname: null, unixname: null, pid: null, queued_when: null, scheduled_when: null,
                  next_run_at: null, reschedule_count: 0, reschedule_started_at: null, retry_reason: null,
                  trigger_api_id: null, trigger_type: null, trigger_created_at: null, triggerer_instance_id: null,
                } : {}),
              };
            }
            const updated = await transaction.updateTable('task_instances').where('is_current', '=', 1)
              .set(update).where('dag_id', '=', row.dag_id).where('run_id', '=', row.run_id)
              .where('task_id', '=', row.task_id).where('map_index', '=', row.map_index)
              .where('state', '=', row.state).where('try_number', '=', row.try_number).executeTakeFirst();
            if (updated.numUpdatedRows === 0n) continue;
            if (['none', 'scheduled', 'queued'].includes(row.state)) {
              await transaction.deleteFrom('task_slot_claims')
                .where('dag_id', '=', row.dag_id).where('run_id', '=', row.run_id)
                .where('task_id', '=', row.task_id).where('map_index', '=', row.map_index).execute();
            }
            if (becamePlain && task !== undefined && !occupiedPlainTasks.has(row.task_id) &&
                firstUnfinishedMapped.get(row.task_id) === row.map_index) {
              const plain: TaskInstance = {
                dagId: row.dag_id, runId: row.run_id, ...identity, mapIndex: -1,
                dagVersionId: latest.dagVersionId, state: 'none', tryNumber: 0, maxTries: task.retries + 1,
                executor: executorForTask(task.executor ?? null), queue: task.queue ?? 'default',
                pool: isDefaultTaskPool(task) ? defaultPoolName : task.pool,
                poolSlots: task.poolSlots, startDate: null, endDate: null,
                durationMs: null, result: undefined, error: null,
              };
              await transaction.insertInto('task_instances').values(toTaskInstanceRow(plain, latest.dagVersionId, now))
                .onConflict((conflict) => conflict.columns(['dag_id', 'run_id', 'task_id', 'map_index']).doNothing()).execute();
            }
            if (task !== undefined && !becamePlain) continue;
            await transaction.updateTable('task_triggers')
              .set({ state: 'consumed', lease_owner: null, lease_expires_at: null })
              .where('dag_id', '=', row.dag_id).where('run_id', '=', row.run_id)
              .where('task_id', '=', row.task_id).where('map_index', '=', row.map_index)
              .where('state', 'in', ['waiting', 'running', 'fired', 'failed', 'claimed']).execute();
            const removedEvent: Extract<DagRunEvent, { type: 'task_instance_state' }> = {
              type: 'task_instance_state', dagId: row.dag_id, runId: row.run_id, taskId: identity.taskId,
              state: 'removed', tryNumber: row.try_number, timestamp: now, error: null,
            };
            await upsertTaskInstanceAttempt(transaction, mapTaskInstance({ ...row, state: 'removed',
              end_date: timestamp, duration_ms: row.start_date === null ? null : Math.max(0, now.getTime() - new Date(row.start_date).getTime()),
            }), removedEvent, row.dag_version_id);
            await insertTaskInstanceEvent(transaction, {
              dagId: row.dag_id, runId: row.run_id, taskId: row.task_id, mapIndex: row.map_index,
              state: 'removed', tryNumber: row.try_number, timestamp, errorJson: null,
            });
          }
        });
      }
      afterId = candidates[candidates.length - 1]!.id;
    }
  }

  async createDagRun(
    dagRun: DagRun,
    event: Extract<DagRunEvent, { type: 'dag_run_state' }>,
    conf: Readonly<Record<string, unknown>>,
    note: string | null = null,
    executionLease?: { readonly token: string; readonly expiresAt: Date },
  ): Promise<void> {
    if (executionLease !== undefined && (executionLease.token.length === 0 ||
        !(executionLease.expiresAt instanceof Date) || Number.isNaN(executionLease.expiresAt.getTime()) ||
        executionLease.expiresAt.getTime() <= Date.now())) {
      throw new TypeError('A DAG run execution lease requires a token and a future expiry.');
    }
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagForScheduling(transaction, dagRun.dagId);
      const currentVersion = await getCurrentDagBundleVersion(transaction, dagRun.dagId);
      await transaction.insertInto('dag_runs').values(toDagRunRow(dagRun, conf, note, null, currentVersion)).execute();
      if (executionLease !== undefined) {
        await transaction.insertInto('dag_run_execution_leases').values({
          dag_id: dagRun.dagId, run_id: dagRun.runId, token: executionLease.token,
          expires_at: executionLease.expiresAt.toISOString(),
        }).execute();
      }
      if (dagRun.runType !== 'manual' && dagRun.runType !== 'operator_triggered' &&
          (dagRun.logicalDate !== null || dagRun.partitionKey !== null)) {
        await clearDagSchedulePreview(transaction, dagRun.dagId);
      }
      await insertDagRunEvent(transaction, event);
    });
  }

  async tryCreateDagRun(
    dagRun: DagRun,
    event: Extract<DagRunEvent, { type: 'dag_run_state' }>,
    conf: Readonly<Record<string, unknown>>,
    note: string | null = null,
    drainDag = false,
    failWhenDagIsPaused = false,
    triggerParent?: TriggerDagRunParent,
  ): Promise<boolean> {
    if (typeof drainDag !== 'boolean') throw new TypeError('drainDag must be a boolean.');
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (triggerParent !== undefined) await lockTriggerDagRunParent(transaction, triggerParent);
      if (!(await lockDagForScheduling(transaction, dagRun.dagId))) {
        return false;
      }
      if (failWhenDagIsPaused) await assertTriggerDagUnpaused(transaction, dagRun.dagId);
      const storedDefinition = dagRun.createdDagVersionId == null
        ? await transaction.selectFrom('dags').select('definition_json')
            .where('dag_id', '=', dagRun.dagId).executeTakeFirstOrThrow()
            .then((row) => row.definition_json)
        : await transaction.selectFrom('dag_versions').select('version_data_json')
            .where('dag_id', '=', dagRun.dagId).where('id', '=', dagRun.createdDagVersionId)
            .executeTakeFirstOrThrow().then((row) => row.version_data_json);
      const definition = parseJson<DAGDefinition>(storedDefinition, 'DAG definition');
      assertDagRunTypeAllowed(dagRun.dagId, definition.allowedRunTypes, dagRun.runType);
      const result = await transaction
        .insertInto('dag_runs')
        .values(toDagRunRow(
          dagRun,
          conf,
          note,
          null,
          await getCurrentDagBundleVersion(transaction, dagRun.dagId),
        ))
        .onConflict((conflict) => conflict.columns(['dag_id', 'run_id']).doNothing())
        .executeTakeFirst();
      if (result.numInsertedOrUpdatedRows === 0n) {
        return false;
      }
      if (drainDag) await startDagDrain(transaction, dagRun.dagId);
      if (dagRun.runType !== 'manual' && dagRun.runType !== 'operator_triggered' &&
          (dagRun.logicalDate !== null || dagRun.partitionKey !== null)) {
        await clearDagSchedulePreview(transaction, dagRun.dagId);
      }
      await insertDagRunEvent(transaction, event);
      return true;
    });
  }

  async createBackfill(
    options: BackfillOptions,
    runInfos: readonly DagRunInfo[],
    createdAt = new Date(),
  ): Promise<BackfillRecord> {
    validateBackfillOptions(options);
    if (Number.isNaN(createdAt.getTime())) {
      throw new TypeError('Backfill creation time must be a valid Date.');
    }
    const reprocessBehavior = options.reprocessBehavior ?? 'none';
    const maxActiveRuns = options.maxActiveRuns ?? 10;
    const runBackwards = options.runBackwards ?? false;
    const runOnLatestVersion = options.runOnLatestVersion ?? true;
    const dagRunConf = structuredClone(options.dagRunConf ?? {});
    const createdAtIso = createdAt.toISOString();
    const fromDateIso = options.fromDate.toISOString();
    const toDateIso = options.toDate.toISOString();
    await this.initialize();

    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForScheduling(transaction, options.dagId))) {
        throw new Error('DAG "' + options.dagId + '" was not found.');
      }
      const storedDag = await transaction.selectFrom('dags').select('definition_json')
        .where('dag_id', '=', options.dagId).executeTakeFirstOrThrow();
      const definition = parseJson<DAGDefinition>(storedDag.definition_json, 'DAG definition');
      assertDagRunTypeAllowed(options.dagId, definition.allowedRunTypes, 'backfill');
      validateBackfillDependencies(definition, runBackwards, reprocessBehavior);
      const currentBundle = await getCurrentDagBundleVersion(transaction, options.dagId);
      const activeBackfill = await transaction
        .selectFrom('backfills')
        .select('id')
        .where('dag_id', '=', options.dagId)
        .where('state', '=', 'active')
        .executeTakeFirst();
      if (activeBackfill !== undefined) {
        throw new BackfillAlreadyActiveError(options.dagId);
      }
      if (runInfos.length === 0) {
        throw new BackfillNoRunsError(options.dagId, options.fromDate, options.toDate);
      }
      const backfillTimetable = resolvePreviewTimetable(definition);
      const existingRuns = await getLatestBackfillRuns(transaction, options.dagId, runInfos);

      const insertedBackfill = await transaction
        .insertInto('backfills')
        .values({
          dag_id: options.dagId,
          from_date: fromDateIso,
          to_date: toDateIso,
          dag_run_conf_json: serializeJson(dagRunConf, 'DAG run configuration'),
          reprocess_behavior: reprocessBehavior,
          max_active_runs: maxActiveRuns,
          run_backwards: runBackwards ? 1 : 0,
          run_on_latest_version: runOnLatestVersion ? 1 : 0,
          is_paused: 0,
          state: 'active',
          created_at: createdAtIso,
          updated_at: createdAtIso,
          completed_at: null,
        })
        .returningAll()
        .executeTakeFirstOrThrow();

      let createdRunCount = 0;
      for (const [index, runInfo] of runInfos.entries()) {
        const logicalDate = runInfo.logicalDate?.toISOString() ?? null;
        const partitionKey = runInfo.partitionKey ?? null;
        const partitionDate = runInfo.partitionDate?.toISOString() ?? null;
        let existingRun = existingRuns(runInfo);
        if (existingRun !== undefined && runInfo.partitionKey == null && runInfo.partitionDate == null &&
            getBackfillSkipReason(existingRun.state, reprocessBehavior) === null) {
          await transaction.updateTable('dag_runs').set({ state: sql.ref('state') })
            .where('id', '=', existingRun.id).execute();
          existingRun = await transaction.selectFrom('dag_runs').selectAll()
            .where('id', '=', existingRun.id).executeTakeFirst();
        }
        const skipReason = getBackfillSkipReason(existingRun?.state ?? null, reprocessBehavior);
        if (skipReason !== null) {
          await transaction
            .insertInto('backfill_run_slots')
            .values({
              backfill_id: insertedBackfill.id,
              dag_id: options.dagId,
              run_id: null,
              logical_date: logicalDate,
              partition_key: partitionKey,
              partition_date: partitionDate,
              sort_ordinal: index + 1,
              exception_reason: skipReason,
            })
            .execute();
          continue;
        }

        const selectedVersion = runOnLatestVersion || existingRun === undefined || existingRun.bundle_versioning_disabled === 1 ||
          (existingRun.bundle_version === null && existingRun.created_dag_version_id === null)
          ? currentBundle
          : {
              bundleName: existingRun.bundle_name,
              bundleVersion: existingRun.bundle_version,
              dagVersionId: existingRun.created_dag_version_id,
              bundleVersioningDisabled: existingRun.bundle_versioning_disabled === 1,
            };
        if (existingRun !== undefined && runInfo.partitionKey == null && runInfo.partitionDate == null) {
          await this.#reprocessBackfillRun(transaction, existingRun, selectedVersion, definition,
            insertedBackfill.id, options.dagRunConf, runOnLatestVersion, createdAt);
          await transaction.insertInto('backfill_run_slots').values({
            backfill_id: insertedBackfill.id, dag_id: options.dagId, run_id: existingRun.run_id,
            logical_date: logicalDate, partition_key: partitionKey, partition_date: partitionDate,
            sort_ordinal: index + 1, exception_reason: null,
          }).execute();
          createdRunCount += 1;
          continue;
        }
        const runId = generateTimetableRunId(backfillTimetable, 'backfill', runInfo);
        const dagRun: DagRun = Object.freeze({
          dagId: options.dagId,
          runId,
          runType: 'backfill',
          state: 'queued',
          queuedAt: new Date(createdAt),
          logicalDate: runInfo.logicalDate === null ? null : new Date(runInfo.logicalDate),
          partitionKey,
          partitionDate: runInfo.partitionDate ?? null,
          dataIntervalStart: runInfo.dataInterval === null ? null : new Date(runInfo.dataInterval.start),
          dataIntervalEnd: runInfo.dataInterval === null ? null : new Date(runInfo.dataInterval.end),
          runAfter: new Date(runInfo.runAfter),
          startDate: null,
          endDate: null,
          bundleName: selectedVersion?.bundleName ?? null,
          bundleVersion: selectedVersion?.bundleVersioningDisabled ? null : selectedVersion?.bundleVersion ?? null,
          bundleVersioningDisabled: selectedVersion?.bundleVersioningDisabled ?? false,
          createdDagVersionId: selectedVersion?.dagVersionId ?? null,
        });
        const insertedRun = await transaction
          .insertInto('dag_runs')
          .values(toDagRunRow(dagRun, dagRunConf, null, insertedBackfill.id, selectedVersion))
          .onConflict((conflict) => conflict.columns(['dag_id', 'run_id']).doNothing())
          .executeTakeFirst();
        if (insertedRun.numInsertedOrUpdatedRows === 0n) {
          throw new BackfillRunIdConflictError(dagRun.dagId, dagRun.runId);
        }
        await transaction
          .insertInto('backfill_run_slots')
          .values({
            backfill_id: insertedBackfill.id,
            dag_id: options.dagId,
            run_id: dagRun.runId,
            logical_date: logicalDate,
            partition_key: partitionKey,
            partition_date: partitionDate,
            sort_ordinal: index + 1,
            exception_reason: null,
          })
          .execute();
        const event: Extract<DagRunEvent, { type: 'dag_run_state' }> = Object.freeze({
          type: 'dag_run_state',
          dagId: dagRun.dagId,
          runId: dagRun.runId,
          state: 'queued',
          timestamp: new Date(createdAt),
        });
        await insertDagRunEvent(transaction, event);
        createdRunCount += 1;
      }

      if (createdRunCount > 0) {
        await clearDagSchedulePreview(transaction, options.dagId);
      } else {
        await transaction
          .updateTable('backfills')
          .set({
            state: 'completed',
            completed_at: createdAtIso,
            updated_at: createdAtIso,
          })
          .where('id', '=', insertedBackfill.id)
          .execute();
      }

      if (options.drainDag === true) await startDagDrain(transaction, options.dagId);

      const backfill = await transaction
        .selectFrom('backfills')
        .selectAll()
        .where('id', '=', insertedBackfill.id)
        .executeTakeFirstOrThrow();
      return mapBackfillRecord(backfill);
    });
  }

  async previewBackfill(
    dagId: string,
    runInfos: readonly DagRunInfo[],
    behavior: BackfillReprocessBehavior,
  ): Promise<readonly DagRunInfo[]> {
    if (typeof dagId !== 'string' || dagId.length === 0) {
      throw new TypeError('Backfill DAG ID must not be empty.');
    }
    if (behavior !== 'none' && behavior !== 'failed' && behavior !== 'completed') {
      throw new TypeError('Backfill reprocessBehavior must be none, failed, or completed.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const existingRuns = await getLatestBackfillRuns(transaction, dagId, runInfos);
      return Object.freeze(runInfos.filter((info) =>
        getBackfillSkipReason(existingRuns(info)?.state ?? null, behavior) === null));
    });
  }

  async #reprocessBackfillRun(
    transaction: Transaction<MetadataDatabase>,
    run: Selectable<MetadataDatabase['dag_runs']>,
    version: Awaited<ReturnType<typeof getCurrentDagBundleVersion>>,
    currentDefinition: DAGDefinition,
    backfillId: number,
    conf: Readonly<Record<string, unknown>> | undefined,
    runOnLatestVersion: boolean,
    timestamp: Date,
  ): Promise<void> {
    let definition = currentDefinition;
    if (version?.dagVersionId != null && !runOnLatestVersion) {
      const stored = await transaction.selectFrom('dag_versions').select('version_data_json')
        .where('dag_id', '=', run.dag_id).where('id', '=', version.dagVersionId).executeTakeFirstOrThrow();
      definition = parseJson<DAGDefinition>(stored.version_data_json, 'DAG definition');
    }
    const tasks = new Map(definition.tasks.map((task) => [task.taskId, task]));
    const instances = await transaction.selectFrom('task_instances').where('is_current', '=', 1).selectAll()
      .where('dag_id', '=', run.dag_id).where('run_id', '=', run.run_id).execute();
    const targets: TaskInstanceClearTarget[] = instances.map((instance) => {
      const identity = decodeStoredTaskId(instance.task_id);
      return {
        dagId: run.dag_id, runId: run.run_id, ...identity, mapIndex: instance.map_index,
        maxTries: (tasks.get(identity.taskId)?.retries ?? 0) + 1,
        expectedTryNumber: instance.try_number, expectedState: instance.state,
      };
    });
    if (targets.length > 0) {
      const cleared = await this.#clearTaskInstances(targets, {
        clearedAt: timestamp, keepTaskState: true, runOnLatestVersion,
      }, transaction);
      if (cleared.state !== 'cleared') throw new Error(`DAG run "${run.dag_id}/${run.run_id}" could not be cleared.`);
    }
    await transaction.updateTable('dag_runs').set({
      state: 'queued', run_type: 'backfill', backfill_id: backfillId,
      ...(conf === undefined ? {} : { conf_json: serializeJson(conf, 'DAG run configuration') }),
      queued_at: timestamp.toISOString(), start_date: timestamp.toISOString(), end_date: null,
      deadline_planned: 0,
      created_dag_version_id: version?.dagVersionId ?? null,
      execution_dag_version_id: null,
      bundle_name: version?.bundleName ?? null,
      bundle_version: version?.bundleVersioningDisabled ? null : version?.bundleVersion ?? null,
      bundle_versioning_disabled: version?.bundleVersioningDisabled ? 1 : 0,
    }).where('id', '=', run.id).execute();
    if (targets.length === 0) {
      await insertDagRunEvent(transaction, Object.freeze({
        type: 'dag_run_state', dagId: run.dag_id, runId: run.run_id, state: 'queued', timestamp,
      }));
    }
  }

  async listBackfills(
    dagId: string,
    options: BackfillPageOptions = {},
  ): Promise<MetadataPage<BackfillRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    const order = resolveBackfillOrderBy(options.orderBy, ['id'], 'id');
    await this.initialize();
    const count = await this.db
      .selectFrom('backfills')
      .select((expression) => expression.fn.countAll().as('count'))
      .where('dag_id', '=', dagId)
      .executeTakeFirstOrThrow();
    let query = this.db
      .selectFrom('backfills')
      .selectAll()
      .where('dag_id', '=', dagId);
    for (const field of order) query = query.orderBy('id', field.direction);
    const rows = await query.limit(limit).offset(offset).execute();
    return metadataPage(rows.map(mapBackfillRecord), Number(count.count));
  }

  async getBackfillRecord(backfillId: number): Promise<BackfillRecord | null> {
    validateBackfillId(backfillId);
    await this.initialize();
    const row = await this.db
      .selectFrom('backfills')
      .selectAll()
      .where('id', '=', backfillId)
      .executeTakeFirst();
    return row === undefined ? null : mapBackfillRecord(row);
  }

  async listBackfillDagRunRecords(
    backfillId: number,
    options: BackfillPageOptions = {},
  ): Promise<MetadataPage<BackfillDagRunRecord>> {
    validateBackfillId(backfillId);
    const { limit, offset } = normalizePageOptions(options);
    const order = resolveBackfillOrderBy(options.orderBy, ['id', 'sort_ordinal'], 'sort_ordinal');
    await this.initialize();
    const backfill = await this.getBackfillRecord(backfillId);
    if (backfill === null) {
      return metadataPage([], 0);
    }
    const count = await this.db
      .selectFrom('backfill_run_slots')
      .select((expression) => expression.fn.countAll().as('count'))
      .where('backfill_id', '=', backfillId)
      .executeTakeFirstOrThrow();
    let query = this.db
      .selectFrom('backfill_run_slots as slots')
      .leftJoin('dag_runs', (join) => join
        .onRef('dag_runs.dag_id', '=', 'slots.dag_id')
        .onRef('dag_runs.run_id', '=', 'slots.run_id'))
      .select([
        'slots.id as id',
        'slots.backfill_id as backfill_id',
        'slots.dag_id as dag_id',
        'slots.run_id as run_id',
        'slots.logical_date as logical_date',
        'slots.sort_ordinal as sort_ordinal',
        'slots.exception_reason as exception_reason',
        'dag_runs.state as dag_run_state',
        'slots.partition_key as partition_key',
        'slots.partition_date as partition_date',
      ])
      .where('slots.backfill_id', '=', backfillId);
    for (const field of order) {
      query = query.orderBy(field.name === 'id' ? 'slots.id' : 'slots.sort_ordinal', field.direction);
    }
    const rows = await query.limit(limit).offset(offset).execute();
    return metadataPage(rows.map(mapBackfillDagRunRecord), Number(count.count));
  }

  async setBackfillPaused(backfillId: number, isPaused: boolean, updatedAt = new Date()): Promise<boolean> {
    validateBackfillId(backfillId);
    if (typeof isPaused !== 'boolean') {
      throw new TypeError('Backfill isPaused must be a boolean.');
    }
    if (Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('Backfill update time must be a valid Date.');
    }
    await this.initialize();
    const current = await this.getBackfillRecord(backfillId);
    if (current === null || current.state !== 'active') {
      return false;
    }
    const result = await this.db
      .updateTable('backfills')
      .set({ is_paused: isPaused ? 1 : 0, updated_at: updatedAt.toISOString() })
      .where('id', '=', backfillId)
      .where('state', '=', 'active')
      .executeTakeFirst();
    return result.numUpdatedRows > 0n;
  }

  async cancelBackfill(backfillId: number, cancelledAt = new Date()): Promise<BackfillRecord | null> {
    validateBackfillId(backfillId);
    if (Number.isNaN(cancelledAt.getTime())) {
      throw new TypeError('Backfill cancellation time must be a valid Date.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockBackfillForScheduling(transaction, backfillId))) {
        return null;
      }
      const backfill = await transaction
        .selectFrom('backfills')
        .selectAll()
        .where('id', '=', backfillId)
        .executeTakeFirst();
      if (backfill === undefined) {
        return null;
      }
      if (backfill.state !== 'active') {
        throw new BackfillAlreadyCompletedError(backfillId);
      }
      const queuedRuns = await transaction
        .selectFrom('dag_runs')
        .select(['dag_id', 'run_id'])
        .where('backfill_id', '=', backfillId)
        .where('state', '=', 'queued')
        .execute();
      if (queuedRuns.length > 0) {
        await lockDagForScheduling(transaction, backfill.dag_id);
      }
      for (const run of queuedRuns) {
        await transaction
          .updateTable('dag_runs')
          .set({ state: 'failed', end_date: cancelledAt.toISOString() })
          .where('dag_id', '=', run.dag_id)
          .where('run_id', '=', run.run_id)
          .where('state', '=', 'queued')
          .execute();
        await insertDagRunEvent(transaction, Object.freeze({
          type: 'dag_run_state',
          dagId: run.dag_id,
          runId: run.run_id,
          state: 'failed',
          timestamp: new Date(cancelledAt),
        }));
      }
      if (queuedRuns.length > 0) {
        await autoPauseDagAfterConsecutiveFailures(transaction, backfill.dag_id);
      }
      await transaction
        .updateTable('backfills')
        .set({
          state: 'cancelled',
          is_paused: 0,
          updated_at: cancelledAt.toISOString(),
          completed_at: cancelledAt.toISOString(),
        })
        .where('id', '=', backfillId)
        .execute();
      const updated = await transaction
        .selectFrom('backfills')
        .selectAll()
        .where('id', '=', backfillId)
        .executeTakeFirstOrThrow();
      return mapBackfillRecord(updated);
    });
  }

  async reconcileBackfillStates(updatedAt = new Date()): Promise<void> {
    if (Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('Backfill reconciliation time must be a valid Date.');
    }
    await this.initialize();
    const activeBackfills = await this.db
      .selectFrom('backfills')
      .select('id')
      .where('state', '=', 'active')
      .execute();
    for (const backfill of activeBackfills) {
      await this.db.transaction().execute(async (transaction) => {
        if (!(await lockBackfillForScheduling(transaction, backfill.id))) {
          return;
        }
        const remainingRuns = await transaction
          .selectFrom('dag_runs')
          .select('run_id')
          .where('backfill_id', '=', backfill.id)
          .where('state', 'in', ['queued', 'running'])
          .executeTakeFirst();
        if (remainingRuns !== undefined) {
          return;
        }
        await transaction
          .updateTable('backfills')
          .set({
            state: 'completed',
            updated_at: updatedAt.toISOString(),
            completed_at: updatedAt.toISOString(),
          })
          .where('id', '=', backfill.id)
          .where('state', '=', 'active')
          .execute();
      });
    }
  }

  async reconcileDrainingDags(scope?: DagRunSchedulingScope, updatedAt = new Date()): Promise<number> {
    if (Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('DAG drain reconciliation time must be a valid Date.');
    }
    await this.initialize();
    const readyToPause = sql<boolean>`not exists (
      select 1 from dag_runs as run
      where run.dag_id = dag.dag_id and run.state in ('queued', 'running')
    ) and not exists (
      select 1 from backfills as backfill
      where backfill.dag_id = dag.dag_id and backfill.state = 'active'
    )`;
    const candidates = await this.db.selectFrom('dags as dag').select('dag.dag_id')
      .where('dag.is_draining', '=', 1).where('dag.is_stale', '=', 0)
      .where(dagSchedulingScopeCondition(scope, 'dag')).where(readyToPause)
      .orderBy('dag.dag_id').limit(100).execute();
    let paused = 0;
    for (const { dag_id: dagId } of candidates) {
      const changed = await this.db.transaction().execute(async (transaction) => {
        if (!(await lockDagForScheduling(transaction, dagId))) return false;
        const ready = await transaction.selectFrom('dags as dag').select('dag.dag_id')
          .where('dag.dag_id', '=', dagId).where('dag.is_draining', '=', 1).where('dag.is_stale', '=', 0)
          .where(dagSchedulingScopeCondition(scope, 'dag')).where(readyToPause).executeTakeFirst();
        if (ready === undefined) return false;
        await transaction.updateTable('dags')
          .set({ is_paused: 1, is_draining: 0, time_schedule_cursor_at: null, next_run_info_json: null })
          .where('dag_id', '=', dagId).execute();
        await insertEventLog(transaction, { when: updatedAt, dagId, event: 'drain_completed', owner: 'scheduler' });
        return true;
      });
      if (changed) paused += 1;
    }
    return paused;
  }

  async countActiveDagRuns(dagId: string): Promise<number> {
    await this.initialize();
    const result = await this.db
      .selectFrom('dag_runs')
      .select((expression) => expression.fn.countAll().as('count'))
      .where('dag_id', '=', dagId)
      .where('state', 'in', ['queued', 'running'])
      .where('run_type', '!=', 'backfill')
      .executeTakeFirstOrThrow();
    return Number(result.count);
  }

  async countRunningDagRuns(dagId: string, excludeBackfill = false): Promise<number> {
    await this.initialize();
    let query = this.db
      .selectFrom('dag_runs')
      .select((expression) => expression.fn.countAll().as('count'))
      .where('dag_id', '=', dagId)
      .where('state', '=', 'running');
    if (excludeBackfill) query = query.where('run_type', '!=', 'backfill');
    const result = await query.executeTakeFirstOrThrow();
    return Number(result.count);
  }

  async refreshDagSchedulePreview(dag: DAG, now: Date): Promise<void> {
    if (Number.isNaN(now.getTime())) throw new TypeError('Scheduler time must be a valid date.');
    const timetable = dag.timetable;
    if (timetable === null) return;
    await this.initialize();
    if (!('timetableType' in timetable)) {
      const current = await this.db.selectFrom('dags').select('next_run_info_json')
        .where('dag_id', '=', dag.dagId).where('is_stale', '=', 0).executeTakeFirst();
      if (current !== undefined && isCurrentSchedulePreview(current.next_run_info_json, now)) return;
    }
    const definition = dag.toDefinition();
    await this.db.transaction().execute(async (transaction) => {
      let query = transaction.selectFrom('dags')
        .select(['definition_json', 'time_schedule_cursor_at', 'next_run_info_json'])
        .where('dag_id', '=', definition.dagId).where('is_stale', '=', 0);
      if (this.databaseDialect === 'postgresql') query = query.forUpdate();
      const row = await query.executeTakeFirst();
      if (row === undefined ||
          timeScheduleDefinitionKey(parseJson<DAGDefinition>(row.definition_json, 'DAG definition')) !==
            timeScheduleDefinitionKey(definition)) return;
      const preview = await calculateDagSchedulePreview(transaction, definition, timetable, now, row.time_schedule_cursor_at);
      if (!sameSchedulePreview(preview, row.next_run_info_json, now)) {
        await transaction.updateTable('dags').set({ next_run_info_json: preview })
          .where('dag_id', '=', definition.dagId).execute();
      }
    });
  }

  async getTimeScheduleCursor(definition: DAGDefinition, now: Date): Promise<TimeScheduleCursor | null> {
    if (definition.timetableDefinition === null || !definition.timetablePeriodic) {
      throw new TypeError('A time schedule cursor requires a periodic timetable.');
    }
    if (Number.isNaN(now.getTime())) throw new TypeError('Scheduler time must be a valid Date.');
    const expected = timeScheduleDefinitionKey(definition);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForAutomaticScheduling(transaction, definition.dagId, 'scheduled'))) return null;
      const row = await transaction.selectFrom('dags')
        .select(['definition_json', 'version_number', 'time_schedule_cursor_at'])
        .where('dag_id', '=', definition.dagId).where('is_stale', '=', 0).executeTakeFirst();
      if (row === undefined || timeScheduleDefinitionKey(parseJson<DAGDefinition>(row.definition_json, 'DAG definition')) !== expected) {
        return null;
      }
      const evaluatedAt = row.time_schedule_cursor_at ?? now.toISOString();
      if (row.time_schedule_cursor_at === null) {
        await transaction.updateTable('dags').set({ time_schedule_cursor_at: evaluatedAt })
          .where('dag_id', '=', definition.dagId).execute();
      }
      return Object.freeze({ evaluatedAt: new Date(evaluatedAt), versionNumber: row.version_number });
    });
  }

  async tryCreateScheduledDagRun(
    dagRun: DagRun,
    event: Extract<DagRunEvent, { type: 'dag_run_state' }>,
    conf: Readonly<Record<string, unknown>>,
    maxActiveRuns: number,
    assetEventIds: readonly string[] = [],
    timeCursor?: TimeScheduleCursor,
    queuedAssetEventIds?: readonly string[],
    scheduleCursor?: { readonly previousRunId: string | null; readonly timetable: Timetable | null },
  ): Promise<boolean> {
    validateMaxActiveRuns(maxActiveRuns);
    if (timeCursor !== undefined &&
        (!Number.isSafeInteger(timeCursor.versionNumber) || timeCursor.versionNumber < 1 ||
          Number.isNaN(timeCursor.evaluatedAt.getTime()) || Number.isNaN(event.timestamp.getTime()) ||
          dagRun.runAfter.getTime() > event.timestamp.getTime())) {
      throw new TypeError('The time schedule cursor or run time is invalid.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForAutomaticScheduling(transaction, dagRun.dagId, 'scheduled'))) {
        return false;
      }
      if (scheduleCursor !== undefined) {
        const latest = await selectLastAutomatedRun(
          transaction, dagRun.dagId, scheduleCursor.timetable?.partitioned === true, scheduleCursor.timetable,
        );
        if ((latest?.run_id ?? null) !== scheduleCursor.previousRunId) return false;
      }
      let existingRun = transaction.selectFrom('dag_runs').select('id')
        .where('dag_id', '=', dagRun.dagId).where('run_type', 'in', ['scheduled', 'backfill']);
      if (dagRun.partitionDate !== null) {
        const partitionDate = dagRun.partitionDate.toISOString();
        const partitionKey = dagRun.partitionKey;
        existingRun = existingRun.where((expression) => partitionKey === null
          ? expression('partition_date', '=', partitionDate)
          : expression.or([
              expression('partition_date', '=', partitionDate),
              expression.and([expression('partition_date', 'is', null), expression('partition_key', '=', partitionKey)]),
            ]));
      } else if (dagRun.partitionKey !== null) {
        existingRun = existingRun.where('partition_key', '=', dagRun.partitionKey);
      } else if (dagRun.logicalDate !== null) {
        existingRun = existingRun.where('logical_date', '=', dagRun.logicalDate.toISOString())
          .where('run_after', '=', dagRun.runAfter.toISOString());
      } else {
        existingRun = existingRun.where('run_after', '=', dagRun.runAfter.toISOString());
      }
      if (await existingRun.executeTakeFirst() !== undefined) return false;
      let retainTimeCursor = false;
      if (timeCursor !== undefined) {
        const cursor = await transaction.selectFrom('dags')
          .select(['version_number', 'time_schedule_cursor_at', 'definition_json'])
          .where('dag_id', '=', dagRun.dagId).executeTakeFirstOrThrow();
        if (cursor.version_number !== timeCursor.versionNumber ||
            cursor.time_schedule_cursor_at !== timeCursor.evaluatedAt.toISOString()) return false;
        retainTimeCursor = parseJson<DAGDefinition>(cursor.definition_json, 'DAG definition').timetableDefinition?.type === 'events';
      }
      const activeRuns = await countDagRunsInStates(transaction, dagRun.dagId, ['queued', 'running']);
      if (activeRuns >= maxActiveRuns) {
        return false;
      }
      const uniqueAssetEventIds = [...new Set(assetEventIds)];
      if (uniqueAssetEventIds.length > 0) {
        if (!(await areAssetEventsAvailable(
          transaction, dagRun.dagId, uniqueAssetEventIds, queuedAssetEventIds ?? uniqueAssetEventIds,
        ))) {
          return false;
        }
      }
      const result = await transaction
        .insertInto('dag_runs')
        .values(toDagRunRow(dagRun, conf, null, null, await getCurrentDagBundleVersion(transaction, dagRun.dagId)))
        .onConflict((conflict) => conflict.columns(['dag_id', 'run_id']).doNothing())
        .executeTakeFirst();
      if (result.numInsertedOrUpdatedRows === 0n) {
        throw new Error(`Timetable generated an existing run ID "${dagRun.runId}" for DAG "${dagRun.dagId}".`);
      }
      await insertDagRunEvent(transaction, event);
      for (const eventId of uniqueAssetEventIds) {
        await transaction
          .insertInto('asset_event_consumptions')
          .values({
            event_id: eventId,
            consumer_dag_id: dagRun.dagId,
            dag_id: dagRun.dagId,
            run_id: dagRun.runId,
            consumed_at: event.timestamp.toISOString(),
          })
          .execute();
      }
      if (uniqueAssetEventIds.length > 0) {
        await transaction
          .deleteFrom('asset_dag_run_queue')
          .where('target_dag_id', '=', dagRun.dagId)
          .where('asset_event_id', 'in', uniqueAssetEventIds)
          .execute();
      }
      await transaction.updateTable('dags').set({
        next_run_info_json: null,
        ...(timeCursor === undefined ? {} : { time_schedule_cursor_at: retainTimeCursor ? event.timestamp.toISOString() : null }),
      }).where('dag_id', '=', dagRun.dagId).execute();
      return true;
    });
  }

  async claimDagRunExecutionLease(
    dagId: string,
    runId: string,
    state: 'queued' | 'running',
    leaseMs = 60_000,
    expiredOnly = false,
  ): Promise<string | null> {
    if (!Number.isSafeInteger(leaseMs) || leaseMs < 1) {
      throw new RangeError('DAG run lease duration must be a positive safe integer.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const now = new Date();
      const token = randomUUID();
      const values = { dag_id: dagId, run_id: runId, token, expires_at: new Date(now.getTime() + leaseMs).toISOString() };
      if (expiredOnly) {
        const updated = await transaction.updateTable('dag_run_execution_leases')
          .set({ token, expires_at: values.expires_at })
          .where('dag_id', '=', dagId).where('run_id', '=', runId)
          .where('expires_at', '<=', now.toISOString()).executeTakeFirst();
        if (updated.numUpdatedRows === 0n) return null;
      } else {
        const claimed = await transaction.insertInto('dag_run_execution_leases').values(values)
          .onConflict((conflict) => conflict.columns(['dag_id', 'run_id'])
            .doUpdateSet({ token, expires_at: values.expires_at })
            .where('dag_run_execution_leases.expires_at', '<=', now.toISOString()))
          .executeTakeFirst();
        if (claimed.numInsertedOrUpdatedRows === 0n) return null;
      }
      const run = await transaction.selectFrom('dag_runs').select('state')
        .where('dag_id', '=', dagId).where('run_id', '=', runId).executeTakeFirst();
      if (run?.state !== state) {
        await transaction.deleteFrom('dag_run_execution_leases').where('token', '=', token).execute();
        return null;
      }
      if (state === 'queued') {
        await requestDagRunWorkloadCancellation(transaction, dagId, runId);
        const active = await transaction.selectFrom('task_workloads').select('workload_id')
          .where('dag_id', '=', dagId).where('run_id', '=', runId).where('task_id', '!=', '__deadline_callback__')
          .where('state', 'in', ['queued', 'running', 'cancelling']).executeTakeFirst();
        if (active !== undefined) {
          await transaction.deleteFrom('dag_run_execution_leases').where('token', '=', token).execute();
          return null;
        }
      }
      return token;
    });
  }

  async isDagRunSchedulingSuspended(dagId: string, runId: string): Promise<boolean> {
    await this.initialize();
    return !(await isDagRunSchedulingAvailable(this.db, dagId, runId, 'running'));
  }

  async renewDagRunExecutionLease(dagId: string, runId: string, token: string, leaseMs = 60_000): Promise<boolean> {
    if (!Number.isSafeInteger(leaseMs) || leaseMs < 1) {
      throw new RangeError('DAG run lease duration must be a positive safe integer.');
    }
    await this.initialize();
    const now = new Date();
    const result = await this.db.updateTable('dag_run_execution_leases')
      .set({ expires_at: new Date(now.getTime() + leaseMs).toISOString() })
      .where('dag_id', '=', dagId).where('run_id', '=', runId).where('token', '=', token)
      .where('expires_at', '>', now.toISOString()).executeTakeFirst();
    return result.numUpdatedRows > 0n;
  }

  async releaseDagRunExecutionLease(dagId: string, runId: string, token: string): Promise<void> {
    await this.initialize();
    await this.db.deleteFrom('dag_run_execution_leases')
      .where('dag_id', '=', dagId).where('run_id', '=', runId).where('token', '=', token).execute();
  }

  async expireDagRunExecutionLease(dagId: string, runId: string, token: string): Promise<void> {
    await this.initialize();
    await this.db.updateTable('dag_run_execution_leases').set({ expires_at: new Date(0).toISOString() })
      .where('dag_id', '=', dagId).where('run_id', '=', runId).where('token', '=', token).execute();
  }

  async interruptDagRunExecutionLease(dagId: string, runId: string, token: string): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, dagId, runId, token);
      await requestDagRunWorkloadCancellation(transaction, dagId, runId);
      await transaction.updateTable('dag_run_execution_leases').set({ expires_at: new Date(0).toISOString() })
        .where('dag_id', '=', dagId).where('run_id', '=', runId).where('token', '=', token).execute();
    });
  }

  async quiesceDagRunWorkloads(dagId: string, runId: string, token: string): Promise<boolean> {
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, dagId, runId, token);
      await requestDagRunWorkloadCancellation(transaction, dagId, runId);
      const live = await transaction.selectFrom('task_workloads').select('workload_id')
        .where('dag_id', '=', dagId).where('run_id', '=', runId).where('task_id', '!=', '__deadline_callback__')
        .where('state', 'in', ['running', 'cancelling', 'queued']).executeTakeFirst();
      return live === undefined;
    });
  }

  async discardDagRunTaskSlotClaims(dagId: string, runId: string, token: string): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, dagId, runId, token);
      await lockTaskSlotScheduling(transaction);
      await transaction.deleteFrom('task_slot_claims').where('dag_id', '=', dagId).where('run_id', '=', runId).execute();
    });
  }

  async listExpiredDagRunExecutionLeases(
    now: Date, limit: number, scope?: DagRunSchedulingScope, offset = 0,
  ): Promise<readonly DagRunRecord[]> {
    if (!Number.isSafeInteger(limit) || limit < 1) throw new RangeError('Lease listing limit must be positive.');
    if (!Number.isSafeInteger(offset) || offset < 0) throw new RangeError('Lease listing offset must be non-negative.');
    await this.initialize();
    const rows = await this.db.selectFrom('dag_runs as run')
      .innerJoin('dag_run_execution_leases as lease', (join) => join
        .onRef('run.dag_id', '=', 'lease.dag_id').onRef('run.run_id', '=', 'lease.run_id'))
      .selectAll('run').where('run.state', '=', 'running').where('lease.expires_at', '<=', now.toISOString())
      .where(dagSchedulingScopeCondition(scope, 'run'))
      .where(dagRunExecutionSchedulingCondition('run'))
      .where(sql<boolean>`not exists (
        select 1 from task_workloads as workload
        where workload.dag_id = run.dag_id and workload.run_id = run.run_id
          and workload.task_id <> '__deadline_callback__' and workload.state = 'cancelling'
          and workload.lease_expires_at > ${new Date().toISOString()}
      )`)
      .orderBy('lease.expires_at').orderBy('run.id').limit(limit).offset(offset).execute();
    return rows.map(mapDagRunRecord);
  }

  async claimQueuedDagRun(
    dagId: string,
    runId: string,
    startedAt = new Date(),
    maxActiveRuns = 16,
    backfill?: Pick<BackfillRecord, 'id' | 'maxActiveRuns'>,
    executionLease?: string,
    allowPaused = false,
  ): Promise<boolean> {
    if (Number.isNaN(startedAt.getTime())) {
      throw new TypeError('DAG run start time must be a valid Date.');
    }
    validateMaxActiveRuns(maxActiveRuns);
    if (backfill !== undefined) {
      validateBackfillId(backfill.id);
      validateMaxActiveRuns(backfill.maxActiveRuns);
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, dagId, runId, executionLease);
      if (backfill !== undefined) {
        if (!(await lockBackfillForScheduling(transaction, backfill.id))) {
          return false;
        }
        const backfillState = await transaction
          .selectFrom('backfills')
          .select(['dag_id', 'is_paused', 'state', 'max_active_runs'])
          .where('id', '=', backfill.id)
          .executeTakeFirst();
        if (
          backfillState === undefined ||
          backfillState.dag_id !== dagId ||
          backfillState.is_paused === 1 ||
          backfillState.state !== 'active'
        ) {
          return false;
        }
        const runningRuns = await transaction
          .selectFrom('dag_runs')
          .select((expression) => expression.fn.countAll().as('count'))
          .where('backfill_id', '=', backfill.id)
          .where('state', '=', 'running')
          .executeTakeFirstOrThrow();
        if (Number(runningRuns.count) >= Math.min(backfill.maxActiveRuns, backfillState.max_active_runs)) {
          return false;
        }
      }
      if (!(await lockDagForScheduling(transaction, dagId)) ||
          !(await isDagRunSchedulingAvailable(transaction, dagId, runId, 'queued', allowPaused))) {
        return false;
      }
      if (backfill === undefined) {
        const runningRuns = await countDagRunsInStates(transaction, dagId, ['running']);
        if (runningRuns >= maxActiveRuns) {
          return false;
        }
      }
      const claimQuery = transaction
        .updateTable('dag_runs')
        .set({
          state: 'running',
          start_date: startedAt.toISOString(),
        })
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .where('state', '=', 'queued')
        .where('run_after', '<=', startedAt.toISOString());
      const scopedClaimQuery = backfill === undefined
        ? claimQuery.where('backfill_id', 'is', null)
        : claimQuery.where('backfill_id', '=', backfill.id);
      const result = await scopedClaimQuery.executeTakeFirst();
      if (result.numUpdatedRows === 0n) {
        return false;
      }
      await insertDagRunEvent(
        transaction,
        Object.freeze({
          type: 'dag_run_state',
          dagId,
          runId,
          state: 'running',
          timestamp: new Date(startedAt),
        }),
      );
      return true;
    });
  }

  async recordDagRunState(
    dagRun: DagRun,
    event: Extract<DagRunEvent, { type: 'dag_run_state' }>,
    executionLease?: string,
    expectedDagVersionId?: string | null,
  ): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, dagRun.dagId, dagRun.runId, executionLease);
      const checkVersion = expectedDagVersionId !== undefined &&
        (dagRun.state === 'success' || dagRun.state === 'failed');
      await lockDagForScheduling(transaction, dagRun.dagId);
      if (checkVersion && !(await isDagRunDefinitionCurrent(transaction, dagRun.dagId, dagRun.runId, expectedDagVersionId))) {
        throw new DagRunDefinitionChangedError();
      }
      const result = await transaction
        .updateTable('dag_runs')
        .set({
          state: dagRun.state,
          ...(dagRun.state === 'queued' ? { deadline_planned: 0 } : {}),
          ...(dagRun.startDate === null ? {} : { start_date: dagRun.startDate.toISOString() }),
          end_date: dagRun.endDate?.toISOString() ?? null,
        })
        .where('dag_id', '=', dagRun.dagId)
        .where('run_id', '=', dagRun.runId)
        .executeTakeFirst();
      if (result.numUpdatedRows === 0n) {
        throw new Error(`DAG run "${dagRun.dagId}/${dagRun.runId}" was not created before its state update.`);
      }
      if (dagRun.state === 'success' || dagRun.state === 'failed') {
        await transaction
          .updateTable('task_triggers')
          .set({ state: 'consumed', lease_owner: null, lease_expires_at: null })
          .where('dag_id', '=', dagRun.dagId)
          .where('run_id', '=', dagRun.runId)
          .where('state', 'in', ['waiting', 'running', 'fired', 'failed', 'claimed'])
          .execute();
      }
      await insertDagRunEvent(transaction, event);
      if (dagRun.state === 'failed') {
        await autoPauseDagAfterConsecutiveFailures(transaction, dagRun.dagId);
      }
    });
  }

  async setDagRunState(
    dagId: string,
    runId: string,
    state: Exclude<DagRunState, 'running'>,
    taskDefinitions: readonly TaskDefinition[],
    updatedAt = new Date(),
    options: DagRunStateMutationOptions = {},
    executionLease?: string,
  ): Promise<DagRunStateMutationResult> {
    if (state !== 'queued' && state !== 'success' && state !== 'failed') {
      throw new TypeError('Mutable DAG run state must be queued, success, or failed.');
    }
    if (!(updatedAt instanceof Date) || Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('DAG run state update time must be a valid Date.');
    }
    if (typeof options.timedOut !== 'undefined' && typeof options.timedOut !== 'boolean') {
      throw new TypeError('DAG run timeout state option must be a boolean.');
    }
    const timedOut = options.timedOut ?? false;
    if (timedOut && state !== 'failed') {
      throw new TypeError('A timed-out DAG run must transition to failed.');
    }
    await this.initialize();
    try {
      return await this.db.transaction().execute(async (transaction) => {
        await lockDagRunExecutionLease(transaction, dagId, runId, executionLease);
        await lockDagForScheduling(transaction, dagId);
        const run = await transaction
          .selectFrom('dag_runs')
          .selectAll()
          .where('dag_id', '=', dagId)
          .where('run_id', '=', runId)
          .executeTakeFirst();
        if (run === undefined) {
          return 'not_found';
        }
        if (options.expectedDagVersionId !== undefined &&
            !(await isDagRunDefinitionCurrent(transaction, dagId, runId, options.expectedDagVersionId))) {
          throw new DagRunDefinitionChangedError();
        }
        if (timedOut && run.state !== 'running') {
          return 'conflict';
        }

        const timestamp = updatedAt.toISOString();
        const definitionsByTaskId = new Map(taskDefinitions.map((task) => [task.taskId, task]));
        const unfinishedTaskStates = new Set<TaskState>([
          'none', 'scheduled', 'queued', 'running', 'restarting', 'up_for_retry', 'up_for_reschedule',
          'deferred', 'awaiting_input',
        ]);
        const activeTaskStates = new Set<TaskState>(['running', 'up_for_reschedule', 'deferred']);
        let unfinishedTeardown = false;

        if (state === 'success' || state === 'failed') {
          const taskRows = await transaction
            .selectFrom('task_instances').where('is_current', '=', 1)
            .selectAll()
            .where('dag_id', '=', dagId)
            .where('run_id', '=', runId)
            .execute();
          for (const row of taskRows) {
            const identity = decodeStoredTaskId(row.task_id);
            const definition = definitionsByTaskId.get(identity.taskId);
            if (definition === undefined || !unfinishedTaskStates.has(row.state)) {
              continue;
            }
            if (definition.teardown && !timedOut) {
              unfinishedTeardown = true;
              continue;
            }

            const nextState: TaskState = timedOut
              ? 'skipped'
              : activeTaskStates.has(row.state) ? state : 'skipped';
            const current = mapTaskInstance(row);
            const startDate = current.startDate ?? updatedAt;
            const endDate = current.endDate ?? updatedAt;
            const durationMs = Math.max(0, endDate.getTime() - startDate.getTime());
            const nextInstance: TaskInstance = Object.freeze({
              ...current,
              state: nextState,
              trigger: null,
              nextRunAt: null,
              rescheduleCount: 0,
              rescheduleStartedAt: null,
              retryReason: nextState === 'failed' ? current.retryReason ?? null : null,
              startDate,
              endDate,
              durationMs,
              updatedAt,
            });
            const workload = await transaction
              .selectFrom('task_workloads')
              .selectAll()
              .where('dag_id', '=', dagId)
              .where('run_id', '=', runId)
              .where('task_id', '=', row.task_id)
              .where('map_index', '=', row.map_index)
              .where('try_number', '=', row.try_number)
              .where('state', 'in', ['queued', 'running', 'cancelling'])
              .orderBy('created_at', 'desc')
              .executeTakeFirst();
            if (workload !== undefined) {
              const leaseExpired = (workload.state === 'running' || workload.state === 'cancelling') &&
                (workload.lease_expires_at === null || workload.lease_expires_at <= timestamp);
              if (leaseExpired) {
                if (!timedOut) {
                  throw new DagRunStateMutationConflictError();
                }
                const cancelled = await transaction
                  .updateTable('task_workloads')
                  .set({
                    state: 'cancelled',
                    result_payload: '',
                    result_upload_id: null,
                    result_chunk_count: null,
                    result_payload_sha256: null,
                    worker_id: null,
                    lease_expires_at: null,
                    updated_at: timestamp,
                    finished_at: timestamp,
                  })
                  .where('workload_id', '=', workload.workload_id)
                  .where('state', 'in', ['running', 'cancelling'])
                  .executeTakeFirst();
                if (cancelled.numUpdatedRows === 0n) {
                  throw new DagRunStateMutationConflictError();
                }
                await transaction.deleteFrom('task_workload_payload_chunks')
                  .where('workload_id', '=', workload.workload_id)
                  .execute();
              } else if (workload.state === 'queued') {
                const cancelled = await transaction
                  .updateTable('task_workloads')
                  .set({
                    state: 'cancelled',
                    result_payload: '',
                    result_upload_id: null,
                    result_chunk_count: null,
                    result_payload_sha256: null,
                    worker_id: null,
                    lease_expires_at: null,
                    updated_at: timestamp,
                    finished_at: timestamp,
                  })
                  .where('workload_id', '=', workload.workload_id)
                  .where('state', '=', 'queued')
                  .executeTakeFirst();
                if (cancelled.numUpdatedRows === 0n) {
                  throw new DagRunStateMutationConflictError();
                }
                await transaction.deleteFrom('task_workload_payload_chunks')
                  .where('workload_id', '=', workload.workload_id)
                  .execute();
              } else if (workload.state === 'running') {
                const cancelling = await transaction
                  .updateTable('task_workloads')
                  .set({ state: 'cancelling', updated_at: timestamp })
                  .where('workload_id', '=', workload.workload_id)
                  .where('state', '=', 'running')
                  .where('lease_expires_at', '>', timestamp)
                  .executeTakeFirst();
                if (cancelling.numUpdatedRows === 0n) {
                  throw new DagRunStateMutationConflictError();
                }
              }
            }
            const updated = await transaction
              .updateTable('task_instances').where('is_current', '=', 1)
              .set({
                state: nextState,
                next_run_at: null,
                reschedule_count: 0,
                reschedule_started_at: null,
                retry_reason: nextState === 'failed' ? current.retryReason ?? null : null,
                trigger_api_id: null,
                trigger_type: null,
                trigger_created_at: null,
                triggerer_instance_id: null,
                start_date: startDate.toISOString(),
                end_date: endDate.toISOString(),
                duration_ms: durationMs,
                updated_at: timestamp,
              })
              .where('dag_id', '=', dagId)
              .where('run_id', '=', runId)
              .where('task_id', '=', row.task_id)
              .where('map_index', '=', row.map_index)
              .where('state', '=', row.state)
              .where('try_number', '=', row.try_number)
              .executeTakeFirst();
            if (updated.numUpdatedRows === 0n) {
              throw new DagRunStateMutationConflictError();
            }

            const event: Extract<DagRunEvent, { type: 'task_instance_state' }> = Object.freeze({
              type: 'task_instance_state',
              dagId,
              runId,
              taskId: identity.taskId,
              state: nextState,
              tryNumber: current.tryNumber,
              timestamp: updatedAt,
              error: null,
            });
            await upsertTaskInstanceAttempt(transaction, nextInstance, event, row.dag_version_id);
            await insertTaskInstanceEvent(transaction, {
              dagId,
              runId,
              taskId: row.task_id,
              mapIndex: row.map_index,
              state: nextState,
              tryNumber: current.tryNumber,
              timestamp,
              errorJson: null,
            });
            await transaction
              .updateTable('task_triggers')
              .set({ state: 'consumed', lease_owner: null, lease_expires_at: null })
              .where('dag_id', '=', dagId)
              .where('run_id', '=', runId)
              .where('task_id', '=', row.task_id)
              .where('map_index', '=', row.map_index)
              .where('state', 'in', ['waiting', 'running', 'fired', 'failed', 'claimed'])
              .execute();
            if (nextState === 'success' && isTaskStateStoreClearOnSuccessEnabled()) {
              await transaction
                .deleteFrom('task_state_store')
                .where('dag_id', '=', dagId)
                .where('run_id', '=', runId)
                .where('task_id', '=', row.task_id)
                .where('map_index', '=', row.map_index)
                .execute();
            }
          }
          if (timedOut) {
            const representedTaskIds = new Set(taskRows.map((row) => decodeStoredTaskId(row.task_id).taskId));
            const missingTasks = taskDefinitions.filter((task) => !representedTaskIds.has(task.taskId));
            if (missingTasks.length > 0) {
              const defaultPoolName = await getDefaultTaskPoolForDagInTransaction(transaction, dagId);
              const resolveExecutor = await getStoredTaskExecutorResolver(transaction, dagId);
              const dagVersionId = await getDagRunVersionId(transaction, dagId, runId);
              for (const task of missingTasks) {
                const instance: TaskInstance = Object.freeze({
                  dagId,
                  taskId: task.taskId,
                  runId,
                  mapIndex: -1,
                  state: 'skipped',
                  tryNumber: 0,
                  maxTries: task.retries + 1,
                  executor: resolveExecutor(task.executor ?? null),
                  queue: task.queue ?? 'default',
                  pool: isDefaultTaskPool(task) ? defaultPoolName : task.pool,
                  poolSlots: task.poolSlots,
                  startDate: updatedAt,
                  endDate: updatedAt,
                  updatedAt,
                  durationMs: 0,
                  result: undefined,
                  error: null,
                });
                await transaction
                  .insertInto('task_instances')
                  .values(toTaskInstanceRow(instance, dagVersionId, updatedAt))
                  .execute();
                await insertTaskInstanceEvent(transaction, {
                  dagId,
                  runId,
                  taskId: encodeStoredTaskId(task.taskId, null, null),
                  mapIndex: -1,
                  state: 'skipped',
                  tryNumber: 0,
                  timestamp,
                  errorJson: null,
                });
                representedTaskIds.add(task.taskId);
              }
            }
          }
        }

        if (unfinishedTeardown && !timedOut) {
          return 'updated';
        }

        const stateUpdate = await transaction
          .updateTable('dag_runs')
          .set({ state, end_date: state === 'queued' ? null : timestamp,
            ...(state === 'queued' && run.state !== 'queued' ? { deadline_planned: 0 } : {}) })
          .where('dag_id', '=', dagId)
          .where('run_id', '=', runId)
          .where('state', '=', run.state)
          .executeTakeFirst();
        if (stateUpdate.numUpdatedRows === 0n) {
          throw new DagRunStateMutationConflictError();
        }
        if (run.state !== state) {
          await insertDagRunEvent(transaction, Object.freeze({
            type: 'dag_run_state',
            dagId,
            runId,
            state,
            timestamp: updatedAt,
          }));
        }
        if (state === 'failed') {
          await autoPauseDagAfterConsecutiveFailures(transaction, dagId);
        }
        return 'updated';
      });
    } catch (error) {
      if (error instanceof DagRunStateMutationConflictError) {
        return 'conflict';
      }
      throw error;
    }
  }

  async tryClaimTaskSlots(
    instance: TaskConcurrencyIdentity & Pick<TaskInstance, 'pool' | 'poolSlots'>,
    limits: {
      readonly maxActiveTasks: number;
      readonly maxActiveTisPerDag: number | null;
      readonly maxActiveTisPerDagRun: number | null;
    },
    leaseMs = 60_000,
    executionLease?: string,
    allowPaused = false,
  ): Promise<string | null> {
    if (!Number.isSafeInteger(leaseMs) || leaseMs < 1) {
      throw new RangeError('Task slot claim duration must be a positive safe integer.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, instance.dagId, instance.runId, executionLease);
      if (executionLease !== undefined && !allowPaused &&
          (!(await lockDagForScheduling(transaction, instance.dagId)) ||
            !(await isDagRunSchedulingAvailable(transaction, instance.dagId, instance.runId, 'running')))) {
        throw new DagRunPausedError();
      }
      await lockTaskSlotScheduling(transaction);
      const now = new Date();
      const nowIso = now.toISOString();
      const expired = await transaction.selectFrom('task_slot_claims').selectAll()
        .where('expires_at', '<=', nowIso).execute();
      for (const claim of expired) {
        await transaction.updateTable('task_instances').where('is_current', '=', 1)
          .set({ state: 'scheduled', queued_when: null, updated_at: nowIso })
          .where('dag_id', '=', claim.dag_id).where('run_id', '=', claim.run_id)
          .where('task_id', '=', claim.task_id).where('map_index', '=', claim.map_index)
          .where('state', '=', 'queued').execute();
        await transaction.deleteFrom('task_slot_claims').where('token', '=', claim.token).execute();
      }
      const taskId = encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex);
      const current = await transaction.selectFrom('task_instances').where('is_current', '=', 1).select('state')
        .where('dag_id', '=', instance.dagId).where('run_id', '=', instance.runId)
        .where('task_id', '=', taskId).where('map_index', '=', instance.mapIndex).executeTakeFirst();
      if (current === undefined || (current.state !== 'scheduled' && current.state !== 'none')) return null;
      const existing = await transaction.selectFrom('task_slot_claims').select('token')
        .where('dag_id', '=', instance.dagId).where('run_id', '=', instance.runId)
        .where('task_id', '=', taskId).where('map_index', '=', instance.mapIndex).executeTakeFirst();
      if (existing !== undefined) return null;
      const pool = await transaction.selectFrom('pools').select(['slots', 'include_deferred', 'team_name'])
        .where('pool_name', '=', instance.pool).executeTakeFirst();
      if (pool === undefined) throw new Error('Task pool "' + instance.pool + '" does not exist.');
      if (pool.team_name !== null) {
        const dag = await transaction.selectFrom('dags as dag')
          .leftJoin('dag_bundles as bundle', 'bundle.name', 'dag.bundle_name')
          .select('bundle.team_name').where('dag.dag_id', '=', instance.dagId).executeTakeFirst();
        if (dag?.team_name !== pool.team_name) {
          throw new TeamOwnershipConflictError('The task cannot use a pool owned by another team.');
        }
      }
      const taskPrefix = instance.taskId + '\u001f';
      const { rows: [usage] } = await sql<{
        pool_slots: number | string;
        run_tasks: number | string;
        task_across_runs: number | string;
        task_in_run: number | string;
      }>`
        with occupied as (
          select dag_id, run_id, task_id, map_index, state, pool_name, pool_slots
          from task_instances
          where is_current = 1 and state in ('queued', 'running', 'deferred', 'awaiting_input')
            and (dag_id = ${instance.dagId} or pool_name = ${instance.pool})
          union all
          select claim.dag_id, claim.run_id, claim.task_id, claim.map_index, 'queued', claim.pool_name, claim.pool_slots
          from task_slot_claims as claim
          where (claim.dag_id = ${instance.dagId} or claim.pool_name = ${instance.pool})
            and not exists (
              select 1 from task_instances as ti
              where ti.is_current = 1 and ti.state in ('queued', 'running', 'deferred', 'awaiting_input')
                and ti.dag_id = claim.dag_id and ti.run_id = claim.run_id
                and ti.task_id = claim.task_id and ti.map_index = claim.map_index
                and (ti.dag_id = ${instance.dagId} or ti.pool_name = ${instance.pool})
            )
        )
        select
          coalesce(sum(case when pool_name = ${instance.pool} and
            (state in ('queued', 'running') or (state = 'deferred' and ${pool.include_deferred} = 1))
            then pool_slots else 0 end), 0) as pool_slots,
          count(case when dag_id = ${instance.dagId} and run_id = ${instance.runId}
            and state in ('queued', 'running') then 1 end) as run_tasks,
          count(case when dag_id = ${instance.dagId} and
            (task_id = ${instance.taskId} or substr(task_id, 1, length(cast(${taskPrefix} as text))) = ${taskPrefix})
            then 1 end) as task_across_runs,
          count(case when dag_id = ${instance.dagId} and run_id = ${instance.runId} and
            (task_id = ${instance.taskId} or substr(task_id, 1, length(cast(${taskPrefix} as text))) = ${taskPrefix})
            then 1 end) as task_in_run
        from occupied
      `.execute(transaction);
      if (usage === undefined) throw new Error('Task slot usage was not returned.');
      const poolSlots = Number(usage.pool_slots);
      const runTasks = Number(usage.run_tasks);
      const taskAcrossRuns = Number(usage.task_across_runs);
      const taskInRun = Number(usage.task_in_run);
      if ((pool.slots !== -1 && poolSlots + instance.poolSlots > pool.slots) ||
          runTasks >= limits.maxActiveTasks ||
          (limits.maxActiveTisPerDag !== null && taskAcrossRuns >= limits.maxActiveTisPerDag) ||
          (limits.maxActiveTisPerDagRun !== null && taskInRun >= limits.maxActiveTisPerDagRun)) return null;
      const token = randomUUID();
      await transaction.insertInto('task_slot_claims').values({
        token, dag_id: instance.dagId, run_id: instance.runId, task_id: taskId, map_index: instance.mapIndex,
        pool_name: instance.pool, pool_slots: instance.poolSlots,
        expires_at: new Date(now.getTime() + leaseMs).toISOString(),
      }).execute();
      return token;
    });
  }

  async releaseTaskSlotClaim(token: string): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockTaskSlotScheduling(transaction);
      const claim = await transaction.selectFrom('task_slot_claims').selectAll()
        .where('token', '=', token).executeTakeFirst();
      if (claim === undefined) return;
      await transaction.updateTable('task_instances').where('is_current', '=', 1)
        .set({ state: 'scheduled', queued_when: null, updated_at: new Date().toISOString() })
        .where('dag_id', '=', claim.dag_id).where('run_id', '=', claim.run_id)
        .where('task_id', '=', claim.task_id).where('map_index', '=', claim.map_index)
        .where('state', '=', 'queued').execute();
      await transaction.deleteFrom('task_slot_claims').where('token', '=', token).execute();
    });
  }

  async recordTaskInstanceState(
    instance: TaskInstance,
    event: Extract<DagRunEvent, { type: 'task_instance_state' }>,
    assetEvents: readonly AssetEventInput[] = [],
    slotClaim?: string,
    executionLease?: string,
    allowPaused = false,
    expectedDagVersionId?: string | null,
  ): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, instance.dagId, instance.runId, executionLease);
      const checkVersion = expectedDagVersionId !== undefined &&
        ['none', 'scheduled', 'queued', 'running'].includes(event.state);
      const checkScheduling = event.state === 'running' && executionLease !== undefined && !allowPaused;
      if (checkVersion || checkScheduling) {
        if (!(await lockDagForScheduling(transaction, instance.dagId)) ||
            (checkScheduling && !(await isDagRunSchedulingAvailable(transaction, instance.dagId, instance.runId, 'running')))) {
          throw new DagRunPausedError();
        }
        if (checkVersion) {
          if (!(await isDagRunDefinitionCurrent(transaction, instance.dagId, instance.runId, expectedDagVersionId))) {
            throw new DagRunDefinitionChangedError();
          }
        }
      }
      if (slotClaim !== undefined) {
        await lockTaskSlotScheduling(transaction);
        const claim = await transaction.selectFrom('task_slot_claims').select('token')
          .where('token', '=', slotClaim).where('dag_id', '=', instance.dagId)
          .where('run_id', '=', instance.runId)
          .where('task_id', '=', encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex))
          .where('map_index', '=', instance.mapIndex).where('expires_at', '>', new Date().toISOString())
          .executeTakeFirst();
        if (claim === undefined || (event.state !== 'queued' && event.state !== 'running')) {
          throw new TaskSlotClaimExpiredError();
        }
        const locked = await transaction.updateTable('task_instances').where('is_current', '=', 1)
          .set({ updated_at: sql.ref('updated_at') })
          .where('dag_id', '=', instance.dagId).where('run_id', '=', instance.runId)
          .where('task_id', '=', encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex))
          .where('map_index', '=', instance.mapIndex)
          .where('state', 'in', event.state === 'queued' ? ['scheduled', 'none'] : ['queued'])
          .executeTakeFirst();
        if (locked.numUpdatedRows === 0n) throw new TaskSlotClaimExpiredError();
      }
      const dagVersionId = instance.dagVersionId === undefined
        ? await getDagRunVersionId(transaction, instance.dagId, instance.runId)
        : instance.dagVersionId;
      const updatedAt = event.timestamp;
      await transaction.updateTable('task_instances').where('is_current', '=', 1)
        .set({ rendered_fields_json: null })
        .where('dag_id', '=', instance.dagId).where('run_id', '=', instance.runId)
        .where('task_id', '=', encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex))
        .where('map_index', '=', instance.mapIndex).where('try_number', '!=', event.tryNumber).execute();
      await upsertCurrentTaskInstance(transaction, instance, dagVersionId, updatedAt);
      await upsertTaskInstanceAttempt(transaction, instance, event, dagVersionId, expectedDagVersionId);

      if (isTerminalTaskState(instance.state) || instance.state === 'up_for_reschedule') {
        await transaction.updateTable('task_triggers')
          .set({ state: 'consumed', lease_owner: null, lease_expires_at: null })
          .where('dag_id', '=', instance.dagId).where('run_id', '=', instance.runId)
          .where('task_id', '=', encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex))
          .where('map_index', '=', instance.mapIndex)
          .where('state', 'in', ['waiting', 'running', 'fired', 'failed', 'claimed']).execute();
      }

      await insertTaskInstanceEvent(transaction, {
        dagId: event.dagId,
        runId: event.runId,
        taskId: encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex),
        mapIndex: instance.mapIndex,
        state: event.state,
        tryNumber: event.tryNumber,
        timestamp: event.timestamp.toISOString(),
        errorJson: serializeOptionalJson(event.error, 'task error'),
      });
      if (slotClaim !== undefined && event.state === 'running') {
        await transaction.deleteFrom('task_slot_claims').where('token', '=', slotClaim).execute();
      }

      if (event.state === 'success' && isTaskStateStoreClearOnSuccessEnabled()) {
        await transaction
          .deleteFrom('task_state_store')
          .where('dag_id', '=', instance.dagId)
          .where('run_id', '=', instance.runId)
          .where('task_id', '=', encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex))
          .where('map_index', '=', instance.mapIndex)
          .execute();
      }

      if (event.state === 'success') {
        for (const assetEvent of assetEvents) {
          await insertAssetEvent(transaction, {
            ...assetEvent,
            sourceDagId: instance.dagId,
            sourceRunId: instance.runId,
            sourceTaskId: instance.taskId,
            sourceMapIndex: instance.mapIndex,
            sourceTaskInstanceId: createTaskInstanceId(instance),
            sourceRegionId: instance.regionId ?? null,
            sourceRegionIndex: instance.regionIndex ?? null,
            timestamp: assetEvent.timestamp ?? event.timestamp,
          });
        }
      }
    });
  }

  async recordTaskInstanceRetry(
    failedAttempt: TaskInstance,
    failedEvent: Extract<DagRunEvent, { type: 'task_instance_state' }>,
    retryingInstance: TaskInstance,
    retryingEvent: Extract<DagRunEvent, { type: 'task_instance_state' }>,
    executionLease?: string,
  ): Promise<void> {
    if (failedEvent.state !== 'failed' || retryingEvent.state !== 'up_for_retry' ||
        failedAttempt.tryNumber !== failedEvent.tryNumber ||
        retryingInstance.tryNumber !== retryingEvent.tryNumber ||
        retryingEvent.tryNumber !== failedEvent.tryNumber + 1) {
      throw new TypeError('A task retry must finalize one try before creating its successor.');
    }
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, retryingInstance.dagId, retryingInstance.runId, executionLease);
      const dagVersionId = retryingInstance.dagVersionId === undefined
        ? await getDagRunVersionId(transaction, retryingInstance.dagId, retryingInstance.runId)
        : retryingInstance.dagVersionId;
      const updatedAt = retryingEvent.timestamp;
      await upsertCurrentTaskInstance(transaction, retryingInstance, dagVersionId, updatedAt);

      await transaction.updateTable('task_triggers')
        .set({ state: 'consumed', lease_owner: null, lease_expires_at: null })
        .where('dag_id', '=', retryingInstance.dagId).where('run_id', '=', retryingInstance.runId)
        .where('task_id', '=', encodeStoredTaskId(retryingInstance.taskId, retryingInstance.regionId, retryingInstance.regionIndex))
        .where('map_index', '=', retryingInstance.mapIndex)
        .where('state', 'in', ['fired', 'failed', 'claimed']).execute();

      await upsertTaskInstanceAttempt(
        transaction,
        failedAttempt,
        failedEvent,
        failedAttempt.dagVersionId ?? dagVersionId,
      );
      await insertTaskInstanceEvent(transaction, {
        dagId: failedEvent.dagId,
        runId: failedEvent.runId,
        taskId: encodeStoredTaskId(failedAttempt.taskId, failedAttempt.regionId, failedAttempt.regionIndex),
        mapIndex: failedAttempt.mapIndex,
        state: failedEvent.state,
        tryNumber: failedEvent.tryNumber,
        timestamp: failedEvent.timestamp.toISOString(),
        errorJson: serializeOptionalJson(failedEvent.error, 'task error'),
      });

      await upsertTaskInstanceAttempt(transaction, retryingInstance, retryingEvent, dagVersionId);
      await insertTaskInstanceEvent(transaction, {
        dagId: retryingEvent.dagId,
        runId: retryingEvent.runId,
        taskId: encodeStoredTaskId(retryingInstance.taskId, retryingInstance.regionId, retryingInstance.regionIndex),
        mapIndex: retryingInstance.mapIndex,
        state: retryingEvent.state,
        tryNumber: retryingEvent.tryNumber,
        timestamp: retryingEvent.timestamp.toISOString(),
        errorJson: serializeOptionalJson(retryingEvent.error, 'task error'),
      });
    });
  }

  async recordTaskInstanceRenderedFields(
    scope: TaskWorkloadExecutionScope,
    fields: Readonly<Record<string, unknown>>,
    executionLease?: string,
  ): Promise<boolean> {
    validateNonEmptyString(scope.dagId, 'Rendered fields DAG ID', 250);
    validateNonEmptyString(scope.runId, 'Rendered fields run ID', 250);
    validateNonEmptyString(scope.taskId, 'Rendered fields task ID', 250);
    if (!Number.isSafeInteger(scope.mapIndex) || scope.mapIndex < -1 ||
        !Number.isSafeInteger(scope.tryNumber) || scope.tryNumber < 1 || !isRenderedFields(fields)) {
      throw new TypeError('Rendered fields or task identity is invalid.');
    }
    const json = serializeJson(sanitizeRenderedFields(fields), 'rendered task fields');
    const taskId = encodeStoredTaskId(scope.taskId, scope.regionId ?? null, scope.regionIndex ?? null);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, scope.dagId, scope.runId, executionLease);
      const updated = await transaction.updateTable('task_instances').where('is_current', '=', 1)
        .set({ rendered_fields_json: json, updated_at: new Date().toISOString() })
        .where('dag_id', '=', scope.dagId).where('run_id', '=', scope.runId)
        .where('task_id', '=', taskId).where('map_index', '=', scope.mapIndex)
        .where('try_number', '=', scope.tryNumber).where('state', '=', 'running').executeTakeFirst();
      if (updated.numUpdatedRows === 0n) return false;
      await transaction.updateTable('task_instance_attempts').set({ rendered_fields_json: json })
        .where('dag_id', '=', scope.dagId).where('run_id', '=', scope.runId)
        .where('task_id', '=', taskId).where('map_index', '=', scope.mapIndex)
        .where('try_number', '=', scope.tryNumber).where('state', '=', 'running').execute();
      return true;
    });
  }

  async recordTaskInstanceExecutionMetadata(
    scope: TaskWorkloadExecutionScope,
    metadata: TaskExecutionMetadata,
    observedAt = new Date(),
    executionLease?: string,
  ): Promise<boolean> {
    validateNonEmptyString(scope.dagId, 'Task execution metadata DAG ID', 250);
    validateNonEmptyString(scope.runId, 'Task execution metadata run ID', 250);
    validateNonEmptyString(scope.taskId, 'Task execution metadata task ID', 250);
    if (!Number.isSafeInteger(scope.mapIndex) || scope.mapIndex < -1 ||
        !Number.isSafeInteger(scope.tryNumber) || scope.tryNumber < 1) {
      throw new RangeError('Task execution metadata identity is invalid.');
    }
    if (!(observedAt instanceof Date) || Number.isNaN(observedAt.getTime())) {
      throw new TypeError('Task execution metadata time must be a valid Date.');
    }
    validateTaskExecutionMetadata(metadata);
    const taskId = encodeStoredTaskId(scope.taskId, scope.regionId ?? null, scope.regionIndex ?? null);
    const timestamp = observedAt.toISOString();
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, scope.dagId, scope.runId, executionLease);
      const updated = await transaction
        .updateTable('task_instances').where('is_current', '=', 1)
        .set({
          hostname: metadata.hostname,
          unixname: metadata.unixname,
          pid: metadata.pid,
          updated_at: timestamp,
        })
        .where('dag_id', '=', scope.dagId)
        .where('run_id', '=', scope.runId)
        .where('task_id', '=', taskId)
        .where('map_index', '=', scope.mapIndex)
        .where('try_number', '=', scope.tryNumber)
        .where('state', '=', 'running')
        .executeTakeFirst();
      if (updated.numUpdatedRows === 0n) {
        return false;
      }
      await transaction
        .updateTable('task_instance_attempts')
        .set({ hostname: metadata.hostname, unixname: metadata.unixname, pid: metadata.pid })
        .where('dag_id', '=', scope.dagId)
        .where('run_id', '=', scope.runId)
        .where('task_id', '=', taskId)
        .where('map_index', '=', scope.mapIndex)
        .where('try_number', '=', scope.tryNumber)
        .where('state', '=', 'running')
        .execute();
      return true;
    });
  }

  async deferTaskInstance(
    instance: TaskInstance,
    event: Extract<DagRunEvent, { type: 'task_instance_state' }>,
    specification: TriggerSpecification,
    timeoutAt: Date | null,
    hitlRequest?: HITLRequestInput,
    executionLease?: string,
    timeoutError?: TaskFailure,
  ): Promise<void> {
    const isHITL = event.state === 'awaiting_input' && instance.state === 'awaiting_input';
    if ((!isHITL && (event.state !== 'deferred' || instance.state !== 'deferred')) ||
        (isHITL !== (hitlRequest !== undefined))) {
      throw new TypeError('Task suspension must persist a matching deferred or awaiting_input state.');
    }
    if (timeoutAt !== null && Number.isNaN(timeoutAt.getTime())) {
      throw new TypeError('Trigger timeout date must be a valid Date.');
    }
    const trigger = normalizeTriggerSpecification(specification);
    if (hitlRequest !== undefined) {
      if (trigger.type !== 'airflow_typescript.hitl_wait' ||
          !Number.isSafeInteger(hitlRequest.requestIndex) || hitlRequest.requestIndex < 1 ||
          trigger.args.requestIndex !== hitlRequest.requestIndex) {
        throw new TypeError('HITL request data must match its persisted trigger.');
      }
      hitlRequest = { ...hitlRequest, request: normalizeHITLRequest(hitlRequest.request) };
    }
    const triggerId = randomUUID();
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, instance.dagId, instance.runId, executionLease);
      const dagVersionId = instance.dagVersionId === undefined
        ? await getDagRunVersionId(transaction, instance.dagId, instance.runId)
        : instance.dagVersionId;
      const updatedAt = event.timestamp;
      await upsertCurrentTaskInstance(transaction, instance, dagVersionId, updatedAt);
      await upsertTaskInstanceAttempt(transaction, instance, event, dagVersionId);
      await insertTaskInstanceEvent(transaction, {
        dagId: event.dagId,
        runId: event.runId,
        taskId: encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex),
        mapIndex: instance.mapIndex,
        state: event.state,
        tryNumber: event.tryNumber,
        timestamp: event.timestamp.toISOString(),
        errorJson: serializeOptionalJson(event.error, 'task error'),
      });
      await transaction
        .updateTable('task_triggers')
        .set({ state: 'consumed', lease_owner: null, lease_expires_at: null })
        .where('dag_id', '=', instance.dagId)
        .where('run_id', '=', instance.runId)
        .where('task_id', '=', encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex))
        .where('map_index', '=', instance.mapIndex)
        .where('state', 'in', ['waiting', 'running', 'fired', 'failed', 'claimed'])
        .execute();
      await transaction
        .insertInto('task_triggers')
        .values({
          trigger_id: triggerId,
          dag_id: instance.dagId,
          run_id: instance.runId,
          task_id: encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex),
          map_index: instance.mapIndex,
          trigger_type: trigger.type,
          args_json: serializeTaskTriggerArguments(trigger.args),
          state: 'waiting',
          event_json: null,
          error_json: null,
          timeout_at: timeoutAt?.toISOString() ?? null,
          timeout_error_json: timeoutError === undefined ? null : serializeJson(timeoutError, 'trigger timeout error'),
          lease_owner: null,
          lease_expires_at: null,
          created_at: event.timestamp.toISOString(),
        })
        .execute();
      await insertTaskTriggerLog(transaction, triggerId, 'created', event.timestamp);
      if (event.state === 'deferred') {
        const apiId = await transaction
          .insertInto('trigger_api_ids').values({ task_trigger_id: triggerId })
          .returning('api_id').executeTakeFirstOrThrow();
        await transaction
          .insertInto('task_trigger_api_ids')
          .values({ trigger_id: triggerId, api_id: apiId.api_id }).execute();
        await transaction
          .updateTable('task_instances').where('is_current', '=', 1)
          .set({
            trigger_api_id: apiId.api_id,
            trigger_type: trigger.type,
            trigger_created_at: event.timestamp.toISOString(),
            triggerer_instance_id: null,
          })
          .where('dag_id', '=', instance.dagId)
          .where('run_id', '=', instance.runId)
          .where('task_id', '=', encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex))
          .where('map_index', '=', instance.mapIndex)
          .execute();
      }
      if (hitlRequest !== undefined) {
        const request = hitlRequest.request;
        await transaction
          .insertInto('hitl_details')
          .values({
            task_instance_id: createTaskInstanceId(instance),
            dag_id: instance.dagId,
            run_id: instance.runId,
            task_id: encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex),
            map_index: instance.mapIndex,
            region_id: instance.regionId,
            region_index: instance.regionIndex,
            try_number: instance.tryNumber,
            request_index: hitlRequest.requestIndex,
            subject: request.subject,
            options_json: serializeJson(request.options, 'HITL options'),
            body: request.body ?? null,
            defaults_json: request.defaults == null ? null : serializeJson(request.defaults, 'HITL defaults'),
            multiple: request.multiple === true ? 1 : 0,
            params_json: serializeJson(request.params ?? {}, 'HITL params'),
            assigned_users_json: serializeJson(request.assignedUsers ?? [], 'HITL assigned users'),
            created_at: event.timestamp.toISOString(),
            responded_at: null,
            responded_by_json: null,
            chosen_options_json: null,
            params_input_json: serializeJson({}, 'HITL params_input'),
            timed_out: 0,
          })
          .onConflict((conflict) => conflict.columns([
            'dag_id', 'run_id', 'task_id', 'map_index', 'try_number', 'request_index',
          ]).doUpdateSet({
            subject: request.subject,
            options_json: serializeJson(request.options, 'HITL options'),
            body: request.body ?? null,
            defaults_json: request.defaults == null ? null : serializeJson(request.defaults, 'HITL defaults'),
            multiple: request.multiple === true ? 1 : 0,
            params_json: serializeJson(request.params ?? {}, 'HITL params'),
            assigned_users_json: serializeJson(request.assignedUsers ?? [], 'HITL assigned users'),
            created_at: event.timestamp.toISOString(),
            responded_at: null,
            responded_by_json: null,
            chosen_options_json: null,
            params_input_json: serializeJson({}, 'HITL params_input'),
            timed_out: 0,
          }))
          .execute();
      }
    });
  }

  async expireTaskTriggers(scope?: DagRunSchedulingScope, now = new Date(), limit = 100): Promise<number> {
    if (Number.isNaN(now.getTime())) throw new TypeError('Trigger expiration time must be a valid Date.');
    validateLimit(limit);
    await this.initialize();
    const nowIso = now.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const due = await transaction.selectFrom('task_triggers')
        .innerJoin('dag_runs', (join) => join
          .onRef('dag_runs.dag_id', '=', 'task_triggers.dag_id')
          .onRef('dag_runs.run_id', '=', 'task_triggers.run_id'))
        .selectAll('task_triggers')
        .where('dag_runs.state', '=', 'running')
        .where(dagSchedulingScopeCondition(scope, 'dag_runs'))
        .where('task_triggers.state', 'in', ['waiting', 'running'])
        .where('task_triggers.timeout_at', '<=', nowIso)
        .orderBy('task_triggers.timeout_at').limit(limit).execute();
      let expired = 0;
      for (const trigger of due) {
        const error = trigger.timeout_error_json ?? serializeJson({
          name: 'TriggerTimeoutError',
          message: `Trigger "${trigger.trigger_type}" exceeded its timeout.`,
          stack: null,
        }, 'trigger timeout error');
        const result = await transaction.updateTable('task_triggers')
          .set({ state: 'failed', error_json: error, lease_owner: null, lease_expires_at: null })
          .where('trigger_id', '=', trigger.trigger_id)
          .where('state', 'in', ['waiting', 'running'])
          .where('timeout_at', '<=', nowIso).executeTakeFirst();
        if (result.numUpdatedRows > 0n) {
          await insertTaskTriggerLog(transaction, trigger.trigger_id, 'failed', now);
          expired += 1;
        }
      }
      return expired;
    });
  }

  async listFiredTaskTriggersForRun(dagId: string, runId: string): Promise<readonly TaskTriggerRecord[]> {
    await this.initialize();
    const rows = await this.db.selectFrom('task_triggers').selectAll()
      .where('dag_id', '=', dagId).where('run_id', '=', runId)
      .where('state', 'in', ['fired', 'failed']).orderBy('created_at').execute();
    return Object.freeze(rows.map(mapTaskTrigger));
  }

  async listTaskTriggersForExecution(
    now = new Date(), limit = 100, teamScope?: string | null, queues?: readonly string[],
  ): Promise<readonly TaskTriggerRecord[]> {
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Triggerer time must be a valid Date.');
    }
    validateLimit(limit);
    const queueScope = taskTriggerQueueCondition(normalizeTriggerQueues(queues), isSqliteDatabase(this.db));
    await this.initialize();
    const nowIso = now.toISOString();
    const rows = await this.db
      .selectFrom('task_triggers')
      .innerJoin('dag_runs', (join) => join
        .onRef('dag_runs.dag_id', '=', 'task_triggers.dag_id')
        .onRef('dag_runs.run_id', '=', 'task_triggers.run_id'))
      .selectAll('task_triggers')
      .where('dag_runs.state', '=', 'running')
      .where(dagTeamScopeCondition(sql.ref('task_triggers.dag_id'), teamScope))
      .where(queueScope)
      .where((expression) => expression.or([
        expression('task_triggers.state', '=', 'waiting'),
        expression.and([
          expression('task_triggers.state', '=', 'running'),
          expression('task_triggers.lease_expires_at', '<=', nowIso),
        ]),
      ]))
      .orderBy('task_triggers.created_at')
      .limit(limit)
      .execute();
    return Object.freeze(rows.map(mapTaskTrigger));
  }

  async claimTaskTriggerForExecution(
    triggerId: string,
    owner: string,
    now: Date,
    leaseExpiresAt: Date,
    triggererId = owner,
    teamScope?: string | null,
    queues?: readonly string[],
  ): Promise<TaskTriggerRecord | null> {
    validateTriggerClaim(triggerId, owner, now, leaseExpiresAt);
    validateNonEmptyString(triggererId, 'Triggerer instance ID', 250);
    const queueScope = taskTriggerQueueCondition(normalizeTriggerQueues(queues), isSqliteDatabase(this.db));
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const nowIso = now.toISOString();
      const row = await transaction
        .selectFrom('task_triggers')
        .innerJoin('dag_runs', (join) => join
          .onRef('dag_runs.dag_id', '=', 'task_triggers.dag_id')
          .onRef('dag_runs.run_id', '=', 'task_triggers.run_id'))
        .selectAll('task_triggers')
        .where('task_triggers.trigger_id', '=', triggerId)
        .where('dag_runs.state', '=', 'running')
        .where(dagTeamScopeCondition(sql.ref('task_triggers.dag_id'), teamScope))
        .where(queueScope)
        .where((expression) => expression.or([
          expression('task_triggers.state', '=', 'waiting'),
          expression.and([
            expression('task_triggers.state', '=', 'running'),
            expression('task_triggers.lease_expires_at', '<=', nowIso),
          ]),
        ]))
        .executeTakeFirst();
      if (row === undefined) {
        return null;
      }
      const updated = await transaction
        .updateTable('task_triggers')
        .set({
          state: 'running',
          lease_owner: owner,
          triggerer_instance_id: triggererId,
          lease_expires_at: leaseExpiresAt.toISOString(),
        })
        .where('trigger_id', '=', triggerId)
        .where(dagTeamScopeCondition(sql.ref('task_triggers.dag_id'), teamScope))
        .where(queueScope)
        .where((expression) => expression.or([
          expression('state', '=', 'waiting'),
          expression.and([
            expression('state', '=', 'running'),
            expression('lease_expires_at', '<=', nowIso),
          ]),
        ]))
        .executeTakeFirst();
      if (updated.numUpdatedRows === 0n) {
        return null;
      }
      await insertTaskTriggerLog(transaction, triggerId, 'claimed', now);
      const apiId = await transaction
        .selectFrom('task_trigger_api_ids')
        .select('api_id')
        .where('trigger_id', '=', triggerId)
        .executeTakeFirst();
      if (apiId !== undefined) {
        await transaction
          .updateTable('task_instances').where('is_current', '=', 1)
          .set({ triggerer_instance_id: triggererId })
          .where('dag_id', '=', row.dag_id)
          .where('run_id', '=', row.run_id)
          .where('task_id', '=', row.task_id)
          .where('map_index', '=', row.map_index)
          .where('state', '=', 'deferred')
          .where('trigger_api_id', '=', apiId.api_id)
          .execute();
      }
      return mapTaskTrigger({ ...row, state: 'running', lease_owner: owner, lease_expires_at: leaseExpiresAt.toISOString() });
    });
  }

  async renewTaskTriggerLease(triggerId: string, owner: string, leaseExpiresAt: Date): Promise<boolean> {
    if (Number.isNaN(leaseExpiresAt.getTime())) {
      throw new TypeError('Trigger lease expiry must be a valid Date.');
    }
    await this.initialize();
    const trigger = await this.db
      .selectFrom('task_triggers')
      .select(['dag_id', 'run_id'])
      .where('trigger_id', '=', triggerId)
      .executeTakeFirst();
    if (trigger === undefined) {
      return false;
    }
    const dagRun = await this.getDagRunRecord(trigger.dag_id, trigger.run_id);
    if (dagRun === null || dagRun.dagRun.state !== 'running') {
      return false;
    }
    const result = await this.db
      .updateTable('task_triggers')
      .set({ lease_expires_at: leaseExpiresAt.toISOString() })
      .where('trigger_id', '=', triggerId)
      .where('state', '=', 'running')
      .where('lease_owner', '=', owner)
      .where('lease_expires_at', '>', new Date().toISOString())
      .executeTakeFirst();
    return result.numUpdatedRows > 0n;
  }

  async writeTaskTriggerLog(triggerId: string, owner: string, message: string): Promise<boolean> {
    validateTriggerLogMessage(message);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const now = new Date().toISOString();
      const locked = await transaction.updateTable('task_triggers')
        .set({ lease_owner: sql.ref('lease_owner') })
        .where('trigger_id', '=', triggerId).where('state', '=', 'running')
        .where('lease_owner', '=', owner).where('lease_expires_at', '>', now).executeTakeFirst();
      if (locked.numUpdatedRows === 0n) return false;
      await transaction.insertInto('task_trigger_logs').values({
        trigger_id: triggerId, event: 'message', message, created_at: now,
      }).execute();
      return true;
    });
  }

  async fireTaskTrigger(triggerId: string, owner: string, event: JsonValue, firedAt = new Date()): Promise<boolean> {
    if (Number.isNaN(firedAt.getTime())) {
      throw new TypeError('Trigger fire time must be a valid Date.');
    }
    const safeEvent = cloneJsonValue(event, 'Trigger event');
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const locked = await transaction.updateTable('task_triggers')
        .set({ lease_owner: sql.ref('lease_owner') })
        .where('trigger_id', '=', triggerId).where('state', '=', 'running')
        .where('lease_owner', '=', owner).where('lease_expires_at', '>', new Date().toISOString())
        .executeTakeFirst();
      if (locked.numUpdatedRows === 0n) return false;
      const trigger = await transaction
        .selectFrom('task_triggers')
        .selectAll()
        .where('trigger_id', '=', triggerId)
        .where('state', '=', 'running')
        .where('lease_owner', '=', owner)
        .executeTakeFirst();
      if (trigger === undefined) {
        return false;
      }
      let persistedEvent: JsonValue = safeEvent;
      if (trigger.trigger_type === 'airflow_typescript.hitl_wait') {
        const timeoutEvent = safeEvent as Record<string, unknown>;
        if (timeoutEvent.kind !== 'hitl_timeout' || typeof timeoutEvent.requestIndex !== 'number') {
          throw new TypeError('HITL trigger returned an invalid timeout event.');
        }
        const instance = await transaction
          .selectFrom('task_instances').where('is_current', '=', 1)
          .select('try_number')
          .where('dag_id', '=', trigger.dag_id)
          .where('run_id', '=', trigger.run_id)
          .where('task_id', '=', trigger.task_id)
          .where('map_index', '=', trigger.map_index)
          .executeTakeFirst();
        if (instance === undefined) {
          return false;
        }
        const detail = await transaction
          .selectFrom('hitl_details')
          .selectAll()
          .where('dag_id', '=', trigger.dag_id)
          .where('run_id', '=', trigger.run_id)
          .where('task_id', '=', trigger.task_id)
          .where('map_index', '=', trigger.map_index)
          .where('try_number', '=', instance.try_number)
          .where('request_index', '=', timeoutEvent.requestIndex)
          .executeTakeFirst();
        if (detail === undefined) {
          return false;
        }
        const timeoutResponse = timeoutEvent.response as Partial<HITLResponse> | undefined;
        const timedOut = await transaction
          .updateTable('hitl_details')
          .set({
            timed_out: 1,
            chosen_options_json: timeoutResponse?.chosenOptions === undefined
              ? null
              : serializeJson(timeoutResponse.chosenOptions, 'HITL timeout defaults'),
            params_input_json: serializeJson(timeoutResponse?.paramsInput ?? {}, 'HITL timeout params'),
          })
          .where('dag_id', '=', trigger.dag_id)
          .where('run_id', '=', trigger.run_id)
          .where('task_id', '=', trigger.task_id)
          .where('map_index', '=', trigger.map_index)
          .where('try_number', '=', instance.try_number)
          .where('request_index', '=', timeoutEvent.requestIndex)
          .where('responded_at', 'is', null)
          .where('timed_out', '=', 0)
          .executeTakeFirst();
        if (timedOut.numUpdatedRows === 0n) {
          return false;
        }
        const responses = await listHITLResumeResponses(transaction, {
          dagId: trigger.dag_id,
          runId: trigger.run_id,
          taskId: trigger.task_id,
          mapIndex: trigger.map_index,
          tryNumber: instance.try_number,
        });
        persistedEvent = cloneJsonValue({ kind: 'hitl_resume', responses }, 'HITL resume event');
      }
      const result = await transaction
        .updateTable('task_triggers')
        .set({
          state: 'fired',
          event_json: serializeJson(persistedEvent, 'trigger event'),
          error_json: null,
          lease_owner: null,
          triggerer_instance_id: null,
          lease_expires_at: null,
        })
        .where('trigger_id', '=', triggerId)
        .where('state', '=', 'running')
        .where('lease_owner', '=', owner)
        .executeTakeFirst();
      if (result.numUpdatedRows > 0n) await insertTaskTriggerLog(transaction, triggerId, 'fired', firedAt);
      return result.numUpdatedRows > 0n;
    });
  }

  async failTaskTrigger(triggerId: string, owner: string, error: TaskFailure): Promise<boolean> {
    await this.initialize();
    const now = new Date();
    return this.db.transaction().execute(async (transaction) => {
      const result = await transaction.updateTable('task_triggers').set({
        state: 'failed', error_json: serializeJson(error, 'trigger error'), lease_owner: null, lease_expires_at: null,
        triggerer_instance_id: null,
      }).where('trigger_id', '=', triggerId).where('state', '=', 'running')
        .where('lease_owner', '=', owner).where('lease_expires_at', '>', now.toISOString()).executeTakeFirst();
      if (result.numUpdatedRows === 0n) return false;
      await insertTaskTriggerLog(transaction, triggerId, 'failed', now);
      return true;
    });
  }

  async releaseTaskTriggerExecution(triggerId: string, owner: string): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      const locked = await transaction.updateTable('task_triggers')
        .set({ lease_owner: sql.ref('lease_owner') })
        .where('trigger_id', '=', triggerId).where('state', '=', 'running')
        .where('lease_owner', '=', owner).where('lease_expires_at', '>', new Date().toISOString())
        .executeTakeFirst();
      if (locked.numUpdatedRows === 0n) return;
      const trigger = await transaction
        .selectFrom('task_triggers')
        .select(['dag_id', 'run_id', 'task_id', 'map_index'])
        .where('trigger_id', '=', triggerId)
        .where('state', '=', 'running')
        .where('lease_owner', '=', owner)
        .executeTakeFirst();
      if (trigger === undefined) {
        return;
      }
      const updated = await transaction
        .updateTable('task_triggers')
        .set({ state: 'waiting', lease_owner: null, lease_expires_at: null, triggerer_instance_id: null })
        .where('trigger_id', '=', triggerId)
        .where('state', '=', 'running')
        .where('lease_owner', '=', owner)
        .executeTakeFirst();
      if (updated.numUpdatedRows === 0n) {
        return;
      }
      await insertTaskTriggerLog(transaction, triggerId, 'released', new Date());
      const apiId = await transaction
        .selectFrom('task_trigger_api_ids')
        .select('api_id')
        .where('trigger_id', '=', triggerId)
        .executeTakeFirst();
      if (apiId !== undefined) {
        await transaction
          .updateTable('task_instances').where('is_current', '=', 1)
          .set({ triggerer_instance_id: null })
          .where('dag_id', '=', trigger.dag_id)
          .where('run_id', '=', trigger.run_id)
          .where('task_id', '=', trigger.task_id)
          .where('map_index', '=', trigger.map_index)
          .where('state', '=', 'deferred')
          .where('trigger_api_id', '=', apiId.api_id)
          .execute();
      }
    });
  }

  async listReadyDeferredDagRuns(
    now = new Date(), limit = 100, scope?: DagRunSchedulingScope, offset = 0,
  ): Promise<readonly DagRunRecord[]> {
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Scheduler time must be a valid Date.');
    }
    validateLimit(limit);
    if (!Number.isSafeInteger(offset) || offset < 0) throw new RangeError('Deferred run offset must be non-negative.');
    await this.initialize();
    const nowIso = new Date().toISOString();
    const rows = await this.db
      .selectFrom('task_triggers')
      .innerJoin('dag_runs', (join) => join
        .onRef('dag_runs.dag_id', '=', 'task_triggers.dag_id')
        .onRef('dag_runs.run_id', '=', 'task_triggers.run_id'))
      .select(['task_triggers.dag_id', 'task_triggers.run_id'])
      .distinct()
      .where('dag_runs.state', '=', 'running')
      .where(dagSchedulingScopeCondition(scope, 'dag_runs'))
      .where(dagRunExecutionSchedulingCondition('dag_runs'))
      .where(sql<boolean>`not exists (
        select 1 from dag_run_execution_leases as lease
        where lease.dag_id = dag_runs.dag_id and lease.run_id = dag_runs.run_id
          and lease.expires_at > ${new Date().toISOString()}
      )`)
      .where((expression) => expression.or([
        expression('task_triggers.state', 'in', ['fired', 'failed']),
        expression.and([
          expression('task_triggers.state', '=', 'claimed'),
          expression('task_triggers.lease_expires_at', '<=', nowIso),
        ]),
      ]))
      .orderBy('task_triggers.dag_id')
      .orderBy('task_triggers.run_id')
      .limit(limit)
      .offset(offset)
      .execute();
    const records = await Promise.all(rows.map((row) => this.getDagRunRecord(row.dag_id, row.run_id)));
    return Object.freeze(records.filter((record): record is DagRunRecord => record !== null));
  }

  async claimReadyTaskTriggers(
    dagId: string,
    runId: string,
    owner: string,
    now: Date,
    leaseExpiresAt: Date,
    executionLease?: string,
  ): Promise<readonly TaskTriggerRecord[]> {
    validateTriggerClaim(dagId + '/' + runId, owner, now, leaseExpiresAt);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, dagId, runId, executionLease);
      const nowIso = now.toISOString();
      const candidates = await transaction
        .selectFrom('task_triggers')
        .innerJoin('dag_runs', (join) => join
          .onRef('dag_runs.dag_id', '=', 'task_triggers.dag_id')
          .onRef('dag_runs.run_id', '=', 'task_triggers.run_id'))
        .selectAll('task_triggers')
        .where('task_triggers.dag_id', '=', dagId)
        .where('task_triggers.run_id', '=', runId)
        .where('dag_runs.state', '=', 'running')
        .where((expression) => expression.or([
          expression('task_triggers.state', 'in', ['fired', 'failed']),
          expression.and([
            expression('task_triggers.state', '=', 'claimed'),
            expression('task_triggers.lease_expires_at', '<=', nowIso),
          ]),
        ]))
        .orderBy('task_triggers.created_at')
        .execute();
      const claimed: TaskTriggerRecord[] = [];
      for (const row of candidates) {
        const result = await transaction
          .updateTable('task_triggers')
          .set({ state: 'claimed', lease_owner: owner, lease_expires_at: leaseExpiresAt.toISOString() })
          .where('trigger_id', '=', row.trigger_id)
          .where((expression) => expression.or([
            expression('state', 'in', ['fired', 'failed']),
            expression.and([
              expression('state', '=', 'claimed'),
              expression('lease_expires_at', '<=', nowIso),
            ]),
          ]))
          .executeTakeFirst();
        if (result.numUpdatedRows > 0n) {
          claimed.push(mapTaskTrigger({ ...row, state: 'claimed', lease_owner: owner, lease_expires_at: leaseExpiresAt.toISOString() }));
        }
      }
      return Object.freeze(claimed);
    });
  }

  async renewTaskTriggerClaims(
    triggerIds: readonly string[],
    owner: string,
    leaseExpiresAt: Date,
  ): Promise<boolean> {
    if (Number.isNaN(leaseExpiresAt.getTime())) {
      throw new TypeError('Trigger claim lease expiry must be a valid Date.');
    }
    await this.initialize();
    let allRenewed = true;
    await this.db.transaction().execute(async (transaction) => {
      for (const triggerId of triggerIds) {
        const result = await transaction
          .updateTable('task_triggers')
          .set({ lease_expires_at: leaseExpiresAt.toISOString() })
          .where('trigger_id', '=', triggerId)
          .where('state', '=', 'claimed')
          .where('lease_owner', '=', owner)
          .executeTakeFirst();
        if (result.numUpdatedRows === 0n) {
          const row = await transaction.selectFrom('task_triggers').select('state')
            .where('trigger_id', '=', triggerId).executeTakeFirst();
          if (row?.state !== 'consumed') allRenewed = false;
        }
      }
    });
    return allRenewed;
  }

  async acknowledgeTaskTriggerClaims(triggerIds: readonly string[], owner: string): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      for (const triggerId of triggerIds) {
        await transaction
          .updateTable('task_triggers')
          .set({ state: 'consumed', lease_owner: null, lease_expires_at: null })
          .where('trigger_id', '=', triggerId)
          .where('state', '=', 'claimed')
          .where('lease_owner', '=', owner)
          .execute();
      }
    });
  }

  async releaseTaskTriggerClaims(triggerIds: readonly string[], owner: string): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      for (const triggerId of triggerIds) {
        const row = await transaction
          .selectFrom('task_triggers')
          .select('error_json')
          .where('trigger_id', '=', triggerId)
          .where('state', '=', 'claimed')
          .where('lease_owner', '=', owner)
          .executeTakeFirst();
        if (row === undefined) {
          continue;
        }
        await transaction
          .updateTable('task_triggers')
          .set({
            state: row.error_json === null ? 'fired' : 'failed',
            lease_owner: null,
            lease_expires_at: null,
          })
          .where('trigger_id', '=', triggerId)
          .where('state', '=', 'claimed')
          .where('lease_owner', '=', owner)
          .execute();
      }
    });
  }

  async reclaimDagRunTriggerClaims(dagId: string, runId: string, token: string): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, dagId, runId, token);
      const claimed = await transaction.selectFrom('task_triggers').select(['trigger_id', 'error_json'])
        .where('dag_id', '=', dagId).where('run_id', '=', runId).where('state', '=', 'claimed').execute();
      for (const trigger of claimed) {
        await transaction.updateTable('task_triggers').set({
          state: trigger.error_json === null ? 'fired' : 'failed',
          lease_owner: null, lease_expires_at: null,
        }).where('trigger_id', '=', trigger.trigger_id).where('state', '=', 'claimed').execute();
      }
    });
  }

  async saveTaskInstance(
    instance: TaskInstance, executionLease?: string, expectedDagVersionId?: string | null,
  ): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, instance.dagId, instance.runId, executionLease);
      if (expectedDagVersionId !== undefined) {
        await lockDagForScheduling(transaction, instance.dagId);
        if (!(await isDagRunDefinitionCurrent(transaction, instance.dagId, instance.runId, expectedDagVersionId))) {
          throw new DagRunDefinitionChangedError();
        }
      }
      const dagVersionId = instance.dagVersionId === undefined
        ? await getDagRunVersionId(transaction, instance.dagId, instance.runId)
        : instance.dagVersionId;
      const updatedAt = new Date();
      await upsertCurrentTaskInstance(transaction, instance, dagVersionId, updatedAt);
    });
  }

  async patchTaskInstances(
    noteTargets: readonly TaskInstance[],
    stateTargets: readonly TaskInstance[],
    options: {
      readonly newState?: TaskInstanceManualState;
      readonly note?: string | null;
      readonly updatedAt?: Date;
      readonly failedDownstreamTargets?: readonly TaskInstanceClearTarget[];
    } = {},
  ): Promise<TaskInstancePatchResult> {
    const note = options.note === '' ? null : options.note ?? null;
    if (note !== null && [...note].length > 1000) {
      throw new RangeError('Task instance notes must be at most 1000 characters.');
    }
    if (stateTargets.length > 0 && options.newState === undefined) {
      throw new TypeError('A new state is required when state targets are supplied.');
    }
    if (
      options.newState !== undefined && options.newState !== 'success' &&
      options.newState !== 'failed' && options.newState !== 'skipped'
    ) {
      throw new TypeError('Manual task instance state must be success, failed, or skipped.');
    }
    const updatedAt = options.updatedAt ?? new Date();
    if (!(updatedAt instanceof Date) || Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('Task instance update time must be a valid Date.');
    }
    const targets = new Map<string, TaskInstance>();
    const noteTargetIds = new Set<string>();
    const stateTargetIds = new Set<string>();
    const failedDownstreamTargets = new Map<string, TaskInstanceClearTarget>();
    for (const target of noteTargets) {
      validateNonEmptyString(target.dagId, 'DAG identifier', 250);
      validateNonEmptyString(target.runId, 'DAG run identifier', 250);
      validateNonEmptyString(target.taskId, 'Task identifier', 250);
      encodeStoredTaskId(target.taskId, target.regionId ?? null, target.regionIndex ?? null);
      const identity = taskInstanceIdentity(target);
      targets.set(identity, target);
      noteTargetIds.add(identity);
    }
    for (const target of stateTargets) {
      validateNonEmptyString(target.dagId, 'DAG identifier', 250);
      validateNonEmptyString(target.runId, 'DAG run identifier', 250);
      validateNonEmptyString(target.taskId, 'Task identifier', 250);
      encodeStoredTaskId(target.taskId, target.regionId ?? null, target.regionIndex ?? null);
      const identity = taskInstanceIdentity(target);
      targets.set(identity, target);
      stateTargetIds.add(identity);
    }
    for (const target of options.failedDownstreamTargets ?? []) {
      validateNonEmptyString(target.dagId, 'DAG identifier', 250);
      validateNonEmptyString(target.runId, 'DAG run identifier', 250);
      validateNonEmptyString(target.taskId, 'Task identifier', 250);
      encodeStoredTaskId(target.taskId, target.regionId ?? null, target.regionIndex ?? null);
      if (!Number.isSafeInteger(target.mapIndex) || target.mapIndex < -1) {
        throw new RangeError('Failed downstream task map index must be a safe integer greater than or equal to -1.');
      }
      if (!Number.isSafeInteger(target.maxTries) || target.maxTries < 1) {
        throw new RangeError('Failed downstream task maxTries must be a positive safe integer.');
      }
      if (target.expectedTryNumber !== undefined &&
          (!Number.isSafeInteger(target.expectedTryNumber) || target.expectedTryNumber < 1)) {
        throw new RangeError('Failed downstream expected try number must be a positive safe integer.');
      }
      failedDownstreamTargets.set(taskInstanceIdentity(target), target);
    }
    if (failedDownstreamTargets.size > 0 && stateTargetIds.size === 0) {
      throw new TypeError('Failed downstream cleanup requires task state targets.');
    }
    if (targets.size === 0) {
      return Object.freeze({ state: 'updated', taskInstances: Object.freeze([]) });
    }
    if (stateTargetIds.size > 0 && ![...stateTargetIds].some((identity) => {
      const target = targets.get(identity);
      return target !== undefined && target.state !== options.newState;
    })) {
      return Object.freeze({ state: 'conflict', taskInstances: Object.freeze([]) });
    }

    await this.initialize();
    const timestamp = updatedAt.toISOString();
    try {
      return await this.db.transaction().execute(async (transaction) => {
        const dagIds = [...new Set([...failedDownstreamTargets.values()].map((target) => target.dagId))].sort();
        for (const dagId of dagIds) {
          if (!(await lockDagForScheduling(transaction, dagId))) {
            return Object.freeze({ state: 'not_found', taskInstances: Object.freeze([]) });
          }
        }
        const rows = new Map<string, Selectable<MetadataDatabase['task_instances']>>();
        for (const [identity, target] of targets) {
          const row = await transaction
            .selectFrom('task_instances').where('is_current', '=', 1)
            .selectAll()
            .where('dag_id', '=', target.dagId)
            .where('run_id', '=', target.runId)
            .where('task_id', '=', encodeStoredTaskId(target.taskId, target.regionId, target.regionIndex))
            .where('map_index', '=', target.mapIndex)
            .executeTakeFirst();
          if (row === undefined) {
            return Object.freeze({ state: 'not_found', taskInstances: Object.freeze([]) });
          }
          if (row.try_number !== target.tryNumber || row.state !== target.state) {
            return Object.freeze({ state: 'conflict', taskInstances: Object.freeze([]) });
          }
          rows.set(identity, row);
        }

        const failedDownstreamRows = new Map<string, Selectable<MetadataDatabase['task_instances']>>();
        for (const [identity, target] of failedDownstreamTargets) {
          let row = rows.get(identity);
          if (row === undefined) {
            row = await transaction
              .selectFrom('task_instances').where('is_current', '=', 1)
              .selectAll()
              .where('dag_id', '=', target.dagId)
              .where('run_id', '=', target.runId)
              .where('task_id', '=', encodeStoredTaskId(target.taskId, target.regionId, target.regionIndex))
              .where('map_index', '=', target.mapIndex)
              .executeTakeFirst();
          }
          if (row === undefined ||
              target.expectedTryNumber !== undefined && row.try_number !== target.expectedTryNumber ||
              target.expectedState !== undefined && row.state !== target.expectedState) {
            throw new TaskInstancePatchConflictError();
          }
          failedDownstreamRows.set(identity, row);
        }

        const updated: TaskInstance[] = [];
        for (const [identity, target] of targets) {
          const row = rows.get(identity);
          if (row === undefined) {
            throw new TaskInstancePatchConflictError();
          }
          const updatesState = stateTargetIds.has(identity) && target.state !== options.newState;
          const updatesNote = noteTargetIds.has(identity);
          if (!updatesState && !updatesNote) {
            continue;
          }
          const startDate = updatesState ? target.startDate ?? updatedAt : target.startDate;
          const endDate = updatesState ? target.endDate ?? updatedAt : target.endDate;
          const durationMs = updatesState && startDate !== null && endDate !== null
            ? Math.max(0, endDate.getTime() - startDate.getTime())
            : target.durationMs;
          const nextInstance: TaskInstance = Object.freeze({
            ...mapTaskInstance(row),
            ...(updatesState ? { state: options.newState! } : {}),
            ...(updatesState ? { trigger: null } : {}),
            ...(updatesState ? {
              nextRunAt: null,
              rescheduleCount: 0,
              rescheduleStartedAt: null,
              retryReason: null,
            } : {}),
            ...(updatesState ? { startDate, endDate, durationMs } : {}),
            ...(updatesNote ? { note } : {}),
            updatedAt,
          });
          const result = await transaction
            .updateTable('task_instances').where('is_current', '=', 1)
            .set({
              ...(updatesState ? { state: options.newState! } : {}),
              ...(updatesState ? {
                next_run_at: null,
                reschedule_count: 0,
                reschedule_started_at: null,
                retry_reason: null,
              } : {}),
              ...(updatesState ? {
                start_date: startDate?.toISOString() ?? null,
                end_date: endDate?.toISOString() ?? null,
                duration_ms: durationMs,
              } : {}),
              ...(updatesState ? {
                trigger_api_id: null,
                trigger_type: null,
                trigger_created_at: null,
                triggerer_instance_id: null,
              } : {}),
              ...(updatesNote ? { note } : {}),
              updated_at: timestamp,
            })
            .where('dag_id', '=', target.dagId)
            .where('run_id', '=', target.runId)
            .where('task_id', '=', row.task_id)
            .where('map_index', '=', target.mapIndex)
            .where('try_number', '=', target.tryNumber)
            .where('state', '=', target.state)
            .executeTakeFirst();
          if (result.numUpdatedRows === 0n) {
            throw new TaskInstancePatchConflictError();
          }

          if (updatesState) {
            const event: Extract<DagRunEvent, { type: 'task_instance_state' }> = {
              type: 'task_instance_state',
              dagId: target.dagId,
              runId: target.runId,
              taskId: target.taskId,
              state: options.newState!,
              tryNumber: target.tryNumber,
              timestamp: updatedAt,
              error: null,
            };
            await upsertTaskInstanceAttempt(transaction, nextInstance, event, row.dag_version_id);
            await insertTaskInstanceEvent(transaction, {
              dagId: target.dagId,
              runId: target.runId,
              taskId: row.task_id,
              mapIndex: target.mapIndex,
              state: options.newState!,
              tryNumber: target.tryNumber,
              timestamp,
              errorJson: null,
            });
            if (options.newState === 'success' && isTaskStateStoreClearOnSuccessEnabled()) {
              await transaction
                .deleteFrom('task_state_store')
                .where('dag_id', '=', target.dagId)
                .where('run_id', '=', target.runId)
                .where('task_id', '=', row.task_id)
                .where('map_index', '=', target.mapIndex)
                .execute();
            }
          }
          updated.push(nextInstance);
        }

        const clearedRuns = new Map<string, { dagId: string; runId: string }>();
        for (const [identity, target] of failedDownstreamTargets) {
          const row = failedDownstreamRows.get(identity);
          if (row === undefined) {
            throw new TaskInstancePatchConflictError();
          }
          const stateAfterPatch = stateTargetIds.has(identity) ? options.newState : row.state;
          if (stateAfterPatch !== 'failed' && stateAfterPatch !== 'upstream_failed') {
            continue;
          }
          const nextTryNumber = Math.max(1, row.try_number + 1);
          const nextMaxTries = row.try_number + target.maxTries;
          const cleared = await transaction
            .updateTable('task_instances').where('is_current', '=', 1)
            .set({
              state: 'none',
              try_number: nextTryNumber,
              max_tries: nextMaxTries,
              next_run_at: null,
              reschedule_count: 0,
              reschedule_started_at: null,
              retry_reason: null,
              updated_at: timestamp,
              start_date: null,
              end_date: null,
              trigger_api_id: null,
              trigger_type: null,
              trigger_created_at: null,
              triggerer_instance_id: null,
              duration_ms: null,
              result_json: null,
              error_json: null,
            })
            .where('dag_id', '=', target.dagId)
            .where('run_id', '=', target.runId)
            .where('task_id', '=', row.task_id)
            .where('map_index', '=', target.mapIndex)
            .where('try_number', '=', row.try_number)
            .where('state', '=', stateAfterPatch)
            .executeTakeFirst();
          if (cleared.numUpdatedRows === 0n) {
            throw new TaskInstancePatchConflictError();
          }
          await transaction
            .deleteFrom('xcoms')
            .where('dag_id', '=', target.dagId)
            .where('run_id', '=', target.runId)
            .where('task_id', '=', row.task_id)
            .where('map_index', '=', target.mapIndex)
            .execute();
          await transaction
            .updateTable('task_triggers')
            .set({ state: 'consumed', lease_owner: null, lease_expires_at: null })
            .where('dag_id', '=', target.dagId)
            .where('run_id', '=', target.runId)
            .where('task_id', '=', row.task_id)
            .where('map_index', '=', target.mapIndex)
            .where('state', 'in', ['waiting', 'running', 'fired', 'failed', 'claimed'])
            .execute();
          await insertTaskInstanceEvent(transaction, {
            dagId: target.dagId,
            runId: target.runId,
            taskId: row.task_id,
            mapIndex: target.mapIndex,
            state: 'none',
            tryNumber: nextTryNumber,
            timestamp,
            errorJson: null,
          });
          clearedRuns.set(dagRunIdentity(target.dagId, target.runId), {
            dagId: target.dagId,
            runId: target.runId,
          });
        }

        for (const runIdentity of clearedRuns.values()) {
          const run = await transaction
            .selectFrom('dag_runs')
            .selectAll()
            .where('dag_id', '=', runIdentity.dagId)
            .where('run_id', '=', runIdentity.runId)
            .executeTakeFirst();
          if (run === undefined) {
            throw new TaskInstancePatchConflictError();
          }
          const resetTerminalRun = run.state === 'success' || run.state === 'failed';
          const requeued = await transaction
            .updateTable('dag_runs')
            .set({
              queued_at: timestamp,
              deadline_planned: 0,
              ...(resetTerminalRun ? { state: 'queued', end_date: null } : {}),
            })
            .where('dag_id', '=', run.dag_id)
            .where('run_id', '=', run.run_id)
            .where('state', '=', run.state)
            .executeTakeFirst();
          if (requeued.numUpdatedRows === 0n) {
            throw new TaskInstancePatchConflictError();
          }
          if (resetTerminalRun) {
            await insertDagRunEvent(transaction, Object.freeze({
              type: 'dag_run_state',
              dagId: run.dag_id,
              runId: run.run_id,
              state: 'queued',
              timestamp: updatedAt,
            }));
          }
        }
        return Object.freeze({ state: 'updated', taskInstances: Object.freeze(updated) });
      });
    } catch (error) {
      if (error instanceof TaskInstancePatchConflictError) {
        return Object.freeze({ state: 'conflict', taskInstances: Object.freeze([]) });
      }
      throw error;
    }
  }

  async deleteTaskInstance(instance: TaskInstance): Promise<TaskInstanceDeleteResult> {
    validateNonEmptyString(instance.dagId, 'DAG identifier', 250);
    validateNonEmptyString(instance.runId, 'DAG run identifier', 250);
    validateNonEmptyString(instance.taskId, 'Task identifier', 250);
    if (!Number.isSafeInteger(instance.mapIndex) || instance.mapIndex < -1) {
      throw new RangeError('Task instance map index must be a safe integer greater than or equal to -1.');
    }
    if (!Number.isSafeInteger(instance.tryNumber) || instance.tryNumber < 0) {
      throw new RangeError('Task instance try number must be a non-negative safe integer.');
    }
    const storageTaskId = encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex);
    const expectedUpdatedAt = instance.updatedAt == null
      ? null
      : instance.updatedAt instanceof Date && !Number.isNaN(instance.updatedAt.getTime())
        ? instance.updatedAt.toISOString()
        : (() => { throw new TypeError('Task instance update time must be a valid Date.'); })();
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const existing = await transaction
        .selectFrom('task_instances').where('is_current', '=', 1)
        .select(['state', 'try_number', 'updated_at'])
        .where('dag_id', '=', instance.dagId)
        .where('run_id', '=', instance.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', instance.mapIndex)
        .executeTakeFirst();
      if (existing === undefined) {
        return 'not_found';
      }
      if (
        existing.state !== instance.state ||
        existing.try_number !== instance.tryNumber ||
        (expectedUpdatedAt !== null && existing.updated_at !== expectedUpdatedAt)
      ) {
        return 'conflict';
      }

      let deleteInstance = transaction
        .deleteFrom('task_instances').where('is_current', '=', 1)
        .where('dag_id', '=', instance.dagId)
        .where('run_id', '=', instance.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', instance.mapIndex)
        .where('state', '=', instance.state)
        .where('try_number', '=', instance.tryNumber);
      if (expectedUpdatedAt !== null) {
        deleteInstance = deleteInstance.where('updated_at', '=', expectedUpdatedAt);
      }
      const deleted = await deleteInstance.executeTakeFirst();
      if (deleted.numDeletedRows === 0n) {
        const current = await transaction
          .selectFrom('task_instances').where('is_current', '=', 1)
          .select('task_id')
          .where('dag_id', '=', instance.dagId)
          .where('run_id', '=', instance.runId)
          .where('task_id', '=', storageTaskId)
          .where('map_index', '=', instance.mapIndex)
          .executeTakeFirst();
        return current === undefined ? 'not_found' : 'conflict';
      }

      await transaction.deleteFrom('task_workloads')
        .where('dag_id', '=', instance.dagId)
        .where('run_id', '=', instance.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', instance.mapIndex)
        .execute();
      await transaction.deleteFrom('task_triggers')
        .where('dag_id', '=', instance.dagId)
        .where('run_id', '=', instance.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', instance.mapIndex)
        .execute();
      await transaction.deleteFrom('task_instance_attempts')
        .where('dag_id', '=', instance.dagId)
        .where('run_id', '=', instance.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', instance.mapIndex)
        .execute();
      await transaction.deleteFrom('task_instance_logs')
        .where('dag_id', '=', instance.dagId)
        .where('run_id', '=', instance.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', instance.mapIndex)
        .execute();
      await transaction.deleteFrom('task_instance_events')
        .where('dag_id', '=', instance.dagId)
        .where('run_id', '=', instance.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', instance.mapIndex)
        .execute();
      await transaction.deleteFrom('xcoms')
        .where('dag_id', '=', instance.dagId)
        .where('run_id', '=', instance.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', instance.mapIndex)
        .execute();
      await transaction.deleteFrom('task_state_store')
        .where('dag_id', '=', instance.dagId)
        .where('run_id', '=', instance.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', instance.mapIndex)
        .execute();
      return 'deleted';
    });
  }

  async saveXCom(record: XComRecord): Promise<void> {
    await this.saveXComs([record]);
  }

  async saveXComs(records: readonly XComRecord[], executionLease?: string): Promise<void> {
    if (records.length === 0) {
      return;
    }
    await this.initialize();
    const values = records.map((record) => {
      if (record.isDagResult !== undefined && typeof record.isDagResult !== 'boolean') {
        throw new TypeError('XCom DAG result metadata must be a boolean.');
      }
      return {
        dag_id: record.dagId,
        run_id: record.runId,
        task_id: encodeStoredTaskId(record.taskId, record.regionId, record.regionIndex),
        map_index: record.mapIndex,
        xcom_key: record.key,
        try_number: record.tryNumber,
        value_json: serializeJson(record.value, 'XCom value'),
        is_dag_result: record.isDagResult === true ? 1 : 0,
        created_at: record.createdAt.toISOString(),
      };
    });

    await this.db.transaction().execute(async (transaction) => {
      if (executionLease !== undefined) {
        const runs = new Set(records.map((record) => JSON.stringify([record.dagId, record.runId])));
        if (runs.size !== 1) throw new TypeError('A leased XCom write must belong to one DAG run.');
        await lockDagRunExecutionLease(transaction, records[0]!.dagId, records[0]!.runId, executionLease);
      }
      for (const value of values) {
        await transaction
          .insertInto('xcoms')
          .values(value)
          .onConflict((conflict) =>
            conflict
              .columns(['dag_id', 'run_id', 'task_id', 'map_index', 'xcom_key'])
              .doUpdateSet({
                try_number: value.try_number,
                value_json: value.value_json,
                is_dag_result: value.is_dag_result,
                created_at: value.created_at,
              }),
          )
          .execute();
      }
    });
  }

  async listXComRecords(dagId: string, runId: string): Promise<readonly XComRecord[]> {
    await this.initialize();
    const rows = await this.db
      .selectFrom('xcoms')
      .selectAll()
      .where(currentTaskRecordCondition('xcoms'))
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .orderBy('task_id')
      .orderBy('map_index')
      .orderBy('xcom_key')
      .execute();
    return Object.freeze(rows.map((row) => Object.freeze({
      dagId: row.dag_id,
      runId: row.run_id,
      ...decodeStoredTaskId(row.task_id),
      mapIndex: row.map_index,
      key: row.xcom_key,
      tryNumber: row.try_number,
      value: parseJson(row.value_json, 'XCom value'),
      isDagResult: row.is_dag_result === 1,
      createdAt: new Date(row.created_at),
    })));
  }

  async listTaskXComEntries(
    dagId: string,
    runId: string,
    taskId: string,
    options: XComEntryListOptions = {},
  ): Promise<MetadataPage<XComEntryRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    if (options.mapIndex !== undefined && (!Number.isSafeInteger(options.mapIndex) || options.mapIndex < -1)) {
      throw new RangeError('XCom map index must be a safe integer greater than or equal to -1.');
    }
    if (options.key !== undefined) {
      validateXComKey(options.key);
    }
    const keyPatterns = xcomPatternAlternatives(options.keyPattern, 'XCom key pattern');
    const keyPrefixPatterns = xcomPatternAlternatives(options.keyPrefixPattern, 'XCom key prefix pattern');
    await this.initialize();
    let countQuery = this.db
      .selectFrom('xcoms')
      .select((expression) => expression.fn.countAll().as('count'))
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, options.regionId, options.regionIndex));
    let entriesQuery = this.db
      .selectFrom('xcoms')
      .select(['dag_id', 'run_id', 'task_id', 'map_index', 'xcom_key', 'created_at'])
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, options.regionId, options.regionIndex));
    if (options.mapIndex !== undefined) {
      countQuery = countQuery.where('map_index', '=', options.mapIndex);
      entriesQuery = entriesQuery.where('map_index', '=', options.mapIndex);
    }
    if (options.key !== undefined) {
      countQuery = countQuery.where('xcom_key', '=', options.key);
      entriesQuery = entriesQuery.where('xcom_key', '=', options.key);
    }
    if (keyPatterns !== null) {
      const matches = keyPatterns.map((pattern) =>
        sql<boolean>`lower(${sql.ref('xcom_key')}) like lower(${`%${pattern}%`})`,
      );
      countQuery = countQuery.where((expression) => expression.or(matches));
      entriesQuery = entriesQuery.where((expression) => expression.or(matches));
    }
    if (keyPrefixPatterns !== null) {
      const matches = keyPrefixPatterns.map((pattern) => {
        const prefix = pattern.replace(/[^a-zA-Z0-9]+$/u, '');
        return sql<boolean>`substr(${sql.ref('xcom_key')}, 1, ${prefix.length}) = ${prefix}`;
      });
      countQuery = countQuery.where((expression) => expression.or(matches));
      entriesQuery = entriesQuery.where((expression) => expression.or(matches));
    }
    const count = await countQuery.executeTakeFirstOrThrow();
    const rows = await entriesQuery
      .orderBy('xcom_key')
      .orderBy('map_index')
      .limit(limit)
      .offset(offset)
      .execute();
    return metadataPage(rows.map((row) => Object.freeze({
      dagId: row.dag_id,
      runId: row.run_id,
      ...decodeStoredTaskId(row.task_id),
      mapIndex: row.map_index,
      key: row.xcom_key,
      createdAt: new Date(row.created_at),
    })), Number(count.count));
  }

  async createXComRecord(record: XComRecord): Promise<boolean> {
    validateNonEmptyString(record.dagId, 'DAG identifier', 250);
    validateNonEmptyString(record.runId, 'DAG run identifier', 250);
    validateNonEmptyString(record.taskId, 'Task identifier', 250);
    validateXComKey(record.key);
    if (!Number.isSafeInteger(record.mapIndex) || record.mapIndex < -1) {
      throw new RangeError('XCom map index must be a safe integer greater than or equal to -1.');
    }
    if (!Number.isSafeInteger(record.tryNumber) || record.tryNumber < 1) {
      throw new RangeError('XCom try number must be a positive safe integer.');
    }
    if (Number.isNaN(record.createdAt.getTime())) {
      throw new TypeError('XCom creation time must be a valid Date.');
    }
    if (record.isDagResult !== undefined && typeof record.isDagResult !== 'boolean') {
      throw new TypeError('XCom DAG result metadata must be a boolean.');
    }
    const valueJson = serializeJson(record.value, 'XCom value');
    await this.initialize();
    const result = await this.db
      .insertInto('xcoms')
      .values({
        dag_id: record.dagId,
        run_id: record.runId,
        task_id: encodeStoredTaskId(record.taskId, record.regionId, record.regionIndex),
        map_index: record.mapIndex,
        xcom_key: record.key,
        try_number: record.tryNumber,
        value_json: valueJson,
        is_dag_result: record.isDagResult === true ? 1 : 0,
        created_at: record.createdAt.toISOString(),
      })
      .onConflict((conflict) =>
        conflict.columns(['dag_id', 'run_id', 'task_id', 'map_index', 'xcom_key']).doNothing(),
      )
      .executeTakeFirst();
    return result.numInsertedOrUpdatedRows === 1n;
  }

  async updateXComValue(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    key: string,
    value: unknown,
    updatedAt = new Date(),
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<XComRecord | null> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    validateXComKey(key);
    if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
      throw new RangeError('XCom map index must be a safe integer greater than or equal to -1.');
    }
    if (Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('XCom update time must be a valid Date.');
    }
    const valueJson = serializeJson(value, 'XCom value');
    const storageTaskId = encodeStoredTaskId(taskId, regionId, regionIndex);
    await this.initialize();
    const result = await this.db
      .updateTable('xcoms')
      .set({ value_json: valueJson, created_at: updatedAt.toISOString() })
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', storageTaskId)
      .where('map_index', '=', mapIndex)
      .where('xcom_key', '=', key)
      .executeTakeFirst();
    if (result.numUpdatedRows === 0n) {
      return null;
    }
    return await this.getXComRecord(dagId, runId, taskId, key, mapIndex, regionId, regionIndex);
  }

  async getXComRecord(
    dagId: string,
    runId: string,
    taskId: string,
    key: string,
    mapIndex = -1,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<XComRecord | null> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    validateXComKey(key);
    if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
      throw new RangeError('XCom map index must be a safe integer greater than or equal to -1.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('xcoms')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .where('xcom_key', '=', key)
      .executeTakeFirst();
    if (row === undefined) {
      return null;
    }
    const identity = decodeStoredTaskId(row.task_id);
    return Object.freeze({
      dagId: row.dag_id,
      runId: row.run_id,
      ...identity,
      mapIndex: row.map_index,
      key: row.xcom_key,
      tryNumber: row.try_number,
      value: parseJson(row.value_json, 'XCom value'),
      isDagResult: row.is_dag_result === 1,
      createdAt: new Date(row.created_at),
    });
  }

  async deleteXComRecord(
    dagId: string,
    runId: string,
    taskId: string,
    key: string,
    mapIndex = -1,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<boolean> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    validateXComKey(key);
    if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
      throw new RangeError('XCom map index must be a safe integer greater than or equal to -1.');
    }
    await this.initialize();
    const result = await this.db
      .deleteFrom('xcoms')
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .where('xcom_key', '=', key)
      .executeTakeFirst();
    return result.numDeletedRows > 0n;
  }

  async clearTaskXCom(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    regionId: string | null = null,
    regionIndex: number | null = null,
    executionLease?: string,
  ): Promise<void> {
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, dagId, runId, executionLease);
      await transaction.deleteFrom('xcoms')
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
        .where('map_index', '=', mapIndex)
        .execute();
    });
  }

  async listTaskStateStoreEntries(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number | null,
    options: MetadataPageOptions = {},
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<MetadataPage<TaskStateStoreEntry>> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    if (mapIndex !== null && (!Number.isSafeInteger(mapIndex) || mapIndex < -1)) {
      throw new RangeError('Task state store map index must be a safe integer greater than or equal to -1.');
    }
    const { limit, offset } = normalizePageOptions(options);
    await this.initialize();
    const storageTaskId = encodeStoredTaskId(taskId, regionId, regionIndex);
    const now = new Date().toISOString();
    const baseQuery = this.db
      .selectFrom('task_state_store')
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', storageTaskId)
      .where((expression) => expression.or([
        expression('expires_at', 'is', null),
        expression('expires_at', '>', now),
      ]));
    const countQuery = mapIndex === null ? baseQuery : baseQuery.where('map_index', '=', mapIndex);
    const entriesQuery = mapIndex === null ? baseQuery : baseQuery.where('map_index', '=', mapIndex);
    const [count, rows] = await Promise.all([
      countQuery.select((expression) => expression.fn.countAll().as('count')).executeTakeFirstOrThrow(),
      entriesQuery
        .selectAll()
        .orderBy('map_index')
        .orderBy('key')
        .limit(limit)
        .offset(offset)
        .execute(),
    ]);
    return metadataPage(rows.map(mapTaskStateStoreEntry), Number(count.count));
  }

  async getTaskStateStoreEntry(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    key: string,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<TaskStateStoreEntry | null> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    validateTaskStateStoreKey(key);
    if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
      throw new RangeError('Task state store map index must be a safe integer greater than or equal to -1.');
    }
    await this.initialize();
    const now = new Date().toISOString();
    const row = await this.db
      .selectFrom('task_state_store')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .where('key', '=', key)
      .where((expression) => expression.or([
        expression('expires_at', 'is', null),
        expression('expires_at', '>', now),
      ]))
      .executeTakeFirst();
    return row === undefined ? null : mapTaskStateStoreEntry(row);
  }

  async hasTaskStateStoreEntry(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    key: string,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<boolean> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    validateTaskStateStoreKey(key);
    if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
      throw new RangeError('Task state store map index must be a safe integer greater than or equal to -1.');
    }
    await this.initialize();
    const now = new Date().toISOString();
    const row = await this.db
      .selectFrom('task_state_store')
      .select('key')
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .where('key', '=', key)
      .where((expression) => expression.or([
        expression('expires_at', 'is', null),
        expression('expires_at', '>', now),
      ]))
      .executeTakeFirst();
    return row !== undefined;
  }

  async setTaskStateStoreEntry(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    key: string,
    value: unknown,
    expiresAt: string | null | 'default' = 'default',
    updatedAt = new Date(),
    regionId: string | null = null,
    regionIndex: number | null = null,
    lease?: DagRunExecutionLeaseGuard,
  ): Promise<boolean> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    validateTaskStateStoreKey(key);
    if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
      throw new RangeError('Task state store map index must be a safe integer greater than or equal to -1.');
    }
    if (Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('Task state store update time must be a valid Date.');
    }
    const safeValue = cloneJsonValue(value, 'Task state store value');
    const valueJson = serializeJson(safeValue, 'Task state store value');
    const resolvedExpiresAt = resolveTaskStateStoreExpiry(expiresAt, updatedAt);
    const storageTaskId = encodeStoredTaskId(taskId, regionId, regionIndex);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (lease !== undefined) await lockDagRunExecutionLease(transaction, lease.dagId, lease.runId, lease.token);
      const instance = await transaction
        .selectFrom('task_instances').where('is_current', '=', 1)
        .select('task_id')
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', mapIndex)
        .executeTakeFirst();
      if (instance === undefined) {
        return false;
      }
      const updatedAtIso = updatedAt.toISOString();
      await transaction
        .insertInto('task_state_store')
        .values({
          dag_id: dagId,
          run_id: runId,
          task_id: storageTaskId,
          map_index: mapIndex,
          key,
          value_json: valueJson,
          updated_at: updatedAtIso,
          expires_at: resolvedExpiresAt?.toISOString() ?? null,
        })
        .onConflict((conflict) => conflict
          .columns(['dag_id', 'run_id', 'task_id', 'map_index', 'key'])
          .doUpdateSet({
            value_json: valueJson,
            updated_at: updatedAtIso,
            expires_at: resolvedExpiresAt?.toISOString() ?? null,
          }))
        .execute();
      return true;
    });
  }

  async updateTaskStateStoreEntry(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    key: string,
    value: unknown,
    updatedAt = new Date(),
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<boolean> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    validateTaskStateStoreKey(key);
    if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
      throw new RangeError('Task state store map index must be a safe integer greater than or equal to -1.');
    }
    if (Number.isNaN(updatedAt.getTime())) {
      throw new TypeError('Task state store update time must be a valid Date.');
    }
    const safeValue = cloneJsonValue(value, 'Task state store value');
    await this.initialize();
    const now = new Date().toISOString();
    const result = await this.db
      .updateTable('task_state_store')
      .set({
        value_json: serializeJson(safeValue, 'Task state store value'),
        updated_at: updatedAt.toISOString(),
      })
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .where('key', '=', key)
      .where((expression) => expression.or([
        expression('expires_at', 'is', null),
        expression('expires_at', '>', now),
      ]))
      .executeTakeFirst();
    return result.numUpdatedRows > 0n;
  }

  async deleteTaskStateStoreEntry(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    key: string,
    regionId: string | null = null,
    regionIndex: number | null = null,
    lease?: DagRunExecutionLeaseGuard,
  ): Promise<boolean> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    validateTaskStateStoreKey(key);
    if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
      throw new RangeError('Task state store map index must be a safe integer greater than or equal to -1.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (lease !== undefined) await lockDagRunExecutionLease(transaction, lease.dagId, lease.runId, lease.token);
      const result = await transaction
        .deleteFrom('task_state_store')
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
        .where('map_index', '=', mapIndex)
        .where('key', '=', key)
        .executeTakeFirst();
      return result.numDeletedRows > 0n;
    });
  }

  async clearTaskStateStore(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number | null,
    regionId: string | null = null,
    regionIndex: number | null = null,
    lease?: DagRunExecutionLeaseGuard,
  ): Promise<void> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    if (mapIndex !== null && (!Number.isSafeInteger(mapIndex) || mapIndex < -1)) {
      throw new RangeError('Task state store map index must be a safe integer greater than or equal to -1.');
    }
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      if (lease !== undefined) await lockDagRunExecutionLease(transaction, lease.dagId, lease.runId, lease.token);
      let query = transaction
        .deleteFrom('task_state_store')
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex));
      if (mapIndex !== null) {
        query = query.where('map_index', '=', mapIndex);
      }
      await query.execute();
    });
  }

  async listExpiredTaskStateStoreEntries(now = new Date()): Promise<readonly ExpiredTaskStateStoreEntry[]> {
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Task state store cleanup time must be a valid Date.');
    }
    await this.initialize();
    const rows = await this.db
      .selectFrom('task_state_store')
      .select(['dag_id', 'run_id', 'task_id', 'map_index', 'key'])
      .where('expires_at', '<=', now.toISOString())
      .orderBy('expires_at')
      .orderBy('dag_id')
      .orderBy('run_id')
      .orderBy('task_id')
      .orderBy('map_index')
      .orderBy('key')
      .execute();
    return Object.freeze(rows.map((row) => Object.freeze({
      dagId: row.dag_id,
      runId: row.run_id,
      ...decodeStoredTaskId(row.task_id),
      mapIndex: row.map_index,
      key: row.key,
    })));
  }

  async cleanupExpiredTaskStateStoreEntries(now = new Date()): Promise<number> {
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Task state store cleanup time must be a valid Date.');
    }
    const batchSize = resolveTaskStateStoreCleanupBatchSize();
    await this.initialize();
    const nowIso = now.toISOString();
    if (batchSize === 0) {
      const result = await this.db
        .deleteFrom('task_state_store')
        .where('expires_at', '<=', nowIso)
        .executeTakeFirst();
      return Number(result.numDeletedRows);
    }

    let deletedCount = 0;
    while (true) {
      const batch = await this.db.transaction().execute(async (transaction) => {
        const rows = await transaction
          .selectFrom('task_state_store')
          .select(['dag_id', 'run_id', 'task_id', 'map_index', 'key'])
          .where('expires_at', '<=', nowIso)
          .orderBy('expires_at')
          .limit(batchSize)
          .execute();
        let deletedInBatch = 0;
        for (const row of rows) {
          const result = await transaction
            .deleteFrom('task_state_store')
            .where('dag_id', '=', row.dag_id)
            .where('run_id', '=', row.run_id)
            .where('task_id', '=', row.task_id)
            .where('map_index', '=', row.map_index)
            .where('key', '=', row.key)
            .where('expires_at', '<=', nowIso)
            .executeTakeFirst();
          deletedInBatch += Number(result.numDeletedRows);
        }
        return { selectedCount: rows.length, deletedCount: deletedInBatch };
      });
      deletedCount += batch.deletedCount;
      if (batch.selectedCount < batchSize) {
        return deletedCount;
      }
    }
  }

  async checkHealth(): Promise<void> {
    await this.initialize();
    await sql.raw('select 1').execute(this.db);
  }

  async heartbeatComponent(input: ComponentHeartbeatInput): Promise<void> {
    if (typeof input.instanceId !== 'string' || input.instanceId.length === 0 || input.instanceId.length > 250) {
      throw new TypeError('Component heartbeat instance ID must contain 1 through 250 characters.');
    }
    if (!['scheduler', 'triggerer', 'dag_processor'].includes(input.component)) {
      throw new TypeError('Component heartbeat name is invalid.');
    }
    if (typeof input.hostname !== 'string' || input.hostname.length === 0 || input.hostname.length > 250) {
      throw new TypeError('Component heartbeat hostname must contain 1 through 250 characters.');
    }
    const heartbeatAt = input.heartbeatAt ?? new Date();
    if (!(heartbeatAt instanceof Date) || Number.isNaN(heartbeatAt.getTime())) {
      throw new TypeError('Component heartbeat time must be a valid Date.');
    }
    await this.initialize();
    const timestamp = heartbeatAt.toISOString();
    await this.db
      .insertInto('component_heartbeats')
      .values({
        instance_id: input.instanceId,
        component: input.component,
        hostname: input.hostname,
        started_at: timestamp,
        heartbeat_at: timestamp,
        stopped_at: null,
      })
      .onConflict((conflict) => conflict.column('instance_id').doUpdateSet({
        component: input.component,
        hostname: input.hostname,
        heartbeat_at: timestamp,
        stopped_at: null,
      }))
      .execute();
  }

  async stopComponentHeartbeat(instanceId: string, stoppedAt = new Date()): Promise<void> {
    if (typeof instanceId !== 'string' || instanceId.length === 0 || instanceId.length > 250) {
      throw new TypeError('Component heartbeat instance ID must contain 1 through 250 characters.');
    }
    if (!(stoppedAt instanceof Date) || Number.isNaN(stoppedAt.getTime())) {
      throw new TypeError('Component stop time must be a valid Date.');
    }
    await this.initialize();
    await this.db
      .updateTable('component_heartbeats')
      .set({ stopped_at: stoppedAt.toISOString() })
      .where('instance_id', '=', instanceId)
      .execute();
  }

  async listComponentHeartbeats(
    component: AirflowComponentName,
  ): Promise<readonly ComponentHeartbeatRecord[]> {
    if (!['scheduler', 'triggerer', 'dag_processor'].includes(component)) {
      throw new TypeError('Component heartbeat name is invalid.');
    }
    await this.initialize();
    const rows = await this.db
      .selectFrom('component_heartbeats')
      .selectAll()
      .where('component', '=', component)
      .where('stopped_at', 'is', null)
      .orderBy('heartbeat_at', 'desc')
      .orderBy('instance_id')
      .execute();
    return Object.freeze(rows.map((row) => Object.freeze({
      instanceId: row.instance_id,
      component: row.component,
      hostname: row.hostname,
      startedAt: new Date(row.started_at),
      heartbeatAt: new Date(row.heartbeat_at),
    })));
  }

  async listComponentJobs(): Promise<readonly ComponentJobRecord[]> {
    await this.initialize();
    const rows = await this.db.selectFrom('component_heartbeats').selectAll()
      .orderBy('started_at', 'desc').orderBy('instance_id').execute();
    return Object.freeze(rows.map((row) => Object.freeze({
      instanceId: row.instance_id,
      component: row.component,
      hostname: row.hostname,
      startedAt: new Date(row.started_at),
      heartbeatAt: new Date(row.heartbeat_at),
      stoppedAt: row.stopped_at === null ? null : new Date(row.stopped_at),
    })));
  }

  async listDagTags(options: DagTagListOptions = {}): Promise<MetadataPage<string>> {
    const { limit, offset } = normalizePageOptions(options);
    validateOptionalTagPattern(options.tagNamePattern, 'tagNamePattern');
    validateOptionalTagPattern(options.tagNamePrefixPattern, 'tagNamePrefixPattern');
    if (options.descending !== undefined && typeof options.descending !== 'boolean') {
      throw new TypeError('Tag sort direction must be a boolean.');
    }
    await this.initialize();
    let query = this.db.selectFrom('dags').select('tags_json');
    if (options.visibleTeams !== undefined) {
      query = query.where(dagTeamVisibilityCondition('dags.dag_id', options.visibleTeams, this.databaseDialect === 'sqlite'));
    }
    const rows = await query.execute();
    const tags = new Set<string>();
    for (const row of rows) {
      for (const tag of parseJson<readonly string[]>(row.tags_json, 'DAG tags')) {
        tags.add(tag);
      }
    }
    const matchingTags = [...tags]
      .filter((tag) =>
        matchesTagPattern(tag, options.tagNamePattern, false) &&
        matchesTagPattern(tag, options.tagNamePrefixPattern, true),
      )
      .sort((left, right) => left < right ? -1 : left > right ? 1 : 0);
    if (options.descending) {
      matchingTags.reverse();
    }
    return metadataPage(matchingTags.slice(offset, offset + limit), matchingTags.length);
  }

  async listDagRunStats(dagIds?: readonly string[], visibleTeams?: readonly string[]): Promise<readonly DagStatsRecord[]> {
    if (dagIds !== undefined) {
      if (!Array.isArray(dagIds)) {
        throw new TypeError('DAG IDs must be an array.');
      }
      for (const dagId of dagIds) {
        if (typeof dagId !== 'string' || dagId.length === 0 || dagId.length > 250) {
          throw new TypeError('DAG IDs must contain 1 through 250 characters.');
        }
      }
      if (dagIds.length === 0) {
        return Object.freeze([]);
      }
    }
    await this.initialize();
    const uniqueDagIds = dagIds === undefined ? undefined : [...new Set(dagIds)];
    const baseQuery = this.db
      .selectFrom('dags')
      .leftJoin('dag_runs', 'dags.dag_id', 'dag_runs.dag_id')
      .select([
        'dags.dag_id as dag_id',
        'dag_runs.state as state',
        (expression) => expression.fn.count('dag_runs.run_id').as('count'),
      ])
      .groupBy(['dags.dag_id', 'dag_runs.state'])
      .orderBy('dags.dag_id')
      .orderBy('dag_runs.state');
    const visibleQuery = visibleTeams === undefined ? baseQuery
      : baseQuery.where(dagTeamVisibilityCondition('dags.dag_id', visibleTeams, this.databaseDialect === 'sqlite'));
    const rows = await (uniqueDagIds === undefined
      ? visibleQuery
      : visibleQuery.where('dags.dag_id', 'in', uniqueDagIds)
    ).execute();
    const byDagId = new Map<string, DagRunStateCount[]>();
    for (const row of rows) {
      let states = byDagId.get(row.dag_id);
      if (states === undefined) {
        states = [];
        byDagId.set(row.dag_id, states);
      }
      if (row.state !== null) {
        states.push(Object.freeze({ state: row.state, count: Number(row.count) }));
      }
    }
    return Object.freeze([...byDagId].map(([dagId, states]) => Object.freeze({
      dagId,
      states: Object.freeze(states),
    })));
  }

  async listDagDefinitions(
    options: DagDefinitionListOptions = {},
    favoriteUserId?: string,
  ): Promise<MetadataPage<DagDefinitionRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    if (options.isFavorite === true && favoriteUserId === undefined) {
      return metadataPage<DagDefinitionRecord>([], 0);
    }
    const patternOptions = [
      ['dagIdPattern', options.dagIdPattern],
      ['dagIdPrefixPattern', options.dagIdPrefixPattern],
      ['dagDisplayNamePattern', options.dagDisplayNamePattern],
      ['dagDisplayNamePrefixPattern', options.dagDisplayNamePrefixPattern],
    ] as const;
    for (const [name, pattern] of patternOptions) {
      validateOptionalTagPattern(pattern, name);
    }
    const tags = [...new Set(options.tags ?? [])];
    const owners = [...new Set(options.owners ?? [])];
    if (tags.some((tag) => typeof tag !== 'string') || owners.some((owner) => typeof owner !== 'string')) {
      throw new TypeError('DAG tags and owners must contain strings.');
    }
    if (options.tagsMatchMode !== undefined && options.tagsMatchMode !== 'any' && options.tagsMatchMode !== 'all') {
      throw new TypeError('DAG tags_match_mode must be any or all.');
    }
    for (const [name, value] of [
      ['isScheduled', options.isScheduled],
      ['excludeStale', options.excludeStale],
      ['paused', options.paused],
      ['hasImportErrors', options.hasImportErrors],
      ['hasAssetSchedule', options.hasAssetSchedule],
    ] as const) {
      if (value !== undefined && typeof value !== 'boolean') {
        throw new TypeError(`DAG list ${name} filter must be a boolean.`);
      }
    }
    if (options.schedulingState !== undefined && !['active', 'draining', 'paused'].includes(options.schedulingState)) {
      throw new TypeError('DAG scheduling state must be active, draining, or paused.');
    }
    const states = options.dagRunStates ?? [];
    const validStates = new Set<DagRunState>(['queued', 'running', 'success', 'failed']);
    if (states.some((state) => state !== null && !validStates.has(state))) {
      throw new TypeError('DAG run state filter contains an unsupported state.');
    }
    if (options.lastDagRunState !== undefined && !validStates.has(options.lastDagRunState)) {
      throw new TypeError('Last DAG run state filter contains an unsupported state.');
    }
    const dateBounds = {
      start: {
        gte: options.dagRunStartDateGte,
        gt: options.dagRunStartDateGt,
        lte: options.dagRunStartDateLte,
        lt: options.dagRunStartDateLt,
      },
      end: {
        gte: options.dagRunEndDateGte,
        gt: options.dagRunEndDateGt,
        lte: options.dagRunEndDateLte,
        lt: options.dagRunEndDateLt,
      },
    };
    for (const [name, value] of [
      ['dagRunStartDateGte', dateBounds.start.gte],
      ['dagRunStartDateGt', dateBounds.start.gt],
      ['dagRunStartDateLte', dateBounds.start.lte],
      ['dagRunStartDateLt', dateBounds.start.lt],
      ['dagRunEndDateGte', dateBounds.end.gte],
      ['dagRunEndDateGt', dateBounds.end.gt],
      ['dagRunEndDateLte', dateBounds.end.lte],
      ['dagRunEndDateLt', dateBounds.end.lt],
    ] as const) {
      if (value !== undefined && (!(value instanceof Date) || Number.isNaN(value.getTime()))) {
        throw new TypeError(`DAG list ${name} filter must be a valid date.`);
      }
    }
    const orderBy = options.orderBy ?? ['dag_id'];
    const allowedOrderFields = new Set([
      'dag_id', 'dag_display_name', 'next_dagrun', 'last_run_state', 'last_run_start_date',
    ]);
    if (!Array.isArray(orderBy) || orderBy.length === 0 || orderBy.some((field) =>
      typeof field !== 'string' || !allowedOrderFields.has(field.replace(/^-/, '')))) {
      throw new TypeError('DAG sort fields are not supported.');
    }
    const timetableTypes = options.timetableTypes ?? [];
    if (timetableTypes.some((type) => typeof type !== 'string')) {
      throw new TypeError('DAG timetable types must contain strings.');
    }
    await this.initialize();
    if (options.isFavorite !== undefined && favoriteUserId !== undefined) {
      validateNonEmptyString(favoriteUserId, 'DAG favorite user ID', 250);
    }
    let dagQuery = this.db
        .selectFrom('dags')
        .select([
          'definition_json', 'updated_at', 'source_root', 'source_file', 'is_stale', 'bundle_name',
          'bundle_version', 'version_number', 'is_paused', 'is_draining', 'next_run_info_json',
        ])
        .select(dagTeamNameSelection)
        .orderBy('dag_id');
    if (options.visibleTeams !== undefined) {
      dagQuery = dagQuery.where(dagTeamVisibilityCondition('dags.dag_id', options.visibleTeams, this.databaseDialect === 'sqlite'));
    }
    const [rows, favoriteRows] = await Promise.all([
      dagQuery.execute(),
      options.isFavorite === undefined || favoriteUserId === undefined
        ? Promise.resolve([])
        : this.db
          .selectFrom('dag_favorites')
          .select('dag_id')
          .where('user_id', '=', favoriteUserId)
          .execute(),
    ]);
    const records = rows.map((row) => mapDagDefinitionRecord(row));
    const bundleNames = [...new Set(records.flatMap((record) => record.bundleName === null ? [] : [record.bundleName]))];
    const importErrorFiles = bundleNames.length === 0
      ? []
      : await this.db
          .selectFrom('dag_import_errors as error')
          .innerJoin('dag_bundles as bundle', (join) => join
            .onRef('error.bundle_name', '=', 'bundle.name')
            .onRef('error.bundle_version', '=', 'bundle.version'))
          .select(['error.bundle_name', 'error.relative_fileloc'])
          .where('error.bundle_name', 'in', bundleNames)
          .execute();
    const importErrorSources = new Set(importErrorFiles.map((error) =>
      dagImportErrorSourceKey(error.bundle_name, error.relative_fileloc),
    ));
    const recordsWithImportErrors = records.map((record) => Object.freeze({
      ...record,
      hasImportErrors: record.bundleName !== null && record.relativeFileloc !== null &&
        importErrorSources.has(dagImportErrorSourceKey(record.bundleName, record.relativeFileloc)),
    }));
    const favoriteDagIds = new Set(favoriteRows.map((row) => row.dag_id));
    const needsLatestRuns = options.lastDagRunState !== undefined || states.length > 0 ||
      Object.values(dateBounds.start).some((value) => value !== undefined) ||
      Object.values(dateBounds.end).some((value) => value !== undefined) ||
      orderBy.some((field) => field.replace(/^-/, '') === 'last_run_state' ||
        field.replace(/^-/, '') === 'last_run_start_date');
    const latestRunsByDagId = new Map<string, {
      readonly state: DagRunState;
      readonly startDate: string | null;
      readonly endDate: string | null;
    }>();
    if (needsLatestRuns) {
      const latestRunIds = await this.db
        .selectFrom('dag_runs')
        .select('dag_id')
        .select((expression) => expression.fn.max('id').as('latest_run_id'))
        .groupBy('dag_id')
        .execute();
      const latestRunRows = latestRunIds.length === 0
        ? []
        : await this.db
          .selectFrom('dag_runs')
          .select(['dag_id', 'state', 'start_date', 'end_date'])
          .where('id', 'in', latestRunIds.map((row) => Number(row.latest_run_id)))
          .execute();
      for (const row of latestRunRows) {
        latestRunsByDagId.set(row.dag_id, {
          state: row.state,
          startDate: row.state === 'queued' ? null : row.start_date,
          endDate: row.end_date,
        });
      }
    }
    const hasDateRangeFilter = Object.values(dateBounds.start).some((value) => value !== undefined) ||
      Object.values(dateBounds.end).some((value) => value !== undefined);
    const matchingRecords = recordsWithImportErrors
      .map((record) => ({ record, latestRun: latestRunsByDagId.get(record.definition.dagId) ?? null }))
      .filter(({ record, latestRun }) => {
        const definition = record.definition;
        if (options.isFavorite !== undefined && favoriteUserId !== undefined &&
          favoriteDagIds.has(definition.dagId) !== options.isFavorite) {
          return false;
        }
        if (options.excludeStale === true && record.isStale) {
          return false;
        }
        if (options.paused !== undefined && (record.schedulingState === 'paused') !== options.paused) {
          return false;
        }
        if (options.schedulingState !== undefined && record.schedulingState !== options.schedulingState) return false;
        if (options.hasImportErrors !== undefined && record.hasImportErrors !== options.hasImportErrors) {
          return false;
        }
        if (options.bundleName != null && record.bundleName !== options.bundleName) {
          return false;
        }
        if (options.bundleVersion != null && record.bundleVersion !== options.bundleVersion) {
          return false;
        }
        if (!matchesTagPattern(definition.dagId, options.dagIdPattern, false) ||
            !matchesTagPattern(definition.dagId, options.dagIdPrefixPattern, true) ||
            !matchesTagPattern(definition.dagDisplayName ?? definition.dagId, options.dagDisplayNamePattern, false) ||
            !matchesTagPattern(
              definition.dagDisplayName ?? definition.dagId,
              options.dagDisplayNamePrefixPattern,
              true,
            )) {
          return false;
        }
        if (tags.length > 0) {
          const dagTags = new Set(definition.tags ?? []);
          const hasMatchingTags = options.tagsMatchMode === 'all'
            ? tags.every((tag) => dagTags.has(tag))
            : tags.some((tag) => dagTags.has(tag));
          if (!hasMatchingTags) {
            return false;
          }
        }
        if (!matchesDagOwners(definition.owners, owners)) {
          return false;
        }
        const timetableType = dagDefinitionTimetableType(definition);
        if (options.isScheduled !== undefined &&
            (!['NullTimetable', 'PartitionedAtRuntime'].includes(timetableType)) !== options.isScheduled) {
          return false;
        }
        if (timetableTypes.length > 0 && !timetableTypes.includes(timetableType)) {
          return false;
        }
        if (options.hasAssetSchedule !== undefined &&
            (definition.assetScheduleDefinition != null) !== options.hasAssetSchedule) {
          return false;
        }
        if (options.assetDependency != null && !dagHasAssetDependency(definition, options.assetDependency)) {
          return false;
        }
        if (options.lastDagRunState !== undefined && latestRun?.state !== options.lastDagRunState) {
          return false;
        }
        if (states.length > 0 && !states.includes(latestRun?.state ?? null)) {
          return false;
        }
        if (hasDateRangeFilter && latestRun === null) {
          return false;
        }
        if (!matchesDagRunDateBounds(latestRun?.startDate ?? null, dateBounds.start) ||
            !matchesDagRunDateBounds(latestRun?.endDate ?? null, dateBounds.end)) {
          return false;
        }
        return true;
      });
    matchingRecords.sort((left, right) => {
      const compared = compareOrderedValues(left, right, orderBy, {
        dag_id: (item) => item.record.definition.dagId,
        dag_display_name: (item) => item.record.definition.dagDisplayName ?? item.record.definition.dagId,
        next_dagrun: (item) => item.record.nextRunInfo?.logicalDate?.getTime() ?? null,
        last_run_state: (item) => item.latestRun?.state ?? null,
        last_run_start_date: (item) => item.latestRun?.startDate == null
          ? null
          : Date.parse(item.latestRun.startDate),
      });
      return compared || left.record.definition.dagId.localeCompare(right.record.definition.dagId);
    });
    return metadataPage(
      matchingRecords.slice(offset, offset + limit).map(({ record }) => record),
      matchingRecords.length,
    );
  }

  async isDagFavorite(userId: string, dagId: string): Promise<boolean> {
    validateNonEmptyString(userId, 'DAG favorite user ID', 250);
    validateNonEmptyString(dagId, 'DAG ID', 250);
    await this.initialize();
    return await this.db
      .selectFrom('dag_favorites')
      .select('dag_id')
      .where('user_id', '=', userId)
      .where('dag_id', '=', dagId)
      .executeTakeFirst() !== undefined;
  }

  async appendEventLog(input: EventLogInput): Promise<EventLogRecord> {
    validateEventLogInput(input);
    await this.initialize();
    const row = await this.db
      .insertInto('event_logs')
      .values(toEventLogRow(input))
      .returningAll()
      .executeTakeFirstOrThrow();
    return mapEventLogRecord(row);
  }

  async getEventLog(eventLogId: number): Promise<EventLogRecord | null> {
    if (!Number.isSafeInteger(eventLogId) || eventLogId < 1) {
      throw new RangeError('Event log ID must be a positive safe integer.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('event_logs')
      .selectAll()
      .where('event_log_id', '=', eventLogId)
      .executeTakeFirst();
    return row === undefined ? null : mapEventLogRecord(row);
  }

  async getTaskInstanceEventId(input: {
    readonly dagId: string;
    readonly runId: string;
    readonly taskId: string;
    readonly mapIndex: number;
    readonly regionId?: string | null;
    readonly regionIndex?: number | null;
  }): Promise<string | null> {
    await this.initialize();
    const row = await this.db
      .selectFrom('task_instances').where('is_current', '=', 1)
      .select(['task_id', 'try_number'])
      .where('dag_id', '=', input.dagId)
      .where('run_id', '=', input.runId)
      .where('task_id', '=', encodeStoredTaskId(input.taskId, input.regionId, input.regionIndex))
      .where('map_index', '=', input.mapIndex)
      .executeTakeFirst();
    if (row === undefined) {
      return null;
    }
    const identity = decodeStoredTaskId(row.task_id);
    return createTaskInstanceId({
      dagId: input.dagId,
      runId: input.runId,
      taskId: identity.taskId,
      mapIndex: input.mapIndex,
      tryNumber: row.try_number,
      regionId: identity.regionId,
      regionIndex: identity.regionIndex,
    });
  }

  async listEventLogs(options: EventLogListOptions = {}): Promise<EventLogListPage> {
    const { limit, offset } = normalizePageOptions(options);
    validateEventLogListOptions(options);
    await this.initialize();
    const cursorMode = options.cursor !== undefined;
    if (cursorMode && limit === 0) {
      throw new RangeError('limit must be at least 1 for cursor pagination.');
    }
    const sortFields = resolveEventLogSortFields(options.orderBy);
    if (cursorMode && sortFields.some((field) => field.column === 'extra')) {
      throw new RangeError('Sorting by `extra` is not supported with cursor pagination.');
    }
    const decodedCursor = cursorMode ? decodeEventLogCursor(options.cursor!, sortFields) : null;
    const legacyOffset = decodedCursor?.kind === 'offset' ? decodedCursor.offset : null;
    const isBackward = decodedCursor?.kind === 'keyset' && decodedCursor.backward;

    const applyFilters = (source: any): any => {
      let query = source;
      for (const [column, value] of [
        ['dag_id', options.dagId],
        ['task_id', options.taskId],
        ['task_instance_id', options.taskInstanceId],
        ['run_id', options.runId],
        ['owner', options.owner],
        ['event', options.event],
        ['region_id', options.regionId],
      ] as const) {
        if (value !== undefined) {
          query = value === null
            ? query.where(column, 'is', null)
            : query.where(column, '=', value);
        }
      }
      for (const [column, value] of [
        ['map_index', options.mapIndex],
        ['try_number', options.tryNumber],
        ['region_index', options.regionIndex],
      ] as const) {
        if (value !== undefined) {
          query = value === null
            ? query.where(column, 'is', null)
            : query.where(column, '=', value);
        }
      }
      if (options.includedEvents !== undefined && options.includedEvents.length > 0) {
        query = query.where('event', 'in', [...options.includedEvents]);
      }
      if (options.excludedEvents !== undefined && options.excludedEvents.length > 0) {
        query = query.where('event', 'not in', [...options.excludedEvents]);
      }
      if (options.teams !== undefined && options.teams.length > 0) {
        query = query.where('team_name', 'in', [...options.teams]);
      }
      if (options.before !== undefined) {
        query = query.where('dttm', '<', options.before.toISOString());
      }
      if (options.after !== undefined) {
        query = query.where('dttm', '>', options.after.toISOString());
      }
      for (const [column, pattern, prefix] of [
        ['dag_id', options.dagIdPattern, false],
        ['task_id', options.taskIdPattern, false],
        ['run_id', options.runIdPattern, false],
        ['owner', options.ownerPattern, false],
        ['owner_display_name', options.ownerDisplayNamePattern, false],
        ['event', options.eventPattern, false],
        ['dag_id', options.dagIdPrefixPattern, true],
        ['task_id', options.taskIdPrefixPattern, true],
        ['run_id', options.runIdPrefixPattern, true],
        ['owner', options.ownerPrefixPattern, true],
        ['owner_display_name', options.ownerDisplayNamePrefixPattern, true],
        ['event', options.eventPrefixPattern, true],
      ] as const) {
        if (pattern !== undefined) {
          query = addEventLogPatternFilter(query, column, pattern, prefix);
        }
      }
      return query;
    };

    const totalEntries = options.boundedTotalEntries === true
      ? (await applyFilters(this.db.selectFrom('event_logs').select('event_log_id'))
          .limit(50_000)
          .execute()).length
      : Number((await applyFilters(this.db
          .selectFrom('event_logs')
          .select((expression) => expression.fn.countAll().as('count')))
          .executeTakeFirstOrThrow()).count);
    let rowsQuery: any = applyFilters(this.db.selectFrom('event_logs').selectAll());
    for (const field of sortFields) {
      rowsQuery = rowsQuery.orderBy(field.column, field.descending ? 'desc' : 'asc');
    }
    if (decodedCursor?.kind === 'keyset' && decodedCursor.values !== null) {
      rowsQuery = rowsQuery.where(eventLogCursorPredicate(
        sortFields,
        decodedCursor.values,
        isBackward,
        !(this.db.getExecutor().adapter instanceof SqliteAdapter),
      ));
    }
    if (isBackward) {
      rowsQuery = rowsQuery.clearOrderBy();
      for (const field of sortFields) {
        rowsQuery = rowsQuery.orderBy(field.column, field.descending ? 'asc' : 'desc');
      }
    }
    const fetchLimit = cursorMode ? limit + 1 : limit;
    if (!cursorMode) {
      rowsQuery = rowsQuery.offset(offset);
    } else if (legacyOffset !== null) {
      rowsQuery = rowsQuery.offset(legacyOffset);
    }
    const fetchedRows = await rowsQuery.limit(fetchLimit).execute();
    const hasMore = fetchedRows.length > limit;
    const pageRows = fetchedRows.slice(0, limit);
    if (isBackward) {
      pageRows.reverse();
    }
    const items = pageRows.map(mapEventLogRecord);
    const hasPreviousPage = isBackward
      ? hasMore
      : legacyOffset !== null
        ? legacyOffset > 0
        : cursorMode && options.cursor !== '';
    const hasNextPage = isBackward ? cursorMode : hasMore;
    return Object.freeze({
      items: Object.freeze(items),
      totalEntries,
      totalEntriesLimit: options.boundedTotalEntries === true ? 50_000 : null,
      nextCursor: hasNextPage && items.length > 0
        ? encodeEventLogCursor(items.at(-1)!, sortFields)
        : null,
      previousCursor: hasPreviousPage && items.length > 0
        ? `~${encodeEventLogCursor(items[0]!, sortFields)}`
        : null,
    });
  }

  async addDagFavorite(userId: string, dagId: string): Promise<boolean> {
    validateNonEmptyString(userId, 'DAG favorite user ID', 250);
    validateNonEmptyString(dagId, 'DAG ID', 250);
    await this.initialize();
    const inserted = await this.db
      .insertInto('dag_favorites')
      .values({ user_id: userId, dag_id: dagId })
      .onConflict((conflict) => conflict.columns(['user_id', 'dag_id']).doNothing())
      .returning('dag_id')
      .execute();
    return inserted.length > 0;
  }

  async removeDagFavorite(userId: string, dagId: string): Promise<boolean> {
    validateNonEmptyString(userId, 'DAG favorite user ID', 250);
    validateNonEmptyString(dagId, 'DAG ID', 250);
    await this.initialize();
    const deleted = await this.db
      .deleteFrom('dag_favorites')
      .where('user_id', '=', userId)
      .where('dag_id', '=', dagId)
      .returning('dag_id')
      .execute();
    return deleted.length > 0;
  }

  async getDagDefinitionRecord(dagId: string): Promise<DagDefinitionRecord | null> {
    await this.initialize();
    const row = await this.db
      .selectFrom('dags')
      .select([
        'definition_json', 'updated_at', 'source_root', 'source_file', 'is_stale', 'bundle_name',
        'bundle_version', 'version_number', 'is_paused', 'is_draining', 'next_run_info_json',
      ])
      .select(dagTeamNameSelection)
      .where('dag_id', '=', dagId)
      .executeTakeFirst();
    if (row === undefined) {
      return null;
    }
    const record = mapDagDefinitionRecord(row);
    if (record.bundleName === null || record.bundleVersion === null || record.relativeFileloc === null) {
      return record;
    }
    const importError = await this.db
      .selectFrom('dag_import_errors as error')
      .innerJoin('dag_bundles as bundle', (join) => join
        .onRef('error.bundle_name', '=', 'bundle.name')
        .onRef('error.bundle_version', '=', 'bundle.version'))
      .select('error.id')
      .where('error.bundle_name', '=', record.bundleName)
      .where('error.relative_fileloc', '=', record.relativeFileloc)
      .executeTakeFirst();
    return mapDagDefinitionRecord(row, importError !== undefined);
  }

  async getDagDefinitionRecordsByIds(dagIds: readonly string[]): Promise<ReadonlyMap<string, DagDefinitionRecord>> {
    const ids = [...new Set(dagIds)];
    const records = new Map<string, DagDefinitionRecord>();
    await this.initialize();
    for (let offset = 0; offset < ids.length; offset += 200) {
      const rows = await this.db.selectFrom('dags').select([
        'dag_id', 'definition_json', 'updated_at', 'source_root', 'source_file', 'is_stale', 'bundle_name',
        'bundle_version', 'version_number', 'is_paused', 'is_draining', 'next_run_info_json',
      ]).select(dagTeamNameSelection).where('dag_id', 'in', ids.slice(offset, offset + 200)).execute();
      const mapped = rows.map((row) => [row.dag_id, mapDagDefinitionRecord(row)] as const);
      const bundles = [...new Set(mapped.flatMap(([, record]) => record.bundleName === null ? [] : [record.bundleName]))];
      const errors = bundles.length === 0 ? [] : await this.db
        .selectFrom('dag_import_errors as error')
        .innerJoin('dag_bundles as bundle', (join) => join
          .onRef('error.bundle_name', '=', 'bundle.name')
          .onRef('error.bundle_version', '=', 'bundle.version'))
        .select(['error.bundle_name', 'error.relative_fileloc'])
        .where('error.bundle_name', 'in', bundles).execute();
      const errorSources = new Set(errors.map((error) => dagImportErrorSourceKey(error.bundle_name, error.relative_fileloc)));
      for (const [id, record] of mapped) {
        const hasImportErrors = record.bundleName !== null && record.relativeFileloc !== null &&
          errorSources.has(dagImportErrorSourceKey(record.bundleName, record.relativeFileloc));
        records.set(id, Object.freeze({ ...record, hasImportErrors }));
      }
    }
    return records;
  }

  async getDagDisplayNames(dagIds: readonly string[]): Promise<ReadonlyMap<string, string>> {
    if (!Array.isArray(dagIds)) {
      throw new TypeError('DAG IDs must be an array.');
    }
    const uniqueDagIds = [...new Set(dagIds)];
    for (const dagId of uniqueDagIds) {
      validateNonEmptyString(dagId, 'DAG ID', 250);
    }
    if (uniqueDagIds.length === 0) {
      return new Map();
    }
    await this.initialize();
    const names = new Map<string, string>();
    for (let offset = 0; offset < uniqueDagIds.length; offset += 200) {
      const rows = await this.db.selectFrom('dags').select(['dag_id', 'definition_json'])
        .where('dag_id', 'in', uniqueDagIds.slice(offset, offset + 200)).execute();
      for (const row of rows) {
        const definition = parseJson<Partial<DAGDefinition>>(row.definition_json, 'DAG definition');
        names.set(row.dag_id, definition.dagDisplayName ?? row.dag_id);
      }
    }
    return names;
  }

  async getDagRunDisplayMetadata(
    dagIds: readonly string[],
  ): Promise<ReadonlyMap<string, { readonly dagDisplayName: string; readonly teamName: string | null }>> {
    const ids = [...new Set(dagIds)];
    const metadata = new Map<string, { readonly dagDisplayName: string; readonly teamName: string | null }>();
    await this.initialize();
    for (let offset = 0; offset < ids.length; offset += 200) {
      const rows = await this.db.selectFrom('dags').select(['dag_id', 'definition_json'])
        .select(dagTeamNameSelection)
        .where('dag_id', 'in', ids.slice(offset, offset + 200)).execute();
      for (const row of rows) {
        const definition = parseJson<Partial<DAGDefinition>>(row.definition_json, 'DAG definition');
        metadata.set(row.dag_id, {
          dagDisplayName: definition.dagDisplayName ?? row.dag_id,
          teamName: row.team_name ?? (getAirflowConfigBoolean('core', 'multi_team') === true ? null : definition.teamName ?? null),
        });
      }
    }
    return metadata;
  }

  async deleteDagDefinition(dagId: string): Promise<DeleteDagDefinitionResult> {
    validateNonEmptyString(dagId, 'DAG ID', 250);
    await this.initialize();
    const result = await this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForScheduling(transaction, dagId))) return 'not_found';
      const dag = await transaction
        .selectFrom('dags')
        .select(['dag_id', 'source_root', 'source_file', 'bundle_name'])
        .where('dag_id', '=', dagId)
        .executeTakeFirst();
      if (dag === undefined) {
        return 'not_found';
      }
      const runningTaskInstance = await transaction
        .selectFrom('task_instances').where('is_current', '=', 1)
        .select('dag_id')
        .where('dag_id', '=', dagId)
        .where('state', '=', 'running')
        .limit(1)
        .executeTakeFirst();
      if (runningTaskInstance !== undefined) {
        return 'conflict';
      }

      await transaction
        .deleteFrom('task_workloads')
        .where('dag_id', '=', dagId)
        .execute();
      const relativeFileloc = dag.source_root === null || dag.source_file === null
        ? null
        : relativeDagFileloc({ root: dag.source_root, file: dag.source_file });
      if (dag.bundle_name !== null && relativeFileloc !== null) {
        await transaction
          .deleteFrom('dag_import_errors')
          .where('bundle_name', '=', dag.bundle_name)
          .where('relative_fileloc', '=', relativeFileloc)
          .execute();
      }
      await transaction
        .deleteFrom('dags')
        .where('dag_id', '=', dagId)
        .execute();
      return 'deleted';
    });
    if (result === 'deleted') {
      await this.#refreshDagDefinitionWarnings();
    }
    return result;
  }

  async setDagSchedulingState(dagId: string, schedulingState: DagSchedulingState): Promise<boolean> {
    const result = await this.setDagSchedulingStates([{ dagId, schedulingState }], 'fail');
    return result.updatedDagIds.includes(dagId);
  }

  async setDagSchedulingStates(
    updates: readonly { readonly dagId: string; readonly schedulingState: DagSchedulingState }[],
    actionOnNonExistence: 'fail' | 'skip' = 'skip',
  ): Promise<{ readonly updatedDagIds: readonly string[]; readonly missingDagIds: readonly string[] }> {
    const updatesById = new Map<string, DagSchedulingState>();
    for (const update of updates) {
      validateNonEmptyString(update.dagId, 'DAG ID', 250);
      if (!['active', 'draining', 'paused'].includes(update.schedulingState)) {
        throw new TypeError('DAG scheduling state must be active, draining, or paused.');
      }
      updatesById.set(update.dagId, update.schedulingState);
    }
    if (actionOnNonExistence !== 'fail' && actionOnNonExistence !== 'skip') {
      throw new TypeError('DAG action_on_non_existence must be fail or skip.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const dagIds = [...updatesById.keys()];
      if (dagIds.length > 0) {
        await transaction
          .updateTable('dags')
          .set({ updated_at: sql.ref('updated_at') })
          .where('dag_id', 'in', dagIds)
          .execute();
      }
      const existingRows = dagIds.length === 0
        ? []
        : await transaction
            .selectFrom('dags')
            .select(['dag_id', 'is_paused', 'is_draining'])
            .where('dag_id', 'in', dagIds)
            .execute();
      const existingById = new Map(existingRows.map((row) => [row.dag_id, row]));
      const missingDagIds = dagIds.filter((dagId) => !existingById.has(dagId));
      if (actionOnNonExistence === 'fail' && missingDagIds.length > 0) {
        return Object.freeze({ updatedDagIds: Object.freeze([]), missingDagIds: Object.freeze(missingDagIds) });
      }
      const updatedDagIds: string[] = [];
      for (const [dagId, schedulingState] of updatesById) {
        const existing = existingById.get(dagId);
        if (existing === undefined) {
          continue;
        }
        await transaction
          .updateTable('dags')
          .set({
            is_paused: schedulingState === 'paused' ? 1 : 0,
            is_draining: schedulingState === 'draining' ? 1 : 0,
            ...(existing.is_paused !== (schedulingState === 'paused' ? 1 : 0) ||
              existing.is_draining !== (schedulingState === 'draining' ? 1 : 0)
              ? { time_schedule_cursor_at: null, next_run_info_json: null } : {}),
          })
          .where('dag_id', '=', dagId)
          .execute();
        updatedDagIds.push(dagId);
      }
      return Object.freeze({
        updatedDagIds: Object.freeze(updatedDagIds),
        missingDagIds: Object.freeze(missingDagIds),
      });
    });
  }

  async setDagSchedulingStateForFilter(
    schedulingState: DagSchedulingState,
    options: DagSchedulingStateFilterOptions,
  ): Promise<MetadataPage<DagDefinitionRecord>> {
    if (!['active', 'draining', 'paused'].includes(schedulingState)) {
      throw new TypeError('DAG scheduling state must be active, draining, or paused.');
    }
    const { limit, offset } = normalizePageOptions(options);
    const dagIdPatterns = xcomPatternAlternatives(options.dagIdPattern, 'DAG identifier pattern');
    const dagIdPrefixPatterns = xcomPatternAlternatives(options.dagIdPrefixPattern, 'DAG identifier prefix pattern');
    const tags = options.tags ?? [];
    const owners = [...new Set(options.owners ?? [])];
    if (tags.some((tag) => typeof tag !== 'string') || owners.some((owner) => typeof owner !== 'string')) {
      throw new TypeError('DAG tags and owners must contain strings.');
    }
    if (options.tagsMatchMode !== undefined && options.tagsMatchMode !== 'any' && options.tagsMatchMode !== 'all') {
      throw new TypeError('DAG tags_match_mode must be any or all.');
    }
    if (
      options.dagIdPattern === undefined &&
      options.dagIdPrefixPattern === undefined
    ) {
      return metadataPage([], 0);
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      let initialQuery = transaction.selectFrom('dags').selectAll().select(dagTeamNameSelection).orderBy('dag_id');
      if (options.visibleTeams !== undefined) {
        initialQuery = initialQuery.where(dagTeamVisibilityCondition('dags.dag_id', options.visibleTeams, this.databaseDialect === 'sqlite'));
      }
      const initialRows = await initialQuery.execute();
      const matchesFilters = (row: Selectable<MetadataDatabase['dags']> & { readonly team_name: string | null }): boolean => {
        if (options.visibleTeams !== undefined && row.team_name !== null && !options.visibleTeams.includes(row.team_name)) {
          return false;
        }
        if (options.excludeStale !== false && row.is_stale === 1) {
          return false;
        }
        if (options.paused !== undefined && (row.is_paused === 1) !== options.paused) {
          return false;
        }
        const definition = parseJson<DAGDefinition>(row.definition_json, 'DAG definition');
        if (!matchesDagOwners(definition.owners, owners)) {
          return false;
        }
        if (
          !matchesDagIdentifierPattern(row.dag_id, dagIdPatterns, false) ||
          !matchesDagIdentifierPattern(row.dag_id, dagIdPrefixPatterns, true)
        ) {
          return false;
        }
        if (tags.length > 0) {
          const dagTags = new Set(definition.tags ?? []);
          const matchedTags = tags.filter((tag) => dagTags.has(tag)).length;
          if (options.tagsMatchMode === 'all' ? matchedTags !== tags.length : matchedTags === 0) {
            return false;
          }
        }
        return true;
      };
      const initialMatches = initialRows.filter(matchesFilters);
      if (initialMatches.length === 0) {
        return metadataPage([], 0);
      }
      const candidateDagIds = initialMatches.map((row) => row.dag_id);
      await transaction
        .updateTable('dags')
        .set({ updated_at: sql.ref('updated_at') })
        .where('dag_id', 'in', candidateDagIds)
        .execute();
      const lockedRows = await transaction
        .selectFrom('dags')
        .selectAll()
        .select(dagTeamNameSelection)
        .where('dag_id', 'in', candidateDagIds)
        .orderBy('dag_id')
        .execute();
      const matchingRows = lockedRows.filter(matchesFilters);
      for (const row of matchingRows) {
        await transaction
          .updateTable('dags')
          .set({
            is_paused: schedulingState === 'paused' ? 1 : 0,
            is_draining: schedulingState === 'draining' ? 1 : 0,
            ...(row.is_paused !== (schedulingState === 'paused' ? 1 : 0) ||
              row.is_draining !== (schedulingState === 'draining' ? 1 : 0)
              ? { time_schedule_cursor_at: null, next_run_info_json: null } : {}),
          })
          .where('dag_id', '=', row.dag_id)
          .execute();
      }
      const totalEntries = matchingRows.length;
      const pageRows = matchingRows.slice(offset, offset + limit);
      const pageRecords = pageRows.map((row) => mapDagDefinitionRecord({
        ...row,
        is_paused: schedulingState === 'paused' ? 1 : 0,
        is_draining: schedulingState === 'draining' ? 1 : 0,
        next_run_info_json: row.is_paused !== (schedulingState === 'paused' ? 1 : 0) ||
          row.is_draining !== (schedulingState === 'draining' ? 1 : 0) ? null : row.next_run_info_json,
      }));
      const bundleNames = [...new Set(pageRecords.flatMap((record) =>
        record.bundleName === null ? [] : [record.bundleName],
      ))];
      const importErrorFiles = bundleNames.length === 0
        ? []
        : await transaction
            .selectFrom('dag_import_errors as error')
            .innerJoin('dag_bundles as bundle', (join) => join
              .onRef('error.bundle_name', '=', 'bundle.name')
              .onRef('error.bundle_version', '=', 'bundle.version'))
            .select(['error.bundle_name', 'error.relative_fileloc'])
            .where('error.bundle_name', 'in', bundleNames)
            .execute();
      const importErrorSources = new Set(importErrorFiles.map((error) =>
        dagImportErrorSourceKey(error.bundle_name, error.relative_fileloc),
      ));
      const recordsWithImportErrors = pageRecords.map((record) => Object.freeze({
        ...record,
        hasImportErrors: record.bundleName !== null && record.relativeFileloc !== null &&
          importErrorSources.has(dagImportErrorSourceKey(record.bundleName, record.relativeFileloc)),
      }));
      return metadataPage(recordsWithImportErrors, totalEntries);
    });
  }

  async getDagDefinition(dagId: string): Promise<DAGDefinition | null> {
    const record = await this.getDagDefinitionRecord(dagId);
    return record?.definition ?? null;
  }

  async attachDagRunVersions(records: readonly DagRunRecord[]): Promise<readonly DagRunRecord[]> {
    if (records.length === 0) {
      return records;
    }
    await this.initialize();
    const versionIdsByRun = new Map<string, Set<string>>();
    const addVersionId = (dagId: string, runId: string, versionId: string | null): void => {
      if (versionId === null) {
        return;
      }
      const key = dagRunIdentity(dagId, runId);
      const versionIds = versionIdsByRun.get(key) ?? new Set<string>();
      versionIds.add(versionId);
      versionIdsByRun.set(key, versionIds);
    };
    for (const record of records) {
      addVersionId(record.dagRun.dagId, record.dagRun.runId, record.dagRun.createdDagVersionId ?? null);
      addVersionId(record.dagRun.dagId, record.dagRun.runId, record.dagRun.executionDagVersionId ?? null);
    }

    const runKeys = [...new Map(records.map((record) => [
      dagRunIdentity(record.dagRun.dagId, record.dagRun.runId),
      { dagId: record.dagRun.dagId, runId: record.dagRun.runId },
    ])).values()];
    for (let offset = 0; offset < runKeys.length; offset += 200) {
      const runKeyChunk = runKeys.slice(offset, offset + 200);
      const taskRows = await this.db
        .selectFrom('task_instances').where('is_current', '=', 1)
        .select(['dag_id', 'run_id', 'dag_version_id'])
        .distinct()
        .where((expression) => expression.or(runKeyChunk.map((key) => expression.and([
          expression('dag_id', '=', key.dagId),
          expression('run_id', '=', key.runId),
        ]))))
        .execute();
      const attemptRows = await this.db
        .selectFrom('task_instance_attempts')
        .select(['dag_id', 'run_id', 'dag_version_id'])
        .distinct()
        .where(currentTaskRecordCondition('task_instance_attempts'))
        .where((expression) => expression.or(runKeyChunk.map((key) => expression.and([
          expression('dag_id', '=', key.dagId),
          expression('run_id', '=', key.runId),
        ]))))
        .execute();
      for (const row of [...taskRows, ...attemptRows]) {
        addVersionId(row.dag_id, row.run_id, row.dag_version_id);
      }
    }

    const allVersionIds = [...new Set([...versionIdsByRun.values()].flatMap((ids) => [...ids]))];
    const versionRows: Selectable<MetadataDatabase['dag_versions']>[] = [];
    for (let offset = 0; offset < allVersionIds.length; offset += 500) {
      versionRows.push(...await this.db
        .selectFrom('dag_versions')
        .selectAll()
        .where('id', 'in', allVersionIds.slice(offset, offset + 500))
        .execute());
    }
    const versionsById = new Map(versionRows.map((row) => [row.id, mapDagVersionRecord(row)]));
    return Object.freeze(records.map((record) => {
      const ids = versionIdsByRun.get(dagRunIdentity(record.dagRun.dagId, record.dagRun.runId)) ?? new Set();
      const dagVersions = [...ids]
        .map((id) => versionsById.get(id))
        .filter((version): version is DagVersionRecord => version !== undefined)
        .sort((left, right) => left.versionNumber - right.versionNumber);
      return Object.freeze({ ...record, dagVersions: Object.freeze(dagVersions) });
    }));
  }

  async getDagRunRecord(dagId: string, runId: string): Promise<DagRunRecord | null> {
    await this.initialize();
    const row = await this.db
      .selectFrom('dag_runs')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .executeTakeFirst();
    return row === undefined ? null : mapDagRunRecord(row);
  }

  async listDagRunRecordsForLogicalDate(dagId: string, logicalDate: string): Promise<readonly DagRunRecord[]> {
    await this.initialize();
    const rows = await this.db.selectFrom('dag_runs').selectAll()
      .where('dag_id', '=', dagId).where('logical_date', '=', logicalDate)
      .orderBy('run_id').execute();
    return Object.freeze(rows.map(mapDagRunRecord));
  }

  /** @internal */
  async getDagRunHighWaterMark(): Promise<number> {
    await this.initialize();
    const row = await this.db.selectFrom('dag_runs')
      .select((expression) => expression.fn.max('dag_runs.id').as('maximum'))
      .executeTakeFirstOrThrow();
    const maximum = Number(row.maximum ?? 0);
    if (!Number.isSafeInteger(maximum) || maximum < 0) throw new RangeError('DAG run ID exceeds the supported range.');
    return maximum;
  }

  async listUnplannedDagRunRecords(
    afterId = 0, limit = 100, scope?: DagRunSchedulingScope, states?: readonly DagRunState[], throughId?: number,
  ): Promise<UnplannedDagRunPage> {
    if (!Number.isSafeInteger(afterId) || afterId < 0) {
      throw new RangeError('DAG run deadline cursor must be a non-negative safe integer.');
    }
    if (throughId !== undefined && (!Number.isSafeInteger(throughId) || throughId < afterId)) {
      throw new RangeError('DAG run deadline upper bound must be a safe integer at or beyond the cursor.');
    }
    validateLimit(limit);
    const validStates = new Set<DagRunState>(['queued', 'running', 'success', 'failed']);
    if (states?.some((state) => !validStates.has(state))) {
      throw new TypeError('States contains an unsupported DAG run state.');
    }
    await this.initialize();
    let query = this.db
      .selectFrom('dag_runs')
      .selectAll('dag_runs')
      .where('dag_runs.deadline_planned', '=', 0)
      .where('dag_runs.id', '>', afterId)
      .where(dagSchedulingScopeCondition(scope, 'dag_runs'));
    if (states !== undefined) query = query.where('dag_runs.state', 'in', states);
    if (throughId !== undefined) query = query.where('dag_runs.id', '<=', throughId);
    const rows = await query
      .orderBy('dag_runs.id')
      .limit(limit)
      .execute();
    const items = Object.freeze(rows.map(mapDagRunRecord));
    return Object.freeze({
      items,
      nextCursor: rows.length === limit ? rows[rows.length - 1]?.id ?? null : null,
    });
  }

  /** @internal */
  async planEmptyDagRunDeadlines(runs: readonly DagRunDeadlinePlanningTarget[], plannedAt: Date): Promise<void> {
    if (!(plannedAt instanceof Date) || Number.isNaN(plannedAt.getTime())) {
      throw new TypeError('DAG run deadline plan time must be a valid Date.');
    }
    for (const run of runs) {
      validateNonEmptyString(run.dagId, 'DAG ID', 250);
      validateNonEmptyString(run.runId, 'DAG run ID', 250);
    }
    if (runs.length === 0) return;
    await this.initialize();
    const plannedAtIso = plannedAt.toISOString();
    for (let offset = 0; offset < runs.length; offset += 100) {
      const chunk = runs.slice(offset, offset + 100);
      await this.db.transaction().execute(async (transaction) => {
        const current = await lockCurrentDeadlinePlanningRuns(transaction, chunk);
        const ready = await excludeActiveDeadlinePlans(transaction, current);
        if (ready.length === 0) return;
        const matches = (expression: import('kysely').ExpressionBuilder<MetadataDatabase, 'dag_run_deadlines'>) =>
          expression.or(ready.map((run) => expression.and([
            expression('dag_id', '=', run.dagId), expression('run_id', '=', run.runId),
          ])));
        await transaction.updateTable('dag_run_deadlines')
          .set({ state: 'skipped', next_attempt_at: null, lease_owner: null, lease_expires_at: null,
            triggerer_instance_id: null, completed_at: plannedAtIso })
          .where('state', 'in', ['waiting', 'pending', 'running']).where(matches).execute();
        await transaction.insertInto('dag_run_deadline_plans')
          .values(ready.map((run) => ({
            dag_id: run.dagId, run_id: run.runId, planned_at: plannedAtIso,
          })))
          .onConflict((conflict) => conflict.columns(['dag_id', 'run_id'])
            .doUpdateSet({ planned_at: plannedAtIso }))
          .execute();
        await transaction.updateTable('dag_runs').set({ deadline_planned: 1 })
          .where((expression) => expression.or(ready.map((run) => expression.and([
            expression('dag_id', '=', run.dagId), expression('run_id', '=', run.runId),
          ]))))
          .execute();
      });
    }
  }

  async planDagRunDeadlines(
    target: DagRunDeadlinePlanningTarget,
    plannedAt: Date,
    deadlines: readonly DagRunDeadlinePlanInput[],
  ): Promise<void>;
  async planDagRunDeadlines(
    dagId: string,
    runId: string,
    plannedAt: Date,
    deadlines: readonly DagRunDeadlinePlanInput[],
  ): Promise<void>;
  async planDagRunDeadlines(
    targetOrDagId: DagRunDeadlinePlanningTarget | string,
    plannedAtOrRunId: Date | string,
    deadlinesOrPlannedAt: readonly DagRunDeadlinePlanInput[] | Date,
    positionalDeadlines?: readonly DagRunDeadlinePlanInput[],
  ): Promise<void> {
    let target: DagRunDeadlinePlanningTarget;
    let plannedAt: Date;
    let deadlines: readonly DagRunDeadlinePlanInput[];
    if (typeof targetOrDagId === 'string') {
      if (typeof plannedAtOrRunId !== 'string' || !(deadlinesOrPlannedAt instanceof Date) ||
          positionalDeadlines === undefined) throw new TypeError('A DAG run and deadline plan are required.');
      const record = await this.getDagRunRecord(targetOrDagId, plannedAtOrRunId);
      if (record === null) return;
      const run = record.dagRun;
      target = { dagId: run.dagId, runId: run.runId, dagVersionId: getDagRunDefinitionVersionId(run),
        recordId: record.id, queuedAt: run.queuedAt, startDate: run.startDate, state: run.state };
      plannedAt = deadlinesOrPlannedAt;
      deadlines = positionalDeadlines;
    } else {
      if (!(plannedAtOrRunId instanceof Date) || deadlinesOrPlannedAt instanceof Date) {
        throw new TypeError('A DAG run deadline plan requires a date and deadlines.');
      }
      target = targetOrDagId;
      plannedAt = plannedAtOrRunId;
      deadlines = deadlinesOrPlannedAt;
    }
    const { dagId, runId } = target;
    validateNonEmptyString(dagId, 'DAG ID', 250);
    validateNonEmptyString(runId, 'DAG run ID', 250);
    if (!(plannedAt instanceof Date) || Number.isNaN(plannedAt.getTime())) {
      throw new TypeError('DAG run deadline plan time must be a valid Date.');
    }
    const names = new Set<string>();
    for (const deadline of deadlines) {
      validateNonEmptyString(deadline.name, 'Deadline name', 250);
      if (names.has(deadline.name)) {
        throw new TypeError('DAG run deadline plan names must be unique.');
      }
      names.add(deadline.name);
      if (!Number.isSafeInteger(deadline.intervalMs)) {
        throw new RangeError('DAG run deadline intervals must be safe integers.');
      }
      if (deadline.deadlineAt !== null && (!(deadline.deadlineAt instanceof Date) || Number.isNaN(deadline.deadlineAt.getTime()))) {
        throw new TypeError('DAG run deadline time must be a valid Date or null.');
      }
      if (deadline.state === 'pending' && deadline.deadlineAt === null) {
        throw new TypeError('A pending DAG run deadline requires a deadline time.');
      }
    }
    await this.initialize();
    const plannedAtIso = plannedAt.toISOString();
    await this.db.transaction().execute(async (transaction) => {
      const current = await lockCurrentDeadlinePlanningRuns(transaction, [target], typeof targetOrDagId === 'string');
      if ((await excludeActiveDeadlinePlans(transaction, current)).length === 0) return;
      await transaction
        .insertInto('dag_run_deadline_plans')
        .values({ dag_id: dagId, run_id: runId, planned_at: plannedAtIso })
        .onConflict((conflict) => conflict.columns(['dag_id', 'run_id'])
          .doUpdateSet({ planned_at: plannedAtIso }))
        .execute();
      const existing = await transaction.selectFrom('dag_run_deadlines')
        .selectAll().where('dag_id', '=', dagId).where('run_id', '=', runId).execute();
      const existingByName = new Map(existing.map((row) => [row.deadline_name, row]));
      let removed = transaction.updateTable('dag_run_deadlines')
        .set({ state: 'skipped', next_attempt_at: null, lease_owner: null, lease_expires_at: null,
          triggerer_instance_id: null, completed_at: plannedAtIso })
        .where('dag_id', '=', dagId).where('run_id', '=', runId).where('state', 'in', ['waiting', 'pending', 'running']);
      if (names.size > 0) removed = removed.where('deadline_name', 'not in', [...names]);
      await removed.execute();
      const inserts: Array<Insertable<MetadataDatabase['dag_run_deadlines']>> = [];
      for (const deadline of deadlines) {
        const values = {
          reference_json: serializeJson(deadline.reference, 'DAG run deadline reference'),
          interval_ms: String(deadline.intervalMs),
          callback_kind: deadline.callbackKind,
          queue: deadline.queue,
          deadline_at: deadline.deadlineAt?.toISOString() ?? null,
          next_attempt_at: deadline.state === 'pending' ? deadline.deadlineAt!.toISOString() : null,
          state: deadline.state,
          lease_owner: null,
          lease_expires_at: null,
          triggerer_instance_id: null,
          last_error_json: null,
          completed_at: deadline.state === 'skipped' ? plannedAtIso : null,
        };
        const previous = existingByName.get(deadline.name);
        if (previous === undefined) {
          inserts.push({ dag_id: dagId, run_id: runId, deadline_name: deadline.name, attempts: 0, ...values });
        } else if (previous.state === 'pending' && previous.next_attempt_at !== null && deadline.state === 'pending' &&
            previous.reference_json === values.reference_json && previous.interval_ms === values.interval_ms &&
            previous.callback_kind === values.callback_kind && previous.queue === values.queue &&
            previous.deadline_at === values.deadline_at) {
          continue;
        } else if (previous.state !== 'delivered') {
          await transaction.updateTable('dag_run_deadlines').set(values)
            .where('dag_id', '=', dagId).where('run_id', '=', runId).where('deadline_name', '=', deadline.name)
            .where('state', '!=', 'delivered').execute();
        }
      }
      if (inserts.length > 0) await transaction.insertInto('dag_run_deadlines').values(inserts).execute();
      await transaction.updateTable('dag_runs').set({ deadline_planned: 1 })
        .where('dag_id', '=', dagId).where('run_id', '=', runId).execute();
    });
  }

  async listWaitingDagRunDeadlines(
    cursor?: WaitingDagRunDeadlineCursor,
    limit = 100,
    scope?: DagRunSchedulingScope,
    options?: { readonly startedOnly?: boolean; readonly throughRunId?: number },
  ): Promise<WaitingDagRunDeadlinePage> {
    validateLimit(limit);
    if (options?.throughRunId !== undefined && (!Number.isSafeInteger(options.throughRunId) || options.throughRunId < 0)) {
      throw new RangeError('DAG run deadline upper bound must be a non-negative safe integer.');
    }
    await this.initialize();
    let query = this.db
      .selectFrom('dag_run_deadlines')
      .innerJoin('dag_runs', (join) => join
        .onRef('dag_runs.dag_id', '=', 'dag_run_deadlines.dag_id')
        .onRef('dag_runs.run_id', '=', 'dag_run_deadlines.run_id'))
      .selectAll('dag_run_deadlines')
      .where('dag_run_deadlines.state', '=', 'waiting')
      .where('dag_runs.deadline_planned', '=', 1)
      .where(dagSchedulingScopeCondition(scope, 'dag_runs'));
    if (options?.startedOnly) {
      query = query.where('dag_runs.start_date', 'is not', null).where('dag_runs.state', '!=', 'queued');
    }
    if (options?.throughRunId !== undefined) query = query.where('dag_runs.id', '<=', options.throughRunId);
    if (cursor !== undefined) {
      query = query.where((expression) => expression.or([
        expression('dag_run_deadlines.dag_id', '>', cursor.dagId),
        expression.and([
          expression('dag_run_deadlines.dag_id', '=', cursor.dagId),
          expression('dag_run_deadlines.run_id', '>', cursor.runId),
        ]),
        expression.and([
          expression('dag_run_deadlines.dag_id', '=', cursor.dagId),
          expression('dag_run_deadlines.run_id', '=', cursor.runId),
          expression('dag_run_deadlines.deadline_name', '>', cursor.name),
        ]),
      ]));
    }
    const rows = await query
      .orderBy('dag_run_deadlines.dag_id')
      .orderBy('dag_run_deadlines.run_id')
      .orderBy('dag_run_deadlines.deadline_name')
      .limit(limit)
      .execute();
    return Object.freeze({
      items: Object.freeze(rows.map(mapDagRunDeadlineRecord)),
      nextCursor: rows.length === limit
        ? Object.freeze({
            dagId: rows[rows.length - 1]!.dag_id,
            runId: rows[rows.length - 1]!.run_id,
            name: rows[rows.length - 1]!.deadline_name,
          })
        : null,
    });
  }

  async resolveWaitingDagRunDeadline(
    dagId: string,
    runId: string,
    name: string,
    deadlineAt: Date | null,
    resolvedAt = new Date(),
    target?: DagRunDeadlinePlanningTarget,
  ): Promise<boolean> {
    if (deadlineAt !== null && (!(deadlineAt instanceof Date) || Number.isNaN(deadlineAt.getTime()))) {
      throw new TypeError('Resolved DAG run deadline time must be a valid Date or null.');
    }
    if (!(resolvedAt instanceof Date) || Number.isNaN(resolvedAt.getTime())) {
      throw new TypeError('DAG run deadline resolution time must be a valid Date.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForScheduling(transaction, dagId))) return false;
      if (target !== undefined && !(await isDagRunDeadlineDefinitionCurrent(transaction, dagId, runId, target.dagVersionId, target))) {
        return false;
      }
      const result = await transaction.updateTable('dag_run_deadlines')
        .set({ deadline_at: deadlineAt?.toISOString() ?? null, next_attempt_at: deadlineAt?.toISOString() ?? null,
          state: deadlineAt === null ? 'skipped' : 'pending',
          completed_at: deadlineAt === null ? resolvedAt.toISOString() : null })
        .where('dag_id', '=', dagId).where('run_id', '=', runId).where('deadline_name', '=', name)
        .where('state', '=', 'waiting')
        .where(sql<boolean>`exists (select 1 from dag_runs as run where run.dag_id = ${dagId}
          and run.run_id = ${runId} and run.deadline_planned = 1)`)
        .executeTakeFirst();
      return result.numUpdatedRows > 0n;
    });
  }

  async listDueDagRunDeadlines(
    callbackKind: 'sync' | 'async',
    now = new Date(),
    limit = 100,
    leaseNow = now,
    scope?: DagRunSchedulingScope,
    options?: { readonly bundleBackedOnly?: boolean; readonly after?: DueDagRunDeadlineCursor; readonly throughRunId?: number;
      readonly teamScope?: string | null | undefined },
  ): Promise<readonly DagRunDeadlineRecord[]> {
    if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
      throw new TypeError('DAG run deadline poll time must be a valid Date.');
    }
    if (!(leaseNow instanceof Date) || Number.isNaN(leaseNow.getTime())) {
      throw new TypeError('DAG run deadline lease time must be a valid Date.');
    }
    if (options?.throughRunId !== undefined && (!Number.isSafeInteger(options.throughRunId) || options.throughRunId < 0)) {
      throw new RangeError('DAG run deadline upper bound must be a non-negative safe integer.');
    }
    if (options?.after !== undefined && (!(options.after.nextAttemptAt instanceof Date) ||
        Number.isNaN(options.after.nextAttemptAt.getTime()))) {
      throw new TypeError('DAG run deadline cursor time must be a valid Date.');
    }
    validateLimit(limit);
    await this.initialize();
    const timestamp = now.toISOString();
    let query = this.db
      .selectFrom('dag_run_deadlines')
      .innerJoin('dag_runs', (join) => join
        .onRef('dag_runs.dag_id', '=', 'dag_run_deadlines.dag_id')
        .onRef('dag_runs.run_id', '=', 'dag_run_deadlines.run_id'))
      .selectAll('dag_run_deadlines')
      .where(dagSchedulingScopeCondition(scope, 'dag_runs'))
      .where(dagTeamScopeCondition(sql.ref('dag_runs.dag_id'), options?.teamScope))
      .where('dag_runs.deadline_planned', '=', 1)
      .where('dag_run_deadlines.callback_kind', '=', callbackKind)
      .where('dag_run_deadlines.deadline_at', 'is not', null)
      .where('dag_run_deadlines.next_attempt_at', '<=', timestamp)
      .where((expression) => expression.or([
        expression('dag_run_deadlines.state', '=', 'pending'),
        expression.and([
          expression('dag_run_deadlines.state', '=', 'running'),
          expression('dag_run_deadlines.lease_expires_at', '<=', leaseNow.toISOString()),
        ]),
      ]))
      .orderBy('dag_run_deadlines.next_attempt_at')
      .orderBy('dag_run_deadlines.dag_id')
      .orderBy('dag_run_deadlines.run_id')
      .orderBy('dag_run_deadlines.deadline_name')
      .limit(limit);
    if (options?.bundleBackedOnly) query = query.where('dag_runs.bundle_name', 'is not', null);
    if (options?.throughRunId !== undefined) query = query.where('dag_runs.id', '<=', options.throughRunId);
    if (options?.after !== undefined) {
      const after = options.after;
      const time = after.nextAttemptAt.toISOString();
      query = query.where((expression) => expression.or([
        expression('dag_run_deadlines.next_attempt_at', '>', time),
        expression.and([expression('dag_run_deadlines.next_attempt_at', '=', time),
          expression('dag_run_deadlines.dag_id', '>', after.dagId)]),
        expression.and([expression('dag_run_deadlines.next_attempt_at', '=', time),
          expression('dag_run_deadlines.dag_id', '=', after.dagId), expression('dag_run_deadlines.run_id', '>', after.runId)]),
        expression.and([expression('dag_run_deadlines.next_attempt_at', '=', time),
          expression('dag_run_deadlines.dag_id', '=', after.dagId), expression('dag_run_deadlines.run_id', '=', after.runId),
          expression('dag_run_deadlines.deadline_name', '>', after.name)]),
      ]));
    }
    const rows = await query.execute();
    return Object.freeze(rows.map(mapDagRunDeadlineRecord));
  }

  async claimDagRunDeadline(
    dagId: string,
    runId: string,
    name: string,
    owner: string,
    now: Date,
    leaseExpiresAt: Date,
    leaseStartedAt: Date = now,
    triggererId = owner,
    dagVersionId?: string | null,
    teamScope?: string | null,
  ): Promise<DagRunDeadlineRecord | null> {
    validateTriggerClaim('DAG run deadline', owner, leaseStartedAt, leaseExpiresAt);
    validateNonEmptyString(triggererId, 'Triggerer instance ID', 250);
    if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
      throw new TypeError('DAG run deadline scheduling time must be a valid Date.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      if (!(await lockDagForScheduling(transaction, dagId))) return null;
      const inScope = await transaction.selectFrom('dags').select('dag_id').where('dag_id', '=', dagId)
        .where(dagTeamScopeCondition(sql.ref('dags.dag_id'), teamScope)).executeTakeFirst();
      if (inScope === undefined) return null;
      if (dagVersionId !== undefined && !(await isDagRunDeadlineDefinitionCurrent(transaction, dagId, runId, dagVersionId))) {
        return null;
      }
      const row = await transaction
        .selectFrom('dag_run_deadlines')
        .selectAll()
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .where('deadline_name', '=', name)
        .executeTakeFirst();
      if (
        row === undefined || row.deadline_at === null || row.next_attempt_at === null ||
        row.next_attempt_at > now.toISOString() ||
        !(row.state === 'pending' || (row.state === 'running' && row.lease_expires_at !== null && row.lease_expires_at <= leaseStartedAt.toISOString()))
      ) {
        return null;
      }
      const run = await transaction
        .selectFrom('dag_runs')
        .select(['end_date', 'deadline_planned'])
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .executeTakeFirst();
      if (run === undefined || run.deadline_planned !== 1) {
        return null;
      }
      if (run.end_date !== null && run.end_date < row.deadline_at) {
        await transaction
          .updateTable('dag_run_deadlines')
          .set({ state: 'skipped', next_attempt_at: null, lease_owner: null, lease_expires_at: null,
            triggerer_instance_id: null, completed_at: now.toISOString() })
          .where('dag_id', '=', dagId)
          .where('run_id', '=', runId)
          .where('deadline_name', '=', name)
          .where('state', 'in', ['pending', 'running'])
          .execute();
        return null;
      }
      const updated = await transaction
        .updateTable('dag_run_deadlines')
        .set((expression) => ({
          state: 'running',
          attempts: expression('attempts', '+', 1),
          lease_owner: owner,
          triggerer_instance_id: triggererId,
          lease_expires_at: leaseExpiresAt.toISOString(),
        }))
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .where('deadline_name', '=', name)
        .where('next_attempt_at', '<=', now.toISOString())
        .where((expression) => expression.or([
          expression('state', '=', 'pending'),
          expression.and([
            expression('state', '=', 'running'),
            expression('lease_expires_at', '<=', leaseStartedAt.toISOString()),
          ]),
        ]))
        .executeTakeFirst();
      if (updated.numUpdatedRows === 0n) {
        return null;
      }
      if (row.callback_kind === 'async') {
        const existing = await transaction.selectFrom('deadline_callback_triggers').select('callback_id')
          .where('dag_id', '=', dagId).where('run_id', '=', runId).where('deadline_name', '=', name).executeTakeFirst();
        let callbackId = existing?.callback_id;
        if (callbackId === undefined) {
          callbackId = randomUUID();
          await transaction.insertInto('deadline_callback_triggers').values({ callback_id: callbackId,
            dag_id: dagId, run_id: runId, deadline_name: name, created_at: leaseStartedAt.toISOString() }).execute();
          await transaction.insertInto('trigger_api_ids').values({ callback_id: callbackId }).execute();
          await insertDeadlineCallbackLog(transaction, callbackId, 'created', leaseStartedAt);
        }
        await insertDeadlineCallbackLog(transaction, callbackId, 'claimed', leaseStartedAt);
      }
      return mapDagRunDeadlineRecord({
        ...row,
        state: 'running',
        attempts: row.attempts + 1,
        lease_owner: owner,
        lease_expires_at: leaseExpiresAt.toISOString(),
      });
    });
  }

  async renewDagRunDeadlineLease(
    dagId: string,
    runId: string,
    name: string,
    owner: string,
    leaseExpiresAt: Date,
  ): Promise<boolean> {
    if (!(leaseExpiresAt instanceof Date) || Number.isNaN(leaseExpiresAt.getTime())) {
      throw new TypeError('DAG run deadline lease expiration must be a valid Date.');
    }
    await this.initialize();
    const result = await this.db
      .updateTable('dag_run_deadlines')
      .set({ lease_expires_at: leaseExpiresAt.toISOString() })
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('deadline_name', '=', name)
      .where('state', '=', 'running')
      .where('lease_owner', '=', owner)
      .where('lease_expires_at', '>', new Date().toISOString())
      .executeTakeFirst();
    return result.numUpdatedRows > 0n;
  }

  async finishDagRunDeadline(
    dagId: string,
    runId: string,
    name: string,
    owner: string,
    finishedAt = new Date(),
  ): Promise<boolean> {
    if (!(finishedAt instanceof Date) || Number.isNaN(finishedAt.getTime())) {
      throw new TypeError('DAG run deadline completion time must be a valid Date.');
    }
    await this.initialize();
    return updateDeadlineWithLog(this.db, dagId, runId, name, owner,
      { state: 'delivered', lease_owner: null, lease_expires_at: null, completed_at: finishedAt.toISOString() }, 'fired', finishedAt);
  }

  async retryDagRunDeadline(
    dagId: string,
    runId: string,
    name: string,
    owner: string,
    retryAt: Date,
    error: TaskFailure,
  ): Promise<boolean> {
    if (!(retryAt instanceof Date) || Number.isNaN(retryAt.getTime())) {
      throw new TypeError('DAG run deadline retry time must be a valid Date.');
    }
    await this.initialize();
    return updateDeadlineWithLog(this.db, dagId, runId, name, owner, {
        state: 'pending',
        next_attempt_at: retryAt.toISOString(),
        lease_owner: null,
        lease_expires_at: null,
        last_error_json: serializeJson(error, 'DAG run deadline error'),
      }, 'failed', new Date());
  }

  async releaseDagRunDeadline(
    dagId: string,
    runId: string,
    name: string,
    owner: string,
    releasedAt = new Date(),
  ): Promise<boolean> {
    if (!(releasedAt instanceof Date) || Number.isNaN(releasedAt.getTime())) {
      throw new TypeError('DAG run deadline release time must be a valid Date.');
    }
    await this.initialize();
    return updateDeadlineWithLog(this.db, dagId, runId, name, owner, {
        state: 'pending',
        next_attempt_at: releasedAt.toISOString(),
        lease_owner: null,
        lease_expires_at: null,
      }, 'released', releasedAt);
  }

  async getRecentSuccessfulDagRunDurations(
    dagId: string,
    limit: number,
    before?: Date,
    excludeRunId?: string,
  ): Promise<readonly number[]> {
    validateLimit(limit);
    if (before !== undefined && (!(before instanceof Date) || Number.isNaN(before.getTime()))) {
      throw new TypeError('DAG run duration reference time must be a valid Date.');
    }
    await this.initialize();
    let query = this.db
      .selectFrom('dag_runs')
      .select(['start_date', 'end_date'])
      .where('dag_id', '=', dagId)
      .where('state', '=', 'success')
      .where('end_date', 'is not', null)
      .orderBy('end_date', 'desc')
      .orderBy('id', 'desc');
    if (before !== undefined) {
      query = query.where('end_date', '<=', before.toISOString());
    }
    if (excludeRunId !== undefined) {
      query = query.where('run_id', '!=', excludeRunId);
    }
    const rows = await query.limit(limit).execute();
    return Object.freeze(rows
      .filter((row) => row.start_date !== null)
      .map((row) => Math.max(0, new Date(row.end_date!).getTime() - new Date(row.start_date!).getTime())));
  }

  async getDagRunRecordsByIdentities(
    identities: readonly DagRunIdentity[],
  ): Promise<readonly DagRunRecord[]> {
    const uniqueIdentities = [...new Map(identities.map((identity) => [
      dagRunIdentity(identity.dagId, identity.runId),
      identity,
    ])).values()];
    if (uniqueIdentities.length === 0) {
      return Object.freeze([]);
    }
    await this.initialize();
    const records: DagRunRecord[] = [];
    for (let offset = 0; offset < uniqueIdentities.length; offset += 200) {
      const identityChunk = uniqueIdentities.slice(offset, offset + 200);
      const rows = await this.db
        .selectFrom('dag_runs')
        .selectAll()
        .where((expression) => expression.or(identityChunk.map((identity) => expression.and([
          expression('dag_id', '=', identity.dagId),
          expression('run_id', '=', identity.runId),
        ]))))
        .execute();
      records.push(...rows.map(mapDagRunRecord));
    }
    return Object.freeze(records);
  }

  async updateDagRunNote(
    dagId: string,
    runId: string,
    note: string | null,
  ): Promise<DagRunRecord | null> {
    if (note !== null && [...note].length > 1000) {
      throw new RangeError('DAG run notes must be at most 1000 characters.');
    }
    await this.initialize();
    const row = await this.db
      .updateTable('dag_runs')
      .set({ note: note === '' ? null : note })
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .returningAll()
      .executeTakeFirst();
    return row === undefined ? null : mapDagRunRecord(row);
  }

  async deleteDagRun(
    dagId: string,
    runId: string,
    deletedAt = new Date(),
  ): Promise<DeleteDagRunResult> {
    if (!(deletedAt instanceof Date) || Number.isNaN(deletedAt.getTime())) {
      throw new TypeError('DAG run deletion time must be a valid Date.');
    }
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      await lockDagForScheduling(transaction, dagId);
      const existing = await transaction
        .selectFrom('dag_runs')
        .select(['state', 'run_type', 'logical_date', 'partition_key'])
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .executeTakeFirst();
      if (existing === undefined) {
        return 'not_found';
      }
      if (existing.state === 'running') {
        return 'conflict';
      }

      const deleted = await transaction
        .deleteFrom('dag_runs')
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .where('state', 'in', ['queued', 'success', 'failed'])
        .executeTakeFirst();
      if (deleted.numDeletedRows === 0n) {
        const current = await transaction
          .selectFrom('dag_runs')
          .select('state')
          .where('dag_id', '=', dagId)
          .where('run_id', '=', runId)
          .executeTakeFirst();
        return current === undefined ? 'not_found' : 'conflict';
      }

      if (existing.run_type !== 'manual' && existing.run_type !== 'operator_triggered' &&
          (existing.logical_date !== null || existing.partition_key !== null)) {
        await clearDagSchedulePreview(transaction, dagId);
      }

      await transaction
        .deleteFrom('task_workloads')
        .where('dag_id', '=', dagId)
        .where('run_id', '=', runId)
        .execute();
      // Keep partition logs as the consumption record when a run is deleted.
      return 'deleted';
    });
  }

  async getDagRun(dagId: string, runId: string): Promise<DagRun | null> {
    const record = await this.getDagRunRecord(dagId, runId);
    return record?.dagRun ?? null;
  }

  async getPreviousSuccessfulDagRun(dagId: string, logicalDate: Date): Promise<DagRun | null> {
    if (!(logicalDate instanceof Date) || Number.isNaN(logicalDate.getTime())) {
      throw new TypeError('Logical date must be a valid date.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('dag_runs')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('state', '=', 'success')
      .where('logical_date', '<', logicalDate.toISOString())
      .orderBy('logical_date', 'desc')
      .orderBy('run_after', 'desc')
      .executeTakeFirst();
    return row === undefined ? null : mapDagRun(row);
  }

  async getPreviousDagRunForDependency(dagId: string, logicalDate: Date, excludeManual: boolean): Promise<DagRun | null> {
    await this.initialize();
    let query = this.db.selectFrom('dag_runs').selectAll()
      .where('dag_id', '=', dagId)
      .where('logical_date', '<', logicalDate.toISOString());
    if (excludeManual) query = query.where('run_type', '!=', 'manual');
    const row = await query.orderBy('logical_date', 'desc').orderBy('run_after', 'desc').executeTakeFirst();
    return row === undefined ? null : mapDagRun(row);
  }

  async hasTaskInstanceBefore(dagId: string, taskId: string, logicalDate: Date): Promise<boolean> {
    await this.initialize();
    const regionPrefix = `${taskId}\u001f`;
    const row = await this.db.selectFrom('task_instances as ti').where('ti.is_current', '=', 1)
      .innerJoin('dag_runs as dr', (join) => join.onRef('dr.dag_id', '=', 'ti.dag_id')
        .onRef('dr.run_id', '=', 'ti.run_id'))
      .select('ti.task_id')
      .where('ti.dag_id', '=', dagId)
      .where(sql<boolean>`(${sql.ref('ti.task_id')} = ${taskId} or substr(${sql.ref('ti.task_id')}, 1, ${regionPrefix.length}) = ${regionPrefix})`)
      .where('dr.logical_date', '<', logicalDate.toISOString()).executeTakeFirst();
    return row !== undefined;
  }

  async isFirstBackfillRun(dagId: string, runId: string): Promise<boolean> {
    await this.initialize();
    const row = await this.db.selectFrom('backfill_run_slots').select('sort_ordinal')
      .where('dag_id', '=', dagId).where('run_id', '=', runId)
      .orderBy('backfill_id', 'desc').executeTakeFirst();
    return row?.sort_ordinal === 1;
  }

  async listDagRunRecords(
    dagId: string,
    options: MetadataPageOptions = {},
  ): Promise<MetadataPage<DagRunRecord>> {
    const { limit, offset } = normalizePageOptions(options);
    if (dagId === '~') {
      return this.listDagRunBatchRecords({ pageLimit: limit, pageOffset: offset, orderBy: 'id' });
    }
    await this.initialize();
    const count = await this.db
      .selectFrom('dag_runs')
      .select((expression) => expression.fn.countAll().as('count'))
      .where('dag_id', '=', dagId)
      .executeTakeFirstOrThrow();
    const rows = await this.db
      .selectFrom('dag_runs')
      .selectAll()
      .where('dag_id', '=', dagId)
      .orderBy('run_after', 'desc')
      .limit(limit)
      .offset(offset)
      .execute();
    return metadataPage(rows.map(mapDagRunRecord), Number(count.count));
  }

  async listDagRunBatchRecords(
    options: DagRunBatchListOptions = {},
    scope?: DagRunSchedulingScope,
  ): Promise<DagRunBatchListPage> {
    const cursorMode = options.cursor !== undefined;
    const pageLimit = options.pageLimit ?? 100;
    const pageOffset = options.pageOffset ?? 0;
    if (!Number.isSafeInteger(pageLimit) || pageLimit < 0) {
      throw new RangeError('page_limit must be a non-negative safe integer.');
    }
    if (!Number.isSafeInteger(pageOffset) || pageOffset < 0) {
      throw new RangeError('page_offset must be a non-negative safe integer.');
    }
    if (options.dagIds !== undefined && options.dagIds.some((dagId) => typeof dagId !== 'string')) {
      throw new TypeError('dag_ids must contain strings.');
    }
    if (options.teams?.some((team) => typeof team !== 'string') ||
        options.tags?.some((tag) => typeof tag !== 'string')) {
      throw new TypeError('DAG run teams and tags must contain strings.');
    }
    if (options.tagsMatchMode !== undefined && options.tagsMatchMode !== 'any' && options.tagsMatchMode !== 'all') {
      throw new TypeError('tags_match_mode must be any or all.');
    }
    const validStates = new Set<DagRunState>(['queued', 'running', 'success', 'failed']);
    if (options.states !== undefined && options.states.some((state) => state !== null && !validStates.has(state))) {
      throw new TypeError('states contains an unsupported DAG run state.');
    }
    const validRunTypes = new Set<DagRunType>([
      'manual',
      'operator_triggered',
      'scheduled',
      'backfill',
      'asset_triggered',
      'asset_materialization',
    ]);
    if (options.runTypes !== undefined && options.runTypes.some((runType) => runType !== null && !validRunTypes.has(runType))) {
      throw new TypeError('run_type contains an unsupported DAG run type.');
    }
    if (
      options.bundleVersion !== undefined && options.bundleVersion !== null &&
      typeof options.bundleVersion !== 'string'
    ) {
      throw new TypeError('bundle_version must be a string.');
    }
    if (
      options.dagVersions !== undefined &&
      options.dagVersions.some((version) => !Number.isSafeInteger(version) || version < 1)
    ) {
      throw new TypeError('dag_version must contain positive safe integers.');
    }
    const dagIdPatterns = xcomPatternAlternatives(options.dagIdPattern, 'DAG identifier pattern');
    const dagIdPrefixPatterns = xcomPatternAlternatives(options.dagIdPrefixPattern, 'DAG identifier prefix pattern');
    const runIdPatterns = xcomPatternAlternatives(options.runIdPattern, 'DAG run identifier pattern');
    const runIdPrefixPatterns = xcomPatternAlternatives(options.runIdPrefixPattern, 'DAG run identifier prefix pattern');
    const partitionKeyPatterns = xcomPatternAlternatives(options.partitionKeyPattern, 'partition key pattern');
    if (options.partitionKey !== undefined) validatePartitionKey(options.partitionKey);
    const partitionKeyPrefixPatterns = xcomPatternAlternatives(
      options.partitionKeyPrefixPattern,
      'partition key prefix pattern',
    );
    const durationBounds = [
      options.durationGte,
      options.durationGt,
      options.durationLte,
      options.durationLt,
    ];
    if (durationBounds.some((value) => value !== undefined && !Number.isFinite(value))) {
      throw new TypeError('duration filters must be finite numbers.');
    }
    if (options.confContains !== undefined && options.confContains !== null && typeof options.confContains !== 'string') {
      throw new TypeError('conf_contains must be a string.');
    }
    if (options.consumingAssetPattern !== undefined && typeof options.consumingAssetPattern !== 'string') {
      throw new TypeError('consuming_asset_pattern must be a string.');
    }

    await this.initialize();
    let filtered = this.db.selectFrom('dag_runs')
      .where(dagSchedulingScopeCondition(scope, 'dag_runs'));
    if (options.visibleTeams !== undefined) {
      filtered = filtered.where(dagTeamVisibilityCondition('dag_runs.dag_id', options.visibleTeams, this.databaseDialect === 'sqlite'));
    }
    if (options.dagIds !== undefined && options.dagIds.length > 0) {
      filtered = filtered.where('dag_id', 'in', [...options.dagIds]);
    }
    if (options.partitionKey !== undefined) filtered = filtered.where('partition_key', '=', options.partitionKey);
    const sqlite = this.databaseDialect === 'sqlite';
    if (options.teams?.length) {
      const team = dagTeamFilterExpression(sqlite);
      filtered = filtered.where(sql<boolean>`exists (
        select 1 from dags as dag left join dag_bundles as bundle on bundle.name = dag.bundle_name
        where dag.dag_id = dag_runs.dag_id and ${team} in (${sql.join(options.teams)})
      )`);
    }
    const tags = [...new Set(options.tags ?? [])];
    if (tags.length > 0) {
      const tagRows = sqlite
        ? sql`json_each(dag.tags_json, '$.value') as tag`
        : sql`jsonb_array_elements_text(cast(dag.tags_json as jsonb) -> 'value') as tag(value)`;
      const matchingTags = options.tagsMatchMode === 'all'
        ? sql<boolean>`(select count(distinct tag.value) from ${tagRows}
            where tag.value in (${sql.join(tags)})) = ${tags.length}`
        : sql<boolean>`exists (select 1 from ${tagRows} where tag.value in (${sql.join(tags)}))`;
      filtered = filtered.where(sql<boolean>`exists (
        select 1 from dags as dag where dag.dag_id = dag_runs.dag_id and ${matchingTags}
      )`);
    }
    for (const [pattern, prefix] of [
      [options.triggeringUserNamePattern, false], [options.triggeringUserNamePrefixPattern, true],
    ] as const) {
      if (pattern !== undefined) {
        filtered = filtered.where(textPatternPredicate(sql<string>`dag_runs.triggering_user_name`, pattern, prefix, sqlite));
      }
    }
    if (options.states !== undefined && options.states.length > 0) {
      const states = options.states.filter((state): state is DagRunState => state !== null);
      const includesNull = states.length !== options.states.length;
      if (states.length === 0) {
        filtered = filtered.where('state', 'is', null);
      } else if (includesNull) {
        filtered = filtered.where((expression) => expression.or([
          expression('state', 'in', states),
          expression('state', 'is', null),
        ]));
      } else {
        filtered = filtered.where('state', 'in', states);
      }
    }
    if (options.runTypes !== undefined && options.runTypes.length > 0) {
      const runTypes = options.runTypes.filter((runType): runType is DagRunType => runType !== null);
      const includesNull = runTypes.length !== options.runTypes.length;
      if (runTypes.length === 0) {
        filtered = filtered.where('run_type', 'is', null);
      } else if (includesNull) {
        filtered = filtered.where((expression) => expression.or([
          expression('run_type', 'in', runTypes),
          expression('run_type', 'is', null),
        ]));
      } else {
        filtered = filtered.where('run_type', 'in', runTypes);
      }
    }
    if (options.bundleVersion !== undefined) {
      filtered = options.bundleVersion === null
        ? filtered.where('bundle_version', 'is', null)
        : filtered.where('bundle_version', '=', options.bundleVersion);
    }
    if (options.dagVersions !== undefined && options.dagVersions.length > 0) {
      const matchingVersionIds = this.db
        .selectFrom('dag_versions')
        .select('id')
        .where('version_number', 'in', [...options.dagVersions]);
      filtered = filtered.where('created_dag_version_id', 'in', matchingVersionIds);
    }

    const applyPattern = (
      column: 'dag_id' | 'run_id' | 'partition_key',
      patterns: readonly string[] | null,
      prefix: boolean,
    ): void => {
      if (patterns === null) {
        return;
      }
      const alternatives = patterns.map((pattern) => {
        let term = pattern.trim();
        if (prefix) {
          term = term.replace(/[^\p{L}\p{N}]+$/u, '');
          if (term.length === 0 || term === '~') {
            return sql<boolean>`1 = 1`;
          }
          return sql<boolean>`substr(lower(${sql.ref(column)}), 1, ${term.length}) = lower(${term})`;
        }
        if (term.length === 0 || term === '~') {
          return sql<boolean>`1 = 1`;
        }
        return sql<boolean>`lower(${sql.ref(column)}) like lower(${`%${term}%`})`;
      });
      filtered = filtered.where((expression) => expression.or(alternatives));
    };
    applyPattern('dag_id', dagIdPatterns, false);
    applyPattern('dag_id', dagIdPrefixPatterns, true);
    applyPattern('run_id', runIdPatterns, false);
    applyPattern('run_id', runIdPrefixPatterns, true);
    applyPattern('partition_key', partitionKeyPatterns, false);
    applyPattern('partition_key', partitionKeyPrefixPatterns, true);

    if (options.consumingAssetPattern) {
      const escapedPattern = `%${options.consumingAssetPattern.replace(/[!%_]/g, '!$&')}%`;
      const assetMatches = sql<boolean>`(
        lower(coalesce(asset.name, '')) like lower(${escapedPattern}) escape '!'
        or lower(asset.uri) like lower(${escapedPattern}) escape '!'
      )`;
      filtered = filtered.where(sql<boolean>`(
        exists (
          select 1
          from asset_event_consumptions as consumption
          inner join asset_events as event on event.event_id = consumption.event_id
          inner join assets as asset on asset.uri = event.asset_uri
          where consumption.dag_id = dag_runs.dag_id
            and consumption.run_id = dag_runs.run_id
            and ${assetMatches}
        )
        or exists (
          select 1
          from asset_partition_run_event_links as consumption
          inner join asset_events as event on event.event_id = consumption.event_id
          inner join assets as asset on asset.uri = event.asset_uri
          where consumption.dag_id = dag_runs.dag_id
            and consumption.run_id = dag_runs.run_id
            and ${assetMatches}
        )
      )`);
    }

    const applyDateRange = (
      column: 'run_after' | 'logical_date' | 'start_date' | 'end_date' | 'partition_date',
      bounds: {
        readonly gte?: Date | undefined;
        readonly gt?: Date | undefined;
        readonly lte?: Date | undefined;
        readonly lt?: Date | undefined;
      },
    ): void => {
      const value = column === 'start_date'
        ? sql<string | null>`case when ${sql.ref('state')} = 'queued' then null else ${sql.ref('start_date')} end`
        : sql.ref(column);
      const usesNullableAirflowRange = options.orderByType === 'get' &&
        (column === 'start_date' || column === 'end_date');
      const evaluationTime = new Date();
      for (const [bound, operator] of [
        [bounds.gte, '>='],
        [bounds.gt, '>'],
        [bounds.lte, '<='],
        [bounds.lt, '<'],
      ] as const) {
        if (bound === undefined) {
          continue;
        }
        if (!(bound instanceof Date) || Number.isNaN(bound.getTime())) {
          throw new TypeError(`${column} filters must be valid dates.`);
        }
        const isoBound = bound.toISOString();
        if (usesNullableAirflowRange) {
          const isLowerBound = operator === '>=' || operator === '>';
          const includesOpenRuns = isLowerBound || bound.getTime() >= evaluationTime.getTime();
          const nullBranch = column === 'start_date'
            ? sql<boolean>`${sql.ref('state')} = 'queued' and ${sql.ref('end_date')} is null`
            : sql<boolean>`${sql.ref('end_date')} is null`;
          filtered = includesOpenRuns
            ? filtered.where(sql<boolean>`(${value} ${sql.raw(operator)} ${isoBound}) or (${nullBranch})`)
            : filtered.where(sql<boolean>`${value} ${sql.raw(operator)} ${isoBound}`);
        } else {
          filtered = filtered.where(sql<boolean>`${value} ${sql.raw(operator)} ${isoBound}`);
        }
      }
    };
    applyDateRange('run_after', {
      gte: options.runAfterGte,
      gt: options.runAfterGt,
      lte: options.runAfterLte,
      lt: options.runAfterLt,
    });
    applyDateRange('logical_date', {
      gte: options.logicalDateGte,
      gt: options.logicalDateGt,
      lte: options.logicalDateLte,
      lt: options.logicalDateLt,
    });
    applyDateRange('start_date', {
      gte: options.startDateGte,
      gt: options.startDateGt,
      lte: options.startDateLte,
      lt: options.startDateLt,
    });
    applyDateRange('end_date', {
      gte: options.endDateGte,
      gt: options.endDateGt,
      lte: options.endDateLte,
      lt: options.endDateLt,
    });
    applyDateRange('partition_date', {
      gte: options.partitionDateGte,
      lt: options.partitionDateLt,
    });
    const updatedAt = sql<string>`coalesce((select max(event.timestamp) from dag_run_events as event where event.dag_id = dag_runs.dag_id and event.run_id = dag_runs.run_id), dag_runs.queued_at)`;
    for (const [bound, operator] of [
      [options.updatedAtGte, '>='],
      [options.updatedAtGt, '>'],
      [options.updatedAtLte, '<='],
      [options.updatedAtLt, '<'],
    ] as const) {
      if (bound === undefined) {
        continue;
      }
      if (!(bound instanceof Date) || Number.isNaN(bound.getTime())) {
        throw new TypeError('updated_at filters must be valid dates.');
      }
      filtered = filtered.where(sql<boolean>`${updatedAt} ${sql.raw(operator)} ${bound.toISOString()}`);
    }

    const duration = this.db.getExecutor().adapter instanceof SqliteAdapter
      ? sql<number>`((julianday(${sql.ref('end_date')}) - julianday(${sql.ref('start_date')})) * 86400)`
      : sql<number>`extract(epoch from (cast(${sql.ref('end_date')} as timestamptz) - cast(${sql.ref('start_date')} as timestamptz)))`;
    for (const [bound, operator] of [
      [options.durationGte, '>='],
      [options.durationGt, '>'],
      [options.durationLte, '<='],
      [options.durationLt, '<'],
    ] as const) {
      if (bound !== undefined) {
        filtered = filtered.where(sql<boolean>`${duration} ${sql.raw(operator)} ${bound}`);
      }
    }
    if (options.confContains !== undefined && options.confContains !== null && options.confContains.length > 0) {
      const conf = sqlite
        ? sql<string>`json_extract(dag_runs.conf_json, '$.value')`
        : sql<string>`cast((cast(dag_runs.conf_json as json) -> 'value') as text)`;
      filtered = filtered.where(sql<boolean>`${conf} like ${'%' + options.confContains + '%'}`);
    }

    const count = cursorMode
      ? await this.db
        .selectFrom(filtered.select(['dag_id', 'run_id']).limit(DAG_RUN_CURSOR_COUNT_LIMIT).as('matching_dag_runs'))
        .select((expression) => expression.fn.countAll().as('count'))
        .executeTakeFirstOrThrow()
      : await filtered
        .select((expression) => expression.fn.countAll().as('count'))
        .executeTakeFirstOrThrow();

    let rowsQuery = filtered;
    const requestedOrders = options.orderBy === undefined || options.orderBy === null
      ? []
      : typeof options.orderBy === 'string'
        ? [options.orderBy]
        : [...options.orderBy];
    if (requestedOrders.length === 0) {
      requestedOrders.push('id');
    }
    if (options.orderByType === 'get' && requestedOrders.length > 10) {
      throw new RangeError('Ordering with more than 10 parameters is not allowed.');
    }
    const sortFields: DagRunSortField[] = [];
    const canUseExtendedFields = options.orderByType === 'get';
    for (const requestedOrder of requestedOrders) {
      const order = requestedOrder.trim();
      const descending = order.startsWith('-');
      const orderField = descending ? order.slice(1) : order;
      if ((orderField === 'duration' || orderField === 'partition_date') && !canUseExtendedFields) {
        throw new RangeError(`order_by ${orderField} is supported on the DAG run GET route.`);
      }
      const canonicalField = orderField === 'dag_run_id' ? 'run_id' : orderField;
      const field = resolveDagRunSortField(canonicalField, descending, updatedAt, duration);
      rowsQuery = rowsQuery.orderBy(field.expression, descending ? 'desc' : 'asc');
      sortFields.push(field);
    }
    if (!sortFields.some((field) => field.name === 'id')) {
      const tieBreakerDescending = sortFields[0]?.descending ?? false;
      const field = resolveDagRunSortField('id', tieBreakerDescending, updatedAt, duration);
      rowsQuery = rowsQuery.orderBy(field.expression, tieBreakerDescending ? 'desc' : 'asc');
      sortFields.push(field);
    }

    let cursorValues: readonly (string | number | null)[] | null = null;
    let isBackward = false;
    if (cursorMode && options.cursor !== '') {
      isBackward = options.cursor!.startsWith('~');
      const token = isBackward ? options.cursor!.slice(1) : options.cursor!;
      cursorValues = decodeDagRunCursor(token, sortFields);
      rowsQuery = rowsQuery.where(dagRunCursorPredicate(
        sortFields,
        cursorValues,
        isBackward,
        !(this.db.getExecutor().adapter instanceof SqliteAdapter),
      ));
      if (isBackward) {
        rowsQuery = rowsQuery.clearOrderBy();
        for (const field of sortFields) {
          rowsQuery = rowsQuery.orderBy(field.expression, field.descending ? 'asc' : 'desc');
        }
      }
    }

    const rows = await rowsQuery
      .selectAll()
      .select([updatedAt.as('__cursor_updated_at'), duration.as('__cursor_duration')])
      .limit(cursorMode ? pageLimit + 1 : pageLimit)
      .offset(cursorMode ? 0 : pageOffset)
      .execute();
    const hasMore = cursorMode && rows.length > pageLimit;
    const pageRows = hasMore ? rows.slice(0, pageLimit) : rows;
    if (isBackward) {
      pageRows.reverse();
    }
    const nextCursor = cursorMode && pageRows.length > 0 && (isBackward || hasMore)
      ? encodeDagRunCursor(pageRows.at(-1)!, sortFields)
      : null;
    const previousCursor = cursorMode && pageRows.length > 0 && (isBackward ? hasMore : Boolean(options.cursor))
      ? `~${encodeDagRunCursor(pageRows[0]!, sortFields)}`
      : null;
    const page = metadataPage(pageRows.map((row) => mapDagRunRecord(row)), Number(count.count));
    return Object.freeze({
      ...page,
      totalEntriesLimit: cursorMode ? DAG_RUN_CURSOR_COUNT_LIMIT : null,
      nextCursor,
      previousCursor,
    });
  }

  async listReadyDagRunRecords(
    now = new Date(),
    options: MetadataPageOptions = {},
    scope?: DagRunSchedulingScope,
  ): Promise<MetadataPage<DagRunRecord>> {
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Scheduler time must be a valid Date.');
    }
    const { limit, offset } = normalizePageOptions(options);
    await this.initialize();
    const nowIso = now.toISOString();
    const eligibleBackfill = sql<boolean>`(
      dag_runs.backfill_id is null
      or exists (
        select 1
        from backfills
        where backfills.id = dag_runs.backfill_id
          and backfills.state = 'active'
          and backfills.is_paused = 0
          and backfills.max_active_runs > (
            select count(*)
            from dag_runs as active_backfill_runs
            where active_backfill_runs.backfill_id = dag_runs.backfill_id
              and active_backfill_runs.state = 'running'
          )
      )
    )`;
    const count = await this.db
      .selectFrom('dag_runs')
      .leftJoin('backfills', 'backfills.id', 'dag_runs.backfill_id')
      .select((expression) => expression.fn.countAll().as('count'))
      .where('dag_runs.state', '=', 'queued')
      .where(dagSchedulingScopeCondition(scope, 'dag_runs'))
      .where(dagRunExecutionSchedulingCondition('dag_runs'))
      .where('dag_runs.run_after', '<=', nowIso)
      .where(eligibleBackfill)
      .executeTakeFirstOrThrow();
    const rows = await this.db
      .selectFrom('dag_runs')
      .leftJoin('backfills', 'backfills.id', 'dag_runs.backfill_id')
      .selectAll('dag_runs')
      .where('dag_runs.state', '=', 'queued')
      .where(dagSchedulingScopeCondition(scope, 'dag_runs'))
      .where(dagRunExecutionSchedulingCondition('dag_runs'))
      .where('dag_runs.run_after', '<=', nowIso)
      .where(eligibleBackfill)
      .orderBy('dag_runs.queued_at')
      .orderBy(sql<number>`case when backfills.run_backwards = 1 then 0 else 1 end`)
      .orderBy(sql<string>`case when backfills.run_backwards = 1 then dag_runs.run_after end`, 'desc')
      .orderBy(sql<string>`case when backfills.run_backwards = 0 then dag_runs.run_after end`)
      .orderBy('dag_runs.id')
      .limit(limit)
      .offset(offset)
      .execute();
    return metadataPage(rows.map(mapDagRunRecord), Number(count.count));
  }

  async getLastAutomatedDagRun(
    dagId: string, partitioned = false, timetable: Timetable | null = null,
  ): Promise<DagRunRecord | null> {
    await this.initialize();
    const row = await selectLastAutomatedRun(this.db, dagId, partitioned, timetable);
    return row === undefined ? null : mapDagRunRecord(row);
  }

  async getTaskInstance(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex = -1,
    regionId: string | null = null,
    regionIndex: number | null = null,
    includeArchived = false,
  ): Promise<TaskInstance | null> {
    await this.initialize();
    let query = this.db
      .selectFrom('task_instances')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex);
    if (!includeArchived) query = query.where('is_current', '=', 1);
    const row = await query.executeTakeFirst();
    return row === undefined ? null : mapTaskInstance(row);
  }

  async getHITLDetail(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex = -1,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<HITLDetailRecord | null> {
    await this.initialize();
    const row = await this.db
      .selectFrom('hitl_details')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .orderBy('try_number', 'desc')
      .orderBy('request_index', 'desc')
      .executeTakeFirst();
    return row === undefined ? null : mapHITLDetail(row);
  }

  async getHITLDetailForTry(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    tryNumber: number,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<HITLDetailRecord | null> {
    await this.initialize();
    const row = await this.db
      .selectFrom('hitl_details')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .where('try_number', '=', tryNumber)
      .orderBy('request_index', 'desc')
      .executeTakeFirst();
    return row === undefined ? null : mapHITLDetail(row);
  }

  async listHITLDetails(
    dagId: string,
    runId: string,
    options: HITLDetailListOptions = {},
  ): Promise<Readonly<{ items: readonly HITLDetailRecord[]; totalEntries: number }>> {
    if (options.regionId != null) validateNonEmptyString(options.regionId, 'Region ID', 250);
    if (options.regionIndex != null &&
        (!Number.isSafeInteger(options.regionIndex) || options.regionIndex < -1)) {
      throw new RangeError('region_index must be a safe integer greater than or equal to -1.');
    }
    if (options.regionIndex != null && options.regionId == null) {
      throw new TypeError('region_index requires region_id.');
    }
    const page = normalizePageOptions(options);
    const sqlite = this.databaseDialect === 'sqlite';
    const respondent = (field: 'id' | 'name') => sqlite
      ? sql<string>`json_extract(hitl_details.responded_by_json, ${'$.value.' + field})`
      : sql<string>`(cast(hitl_details.responded_by_json as jsonb) -> 'value' ->> ${field})`;
    const separator = sqlite
      ? sql<number>`instr(hitl_details.task_id, ${'\u001f'})`
      : sql<number>`strpos(hitl_details.task_id, ${'\u001f'})`;
    const taskId = sql<string>`case when ${separator} > 0
      then substr(hitl_details.task_id, 1, ${separator} - 1) else hitl_details.task_id end`;
    await this.initialize();
    let query = this.db.selectFrom('hitl_details').selectAll()
      .where(currentTaskRecordCondition('hitl_details'));
    if (dagId !== '~') query = query.where('dag_id', '=', dagId);
    if (runId !== '~') query = query.where('run_id', '=', runId);
    if (options.taskId !== undefined) query = query.where(taskId, '=', options.taskId);
    if (options.mapIndex !== undefined) query = query.where('map_index', '=', options.mapIndex);
    if (options.regionId !== undefined) {
      query = options.regionId === null ? query.where('region_id', 'is', null)
        : query.where('region_id', '=', options.regionId);
    }
    if (options.regionIndex !== undefined) {
      query = options.regionIndex === null ? query.where('region_index', 'is', null)
        : query.where('region_index', '=', options.regionIndex);
    }
    if (options.responseReceived !== undefined) {
      query = query.where('responded_at', options.responseReceived ? 'is not' : 'is', null);
    }
    for (const [column, pattern, prefix] of [
      [sql<string>`hitl_details.dag_id`, options.dagIdPattern, false],
      [sql<string>`hitl_details.dag_id`, options.dagIdPrefixPattern, true],
      [taskId, options.taskIdPattern, false],
      [taskId, options.taskIdPrefixPattern, true],
      [sql<string>`hitl_details.subject`, options.subjectSearch, false],
      [sql<string>`hitl_details.body`, options.bodySearch, false],
    ] as const) {
      if (pattern !== undefined) query = query.where(textPatternPredicate(column, pattern, prefix, sqlite));
    }
    if (options.states?.length) {
      query = query.where(sql<boolean>`exists (
        select 1 from task_instances as ti where ti.dag_id = hitl_details.dag_id
          and ti.run_id = hitl_details.run_id and ti.task_id = hitl_details.task_id
          and ti.map_index = hitl_details.map_index and ti.is_current = 1
          and ti.state in (${sql.join(options.states)})
      )`);
    }
    if (options.teams?.length) {
      const team = dagTeamFilterExpression(sqlite);
      query = query.where(sql<boolean>`exists (
        select 1 from dags as dag left join dag_bundles as bundle on bundle.name = dag.bundle_name
        where dag.dag_id = hitl_details.dag_id and ${team} in (${sql.join(options.teams)})
      )`);
    }
    if (options.respondedByUserIds?.length) {
      query = query.where(sql<boolean>`${respondent('id')} in (${sql.join(options.respondedByUserIds)})`);
    }
    if (options.respondedByUserNames?.length) {
      query = query.where(sql<boolean>`${respondent('name')} in (${sql.join(options.respondedByUserNames)})`);
    }
    for (const [value, operator] of [
      [options.createdAtGte, '>='], [options.createdAtGt, '>'],
      [options.createdAtLte, '<='], [options.createdAtLt, '<'],
    ] as const) {
      if (value !== undefined) query = query.where('created_at', operator, value.toISOString());
    }
    const columns: Readonly<Record<string, Expression<unknown>>> = {
      ti_id: sql`hitl_details.task_instance_id`,
      subject: sql`hitl_details.subject`,
      responded_at: sql`hitl_details.responded_at`,
      created_at: sql`hitl_details.created_at`,
      responded_by_user_id: respondent('id'),
      responded_by_user_name: respondent('name'),
    };
    const orderBy = options.orderBy ?? ['ti_id'];
    if (orderBy.length === 0 || orderBy.length > 10 || orderBy.some((field) =>
      typeof field !== 'string' || !Object.hasOwn(columns, field.replace(/^-/, '')))) {
      throw new RangeError('HITL order_by contains an unsupported field.');
    }
    const count = await query.clearSelect().select((expression) => expression.fn.countAll().as('count'))
      .executeTakeFirstOrThrow();
    let ordered = query;
    for (const field of orderBy) {
      ordered = ordered.orderBy(columns[field.replace(/^-/, '')]!, field.startsWith('-') ? 'desc' : 'asc');
    }
    const rows = await ordered.orderBy('task_instance_id').orderBy('request_index')
      .limit(page.limit).offset(page.offset).execute();
    return Object.freeze({ items: Object.freeze(rows.map(mapHITLDetail)), totalEntries: Number(count.count) });
  }

  async getHITLTaskInstanceAttempts(
    details: readonly HITLDetailRecord[],
  ): Promise<readonly TaskInstance[]> {
    await this.initialize();
    const instances: TaskInstance[] = [];
    for (let offset = 0; offset < details.length; offset += 100) {
      const chunk = details.slice(offset, offset + 100);
      const rows = await this.db.selectFrom('task_instance_attempts').selectAll()
        .where((expression) => expression.or(chunk.map((detail) => expression.and([
          expression('dag_id', '=', detail.dagId), expression('run_id', '=', detail.runId),
          expression('task_id', '=', encodeStoredTaskId(detail.taskId, detail.regionId, detail.regionIndex)),
          expression('map_index', '=', detail.mapIndex), expression('try_number', '=', detail.tryNumber),
        ])))).execute();
      instances.push(...rows.map(mapTaskInstanceAttempt));
    }
    return Object.freeze(instances);
  }

  async submitHITLResponse(input: HITLResponseInput): Promise<HITLDetailRecord> {
    validateNonEmptyString(input.dagId, 'DAG identifier', 250);
    validateNonEmptyString(input.runId, 'DAG run identifier', 250);
    validateNonEmptyString(input.taskId, 'Task identifier', 250);
    if (!Number.isSafeInteger(input.mapIndex) || input.mapIndex < -1) {
      throw new RangeError('HITL map index must be a safe integer greater than or equal to -1.');
    }
    if (!Array.isArray(input.chosenOptions) || input.chosenOptions.length === 0 ||
        input.chosenOptions.some((value) => typeof value !== 'string')) {
      throw new TypeError('chosenOptions must contain at least one string.');
    }
    const paramsInput = cloneJsonRecord(input.paramsInput, 'HITL params_input');
    const reservedParamPath = findHITLReservedSerializationKey(paramsInput);
    if (reservedParamPath !== null) {
      throw new TypeError(`${reservedParamPath} contains a reserved serialization key.`);
    }
    const respondedAt = input.respondedAt ?? new Date();
    if (Number.isNaN(respondedAt.getTime())) {
      throw new TypeError('HITL response time must be a valid date.');
    }
    if (!input.respondedByUser.id || !input.respondedByUser.name) {
      throw new TypeError('HITL respondent must include a non-empty id and name.');
    }
    const storageTaskId = encodeStoredTaskId(input.taskId, input.regionId ?? null, input.regionIndex ?? null);
    await this.initialize();
    return this.db.transaction().execute(async (transaction) => {
      const row = await transaction
        .selectFrom('hitl_details')
        .selectAll()
        .where('dag_id', '=', input.dagId)
        .where('run_id', '=', input.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', input.mapIndex)
        .orderBy('try_number', 'desc')
        .orderBy('request_index', 'desc')
        .executeTakeFirst();
      if (row === undefined) {
        throw new HITLDetailConflictError('No HITL request is waiting for a response.');
      }
      const detail = mapHITLDetail(row);
      if (input.requestCreatedAt !== undefined && input.requestCreatedAt !== null &&
          (!Number.isFinite(input.requestCreatedAt.getTime()) ||
            input.requestCreatedAt.getTime() !== detail.createdAt.getTime())) {
        throw new HITLDetailConflictError('The HITL request was replaced after it was read.');
      }
      if (detail.respondedAt !== null || detail.timedOut) {
        throw new HITLDetailConflictError('The HITL request already has a response.');
      }
      if (detail.options.length === 0 || input.chosenOptions.some((option) => !detail.options.includes(option))) {
        throw new TypeError('chosenOptions must be selected from the request options.');
      }
      if (!detail.multiple && input.chosenOptions.length !== 1) {
        throw new TypeError('A single-choice HITL request accepts exactly one chosen option.');
      }
      validateHITLParamsInput(detail.params, paramsInput);
      const taskInstance = await transaction
        .selectFrom('task_instances').where('is_current', '=', 1)
        .select(['state', 'try_number'])
        .where('dag_id', '=', input.dagId)
        .where('run_id', '=', input.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', input.mapIndex)
        .executeTakeFirst();
      if (taskInstance === undefined || taskInstance.state !== 'awaiting_input' ||
          taskInstance.try_number !== detail.tryNumber) {
        throw new HITLDetailConflictError();
      }
      const updated = await transaction
        .updateTable('hitl_details')
        .set({
          responded_at: respondedAt.toISOString(),
          responded_by_json: serializeJson(input.respondedByUser, 'HITL respondent'),
          chosen_options_json: serializeJson(input.chosenOptions, 'HITL chosen options'),
          params_input_json: serializeJson(paramsInput, 'HITL params_input'),
          timed_out: 0,
        })
        .where('dag_id', '=', input.dagId)
        .where('run_id', '=', input.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', input.mapIndex)
        .where('try_number', '=', detail.tryNumber)
        .where('request_index', '=', detail.requestIndex)
        .where('responded_at', 'is', null)
        .where('timed_out', '=', 0)
        .executeTakeFirst();
      if (updated.numUpdatedRows === 0n) {
        throw new HITLDetailConflictError('The HITL request already has a response.');
      }
      const trigger = await transaction
        .selectFrom('task_triggers')
        .selectAll()
        .where('dag_id', '=', input.dagId)
        .where('run_id', '=', input.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', input.mapIndex)
        .where('trigger_type', '=', 'airflow_typescript.hitl_wait')
        .where('state', 'in', ['waiting', 'running'])
        .executeTakeFirst();
      if (trigger === undefined) {
        throw new HITLDetailConflictError();
      }
      const triggerArgs = parseTaskTriggerArguments(trigger.args_json);
      if (triggerArgs.requestIndex !== detail.requestIndex) {
        throw new HITLDetailConflictError('The active HITL request changed after it was read.');
      }
      const responses = await listHITLResumeResponses(transaction, {
        dagId: input.dagId,
        runId: input.runId,
        taskId: storageTaskId,
        mapIndex: input.mapIndex,
        tryNumber: detail.tryNumber,
      });
      const resumeEvent: HITLResumeEvent = { kind: 'hitl_resume', responses };
      const fired = await transaction
        .updateTable('task_triggers')
        .set({
          state: 'fired',
          event_json: serializeJson(resumeEvent, 'HITL resume event'),
          error_json: null,
          lease_owner: null,
          lease_expires_at: null,
        })
        .where('trigger_id', '=', trigger.trigger_id)
        .where('state', 'in', ['waiting', 'running'])
        .executeTakeFirst();
      if (fired.numUpdatedRows === 0n) {
        throw new HITLDetailConflictError();
      }
      const updatedRow = await transaction
        .selectFrom('hitl_details')
        .selectAll()
        .where('dag_id', '=', input.dagId)
        .where('run_id', '=', input.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', input.mapIndex)
        .where('try_number', '=', detail.tryNumber)
        .where('request_index', '=', detail.requestIndex)
        .executeTakeFirstOrThrow();
      return mapHITLDetail(updatedRow);
    });
  }

  async hasTaskInstance(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number | null = -1,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<boolean> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    validateNonEmptyString(taskId, 'Task identifier', 250);
    if (mapIndex !== null && (!Number.isSafeInteger(mapIndex) || mapIndex < -1)) {
      throw new RangeError('Task instance map index must be a safe integer greater than or equal to -1.');
    }
    await this.initialize();
    let query = this.db
      .selectFrom('task_instances').where('is_current', '=', 1)
      .select('task_id')
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex));
    if (mapIndex !== null) {
      query = query.where('map_index', '=', mapIndex);
    }
    return (await query.limit(1).executeTakeFirst()) !== undefined;
  }

  async getTaskInstanceAttempts(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex = -1,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<readonly TaskInstance[]> {
    await this.initialize();
    const rows = await this.db
      .selectFrom('task_instance_attempts')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .orderBy('try_number')
      .execute();
    return Object.freeze(rows.map(mapTaskInstanceAttempt));
  }

  async getTaskInstanceAttempt(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    tryNumber: number,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<TaskInstance | null> {
    if (!Number.isSafeInteger(tryNumber) || tryNumber < 0) {
      throw new RangeError('Task try number must be a non-negative integer.');
    }
    await this.initialize();
    const row = await this.db
      .selectFrom('task_instance_attempts')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .where('try_number', '=', tryNumber)
      .executeTakeFirst();
    return row === undefined ? null : mapTaskInstanceAttempt(row);
  }

  async appendTaskInstanceLog(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    tryNumber: number,
    stream: TaskInstanceLogStream,
    content: string,
    createdAt = new Date(),
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<void> {
    validateTaskInstanceLog(dagId, runId, taskId, mapIndex, tryNumber, stream, content, createdAt);
    await this.initialize();
    await insertTaskInstanceLog(
      this.db, dagId, runId, encodeStoredTaskId(taskId, regionId, regionIndex), mapIndex, tryNumber, stream, content, createdAt,
    );
  }

  async appendTaskWorkloadLog(
    workloadId: string,
    workerId: string,
    stream: TaskInstanceLogStream,
    content: string,
    createdAt = new Date(),
  ): Promise<boolean> {
    validateNonEmptyString(workloadId, 'Task workload identifier', 250);
    validateNonEmptyString(workerId, 'Task workload worker identifier', 250);
    validateTaskLogContent(stream, content, createdAt);
    await this.initialize();
    const timestamp = createdAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      const workload = await transaction
        .selectFrom('task_workloads')
        .select(['dag_id', 'run_id', 'task_id', 'map_index', 'try_number'])
        .where('workload_id', '=', workloadId)
        .where('state', '=', 'running')
        .where('worker_id', '=', workerId)
        .where('lease_expires_at', '>', timestamp)
        .executeTakeFirst();
      if (workload === undefined) {
        return false;
      }
      await insertTaskInstanceLog(
        transaction,
        workload.dag_id,
        workload.run_id,
        workload.task_id,
        workload.map_index,
        workload.try_number,
        stream,
        content,
        createdAt,
      );
      return true;
    });
  }

  async listTaskInstanceLogRecords(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex: number,
    tryNumber: number,
    afterLogId = 0,
    limit = 100,
    fullContent = false,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<TaskInstanceLogPage> {
    if (!Number.isSafeInteger(tryNumber) || tryNumber < 0) {
      throw new RangeError('Task try number must be a non-negative integer.');
    }
    if (!Number.isSafeInteger(afterLogId) || afterLogId < 0) {
      throw new RangeError('Task log cursor must be a non-negative integer.');
    }
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1000) {
      throw new RangeError('Task log page size must be an integer from 1 through 1000.');
    }
    await this.initialize();
    const query = this.db
      .selectFrom('task_instance_logs')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .where('try_number', '=', tryNumber)
      .where('log_id', '>', afterLogId)
      .orderBy('log_id');
    const rows = fullContent ? await query.execute() : await query.limit(limit + 1).execute();
    const hasMore = !fullContent && rows.length > limit;
    const items = rows.slice(0, fullContent ? undefined : limit).map((row) => Object.freeze({
      logId: row.log_id,
      stream: row.stream,
      content: row.content,
      createdAt: new Date(row.created_at),
    }));
    return Object.freeze({
      items: Object.freeze(items),
      nextCursor: hasMore ? String(items.at(-1)?.logId ?? afterLogId) : null,
    });
  }


  async listTaskInstancesPage(
    dagId: string,
    runId: string,
    options: MetadataPageOptions = {},
  ): Promise<MetadataPage<TaskInstance>> {
    const { limit, offset } = normalizePageOptions(options);
    await this.initialize();
    const count = await this.db
      .selectFrom('task_instances').where('is_current', '=', 1)
      .select((expression) => expression.fn.countAll().as('count'))
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .executeTakeFirstOrThrow();
    const rows = await this.db
      .selectFrom('task_instances').where('is_current', '=', 1)
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .orderBy('task_id')
      .orderBy('map_index')
      .limit(limit)
      .offset(offset)
      .execute();
    return metadataPage(rows.map((row) => mapTaskInstance(row)), Number(count.count));
  }

  async listTaskInstancesBatch(options: TaskInstanceBatchListOptions = {}): Promise<readonly TaskInstance[]> {
    const query = await this.#taskInstancesBatchQuery(options);
    if (query === null) return Object.freeze([]);
    const rows = await query.execute();
    return Object.freeze(rows.map((row) => mapTaskInstance(row)));
  }

  async countTaskInstancesBatch(options: TaskInstanceBatchListOptions = {}): Promise<number> {
    const query = await this.#taskInstancesBatchQuery(options);
    if (query === null) return 0;
    const row = await query.clearSelect().select((expression) => expression.fn.countAll().as('count'))
      .executeTakeFirstOrThrow();
    return Number(row.count);
  }

  async visitTaskInstanceSummariesBatch(
    options: TaskInstanceBatchListOptions,
    visit: (instance: TaskInstance) => void,
  ): Promise<void> {
    const query = await this.#taskInstancesBatchQuery(options);
    if (query === null) return;
    if (this.#sqliteDialect !== undefined) {
      // Visit synchronously so the SQLite snapshot closes before other writes can run.
      await this.#sqliteDialect.visitRows<Selectable<MetadataDatabase['task_instances']>>(
        query.compile(), (row) => visit(mapTaskInstanceSummary(row)),
      );
      return;
    }
    if (this.databaseDialect === 'sqlite') {
      for (const row of await query.execute()) visit(mapTaskInstanceSummary(row));
      return;
    }
    for await (const row of query.stream(256)) {
      visit(mapTaskInstanceSummary(row));
    }
  }

  async #taskInstancesBatchQuery(options: TaskInstanceBatchListOptions) {
    for (const values of [
      options.dagIds,
      options.dagRunIds,
      options.taskIds,
      options.states,
      options.pools,
      options.queues,
      options.executors,
    ]) {
      if (values !== undefined && values.length === 0) {
        return null;
      }
    }
    await this.initialize();
    let query = this.db
      .selectFrom('task_instances as ti').where('ti.is_current', '=', 1)
      .innerJoin('dag_runs as dr', (join) => join
        .onRef('dr.dag_id', '=', 'ti.dag_id')
        .onRef('dr.run_id', '=', 'ti.run_id'))
      .selectAll('ti');
    if (options.visibleTeams !== undefined) {
      query = query.where(dagTeamVisibilityCondition('ti.dag_id', options.visibleTeams, this.databaseDialect === 'sqlite'));
    }
    const sqlite = this.databaseDialect === 'sqlite';
    // Large filters use a single parameter to stay within SQL limits.
    const textValues = (column: string, values: readonly string[]) => {
      const encoded = JSON.stringify([...new Set(values)]);
      const entries = sqlite ? sql`select value from json_each(${encoded})`
        : sql`select jsonb_array_elements_text(cast(${encoded} as jsonb))`;
      return sql<boolean>`${sql.ref(column)} in (${entries})`;
    };
    if (options.dagIds !== undefined) {
      query = options.dagIds.length > 100 ? query.where(textValues('ti.dag_id', options.dagIds))
        : query.where('ti.dag_id', 'in', options.dagIds);
    }
    if (options.dagRunIds !== undefined) {
      query = options.dagRunIds.length > 100 ? query.where(textValues('ti.run_id', options.dagRunIds))
        : query.where('ti.run_id', 'in', options.dagRunIds);
    }
    if (options.taskIds !== undefined) {
      const taskIds = options.taskIds;
      if (taskIds.length > 100) {
        const separator = sqlite ? sql<number>`instr(ti.task_id, ${'\u001f'})` : sql<number>`strpos(ti.task_id, ${'\u001f'})`;
        const taskId = sql<string>`case when ${separator} > 0 then substr(ti.task_id, 1, ${separator} - 1) else ti.task_id end`;
        const encoded = JSON.stringify([...new Set(taskIds)]);
        const entries = sqlite ? sql`select value from json_each(${encoded})`
          : sql`select jsonb_array_elements_text(cast(${encoded} as jsonb))`;
        if (taskIds.some((id) => id.includes('\u001f'))) {
          const requested = sqlite ? sql`json_each(${encoded}) as wanted`
            : sql`jsonb_array_elements_text(cast(${encoded} as jsonb)) as wanted(value)`;
          query = query.where(sql<boolean>`exists (
            select 1 from ${requested} where ti.task_id = wanted.value
              or substr(ti.task_id, 1, length(wanted.value) + 1) = wanted.value || ${'\u001f'}
          )`);
        } else {
          query = query.where(sql<boolean>`(${taskId} in (${entries}) or ti.task_id in (${entries}))`);
        }
      } else {
        query = query.where((expression) => expression.or(taskIds.flatMap((taskId) => [
          expression('ti.task_id', '=', taskId),
          sql<boolean>`substr(${sql.ref('ti.task_id')}, 1, ${[...taskId].length + 1}) = ${taskId + '\u001f'}`,
        ])));
      }
    }
    if (options.states !== undefined) {
      const states = options.states.map((state) => state === null ? 'none' : state as TaskState);
      query = states.length > 100 ? query.where(textValues('ti.state', states)) : query.where('ti.state', 'in', states);
    }
    if (options.runAfterGte !== undefined) query = query.where('dr.run_after', '>=', options.runAfterGte.toISOString());
    if (options.runAfterGt !== undefined) query = query.where('dr.run_after', '>', options.runAfterGt.toISOString());
    if (options.runAfterLte !== undefined) query = query.where('dr.run_after', '<=', options.runAfterLte.toISOString());
    if (options.runAfterLt !== undefined) query = query.where('dr.run_after', '<', options.runAfterLt.toISOString());
    if (options.logicalDateGte !== undefined) query = query.where('dr.logical_date', '>=', options.logicalDateGte.toISOString());
    if (options.logicalDateGt !== undefined) query = query.where('dr.logical_date', '>', options.logicalDateGt.toISOString());
    if (options.logicalDateLte !== undefined) query = query.where('dr.logical_date', '<=', options.logicalDateLte.toISOString());
    if (options.logicalDateLt !== undefined) query = query.where('dr.logical_date', '<', options.logicalDateLt.toISOString());
    if (options.startDateGte !== undefined) query = query.where('ti.start_date', '>=', options.startDateGte.toISOString());
    if (options.startDateGt !== undefined) query = query.where('ti.start_date', '>', options.startDateGt.toISOString());
    if (options.startDateLte !== undefined) query = query.where('ti.start_date', '<=', options.startDateLte.toISOString());
    if (options.startDateLt !== undefined) query = query.where('ti.start_date', '<', options.startDateLt.toISOString());
    if (options.endDateGte !== undefined) query = query.where('ti.end_date', '>=', options.endDateGte.toISOString());
    if (options.endDateGt !== undefined) query = query.where('ti.end_date', '>', options.endDateGt.toISOString());
    if (options.endDateLte !== undefined) query = query.where('ti.end_date', '<=', options.endDateLte.toISOString());
    if (options.endDateLt !== undefined) query = query.where('ti.end_date', '<', options.endDateLt.toISOString());
    const duration = sql<number>`${sql.ref('ti.duration_ms')} / 1000.0`;
    if (options.durationGte !== undefined) query = query.where(duration, '>=', options.durationGte);
    if (options.durationGt !== undefined) query = query.where(duration, '>', options.durationGt);
    if (options.durationLte !== undefined) query = query.where(duration, '<=', options.durationLte);
    if (options.durationLt !== undefined) query = query.where(duration, '<', options.durationLt);
    if (options.pools !== undefined) query = options.pools.length > 100 ? query.where(textValues('ti.pool_name', options.pools))
      : query.where('ti.pool_name', 'in', options.pools);
    if (options.queues !== undefined) query = options.queues.length > 100 ? query.where(textValues('ti.queue', options.queues))
      : query.where('ti.queue', 'in', options.queues);
    if (options.executors !== undefined) query = options.executors.length > 100 ? query.where(textValues('ti.executor', options.executors))
      : query.where('ti.executor', 'in', options.executors);
    return query;
  }

  async listTaskInstancesForTask(
    dagId: string,
    runId: string,
    taskId: string,
  ): Promise<readonly TaskInstance[]> {
    await this.initialize();
    const loopTaskPrefix = taskId + '\u001f';
    const loopTaskPattern = loopTaskPrefix.replace(/[!%_]/gu, (character) => `!${character}`) + '%';
    const rows = await this.db
      .selectFrom('task_instances').where('is_current', '=', 1)
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where((expression) => expression.or([
        expression('task_id', '=', taskId),
        sql<boolean>`task_id like ${loopTaskPattern} escape '!'`,
      ]))
      .orderBy('map_index')
      .execute();
    return Object.freeze(rows.map(mapTaskInstance).filter((instance) => instance.taskId === taskId));
  }

  async listTaskInstanceStatesForTasks(
    dagId: string, runId: string, taskIds: readonly string[],
  ): Promise<readonly { readonly taskId: string; readonly state: TaskState }[]> {
    await this.initialize();
    const ids = [...new Set(taskIds)];
    const states: { readonly taskId: string; readonly state: TaskState }[] = [];
    for (let offset = 0; offset < ids.length; offset += 100) {
      const batch = ids.slice(offset, offset + 100);
      const requested = new Set(batch);
      const prefixes = batch.map((id) => `${id}\u001f`.replace(/[!%_]/gu, (character) => `!${character}`) + '%');
      const rows = await this.db.selectFrom('task_instances')
        .select(['task_id', 'state'])
        .where('is_current', '=', 1).where('dag_id', '=', dagId).where('run_id', '=', runId)
        .where((expression) => expression.or([
          expression('task_id', 'in', batch),
          ...prefixes.map((prefix) => sql<boolean>`task_id like ${prefix} escape '!'`),
        ]))
        .groupBy(['task_id', 'state']).execute();
      for (const row of rows) {
        const { taskId } = decodeStoredTaskId(row.task_id);
        if (requested.has(taskId)) states.push(Object.freeze({ taskId, state: row.state }));
      }
    }
    return Object.freeze(states);
  }

  async listActiveTaskInstancesForTask(dagId: string, taskId: string): Promise<readonly TaskInstance[]> {
    await this.initialize();
    const prefix = taskId + '\u001f';
    const rows = await this.db
      .selectFrom('task_instances').where('is_current', '=', 1)
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('state', 'in', ['running', 'deferred', 'awaiting_input'])
      .where((expression) => expression.or([
        expression('task_id', '=', taskId),
        sql<boolean>`substr(task_id, 1, length(cast(${prefix} as text))) = ${prefix}`,
      ]))
      .execute();
    return Object.freeze(rows.map(mapTaskInstance).filter((instance) => instance.taskId === taskId));
  }

  async listDagRuns(dagId: string, limit = 100): Promise<readonly DagRun[]> {
    validateLimit(limit);
    await this.initialize();
    const rows = await this.db
      .selectFrom('dag_runs')
      .selectAll()
      .where('dag_id', '=', dagId)
      .orderBy('run_after', 'desc')
      .limit(limit)
      .execute();
    return Object.freeze(rows.map((row) => mapDagRun(row)));
  }

  async listTaskInstances(dagId: string, runId: string): Promise<readonly TaskInstance[]> {
    await this.initialize();
    const rows = await this.db
      .selectFrom('task_instances').where('is_current', '=', 1)
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .orderBy('task_id')
      .orderBy('map_index')
      .execute();
    return Object.freeze(rows.map((row) => mapTaskInstance(row)));
  }

  async getExternalTaskStates(input: ExternalTaskStateQuery): Promise<ExternalTaskStateSnapshot> {
    const query = normalizeExternalTaskStateQuery(input);
    await this.initialize();
    const hasTarget = query.taskIds !== undefined || query.taskGroupId !== undefined;
    const dag = hasTarget
      ? await this.db.selectFrom('dags').select('definition_json').where('dag_id', '=', query.dagId).executeTakeFirst()
      : await this.db.selectFrom('dags').select('dag_id').where('dag_id', '=', query.dagId).executeTakeFirst();
    if (dag === undefined) return { dagExists: false, missingTargets: [], runs: [] };
    const definition = 'definition_json' in dag ? parseJson<DAGDefinition>(dag.definition_json, 'DAG definition') : null;
    const currentTaskIds = new Set((definition?.tasks ?? []).map((task) => task.taskId));
    const currentGroups = new Set((definition?.taskGroups ?? []).map((group) => group.groupId));
    const missingTargets = query.taskGroupId === undefined
      ? (query.taskIds ?? []).filter((id) => !currentTaskIds.has(id))
      : currentGroups.has(query.taskGroupId) ? [] : [query.taskGroupId];
    const rows = await this.db.selectFrom('dag_runs')
      .select(['run_id', 'logical_date', 'state', 'created_dag_version_id', 'execution_dag_version_id'])
      .where('dag_id', '=', query.dagId)
      .where('logical_date', 'in', query.logicalDates)
      .orderBy('logical_date').orderBy('run_id').execute();
    if (rows.length === 0) return { dagExists: true, missingTargets, runs: [] };

    const definitions = new Map<string, DAGDefinition>();
    if (query.taskGroupId !== undefined) {
      const versionIds = [...new Set(rows.flatMap((row) => {
        const id = row.execution_dag_version_id ?? row.created_dag_version_id;
        return id === null ? [] : [id];
      }))];
      for (let offset = 0; offset < versionIds.length; offset += 200) {
        const versions = await this.db.selectFrom('dag_versions').select(['id', 'version_data_json'])
          .where('dag_id', '=', query.dagId).where('id', 'in', versionIds.slice(offset, offset + 200)).execute();
        for (const version of versions) {
          definitions.set(version.id, parseJson<DAGDefinition>(version.version_data_json, 'DAG version data'));
        }
      }
    }
    const runs: ExternalTaskStateRun[] = rows.map((row) => {
      const versionId = row.execution_dag_version_id ?? row.created_dag_version_id;
      const runDefinition = versionId === null ? definition : definitions.get(versionId) ?? definition;
      const targetTaskIds = query.taskGroupId === undefined
        ? query.taskIds ?? [] : runDefinition === null ? [] : externalGroupTaskIds(runDefinition, query.taskGroupId);
      return { runId: row.run_id, logicalDate: row.logical_date!, state: row.state, targetTaskIds, tasks: [] };
    });
    const targets = new Set(runs.flatMap((run) => run.targetTaskIds));
    if (targets.size === 0) return { dagExists: true, missingTargets, runs };
    const tasksByRun = new Map<string, ExternalTaskStateRun['tasks'][number][]>();
    const taskIds = [...targets];
    const separator = this.databaseDialect === 'sqlite'
      ? sql<number>`instr(task_id, ${'\u001f'})` : sql<number>`strpos(task_id, ${'\u001f'})`;
    const taskId = sql<string>`case when ${separator} > 0 then substr(task_id, 1, ${separator} - 1) else task_id end`;
    const encoded = JSON.stringify(taskIds);
    const wanted = this.databaseDialect === 'sqlite'
      ? sql`select value from json_each(${encoded})` : sql`select jsonb_array_elements_text(cast(${encoded} as jsonb))`;
    for (let offset = 0; offset < runs.length; offset += 200) {
      const runIds = runs.slice(offset, offset + 200).map((run) => run.runId);
      const tasks = await this.db.selectFrom('task_instances').select(['run_id', 'task_id', 'map_index', 'state'])
        .where('dag_id', '=', query.dagId).where('run_id', 'in', runIds).where('is_current', '=', 1)
        .where(sql<boolean>`${taskId} in (${wanted})`).execute();
      for (const task of tasks) {
        const id = decodeStoredTaskId(task.task_id).taskId;
        const entries = tasksByRun.get(task.run_id) ?? [];
        entries.push({ taskId: id, mapIndex: task.map_index, state: task.state });
        tasksByRun.set(task.run_id, entries);
      }
    }
    return {
      dagExists: true,
      missingTargets,
      runs: runs.map((run) => {
        const targets = new Set(run.targetTaskIds);
        return { ...run, tasks: (tasksByRun.get(run.runId) ?? []).filter((task) => targets.has(task.taskId)) };
      }),
    };
  }

  async listTaskLoopTrajectories(
    dagId: string,
    runId: string,
  ): Promise<readonly TaskLoopTrajectoryRecord[]> {
    await this.initialize();
    const rows = await this.db
      .selectFrom('task_loop_trajectories')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .orderBy('group_id')
      .orderBy('trajectory')
      .execute();
    return Object.freeze(rows.map(mapTaskLoopTrajectoryRecord));
  }

  async saveTaskLoopTrajectory(record: TaskLoopTrajectoryRecord, executionLease?: string): Promise<void> {
    validateTaskLoopTrajectoryRecord(record);
    await this.initialize();
    await this.db.transaction().execute(async (transaction) => {
      await lockDagRunExecutionLease(transaction, record.dagId, record.runId, executionLease);
      await transaction.insertInto('task_loop_trajectories')
        .values({
          dag_id: record.dagId,
          run_id: record.runId,
          group_id: record.groupId,
          region_id: record.regionId,
          trajectory: record.trajectory,
          forked_from_region_id: record.forkedFromRegionId,
          resumes_from_index: record.resumesFromIndex,
          superseded_at: record.supersededAt?.toISOString() ?? null,
          created_at: record.createdAt.toISOString(),
        })
        .onConflict((conflict) => conflict
          .columns(['dag_id', 'run_id', 'group_id', 'region_id'])
          .doUpdateSet({
            trajectory: record.trajectory,
            forked_from_region_id: record.forkedFromRegionId,
            resumes_from_index: record.resumesFromIndex,
            superseded_at: record.supersededAt?.toISOString() ?? null,
          }))
        .execute();
    });
  }

  async listDagRunEvents(dagId: string, runId: string): Promise<readonly DagRunEvent[]> {
    await this.initialize();
    const rows = await this.db
      .selectFrom('dag_run_events')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .orderBy('timestamp')
      .execute();
    return Object.freeze(
      rows.map((row) =>
        Object.freeze({
          type: 'dag_run_state' as const,
          dagId: row.dag_id,
          runId: row.run_id,
          state: row.state,
          timestamp: new Date(row.timestamp),
        }),
      ),
    );
  }

  async listTaskInstanceEvents(
    dagId: string,
    runId: string,
    taskId: string,
    mapIndex = -1,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<readonly DagRunEvent[]> {
    await this.initialize();
    const rows = await this.db
      .selectFrom('task_instance_events')
      .selectAll()
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .orderBy('timestamp')
      .execute();
    return Object.freeze(
      rows.map((row) =>
        Object.freeze({
          type: 'task_instance_state' as const,
          dagId: row.dag_id,
          runId: row.run_id,
          ...decodeStoredTaskId(row.task_id),
          state: row.state,
          tryNumber: row.try_number,
          timestamp: new Date(row.timestamp),
          error:
            row.error_json === null
              ? null
              : parseJson<TaskFailure>(row.error_json, 'task error'),
        }),
      ),
    );
  }

  async getXCom<T = unknown>(
    dagId: string,
    runId: string,
    taskId: string,
    key = 'return_value',
    mapIndex = -1,
    regionId: string | null = null,
    regionIndex: number | null = null,
  ): Promise<T | undefined> {
    await this.initialize();
    const row = await this.db
      .selectFrom('xcoms')
      .select('value_json')
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '=', encodeStoredTaskId(taskId, regionId, regionIndex))
      .where('map_index', '=', mapIndex)
      .where('xcom_key', '=', key)
      .executeTakeFirst();
    return row === undefined ? undefined : parseJson<T>(row.value_json, 'XCom value');
  }

  async listTaskXComValues(
    dagId: string,
    runId: string,
    taskId: string,
    key = 'return_value',
  ): Promise<readonly {
    readonly mapIndex: number;
    readonly regionId: string | null;
    readonly regionIndex: number | null;
    readonly value: unknown;
  }[]> {
    await this.initialize();
    const rows = await this.db
      .selectFrom('xcoms')
      .select(['task_id', 'map_index', 'value_json'])
      .where(currentTaskRecordCondition('xcoms'))
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('xcom_key', '=', key)
      .execute();
    return Object.freeze(rows
      .filter((row) => decodeStoredTaskId(row.task_id).taskId === taskId)
      .sort((left, right) => {
        const leftIdentity = decodeStoredTaskId(left.task_id);
        const rightIdentity = decodeStoredTaskId(right.task_id);
        return (leftIdentity.regionIndex ?? 0) - (rightIdentity.regionIndex ?? 0) || left.map_index - right.map_index;
      })
      .map((row) => Object.freeze({
        mapIndex: row.map_index,
        ...decodeStoredTaskId(row.task_id),
        value: parseJson(row.value_json, 'XCom value'),
      })));
  }

  async listDagRunResultXComValues(
    dagId: string,
    runId: string,
    taskIds?: readonly string[],
  ): Promise<readonly DagRunResultXComValue[]> {
    validateNonEmptyString(dagId, 'DAG identifier', 250);
    validateNonEmptyString(runId, 'DAG run identifier', 250);
    if (taskIds !== undefined) {
      for (const taskId of taskIds) {
        validateNonEmptyString(taskId, 'Task identifier', 250);
      }
      if (taskIds.length === 0) {
        return Object.freeze([]);
      }
    }
    await this.initialize();
    let query = this.db
      .selectFrom('xcoms')
      .select(['task_id', 'map_index', 'value_json'])
      .where(currentTaskRecordCondition('xcoms'))
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('xcom_key', '=', 'return_value');
    if (taskIds === undefined) {
      query = query.where('is_dag_result', '=', 1);
    } else {
      query = query.where('task_id', 'in', taskIds.map((taskId) => encodeStoredTaskId(taskId, null, null)));
    }
    const rows = await query.orderBy('task_id').orderBy('map_index').execute();
    return Object.freeze(rows.map((row) => Object.freeze({
      taskId: decodeStoredTaskId(row.task_id).taskId,
      mapIndex: row.map_index,
      value: parseJson(row.value_json, 'XCom value'),
    })));
  }

  async getTaskClientXCom(request: TaskClientGetXComRequest, requesterDagId?: string): Promise<unknown | null> {
    await this.initialize();
    const access = requesterDagId !== undefined && getAirflowConfigBoolean('core', 'multi_team') === true
      ? taskXComTeamAccess(requesterDagId, request.dagId, false) : undefined;
    if (access !== undefined && !await isTaskXComAccessAllowed(this.db, access)) throw new TeamXComAccessError();
    const storageTaskId = encodeStoredTaskId(request.taskId, request.regionId, request.regionIndex);
    let exactQuery = this.db
      .selectFrom('xcoms')
      .select(['map_index', 'value_json'])
      .where(currentTaskRecordCondition('xcoms'))
      .where('dag_id', '=', request.dagId)
      .where('run_id', '=', request.runId)
      .where('task_id', '=', storageTaskId)
      .where('xcom_key', '=', request.key);
    if (access !== undefined) exactQuery = exactQuery.where(access);
    if (request.mapIndex !== null) {
      exactQuery = exactQuery.where('map_index', '=', request.mapIndex);
    }
    const exactRows = await exactQuery.orderBy('map_index').execute();
    if (exactRows.length > 0) {
      return resolveTaskClientXComRows(exactRows, request.mapIndex);
    }
    if (!request.includePriorDates) {
      return null;
    }
    const anchorRun = await this.db
      .selectFrom('dag_runs')
      .select('logical_date')
      .where('dag_id', '=', request.dagId)
      .where('run_id', '=', request.runId)
      .executeTakeFirst();
    if (anchorRun?.logical_date == null) {
      return null;
    }
    let priorQuery = this.db
      .selectFrom('xcoms')
      .innerJoin('dag_runs', (join) => join
        .onRef('dag_runs.dag_id', '=', 'xcoms.dag_id')
        .onRef('dag_runs.run_id', '=', 'xcoms.run_id'))
      .select([
        'xcoms.run_id as run_id',
        'xcoms.map_index as map_index',
        'xcoms.value_json as value_json',
        'dag_runs.logical_date as logical_date',
        'dag_runs.run_after as run_after',
      ])
      .where('xcoms.dag_id', '=', request.dagId)
      .where(currentTaskRecordCondition('xcoms'))
      .where('xcoms.task_id', '=', storageTaskId)
      .where('xcoms.xcom_key', '=', request.key)
      .where('dag_runs.logical_date', '<', anchorRun.logical_date);
    if (access !== undefined) priorQuery = priorQuery.where(access);
    if (request.mapIndex !== null) {
      priorQuery = priorQuery.where('xcoms.map_index', '=', request.mapIndex);
    }
    const priorRows = await priorQuery
      .orderBy('dag_runs.logical_date', 'desc')
      .orderBy('dag_runs.run_after', 'desc')
      .orderBy('xcoms.map_index')
      .execute();
    const latestRunId = priorRows[0]?.run_id;
    if (latestRunId === undefined) {
      return null;
    }
    return resolveTaskClientXComRows(
      priorRows.filter((row) => row.run_id === latestRunId),
      request.mapIndex,
    );
  }

  async saveTaskClientXCom(
    request: TaskClientSetXComRequest,
    writtenAt = new Date(),
    lease?: DagRunExecutionLeaseGuard,
    requesterDagId?: string,
  ): Promise<boolean> {
    validateNonEmptyString(request.dagId, 'DAG ID', 250);
    validateNonEmptyString(request.runId, 'DAG run ID', 250);
    validateNonEmptyString(request.taskId, 'Task ID', 250);
    validateXComKey(request.key);
    if (!Number.isSafeInteger(request.mapIndex) || request.mapIndex < -1) {
      throw new RangeError('XCom map index must be a safe integer greater than or equal to -1.');
    }
    if (Number.isNaN(writtenAt.getTime())) {
      throw new TypeError('XCom write time must be a valid Date.');
    }
    const valueJson = serializeJson(request.value, 'XCom value');
    const storageTaskId = encodeStoredTaskId(request.taskId, request.regionId, request.regionIndex);
    await this.initialize();
    const writtenAtIso = writtenAt.toISOString();
    return this.db.transaction().execute(async (transaction) => {
      if (requesterDagId !== undefined) await assertTaskXComWriteAccess(transaction, requesterDagId, request.dagId);
      if (lease !== undefined) await lockDagRunExecutionLease(transaction, lease.dagId, lease.runId, lease.token);
      const taskInstance = await transaction
        .selectFrom('task_instances').where('is_current', '=', 1)
        .select('try_number')
        .where('dag_id', '=', request.dagId)
        .where('run_id', '=', request.runId)
        .where('task_id', '=', storageTaskId)
        .where('map_index', '=', request.mapIndex)
        .executeTakeFirst();
      if (taskInstance === undefined) {
        return false;
      }
      await transaction
        .insertInto('xcoms')
        .values({
          dag_id: request.dagId,
          run_id: request.runId,
          task_id: storageTaskId,
          map_index: request.mapIndex,
          xcom_key: request.key,
          try_number: taskInstance.try_number,
          value_json: valueJson,
          is_dag_result: 0,
          created_at: writtenAtIso,
        })
        .onConflict((conflict) => conflict
          .columns(['dag_id', 'run_id', 'task_id', 'map_index', 'xcom_key'])
          .doUpdateSet({
            try_number: taskInstance.try_number,
            value_json: valueJson,
            is_dag_result: 0,
            created_at: writtenAtIso,
          }))
        .execute();
      return true;
    });
  }

  async #migrate(): Promise<void> {
    if (this.databaseDialect === 'sqlite') {
      await this.db.connection().execute(async (connection) => {
        await sql`pragma foreign_keys = off`.execute(connection);
        try {
          await connection.transaction().execute(async (transaction) => {
            const result = await new Migrator({ db: transaction, provider: metadataMigrationProvider }).migrateToLatest();
            if (result.error !== undefined) throw result.error;
            if ((result.results?.length ?? 0) > 0) {
              const violations = await sql`pragma foreign_key_check`.execute(transaction);
              if (violations.rows.length > 0) throw new Error('Metadata migration left invalid foreign keys.');
            }
          });
        } finally {
          await sql`pragma foreign_keys = on`.execute(connection);
        }
      });
      return;
    }
    const schema = await sql<{ schema: string | null }>`select current_schema() as schema`.execute(this.db);
    const migrationTableSchema = schema.rows[0]?.schema;
    if (migrationTableSchema == null) throw new Error('PostgreSQL metadata requires a current schema.');
    const migrator = new Migrator({ db: this.db, provider: metadataMigrationProvider, migrationTableSchema });
    for (let attempt = 0; ; attempt += 1) {
      const result = await migrator.migrateToLatest();
      if (result.error === undefined) return;
      // Catalog introspection can race with a table or schema being dropped elsewhere.
      if (attempt >= 2 || typeof result.error !== 'object' || result.error === null ||
        !('code' in result.error) || (result.error.code !== '42P01' && result.error.code !== '3F000')) {
        throw result.error;
      }
      await new Promise<void>((resolve) => setTimeout(resolve, 10 * (attempt + 1)));
    }
  }

  async #getPoolUsage(
    poolNames: readonly string[],
  ): Promise<ReadonlyMap<string, PoolUsage>> {
    if (poolNames.length === 0) {
      return new Map();
    }
    const [rows, pendingClaims] = await Promise.all([
      this.db.selectFrom('task_instances').where('is_current', '=', 1)
        .select(['pool_name', 'state'])
        .select((expression) => expression.fn.sum<number>('pool_slots').as('slots'))
        .where('pool_name', 'in', poolNames)
        .where('state', 'in', ['running', 'deferred', 'queued', 'scheduled'])
        .groupBy(['pool_name', 'state']).execute(),
      this.db.selectFrom('task_slot_claims as claim')
        .innerJoin('task_instances as instance', (join) => join
          .onRef('instance.dag_id', '=', 'claim.dag_id')
          .onRef('instance.run_id', '=', 'claim.run_id')
          .onRef('instance.task_id', '=', 'claim.task_id')
          .onRef('instance.map_index', '=', 'claim.map_index').on('instance.is_current', '=', 1))
        .select('claim.pool_name')
        .select((expression) => expression.fn.sum<number>('claim.pool_slots').as('slots'))
        .where('claim.pool_name', 'in', poolNames)
        .where('claim.expires_at', '>', new Date().toISOString())
        .where('instance.state', 'not in', ['queued', 'running'])
        .groupBy('claim.pool_name').execute(),
    ]);
    const usage = new Map<string, PoolUsage>();
    for (const row of rows) {
      const current = usage.get(row.pool_name) ?? {
        runningSlots: 0,
        deferredSlots: 0,
        queuedSlots: 0,
        scheduledSlots: 0,
      };
      const slots = Number(row.slots ?? 0);
      if (row.state === 'running') {
        current.runningSlots += slots;
      } else if (row.state === 'deferred') {
        current.deferredSlots += slots;
      } else if (row.state === 'queued') {
        current.queuedSlots += slots;
      } else {
        current.scheduledSlots += slots;
      }
      usage.set(row.pool_name, current);
    }
    for (const claim of pendingClaims) {
      const current = usage.get(claim.pool_name) ?? {
        runningSlots: 0, deferredSlots: 0, queuedSlots: 0, scheduledSlots: 0,
      };
      current.queuedSlots += Number(claim.slots ?? 0);
      usage.set(claim.pool_name, current);
    }
    return usage;
  }
}

interface PoolUsage {
  runningSlots: number;
  deferredSlots: number;
  queuedSlots: number;
  scheduledSlots: number;
}

export function createSqliteMetadataStore(filename = 'airflow.db'): MetadataStore {
  return openSqliteMetadataStore(filename, false);
}

function openSqliteMetadataStore(filename: string, inspection: boolean, signal?: AbortSignal): MetadataStore {
  if (filename.length === 0) {
    throw new TypeError('SQLite metadata filename must not be empty.');
  }
  const database = new Database(filename, inspection && filename !== ':memory:'
    ? { readonly: true, fileMustExist: true } : undefined);
  database.pragma('busy_timeout = 0');
  database.pragma('foreign_keys = ON');
  if (!inspection) database.pragma('journal_mode = WAL');
  const dialect = new RetryingSqliteDialect({ database, ...(signal === undefined ? {} : { signal }) });
  return new MetadataStore(new Kysely<MetadataDatabase>({ dialect }), dialect);
}

export function createPostgresMetadataStore(connectionString: string): MetadataStore {
  return openPostgresMetadataStore(connectionString);
}

interface MetadataInspectionOptions {
  readonly signal: AbortSignal;
  readonly timeoutMs: number;
}

function openPostgresMetadataStore(connectionString: string, inspection?: MetadataInspectionOptions): MetadataStore {
  if (connectionString.trim().length === 0) {
    throw new TypeError('PostgreSQL metadata connection string must not be empty.');
  }
  const pool = new Pool({ connectionString, ...(inspection === undefined ? {} : {
    max: 1, connectionTimeoutMillis: inspection.timeoutMs,
    statement_timeout: inspection.timeoutMs, query_timeout: inspection.timeoutMs,
  }) });
  if (inspection !== undefined) {
    const { signal } = inspection;
    pool.on('connect', (client) => {
      const abort = () => { void client.end().catch(() => {}); };
      if (signal.aborted) abort();
      else {
        signal.addEventListener('abort', abort, { once: true });
        client.once('end', () => signal.removeEventListener('abort', abort));
      }
    });
  }
  return new MetadataStore(new Kysely<MetadataDatabase>({ dialect: new PostgresDialect({ pool, cursor: Cursor }) }));
}

export function createMetadataStore(databaseUrl?: string): MetadataStore {
  return openMetadataStore(databaseUrl, false);
}

export function createMetadataInspectionStore(databaseUrl?: string, options?: MetadataInspectionOptions): MetadataStore {
  return openMetadataStore(databaseUrl, true, options);
}

function openMetadataStore(
  databaseUrl: string | undefined, inspection: boolean, options?: MetadataInspectionOptions,
): MetadataStore {
  databaseUrl = resolveMetadataDatabaseUrl(databaseUrl);
  if (databaseUrl.startsWith('postgres://') || databaseUrl.startsWith('postgresql://')) {
    return openPostgresMetadataStore(databaseUrl, options);
  }
  if (databaseUrl.startsWith('sqlite:')) {
    const encodedFilename = databaseUrl.slice('sqlite:'.length);
    const filename = encodedFilename.startsWith('///')
      ? encodedFilename.replace(/^\/+/, '/')
      : encodedFilename.startsWith('//')
        ? encodedFilename.slice(2)
        : encodedFilename;
    return openSqliteMetadataStore(filename, inspection, options?.signal);
  }
  throw new TypeError('Database URL must use sqlite:, postgres://, or postgresql://.');
}

interface AssetEventQueryRow {
  readonly api_event_id: number;
  readonly api_asset_id: number;
  readonly event_id: string;
  readonly asset_uri: string;
  readonly asset_name: string | null;
  readonly asset_extra_json: string;
  readonly timestamp: string;
  readonly partition_key: string | null;
  readonly partition_date: string | null;
  readonly extra_json: string;
  readonly source_dag_id: string | null;
  readonly source_run_id: string | null;
  readonly source_task_id: string | null;
  readonly source_map_index: number | null;
  readonly source_task_instance_id: string | null;
}

async function filterAssetEventRowsByRegex(
  query: any, pattern: string, timeoutMs: number, limit: number, offset: number,
): Promise<{ readonly rows: readonly AssetEventQueryRow[]; readonly count: number }> {
  const worker = new Worker(new URL('./partition-key-regex-worker.js', import.meta.url), { workerData: pattern });
  let failure: Error | undefined;
  let finished = false;
  let pending: { resolve: (matches: number[]) => void; reject: (error: Error) => void } | undefined;
  const fail = (error: Error) => {
    failure ??= error;
    pending?.reject(failure);
    pending = undefined;
  };
  worker.on('message', (matches: number[]) => {
    pending?.resolve(matches);
    pending = undefined;
  });
  worker.on('error', (error) => fail(error.name === 'SyntaxError'
    ? new TypeError('Invalid asset event partition key regular expression.') : error));
  worker.on('exit', () => {
    if (!finished) fail(new Error('Asset event regular expression worker exited unexpectedly.'));
  });
  const timer = setTimeout(() => fail(new RangeError('Asset event partition key regular expression exceeded its timeout.')), timeoutMs);
  const rows: AssetEventQueryRow[] = [];
  let count = 0;
  const batchSize = 500;
  try {
    for (let scanned = 0; ; scanned += batchSize) {
      if (failure !== undefined) throw failure;
      const batch: AssetEventQueryRow[] = await query.limit(batchSize).offset(scanned).execute();
      if (failure !== undefined) throw failure;
      const matches = await new Promise<number[]>((resolve, reject) => {
        pending = { resolve, reject };
        worker.postMessage(batch.map((row) => row.partition_key));
      });
      for (const index of matches) {
        if (count >= offset && rows.length < limit) rows.push(batch[index]!);
        count++;
      }
      if (batch.length < batchSize) break;
    }
    return { rows, count };
  } finally {
    finished = true;
    clearTimeout(timer);
    await worker.terminate();
  }
}

function assetEventNamePredicate(pattern: string, prefix: boolean, sqlite: boolean): Expression<boolean> {
  return textPatternPredicate(sql<string>`coalesce(asset.name, asset.uri)`, pattern, prefix, sqlite);
}

function textPatternPredicate(
  value: Expression<string>, pattern: string, prefix: boolean, sqlite: boolean,
): Expression<boolean> {
  const searchPattern = pattern === '~' ? (prefix ? '' : '%') : pattern;
  const terms = searchPattern.includes('|')
    ? searchPattern.split('|').map((term) => term.trim()).filter(Boolean)
    : [searchPattern];
  const candidates = terms.length > 0 ? terms : [searchPattern];
  const predicates = candidates.map((term) => {
    if (prefix) {
      const lower = (term === '~' ? '' : term).replace(/[^\p{L}\p{N}]+$/u, '');
      return lower.length === 0 ? sql<boolean>`${value} is not null`
        : sql<boolean>`substr(${value}, 1, length(${lower})) = ${lower}`;
    }
    const search = `%${term}%`;
    return sqlite ? sql<boolean>`lower(${value}) like lower(${search})` : sql<boolean>`${value} ilike ${search}`;
  });
  return sql<boolean>`(${sql.join(predicates, sql` or `)})`;
}

function resolveAssetEventSortFields(orderBy: readonly string[] | undefined): readonly {
  readonly column: string;
  readonly descending: boolean;
}[] {
  const columns: Readonly<Record<string, string>> = {
    timestamp: 'event.timestamp',
    source_dag_id: 'event.source_dag_id',
    source_task_id: 'event.source_task_id',
    source_run_id: 'event.source_run_id',
    source_map_index: 'event.source_map_index',
  };
  const fields = orderBy ?? ['timestamp'];
  if (!Array.isArray(fields) || fields.length === 0 || fields.length > 10) {
    throw new RangeError('Asset event order_by must contain between 1 and 10 fields.');
  }
  return fields.map((field) => {
    if (typeof field !== 'string') {
      throw new TypeError('Asset event order_by fields must be strings.');
    }
    const descending = field.startsWith('-');
    const name = descending ? field.slice(1) : field;
    if (!Object.hasOwn(columns, name)) {
      throw new RangeError('Asset event order_by contains an unsupported field.');
    }
    return { column: columns[name]!, descending };
  });
}

interface AssetDagRunQueueKey {
  readonly target_dag_id: string;
  readonly asset_event_id: string;
}

interface AssetRecordQueryRow {
  readonly asset_id: number;
  readonly uri: string;
  readonly name: string | null;
  readonly extra_json: string;
  readonly created_at: string;
  readonly updated_at: string;
}

interface AssetAliasRecordQueryRow {
  readonly alias_id: number;
  readonly alias_name: string;
  readonly created_at: string;
  readonly updated_at: string;
}

async function syncDagAssetReferences(
  transaction: Transaction<MetadataDatabase>,
  definition: DAGDefinition,
): Promise<void> {
  const dag = await transaction.selectFrom('dags as dag')
    .leftJoin('dag_bundles as bundle', 'bundle.name', 'dag.bundle_name')
    .select('bundle.team_name').where('dag.dag_id', '=', definition.dagId).executeTakeFirst();
  const teamName = dag?.team_name ?? (getAirflowConfigBoolean('core', 'multi_team') === true ? null : definition.teamName ?? null);
  const now = new Date();
  const timestamp = now.toISOString();
  for (const asset of [...(definition.assets ?? [])].sort((left, right) => left.uri.localeCompare(right.uri))) {
    await upsertAsset(transaction, asset, now);
  }
  const wanted = collectAssetDagReferences(definition);
  const existing = await transaction.selectFrom('asset_dag_references as reference')
    .innerJoin('asset_api_ids as asset', 'asset.asset_id', 'reference.asset_id')
    .selectAll('reference').select('asset.asset_uri as asset_uri')
    .where('reference.dag_id', '=', definition.dagId).execute();
  const current = new Map(existing.map((row) => [
    assetDagReferenceKey({ assetUri: row.asset_uri, kind: row.reference_kind, taskId: row.task_id }), row,
  ]));
  const referencePolicy = (reference: (typeof wanted)[number]) => ({
    producer_teams_json: reference.accessControl?.producerTeams.length
      ? JSON.stringify(reference.accessControl.producerTeams) : null,
    allow_global: reference.accessControl?.allowGlobal === false ? 0 : 1,
  });
  if (current.size === wanted.length && wanted.every((reference) => {
    const previous = current.get(assetDagReferenceKey(reference));
    const policy = referencePolicy(reference);
    return previous !== undefined && previous.producer_teams_json === policy.producer_teams_json &&
      previous.allow_global === policy.allow_global;
  })) {
    if (existing.some((row) => row.team_name !== teamName)) {
      await transaction.updateTable('asset_dag_references').set({ team_name: teamName })
        .where('dag_id', '=', definition.dagId).execute();
    }
    return;
  }
  const uris = [...new Set(wanted.map((reference) => reference.assetUri))];
  const assetIds = new Map<string, number>();
  for (let offset = 0; offset < uris.length; offset += 500) {
    const assets = await transaction.selectFrom('asset_api_ids').select(['asset_uri', 'asset_id'])
      .where('asset_uri', 'in', uris.slice(offset, offset + 500)).execute();
    for (const asset of assets) assetIds.set(asset.asset_uri, asset.asset_id);
  }
  await transaction.deleteFrom('asset_dag_references').where('dag_id', '=', definition.dagId).execute();
  const rows = wanted.map((reference) => {
    const previous = current.get(assetDagReferenceKey(reference));
    const assetId = assetIds.get(reference.assetUri);
    if (assetId === undefined) throw new Error('DAG asset reference has no registered asset.');
    return {
      dag_id: definition.dagId,
      asset_id: assetId,
      reference_kind: reference.kind,
      task_id: reference.taskId,
      team_name: teamName,
      ...referencePolicy(reference),
      created_at: previous?.created_at ?? timestamp,
      updated_at: previous?.updated_at ?? timestamp,
    };
  });
  for (let offset = 0; offset < rows.length; offset += 100) {
    await transaction.insertInto('asset_dag_references').values(rows.slice(offset, offset + 100)).execute();
  }
  await deleteDisallowedAssetDagRunQueueRows(transaction, definition.dagId);
}

async function updateDagBundleAssetTeam(
  transaction: Transaction<MetadataDatabase>, bundleName: string, teamName: string | null,
): Promise<void> {
  await transaction.updateTable('asset_dag_references').set({ team_name: teamName })
    .where('dag_id', 'in', transaction.selectFrom('dags').select('dag_id').where('bundle_name', '=', bundleName))
    .execute();
  if (getAirflowConfigBoolean('core', 'multi_team') === true) {
    const dags = await transaction.selectFrom('dags').select('dag_id').where('bundle_name', '=', bundleName).execute();
    for (const dag of dags) await deleteDisallowedAssetDagRunQueueRows(transaction, dag.dag_id);
  }
}

function selectAssetEvent(db: any): any {
  return db
    .selectFrom('asset_events as event')
    .innerJoin('assets as asset', 'asset.uri', 'event.asset_uri')
    .innerJoin('asset_api_ids as asset_api', 'asset_api.asset_uri', 'asset.uri')
    .innerJoin('asset_event_api_ids as event_api', 'event_api.event_id', 'event.event_id')
    .select([
      'event_api.id as api_event_id',
      'asset_api.asset_id as api_asset_id',
      'event.event_id as event_id',
      'event.asset_uri as asset_uri',
      'asset.name as asset_name',
      'asset.extra_json as asset_extra_json',
      'event.timestamp as timestamp',
      'event.partition_key as partition_key',
      'event.partition_date as partition_date',
      'event.extra_json as extra_json',
      'event.source_dag_id as source_dag_id',
      'event.source_run_id as source_run_id',
      'event.source_task_id as source_task_id',
      'event.source_map_index as source_map_index',
      'event.source_task_instance_id as source_task_instance_id',
    ]);
}

async function upsertAsset(
  transaction: Transaction<MetadataDatabase>,
  asset: AssetDefinition,
  now: Date,
): Promise<void> {
  const timestamp = now.toISOString();
  await transaction
    .insertInto('assets')
    .values({
      uri: asset.uri,
      name: asset.name,
      extra_json: serializeJson(asset.extra, 'Asset extra'),
      created_at: timestamp,
      updated_at: timestamp,
    })
    .onConflict((conflict) => conflict.column('uri').doUpdateSet({
      name: asset.name,
      extra_json: serializeJson(asset.extra, 'Asset extra'),
      updated_at: timestamp,
    }))
    .execute();
  await ensureAssetApiId(transaction, asset.uri);
}

async function loadAssetEventAliases<T extends AssetEvent>(database: any, events: readonly T[]): Promise<readonly T[]> {
  if (events.length === 0) {
    return Object.freeze([]);
  }
  const eventIds = [...new Set(events.map((event) => event.eventId))];
  const rows = await database.selectFrom('asset_alias_event_links')
    .select(['event_id', 'alias_name'])
    .where('event_id', 'in', eventIds)
    .orderBy('alias_name')
    .execute();
  const aliasesByEventId = new Map<string, string[]>();
  for (const row of rows) {
    const aliases = aliasesByEventId.get(row.event_id) ?? [];
    aliases.push(row.alias_name);
    aliasesByEventId.set(row.event_id, aliases);
  }
  return Object.freeze(events.map((event) => Object.freeze({
    ...event,
    aliases: Object.freeze(aliasesByEventId.get(event.eventId) ?? []),
  }) as T));
}

async function ensureAssetApiId(database: any, assetUri: string): Promise<void> {
  await database
    .insertInto('asset_api_ids')
    .values({ asset_uri: assetUri })
    .onConflict((conflict: any) => conflict.column('asset_uri').doNothing())
    .execute();
}

async function ensureAssetEventApiId(database: any, eventId: string): Promise<void> {
  await database
    .insertInto('asset_event_api_ids')
    .values({ event_id: eventId })
    .onConflict((conflict: any) => conflict.column('event_id').doNothing())
    .execute();
}

async function upsertAssetAlias(database: any, aliasName: string, timestamp: string): Promise<void> {
  if (typeof aliasName !== 'string' || aliasName.trim().length === 0 || aliasName.length > 2000) {
    throw new TypeError('Asset alias name must be a non-empty string of at most 2,000 characters.');
  }
  await database.insertInto('asset_aliases')
    .values({ alias_name: aliasName, created_at: timestamp, updated_at: timestamp })
    .onConflict((conflict: any) => conflict.column('alias_name').doUpdateSet({ updated_at: timestamp }))
    .execute();
  await database.insertInto('asset_alias_api_ids')
    .values({ alias_name: aliasName })
    .onConflict((conflict: any) => conflict.column('alias_name').doNothing())
    .execute();
}

async function insertAssetEvent(
  transaction: Transaction<MetadataDatabase>,
  input: AssetEventInput,
): Promise<AssetEventRecord> {
  const timestamp = input.timestamp ?? new Date();
  if (Number.isNaN(timestamp.getTime())) {
    throw new TypeError('Asset event timestamp must be a valid Date.');
  }
  const eventId = input.eventId ?? randomUUID();
  if (typeof eventId !== 'string' || eventId.length === 0) {
    throw new TypeError('Asset event ID must not be empty.');
  }
  const asset = input.asset.toDefinition();
  const extra = normalizeAssetExtra(input.extra ?? {}, 'Asset event extra');
  const aliasNames = normalizeAssetAliasNames(input.aliases ?? []);
  const extraJson = serializeJson(extra, 'Asset event extra');
  const partitionKey = normalizeAssetEventPartitionKey(input.partitionKey);
  const partitionDate = normalizeAssetEventPartitionDate(input.partitionDate, partitionKey);
  const source = normalizeAssetEventSource(input);
  let sourceTeamName: string | null = null;
  if (source.source_dag_id !== null) {
    const sourceDag = await transaction.selectFrom('dags as dag')
      .leftJoin('dag_bundles as bundle', 'bundle.name', 'dag.bundle_name')
      .select('bundle.team_name').where('dag.dag_id', '=', source.source_dag_id).executeTakeFirst();
    if (sourceDag === undefined && getAirflowConfigBoolean('core', 'multi_team') === true) {
      throw new TypeError('The asset event source DAG was not found.');
    }
    sourceTeamName = sourceDag?.team_name ?? null;
  } else if (input.sourceTeamName != null) {
    await requireTeam(transaction, input.sourceTeamName);
    sourceTeamName = input.sourceTeamName;
  }
  const sourceIdentity = assetEventSourceIdentity({
    assetUri: asset.uri, dagId: source.source_dag_id, runId: source.source_run_id,
    taskId: source.source_task_id, mapIndex: source.source_map_index, partitionKey, extraJson,
    alias: aliasNames.length > 0,
  });
  await upsertAsset(transaction, asset, timestamp);
  const insertedEvent = await transaction
    .insertInto('asset_events')
    .values({
      event_id: eventId,
      asset_uri: asset.uri,
      timestamp: timestamp.toISOString(),
      partition_key: partitionKey,
      partition_date: partitionDate,
      extra_json: extraJson,
      ...source,
      source_task_instance_id: normalizeAssetEventTaskInstanceId(input.sourceTaskInstanceId),
      source_identity: sourceIdentity,
      source_team_name: sourceTeamName,
      source_consumer_teams_json: asset.accessControl?.consumerTeams == null ? null : JSON.stringify(asset.accessControl.consumerTeams),
      source_allow_global: asset.accessControl?.allowGlobal === false ? 0 : 1,
    })
    .onConflict((conflict) => conflict.doNothing())
    .returning('event_id')
    .executeTakeFirst();

  let eventLookup = transaction
    .selectFrom('asset_events as event')
    .select('event.event_id as event_id')
    .where('event.asset_uri', '=', asset.uri)
    .where('event.extra_json', '=', extraJson);
  eventLookup = partitionKey === null
    ? eventLookup.where('event.partition_key', 'is', null)
    : eventLookup.where('event.partition_key', '=', partitionKey);
  if (sourceIdentity !== null) {
    eventLookup = eventLookup.where('event.source_identity', '=', sourceIdentity);
  } else {
    eventLookup = eventLookup.where('event.event_id', '=', eventId);
  }
  const persistedEvent = await eventLookup.executeTakeFirst();
  if (persistedEvent === undefined) {
    throw new Error(`Asset event "${eventId}" could not be persisted.`);
  }
  const addedAliases: string[] = [];
  for (const aliasName of aliasNames) {
    await upsertAssetAlias(transaction, aliasName, timestamp.toISOString());
    const linked = await transaction.insertInto('asset_alias_event_links')
      .values({ alias_name: aliasName, event_id: persistedEvent.event_id })
      .onConflict((conflict) => conflict.columns(['alias_name', 'event_id']).doNothing())
      .returning('alias_name')
      .executeTakeFirst();
    if (linked !== undefined) addedAliases.push(aliasName);
  }
  if (insertedEvent !== undefined || addedAliases.length > 0) {
    await queueAssetEventForConsumers(
      transaction, persistedEvent.event_id, timestamp.toISOString(), insertedEvent !== undefined, addedAliases,
    );
  }
  await ensureAssetEventApiId(transaction, persistedEvent.event_id);
  const row = await selectAssetEvent(transaction)
    .where('event.event_id', '=', persistedEvent.event_id)
    .executeTakeFirst();
  if (row === undefined) {
    throw new Error(`Asset event "${eventId}" could not be persisted.`);
  }
  const [record] = await loadAssetEventAliases(transaction, [mapAssetEventRecord(row)]);
  return record as AssetEventRecord;
}

async function queueAssetEventForConsumers(
  transaction: Transaction<MetadataDatabase>,
  eventId: string,
  createdAt: string,
  includeDirect: boolean,
  aliases: readonly string[],
): Promise<void> {
  const directConsumers = !includeDirect ? [] : await transaction
    .selectFrom('asset_dag_consumers as consumer')
    .innerJoin('asset_events as event', 'event.asset_uri', 'consumer.asset_uri')
    .innerJoin('dags as dag', 'dag.dag_id', 'consumer.dag_id')
    .select('consumer.dag_id as target_dag_id')
    .where('event.event_id', '=', eventId)
    .where('dag.is_paused', '=', 0)
    .where('dag.is_draining', '=', 0)
    .where('dag.is_stale', '=', 0)
    .where(assetEventTeamAccess(sql.ref('consumer.dag_id'), isSqliteDatabase(transaction)))
    .execute();
  const aliasConsumers = aliases.length === 0 ? [] : await transaction
    .selectFrom('asset_alias_event_links as alias_link')
    .innerJoin('asset_events as event', 'event.event_id', 'alias_link.event_id')
    .innerJoin('asset_alias_dag_consumers as consumer', 'consumer.alias_name', 'alias_link.alias_name')
    .innerJoin('dags as dag', 'dag.dag_id', 'consumer.dag_id')
    .select('consumer.dag_id as target_dag_id')
    .where('alias_link.event_id', '=', eventId)
    .where('alias_link.alias_name', 'in', [...aliases])
    .where('dag.is_paused', '=', 0)
    .where('dag.is_draining', '=', 0)
    .where('dag.is_stale', '=', 0)
    .where(assetEventTeamAccess(sql.ref('consumer.dag_id'), isSqliteDatabase(transaction)))
    .execute();
  const targetDagIds = [...new Set([...directConsumers, ...aliasConsumers].map((row) => row.target_dag_id))];
  if (targetDagIds.length === 0) {
    return;
  }
  await transaction
    .insertInto('asset_dag_run_queue')
    .values(targetDagIds.map((targetDagId) => ({
      target_dag_id: targetDagId,
      asset_event_id: eventId,
      created_at: createdAt,
    })))
    .onConflict((conflict) => conflict.columns(['target_dag_id', 'asset_event_id']).doNothing())
    .execute();
}

async function deleteAssetDagRunQueueRows(
  transaction: Transaction<MetadataDatabase>,
  queueRows: readonly AssetDagRunQueueKey[],
): Promise<readonly AssetDagRunQueueKey[]> {
  if (queueRows.length === 0) {
    return Object.freeze([]);
  }
  const deletedRows: AssetDagRunQueueKey[] = [];
  for (let offset = 0; offset < queueRows.length; offset += 300) {
    const batch = queueRows.slice(offset, offset + 300);
    const deletedBatch = await transaction
      .deleteFrom('asset_dag_run_queue')
      .where((expression) => expression.or(batch.map((row) => expression.and([
        expression('target_dag_id', '=', row.target_dag_id),
        expression('asset_event_id', '=', row.asset_event_id),
      ]))))
      .returning(['target_dag_id', 'asset_event_id'])
      .execute();
    deletedRows.push(...deletedBatch);
  }
  const eventIdsByDag = new Map<string, string[]>();
  for (const row of deletedRows) {
    const eventIds = eventIdsByDag.get(row.target_dag_id) ?? [];
    eventIds.push(row.asset_event_id);
    eventIdsByDag.set(row.target_dag_id, eventIds);
  }
  for (const [dagId, eventIds] of eventIdsByDag) {
    for (let offset = 0; offset < eventIds.length; offset += 300) {
      const batch = eventIds.slice(offset, offset + 300);
      const affected = await transaction.selectFrom('asset_partition_key_logs as key_log')
        .innerJoin('asset_partition_dag_runs as partition_run', 'partition_run.id', 'key_log.partition_dag_run_id')
        .select('partition_run.id').distinct().where('partition_run.dag_id', '=', dagId)
        .where('partition_run.created_dag_run_id', 'is', null).where('key_log.event_id', 'in', batch).execute();
      if (affected.length === 0) continue;
      const pending = transaction.selectFrom('asset_partition_dag_runs').select('id')
        .where('dag_id', '=', dagId).where('created_dag_run_id', 'is', null);
      await transaction.deleteFrom('asset_partition_key_logs')
        .where('partition_dag_run_id', 'in', pending).where('event_id', 'in', batch).execute();
      for (const row of affected) {
        const latest = await getPendingPartitionEventTime(transaction, row.id);
        if (latest === null) {
          await transaction.deleteFrom('asset_partition_dag_runs').where('id', '=', row.id).execute();
        } else {
          await transaction.updateTable('asset_partition_dag_runs')
            .set({ run_after: latest, updated_at: new Date().toISOString() }).where('id', '=', row.id).execute();
        }
      }
    }
  }
  return Object.freeze(deletedRows.map((row) => Object.freeze({
    target_dag_id: row.target_dag_id,
    asset_event_id: row.asset_event_id,
  })));
}

async function deleteOrphanedAssetDagRunQueueRows(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
): Promise<void> {
  const orphanedRows = await transaction
    .selectFrom('asset_dag_run_queue as queue')
    .innerJoin('asset_events as event', 'event.event_id', 'queue.asset_event_id')
    .select(['queue.target_dag_id as target_dag_id', 'queue.asset_event_id as asset_event_id'])
    .where('queue.target_dag_id', '=', dagId)
    .where(sql<boolean>`not exists (
      select 1 from asset_dag_consumers as consumer
      where consumer.dag_id = queue.target_dag_id
        and consumer.asset_uri = event.asset_uri
    )`)
    .where(sql<boolean>`not exists (
      select 1 from asset_alias_event_links as alias_link
      inner join asset_alias_dag_consumers as consumer on consumer.alias_name = alias_link.alias_name
      where alias_link.event_id = event.event_id
        and consumer.dag_id = queue.target_dag_id
    )`)
    .execute();
  await deleteAssetDagRunQueueRows(transaction, orphanedRows);
}

async function deleteDisallowedAssetDagRunQueueRows(
  transaction: Transaction<MetadataDatabase>, dagId: string,
): Promise<void> {
  if (getAirflowConfigBoolean('core', 'multi_team') !== true) return;
  const rows = await transaction.selectFrom('asset_dag_run_queue as queue')
    .innerJoin('asset_events as event', 'event.event_id', 'queue.asset_event_id')
    .select(['queue.target_dag_id as target_dag_id', 'queue.asset_event_id as asset_event_id'])
    .where('queue.target_dag_id', '=', dagId)
    .where(sql<boolean>`not ${assetEventTeamAccess(sql.ref('queue.target_dag_id'), isSqliteDatabase(transaction))}`)
    .execute();
  await deleteAssetDagRunQueueRows(transaction, rows);
}

function normalizeAssetAliasNames(values: readonly string[]): readonly string[] {
  if (!Array.isArray(values)) {
    throw new TypeError('Asset event aliases must be an array of names.');
  }
  const names = new Set<string>();
  for (const name of values) {
    if (typeof name !== 'string' || name.trim().length === 0 || name.length > 2000) {
      throw new TypeError('Asset alias name must be a non-empty string of at most 2,000 characters.');
    }
    names.add(name);
  }
  return Object.freeze([...names]);
}

function normalizeAssetEventPartitionKey(value: string | null | undefined): string | null {
  if (value === undefined || value === null) {
    return null;
  }
  validatePartitionKey(value);
  return value;
}

function normalizeAssetEventPartitionDate(value: Date | null | undefined, partitionKey: string | null): string | null {
  if (value === undefined || value === null) {
    return null;
  }
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new TypeError('Asset event partitionDate must be a valid Date or null.');
  }
  if (partitionKey === null) {
    throw new TypeError('Asset event partitionDate requires a partitionKey.');
  }
  return value.toISOString();
}

function normalizeAssetEventSource(input: AssetEventInput): {
  readonly source_dag_id: string | null;
  readonly source_run_id: string | null;
  readonly source_task_id: string | null;
  readonly source_map_index: number | null;
} {
  const taskId = input.sourceTaskId ?? null;
  const regionId = input.sourceRegionId ?? null;
  const regionIndex = input.sourceRegionIndex ?? null;
  if (taskId === null && (regionId !== null || regionIndex !== null)) {
    throw new TypeError('Asset event loop coordinates require a source task.');
  }
  const source = {
    source_dag_id: input.sourceDagId ?? null,
    source_run_id: input.sourceRunId ?? null,
    source_task_id: taskId === null ? null : encodeStoredTaskId(taskId, regionId, regionIndex),
    source_map_index: input.sourceMapIndex ?? null,
  };
  const values = Object.values(source);
  if (values.some((value) => value !== null) && values.some((value) => value === null)) {
    throw new TypeError('Asset event source fields must be provided together.');
  }
  if (source.source_map_index !== null && (!Number.isSafeInteger(source.source_map_index) || source.source_map_index < -1)) {
    throw new RangeError('Asset event source map index must be -1 or a non-negative safe integer.');
  }
  return source;
}

function normalizeAssetEventTaskInstanceId(value: string | null | undefined): string | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== 'string' || !/^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/i.test(value)) {
    throw new TypeError('Asset event source task instance ID must be a UUID.');
  }
  return value.toLowerCase();
}

function mapAssetEvent(row: AssetEventQueryRow): AssetEvent {
  const task = row.source_task_id === null ? null : decodeStoredTaskId(row.source_task_id);
  return Object.freeze({
    eventId: row.event_id,
    asset: Object.freeze({
      uri: row.asset_uri,
      name: row.asset_name,
      extra: parseJson<Readonly<Record<string, unknown>>>(row.asset_extra_json, 'Asset extra'),
      watchers: Object.freeze([]),
    }),
    timestamp: new Date(row.timestamp),
    partitionKey: row.partition_key,
    partitionDate: row.partition_date === null ? null : new Date(row.partition_date),
    extra: parseJson<Readonly<Record<string, unknown>>>(row.extra_json, 'Asset event extra'),
    sourceDagId: row.source_dag_id,
    sourceRunId: row.source_run_id,
    sourceTaskId: task?.taskId ?? null,
    sourceMapIndex: row.source_map_index,
    sourceTaskInstanceId: row.source_task_instance_id,
    sourceRegionId: task?.regionId ?? null,
    sourceRegionIndex: task?.regionIndex ?? null,
  });
}

function compareAssetEventRows(left: AssetEventQueryRow, right: AssetEventQueryRow): number {
  return left.timestamp.localeCompare(right.timestamp) || left.event_id.localeCompare(right.event_id);
}

function mapAssetEventRecord(row: AssetEventQueryRow): AssetEventRecord {
  return Object.freeze({
    ...mapAssetEvent(row),
    id: row.api_event_id,
    assetId: row.api_asset_id,
  });
}

function mapAssetRecord(row: AssetRecordQueryRow): AssetRecord {
  return Object.freeze({
    assetId: row.asset_id,
    uri: row.uri,
    name: row.name,
    extra: parseJson<Readonly<Record<string, unknown>>>(row.extra_json, 'Asset extra'),
    createdAt: new Date(row.created_at),
    updatedAt: new Date(row.updated_at),
  });
}

function mapAssetAliasRecord(row: AssetAliasRecordQueryRow): AssetAliasRecord {
  return Object.freeze({
    assetAliasId: row.alias_id,
    name: row.alias_name,
    createdAt: new Date(row.created_at),
    updatedAt: new Date(row.updated_at),
  });
}

function validateAssetId(assetId: number): void {
  if (!Number.isSafeInteger(assetId) || assetId < 1) {
    throw new RangeError('Asset ID must be a positive safe integer.');
  }
}

function collectScheduledAssetReferences(schedule: AssetScheduleDefinition | null): readonly AssetScheduleReference[] {
  if (schedule === null) {
    return Object.freeze([]);
  }
  if (schedule.type === 'asset') {
    return Object.freeze([{ type: 'asset', uri: schedule.asset.uri }]);
  }
  if (schedule.type === 'asset_alias') {
    return Object.freeze([{ type: 'asset_alias', name: schedule.alias.name }]);
  }
  const references = new Map<string, AssetScheduleReference>();
  for (const reference of schedule.operands.flatMap((operand) => collectScheduledAssetReferences(operand))) {
    references.set(reference.type === 'asset' ? `asset:${reference.uri}` : `alias:${reference.name}`, reference);
  }
  return Object.freeze([...references.values()]);
}

function collectDagAssetAliasNames(definition: DAGDefinition): readonly string[] {
  const names = new Set<string>();
  for (const task of definition.tasks) {
    for (const reference of [...task.inlets, ...task.outlets]) {
      if (reference.type === 'asset_alias') {
        names.add(reference.alias.name);
      }
    }
  }
  for (const reference of collectScheduledAssetReferences(definition.assetScheduleDefinition ?? null)) {
    if (reference.type === 'asset_alias') {
      names.add(reference.name);
    }
  }
  return Object.freeze([...names]);
}

async function areAssetEventsAvailable(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
  eventIds: readonly string[],
  queuedEventIds: readonly string[],
): Promise<boolean> {
  const selected = [...new Set(eventIds)];
  const queued = [...new Set(queuedEventIds)];
  if (selected.length === 0 || queued.length === 0) return false;
  const availableQueued = await selectAvailableAssetEventIds(transaction, dagId, queued);
  if (availableQueued.length !== queued.length) return false;
  const queuedSet = new Set(queued);
  if (selected.every((id) => queuedSet.has(id))) return true;
  const available = await selectAvailableAssetEventIds(transaction, dagId, selected, true);
  return available.length === selected.length;
}

async function selectAvailableAssetEventIds(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
  eventIds: readonly string[],
  includeHistorical = false,
): Promise<readonly { readonly event_id: string }[]> {
  if (eventIds.length === 0) {
    return Object.freeze([]);
  }
  if (eventIds.length > 500) {
    const rows: { readonly event_id: string }[] = [];
    for (let offset = 0; offset < eventIds.length; offset += 500) {
      rows.push(...await selectAvailableAssetEventIds(
        transaction, dagId, eventIds.slice(offset, offset + 500), includeHistorical,
      ));
    }
    return Object.freeze(rows);
  }
  let query = transaction.selectFrom('asset_events as event')
    .select('event.event_id')
    .where('event.event_id', 'in', [...new Set(eventIds)])
    .where(assetEventTeamAccess(sql`${dagId}`, isSqliteDatabase(transaction)))
    .where(sql<boolean>`(
      exists (
        select 1 from asset_dag_consumers as consumer
        where consumer.dag_id = ${dagId}
          and consumer.asset_uri = event.asset_uri
      )
      or exists (
        select 1 from asset_alias_dag_consumers as consumer
        inner join asset_alias_event_links as alias_link on alias_link.alias_name = consumer.alias_name
        where consumer.dag_id = ${dagId}
          and alias_link.event_id = event.event_id
      )
    )`);
  if (!includeHistorical) {
    query = query.where(sql<boolean>`exists (
      select 1 from asset_dag_run_queue as queued_event
      where queued_event.target_dag_id = ${dagId}
        and queued_event.asset_event_id = event.event_id
    )`);
  }
  return query
    .where(sql<boolean>`not exists (
      select 1 from asset_event_consumptions as consumption
      where consumption.event_id = event.event_id
        and consumption.consumer_dag_id = ${dagId}
    )`)
    .where(sql<boolean>`not exists (
      select 1 from asset_partition_key_logs as key_log
      inner join asset_partition_dag_runs as partition_run
        on partition_run.id = key_log.partition_dag_run_id
      where key_log.event_id = event.event_id
        and partition_run.dag_id = ${dagId}
    )`)
    .where(sql<boolean>`not exists (
      select 1 from asset_partition_run_event_links as partition_consumption
      where partition_consumption.event_id = event.event_id
        and partition_consumption.consumer_dag_id = ${dagId}
    )`)
    .execute();
}

function toDagRunRow(
  dagRun: DagRun,
  conf: Readonly<Record<string, unknown>>,
  note: string | null,
  backfillId: number | null = null,
  currentBundle: {
    readonly bundleName: string | null;
    readonly bundleVersion: string | null;
    readonly dagVersionId: string | null;
    readonly bundleVersioningDisabled: boolean;
  } | null = null,
): Insertable<MetadataDatabase['dag_runs']> {
  validateDagRunId(dagRun.runType, dagRun.runId);
  if (dagRun.partitionKey != null) validatePartitionKey(dagRun.partitionKey);
  if (dagRun.triggeringUserName != null &&
      (typeof dagRun.triggeringUserName !== 'string' || [...dagRun.triggeringUserName].length > 512)) {
    throw new TypeError('DAG run triggering user name must be a string of at most 512 characters.');
  }
  const triggeredBy = resolveDagRunTriggeredBy(dagRun.runType, dagRun.triggeredBy);
  const bundleVersioningDisabled = dagRun.bundleVersioningDisabled ?? currentBundle?.bundleVersioningDisabled ?? false;
  return {
    dag_id: dagRun.dagId,
    run_id: dagRun.runId,
    created_dag_version_id: dagRun.createdDagVersionId === undefined
      ? currentBundle?.dagVersionId ?? null
      : dagRun.createdDagVersionId,
    execution_dag_version_id: dagRun.executionDagVersionId ?? null,
    run_type: dagRun.runType,
    triggered_by: triggeredBy,
    triggering_user_name: dagRun.triggeringUserName ?? null,
    state: dagRun.state,
    logical_date: dagRun.logicalDate?.toISOString() ?? null,
    partition_key: dagRun.partitionKey ?? null,
    partition_date: dagRun.partitionDate?.toISOString() ?? null,
    data_interval_start: dagRun.dataIntervalStart?.toISOString() ?? null,
    data_interval_end: dagRun.dataIntervalEnd?.toISOString() ?? null,
    run_after: dagRun.runAfter.toISOString(),
    queued_at: dagRun.queuedAt.toISOString(),
    start_date: dagRun.startDate?.toISOString() ?? dagRun.queuedAt.toISOString(),
    end_date: dagRun.endDate?.toISOString() ?? null,
    conf_json: serializeJson(conf, 'DAG run configuration'),
    note,
    backfill_id: backfillId,
    bundle_name: dagRun.bundleName === undefined ? currentBundle?.bundleName ?? null : dagRun.bundleName,
    bundle_version: bundleVersioningDisabled
      ? null
      : dagRun.bundleVersion === undefined ? currentBundle?.bundleVersion ?? null : dagRun.bundleVersion,
    bundle_versioning_disabled: bundleVersioningDisabled ? 1 : 0,
  };
}

async function insertDagRunEvent(
  transaction: Transaction<MetadataDatabase>,
  event: Extract<DagRunEvent, { type: 'dag_run_state' }>,
): Promise<void> {
  const timestamp = event.timestamp.toISOString();
  await transaction
    .insertInto('dag_run_events')
    .values({
      event_id: randomUUID(),
      dag_id: event.dagId,
      run_id: event.runId,
      state: event.state,
      timestamp,
    })
    .execute();
  const dagRun = await transaction
    .selectFrom('dag_runs')
    .select('logical_date')
    .where('dag_id', '=', event.dagId)
    .where('run_id', '=', event.runId)
    .executeTakeFirst();
  await insertEventLog(transaction, {
    when: event.timestamp,
    dagId: event.dagId,
    runId: event.runId,
    logicalDate: dagRun?.logical_date == null ? null : new Date(dagRun.logical_date),
    event: event.state,
  });
}

async function insertTaskInstanceEvent(
  transaction: Transaction<MetadataDatabase>,
  input: {
    readonly dagId: string;
    readonly runId: string;
    readonly taskId: string;
    readonly mapIndex: number;
    readonly state: TaskState;
    readonly tryNumber: number;
    readonly timestamp: string;
    readonly errorJson: string | null;
  },
): Promise<void> {
  await transaction
    .insertInto('task_instance_events')
    .values({
      event_id: randomUUID(),
      dag_id: input.dagId,
      run_id: input.runId,
      task_id: input.taskId,
      map_index: input.mapIndex,
      state: input.state,
      try_number: input.tryNumber,
      timestamp: input.timestamp,
      error_json: input.errorJson,
    })
    .execute();
  const identity = decodeStoredTaskId(input.taskId);
  await insertEventLog(transaction, {
    when: new Date(input.timestamp),
    taskInstanceId: createTaskInstanceId({
      dagId: input.dagId,
      runId: input.runId,
      taskId: identity.taskId,
      mapIndex: input.mapIndex,
      tryNumber: input.tryNumber,
      regionId: identity.regionId,
      regionIndex: identity.regionIndex,
    }),
    dagId: input.dagId,
    taskId: identity.taskId,
    runId: input.runId,
    mapIndex: input.mapIndex,
    tryNumber: input.tryNumber === 0 ? null : input.tryNumber,
    regionId: identity.regionId,
    regionIndex: identity.regionIndex,
    event: input.state,
    logicalDate: await transaction
      .selectFrom('dag_runs')
      .select('logical_date')
      .where('dag_id', '=', input.dagId)
      .where('run_id', '=', input.runId)
      .executeTakeFirst()
      .then((row) => row?.logical_date === null || row?.logical_date === undefined ? null : new Date(row.logical_date)),
  });
}

async function insertEventLog(
  transaction: Transaction<MetadataDatabase>,
  input: EventLogInput,
): Promise<void> {
  validateEventLogInput(input);
  await transaction.insertInto('event_logs').values(toEventLogRow(input)).execute();
}

function toEventLogRow(input: EventLogInput): Insertable<MetadataDatabase['event_logs']> {
  return {
    dttm: input.when.toISOString(),
    task_instance_id: input.taskInstanceId ?? null,
    dag_id: input.dagId ?? null,
    task_id: input.taskId ?? null,
    run_id: input.runId ?? null,
    map_index: input.mapIndex ?? null,
    try_number: input.tryNumber ?? null,
    region_id: input.regionId ?? null,
    region_index: input.regionIndex ?? null,
    event: input.event,
    logical_date: input.logicalDate?.toISOString() ?? null,
    owner: input.owner ?? null,
    owner_display_name: input.ownerDisplayName ?? null,
    extra: input.extra ?? null,
    team_name: input.teamName ?? null,
  };
}

function mapEventLogRecord(row: Selectable<MetadataDatabase['event_logs']>): EventLogRecord {
  return Object.freeze({
    eventLogId: row.event_log_id,
    when: new Date(row.dttm),
    taskInstanceId: row.task_instance_id,
    dagId: row.dag_id,
    taskId: row.task_id,
    runId: row.run_id,
    mapIndex: row.map_index,
    tryNumber: row.try_number,
    regionId: row.region_id,
    regionIndex: row.region_index,
    event: row.event,
    logicalDate: row.logical_date === null ? null : new Date(row.logical_date),
    owner: row.owner,
    ownerDisplayName: row.owner_display_name,
    extra: row.extra,
    teamName: row.team_name,
  });
}

function validateEventLogInput(input: EventLogInput): void {
  if (!(input.when instanceof Date) || Number.isNaN(input.when.getTime())) {
    throw new TypeError('Event log when must be a valid Date.');
  }
  validateNonEmptyString(input.event, 'Event name', 60);
  for (const [value, name, maximum] of [
    [input.taskInstanceId, 'Task instance ID', 250],
    [input.dagId, 'DAG ID', 250],
    [input.taskId, 'Task ID', 250],
    [input.runId, 'DAG run ID', 250],
    [input.regionId, 'Region ID', 250],
    [input.owner, 'Event log owner', 500],
    [input.ownerDisplayName, 'Event log owner display name', 500],
    [input.teamName, 'Event log team name', 50],
  ] as const) {
    if (value !== undefined && value !== null) {
      validateNonEmptyString(value, name, maximum);
    }
  }
  for (const [value, name, minimum] of [
    [input.mapIndex, 'Map index', -1],
    [input.tryNumber, 'Try number', 1],
    [input.regionIndex, 'Region index', -1],
  ] as const) {
    if (value !== undefined && value !== null && (!Number.isSafeInteger(value) || value < minimum)) {
      throw new RangeError(`${name} must be a safe integer no less than ${minimum}.`);
    }
  }
  if (input.logicalDate !== undefined && input.logicalDate !== null &&
    (!(input.logicalDate instanceof Date) || Number.isNaN(input.logicalDate.getTime()))) {
    throw new TypeError('Event log logical date must be a valid Date.');
  }
  if (input.extra !== undefined && input.extra !== null && typeof input.extra !== 'string') {
    throw new TypeError('Event log extra must be a string or null.');
  }
}

interface EventLogSortField {
  readonly name: string;
  readonly column: string;
  readonly descending: boolean;
}

type EventLogCursorValue = string | number | null;

type DecodedEventLogCursor =
  | { readonly kind: 'keyset'; readonly values: readonly EventLogCursorValue[] | null; readonly backward: boolean }
  | { readonly kind: 'offset'; readonly offset: number };

function resolveEventLogSortFields(orderBy: readonly string[] | undefined): readonly EventLogSortField[] {
  const requested = orderBy ?? ['id'];
  if (requested.length > 10) {
    throw new RangeError('Ordering with more than 10 parameters is not allowed.');
  }
  const columns: Readonly<Record<string, string>> = {
    id: 'event_log_id',
    event_log_id: 'event_log_id',
    when: 'dttm',
    dttm: 'dttm',
    dag_id: 'dag_id',
    task_id: 'task_id',
    run_id: 'run_id',
    event: 'event',
    logical_date: 'logical_date',
    owner: 'owner',
    owner_display_name: 'owner_display_name',
    extra: 'extra',
  };
  const fields = requested.map((value) => {
    const descending = value.startsWith('-');
    const name = descending ? value.slice(1) : value;
    const column = columns[name];
    if (column === undefined) {
      throw new RangeError('order_by contains an unsupported event log field.');
    }
    return { name, column, descending };
  });
  if (!fields.some((field) => field.column === 'event_log_id')) {
    fields.push({
      name: 'id',
      column: 'event_log_id',
      descending: fields[0]?.descending ?? false,
    });
  }
  return fields;
}

function decodeEventLogCursor(
  cursor: string,
  fields: readonly EventLogSortField[],
): DecodedEventLogCursor {
  if (cursor === '') {
    return { kind: 'keyset', values: null, backward: false };
  }
  const backward = cursor.startsWith('~');
  const token = backward ? cursor.slice(1) : cursor;
  if (!/^[A-Za-z0-9_-]+={0,2}$/.test(token)) {
    throw new RangeError('Invalid cursor token.');
  }
  const bytes = Buffer.from(token, 'base64url');
  if (bytes[0] === 0x7b) {
    try {
      const legacy = JSON.parse(bytes.toString('utf8')) as { offset?: unknown };
      if (typeof legacy.offset !== 'number' || !Number.isSafeInteger(legacy.offset) || legacy.offset < 0) {
        throw new Error('invalid offset');
      }
      return { kind: 'offset', offset: legacy.offset };
    } catch {
      throw new RangeError('Invalid cursor token.');
    }
  }
  let decoded: unknown;
  try {
    decoded = decodeMessagePack(bytes);
  } catch {
    throw new RangeError('Invalid cursor token.');
  }
  if (!Array.isArray(decoded)) {
    throw new RangeError('Invalid cursor token structure.');
  }
  if (decoded.length !== fields.length) {
    throw new RangeError('Cursor token does not match current query shape.');
  }
  return {
    kind: 'keyset',
    values: decoded.map((value, index) => normalizeEventLogCursorValue(fields[index]!, value)),
    backward,
  };
}

function normalizeEventLogCursorValue(field: EventLogSortField, value: unknown): EventLogCursorValue {
  if (value === null) {
    return null;
  }
  if (field.column === 'event_log_id') {
    if (typeof value === 'number' && Number.isSafeInteger(value) && value > 0) {
      return value;
    }
    throw new RangeError('Invalid cursor token.');
  }
  if (field.column === 'dttm' || field.column === 'logical_date') {
    if (value instanceof Date && !Number.isNaN(value.getTime())) {
      return value.toISOString();
    }
    if (typeof value === 'string' && !Number.isNaN(Date.parse(value))) {
      return new Date(value).toISOString();
    }
    throw new RangeError('Invalid cursor token.');
  }
  if (typeof value === 'string') {
    return value;
  }
  throw new RangeError('Invalid cursor token.');
}

function eventLogCursorValue(record: EventLogRecord, column: string): Date | string | number | null {
  switch (column) {
    case 'event_log_id': return record.eventLogId;
    case 'dttm': return record.when;
    case 'dag_id': return record.dagId;
    case 'task_id': return record.taskId;
    case 'run_id': return record.runId;
    case 'event': return record.event;
    case 'logical_date': return record.logicalDate;
    case 'owner': return record.owner;
    case 'owner_display_name': return record.ownerDisplayName;
    case 'extra': return record.extra;
    default: throw new RangeError('order_by contains an unsupported event log field.');
  }
}

function encodeEventLogCursor(record: EventLogRecord, fields: readonly EventLogSortField[]): string {
  return Buffer.from(encodeMessagePack(fields.map((field) => eventLogCursorValue(record, field.column))))
    .toString('base64url');
}

function eventLogCursorPredicate(
  fields: readonly EventLogSortField[],
  values: readonly EventLogCursorValue[],
  isBackward: boolean,
  isPostgres: boolean,
): Expression<boolean> {
  if (fields.length === 0 || fields.length !== values.length) {
    throw new RangeError('Cursor token does not match current query shape.');
  }
  const bounds = fields.map((field, index) => {
    const descending = isBackward ? !field.descending : field.descending;
    const value = values[index]!;
    const column = sql.ref(`event_logs.${field.column}`);
    const nullsLast = isPostgres ? !descending : descending;
    if (value === null) {
      return nullsLast
        ? { nonStrict: sql<boolean>`${column} is null`, strict: sql<boolean>`1 = 0` }
        : { nonStrict: sql<boolean>`1 = 1`, strict: sql<boolean>`${column} is not null` };
    }
    const inclusiveOperator = descending ? '<=' : '>=';
    const strictOperator = descending ? '<' : '>';
    const nonStrictRange = sql<boolean>`${column} ${sql.raw(inclusiveOperator)} ${value}`;
    const strictRange = sql<boolean>`${column} ${sql.raw(strictOperator)} ${value}`;
    return nullsLast
      ? {
        nonStrict: sql<boolean>`(${nonStrictRange}) or (${column} is null)`,
        strict: sql<boolean>`(${strictRange}) or (${column} is null)`,
      }
      : { nonStrict: nonStrictRange, strict: strictRange };
  });
  const last = bounds.at(-1)!;
  let predicate: Expression<boolean> = last.strict;
  for (let index = bounds.length - 2; index >= 0; index -= 1) {
    const bound = bounds[index]!;
    predicate = sql<boolean>`(${bound.nonStrict}) and ((${bound.strict}) or (${predicate}))`;
  }
  return predicate;
}

function validateEventLogListOptions(options: EventLogListOptions): void {
  for (const [value, name] of [
    [options.mapIndex, 'map_index'],
    [options.tryNumber, 'try_number'],
    [options.regionIndex, 'region_index'],
  ] as const) {
    if (value !== undefined && value !== null && !Number.isSafeInteger(value)) {
      throw new TypeError(`${name} must be a safe integer or null.`);
    }
  }
  for (const [value, name] of [
    [options.before, 'before'],
    [options.after, 'after'],
  ] as const) {
    if (value !== undefined && (!(value instanceof Date) || Number.isNaN(value.getTime()))) {
      throw new TypeError(`${name} must be a valid date.`);
    }
  }
  for (const events of [options.includedEvents, options.excludedEvents, options.teams]) {
    if (events !== undefined) {
      for (const value of events) {
        validateNonEmptyString(value, 'Event log filter value', 500);
      }
    }
  }
  for (const [pattern, label] of [
    [options.dagIdPattern, 'DAG identifier pattern'],
    [options.taskIdPattern, 'Task identifier pattern'],
    [options.runIdPattern, 'DAG run identifier pattern'],
    [options.ownerPattern, 'Owner pattern'],
    [options.ownerDisplayNamePattern, 'Owner display name pattern'],
    [options.eventPattern, 'Event pattern'],
    [options.dagIdPrefixPattern, 'DAG identifier prefix pattern'],
    [options.taskIdPrefixPattern, 'Task identifier prefix pattern'],
    [options.runIdPrefixPattern, 'DAG run identifier prefix pattern'],
    [options.ownerPrefixPattern, 'Owner prefix pattern'],
    [options.ownerDisplayNamePrefixPattern, 'Owner display name prefix pattern'],
    [options.eventPrefixPattern, 'Event prefix pattern'],
  ] as const) {
    if (pattern !== undefined && (typeof pattern !== 'string' || pattern.length > 2_000)) {
      throw new TypeError(`${label} must be a string no longer than 2000 characters.`);
    }
  }
  if (options.regionIndex !== undefined && options.regionId === undefined) {
    throw new TypeError('region_index requires region_id.');
  }
  if (options.regionId !== undefined && options.regionId !== null) {
    validateNonEmptyString(options.regionId, 'Region ID', 250);
  }
  if (options.regionIndex !== undefined && options.regionIndex !== null && options.regionIndex < -1) {
    throw new RangeError('region_index must be at least -1.');
  }
  const allowedOrderBy = new Set([
    'id', '-id', 'event_log_id', '-event_log_id', 'when', '-when', 'dttm', '-dttm',
    'dag_id', '-dag_id', 'task_id', '-task_id', 'run_id', '-run_id', 'event', '-event',
    'logical_date', '-logical_date', 'owner', '-owner', 'owner_display_name', '-owner_display_name',
    'extra', '-extra',
  ]);
  if (options.orderBy !== undefined && options.orderBy.some((field) => !allowedOrderBy.has(field))) {
    throw new TypeError('order_by contains an unsupported event log field.');
  }
  if (options.orderBy !== undefined && options.orderBy.length > 10) {
    throw new RangeError('Ordering with more than 10 parameters is not allowed.');
  }
}

function addEventLogPatternFilter(query: any, column: string, pattern: string, prefix: boolean): any {
  const alternatives = pattern.split('|').map((value) => value.trim());
  if (alternatives.includes('~')) {
    return query;
  }
  const predicates = alternatives.map((value) => {
    const columnRef = sql.ref(`event_logs.${column}`);
    if (prefix) {
      return sql<boolean>`substr(${columnRef}, 1, ${value.length}) = ${value}`;
    }
    return sql<boolean>`lower(${columnRef}) like ${`%${value}%`.toLowerCase()}`;
  });
  if (predicates.length === 0) {
    return query;
  }
  return query.where(sql<boolean>`(${sql.join(predicates, sql` or `)})`);
}


const dagTeamNameSelection = sql<string | null>`(
  select bundle.team_name from dag_bundles as bundle where bundle.name = dags.bundle_name
)`.as('team_name');

function teamVisibilityCondition(column: string, teams: readonly string[], sqlite: boolean): RawBuilder<boolean> {
  const name = sql.ref(column);
  if (teams.length === 0) return sql<boolean>`${name} is null`;
  const encoded = JSON.stringify(teams);
  const values = teams.length <= 100 ? sql.join(teams) : sqlite
    ? sql`select value from json_each(${encoded})`
    : sql`select jsonb_array_elements_text(cast(${encoded} as jsonb))`;
  return sql<boolean>`(${name} is null or ${name} in (${values}))`;
}

function dagTeamVisibilityCondition(dagId: string, teams: readonly string[], sqlite: boolean): RawBuilder<boolean> {
  return sql<boolean>`exists (
    select 1 from dags as visible_dag
    left join dag_bundles as visible_bundle on visible_bundle.name = visible_dag.bundle_name
    where visible_dag.dag_id = ${sql.ref(dagId)}
      and ${teamVisibilityCondition('visible_bundle.team_name', teams, sqlite)}
  )`;
}

function dagTeamScopeCondition(dagId: RawBuilder<unknown>, team: string | null | undefined): RawBuilder<boolean> {
  if (team === undefined) return sql<boolean>`true`;
  const owner = team === null ? sql`bundle.team_name is null` : sql`bundle.team_name = ${team}`;
  return sql<boolean>`exists (
    select 1 from dags as dag left join dag_bundles as bundle on bundle.name = dag.bundle_name
    where dag.dag_id = ${dagId} and ${owner}
  )`;
}

function taskTriggerQueueCondition(queues: readonly string[] | undefined, sqlite: boolean): RawBuilder<boolean> {
  if (queues === undefined) return sql<boolean>`true`;
  const values = queues.length <= 100 ? sql.join(queues) : sqlite
    ? sql`select value from json_each(${JSON.stringify(queues)})`
    : sql`select jsonb_array_elements_text(cast(${JSON.stringify(queues)} as jsonb))`;
  return sql<boolean>`exists (
    select 1 from task_instances as ti where ti.dag_id = task_triggers.dag_id
      and ti.run_id = task_triggers.run_id and ti.task_id = task_triggers.task_id
      and ti.map_index = task_triggers.map_index and ti.is_current = 1 and ti.queue in (${values})
  )`;
}

function jsonTeamListContains(list: RawBuilder<unknown>, team: RawBuilder<unknown>, sqlite: boolean): RawBuilder<boolean> {
  const entries = sqlite ? sql`json_each(${list}) as entry`
    : sql`jsonb_array_elements_text(cast(${list} as jsonb)) as entry(value)`;
  return sql<boolean>`exists (select 1 from ${entries} where entry.value = ${team})`;
}

function assetEventTeamAccess(dagId: RawBuilder<unknown>, sqlite: boolean): RawBuilder<boolean> {
  if (getAirflowConfigBoolean('core', 'multi_team') !== true) return sql<boolean>`1 = 1`;
  const producerAllowed = jsonTeamListContains(
    sql.ref('schedule_ref.producer_teams_json'), sql.ref('event.source_team_name'), sqlite,
  );
  const consumerAllowed = jsonTeamListContains(
    sql.ref('event.source_consumer_teams_json'), sql.ref('consumer_bundle.team_name'), sqlite,
  );
  return sql<boolean>`exists (
    select 1 from dags as consumer_dag
    left join dag_bundles as consumer_bundle on consumer_bundle.name = consumer_dag.bundle_name
    left join asset_api_ids as schedule_asset on schedule_asset.asset_uri = event.asset_uri
    left join asset_dag_references as schedule_ref on schedule_ref.dag_id = consumer_dag.dag_id
      and schedule_ref.asset_id = schedule_asset.asset_id and schedule_ref.reference_kind = 'schedule'
    where consumer_dag.dag_id = ${dagId} and (
      (consumer_bundle.team_name is null and event.source_allow_global = 1)
      or (consumer_bundle.team_name is not null and (
        event.source_team_name = consumer_bundle.team_name
        or (
          ((event.source_team_name is null and event.source_dag_id is not null and coalesce(schedule_ref.allow_global, 1) = 1)
            or (event.source_team_name is not null and ${producerAllowed}))
          and (event.source_consumer_teams_json is null or ${consumerAllowed})
        )
      ))
    )
  )`;
}

function isSqliteDatabase(database: Kysely<MetadataDatabase>): boolean {
  return database.getExecutor().adapter instanceof SqliteAdapter;
}

function dagTeamFilterExpression(sqlite: boolean) {
  if (getAirflowConfigBoolean('core', 'multi_team') === true) return sql<string>`bundle.team_name`;
  return sqlite
    ? sql<string>`coalesce(bundle.team_name, json_extract(dag.definition_json, '$.value.teamName'))`
    : sql<string>`coalesce(bundle.team_name, (cast(dag.definition_json as jsonb) -> 'value' ->> 'teamName'))`;
}

function mapDagDefinitionRecord(
  row: Pick<
    Selectable<MetadataDatabase['dags']>,
    'definition_json' | 'updated_at' | 'source_root' | 'source_file' | 'is_stale' | 'bundle_name' |
      'bundle_version' | 'version_number' | 'is_paused' | 'is_draining' | 'next_run_info_json'
  > & { readonly team_name: string | null },
  hasImportErrors = false,
): DagDefinitionRecord {
  const definition = parseJson<DAGDefinition>(row.definition_json, 'DAG definition');
  return Object.freeze({
    teamName: row.team_name ?? (getAirflowConfigBoolean('core', 'multi_team') === true ? null : definition.teamName ?? null),
    nextRunInfo: deserializeSchedulePreview(row.next_run_info_json),
    definition: Object.freeze({
      ...definition,
      params: definition.params ?? Object.freeze({}),
      tasks: Object.freeze((definition.tasks ?? []).map((task) => Object.freeze({
        ...task,
        params: task.params ?? Object.freeze({}),
      }))),
      timetableDefinition:
        definition.timetableDefinition ??
        inferTimetableDefinition(definition.schedule, definition.scheduleDescription, definition.timezone),
      dagDisplayName: definition.dagDisplayName ?? definition.dagId,
      maxConsecutiveFailedDagRuns:
        definition.maxConsecutiveFailedDagRuns ?? getDefaultMaxConsecutiveFailedDagRuns(),
      rerunWithLatestVersion: definition.rerunWithLatestVersion ?? null,
      maxActiveRuns: definition.maxActiveRuns ?? 16,
      maxActiveTasks: definition.maxActiveTasks ?? 16,
    }),
    updatedAt: new Date(row.updated_at),
    schedulingState: row.is_paused === 1 ? 'paused' : row.is_draining === 1 ? 'draining' : 'active',
    sourceRoot: row.source_root,
    sourceFile: row.source_file,
    relativeFileloc: row.source_root === null || row.source_file === null
      ? null
      : relativeDagFileloc({ root: row.source_root, file: row.source_file }),
    isStale: row.is_stale === 1,
    hasImportErrors,
    bundleName: row.bundle_name,
    bundleVersion: row.bundle_version,
    versionNumber: row.version_number,
  });
}

function dagImportErrorSourceKey(bundleName: string, relativeFileloc: string): string {
  return bundleName + '\u0000' + relativeFileloc;
}

function dagWarningKey(dagId: string, warningType: string): string {
  return dagId + '\u0000' + warningType;
}

function externalGroupTaskIds(definition: DAGDefinition, groupId: string): readonly string[] {
  const groups = new Map((definition.taskGroups ?? []).map((group) => [group.groupId, group]));
  const visited = new Set<string>();
  const tasks = new Set<string>();
  const visit = (id: string): void => {
    if (visited.has(id)) return;
    visited.add(id);
    const group = groups.get(id);
    if (group === undefined) return;
    for (const taskId of group.taskIds) tasks.add(taskId);
    for (const childId of group.childGroupIds) visit(childId);
  };
  visit(groupId);
  return [...tasks];
}

function mapDagVersionRecord(row: Selectable<MetadataDatabase['dag_versions']>): DagVersionRecord {
  return Object.freeze({
    id: row.id,
    dagId: row.dag_id,
    versionNumber: row.version_number,
    bundleName: row.bundle_name,
    bundleVersion: row.bundle_version,
    relativeFileloc: row.relative_fileloc,
    sourceLanguage: row.source_language,
    versionData: parseJson<DAGDefinition>(row.version_data_json, 'DAG version data'),
    createdAt: new Date(row.created_at),
  });
}

function mapDagBundleVersionRecord(
  row: Selectable<MetadataDatabase['dag_bundle_versions']>,
): DagBundleVersionRecord {
  return Object.freeze({
    bundleName: row.bundle_name,
    bundleVersion: row.bundle_version,
    archive: row.archive,
    createdAt: new Date(row.created_at),
    lastRefreshed: new Date(row.last_refreshed ?? row.created_at),
  });
}

function mapDagImportErrorRecord(row: {
  readonly id: number;
  readonly bundle_name: string;
  readonly relative_fileloc: string;
  readonly error_json: string;
  readonly created_at: string;
}): DagImportErrorRecord {
  const error = parseJson<{ readonly message?: unknown; readonly stack?: unknown }>(row.error_json, 'DAG import error');
  const stackTrace = typeof error.stack === 'string'
    ? error.stack
    : typeof error.message === 'string'
      ? error.message
      : '';
  return Object.freeze({
    id: row.id,
    createdAt: new Date(row.created_at),
    filename: row.relative_fileloc,
    sourceReference: null,
    bundleName: row.bundle_name,
    stackTrace,
  });
}

function relativeDagFileloc(source: Pick<DagSourceLocation, 'root' | 'file'> | undefined): string | null {
  if (source === undefined || !isAbsolute(source.root) || !isAbsolute(source.file)) {
    return null;
  }
  const fileloc = relative(resolve(source.root), resolve(source.file));
  if (fileloc.length === 0 || fileloc === '..' || fileloc.startsWith('..' + sep) || isAbsolute(fileloc)) {
    return null;
  }
  return fileloc.split(sep).join('/');
}

function validateRelativeDagFileloc(relativeFileloc: string): void {
  if (
    typeof relativeFileloc !== 'string' || relativeFileloc.length === 0 || relativeFileloc.length > 2_000 ||
    relativeFileloc.startsWith('/') || relativeFileloc.includes('\\') ||
    relativeFileloc.split('/').some((segment) => segment.length === 0 || segment === '.' || segment === '..')
  ) {
    throw new TypeError('DAG file location must be a safe bundle-relative path.');
  }
}

async function getCurrentDagBundleVersion(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
): Promise<{
  readonly bundleName: string | null;
  readonly bundleVersion: string | null;
  readonly dagVersionId: string | null;
  readonly bundleVersioningDisabled: boolean;
} | null> {
  const row = await transaction
    .selectFrom('dags')
    .select(['bundle_name', 'bundle_version', 'version_number', 'disable_bundle_versioning'])
    .where('dag_id', '=', dagId)
    .executeTakeFirst();
  if (row === undefined) {
    return null;
  }
  const version = await transaction
    .selectFrom('dag_versions')
    .select('id')
    .where('dag_id', '=', dagId)
    .where('version_number', '=', row.version_number)
    .executeTakeFirst();
  return Object.freeze({
    bundleName: row.bundle_name,
    bundleVersion: row.bundle_version,
    dagVersionId: version?.id ?? null,
    bundleVersioningDisabled: row.disable_bundle_versioning === 1,
  });
}

async function getDagRunVersionId(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
  runId: string,
): Promise<string | null> {
  const row = await transaction
    .selectFrom('dag_runs')
    .select(['created_dag_version_id', 'execution_dag_version_id'])
    .where('dag_id', '=', dagId)
    .where('run_id', '=', runId)
    .executeTakeFirst();
  return row?.execution_dag_version_id ?? row?.created_dag_version_id ?? null;
}

async function isDagRunDefinitionCurrent(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
  runId: string,
  expectedVersionId: string | null,
): Promise<boolean> {
  const run = await transaction.selectFrom('dag_runs')
    .select(['created_dag_version_id', 'execution_dag_version_id', 'bundle_versioning_disabled'])
    .where('dag_id', '=', dagId).where('run_id', '=', runId).executeTakeFirst();
  if (run === undefined || (run.execution_dag_version_id ?? run.created_dag_version_id) !== expectedVersionId) return false;
  if (run.bundle_versioning_disabled !== 1) return true;
  return (await getCurrentDagBundleVersion(transaction, dagId))?.dagVersionId === expectedVersionId;
}

async function isDagRunDeadlineDefinitionCurrent(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
  runId: string,
  expectedVersionId: string | null,
  target?: DagRunDeadlinePlanningTarget,
): Promise<boolean> {
  const run = await transaction.selectFrom('dag_runs')
    .select(['id', 'dag_id', 'run_id', 'queued_at', 'start_date', 'created_dag_version_id',
      'execution_dag_version_id', 'bundle_versioning_disabled', 'state'])
    .where('dag_id', '=', dagId).where('run_id', '=', runId).executeTakeFirst();
  if (run === undefined || (run.execution_dag_version_id ?? run.created_dag_version_id) !== expectedVersionId) return false;
  if (target !== undefined && !matchesDeadlineRunSnapshot(run, target)) return false;
  if (run.bundle_versioning_disabled !== 1 || run.state === 'success' || run.state === 'failed') return true;
  return (await getCurrentDagBundleVersion(transaction, dagId))?.dagVersionId === expectedVersionId;
}

function matchesDeadlineRunSnapshot(
  run: Pick<Selectable<MetadataDatabase['dag_runs']>, 'id' | 'dag_id' | 'run_id' | 'queued_at' | 'start_date' | 'state'>,
  target: DagRunDeadlinePlanningTarget,
): boolean {
  return run.id === target.recordId && run.dag_id === target.dagId && run.run_id === target.runId &&
    Date.parse(run.queued_at) === target.queuedAt.getTime() &&
    (run.state === 'queued' || run.start_date === null
      ? target.startDate === null : Date.parse(run.start_date) === target.startDate?.getTime()) &&
    run.state === target.state;
}

function dagSchedulingScopeCondition(
  scope: DagRunSchedulingScope | undefined,
  alias: 'dag_runs' | 'run' | 'dag',
): Expression<boolean> {
  if (scope === undefined) return sql<boolean>`true`;
  const dagId = sql.ref(alias + '.dag_id');
  const bundleName = sql.ref(alias + '.bundle_name');
  const ids = scope.dagIds.length === 0
    ? sql<boolean>`false`
    : sql<boolean>`${dagId} in (${sql.join(scope.dagIds.map((id) => sql`${id}`))})`;
  if (scope.bundleName === undefined) return ids;
  return sql<boolean>`(${bundleName} = ${scope.bundleName} or (${bundleName} is null and ${ids}))`;
}

function dagRunExecutionSchedulingCondition(alias: 'dag_runs' | 'run', allowPaused = false): Expression<boolean> {
  return sql<boolean>`exists (
    select 1 from dags as dag
    where dag.dag_id = ${sql.ref(alias + '.dag_id')}
      and (dag.is_stale = 0 or (${sql.ref(alias + '.state')} = 'running'
        and coalesce(${sql.ref(alias + '.execution_dag_version_id')}, ${sql.ref(alias + '.created_dag_version_id')}) is not null))
      and (${sql.lit(allowPaused ? 1 : 0)} = 1 or dag.is_paused = 0
        or ${sql.ref(alias + '.run_type')} in ('manual', 'asset_materialization'))
  )`;
}

async function isDagRunSchedulingAvailable(
  database: Kysely<MetadataDatabase>, dagId: string, runId: string, state: 'queued' | 'running', allowPaused = false,
): Promise<boolean> {
  const run = await database.selectFrom('dag_runs').select('run_id')
    .where('dag_id', '=', dagId).where('run_id', '=', runId).where('state', '=', state)
    .where(dagRunExecutionSchedulingCondition('dag_runs', allowPaused)).executeTakeFirst();
  return run !== undefined;
}

function dagSourceOwner(bundleName: string | null, root: string | null): string {
  return bundleName !== null ? 'bundle:' + bundleName : root !== null ? 'root:' + root : 'local';
}

function currentTaskRecordCondition(table: 'xcoms' | 'hitl_details' | 'task_instance_attempts') {
  return sql<boolean>`exists (
    select 1 from task_instances as ti
    where ti.dag_id = ${sql.ref(table + '.dag_id')} and ti.run_id = ${sql.ref(table + '.run_id')}
      and ti.task_id = ${sql.ref(table + '.task_id')} and ti.map_index = ${sql.ref(table + '.map_index')}
      and ti.is_current = 1
  )`;
}

async function lockDagRunExecutionLease(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
  runId: string,
  token: string | undefined,
): Promise<void> {
  if (token === undefined) return;
  const result = await transaction.updateTable('dag_run_execution_leases')
    .set({ token: sql.ref('token') })
    .where('dag_id', '=', dagId).where('run_id', '=', runId).where('token', '=', token)
    .where('expires_at', '>', new Date().toISOString()).executeTakeFirst();
  if (result.numUpdatedRows === 0n) throw new DagRunLeaseLostError();
}

async function lockTriggerDagRunParent(
  transaction: Transaction<MetadataDatabase>, parent: TriggerDagRunParent,
): Promise<void> {
  if ('executionLease' in parent) {
    await lockDagRunExecutionLease(transaction, parent.dagId, parent.runId, parent.executionLease);
    return;
  }
  const now = new Date().toISOString();
  const runLease = await transaction.updateTable('dag_run_execution_leases').set({ token: sql.ref('token') })
    .where('dag_id', '=', parent.dagId).where('run_id', '=', parent.runId)
    .where('expires_at', '>', now).executeTakeFirst();
  if (runLease.numUpdatedRows === 0n) throw new DagRunLeaseLostError();
  const workload = await transaction.updateTable('task_workloads').set({ updated_at: sql.ref('updated_at') })
    .where('workload_id', '=', parent.workloadId).where('worker_id', '=', parent.workerId)
    .where('dag_id', '=', parent.dagId).where('run_id', '=', parent.runId)
    .where('state', '=', 'running').where('lease_expires_at', '>', now).executeTakeFirst();
  if (workload.numUpdatedRows === 0n) throw new DagRunLeaseLostError();
}

async function requestDagRunWorkloadCancellation(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
  runId: string,
): Promise<void> {
  const timestamp = new Date().toISOString();
  const cancelled = await transaction.updateTable('task_workloads').set({
    state: 'cancelled', result_payload: '', result_upload_id: null, result_chunk_count: null,
    result_payload_sha256: null, worker_id: null, lease_expires_at: null,
    updated_at: timestamp, finished_at: timestamp,
  }).where('dag_id', '=', dagId).where('run_id', '=', runId).where('task_id', '!=', '__deadline_callback__')
    .where((expression) => expression.or([
      expression('state', '=', 'queued'),
      expression.and([
        expression('state', 'in', ['running', 'cancelling']),
        expression.or([expression('lease_expires_at', 'is', null), expression('lease_expires_at', '<=', timestamp)]),
      ]),
    ])).executeTakeFirst();
  if (cancelled.numUpdatedRows > 0n) {
    const cancelledWorkloads = await transaction.selectFrom('task_workloads')
      .select('workload_id')
      .where('dag_id', '=', dagId)
      .where('run_id', '=', runId)
      .where('task_id', '!=', '__deadline_callback__')
      .where('state', '=', 'cancelled')
      .where('updated_at', '=', timestamp)
      .execute();
    if (cancelledWorkloads.length > 0) {
      await transaction.deleteFrom('task_workload_payload_chunks')
        .where('workload_id', 'in', cancelledWorkloads.map((workload) => workload.workload_id))
        .execute();
    }
  }
  await transaction.updateTable('task_workloads').set({ state: 'cancelling', updated_at: timestamp })
    .where('dag_id', '=', dagId).where('run_id', '=', runId).where('task_id', '!=', '__deadline_callback__')
    .where('state', '=', 'running').execute();
}

async function lockTaskSlotScheduling(transaction: Transaction<MetadataDatabase>): Promise<void> {
  const result = await transaction.updateTable('task_slot_lock')
    .set({ id: sql.ref('id') }).where('id', '=', 1).executeTakeFirst();
  if (result.numUpdatedRows === 0n) throw new Error('The task slot scheduling lock is missing.');
}

async function lockTeamResources(transaction: Transaction<MetadataDatabase>): Promise<void> {
  const result = await transaction.updateTable('team_resource_lock')
    .set({ id: sql.ref('id') }).where('id', '=', 1).executeTakeFirst();
  if (result.numUpdatedRows === 0n) throw new Error('The team resource lock is missing.');
}

function assertTeamResourceOwner(actual: string | null | undefined, expected?: TeamResourceExpectation): void {
  if (expected !== undefined && actual !== expected.teamName) {
    throw new TeamOwnershipConflictError('The resource ownership changed. Retry the request.');
  }
}

function taskXComTeamAccess(requesterDagId: string, targetDagId: string, write: boolean): RawBuilder<boolean> {
  const ownerMatches = sql`target_bundle.team_name = requester_bundle.team_name`;
  const permitted = write
    ? sql`(${ownerMatches} or (target_bundle.team_name is null and requester_bundle.team_name is null))`
    : sql`(target_bundle.team_name is null or ${ownerMatches})`;
  return sql<boolean>`exists (
    select 1 from dags as requester cross join dags as target
    left join dag_bundles as requester_bundle on requester_bundle.name = requester.bundle_name
    left join dag_bundles as target_bundle on target_bundle.name = target.bundle_name
    where requester.dag_id = ${requesterDagId} and target.dag_id = ${targetDagId} and ${permitted}
  )`;
}

async function isTaskXComAccessAllowed(database: Kysely<MetadataDatabase>, access: RawBuilder<boolean>): Promise<boolean> {
  const result = await sql<{ allowed: number }>`select 1 as allowed where ${access}`.execute(database);
  return result.rows.length > 0;
}

async function assertTaskXComWriteAccess(
  transaction: Transaction<MetadataDatabase>, requesterDagId: string, targetDagId: string,
): Promise<void> {
  if (getAirflowConfigBoolean('core', 'multi_team') !== true || requesterDagId === targetDagId) return;
  for (const dagId of [requesterDagId, targetDagId].sort()) {
    if (!await lockDagForScheduling(transaction, dagId)) throw new TeamXComAccessError();
  }
  if (!await isTaskXComAccessAllowed(transaction, taskXComTeamAccess(requesterDagId, targetDagId, true))) {
    throw new TeamXComAccessError();
  }
}

async function mutateTaskVariable(
  transaction: Transaction<MetadataDatabase>, dagId: string, key: string,
  change: { readonly value: string; readonly description: string | null } | null, now: Date,
): Promise<void> {
  await lockTeamResources(transaction);
  const dag = await transaction.selectFrom('dags as dag')
    .leftJoin('dag_bundles as bundle', 'bundle.name', 'dag.bundle_name')
    .select(['dag.dag_id', 'bundle.team_name']).where('dag.dag_id', '=', dagId).executeTakeFirst();
  if (dag === undefined) throw new Error('The task DAG was not found.');
  const teamName = dag.team_name ?? null;
  const existing = await transaction.selectFrom('variables').select('team_name')
    .where('variable_key', '=', key).executeTakeFirst();
  if (existing !== undefined && existing.team_name !== teamName) throw new TeamResourceAccessError();
  if (change === null) {
    await transaction.deleteFrom('variables').where('variable_key', '=', key).execute();
  } else {
    if (teamName !== null) await requireTeam(transaction, teamName);
    await upsertVariable(transaction, key, change.value, change.description, now.toISOString(), teamName);
  }
}

function requireMultiTeamMode(): void {
  if (!(getAirflowConfigBoolean('core', 'multi_team') ?? false)) {
    throw new TypeError('Team-scoped resources require core.multi_team.');
  }
}

async function requireTeam(transaction: Transaction<MetadataDatabase>, name: string): Promise<void> {
  validateTeamName(name);
  requireMultiTeamMode();
  const team = await transaction.selectFrom('teams').select('name').where('name', '=', name).executeTakeFirst();
  if (team === undefined) throw new TypeError('Team "' + name + '" does not exist.');
}

async function isPoolInUse(transaction: Transaction<MetadataDatabase>, name: string): Promise<boolean> {
  const instance = await transaction.selectFrom('task_instances').select('task_id')
    .where('is_current', '=', 1).where('pool_name', '=', name)
    .where('state', 'in', ['scheduled', 'queued', 'running', 'deferred', 'awaiting_input'])
    .executeTakeFirst();
  if (instance !== undefined) return true;
  const claim = await transaction.selectFrom('task_slot_claims').select('token')
    .where('pool_name', '=', name).executeTakeFirst();
  return claim !== undefined;
}

async function lockDagBundleForTeamChange(transaction: Transaction<MetadataDatabase>, bundleName: string): Promise<void> {
  const dags = await transaction.selectFrom('dags').select('dag_id')
    .where('bundle_name', '=', bundleName).orderBy('dag_id').execute();
  for (const dag of dags) await lockDagForScheduling(transaction, dag.dag_id);
}

async function assertDagBundleTeamChangeAllowed(
  transaction: Transaction<MetadataDatabase>, bundleName: string,
): Promise<void> {
  const run = await transaction.selectFrom('dag_runs as run')
    .innerJoin('dags as dag', 'dag.dag_id', 'run.dag_id').select('run.run_id')
    .where('dag.bundle_name', '=', bundleName).where('run.state', 'in', ['queued', 'running']).executeTakeFirst();
  const instance = await transaction.selectFrom('task_instances as ti')
    .innerJoin('dags as dag', 'dag.dag_id', 'ti.dag_id').select('ti.task_id')
    .where('dag.bundle_name', '=', bundleName).where('ti.is_current', '=', 1)
    .where('ti.state', 'in', ['scheduled', 'queued', 'running', 'deferred', 'awaiting_input']).executeTakeFirst();
  if (run !== undefined || instance !== undefined) {
    throw new TeamOwnershipConflictError('A DAG bundle with active runs cannot change teams.');
  }
}

async function getDefaultTaskPoolForDagInTransaction(
  transaction: Transaction<MetadataDatabase>, dagId: string,
): Promise<string> {
  const team = await getDagTeamNameInTransaction(transaction, dagId);
  return team === null ? 'default_pool' : defaultTeamPoolName(team);
}

async function getDagTeamNameInTransaction(
  transaction: Transaction<MetadataDatabase>, dagId: string,
): Promise<string | null> {
  const row = await transaction.selectFrom('dags as dag')
    .leftJoin('dag_bundles as bundle', 'bundle.name', 'dag.bundle_name')
    .select('bundle.team_name').where('dag.dag_id', '=', dagId).executeTakeFirst();
  return row?.team_name ?? null;
}

async function getStoredTaskExecutorResolver(
  transaction: Transaction<MetadataDatabase>, dagId: string,
): Promise<(requested: string | null) => string> {
  const configuration = new ExecutorConfiguration(getAirflowConfigEnvironmentValue('core', 'executor'),
    'LocalExecutor', getAirflowConfigBoolean('core', 'multi_team') === true);
  const team = await getDagTeamNameInTransaction(transaction, dagId);
  return (requested) => configuration.resolve(team, requested);
}

async function lockDagForScheduling(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
): Promise<boolean> {
  const result = await transaction
    .updateTable('dags')
    .set({ updated_at: sql.ref('updated_at') })
    .where('dag_id', '=', dagId)
    .executeTakeFirst();
  return result.numUpdatedRows > 0n;
}

async function lockCurrentDeadlinePlanningRuns(
  transaction: Transaction<MetadataDatabase>,
  targets: readonly DagRunDeadlinePlanningTarget[],
  includePlanned = false,
): Promise<readonly DagRunDeadlinePlanningTarget[]> {
  if (targets.length === 0) return [];
  const lockedDags = new Set<string>();
  for (const dagId of [...new Set(targets.map((target) => target.dagId))].sort()) {
    if (await lockDagForScheduling(transaction, dagId)) lockedDags.add(dagId);
  }
  let query = transaction.selectFrom('dag_runs')
    .select(['id', 'dag_id', 'run_id', 'queued_at', 'start_date', 'created_dag_version_id',
      'execution_dag_version_id', 'bundle_versioning_disabled', 'state'])
    .where((expression) => expression.or(targets.map((target) => expression.and([
      expression('dag_id', '=', target.dagId), expression('run_id', '=', target.runId),
    ]))));
  if (!includePlanned) query = query.where('deadline_planned', '=', 0);
  const rows = await query.execute();
  const byIdentity = new Map(rows.map((row) => [dagRunIdentity(row.dag_id, row.run_id), row]));
  const latestByDag = new Map<string, Awaited<ReturnType<typeof getCurrentDagBundleVersion>>>();
  const current: DagRunDeadlinePlanningTarget[] = [];
  for (const target of targets) {
    const row = byIdentity.get(dagRunIdentity(target.dagId, target.runId));
    if (!lockedDags.has(target.dagId) || row === undefined || !matchesDeadlineRunSnapshot(row, target) ||
        (row.execution_dag_version_id ?? row.created_dag_version_id) !== target.dagVersionId) continue;
    if (row.bundle_versioning_disabled === 1 && (row.state === 'queued' || row.state === 'running')) {
      if (!latestByDag.has(target.dagId)) {
        latestByDag.set(target.dagId, await getCurrentDagBundleVersion(transaction, target.dagId));
      }
      if (latestByDag.get(target.dagId)?.dagVersionId !== target.dagVersionId) continue;
    }
    current.push(target);
  }
  return current;
}

async function excludeActiveDeadlinePlans(
  transaction: Transaction<MetadataDatabase>,
  targets: readonly DagRunDeadlinePlanningTarget[],
): Promise<readonly DagRunDeadlinePlanningTarget[]> {
  if (targets.length === 0) return [];
  const active = await transaction.selectFrom('dag_run_deadlines')
    .select(['dag_id', 'run_id']).distinct()
    .where('state', '=', 'running').where('lease_expires_at', '>', new Date().toISOString())
    .where((expression) => expression.or(targets.map((target) => expression.and([
      expression('dag_id', '=', target.dagId), expression('run_id', '=', target.runId),
    ]))))
    .execute();
  const activeIds = new Set(active.map((row) => dagRunIdentity(row.dag_id, row.run_id)));
  return targets.filter((target) => !activeIds.has(dagRunIdentity(target.dagId, target.runId)));
}

async function assertTriggerDagUnpaused(transaction: Transaction<MetadataDatabase>, dagId: string): Promise<void> {
  const dag = await transaction.selectFrom('dags').select('is_paused')
    .where('dag_id', '=', dagId).executeTakeFirst();
  if (dag?.is_paused === 1) throw new TriggerDagPausedError(dagId);
}

async function startDagDrain(transaction: Transaction<MetadataDatabase>, dagId: string): Promise<void> {
  await transaction.updateTable('dags')
    .set({ is_paused: 0, is_draining: 1, time_schedule_cursor_at: null, next_run_info_json: null })
    .where('dag_id', '=', dagId).where('is_draining', '=', 0).execute();
}

async function lockDagForAutomaticScheduling(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
  runType: DagRunType,
): Promise<boolean> {
  const result = await transaction
    .updateTable('dags')
    .set({ updated_at: sql.ref('updated_at') })
    .where('dag_id', '=', dagId)
    .where('is_paused', '=', 0)
    .where('is_draining', '=', 0)
    .where('is_stale', '=', 0)
    .executeTakeFirst();
  if (result.numUpdatedRows === 0n) return false;
  const row = await transaction.selectFrom('dags').select('definition_json')
    .where('dag_id', '=', dagId).executeTakeFirstOrThrow();
  const definition = parseJson<DAGDefinition>(row.definition_json, 'DAG definition');
  return isDagRunTypeAllowed(definition.allowedRunTypes, runType);
}

async function autoPauseDagAfterConsecutiveFailures(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
): Promise<void> {
  const dag = await transaction
    .selectFrom('dags')
    .select('definition_json')
    .where('dag_id', '=', dagId)
    .executeTakeFirst();
  if (dag === undefined) {
    return;
  }
  const definition = parseJson<Partial<DAGDefinition>>(dag.definition_json, 'DAG definition');
  const failureLimit = definition.maxConsecutiveFailedDagRuns ?? getDefaultMaxConsecutiveFailedDagRuns();
  if (!Number.isSafeInteger(failureLimit) || failureLimit < 0) {
    throw new TypeError('Stored DAG maxConsecutiveFailedDagRuns must be a non-negative safe integer.');
  }
  if (failureLimit === 0) {
    return;
  }

  const recentRuns = await transaction
    .selectFrom('dag_runs')
    .select('state')
    .where('dag_id', '=', dagId)
    .orderBy('run_after', 'desc')
    .orderBy('id', 'desc')
    .limit(failureLimit)
    .execute();
  if (recentRuns.length < failureLimit || recentRuns.some((run) => run.state !== 'failed')) {
    return;
  }
  await transaction
    .updateTable('dags')
    .set({ is_paused: 1, is_draining: 0, time_schedule_cursor_at: null, next_run_info_json: null })
    .where('dag_id', '=', dagId)
    .execute();
}

async function countDagRunsInStates(
  transaction: Transaction<MetadataDatabase>,
  dagId: string,
  states: readonly ('queued' | 'running')[],
): Promise<number> {
  const result = await transaction
    .selectFrom('dag_runs')
    .select((expression) => expression.fn.countAll().as('count'))
    .where('dag_id', '=', dagId)
    .where('state', 'in', states)
    .where('run_type', '!=', 'backfill')
    .executeTakeFirstOrThrow();
  return Number(result.count);
}

async function lockBackfillForScheduling(
  transaction: Transaction<MetadataDatabase>,
  backfillId: number,
): Promise<boolean> {
  const result = await transaction
    .updateTable('backfills')
    .set({ updated_at: sql.ref('updated_at') })
    .where('id', '=', backfillId)
    .executeTakeFirst();
  return result.numUpdatedRows > 0n;
}

function validateMaxActiveRuns(value: number): void {
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new RangeError('maxActiveRuns must be a positive safe integer.');
  }
}

function resolveBackfillOrderBy(
  orderBy: readonly string[] | undefined,
  allowed: readonly string[],
  defaultField: string,
): readonly { name: string; direction: 'asc' | 'desc' }[] {
  const fields = orderBy ?? [defaultField];
  if (fields.length === 0 || fields.length > 10 || fields.some((field) =>
    typeof field !== 'string' || !allowed.includes(field.replace(/^-/, '')))) {
    throw new RangeError('Backfill order_by contains an unsupported field.');
  }
  const result = fields.map((field) => ({
    name: field.replace(/^-/, ''),
    direction: field.startsWith('-') ? 'desc' as const : 'asc' as const,
  }));
  if (!result.some((field) => field.name === 'id')) {
    result.push({ name: 'id', direction: result[0]!.direction });
  }
  return result;
}

function validateBackfillId(backfillId: number): void {
  if (!Number.isSafeInteger(backfillId) || backfillId < 1) {
    throw new RangeError('Backfill ID must be a positive safe integer.');
  }
}

function validateBackfillOptions(options: BackfillOptions): void {
  if (typeof options.dagId !== 'string' || options.dagId.length === 0) {
    throw new TypeError('Backfill DAG ID must not be empty.');
  }
  if (!(options.fromDate instanceof Date) || Number.isNaN(options.fromDate.getTime())) {
    throw new TypeError('Backfill fromDate must be a valid Date.');
  }
  if (!(options.toDate instanceof Date) || Number.isNaN(options.toDate.getTime())) {
    throw new TypeError('Backfill toDate must be a valid Date.');
  }
  if (options.fromDate.getTime() > options.toDate.getTime()) {
    throw new RangeError('Backfill fromDate must be at or before toDate.');
  }
  if (
    options.reprocessBehavior !== undefined &&
    options.reprocessBehavior !== 'none' &&
    options.reprocessBehavior !== 'failed' &&
    options.reprocessBehavior !== 'completed'
  ) {
    throw new TypeError('Backfill reprocessBehavior must be none, failed, or completed.');
  }
  validateMaxActiveRuns(options.maxActiveRuns ?? 10);
  if (options.runBackwards !== undefined && typeof options.runBackwards !== 'boolean') {
    throw new TypeError('Backfill runBackwards must be a boolean.');
  }
  if (options.runOnLatestVersion !== undefined && typeof options.runOnLatestVersion !== 'boolean') {
    throw new TypeError('Backfill runOnLatestVersion must be a boolean.');
  }
  if (options.drainDag !== undefined && typeof options.drainDag !== 'boolean') {
    throw new TypeError('Backfill drainDag must be a boolean.');
  }
}

function isLegacyPartitionBatchKey(batchKey: string, partitionKey: string): boolean {
  try {
    const previous: unknown = JSON.parse(batchKey);
    return Array.isArray(previous) && previous.length === 2 && previous[0] === partitionKey &&
      typeof previous[1] === 'string';
  } catch {
    return false;
  }
}

async function getCurrentPartitionedAssetFingerprint(
  transaction: Transaction<MetadataDatabase>, dagId: string,
): Promise<string | null> {
  const row = await transaction.selectFrom('dags').select('definition_json')
    .where('dag_id', '=', dagId).executeTakeFirst();
  if (row === undefined) return null;
  const definition = parseJson<DAGDefinition>(row.definition_json, 'DAG definition');
  return getPartitionedAssetFingerprint(definition.timetableDefinition, definition.assetScheduleDefinition);
}

async function getPendingPartitionEventRuns(
  transaction: Transaction<MetadataDatabase>, dagId: string, partitionKey: string, eventIds: readonly string[],
): Promise<Map<string, number>> {
  const runsByEvent = new Map<string, number>();
  for (let offset = 0; offset < eventIds.length; offset += 500) {
    const rows = await transaction.selectFrom('asset_partition_key_logs as key_log')
      .innerJoin('asset_partition_dag_runs as partition_run', 'partition_run.id', 'key_log.partition_dag_run_id')
      .select(['key_log.event_id', 'partition_run.id']).distinct()
      .where('partition_run.dag_id', '=', dagId).where('partition_run.partition_key', '=', partitionKey)
      .where('partition_run.created_dag_run_id', 'is', null)
      .where('key_log.event_id', 'in', eventIds.slice(offset, offset + 500))
      .orderBy('partition_run.id', 'desc').execute();
    for (const row of rows) if (!runsByEvent.has(row.event_id)) runsByEvent.set(row.event_id, row.id);
  }
  return runsByEvent;
}

async function getConsumedPartitionEventIds(
  transaction: Transaction<MetadataDatabase>, dagId: string, partitionKey: string, eventIds: readonly string[],
): Promise<Set<string>> {
  const consumedIds = new Set<string>();
  for (let offset = 0; offset < eventIds.length; offset += 500) {
    const consumed = await transaction.selectFrom('asset_partition_key_logs as key_log')
      .innerJoin('asset_partition_dag_runs as partition_run', 'partition_run.id', 'key_log.partition_dag_run_id')
      .select('key_log.event_id').distinct()
      .where('partition_run.dag_id', '=', dagId).where('partition_run.partition_key', '=', partitionKey)
      .where('partition_run.created_dag_run_id', 'is not', null)
      .where('key_log.event_id', 'in', eventIds.slice(offset, offset + 500)).execute();
    for (const row of consumed) consumedIds.add(row.event_id);
  }
  return consumedIds;
}

async function getPendingPartitionEventTime(
  transaction: Transaction<MetadataDatabase>, pendingId: number,
): Promise<string | null> {
  const row = await transaction.selectFrom('asset_partition_key_logs as key_log')
    .innerJoin('asset_events as event', 'event.event_id', 'key_log.event_id')
    .select((expression) => expression.fn.max('event.timestamp').as('timestamp'))
    .where('key_log.partition_dag_run_id', '=', pendingId).executeTakeFirstOrThrow();
  return row.timestamp;
}

async function mergePendingPartitionBatches(
  transaction: Transaction<MetadataDatabase>, dagId: string, partitionKey: string, timestamp: string,
): Promise<void> {
  const batchKey = JSON.stringify([partitionKey]);
  const rows = (await transaction.selectFrom('asset_partition_dag_runs')
    .select(['id', 'batch_key', 'partition_date'])
    .where('dag_id', '=', dagId).where('partition_key', '=', partitionKey)
    .where('created_dag_run_id', 'is', null).orderBy('id').execute())
    .filter((row) => row.batch_key === batchKey || isLegacyPartitionBatchKey(row.batch_key, partitionKey));
  const retained = rows[0];
  if (retained === undefined || (rows.length === 1 && retained.batch_key === batchKey)) return;

  for (const row of rows.slice(1)) {
    await sql`insert into asset_partition_key_logs
      (partition_dag_run_id, event_id, reference_key, source_partition_key, target_partition_key, created_at)
      select ${retained.id}, event_id, reference_key, source_partition_key, target_partition_key, created_at
      from asset_partition_key_logs where partition_dag_run_id = ${row.id}
      on conflict (partition_dag_run_id, event_id, reference_key) do nothing`.execute(transaction);
    await transaction.deleteFrom('asset_partition_key_logs').where('partition_dag_run_id', '=', row.id).execute();
    await transaction.deleteFrom('asset_partition_dag_runs').where('id', '=', row.id).execute();
  }
  await sql`delete from asset_partition_key_logs where partition_dag_run_id = ${retained.id} and exists (
    select 1 from asset_partition_key_logs as previous_log
    inner join asset_partition_dag_runs as previous_run on previous_run.id = previous_log.partition_dag_run_id
    where previous_run.dag_id = ${dagId} and previous_run.partition_key = ${partitionKey}
      and previous_run.created_dag_run_id is not null and previous_log.event_id = asset_partition_key_logs.event_id
  )`.execute(transaction);
  const latestEvent = await getPendingPartitionEventTime(transaction, retained.id);
  if (latestEvent === null) {
    await transaction.deleteFrom('asset_partition_dag_runs').where('id', '=', retained.id).execute();
    return;
  }
  const dates = new Set(rows.flatMap((row) => row.partition_date === null ? [] : [row.partition_date]));
  await transaction.updateTable('asset_partition_dag_runs').set({
    batch_key: batchKey,
    partition_date: dates.size === 1 ? [...dates][0]! : null,
    run_after: latestEvent,
    updated_at: timestamp,
  }).where('id', '=', retained.id).execute();
}

async function getLatestBackfillRuns(
  db: Kysely<MetadataDatabase>, dagId: string, runInfos: readonly DagRunInfo[],
): Promise<(info: DagRunInfo) => Selectable<MetadataDatabase['dag_runs']> | undefined> {
  const byDate = new Map<string, Selectable<MetadataDatabase['dag_runs']>>();
  const byPartition = new Map<string, Selectable<MetadataDatabase['dag_runs']>>();
  const byPartitionDate = new Map<string, Selectable<MetadataDatabase['dag_runs']>>();
  const dates = [...new Set(runInfos.filter((info) => info.partitionKey == null && info.partitionDate == null)
    .flatMap((info) => info.logicalDate === null ? [] : [info.logicalDate.toISOString()]))];
  const partitions = [...new Set(runInfos.flatMap((info) => info.partitionKey == null ? [] : [info.partitionKey]))];
  const partitionDates = [...new Set(runInfos.flatMap((info) => info.partitionDate == null ? [] : [info.partitionDate.toISOString()]))];
  for (let offset = 0; offset < dates.length; offset += 500) {
    const rows = await db.selectFrom('dag_runs').selectAll().where('dag_id', '=', dagId)
      .where('logical_date', 'in', dates.slice(offset, offset + 500))
      .orderBy('queued_at', 'desc').orderBy('id', 'desc').execute();
    for (const row of rows) {
      if (row.logical_date !== null && !byDate.has(row.logical_date)) byDate.set(row.logical_date, row);
    }
  }
  for (let offset = 0; offset < partitions.length; offset += 500) {
    const rows = await db.selectFrom('dag_runs').selectAll().where('dag_id', '=', dagId)
      .where('partition_key', 'in', partitions.slice(offset, offset + 500))
      .orderBy('queued_at', 'desc').orderBy('id', 'desc').execute();
    for (const row of rows) {
      if (row.partition_key !== null && !byPartition.has(row.partition_key)) byPartition.set(row.partition_key, row);
    }
  }
  for (let offset = 0; offset < partitionDates.length; offset += 500) {
    const rows = await db.selectFrom('dag_runs').selectAll().where('dag_id', '=', dagId)
      .where('partition_date', 'in', partitionDates.slice(offset, offset + 500))
      .orderBy('queued_at', 'desc').orderBy('id', 'desc').execute();
    for (const row of rows) {
      if (row.partition_date !== null && !byPartitionDate.has(row.partition_date)) {
        byPartitionDate.set(row.partition_date, row);
      }
    }
  }
  return (info) => {
    if (info.partitionDate != null) {
      const match = byPartitionDate.get(info.partitionDate.toISOString());
      if (match !== undefined) return match;
      const legacy = info.partitionKey == null ? undefined : byPartition.get(info.partitionKey);
      return legacy?.partition_date === null ? legacy : undefined;
    }
    if (info.partitionKey != null) return byPartition.get(info.partitionKey);
    return info.logicalDate === null ? undefined : byDate.get(info.logicalDate.toISOString());
  };
}

function getBackfillSkipReason(
  state: MetadataDatabase['dag_runs']['state'] | null,
  behavior: BackfillReprocessBehavior,
): 'in flight' | 'already exists' | null {
  if (state === null) {
    return null;
  }
  if (state === 'queued' || state === 'running') {
    return 'in flight';
  }
  if (behavior === 'none') {
    return 'already exists';
  }
  if (behavior === 'failed') {
    return state === 'failed' ? null : 'already exists';
  }
  return state === 'failed' || state === 'success' ? null : 'already exists';
}

function mapPoolConfiguration(row: MetadataDatabase['pools']): PoolConfiguration {
  return Object.freeze({
    poolName: row.pool_name,
    slots: row.slots,
    description: row.description,
    includeDeferred: row.include_deferred === 1,
    teamName: row.team_name,
  });
}

function validatePoolConfiguration(pool: PoolConfiguration): void {
  validatePoolName(pool.poolName);
  validatePoolSlots(pool.slots);
  if (pool.teamName != null) validateTeamName(pool.teamName);
  if (pool.description !== null && typeof pool.description !== 'string') {
    throw new TypeError('Pool description must be a string or null.');
  }
  if (typeof pool.includeDeferred !== 'boolean') {
    throw new TypeError('Pool includeDeferred must be a boolean.');
  }
}

function validatePoolName(poolName: string): void {
  if (typeof poolName !== 'string' || poolName.trim().length === 0 || poolName.length > 256) {
    throw new TypeError('Pool name must be 1–256 characters.');
  }
}

function validatePoolSlots(slots: number): void {
  if (!Number.isSafeInteger(slots) || slots < -1) {
    throw new RangeError('Pool slots must be -1 or a non-negative safe integer.');
  }
}

function withPoolUsage(
  pool: PoolConfiguration,
  usage: PoolUsage | undefined,
): PoolRecord {
  const runningSlots = usage?.runningSlots ?? 0;
  const deferredSlots = usage?.deferredSlots ?? 0;
  const queuedSlots = usage?.queuedSlots ?? 0;
  const occupiedSlots = runningSlots + queuedSlots + (pool.includeDeferred ? deferredSlots : 0);
  const scheduledSlots = usage?.scheduledSlots ?? 0;
  return Object.freeze({
    ...pool,
    occupiedSlots,
    runningSlots,
    queuedSlots,
    scheduledSlots,
    deferredSlots,
    openSlots: pool.slots === -1 ? -1 : pool.slots - occupiedSlots,
  });
}

async function upsertCurrentTaskInstance(
  transaction: Transaction<MetadataDatabase>,
  instance: TaskInstance,
  dagVersionId: string | null,
  updatedAt: Date,
): Promise<void> {
  const result = await transaction.insertInto('task_instances')
    .values(toTaskInstanceRow(instance, dagVersionId, updatedAt))
    .onConflict((conflict) => conflict
      .columns(['dag_id', 'run_id', 'task_id', 'map_index'])
      .doUpdateSet(toTaskInstanceUpdate(instance, dagVersionId, updatedAt))
      .where('task_instances.is_current', '=', 1))
    .executeTakeFirst();
  if (result.numInsertedOrUpdatedRows === 0n) {
    throw new Error('The task instance belongs to a replaced loop iteration.');
  }
}

function toTaskInstanceRow(
  instance: TaskInstance,
  dagVersionId: string | null,
  updatedAt: Date = instance.updatedAt ?? new Date(),
): Selectable<MetadataDatabase['task_instances']> {
  const storageTaskId = encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex);
  return {
    dag_id: instance.dagId,
    run_id: instance.runId,
    task_id: storageTaskId,
    map_index: instance.mapIndex,
    is_current: 1,
    dag_version_id: dagVersionId,
    state: instance.state,
    try_number: instance.tryNumber,
    max_tries: instance.maxTries,
    next_run_at: instance.nextRunAt?.toISOString() ?? null,
    reschedule_count: instance.rescheduleCount ?? 0,
    reschedule_started_at: instance.rescheduleStartedAt?.toISOString() ?? null,
    retry_reason: instance.retryReason ?? null,
    start_date: instance.startDate?.toISOString() ?? null,
    end_date: instance.endDate?.toISOString() ?? null,
    hostname: instance.hostname ?? null,
    unixname: instance.unixname ?? null,
    pid: instance.pid ?? null,
    queued_when: instance.queuedWhen?.toISOString() ?? null,
    scheduled_when: instance.scheduledWhen?.toISOString() ?? null,
    trigger_api_id: instance.state === 'deferred' ? instance.trigger?.id ?? null : null,
    trigger_type: instance.state === 'deferred' ? instance.trigger?.classpath ?? null : null,
    trigger_created_at: instance.state === 'deferred' ? instance.trigger?.createdAt.toISOString() ?? null : null,
    triggerer_instance_id: instance.state === 'deferred' ? instance.trigger?.triggererInstanceId ?? null : null,
    updated_at: updatedAt.toISOString(),
    duration_ms: instance.durationMs,
    result_json: serializeOptionalJson(instance.result, 'task result'),
    error_json: serializeOptionalJson(instance.error, 'task error'),
    rendered_map_index: instance.renderedMapIndex ?? null,
    rendered_fields_json: instance.renderedFields == null ? null
      : serializeJson(sanitizeRenderedFields(instance.renderedFields), 'rendered task fields'),
    note: instance.note ?? null,
    executor: instance.executor ?? 'LocalExecutor',
    queue: instance.queue,
    pool_name: instance.pool,
    pool_slots: instance.poolSlots,
  };
}

function toTaskInstanceUpdate(
  instance: TaskInstance,
  dagVersionId: string | null,
  updatedAt: Date = instance.updatedAt ?? new Date(),
): Partial<Omit<Selectable<MetadataDatabase['task_instances']>, 'dag_id' | 'run_id' | 'task_id' | 'map_index'>> {
  return {
    dag_version_id: dagVersionId,
    state: instance.state,
    try_number: instance.tryNumber,
    max_tries: instance.maxTries,
    next_run_at: instance.nextRunAt?.toISOString() ?? null,
    reschedule_count: instance.rescheduleCount ?? 0,
    reschedule_started_at: instance.rescheduleStartedAt?.toISOString() ?? null,
    retry_reason: instance.retryReason ?? null,
    start_date: instance.startDate?.toISOString() ?? null,
    end_date: instance.endDate?.toISOString() ?? null,
    hostname: instance.hostname ?? null,
    unixname: instance.unixname ?? null,
    pid: instance.pid ?? null,
    queued_when: instance.queuedWhen?.toISOString() ?? null,
    scheduled_when: instance.scheduledWhen?.toISOString() ?? null,
    ...(instance.state === 'deferred' && instance.trigger == null ? {} : {
      trigger_api_id: instance.state === 'deferred' ? instance.trigger?.id ?? null : null,
      trigger_type: instance.state === 'deferred' ? instance.trigger?.classpath ?? null : null,
      trigger_created_at: instance.state === 'deferred' ? instance.trigger?.createdAt.toISOString() ?? null : null,
      triggerer_instance_id: instance.state === 'deferred' ? instance.trigger?.triggererInstanceId ?? null : null,
    }),
    updated_at: updatedAt.toISOString(),
    duration_ms: instance.durationMs,
    result_json: serializeOptionalJson(instance.result, 'task result'),
    error_json: serializeOptionalJson(instance.error, 'task error'),
    rendered_map_index: instance.renderedMapIndex ?? null,
    ...(instance.note === undefined ? {} : { note: instance.note }),
    executor: instance.executor ?? 'LocalExecutor',
    queue: instance.queue,
    pool_name: instance.pool,
    pool_slots: instance.poolSlots,
  };
}

function mapDagRun(row: Selectable<MetadataDatabase['dag_runs']>): DagRun {
  return Object.freeze({
    dagId: row.dag_id,
    runId: row.run_id,
    createdDagVersionId: row.created_dag_version_id,
    executionDagVersionId: row.execution_dag_version_id,
    runType: row.run_type,
    triggeredBy: row.triggered_by,
    triggeringUserName: row.triggering_user_name,
    state: row.state,
    queuedAt: new Date(row.queued_at),
    logicalDate: row.logical_date === null ? null : new Date(row.logical_date),
    partitionKey: row.partition_key,
    partitionDate: row.partition_date === null ? null : new Date(row.partition_date),
    dataIntervalStart: row.data_interval_start === null ? null : new Date(row.data_interval_start),
    dataIntervalEnd: row.data_interval_end === null ? null : new Date(row.data_interval_end),
    runAfter: new Date(row.run_after),
    startDate: row.state === 'queued' || row.start_date === null ? null : new Date(row.start_date),
    endDate: row.end_date === null ? null : new Date(row.end_date),
    bundleName: row.bundle_name,
    bundleVersion: row.bundle_version,
    bundleVersioningDisabled: row.bundle_versioning_disabled === 1,
  });
}

function mapDagRunDeadlineRecord(
  row: Selectable<MetadataDatabase['dag_run_deadlines']>,
): DagRunDeadlineRecord {
  const intervalMs = Number(row.interval_ms);
  if (!Number.isSafeInteger(intervalMs)) {
    throw new TypeError('Stored DAG run deadline interval is not a safe integer.');
  }
  return Object.freeze({
    dagId: row.dag_id,
    runId: row.run_id,
    name: row.deadline_name,
    reference: parseJson<import('../deadlines.js').DeadlineReferenceDefinition>(
      row.reference_json,
      'DAG run deadline reference',
    ),
    intervalMs,
    callbackKind: row.callback_kind,
    queue: row.queue,
    deadlineAt: row.deadline_at === null ? null : new Date(row.deadline_at),
    nextAttemptAt: row.next_attempt_at === null ? null : new Date(row.next_attempt_at),
    state: row.state,
    attempts: row.attempts,
    leaseOwner: row.lease_owner,
    leaseExpiresAt: row.lease_expires_at === null ? null : new Date(row.lease_expires_at),
    lastError: row.last_error_json === null
      ? null
      : parseJson<import('../types.js').TaskFailure>(row.last_error_json, 'DAG run deadline error'),
    completedAt: row.completed_at === null ? null : new Date(row.completed_at),
  });
}

function mapDagRunRecord(row: Selectable<MetadataDatabase['dag_runs']>): DagRunRecord {
  return Object.freeze({
    id: row.id,
    dagRun: mapDagRun(row),
    conf: parseJson<Readonly<Record<string, unknown>>>(row.conf_json, 'DAG run configuration'),
    note: row.note,
    backfillId: row.backfill_id,
  });
}

function mapBackfillRecord(row: Selectable<MetadataDatabase['backfills']>): BackfillRecord {
  const behavior = row.reprocess_behavior;
  if (behavior !== 'none' && behavior !== 'failed' && behavior !== 'completed') {
    throw new TypeError(`Stored backfill has an unsupported reprocess behavior: ${behavior}.`);
  }
  const state = row.state;
  if (state !== 'active' && state !== 'completed' && state !== 'cancelled') {
    throw new TypeError(`Stored backfill has an unsupported state: ${state}.`);
  }
  return Object.freeze({
    id: row.id,
    dagId: row.dag_id,
    fromDate: new Date(row.from_date),
    toDate: new Date(row.to_date),
    dagRunConf: parseJson<Readonly<Record<string, unknown>>>(row.dag_run_conf_json, 'DAG run configuration'),
    reprocessBehavior: behavior,
    maxActiveRuns: row.max_active_runs,
    runBackwards: row.run_backwards === 1,
    runOnLatestVersion: row.run_on_latest_version === 1,
    isPaused: row.is_paused === 1,
    state,
    createdAt: new Date(row.created_at),
    updatedAt: new Date(row.updated_at),
    completedAt: row.completed_at === null ? null : new Date(row.completed_at),
  });
}

function mapBackfillDagRunRecord(row: {
  readonly id: number;
  readonly backfill_id: number;
  readonly dag_id: string;
  readonly run_id: string | null;
  readonly logical_date: string | null;
  readonly sort_ordinal: number;
  readonly exception_reason: string | null;
  readonly dag_run_state: DagRunState | null;
  readonly partition_key: string | null;
  readonly partition_date: string | null;
}): BackfillDagRunRecord {
  return Object.freeze({
    id: row.id,
    backfillId: row.backfill_id,
    dagId: row.dag_id,
    dagRunId: row.run_id,
    logicalDate: row.logical_date === null ? null : new Date(row.logical_date),
    partitionKey: row.partition_key,
    partitionDate: row.partition_date === null ? null : new Date(row.partition_date),
    sortOrdinal: row.sort_ordinal,
    exceptionReason: row.exception_reason,
    dagRunState: row.dag_run_state,
  });
}

function mapHITLDetail(row: MetadataDatabase['hitl_details']): HITLDetailRecord {
  const identity = decodeStoredTaskId(row.task_id);
  return Object.freeze({
    dagId: row.dag_id,
    runId: row.run_id,
    taskId: identity.taskId,
    mapIndex: row.map_index,
    regionId: row.region_id ?? identity.regionId,
    regionIndex: row.region_index ?? identity.regionIndex,
    tryNumber: row.try_number,
    requestIndex: row.request_index,
    subject: row.subject,
    options: parseJson<readonly string[]>(row.options_json, 'HITL options'),
    body: row.body,
    defaults: row.defaults_json === null ? null : parseJson<readonly string[]>(row.defaults_json, 'HITL defaults'),
    multiple: row.multiple === 1,
    params: parseJson<Readonly<Record<string, JsonValue>>>(row.params_json, 'HITL params'),
    assignedUsers: parseJson<readonly HITLUser[]>(row.assigned_users_json, 'HITL assigned users'),
    createdAt: new Date(row.created_at),
    respondedAt: row.responded_at === null ? null : new Date(row.responded_at),
    respondedByUser: row.responded_by_json === null
      ? null
      : parseJson<HITLUser>(row.responded_by_json, 'HITL respondent'),
    chosenOptions: row.chosen_options_json === null
      ? null
      : parseJson<readonly string[]>(row.chosen_options_json, 'HITL chosen options'),
    paramsInput: parseJson<Readonly<Record<string, JsonValue>>>(row.params_input_json, 'HITL params_input') ?? {},
    timedOut: row.timed_out === 1,
    responseReceived: row.responded_at !== null,
  });
}

async function listHITLResumeResponses(
  transaction: Transaction<MetadataDatabase>,
  identity: {
    readonly dagId: string;
    readonly runId: string;
    readonly taskId: string;
    readonly mapIndex: number;
    readonly tryNumber: number;
  },
): Promise<readonly import('../hitl.js').HITLResumeResponse[]> {
  const rows = await transaction
    .selectFrom('hitl_details')
    .selectAll()
    .where('dag_id', '=', identity.dagId)
    .where('run_id', '=', identity.runId)
    .where('task_id', '=', identity.taskId)
    .where('map_index', '=', identity.mapIndex)
    .where('try_number', '=', identity.tryNumber)
    .orderBy('request_index')
    .execute();
  return Object.freeze(rows
    .filter((row) => row.responded_at !== null || row.timed_out === 1)
    .map((row) => {
      if (row.timed_out === 1 && row.chosen_options_json === null) {
        return Object.freeze({ requestIndex: row.request_index, error: 'HITL response timed out.' });
      }
      return Object.freeze({
        requestIndex: row.request_index,
        response: Object.freeze({
          chosenOptions: row.chosen_options_json === null
            ? []
            : parseJson<readonly string[]>(row.chosen_options_json, 'HITL chosen options'),
          paramsInput: parseJson<Readonly<Record<string, JsonValue>>>(row.params_input_json, 'HITL params_input'),
          respondedAt: row.responded_at,
          respondedByUser: row.responded_by_json === null
            ? null
            : parseJson<HITLUser>(row.responded_by_json, 'HITL respondent'),
          timedOut: row.timed_out === 1,
        }),
      });
    }));
}

function serializeTaskTriggerArguments(args: Readonly<Record<string, JsonValue>>): string {
  const serialized = serializeJson(args, 'trigger arguments');
  const encrypted = encryptFernetValue(serialized);
  return encrypted.encrypted ? serializeJson(encrypted.value, 'encrypted trigger arguments') : serialized;
}

function parseTaskTriggerArguments(serialized: string): Readonly<Record<string, JsonValue>> {
  const value = parseJson<Readonly<Record<string, JsonValue>> | string>(serialized, 'trigger arguments');
  return typeof value === 'string'
    ? parseJson<Readonly<Record<string, JsonValue>>>(decryptFernetValue(value), 'trigger arguments')
    : value;
}

function mapTaskTrigger(row: MetadataDatabase['task_triggers']): TaskTriggerRecord {
  const identity = decodeStoredTaskId(row.task_id);
  return Object.freeze({
    triggerId: row.trigger_id,
    dagId: row.dag_id,
    runId: row.run_id,
    ...identity,
    mapIndex: row.map_index,
    specification: normalizeTriggerSpecification({
      type: row.trigger_type,
      args: parseTaskTriggerArguments(row.args_json),
    }),
    state: row.state,
    event: row.event_json === null ? null : parseJson<JsonValue>(row.event_json, 'trigger event'),
    error: row.error_json === null ? null : parseJson<TaskFailure>(row.error_json, 'trigger error'),
    timeoutAt: row.timeout_at === null ? null : new Date(row.timeout_at),
    timeoutError: row.timeout_error_json == null ? null : parseJson<TaskFailure>(row.timeout_error_json, 'trigger timeout error'),
    leaseOwner: row.lease_owner,
    leaseExpiresAt: row.lease_expires_at === null ? null : new Date(row.lease_expires_at),
    createdAt: new Date(row.created_at),
  });
}

async function insertTaskTriggerLog(
  db: Kysely<MetadataDatabase>, triggerId: string,
  event: MetadataDatabase['task_trigger_logs']['event'], timestamp: Date,
): Promise<void> {
  await db.insertInto('task_trigger_logs').values({
    trigger_id: triggerId, event, created_at: timestamp.toISOString(),
  }).execute();
}

async function insertDeadlineCallbackLog(
  db: Kysely<MetadataDatabase>, callbackId: string,
  event: MetadataDatabase['deadline_callback_trigger_logs']['event'], timestamp: Date,
): Promise<void> {
  await db.insertInto('deadline_callback_trigger_logs').values({
    callback_id: callbackId, event, created_at: timestamp.toISOString(),
  }).execute();
}

async function updateDeadlineWithLog(
  db: Kysely<MetadataDatabase>, dagId: string, runId: string, name: string, owner: string,
  values: UpdateObject<MetadataDatabase, 'dag_run_deadlines'>, event: 'fired' | 'failed' | 'released', timestamp: Date,
): Promise<boolean> {
  return db.transaction().execute(async (transaction) => {
    const result = await transaction.updateTable('dag_run_deadlines').set({ ...values, triggerer_instance_id: null })
      .where('dag_id', '=', dagId).where('run_id', '=', runId).where('deadline_name', '=', name)
      .where('state', '=', 'running').where('lease_owner', '=', owner)
      .where('lease_expires_at', '>', new Date().toISOString()).executeTakeFirst();
    if (result.numUpdatedRows === 0n) return false;
    const callback = await transaction.selectFrom('deadline_callback_triggers')
      .innerJoin('dag_run_deadlines', (join) => join
        .onRef('dag_run_deadlines.dag_id', '=', 'deadline_callback_triggers.dag_id')
        .onRef('dag_run_deadlines.run_id', '=', 'deadline_callback_triggers.run_id')
        .onRef('dag_run_deadlines.deadline_name', '=', 'deadline_callback_triggers.deadline_name'))
      .select('deadline_callback_triggers.callback_id')
      .where('deadline_callback_triggers.dag_id', '=', dagId).where('deadline_callback_triggers.run_id', '=', runId)
      .where('deadline_callback_triggers.deadline_name', '=', name).where('dag_run_deadlines.callback_kind', '=', 'async')
      .executeTakeFirst();
    if (callback !== undefined) await insertDeadlineCallbackLog(transaction, callback.callback_id, event, timestamp);
    return true;
  });
}

function validateTriggerLogMessage(message: string): void {
  if (typeof message !== 'string' || message.trim().length === 0 || message.length > 8192) {
    throw new TypeError('Trigger log messages must contain 1 to 8192 characters.');
  }
}

async function insertWatcherTriggerLog(
  db: Kysely<MetadataDatabase>, watcherId: string,
  event: MetadataDatabase['asset_watcher_trigger_logs']['event'], timestamp: string, message?: string,
): Promise<void> {
  await db.insertInto('asset_watcher_trigger_logs').values({
    watcher_id: watcherId, event, created_at: timestamp, message: message ?? null,
  }).execute();
}

async function updateWatcherWithLog(
  db: Kysely<MetadataDatabase>, watcherId: string, owner: string,
  values: UpdateObject<MetadataDatabase, 'asset_watchers'>, event: 'released' | 'failed', timestamp: string,
): Promise<boolean> {
  return db.transaction().execute(async (transaction) => {
    const result = await transaction.updateTable('asset_watchers').set({ ...values, triggerer_instance_id: null })
      .where('watcher_id', '=', watcherId).where('state', '=', 'running')
      .where('lease_owner', '=', owner).where('lease_expires_at', '>', new Date().toISOString()).executeTakeFirst();
    if (result.numUpdatedRows === 0n) return false;
    await insertWatcherTriggerLog(transaction, watcherId, event, timestamp);
    return true;
  });
}

function mapTaskLoopTrajectoryRecord(
  row: MetadataDatabase['task_loop_trajectories'],
): TaskLoopTrajectoryRecord {
  return Object.freeze({
    dagId: row.dag_id,
    runId: row.run_id,
    groupId: row.group_id,
    regionId: row.region_id,
    trajectory: row.trajectory,
    forkedFromRegionId: row.forked_from_region_id,
    resumesFromIndex: row.resumes_from_index,
    supersededAt: row.superseded_at === null ? null : new Date(row.superseded_at),
    createdAt: new Date(row.created_at),
  });
}

function validateTaskLoopTrajectoryRecord(record: TaskLoopTrajectoryRecord): void {
  validateNonEmptyString(record.dagId, 'DAG identifier', 250);
  validateNonEmptyString(record.runId, 'DAG run identifier', 250);
  validateNonEmptyString(record.groupId, 'Task group identifier', 250);
  validateNonEmptyString(record.regionId, 'Loop region identifier', 250);
  if (record.regionId.includes('\u001f')) {
    throw new TypeError('Loop region ID must not include the stored-task separator.');
  }
  if (!Number.isSafeInteger(record.trajectory) || record.trajectory < 1) {
    throw new RangeError('Loop trajectory must be a positive safe integer.');
  }
  if (record.trajectory === 1) {
    if (record.forkedFromRegionId !== null || record.resumesFromIndex !== null) {
      throw new TypeError('The first loop trajectory cannot have a parent region or resume index.');
    }
  } else if (
    record.forkedFromRegionId === null || record.forkedFromRegionId.length === 0 ||
    !Number.isSafeInteger(record.resumesFromIndex) || (record.resumesFromIndex ?? 0) < 2
  ) {
    throw new TypeError('A replacement loop trajectory requires its parent region and resume index.');
  }
  if (!(record.createdAt instanceof Date) || Number.isNaN(record.createdAt.getTime())) {
    throw new TypeError('Loop trajectory creation time must be a valid Date.');
  }
  if (record.supersededAt !== null &&
      (!(record.supersededAt instanceof Date) || Number.isNaN(record.supersededAt.getTime()))) {
    throw new TypeError('Loop trajectory superseded time must be a valid Date or null.');
  }
}

function mapTaskWorkloadRecord(row: MetadataDatabase['task_workloads']): TaskWorkloadRecord {
  if (
    row.state !== 'queued' && row.state !== 'running' && row.state !== 'cancelling' &&
    row.state !== 'succeeded' && row.state !== 'failed' && row.state !== 'cancelled'
  ) {
    throw new TypeError(`Stored task workload has an unsupported state: ${row.state}.`);
  }
  return Object.freeze({
    workloadId: row.workload_id,
    dagId: row.dag_id,
    runId: row.run_id,
    ...decodeStoredTaskId(row.task_id),
    executor: row.executor,
    mapIndex: row.map_index,
    tryNumber: row.try_number,
    bundleName: row.bundle_name,
    bundleVersion: row.bundle_version,
    payload: row.payload,
    queue: row.queue,
    state: row.state,
    workerId: row.worker_id,
    leaseExpiresAt: row.lease_expires_at === null ? null : new Date(row.lease_expires_at),
    resultPayload: row.result_payload,
    payloadUploadId: row.payload_upload_id,
    payloadChunkCount: row.payload_chunk_count,
    payloadSha256: row.payload_sha256,
    resultUploadId: row.result_upload_id,
    resultChunkCount: row.result_chunk_count,
    resultPayloadSha256: row.result_payload_sha256,
    createdAt: new Date(row.created_at),
    updatedAt: new Date(row.updated_at),
    finishedAt: row.finished_at === null ? null : new Date(row.finished_at),
  });
}

function mapVariableRecord(row: Selectable<MetadataDatabase['variables']>): VariableRecord {
  return Object.freeze({
    key: row.variable_key,
    value: row.is_encrypted === 1 ? decryptFernetValue(row.value) : row.value,
    isEncrypted: row.is_encrypted === 1,
    description: row.description,
    updatedAt: new Date(row.updated_at),
    teamName: row.team_name,
  });
}

function mapConnectionRecord(row: Selectable<MetadataDatabase['connections']>): ConnectionRecord {
  const password = row.password === null
    ? null
    : row.is_encrypted === 1
      ? decryptFernetValue(row.password)
      : row.password;
  const extraJson = row.extra === null
    ? null
    : row.is_extra_encrypted === 1
      ? decryptFernetValue(row.extra)
      : row.extra;
  return Object.freeze({
    id: row.id,
    connectionId: row.conn_id,
    connType: row.conn_type,
    description: row.description,
    host: row.host,
    login: row.login,
    schema: row.schema,
    password,
    port: row.port,
    extra: parseConnectionExtra(extraJson),
    teamName: row.team_name,
    isEncrypted: row.is_encrypted === 1,
    isExtraEncrypted: row.is_extra_encrypted === 1,
  });
}

function parseConnectionExtra(value: string | null): Readonly<Record<string, unknown>> | null {
  if (value === null) {
    return null;
  }
  const parsed: unknown = JSON.parse(value);
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new TypeError('Stored Airflow connection extra must be a JSON object.');
  }
  return Object.freeze(structuredClone(parsed as Record<string, unknown>));
}

function connectionSortValue(connection: ConnectionRecord, field: string): string | number | null {
  switch (field) {
    case 'conn_id':
    case 'connection_id': return connection.connectionId;
    case 'conn_type': return connection.connType;
    case 'description': return connection.description;
    case 'host': return connection.host;
    case 'port': return connection.port;
    case 'id': return connection.id;
    case 'team_name': return connection.teamName;
    default: return null;
  }
}

function mapAssetWatcherRecord(row: MetadataDatabase['asset_watchers']): AssetWatcherRecord {
  const trigger = normalizeEventTriggerSpecification({
    type: row.trigger_type,
    args: parseJson<Readonly<Record<string, JsonValue>>>(row.args_json, 'asset watcher trigger arguments'),
    eventDriven: true,
  });
  return Object.freeze({
    watcherId: row.watcher_id,
    asset: Object.freeze({
      uri: row.asset_uri,
      name: row.asset_name,
      extra: parseJson<Readonly<Record<string, unknown>>>(row.asset_extra_json, 'asset extra'),
      watchers: Object.freeze([]),
    }),
    name: row.watcher_name,
    specification: trigger,
    state: row.state,
    consecutiveFailures: row.consecutive_failures,
    nextAttemptAt: row.next_attempt_at === null ? null : new Date(row.next_attempt_at),
    error: row.error_json === null ? null : parseJson<TaskFailure>(row.error_json, 'asset watcher error'),
    leaseOwner: row.lease_owner,
    leaseExpiresAt: row.lease_expires_at === null ? null : new Date(row.lease_expires_at),
    createdAt: new Date(row.created_at),
    updatedAt: new Date(row.updated_at),
  });
}

function taskInstanceIdentity(
  target: Pick<TaskInstanceClearTarget, 'dagId' | 'runId' | 'taskId' | 'mapIndex'> &
    Partial<Pick<TaskInstanceClearTarget, 'regionId' | 'regionIndex'>>,
): string {
  return JSON.stringify([
    target.dagId,
    target.runId,
    target.taskId,
    target.mapIndex,
    target.regionId ?? null,
    target.regionIndex ?? null,
  ]);
}

class TaskInstanceClearConflictError extends Error {
  readonly taskInstances: readonly TaskInstance[];

  constructor(taskInstances: readonly TaskInstance[]) {
    super('Task instances changed while the clear was being applied.');
    this.taskInstances = taskInstances;
  }
}

class TaskInstancePatchConflictError extends Error {}

class DagRunStateMutationConflictError extends Error {}

function dagRunIdentity(dagId: string, runId: string): string {
  return JSON.stringify([dagId, runId]);
}

async function clearDagSchedulePreview(transaction: Transaction<MetadataDatabase>, dagId: string): Promise<void> {
  await transaction.updateTable('dags').set({ next_run_info_json: null })
    .where('dag_id', '=', dagId).where('next_run_info_json', 'is not', null).execute();
}

function resolvePreviewTimetable(definition: DAGDefinition): Timetable | null {
  const timetable = definition.timetableDefinition ?? inferTimetableDefinition(
    definition.schedule, definition.scheduleDescription, definition.timezone,
  );
  return deserializeTimetable(timetable, definition.assetScheduleDefinition);
}

async function selectLastAutomatedRun(
  db: Kysely<MetadataDatabase>, dagId: string, partitioned: boolean, timetable: Timetable | null = null,
): Promise<Selectable<MetadataDatabase['dag_runs']> | undefined> {
  const query = db.selectFrom('dag_runs').selectAll().where('dag_id', '=', dagId);
  if (!partitioned) {
    return query.where('run_type', 'in', ['scheduled', 'backfill']).where('logical_date', 'is not', null)
      .orderBy('logical_date', 'desc').orderBy('id', 'desc').executeTakeFirst();
  }
  const partitionRuns = query.where((expression) => expression.or([
    expression('partition_key', 'is not', null), expression('logical_date', 'is', null),
  ]));
  const scheduled = await partitionRuns.where('run_type', '=', 'scheduled')
    .orderBy('run_after', 'desc').orderBy('id', 'desc').executeTakeFirst();
  const backfill = await partitionRuns.where('run_type', '=', 'backfill')
    .orderBy(sql`coalesce(partition_date, run_after)`, 'desc').orderBy('id', 'desc').executeTakeFirst();
  if (scheduled === undefined) return backfill;
  if (backfill === undefined) return scheduled;
  let scheduledDate = scheduled.partition_date ?? scheduled.run_after;
  if (scheduled.partition_date === null && timetable instanceof CronPartitionTimetable) {
    const shifted = shiftCronOccurrenceWithinSchedule(
      timetable.expression, new Date(scheduled.run_after), timetable.runOffset, timetable.timezone,
    );
    if (shifted.remaining === 0) scheduledDate = shifted.date.toISOString();
  }
  return scheduledDate >= (backfill.partition_date ?? backfill.run_after) ? scheduled : backfill;
}

async function calculateDagSchedulePreview(
  transaction: Transaction<MetadataDatabase>,
  definition: DAGDefinition,
  timetable: Timetable | null,
  now: Date,
  cursor: string | null,
  deferTimetableErrors = false,
): Promise<string | null> {
  if (timetable === null) return null;
  const row = await selectLastAutomatedRun(transaction, definition.dagId, timetable.partitioned === true, timetable);
  const lastRun = row === undefined ? null : automatedRunInfo(mapDagRun(row), timetable);
  const evaluatedAt = cursor !== null && usesTimeScheduleCursor(timetable, definition, lastRun)
    ? new Date(cursor) : now;
  let next: DagRunInfo | null;
  try {
    next = nextScheduledRunInfo(timetable, definition, lastRun, evaluatedAt);
  } catch (error) {
    // Definition publication can proceed while the scheduler reports timetable errors.
    if (deferTimetableErrors) return null;
    throw error;
  }
  return serializeJson(next === null
    ? { noNextRun: true, calculatedAt: now.toISOString() }
    : { ...next, calculatedAt: now.toISOString() }, 'DAG schedule preview');
}

interface StoredSchedulePreview {
  readonly noNextRun?: boolean;
  readonly calculatedAt?: string;
  readonly logicalDate?: string | null;
  readonly dataInterval?: { readonly start: string; readonly end: string } | null;
  readonly runAfter?: string;
  readonly partitionKey?: string | null;
  readonly partitionDate?: string | null;
}

function readSchedulePreview(value: string): StoredSchedulePreview | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch {
    return null;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return null;
  if (Object.hasOwn(parsed, 'value')) parsed = (parsed as { value: unknown }).value;
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return null;
  const preview = parsed as StoredSchedulePreview;
  const validDate = (date: unknown): date is string => typeof date === 'string' && Number.isFinite(Date.parse(date));
  if (preview.calculatedAt !== undefined && !validDate(preview.calculatedAt)) return null;
  if (preview.noNextRun === true) return preview;
  if (!validDate(preview.runAfter) || (preview.partitionKey != null && !isValidPartitionKey(preview.partitionKey)) ||
      (preview.partitionDate != null && (!validDate(preview.partitionDate) || preview.partitionKey == null))) return null;
  if (preview.logicalDate === null) return preview.dataInterval === null ? preview : null;
  const interval = preview.dataInterval;
  if (!validDate(preview.logicalDate) || typeof interval !== 'object' || interval === null ||
      !validDate(interval.start) || !validDate(interval.end) ||
      Date.parse(preview.logicalDate) !== Date.parse(interval.start) || Date.parse(interval.end) < Date.parse(interval.start)) {
    return null;
  }
  return preview;
}

function isCurrentSchedulePreview(value: string | null, now: Date): boolean {
  if (value === null) return false;
  const preview = readSchedulePreview(value);
  if (preview === null) return false;
  return preview.calculatedAt !== undefined && Date.parse(preview.calculatedAt) <= now.getTime() &&
    (preview.noNextRun === true || (preview.runAfter !== undefined && Date.parse(preview.runAfter) > now.getTime()));
}

function sameSchedulePreview(left: string | null, right: string | null, now: Date): boolean {
  if (left === right) return true;
  if (left === null || right === null) return false;
  const first = readSchedulePreview(left);
  const second = readSchedulePreview(right);
  if (first === null || second === null) return false;
  if (typeof second.calculatedAt === 'string' && Date.parse(second.calculatedAt) > now.getTime()) return false;
  const { calculatedAt: firstTime, ...firstInfo } = first;
  const { calculatedAt: secondTime, ...secondInfo } = second;
  return firstTime !== undefined && secondTime !== undefined && JSON.stringify(firstInfo) === JSON.stringify(secondInfo);
}

function deserializeSchedulePreview(value: string | null): DagRunInfo | null {
  if (value === null) return null;
  const info = readSchedulePreview(value);
  if (info === null || info.noNextRun === true || info.runAfter === undefined) return null;
  const common = {
    runAfter: new Date(info.runAfter),
    ...(info.partitionKey === undefined ? {} : { partitionKey: info.partitionKey }),
    ...(info.partitionDate === undefined ? {} : { partitionDate: info.partitionDate === null ? null : new Date(info.partitionDate) }),
  };
  if (info.logicalDate === null && info.dataInterval === null) {
    return Object.freeze({ ...common, logicalDate: null, dataInterval: null });
  }
  if (info.logicalDate == null || info.dataInterval == null) return null;
  return Object.freeze({ ...common, logicalDate: new Date(info.logicalDate), dataInterval: Object.freeze({
    start: new Date(info.dataInterval.start), end: new Date(info.dataInterval.end),
  }) });
}

function timeScheduleDefinitionKey(definition: DAGDefinition): string {
  const timetable = definition.timetableDefinition;
  const taskBounds = definition.tasks
    .map((task) => [task.taskId, task.startDate ?? null, task.endDate ?? null] as const)
    .sort((left, right) => left[0] < right[0] ? -1 : left[0] > right[0] ? 1 : 0);
  return JSON.stringify([
    timetable, definition.timetablePeriodic, definition.catchup, definition.startDate, definition.endDate, taskBounds,
  ]);
}

function mapTaskInstanceSummary(row: Selectable<MetadataDatabase['task_instances']>): TaskInstance {
  return mapTaskInstance({ ...row, result_json: null, error_json: null });
}

function mapTaskInstance(row: Selectable<MetadataDatabase['task_instances']>): TaskInstance {
  const identity = decodeStoredTaskId(row.task_id);
  return Object.freeze({
    dagId: row.dag_id,
    runId: row.run_id,
    dagVersionId: row.dag_version_id,
    ...identity,
    mapIndex: row.map_index,
    executor: row.executor,
    state: row.state,
    tryNumber: row.try_number,
    maxTries: row.max_tries,
    nextRunAt: row.next_run_at === null ? null : new Date(row.next_run_at),
    rescheduleCount: row.reschedule_count,
    rescheduleStartedAt: row.reschedule_started_at === null ? null : new Date(row.reschedule_started_at),
    retryReason: row.retry_reason,
    queue: row.queue,
    pool: row.pool_name,
    poolSlots: row.pool_slots,
    startDate: row.start_date === null ? null : new Date(row.start_date),
    endDate: row.end_date === null ? null : new Date(row.end_date),
    hostname: row.hostname,
    unixname: row.unixname,
    pid: row.pid,
    queuedWhen: row.queued_when === null ? null : new Date(row.queued_when),
    scheduledWhen: row.scheduled_when === null ? null : new Date(row.scheduled_when),
    trigger: row.state !== 'deferred' || row.trigger_api_id === null ||
      row.trigger_type === null || row.trigger_created_at === null
      ? null
      : Object.freeze({
        id: row.trigger_api_id,
        classpath: row.trigger_type,
        createdAt: new Date(row.trigger_created_at),
        triggererInstanceId: row.triggerer_instance_id,
      }),
    updatedAt: new Date(row.updated_at),
    durationMs: row.duration_ms,
    result: row.result_json === null ? undefined : parseJson(row.result_json, 'task result'),
    error: row.error_json === null ? null : parseJson<TaskFailure>(row.error_json, 'task error'),
    renderedMapIndex: row.rendered_map_index,
    renderedFields: row.rendered_fields_json === null ? null : parseJson<Readonly<Record<string, unknown>>>(row.rendered_fields_json, 'rendered task fields'),
    note: row.note,
  });
}

function mapTaskInstanceAttempt(row: MetadataDatabase['task_instance_attempts']): TaskInstance {
  const identity = decodeStoredTaskId(row.task_id);
  return Object.freeze({
    dagId: row.dag_id,
    runId: row.run_id,
    dagVersionId: row.dag_version_id,
    ...identity,
    mapIndex: row.map_index,
    executor: row.executor,
    state: row.state,
    tryNumber: row.try_number,
    maxTries: row.max_tries,
    queue: row.queue,
    pool: row.pool_name,
    poolSlots: row.pool_slots,
    startDate: row.start_date === null ? null : new Date(row.start_date),
    endDate: row.end_date === null ? null : new Date(row.end_date),
    hostname: row.hostname,
    unixname: row.unixname,
    pid: row.pid,
    queuedWhen: row.queued_when === null ? null : new Date(row.queued_when),
    scheduledWhen: row.scheduled_when === null ? null : new Date(row.scheduled_when),
    updatedAt: row.end_date === null
      ? row.start_date === null ? null : new Date(row.start_date)
      : new Date(row.end_date),
    durationMs: row.duration_ms,
    result: row.result_json === null ? undefined : parseJson(row.result_json, 'task attempt result'),
    error: row.error_json === null ? null : parseJson<TaskFailure>(row.error_json, 'task attempt error'),
    renderedMapIndex: row.rendered_map_index,
    renderedFields: row.rendered_fields_json === null ? null : parseJson<Readonly<Record<string, unknown>>>(row.rendered_fields_json, 'rendered task fields'),
  });
}

function mapTaskStateStoreEntry(row: MetadataDatabase['task_state_store']): TaskStateStoreEntry {
  return Object.freeze({
    key: row.key,
    value: parseJson<JsonValue>(row.value_json, 'task state store value'),
    updatedAt: new Date(row.updated_at),
    expiresAt: row.expires_at === null ? null : new Date(row.expires_at),
  });
}

function mapAssetStateStoreEntry(row: MetadataDatabase['asset_state_store']): AssetStateStoreEntry {
  const lastUpdatedBy = row.last_updated_by_kind === null
    ? null
    : Object.freeze({
      kind: row.last_updated_by_kind,
      dagId: row.last_updated_by_dag_id,
      runId: row.last_updated_by_run_id,
      taskId: row.last_updated_by_task_id,
      mapIndex: row.last_updated_by_map_index,
      taskInstanceId: row.last_updated_by_task_instance_id,
      regionId: row.last_updated_by_region_id,
      regionIndex: row.last_updated_by_region_index,
      tryNumber: row.last_updated_by_try_number,
    });
  return Object.freeze({
    key: row.key,
    value: parseJson<JsonValue>(row.value_json, 'asset state store value'),
    updatedAt: new Date(row.updated_at),
    lastUpdatedBy,
  });
}

async function getLeasedAssetWatcherAssetId(
  db: Kysely<MetadataDatabase> | Transaction<MetadataDatabase>,
  watcherId: string,
  owner: string,
  now: string,
  lock = false,
): Promise<number | null> {
  if (lock) {
    const result = await db.updateTable('asset_watchers')
      .set({ lease_owner: sql.ref('lease_owner') })
      .where('watcher_id', '=', watcherId).where('state', '=', 'running')
      .where('lease_owner', '=', owner).where('lease_expires_at', '>', now).executeTakeFirst();
    if (result.numUpdatedRows === 0n) return null;
  }
  const row = await db.selectFrom('asset_watchers as watcher')
    .innerJoin('asset_api_ids as asset', 'asset.asset_uri', 'watcher.asset_uri')
    .select('asset.asset_id')
    .where('watcher.watcher_id', '=', watcherId)
    .where('watcher.state', '=', 'running')
    .where('watcher.lease_owner', '=', owner)
    .where('watcher.lease_expires_at', '>', now)
    .executeTakeFirst();
  return row?.asset_id ?? null;
}

async function upsertAssetStateStoreEntry(
  transaction: Transaction<MetadataDatabase>,
  assetId: number,
  key: string,
  valueJson: string,
  writer: AssetStateStoreWriterInput,
  updatedAt: string,
): Promise<void> {
  await transaction
    .insertInto('asset_state_store')
    .values({
      asset_id: assetId,
      key,
      value_json: valueJson,
      updated_at: updatedAt,
      last_updated_by_kind: writer.kind,
      last_updated_by_dag_id: writer.dagId ?? null,
      last_updated_by_run_id: writer.runId ?? null,
      last_updated_by_task_id: writer.taskId ?? null,
      last_updated_by_map_index: writer.mapIndex ?? null,
      last_updated_by_task_instance_id: writer.taskInstanceId ?? null,
      last_updated_by_region_id: writer.regionId ?? null,
      last_updated_by_region_index: writer.regionIndex ?? null,
      last_updated_by_try_number: writer.tryNumber ?? null,
    })
    .onConflict((conflict) => conflict
      .columns(['asset_id', 'key'])
      .doUpdateSet({
        value_json: valueJson,
        updated_at: updatedAt,
        last_updated_by_kind: writer.kind,
        last_updated_by_dag_id: writer.dagId ?? null,
        last_updated_by_run_id: writer.runId ?? null,
        last_updated_by_task_id: writer.taskId ?? null,
        last_updated_by_map_index: writer.mapIndex ?? null,
        last_updated_by_task_instance_id: writer.taskInstanceId ?? null,
        last_updated_by_region_id: writer.regionId ?? null,
        last_updated_by_region_index: writer.regionIndex ?? null,
        last_updated_by_try_number: writer.tryNumber ?? null,
      }))
    .execute();
}

async function upsertTaskInstanceAttempt(
  transaction: Transaction<MetadataDatabase>,
  instance: TaskInstance,
  event: Extract<DagRunEvent, { type: 'task_instance_state' }>,
  dagVersionId: string | null,
  executionDagVersionId?: string | null,
): Promise<void> {
  if (event.tryNumber < 1 || !isTaskAttemptState(event.state)) {
    return;
  }
  const identity = {
    dag_id: instance.dagId,
    run_id: instance.runId,
    task_id: encodeStoredTaskId(instance.taskId, instance.regionId, instance.regionIndex),
    map_index: instance.mapIndex,
    try_number: event.tryNumber,
  };
  const previous = await transaction
    .selectFrom('task_instance_attempts')
    .selectAll()
    .where('dag_id', '=', identity.dag_id)
    .where('run_id', '=', identity.run_id)
    .where('task_id', '=', identity.task_id)
    .where('map_index', '=', identity.map_index)
    .where('try_number', '=', identity.try_number)
    .executeTakeFirst();
  const attemptDagVersionId = event.state === 'running' && previous?.start_date == null && executionDagVersionId !== undefined
    ? executionDagVersionId
    : previous === undefined ? dagVersionId : previous.dag_version_id;
  const timestamp = event.timestamp.toISOString();
  const startDate = previous?.start_date ?? (
    event.state === 'running' ? timestamp : instance.startDate?.toISOString() ?? null
  );
  const finished = isFinishedTaskAttemptState(event.state);
  const endDate = finished ? timestamp : previous?.end_date ?? null;
  const durationMs = endDate !== null && startDate !== null
    ? Math.max(0, new Date(endDate).getTime() - new Date(startDate).getTime())
    : previous?.duration_ms ?? null;
  const snapshot: MetadataDatabase['task_instance_attempts'] = {
    ...identity,
    dag_version_id: attemptDagVersionId,
    state: event.state,
    max_tries: instance.maxTries,
    start_date: startDate,
    end_date: endDate,
    hostname: instance.hostname ?? previous?.hostname ?? null,
    unixname: instance.unixname ?? previous?.unixname ?? null,
    pid: instance.pid ?? previous?.pid ?? null,
    queued_when: instance.queuedWhen?.toISOString() ?? previous?.queued_when ?? null,
    scheduled_when: instance.scheduledWhen?.toISOString() ?? previous?.scheduled_when ?? null,
    duration_ms: durationMs,
    result_json: event.state === 'success'
      ? serializeOptionalJson(instance.result, 'task attempt result')
      : previous?.result_json ?? null,
    error_json: event.error === null
      ? previous?.error_json ?? null
      : serializeJson(event.error, 'task attempt error'),
    rendered_map_index: instance.renderedMapIndex ?? null,
    rendered_fields_json: previous?.rendered_fields_json ?? null,
    executor: instance.executor ?? 'LocalExecutor',
    queue: instance.queue,
    pool_name: instance.pool,
    pool_slots: instance.poolSlots,
  };
  await transaction
    .insertInto('task_instance_attempts')
    .values(snapshot)
    .onConflict((conflict) =>
      conflict
        .columns(['dag_id', 'run_id', 'task_id', 'map_index', 'try_number'])
        .doUpdateSet({
          dag_version_id: snapshot.dag_version_id,
          state: snapshot.state,
          max_tries: snapshot.max_tries,
          start_date: snapshot.start_date,
          end_date: snapshot.end_date,
          hostname: snapshot.hostname,
          unixname: snapshot.unixname,
          pid: snapshot.pid,
          queued_when: snapshot.queued_when,
          scheduled_when: snapshot.scheduled_when,
          duration_ms: snapshot.duration_ms,
          result_json: snapshot.result_json,
          error_json: snapshot.error_json,
          rendered_map_index: snapshot.rendered_map_index,
          executor: snapshot.executor,
          queue: snapshot.queue,
          pool_name: snapshot.pool_name,
          pool_slots: snapshot.pool_slots,
        }),
    )
    .execute();
}

function isTaskAttemptState(state: TaskState): boolean {
  return state === 'running' || state === 'restarting' || state === 'deferred' ||
    state === 'awaiting_input' || state === 'up_for_retry' || state === 'up_for_reschedule' ||
    isFinishedTaskAttemptState(state);
}

function isFinishedTaskAttemptState(state: TaskState): boolean {
  return state === 'success' || state === 'failed' || state === 'restarting' ||
    state === 'skipped' || state === 'upstream_failed' || state === 'removed';
}

function validateTaskInstanceLog(
  dagId: string,
  runId: string,
  taskId: string,
  mapIndex: number,
  tryNumber: number,
  stream: TaskInstanceLogStream,
  content: string,
  createdAt: Date,
): void {
  validateNonEmptyString(dagId, 'DAG identifier', 250);
  validateNonEmptyString(runId, 'DAG run identifier', 250);
  validateNonEmptyString(taskId, 'Task identifier', 250);
  if (!Number.isSafeInteger(mapIndex) || mapIndex < -1) {
    throw new RangeError('Task map index must be an integer greater than or equal to -1.');
  }
  if (!Number.isSafeInteger(tryNumber) || tryNumber < 0) {
    throw new RangeError('Task try number must be a non-negative integer.');
  }
  validateTaskLogContent(stream, content, createdAt);
}

function validateTaskLogContent(stream: TaskInstanceLogStream, content: string, createdAt: Date): void {
  if (stream !== 'stdout' && stream !== 'stderr') {
    throw new TypeError('Task log stream must be stdout or stderr.');
  }
  if (typeof content !== 'string' || Buffer.byteLength(content, 'utf8') > 1_048_576) {
    throw new TypeError('Task log content must be a string no larger than 1 MiB.');
  }
  if (!(createdAt instanceof Date) || Number.isNaN(createdAt.getTime())) {
    throw new TypeError('Task log timestamp must be a valid Date.');
  }
}

async function insertTaskInstanceLog(
  database: Kysely<MetadataDatabase> | Transaction<MetadataDatabase>,
  dagId: string,
  runId: string,
  taskId: string,
  mapIndex: number,
  tryNumber: number,
  stream: TaskInstanceLogStream,
  content: string,
  createdAt: Date,
): Promise<void> {
  await database
    .insertInto('task_instance_logs')
    .values({
      dag_id: dagId,
      run_id: runId,
      task_id: taskId,
      map_index: mapIndex,
      try_number: tryNumber,
      stream,
      content,
      created_at: createdAt.toISOString(),
    })
    .execute();
}

function resolveTaskClientXComRows(
  rows: readonly { readonly map_index: number; readonly value_json: string }[],
  mapIndex: number | null,
): unknown | null {
  if (mapIndex !== null) {
    const row = rows[0];
    return row === undefined ? null : parseJson(row.value_json, 'XCom value');
  }
  const mappedRows = rows.filter((row) => row.map_index >= 0);
  if (mappedRows.length > 0) {
    return mappedRows.map((row) => parseJson(row.value_json, 'XCom value'));
  }
  const unmappedRow = rows.find((row) => row.map_index === -1);
  return unmappedRow === undefined ? null : parseJson(unmappedRow.value_json, 'XCom value');
}

function serializeOptionalJson(value: unknown, name: string): string | null {
  return value === undefined ? null : serializeJson(value, name);
}

function serializeJson(value: unknown, name: string): string {
  try {
    const serialized = JSON.stringify({ value });
    if (serialized === undefined) {
      throw new TypeError('The value has no JSON representation.');
    }
    return serialized;
  } catch (error) {
    throw new TypeError(`${name} must be JSON serializable to persist metadata.`, { cause: error });
  }
}

function resolveTaskStateStoreExpiry(
  expiresAt: string | null | 'default',
  updatedAt: Date,
): Date | null {
  if (expiresAt === null) {
    return null;
  }
  if (expiresAt === 'default') {
    const rawDays = process.env.AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS ?? '30';
    const days = Number(rawDays);
    if (rawDays.trim() === '' || !Number.isInteger(days) || days < 0) {
      throw new RangeError('AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS must be a non-negative whole number.');
    }
    if (days === 0) {
      return null;
    }
    const defaultExpiry = new Date(updatedAt.getTime() + days * 86_400_000);
    if (Number.isNaN(defaultExpiry.getTime()) || defaultExpiry.getUTCFullYear() > 9999) {
      throw new RangeError('The task state store retention exceeds the supported timestamp range.');
    }
    return defaultExpiry;
  }
  const parsed = new Date(expiresAt);
  if (Number.isNaN(parsed.getTime())) {
    throw new TypeError('Task state store expiresAt must be a valid timestamp.');
  }
  return parsed;
}

function resolveTaskStateStoreCleanupBatchSize(): number {
  const raw = process.env.AIRFLOW__STATE_STORE__STATE_CLEANUP_BATCH_SIZE ?? '0';
  const batchSize = Number(raw);
  if (raw.trim() === '' || !Number.isSafeInteger(batchSize) || batchSize < 0) {
    throw new RangeError('AIRFLOW__STATE_STORE__STATE_CLEANUP_BATCH_SIZE must be a non-negative whole number.');
  }
  return batchSize;
}

function isTaskStateStoreClearOnSuccessEnabled(): boolean {
  const value = process.env.AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS?.trim().toLowerCase();
  if (value === undefined || value === '' || value === 'false' || value === '0' || value === 'no') {
    return false;
  }
  if (value === 'true' || value === '1' || value === 'yes') {
    return true;
  }
  throw new TypeError('AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS must be a boolean.');
}

function parseJson<T = unknown>(serialized: string, name: string): T {
  try {
    const envelope = JSON.parse(serialized) as { value?: T };
    return Object.hasOwn(envelope, 'value') ? envelope.value as T : undefined as T;
  } catch (error) {
    throw new TypeError(`Stored ${name} is not valid JSON.`, { cause: error });
  }
}

function validateTriggerClaim(id: string, owner: string, now: Date, leaseExpiresAt: Date): void {
  if (typeof id !== 'string' || id.length === 0) {
    throw new TypeError('Trigger claim identifier must not be empty.');
  }
  if (typeof owner !== 'string' || owner.length === 0 || owner.length > 250) {
    throw new TypeError('Trigger claim owner must be 1–250 characters.');
  }
  if (Number.isNaN(now.getTime()) || Number.isNaN(leaseExpiresAt.getTime())) {
    throw new TypeError('Trigger claim dates must be valid Dates.');
  }
  if (leaseExpiresAt.getTime() <= now.getTime()) {
    throw new RangeError('Trigger claim lease must expire after the claim time.');
  }
}

function validateTaskWorkloadInput(input: TaskWorkloadInput, createdAt: Date): void {
  if (input === null || typeof input !== 'object') {
    throw new TypeError('Task workload input must be an object.');
  }
  if (input.executionLease !== undefined) {
    validateNonEmptyString(input.executionLease, 'DAG run execution lease', 250);
  }
  for (const [label, value, maxLength] of [
    ['Task workload identifier', input.workloadId, 250],
    ['DAG identifier', input.dagId, 250],
    ['DAG run identifier', input.runId, 250],
    ['Task identifier', input.taskId, 250],
    ['DAG bundle name', input.bundleName, 250],
  ] as const) {
    validateNonEmptyString(value, label, maxLength);
  }
  encodeStoredTaskId(input.taskId, input.regionId, input.regionIndex);
  if (!/^[a-f0-9]{64}$/.test(input.bundleVersion)) {
    throw new TypeError('Task workload bundle version must be a SHA-256 digest.');
  }
  if (!Number.isSafeInteger(input.mapIndex) || input.mapIndex < -1) {
    throw new RangeError('Task workload map index must be a safe integer greater than or equal to -1.');
  }
  if (!Number.isSafeInteger(input.tryNumber) || input.tryNumber < 1) {
    throw new RangeError('Task workload try number must be a positive safe integer.');
  }
  const hasPayloadReference = input.payloadUploadId !== undefined ||
    input.payloadChunkCount !== undefined || input.payloadSha256 !== undefined;
  if (!hasPayloadReference) {
    if (typeof input.payload !== 'string' || input.payload.length === 0) {
      throw new TypeError('Task workload payload must not be empty.');
    }
  } else {
    if (input.payload !== '' || input.payloadUploadId === undefined ||
        input.payloadChunkCount === undefined || input.payloadSha256 === undefined) {
      throw new TypeError('Chunked task workload payload references must include an empty payload and complete reference.');
    }
    validateTaskWorkloadPayloadUploadReference({
      uploadId: input.payloadUploadId,
      chunkCount: input.payloadChunkCount,
      payloadSha256: input.payloadSha256,
    });
  }
  validateNonEmptyString(input.queue ?? 'default', 'Task workload queue', 250);
  validateNonEmptyString(input.executor ?? 'LocalExecutor', 'Task workload executor', 250);
  if (Number.isNaN(createdAt.getTime())) {
    throw new TypeError('Task workload creation time must be a valid Date.');
  }
}

function validateVariableInput(
  key: string,
  value: string,
  description: string | null | undefined,
  updatedAt: Date,
): void {
  validateNonEmptyString(key, 'Variable key', 250);
  if (typeof value !== 'string') {
    throw new TypeError('Airflow variable values must be strings.');
  }
  if (description !== undefined && description !== null &&
      (typeof description !== 'string' || description.length > 5_000)) {
    throw new TypeError('Airflow variable descriptions must be at most 5000 characters.');
  }
  if (!(updatedAt instanceof Date) || Number.isNaN(updatedAt.getTime())) {
    throw new TypeError('Variable update time must be a valid Date.');
  }
}

export function validateConnectionInput(input: ConnectionInput): void {
  validateConnectionId(input.connectionId);
  if (typeof input.connType !== 'string') {
    throw new TypeError('Connection type must be a string.');
  }
  validateConnectionChanges(input);
}

function validateStoredConnectionInput(input: unknown): ConnectionInput {
  if (typeof input !== 'object' || input === null || Array.isArray(input)) {
    throw new TypeError('Stored connection test input must be an object.');
  }
  const connection = input as ConnectionInput;
  validateConnectionInput(connection);
  return connection;
}

function parseStoredConnectionTestPayload(serialized: string): { connection: ConnectionInput; ownerExists?: boolean } {
  const payload = parseJson<unknown>(serialized, 'connection test request');
  if (typeof payload === 'object' && payload !== null && 'connection' in payload) {
    if (!('ownerExists' in payload) || typeof payload.ownerExists !== 'boolean') {
      throw new TypeError('Stored connection test ownership is invalid.');
    }
    return { connection: validateStoredConnectionInput(payload.connection), ownerExists: payload.ownerExists };
  }
  return { connection: validateStoredConnectionInput(payload) };
}

function validateConnectionTestRequestState(state: string): ConnectionTestRequestState {
  if (state === 'queued' || state === 'running' || state === 'success' || state === 'failed') {
    return state;
  }
  throw new TypeError(`Stored connection test request has an unsupported state: ${state}.`);
}

function validateConnectionId(connectionId: string): void {
  if (
    typeof connectionId !== 'string' ||
    connectionId.length === 0 ||
    connectionId.length > 200 ||
    !/^[\w.-]+$/.test(connectionId)
  ) {
    throw new TypeError('Connection ID must contain 1 through 200 letters, numbers, underscores, periods, or hyphens.');
  }
}

function validateConnectionChanges(changes: Partial<Omit<ConnectionInput, 'connectionId'>>): void {
  for (const [field, value] of [
    ['connType', changes.connType],
    ['description', changes.description],
    ['host', changes.host],
    ['login', changes.login],
    ['schema', changes.schema],
    ['password', changes.password],
  ] as const) {
    if (value !== undefined && value !== null && typeof value !== 'string') {
      throw new TypeError(`Connection ${field} must be a string or null.`);
    }
  }
  if (changes.port !== undefined && changes.port !== null &&
      (!Number.isSafeInteger(changes.port) || changes.port < -2_147_483_648 || changes.port > 2_147_483_647)) {
    throw new TypeError('Connection port must be a 32-bit integer or null.');
  }
  if (changes.extra !== undefined && changes.extra !== null &&
      (typeof changes.extra !== 'object' || Array.isArray(changes.extra))) {
    throw new TypeError('Connection extra must be an object or null.');
  }
  if (changes.teamName !== undefined && changes.teamName !== null &&
      (typeof changes.teamName !== 'string' || changes.teamName.length > 50)) {
    throw new TypeError('Connection team name must be at most 50 characters or null.');
  }
  if (changes.teamName != null) validateTeamName(changes.teamName);
}

async function upsertVariable(
  database: Kysely<MetadataDatabase> | Transaction<MetadataDatabase>,
  key: string,
  value: string,
  description: string | null,
  updatedAt: string,
  teamName: string | null = null,
): Promise<void> {
  const storedValue = encryptFernetValue(value);
  const fields = {
    value: storedValue.value,
    is_encrypted: Number(storedValue.encrypted),
    description,
    updated_at: updatedAt,
  };
  await database
    .insertInto('variables')
    .values({ variable_key: key, ...fields, team_name: teamName })
    .onConflict((conflict) => conflict
      .column('variable_key')
      .doUpdateSet(fields))
    .execute();
}

function validateTaskWorkloadLease(workloadId: string, workerId: string, now: Date, leaseExpiresAt: Date): void {
  validateNonEmptyString(workloadId, 'Task workload identifier', 250);
  validateNonEmptyString(workerId, 'Task worker identifier', 250);
  if (Number.isNaN(now.getTime()) || Number.isNaN(leaseExpiresAt.getTime()) || leaseExpiresAt.getTime() <= now.getTime()) {
    throw new TypeError('Task workload lease dates must be valid and the expiration must be in the future.');
  }
}

function validateExecutionPayloadUploadId(uploadId: string): void {
  if (typeof uploadId !== 'string' ||
      !/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(uploadId)) {
    throw new TypeError('Task workload payload upload identifier must be a UUID.');
  }
}

function validateTaskWorkloadPayloadChunk(
  uploadId: string,
  chunkIndex: number,
  chunkCount: number,
  payloadSha256: string,
  payloadChunk: string,
): void {
  validateExecutionPayloadUploadId(uploadId);
  if (!Number.isSafeInteger(chunkCount) || chunkCount < 1 || chunkCount > 2_147_483_647 ||
      !Number.isSafeInteger(chunkIndex) || chunkIndex < 0 || chunkIndex >= chunkCount) {
    throw new RangeError('Task workload payload chunk index and count are invalid.');
  }
  if (typeof payloadSha256 !== 'string' || !/^[0-9a-f]{64}$/.test(payloadSha256)) {
    throw new TypeError('Task workload payload checksum must be a SHA-256 hex digest.');
  }
  if (!isValidExecutionPayloadChunk(payloadChunk, chunkIndex, chunkCount)) {
    throw new TypeError('Task workload payload chunk is invalid.');
  }
}

function validateTaskWorkloadPayloadUploadReference(reference: TaskWorkloadPayloadUploadReference): void {
  if (typeof reference !== 'object' || reference === null) {
    throw new TypeError('Task workload result upload reference is invalid.');
  }
  validateExecutionPayloadUploadId(reference.uploadId);
  if (!Number.isSafeInteger(reference.chunkCount) || reference.chunkCount < 1 ||
      reference.chunkCount > 2_147_483_647) {
    throw new RangeError('Task workload result chunk count is invalid.');
  }
  if (typeof reference.payloadSha256 !== 'string' || !/^[0-9a-f]{64}$/.test(reference.payloadSha256)) {
    throw new TypeError('Task workload result checksum must be a SHA-256 hex digest.');
  }
}

function isCompleteTaskWorkloadPayloadUpload(
  rows: readonly {
    readonly chunk_index: number;
    readonly chunk_count: number;
    readonly payload_sha256: string;
    readonly payload_chunk: string;
  }[],
): boolean {
  const first = rows[0];
  if (first === undefined || rows.length !== first.chunk_count) return false;
  return rows.every((row, index) => row.chunk_index === index && row.chunk_count === first.chunk_count &&
    row.payload_sha256 === first.payload_sha256 && row.payload_chunk.length > 0 &&
    row.payload_chunk.length <= EXECUTION_PAYLOAD_CHUNK_SIZE &&
    (index === rows.length - 1 || row.payload_chunk.length === EXECUTION_PAYLOAD_CHUNK_SIZE));
}

async function taskWorkloadPayloadUploadExists(
  transaction: Transaction<MetadataDatabase>,
  sqliteDialect: RetryingSqliteDialect | undefined,
  workloadId: string,
  uploadId: string,
  chunkCount: number,
  payloadSha256: string,
): Promise<boolean> {
  const query = transaction
    .selectFrom('task_workload_payload_chunks')
    .select(['chunk_index', 'chunk_count', 'payload_sha256', 'payload_chunk'])
    .where('upload_id', '=', uploadId)
    .where('workload_id', '=', workloadId)
    .orderBy('chunk_index');
  const hash = createHash('sha256');
  let index = 0;
  let valid = true;
  const visit = (row: {
    readonly chunk_index: number;
    readonly chunk_count: number;
    readonly payload_sha256: string;
    readonly payload_chunk: string;
  }): void => {
    if (!valid) return;
    if (index >= chunkCount || row.chunk_index !== index || row.chunk_count !== chunkCount ||
        row.payload_sha256 !== payloadSha256 || row.payload_chunk.length === 0 ||
        row.payload_chunk.length > EXECUTION_PAYLOAD_CHUNK_SIZE ||
        (index < chunkCount - 1 && row.payload_chunk.length !== EXECUTION_PAYLOAD_CHUNK_SIZE)) {
      valid = false;
      return;
    }
    hash.update(row.payload_chunk, 'ascii');
    index++;
  };
  if (sqliteDialect !== undefined) {
    // Close the SQLite iterator before other work can use the connection.
    await sqliteDialect.visitRows(query.compile(), visit);
  } else {
    for await (const row of query.stream(1)) {
      visit(row);
      if (!valid) return false;
    }
  }
  return valid && index === chunkCount && hash.digest('hex') === payloadSha256;
}

function validateTaskExecutionMetadata(metadata: TaskExecutionMetadata): void {
  if (typeof metadata !== 'object' || metadata === null || Array.isArray(metadata)) {
    throw new TypeError('Task execution metadata must be an object.');
  }
  validateNonEmptyString(metadata.hostname, 'Task execution hostname', 1_000);
  if (metadata.unixname !== null &&
      (typeof metadata.unixname !== 'string' || metadata.unixname.length > 1_000)) {
    throw new TypeError('Task execution unixname must be null or at most 1000 characters.');
  }
  if (!Number.isSafeInteger(metadata.pid) || metadata.pid < 1) {
    throw new RangeError('Task execution PID must be a positive safe integer.');
  }
}

function sameTaskWorkloadInput(record: TaskWorkloadRecord, input: TaskWorkloadInput): boolean {
  return record.workloadId === input.workloadId &&
    record.dagId === input.dagId &&
    record.runId === input.runId &&
    record.taskId === input.taskId &&
    record.mapIndex === input.mapIndex &&
    (record.regionId ?? null) === (input.regionId ?? null) &&
    (record.regionIndex ?? null) === (input.regionIndex ?? null) &&
    record.tryNumber === input.tryNumber &&
    record.bundleName === input.bundleName &&
    record.bundleVersion === input.bundleVersion &&
    (record.executor ?? 'LocalExecutor') === (input.executor ?? 'LocalExecutor') &&
    record.queue === (input.queue ?? 'default') &&
    record.payload === input.payload &&
    (record.payloadUploadId ?? null) === (input.payloadUploadId ?? null) &&
    (record.payloadChunkCount ?? null) === (input.payloadChunkCount ?? null) &&
    (record.payloadSha256 ?? null) === (input.payloadSha256 ?? null);
}

function validateNonEmptyString(value: string, label: string, maxLength = 2_000): void {
  if (typeof value !== 'string' || value.trim().length === 0 || value.length > maxLength) {
    throw new TypeError(`${label} must be a non-empty string of at most ${maxLength} characters.`);
  }
}

function validateXComKey(key: string): void {
  if (typeof key !== 'string' || key.length === 0 || Array.from(key).length > 512) {
    throw new TypeError('XCom key must contain 1 through 512 characters.');
  }
}

function validateTaskStateStoreKey(key: string): void {
  if (typeof key !== 'string' || key.length === 0 || Array.from(key).length > 512) {
    throw new TypeError('Task state store key must contain 1 through 512 characters.');
  }
}

function validateAssetStateStoreKey(key: string): void {
  if (typeof key !== 'string' || key.length === 0 || Array.from(key).length > 512) {
    throw new TypeError('Asset state store key must contain 1 through 512 characters.');
  }
}

function validateAssetStateStoreWriter(writer: AssetStateStoreWriterInput): void {
  if (writer.kind !== 'task' && writer.kind !== 'watcher' && writer.kind !== 'api') {
    throw new TypeError('Asset state store writer kind is invalid.');
  }
  if (writer.kind === 'task') {
    validateNonEmptyString(writer.dagId ?? '', 'Asset state store writer DAG ID', 250);
    validateNonEmptyString(writer.runId ?? '', 'Asset state store writer run ID', 250);
    validateNonEmptyString(writer.taskId ?? '', 'Asset state store writer task ID', 250);
    if (!Number.isSafeInteger(writer.mapIndex) || writer.mapIndex! < -1) {
      throw new RangeError('Asset state store writer map index must be a safe integer greater than or equal to -1.');
    }
    if (writer.tryNumber !== undefined && writer.tryNumber !== null &&
      (!Number.isSafeInteger(writer.tryNumber) || writer.tryNumber < 0)) {
      throw new RangeError('Asset state store writer try number must be a non-negative safe integer.');
    }
  }
}

function validateAssetStateStoreTaskScope(scope: AssetStateStoreTaskScope): void {
  validateNonEmptyString(scope.dagId, 'DAG ID', 250);
  validateNonEmptyString(scope.runId, 'DAG run ID', 250);
  validateNonEmptyString(scope.taskId, 'Task ID', 250);
  if (!Number.isSafeInteger(scope.mapIndex) || scope.mapIndex < -1) {
    throw new RangeError('Asset state store map index must be a safe integer greater than or equal to -1.');
  }
  encodeStoredTaskId(scope.taskId, scope.regionId, scope.regionIndex);
}

function serializeAssetStateStoreValue(value: unknown): string {
  const safeValue = cloneJsonValue(value, 'Asset state store value');
  const valueJson = serializeJson(safeValue, 'Asset state store value');
  const rawLimit = process.env.AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES ?? '65535';
  const maxBytes = Number(rawLimit);
  if (rawLimit.trim() === '' || !Number.isSafeInteger(maxBytes) || maxBytes < 0) {
    throw new RangeError('AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES must be a non-negative whole number.');
  }
  if (maxBytes > 0 && Buffer.byteLength(valueJson, 'utf8') > maxBytes) {
    throw new RangeError(`Asset state store value exceeds max_value_storage_bytes (${maxBytes}).`);
  }
  return valueJson;
}

function matchesDagIdentifierPattern(
  dagId: string,
  patterns: readonly string[] | null,
  prefix: boolean,
): boolean {
  if (patterns === null) {
    return true;
  }
  return patterns.some((pattern) => {
    let term = pattern.trim();
    if (term === '~' || term === '%') {
      return true;
    }
    if (prefix) {
      term = term.replace(/[^\p{L}\p{N}]+$/u, '');
    }
    if (term.length === 0) {
      return false;
    }
    return prefix
      ? dagId.slice(0, term.length).toLowerCase() === term.toLowerCase()
      : dagId.toLowerCase().includes(term.toLowerCase());
  });
}

interface DagRunDateBounds {
  readonly gte?: Date | undefined;
  readonly gt?: Date | undefined;
  readonly lte?: Date | undefined;
  readonly lt?: Date | undefined;
}

function matchesDagRunDateBounds(value: string | null, bounds: DagRunDateBounds): boolean {
  const hasBounds = bounds.gte !== undefined || bounds.gt !== undefined ||
    bounds.lte !== undefined || bounds.lt !== undefined;
  if (!hasBounds) {
    return true;
  }
  if (value === null) {
    return false;
  }
  const timestamp = Date.parse(value);
  if (Number.isNaN(timestamp)) {
    return false;
  }
  return (bounds.gte === undefined || timestamp >= bounds.gte.getTime()) &&
    (bounds.gt === undefined || timestamp > bounds.gt.getTime()) &&
    (bounds.lte === undefined || timestamp <= bounds.lte.getTime()) &&
    (bounds.lt === undefined || timestamp < bounds.lt.getTime());
}

function dagDefinitionTimetableType(definition: DAGDefinition): string {
  if (definition.assetTimeMode === 'and') {
    return 'AssetAndTimeSchedule';
  }
  if (definition.assetTimeMode === 'or') {
    return 'AssetOrTimeSchedule';
  }
  if (definition.timetableDefinition === null) {
    return definition.assetScheduleDefinition == null ? 'NullTimetable' : 'AssetTriggeredTimetable';
  }
  switch (definition.timetableDefinition.type) {
    case 'custom': return definition.timetableDefinition.name;
    case 'events': return 'EventsTimetable';
    case 'multiple_cron_trigger': return 'MultipleCronTriggerTimetable';
    case 'cron_trigger': return 'CronTriggerTimetable';
    case 'cron_data_interval': return 'CronDataIntervalTimetable';
    case 'cron_partition': return 'CronPartitionTimetable';
    case 'delta_trigger': return 'DeltaTriggerTimetable';
    case 'delta_data_interval': return 'DeltaDataIntervalTimetable';
    case 'partitioned_at_runtime': return 'PartitionedAtRuntime';
    case 'partitioned_asset': return 'PartitionedAssetTimetable';
    case 'once': return 'OnceTimetable';
    case 'continuous': return 'ContinuousTimetable';
  }
}

function dagHasAssetDependency(definition: DAGDefinition, dependency: string): boolean {
  const values: string[] = [];
  const visit = (schedule: AssetScheduleDefinition): void => {
    if (schedule.type === 'asset') {
      if (schedule.asset.name !== null) {
        values.push(schedule.asset.name);
      }
      values.push(schedule.asset.uri);
    } else if (schedule.type === 'asset_alias') {
      values.push(schedule.alias.name);
    } else {
      schedule.operands.forEach(visit);
    }
  };
  if (definition.assetScheduleDefinition != null) {
    visit(definition.assetScheduleDefinition);
  }
  const search = dependency.toLowerCase();
  return values.some((value) => value.toLowerCase().includes(search));
}

function xcomPatternAlternatives(pattern: string | undefined, label: string): readonly string[] | null {
  if (pattern === undefined) {
    return null;
  }
  if (pattern.length > 2_000) {
    throw new RangeError(`${label} must not exceed 2000 characters.`);
  }
  const alternatives = pattern.split('|').map((value) => value.trim());
  return alternatives.includes('~') ? null : alternatives;
}

function validateLimit(limit: number): void {
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 10_000) {
    throw new RangeError('limit must be a positive safe integer no greater than 10000.');
  }
}

function normalizePageOptions(options: MetadataPageOptions): Required<MetadataPageOptions> {
  const limit = options.limit ?? 50;
  const offset = options.offset ?? 0;
  if (!Number.isSafeInteger(limit) || limit < 0 || limit > 10_000) {
    throw new RangeError('limit must be a safe integer from 0 through 10000.');
  }
  if (!Number.isSafeInteger(offset) || offset < 0) {
    throw new RangeError('offset must be a non-negative safe integer.');
  }
  return { limit, offset };
}

function validateOptionalTagPattern(pattern: string | undefined, name: string): void {
  if (pattern !== undefined && (typeof pattern !== 'string' || pattern.length > 2_000)) {
    throw new TypeError(name + ' must be a string no longer than 2000 characters.');
  }
}

function compareOrderedValues<T>(
  left: T,
  right: T,
  orderBy: readonly string[],
  values: Readonly<Record<string, (item: T) => string | number | null>>,
): number {
  for (const field of orderBy) {
    const descending = field.startsWith('-');
    const getValue = values[field.replace(/^-/, '')];
    if (getValue === undefined) {
      continue;
    }
    const leftValue = getValue(left);
    const rightValue = getValue(right);
    const compared = typeof leftValue === 'number' && typeof rightValue === 'number'
      ? leftValue - rightValue
      : String(leftValue ?? '').localeCompare(String(rightValue ?? ''));
    if (compared !== 0) {
      return descending ? -compared : compared;
    }
  }
  return 0;
}

function matchesDagOwners(dagOwners: readonly string[] | undefined, owners: readonly string[]): boolean {
  return owners.length === 0 || owners.some((owner) =>
    dagOwners?.some((dagOwner) => dagOwner.toLowerCase().includes(owner.toLowerCase())) === true);
}

function matchesTagPattern(value: string, pattern: string | undefined, prefix: boolean): boolean {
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

const DAG_RUN_CURSOR_COUNT_LIMIT = 50_000;

interface DagRunSortField {
  readonly name: string;
  readonly expression: Expression<unknown>;
  readonly descending: boolean;
}

type DagRunCursorRow = Selectable<MetadataDatabase['dag_runs']> & {
  readonly __cursor_updated_at: string | null;
  readonly __cursor_duration: number | string | null;
};

function resolveDagRunSortField(
  name: string,
  descending: boolean,
  updatedAt: Expression<unknown>,
  duration: Expression<unknown>,
): DagRunSortField {
  let expression: Expression<unknown>;
  switch (name) {
    case 'id':
      expression = sql.ref('id');
      break;
    case 'state':
    case 'dag_id':
    case 'run_after':
    case 'logical_date':
    case 'run_id':
    case 'end_date':
    case 'conf':
    case 'partition_date':
      expression = sql.ref(name === 'conf' ? 'conf_json' : name);
      break;
    case 'start_date':
      expression = sql<string | null>`case when ${sql.ref('state')} = 'queued' then null else ${sql.ref('start_date')} end`;
      break;
    case 'updated_at':
      expression = updatedAt;
      break;
    case 'duration':
      expression = duration;
      break;
    default:
      throw new RangeError('order_by contains an unsupported DAG run field.');
  }
  return { name, expression, descending };
}

function dagRunCursorValue(row: DagRunCursorRow, field: DagRunSortField): unknown {
  switch (field.name) {
    case 'id':
      return row.id;
    case 'state':
      return row.state;
    case 'dag_id':
      return row.dag_id;
    case 'run_after':
      return new Date(row.run_after);
    case 'logical_date':
      return row.logical_date === null ? null : new Date(row.logical_date);
    case 'run_id':
      return row.run_id;
    case 'start_date':
      return row.state === 'queued' ? null : new Date(row.start_date);
    case 'end_date':
      return row.end_date === null ? null : new Date(row.end_date);
    case 'updated_at':
      return new Date(row.__cursor_updated_at ?? row.queued_at);
    case 'conf':
      return row.conf_json;
    case 'duration':
      return row.__cursor_duration === null ? null : Number(row.__cursor_duration);
    case 'partition_date':
      return row.partition_date === null ? null : new Date(row.partition_date);
    default:
      throw new RangeError('order_by contains an unsupported DAG run field.');
  }
}

function normalizeDagRunCursorBound(name: string, value: unknown): string | number | null {
  if (value === null) {
    return null;
  }
  if (name === 'id') {
    if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {
      return value;
    }
    throw new RangeError('Invalid cursor token');
  }
  if (['run_after', 'logical_date', 'start_date', 'end_date', 'updated_at', 'partition_date'].includes(name)) {
    if (value instanceof Date && !Number.isNaN(value.getTime())) {
      return value.toISOString();
    }
    if (typeof value === 'string' && !Number.isNaN(Date.parse(value))) {
      return new Date(value).toISOString();
    }
    throw new RangeError('Invalid cursor token');
  }
  if (name === 'duration') {
    if (typeof value === 'number' && Number.isFinite(value)) {
      return value;
    }
    throw new RangeError('Invalid cursor token');
  }
  if (name === 'conf') {
    if (typeof value === 'string') {
      return value;
    }
    if (typeof value === 'object') {
      const serialized = JSON.stringify({ value });
      if (serialized !== undefined) {
        return serialized;
      }
    }
    throw new RangeError('Invalid cursor token');
  }
  if (typeof value === 'string') {
    return value;
  }
  throw new RangeError('Invalid cursor token');
}

function decodeDagRunCursor(token: string, fields: readonly DagRunSortField[]): readonly (string | number | null)[] {
  if (!/^[A-Za-z0-9_-]+$/.test(token)) {
    throw new RangeError('Invalid cursor token');
  }
  let decoded: unknown;
  try {
    decoded = decodeMessagePack(Buffer.from(token, 'base64url'));
  } catch {
    throw new RangeError('Invalid cursor token');
  }
  if (!Array.isArray(decoded)) {
    throw new RangeError('Invalid cursor token structure');
  }
  if (decoded.length !== fields.length) {
    throw new RangeError('Cursor token does not match current query shape');
  }
  return decoded.map((value, index) => normalizeDagRunCursorBound(fields[index]!.name, value));
}

function encodeDagRunCursor(row: DagRunCursorRow, fields: readonly DagRunSortField[]): string {
  const payload = encodeMessagePack(fields.map((field) => dagRunCursorValue(row, field)));
  return Buffer.from(payload).toString('base64url');
}

function dagRunCursorPredicate(
  fields: readonly DagRunSortField[],
  values: readonly (string | number | null)[],
  isBackward: boolean,
  isPostgres: boolean,
): Expression<boolean> {
  const bounds = fields.map((field, index) => {
    const descending = isBackward ? !field.descending : field.descending;
    const value = values[index]!;
    const nullsLast = isPostgres ? !descending : descending;
    if (value === null) {
      return nullsLast
        ? { nonStrict: sql<boolean>`${field.expression} is null`, strict: sql<boolean>`1 = 0` }
        : { nonStrict: sql<boolean>`1 = 1`, strict: sql<boolean>`${field.expression} is not null` };
    }
    const inclusiveOperator = descending ? '<=' : '>=';
    const strictOperator = descending ? '<' : '>';
    const nonStrictRange = sql<boolean>`${field.expression} ${sql.raw(inclusiveOperator)} ${value}`;
    const strictRange = sql<boolean>`${field.expression} ${sql.raw(strictOperator)} ${value}`;
    return nullsLast
      ? {
        nonStrict: sql<boolean>`(${nonStrictRange}) or (${field.expression} is null)`,
        strict: sql<boolean>`(${strictRange}) or (${field.expression} is null)`,
      }
      : { nonStrict: nonStrictRange, strict: strictRange };
  });
  const last = bounds.at(-1);
  if (last === undefined) {
    throw new RangeError('Cursor pagination requires at least one sort field.');
  }
  let predicate: Expression<boolean> = last.strict;
  for (let index = bounds.length - 2; index >= 0; index -= 1) {
    const bound = bounds[index]!;
    predicate = sql<boolean>`(${bound.nonStrict}) and ((${bound.strict}) or (${predicate}))`;
  }
  return predicate;
}

function metadataPage<T>(items: readonly T[], totalEntries: number): MetadataPage<T> {
  if (!Number.isSafeInteger(totalEntries) || totalEntries < 0) {
    throw new RangeError('Metadata count exceeds the safe integer range.');
  }
  return Object.freeze({ items: Object.freeze([...items]), totalEntries });
}
