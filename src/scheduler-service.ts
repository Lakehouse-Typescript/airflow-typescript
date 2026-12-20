import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { performance } from 'node:perf_hooks';
import { isDeepStrictEqual } from 'node:util';
import { getAirflowConfigBoolean, getDefaultSchedulerParallelism, getMaxTaskRetryDelayMs, getUseJobSchedule } from './config.js';
import { AssetPartitionWaitMonitor } from './asset-partition-wait-monitor.js';
import type { DAG } from './dag.js';
import { getDagRunDefinitionVersionId, isDagRunTypeAllowed } from './dag-run-types.js';
import { generateDagRunId } from './dag-run-id.js';
import type { DagSource, DagTaskSourceDescriptor, DagBundleSnapshot, DagImportError, LoadedDag } from './dag-directory.js';
import { getDagSourceDescriptor } from './dag-directory.js';
import { addDagSourceConflict, dagSourceLocation, getOwnedDagSourceIds } from './dag-source-publication.js';
import { DagSourceConflictError } from './storage/metadata-store.js';
import { deserializeDAGDefinition, getDagDefinitionRuntimeLimitations, normalizeLegacyDagDefinition } from './dag-serialization.js';
import { LocalExecutor } from './executor/local-executor.js';
import type {
  DagRunDeadlineRecord,
  DagRunDeadlinePlanInput,
  DagRunDeadlinePlanningTarget,
  DagRunRecord,
  DagRunSchedulingScope,
  DagVersionRecord,
  MetadataStore,
  PartitionedAssetPendingRunRecord,
  WaitingDagRunDeadlineCursor,
} from './storage/metadata-store.js';
import type { DagRun, DagRunEvent, TaskFailure } from './types.js';
import { createDeadlineRunContext } from './deadlines.js';
import { DeadlinePoller } from './deadline-polling.js';
import type { DeadlineAlert } from './deadlines.js';
import type { DagRunInfo } from './timetable/types.js';
import { generateTimetableRunId } from './timetable/run-id.js';
import { automatedRunInfo, usesTimeScheduleCursor } from './schedule-preview.js';
import { SchedulePlanner } from './scheduler.js';
import {
  getAssetScheduleClauses,
  getAssetScheduleReferenceKey,
  getAssetScheduleReferences,
  serializeAssetSchedule,
} from './assets.js';
import type { AssetScheduleReference } from './assets.js';
import type { AssetEvent } from './assets.js';
import { PartitionedAssetTimetable } from './asset-timetables.js';
import type { PartitionMapping } from './partition-mappers/base.js';
import { RollupMapper } from './partition-mappers/composite.js';
import { isValidPartitionKey } from './partition-key.js';
import { getPartitionedAssetFingerprint } from './partition-mappers/fingerprint.js';
import { serializeTimetable } from './timetable/serialization.js';
import { TriggererService } from './triggerer-service.js';
import type { TriggerRegistry } from './triggers.js';
import type { AsyncDeadlineCallbackQueueRunner } from './triggerer-service.js';
import { dagTeamMetricAttributes, noopMetricRecorder } from './metrics.js';
import type { MetricRecorder } from './metrics.js';
import type { TaskRunner } from './executor/task-runner.js';
import { resolve } from 'node:path';
import {
  DAG_RUN_EXECUTION_LEASE_MS, DagRunDefinitionChangedError, DagRunLeaseLostError, DagRunPausedError, startLeaseHeartbeat,
} from './dag-run-lease.js';
import type { DagRunExecutionLeaseHeartbeat, DagRunExecutionLeaseState } from './dag-run-lease.js';
import { computeTaskRetryDelayMs } from './retry-delay.js';
import type { TaskInstance } from './types.js';
import { RetryAction } from './retry-policy.js';
import { waitForAbortable } from './abort.js';

export interface SchedulerServiceOptions {
  readonly dags?: readonly DAG[];
  readonly dagSource?: DagSource;
  readonly useSerializedDagDefinitions?: boolean;
  readonly bundleCacheDir?: string;
  readonly metadataStore: MetadataStore;
  readonly maxConcurrency?: number;
  readonly maxActiveRuns?: number;
  readonly maxRunsPerDagPerLoop?: number;
  readonly pollIntervalMs?: number;
  readonly shutdownGracePeriodMs?: number;
  readonly triggererConcurrency?: number;
  readonly embeddedTriggerer?: boolean;
  readonly asyncDeadlineCallbackQueues?: Readonly<Record<string, AsyncDeadlineCallbackQueueRunner>>;
  readonly triggerRegistry?: TriggerRegistry;
  readonly metrics?: MetricRecorder;
  readonly taskRunner?: TaskRunner;
  readonly taskRunners?: Readonly<Record<string, TaskRunner>>;
  readonly defaultExecutorName?: string;
  readonly onError?: (error: unknown, dagId?: string, runId?: string) => void;
}

export class SchedulerService {
  readonly metadataStore: MetadataStore;
  readonly metrics: MetricRecorder;
  readonly executor: LocalExecutor;
  readonly triggerer: TriggererService;
  readonly maxActiveRuns: number;
  readonly maxRunsPerDagPerLoop: number;
  readonly pollIntervalMs: number;
  readonly shutdownGracePeriodMs: number | null;
  readonly #planner = new SchedulePlanner();
  readonly #assetPartitionWaitMonitor: AssetPartitionWaitMonitor;
  readonly #useJobSchedule: boolean;
  readonly #dagsById = new Map<string, DAG>();
  readonly #dagSource: DagSource | null;
  readonly #useSerializedDagDefinitions: boolean;
  readonly #bundleCacheDir: string | null;
  readonly #registeredAt = new Date();
  readonly #persistedDefinitionVersions = new Map<string, string>();
  readonly #loadedBundleDags = new Map<string, ReadonlyMap<string, DAG>>();
  readonly #serializedDagCache = new Map<string, {
    readonly version: string;
    readonly versionNumber: number;
    readonly dag: DAG;
  }>();
  readonly #serializedVersionDags = new Map<string, DAG>();
  readonly #reportedSerializedDagIssues = new Set<string>();
  readonly #reportedBundleResolutionErrors = new Set<string>();
  readonly #activeRuns = new Map<string, Promise<void>>();
  readonly #runControls = new Map<string, {
    readonly dagId: string; readonly runId: string; readonly lease: string; readonly controller: AbortController;
  }>();
  readonly #activeDeadlineCallbacks = new Map<string, { readonly controller: AbortController; readonly promise: Promise<void> }>();
  readonly #reportedDeadlineErrors = new Set<string>();
  readonly #reportedMissingDagIds = new Set<string>();
  readonly #reportedSchedulingErrors = new Map<string, string>();
  readonly #reportedDagOwnershipErrors = new Map<string, string>();
  readonly #blockedStaticDagIds = new Set<string>();
  #reportedDagSourceError: string | null = null;
  readonly #reportedPartitionMapperErrors = new Set<string>();
  readonly #reportedPartitionReadinessErrors = new Set<string>();
  readonly #deadlinePlanningCursors = {
    live: { afterId: 0, throughId: null as number | null },
    history: { afterId: 0, throughId: null as number | null },
  };
  #waitingDeadlineCursor: WaitingDagRunDeadlineCursor | undefined;
  #waitingDeadlineThroughId: number | null = null;
  readonly #syncDeadlinePoller: DeadlinePoller;
  readonly #asyncDeadlinePoller: DeadlinePoller;
  readonly #heartbeatInstanceId = randomUUID();
  readonly #onError: (error: unknown, dagId?: string, runId?: string) => void;
  #loop: Promise<void> | null = null;
  #tickPromise: Promise<void> | null = null;
  #loopWakeup = new AbortController();
  #stopRequested = false;
  #tickRunning = false;
  #resolvedDagsForTick: Map<string, DAG | undefined> | null = null;
  #currentBundle: DagBundleSnapshot | null = null;
  #hasPublishedDagSource = false;

  constructor(options: SchedulerServiceOptions) {
    this.#dagSource = options.dagSource ?? null;
    this.#useSerializedDagDefinitions = options.useSerializedDagDefinitions ?? false;
    this.#bundleCacheDir = options.bundleCacheDir === undefined ? null : resolve(options.bundleCacheDir);
    const initialDags = options.dags ?? [];
    if (initialDags.length === 0 && this.#dagSource === null && !this.#useSerializedDagDefinitions) {
      throw new TypeError('Provide at least one DAG or a DAG source.');
    }
    if (this.#useSerializedDagDefinitions && this.#dagSource !== null) {
      throw new TypeError('Serialized DAG mode does not accept a DAG source.');
    }
    this.metadataStore = options.metadataStore;
    this.#syncDeadlinePoller = new DeadlinePoller(this.metadataStore, 'sync');
    this.#asyncDeadlinePoller = new DeadlinePoller(this.metadataStore, 'async');
    this.#assetPartitionWaitMonitor = new AssetPartitionWaitMonitor(this.metadataStore);
    this.#useJobSchedule = getUseJobSchedule();
    this.metrics = options.metrics ?? noopMetricRecorder;
    this.maxActiveRuns = options.maxActiveRuns ?? 16;
    this.maxRunsPerDagPerLoop = options.maxRunsPerDagPerLoop ?? 100;
    this.pollIntervalMs = options.pollIntervalMs ?? 1000;
    this.shutdownGracePeriodMs = options.shutdownGracePeriodMs ?? null;
    this.#onError = options.onError ?? reportSchedulerError;
    if (!Number.isSafeInteger(this.maxActiveRuns) || this.maxActiveRuns < 1) {
      throw new RangeError('maxActiveRuns must be a positive safe integer.');
    }
    if (!Number.isSafeInteger(this.maxRunsPerDagPerLoop) || this.maxRunsPerDagPerLoop < 1) {
      throw new RangeError('maxRunsPerDagPerLoop must be a positive safe integer.');
    }
    if (!Number.isSafeInteger(this.pollIntervalMs) || this.pollIntervalMs < 10 || this.pollIntervalMs > 60_000) {
      throw new RangeError('pollIntervalMs must be an integer from 10 through 60000.');
    }
    if (this.shutdownGracePeriodMs !== null &&
        (!Number.isSafeInteger(this.shutdownGracePeriodMs) || this.shutdownGracePeriodMs < 0 ||
          this.shutdownGracePeriodMs > 2_147_483_647)) {
      throw new RangeError('shutdownGracePeriodMs must be an integer from 0 through 2147483647.');
    }

    for (const dag of initialDags) {
      if (this.#dagsById.has(dag.dagId)) {
        throw new Error('Scheduler received duplicate DAG ID "' + dag.dagId + '".');
      }
      this.#dagsById.set(dag.dagId, dag);
    }
    this.executor = new LocalExecutor({
      maxConcurrency: options.maxConcurrency ?? getDefaultSchedulerParallelism(),
      metadataStore: this.metadataStore,
      metrics: this.metrics,
      ...(options.taskRunner === undefined ? {} : { taskRunner: options.taskRunner }),
      ...(options.taskRunners === undefined ? {} : { taskRunners: options.taskRunners }),
      ...(options.defaultExecutorName === undefined ? {} : { defaultExecutorName: options.defaultExecutorName }),
    });
    if (this.#useSerializedDagDefinitions && this.executor.taskRunner.runsPinnedBundleCode !== true) {
      throw new TypeError('Serialized DAG mode requires a task runner for pinned bundle execution.');
    }
    this.triggerer = new TriggererService({
      metadataStore: this.metadataStore,
      pollTriggers: options.embeddedTriggerer ?? (getAirflowConfigBoolean('core', 'multi_team') !== true),
      allTeams: true,
      pollAsyncDeadlineCallbacks: false,
      ...(options.triggerRegistry === undefined ? {} : { triggerRegistry: options.triggerRegistry }),
      ...(options.triggererConcurrency === undefined ? {} : { maxConcurrency: options.triggererConcurrency }),
      ...(options.asyncDeadlineCallbackQueues === undefined
        ? {}
        : { deadlineCallbackQueues: options.asyncDeadlineCallbackQueues }),
      metrics: this.metrics,
      pollIntervalMs: this.pollIntervalMs,
      onError: (error) => this.#onError(error),
    });
  }

  get dags(): readonly DAG[] {
    return Object.freeze([...this.#dagsById.values()].filter((dag) => !this.#blockedStaticDagIds.has(dag.dagId)));
  }

  start(): void {
    if (this.#loop !== null) {
      throw new Error('Scheduler is already running.');
    }
    this.#stopRequested = false;
    this.#loopWakeup = new AbortController();
    this.#loop = this.#runLoop().finally(() => {
      this.#loop = null;
    });
  }

  async stop(): Promise<void> {
    this.#stopRequested = true;
    this.#loopWakeup.abort();
    await this.#loop;
    await this.#tickPromise;
    await this.triggerer.stop();
    for (const active of this.#activeDeadlineCallbacks.values()) {
      active.controller.abort();
    }
    await Promise.all([...this.#activeDeadlineCallbacks.values()].map((active) => active.promise));
    const drained = Promise.all(this.#activeRuns.values());
    if (this.shutdownGracePeriodMs === null) {
      await drained;
    } else {
      let timer: NodeJS.Timeout | undefined;
      const expired = await Promise.race([
        drained.then(() => false),
        new Promise<boolean>((resolve) => { timer = setTimeout(() => resolve(true), this.shutdownGracePeriodMs!); }),
      ]);
      if (timer !== undefined) clearTimeout(timer);
      if (expired) {
        await Promise.all([...this.#runControls.values()].map(async ({ dagId, runId, lease, controller }) => {
          try {
            await this.metadataStore.interruptDagRunExecutionLease(dagId, runId, lease);
          } catch (error) {
            this.#onError(error, dagId, runId);
          } finally {
            controller.abort(new DagRunLeaseLostError());
          }
        }));
        await drained;
      }
    }
    await this.metadataStore.stopComponentHeartbeat(this.#heartbeatInstanceId);
  }

  runOnce(now = new Date()): Promise<void> {
    if (this.#stopRequested || this.#tickRunning) return Promise.resolve();
    const tick = this.#runOnce(now).finally(() => {
      if (this.#tickPromise === tick) this.#tickPromise = null;
    });
    this.#tickPromise = tick;
    return tick;
  }

  async #runOnce(now: Date): Promise<void> {
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Scheduler time must be a valid Date.');
    }
    if (this.#tickRunning) {
      return;
    }
    this.#tickRunning = true;
    this.#resolvedDagsForTick = new Map();
    const tickStartedAt = performance.now();
    try {
      await this.executor.initialize();
      await this.metadataStore.heartbeatComponent({
        instanceId: this.#heartbeatInstanceId,
        component: 'scheduler',
        hostname: hostname(),
        heartbeatAt: new Date(),
      });
      this.metrics.increment('scheduler_heartbeat', 1, { component: 'scheduler' });
      if (this.#dagSource !== null) {
        await this.#refreshDagSource(now);
      } else {
        this.#currentBundle = null;
        if (this.#useSerializedDagDefinitions) {
          const serializedDags = await this.#loadSerializedDags();
          this.#dagsById.clear();
          for (const [dagId, dag] of serializedDags) {
            this.#dagsById.set(dagId, dag);
          }
        } else {
          const ownedIds = await this.metadataStore.getOwnedDagDefinitionIds(
            [...this.#dagsById.values()].filter((dag) => this.#persistedDefinitionVersions.has(dag.dagId)).map((dag) => dag.dagId),
          );
          for (const dag of this.#dagsById.values()) {
            const definition = dag.toDefinition();
            const version = JSON.stringify(definition);
            if (this.#persistedDefinitionVersions.get(dag.dagId) !== version || !ownedIds.has(dag.dagId)) {
              try {
                await this.metadataStore.saveDagDefinition(definition, this.#registeredAt, undefined, undefined, dag.timetable);
              } catch (error) {
                if (!(error instanceof DagSourceConflictError)) throw error;
                this.#persistedDefinitionVersions.delete(dag.dagId);
                this.#blockedStaticDagIds.add(dag.dagId);
                this.#reportDagOwnershipError(error);
                continue;
              }
              this.#blockedStaticDagIds.delete(dag.dagId);
              this.#reportedDagOwnershipErrors.delete(dag.dagId);
              this.#persistedDefinitionVersions.set(dag.dagId, version);
            }
          }
        }
      }
      if (!this.#useSerializedDagDefinitions && this.#dagSource === null) {
        await this.metadataStore.syncRegisteredAssetWatcherDefinitions(now);
      }
      await this.metadataStore.refreshUnversionedDagRunVersions(
        this.#schedulingScope(), this.executor.defaultExecutorName, now,
        (team, requested) => this.executor.resolveExecutorName(team, requested),
        (error, dagId) => this.#reportSerializedDagIssue(
          dagId + '\u0000executor\u0000' + String(error),
          'DAG "' + dagId + '" needs an executor configuration update. ' + String(error), dagId,
        ),
      );
      await this.#checkDagRunTimeouts(now);
      for (const dag of this.dags) {
        if (this.#blockedStaticDagIds.has(dag.dagId)) continue;
        try {
          const scheduledAllowed = isDagRunTypeAllowed(dag.allowedRunTypes, 'scheduled');
          const assetAllowed = isDagRunTypeAllowed(dag.allowedRunTypes, 'asset_triggered');
          if (this.#useJobSchedule) {
            if (dag.partitionedAssetTimetable !== null) {
              if (assetAllowed) await this.#createPartitionedAssetTriggeredRuns(dag, now);
            } else if (dag.assetTimeMode === 'or') {
              if (scheduledAllowed) await this.#createDueRuns(dag, now);
              if (assetAllowed) await this.#createAssetTriggeredRuns(dag, now);
            } else if (dag.assetTimeMode === 'and') {
              if (scheduledAllowed) await this.#createDueRuns(dag, now, dag.assetSchedule);
            } else if (dag.assetSchedule === null) {
              if (scheduledAllowed) await this.#createDueRuns(dag, now);
            } else {
              if (assetAllowed) await this.#createAssetTriggeredRuns(dag, now);
            }
          }
          await this.metadataStore.refreshDagSchedulePreview(dag, now);
          this.#reportedSchedulingErrors.delete(dag.dagId);
        } catch (error) {
          this.metrics.increment('scheduler.dag_scheduling_errors', 1, {
            component: 'scheduler', dag_id: dag.dagId, ...await dagTeamMetricAttributes(this.metadataStore, dag.dagId),
          });
          const message = error instanceof Error ? error.name + ': ' + error.message : String(error);
          if (this.#reportedSchedulingErrors.get(dag.dagId) !== message) {
            this.#reportedSchedulingErrors.set(dag.dagId, message);
            this.#onError(error, dag.dagId);
          }
        }
      }
      for (const dagId of this.#reportedSchedulingErrors.keys()) {
        if (!this.#dagsById.has(dagId)) this.#reportedSchedulingErrors.delete(dagId);
      }
      try {
        const missing = await this.#assetPartitionWaitMonitor.check(now);
        if (missing.length > 0) {
          console.warn('No registered DAG matches pending partition timeout entries: ' + [...missing].sort().join(', '));
        }
      } catch (error) {
        this.#onError(error);
      }
      await this.#processDeadlineAlerts(now);
      await this.metadataStore.expireTaskTriggers(this.#schedulingScope(), now);
      await this.triggerer.runOnce(now);
      await this.#recoverExpiredRuns(now);
      await this.#dispatchReadyDeferredRuns(now);
      await this.#dispatchReadyRuns(now);
      await this.metadataStore.reconcileBackfillStates(now);
      await this.metadataStore.reconcileDrainingDags(this.#schedulingScope(), now);
    } finally {
      this.#resolvedDagsForTick = null;
      try {
        this.metrics.timing('scheduler.scheduler_loop_duration', performance.now() - tickStartedAt, {
          component: 'scheduler',
        });
        this.metrics.gauge('scheduler.active_runs', this.#activeRuns.size, { component: 'scheduler' });
      } finally {
        this.#tickRunning = false;
      }
    }
  }

  async #refreshDagSource(now: Date): Promise<void> {
    const source = this.#dagSource;
    if (source === null) return;
    const sourceBundleName = source.bundleName;
    const reparseRequests = sourceBundleName === undefined || source.requestFileReparse === undefined
      ? []
      : await this.metadataStore.listDagFileReparseRequests(sourceBundleName);
    let snapshot: Awaited<ReturnType<DagSource['load']>>;
    const refreshedDags = new Map<string, DAG>();
    const publications: ReturnType<typeof prepareDagPublication>[] = [];
    try {
      for (const request of reparseRequests) source.requestFileReparse?.(request.relativeFileloc);
      snapshot = await source.load();
      for (const loaded of snapshot.dags) {
        if (refreshedDags.has(loaded.dag.dagId)) {
          throw new Error('DAG source returned duplicate DAG ID "' + loaded.dag.dagId + '".');
        }
        refreshedDags.set(loaded.dag.dagId, loaded.dag);
        publications.push(prepareDagPublication(loaded, snapshot, sourceBundleName));
      }
    } catch (error) {
      if (!this.#hasPublishedDagSource) this.#dagsById.clear();
      const message = error instanceof Error ? error.name + ': ' + error.message : String(error);
      this.metrics.increment('scheduler.dag_source_refresh_errors', 1, { component: 'scheduler' });
      if (this.#reportedDagSourceError !== message) {
        this.#reportedDagSourceError = message;
        this.#onError(error);
      }
      return;
    }
    this.#reportedDagSourceError = null;
    const importErrors = new Map<string, DagImportError>(
      (snapshot.importErrors ?? []).map((error) => [error.relativeFileloc, error]),
    );
    if (snapshot.bundle !== null && snapshot.bundle !== undefined) {
      await this.metadataStore.saveDagBundleSnapshot(snapshot.bundle, now);
    }
    const ownedIds = await getOwnedDagSourceIds(this.metadataStore,
      publications.filter(({ loaded, version }) => this.#persistedDefinitionVersions.get(loaded.dag.dagId) === version)
        .map(({ loaded, source }) => ({ dagId: loaded.dag.dagId, source })),
    );
    for (const { loaded, definition, version, source } of publications) {
      if (this.#persistedDefinitionVersions.get(loaded.dag.dagId) !== version || !ownedIds.has(loaded.dag.dagId)) {
        try {
          await this.metadataStore.saveDagDefinition(definition, loaded.parsedAt, source, undefined, loaded.dag.timetable);
        } catch (error) {
          if (!(error instanceof DagSourceConflictError)) throw error;
          refreshedDags.delete(loaded.dag.dagId);
          this.#persistedDefinitionVersions.delete(loaded.dag.dagId);
          this.#reportDagOwnershipError(error);
          addDagSourceConflict(importErrors, snapshot.sourceRoot, loaded.sourceFile, error);
          continue;
        }
        this.#reportedDagOwnershipErrors.delete(loaded.dag.dagId);
        this.#persistedDefinitionVersions.set(loaded.dag.dagId, version);
      }
    }
    if (snapshot.bundle !== null && snapshot.bundle !== undefined) {
      await this.metadataStore.saveDagImportErrors(
        snapshot.bundle.bundleName, snapshot.bundle.bundleVersion, [...importErrors.values()], now,
      );
    }
    const publishedBundleName = snapshot.bundle?.bundleName ?? sourceBundleName;
    await this.metadataStore.syncDagSourceDefinitions(
      snapshot.sourceRoot,
      snapshot.filePaths,
      [...refreshedDags.keys()],
      publishedBundleName,
    );
    await this.metadataStore.syncDagSourceWarnings(snapshot.warnings ?? [], now, {
      sourceRoot: snapshot.sourceRoot,
      ...(publishedBundleName === undefined ? {} : { bundleName: publishedBundleName }),
    });
    await this.metadataStore.syncRegisteredAssetWatcherDefinitions(now);
    if (
      reparseRequests.length > 0 &&
      sourceBundleName !== undefined &&
      snapshot.bundle?.bundleName === sourceBundleName
    ) {
      await this.metadataStore.deleteDagFileReparseRequests(
        sourceBundleName,
        reparseRequests.map((request) => request.relativeFileloc),
      );
    }
    for (const dagId of this.#persistedDefinitionVersions.keys()) {
      if (!refreshedDags.has(dagId)) this.#persistedDefinitionVersions.delete(dagId);
    }
    this.#dagsById.clear();
    for (const [dagId, dag] of refreshedDags) this.#dagsById.set(dagId, dag);
    this.#currentBundle = snapshot.bundle ?? null;
    this.#hasPublishedDagSource = true;
  }

  #reportDagOwnershipError(error: DagSourceConflictError): void {
    if (this.#reportedDagOwnershipErrors.get(error.dagId) === error.message) return;
    this.#reportedDagOwnershipErrors.set(error.dagId, error.message);
    this.metrics.increment('scheduler.dag_source_conflicts', 1, { component: 'scheduler' });
    this.#onError(error, error.dagId);
  }

  async #runLoop(): Promise<void> {
    while (!this.#stopRequested) {
      try {
        await this.runOnce();
        if (!this.#stopRequested && !this.triggerer.isRunning) {
          this.triggerer.start();
        }
      } catch (error) {
        this.metrics.increment('scheduler.loop_failures', 1, { component: 'scheduler' });
        this.#onError(error);
      }
      if (!this.#stopRequested) {
        await delay(this.pollIntervalMs, this.#loopWakeup.signal);
      }
    }
  }

  async #processDeadlineAlerts(now: Date): Promise<void> {
    await this.#planUnplannedDeadlineRuns(now);
    await this.#resolveWaitingDeadlineRuns(now);

    const syncSlots = this.executor.maxConcurrency - this.#activeDeadlineCallbacks.size;
    if (syncSlots > 0) {
      const due = await this.#syncDeadlinePoller.poll(now, syncSlots, new Date(), this.#schedulingScope());
      for (const deadline of due) {
        if (this.#activeDeadlineCallbacks.size >= this.executor.maxConcurrency) {
          break;
        }
        if (this.#activeDeadlineCallbacks.has(deadlineErrorKey(deadline.dagId, deadline.runId, deadline.name))) continue;
        const execution = await this.#resolveDeadlineExecution(deadline);
        if (execution === null || execution.alert.callback.kind !== 'sync') {
          continue;
        }
        const claimedAt = new Date();
        const claimed = await this.metadataStore.claimDagRunDeadline(
          deadline.dagId,
          deadline.runId,
          deadline.name,
          randomUUID(),
          now,
          new Date(claimedAt.getTime() + deadlineLeaseDurationMs),
          claimedAt,
          undefined,
          getDagRunDefinitionVersionId(execution.record.dagRun),
        );
        if (claimed !== null) {
          this.#startSyncDeadlineCallback(claimed, execution.dag, execution.record);
        }
      }
    }

    if (!this.triggerer.pollTriggers) return;
    const asyncCapacity = this.triggerer.availableCapacity;
    if (asyncCapacity > 0) {
      const due = await this.#asyncDeadlinePoller.poll(now, asyncCapacity, new Date(), this.#schedulingScope());
      for (const deadline of due) {
        const execution = await this.#resolveDeadlineExecution(deadline);
        if (execution === null || execution.alert.callback.kind !== 'async') {
          continue;
        }
        const dispatched = await this.triggerer.dispatchDeadlineCallback({
          deadline,
          callback: execution.alert.callback,
          context: createDeadlineRunContext(execution.record.dagRun, deadline),
          ...(this.#useSerializedDagDefinitions
            ? {
                runnerWaitsForCancellation: true,
                callbackRunner: (invocation, signal) => this.executor.runAsyncDeadlineCallback(
                  execution.dag,
                  deadline.name,
                  invocation.context,
                  signal,
                ),
              }
            : {}),
        }, now);
        if (!dispatched) {
          break;
        }
      }
    }
  }

  async #planUnplannedDeadlineRuns(now: Date): Promise<void> {
    const lanes = [
      { name: 'live', states: ['queued', 'running'], pages: 5 },
      { name: 'history', states: ['success', 'failed'], pages: 1 },
    ] as const;
    let highWaterMark: number | undefined;
    for (const lane of lanes) {
      const cursor = this.#deadlinePlanningCursors[lane.name];
      const scope = this.#schedulingScope();
      if (cursor.throughId === null) {
        // Each sweep has a fixed end so older records are revisited under continuous arrivals.
        highWaterMark ??= await this.metadataStore.getDagRunHighWaterMark();
        cursor.throughId = highWaterMark;
      }
      if (cursor.throughId === 0) {
        cursor.throughId = null;
        continue;
      }
      for (let index = 0; index < lane.pages && !this.#stopRequested; index += 1) {
        const page = await this.metadataStore.listUnplannedDagRunRecords(
          cursor.afterId, 100, scope, lane.states, cursor.throughId,
        );
        const emptyPlans: DagRunDeadlinePlanningTarget[] = [];
        for (const record of page.items) {
          let dag: DAG | undefined;
          try {
            dag = await this.#resolveDagForRun(record.dagRun);
          } catch (error) {
            this.#reportDeadlineError(error, record.dagRun.dagId, record.dagRun.runId, 'bundle');
            continue;
          }
          if (dag === undefined) continue;
          if (dag.deadline.length === 0) {
            emptyPlans.push(deadlinePlanningTarget(record));
            continue;
          }
          const durationsByLimit = new Map<number, readonly number[]>();
          const plan: DagRunDeadlinePlanInput[] = [];
          let planFailed = false;
          for (const alert of dag.deadline) {
            let resolution: Awaited<ReturnType<typeof resolveDeadlineTime>>;
            try {
              resolution = await resolveDeadlineTime(alert, record.dagRun, this.metadataStore, durationsByLimit);
              this.#reportedDeadlineErrors.delete(deadlineErrorKey(
                record.dagRun.dagId, record.dagRun.runId, alert.name ?? 'deadline',
              ));
            } catch (error) {
              this.#reportDeadlineError(error, record.dagRun.dagId, record.dagRun.runId, alert.name ?? 'deadline');
              if (!(error instanceof DeadlineTimeOutOfRangeError)) {
                planFailed = true;
                break;
              }
              resolution = { deadlineAt: null, state: 'skipped' };
            }
            plan.push({
              name: alert.name!, reference: alert.reference, intervalMs: alert.intervalMs,
              callbackKind: alert.callback.kind, queue: alert.callback.kind === 'async' ? alert.callback.queue : null,
              deadlineAt: resolution.deadlineAt, state: resolution.state,
            });
          }
          if (planFailed) continue;
          try {
            await this.metadataStore.planDagRunDeadlines(deadlinePlanningTarget(record), now, plan);
            this.#reportedDeadlineErrors.delete(deadlineErrorKey(record.dagRun.dagId, record.dagRun.runId, 'plan'));
          } catch (error) {
            this.#reportDeadlineError(error, record.dagRun.dagId, record.dagRun.runId, 'plan');
          }
        }
        if (emptyPlans.length > 0) {
          const first = emptyPlans[0]!;
          try {
            await this.metadataStore.planEmptyDagRunDeadlines(emptyPlans, now);
            this.#reportedDeadlineErrors.delete(deadlineErrorKey(first.dagId, first.runId, 'plan-batch'));
          } catch (error) {
            this.#reportDeadlineError(error, first.dagId, first.runId, 'plan-batch');
          }
        }
        if (page.nextCursor === null || page.nextCursor >= cursor.throughId) {
          cursor.afterId = 0;
          cursor.throughId = null;
          break;
        }
        cursor.afterId = page.nextCursor;
      }
    }
  }

  async #resolveWaitingDeadlineRuns(now: Date): Promise<void> {
    if (this.#waitingDeadlineThroughId === null) {
      this.#waitingDeadlineThroughId = await this.metadataStore.getDagRunHighWaterMark();
    }
    const throughRunId = this.#waitingDeadlineThroughId;
    if (throughRunId === 0) {
      this.#waitingDeadlineThroughId = null;
      return;
    }
    for (let index = 0; index < 5 && !this.#stopRequested; index += 1) {
      const page = await this.metadataStore.listWaitingDagRunDeadlines(
        this.#waitingDeadlineCursor, 100, this.#schedulingScope(), { startedOnly: true, throughRunId },
      );
      const records = await this.metadataStore.getDagRunRecordsByIdentities(page.items);
      const recordsByRun = new Map(records.map((record) => [
        keyForRun(record.dagRun.dagId, record.dagRun.runId), record,
      ]));
      const durationsByRun = new Map<string, Map<number, readonly number[]>>();
      for (const deadline of page.items) {
        const runKey = keyForRun(deadline.dagId, deadline.runId);
        const record = recordsByRun.get(runKey);
        if (record === undefined || record.dagRun.startDate === null) {
          continue;
        }
        let dag: DAG | undefined;
        try {
          dag = await this.#resolveDagForRun(record.dagRun);
        } catch (error) {
          this.#reportDeadlineError(error, deadline.dagId, deadline.runId, 'bundle');
          continue;
        }
        if (dag === undefined) continue;
        const alert = dag.deadline.find((candidate) => candidate.name === deadline.name);
        let resolution: Awaited<ReturnType<typeof resolveDeadlineTime>> = { deadlineAt: null, state: 'skipped' };
        if (alert !== undefined) {
          try {
            const durations = durationsByRun.get(runKey) ?? new Map<number, readonly number[]>();
            durationsByRun.set(runKey, durations);
            resolution = await resolveDeadlineTime(alert, record.dagRun, this.metadataStore, durations);
            this.#reportedDeadlineErrors.delete(deadlineErrorKey(deadline.dagId, deadline.runId, deadline.name));
          } catch (error) {
            this.#reportDeadlineError(error, deadline.dagId, deadline.runId, deadline.name);
            if (!(error instanceof DeadlineTimeOutOfRangeError)) continue;
          }
        }
        if (resolution.state === 'waiting') {
          continue;
        }
        try {
          await this.metadataStore.resolveWaitingDagRunDeadline(
            deadline.dagId, deadline.runId, deadline.name, resolution.deadlineAt, now,
            deadlinePlanningTarget(record),
          );
          this.#reportedDeadlineErrors.delete(deadlineErrorKey(deadline.dagId, deadline.runId, 'resolve-plan'));
        } catch (error) {
          this.#reportDeadlineError(error, deadline.dagId, deadline.runId, 'resolve-plan');
        }
      }
      if (page.nextCursor === null) {
        this.#waitingDeadlineCursor = undefined;
        this.#waitingDeadlineThroughId = null;
        return;
      }
      this.#waitingDeadlineCursor = page.nextCursor;
    }
  }

  async #resolveDeadlineExecution(deadline: DagRunDeadlineRecord): Promise<{
    readonly record: DagRunRecord;
    readonly dag: DAG;
    readonly alert: DeadlineAlert;
  } | null> {
    const record = await this.metadataStore.getDagRunRecord(deadline.dagId, deadline.runId);
    if (record === null) {
      return null;
    }
    try {
      const dag = await this.#resolveDagForRun(record.dagRun);
      const alert = dag?.deadline.find((candidate) => candidate.name === deadline.name);
      if (dag === undefined || alert === undefined || alert.callback.kind !== deadline.callbackKind) {
        return null;
      }
      this.#reportedDeadlineErrors.delete(deadlineErrorKey(deadline.dagId, deadline.runId, 'bundle'));
      return { record, dag, alert };
    } catch (error) {
      this.#reportDeadlineError(error, deadline.dagId, deadline.runId, 'bundle');
      return null;
    }
  }

  #startSyncDeadlineCallback(
    deadline: DagRunDeadlineRecord,
    dag: DAG,
    record: DagRunRecord,
  ): void {
    const key = deadlineErrorKey(deadline.dagId, deadline.runId, deadline.name);
    const controller = new AbortController();
    const promise = this.#executeSyncDeadlineCallback(deadline, dag, record, controller)
      .catch((error: unknown) => this.#reportDeadlineError(error, deadline.dagId, deadline.runId, deadline.name))
      .finally(() => this.#activeDeadlineCallbacks.delete(key));
    this.#activeDeadlineCallbacks.set(key, { controller, promise });
  }

  async #executeSyncDeadlineCallback(
    deadline: DagRunDeadlineRecord,
    dag: DAG,
    record: DagRunRecord,
    controller: AbortController,
  ): Promise<void> {
    const owner = deadline.leaseOwner;
    if (owner === null) throw new Error('Deadline execution lease owner is missing.');
    let leaseLost = false;
    const leaseController = new AbortController();
    const leaseState = {
      expiresAtMs: deadline.leaseExpiresAt?.getTime() ?? Date.now() + deadlineLeaseDurationMs,
    };
    const heartbeat = this.#startLeaseHeartbeat(
      deadline.dagId,
      deadline.runId,
      leaseController,
      leaseState,
      (renewedAtMs) => this.metadataStore.renewDagRunDeadlineLease(
        deadline.dagId,
        deadline.runId,
        deadline.name,
        owner,
        new Date(renewedAtMs + deadlineLeaseDurationMs),
      ),
      deadlineLeaseDurationMs,
      () => { leaseLost = true; controller.abort(); },
      (error) => this.#reportDeadlineError(error, deadline.dagId, deadline.runId, deadline.name),
    );
    const teamAttributes = await dagTeamMetricAttributes(this.metadataStore, deadline.dagId);
    try {
      await this.executor.runDeadlineCallback(
        dag,
        deadline.name,
        createDeadlineRunContext(record.dagRun, deadline),
        controller.signal,
      );
      if (!controller.signal.aborted) {
        const finished = await this.metadataStore.finishDagRunDeadline(
          deadline.dagId,
          deadline.runId,
          deadline.name,
          owner,
        );
        if (finished) {
          this.metrics.increment('deadline_callbacks.succeeded', 1, {
            component: 'scheduler', callback_kind: 'sync', ...teamAttributes,
          });
        } else {
          leaseLost = true;
          controller.abort(new DagRunLeaseLostError());
        }
      }
    } catch (error) {
      if (!this.#stopRequested && !leaseLost && !controller.signal.aborted) {
        const retryDelayMs = Math.min(5 * 60_000, 1000 * 2 ** Math.min(deadline.attempts, 8));
        await this.metadataStore.retryDagRunDeadline(
          deadline.dagId,
          deadline.runId,
          deadline.name,
          owner,
          new Date(Date.now() + retryDelayMs),
          toTaskFailure(error),
        );
        this.metrics.increment('deadline_callbacks.failed', 1, {
          component: 'scheduler', callback_kind: 'sync', ...teamAttributes,
        });
        this.#reportDeadlineError(error, deadline.dagId, deadline.runId, deadline.name);
      }
    } finally {
      await heartbeat.stop();
      if (this.#stopRequested && !leaseLost) {
        await this.metadataStore.releaseDagRunDeadline(
          deadline.dagId,
          deadline.runId,
          deadline.name,
          owner,
        );
      }
    }
  }

  #reportDeadlineError(error: unknown, dagId: string, runId: string, key: string): void {
    const reportKey = deadlineErrorKey(dagId, runId, key);
    if (this.#reportedDeadlineErrors.has(reportKey)) {
      return;
    }
    this.#reportedDeadlineErrors.add(reportKey);
    if (this.#reportedDeadlineErrors.size > 10_000) {
      const oldest = this.#reportedDeadlineErrors.values().next().value;
      if (oldest !== undefined) {
        this.#reportedDeadlineErrors.delete(oldest);
      }
    }
    this.#onError(error, dagId, runId);
  }

  async #checkDagRunTimeouts(now: Date): Promise<void> {
    let cursor = '';
    while (true) {
      const page = await this.metadataStore.listDagRunBatchRecords({
        states: ['running'],
        pageLimit: 100,
        cursor,
      }, this.#schedulingScope());
      for (const record of page.items) {
        const { dagRun } = record;
        if (dagRun.startDate === null) {
          continue;
        }
        const runKey = keyForRun(dagRun.dagId, dagRun.runId);
        let dag: DAG | undefined;
        try {
          dag = await this.#resolveDagForRun(dagRun);
        } catch (error) {
          if (!this.#reportedBundleResolutionErrors.has(runKey)) {
            this.#reportedBundleResolutionErrors.add(runKey);
            this.#onError(error, dagRun.dagId, dagRun.runId);
          }
          continue;
        }
        const timeoutMs = dag?.dagRunTimeoutMs;
        if (
          dag === undefined || timeoutMs === undefined || timeoutMs === null || timeoutMs === 0 ||
          now.getTime() - dagRun.startDate.getTime() < timeoutMs
        ) {
          continue;
        }
        let result;
        try {
          result = await this.metadataStore.setDagRunState(
            dagRun.dagId, dagRun.runId, 'failed', dag.toDefinition().tasks, now,
            { timedOut: true, expectedDagVersionId: getDagRunDefinitionVersionId(dagRun) },
          );
        } catch (error) {
          if (error instanceof DagRunDefinitionChangedError) continue;
          throw error;
        }
        if (result === 'updated') {
          this.executor.cancelDagRun(dagRun.dagId, dagRun.runId);
          this.metrics.increment('dagrun.timeouts', 1, {
            component: 'scheduler',
            dag_id: dagRun.dagId,
            run_type: dagRun.runType,
            ...await dagTeamMetricAttributes(this.metadataStore, dagRun.dagId),
          });
        }
      }
      if (page.nextCursor === null) {
        return;
      }
      cursor = page.nextCursor;
    }
  }

  async #matchAssetSchedule(
    dag: DAG,
    schedule: NonNullable<DAG['assetSchedule']>,
  ): Promise<{ readonly events: readonly AssetEvent[]; readonly queuedEventIds: readonly string[] } | null> {
    const references = getAssetScheduleReferences(schedule);
    const queued = (await this.metadataStore.listUnconsumedAssetEvents(dag.dagId, references, dag.catchup))
      .filter((event) => event.partitionKey === null);
    const trigger = selectAssetEventMatch(schedule, queued, dag.batchAssetEvents);
    if (trigger === null) return null;
    const events = dag.catchup
      ? selectAssetEventMatch(schedule, (await this.metadataStore.listUnconsumedAssetEvents(
          dag.dagId, references, true, true,
        )).filter((event) => event.partitionKey === null), dag.batchAssetEvents)
      : trigger;
    if (events === null) return null;
    return { events, queuedEventIds: trigger.map((event) => event.eventId) };
  }

  async #createDueRuns(dag: DAG, now: Date, assetGate: DAG['assetSchedule'] = null): Promise<void> {
    const activeRuns = await this.metadataStore.countActiveDagRuns(dag.dagId);
    const availableRunSlots = dag.maxActiveRuns - activeRuns;
    if (availableRunSlots < 1) {
      return;
    }
    const latest = await this.metadataStore.getLastAutomatedDagRun(
      dag.dagId, dag.timetable?.partitioned === true, dag.timetable,
    );
    let lastInfo: DagRunInfo | null = null;
    if (latest !== null) {
      lastInfo = automatedRunInfo(latest.dagRun, dag.timetable);
    }
    const timeCursor = usesTimeScheduleCursor(dag.timetable, dag, lastInfo)
      ? await this.metadataStore.getTimeScheduleCursor(dag.toDefinition(), now)
      : undefined;
    if (timeCursor === null) return;
    let previousRunId = latest?.dagRun.runId ?? null;
    let dueRuns: readonly DagRunInfo[];
    if (timeCursor === undefined) {
      dueRuns = this.#planner.planDueRuns(dag, lastInfo, now, Math.min(this.maxRunsPerDagPerLoop, availableRunSlots));
    } else {
      const next = this.#planner.nextRunInfo(dag, lastInfo, timeCursor.evaluatedAt);
      dueRuns = next !== null && next.runAfter.getTime() <= now.getTime() ? [next] : [];
    }
    for (const runInfo of dueRuns) {
      let assetEventIds: readonly string[] = [];
      let queuedAssetEventIds: readonly string[] | undefined;
      if (assetGate !== null) {
        const match = await this.#matchAssetSchedule(dag, assetGate);
        if (match === null) {
          break;
        }
        assetEventIds = match.events.map((assetEvent) => assetEvent.eventId);
        queuedAssetEventIds = match.queuedEventIds;
      }
      const queuedAt = new Date(now);
      const runId = generateTimetableRunId(dag.timetable, 'scheduled', runInfo);
      const dagRun: DagRun = Object.freeze({
        dagId: dag.dagId,
        runId,
        runType: 'scheduled',
        state: 'queued',
        queuedAt,
        logicalDate: runInfo.logicalDate,
        partitionKey: runInfo.partitionKey ?? null,
        partitionDate: runInfo.partitionDate ?? null,
        dataIntervalStart: runInfo.dataInterval?.start ?? null,
        dataIntervalEnd: runInfo.dataInterval?.end ?? null,
        runAfter: runInfo.runAfter,
        startDate: null,
        endDate: null,
      });
      const event: Extract<DagRunEvent, { type: 'dag_run_state' }> = Object.freeze({
        type: 'dag_run_state',
        dagId: dag.dagId,
        runId,
        state: 'queued',
        timestamp: queuedAt,
      });
      const created = await this.metadataStore.tryCreateScheduledDagRun(
        dagRun,
        event,
        {},
        dag.maxActiveRuns,
        assetEventIds,
        timeCursor,
        queuedAssetEventIds,
        { previousRunId, timetable: dag.timetable },
      );
      if (!created) {
        break;
      }
      previousRunId = runId;
    }
  }

  async #createAssetTriggeredRuns(dag: DAG, now: Date): Promise<void> {
    const schedule = dag.assetSchedule;
    if (schedule === null) {
      return;
    }
    const activeRuns = await this.metadataStore.countActiveDagRuns(dag.dagId);
    const availableRunSlots = dag.maxActiveRuns - activeRuns;
    if (availableRunSlots < 1) {
      return;
    }
    const runLimit = Math.min(this.maxRunsPerDagPerLoop, availableRunSlots);

    for (let index = 0; index < runLimit; index += 1) {
      const match = await this.#matchAssetSchedule(dag, schedule);
      if (match === null) {
        return;
      }
      const runAfter = new Date(latestAssetEventTime(match.events));
      const queuedAt = new Date(now);
      const runId = generateDagRunId('asset_triggered', runAfter, null);
      const dagRun: DagRun = Object.freeze({
        dagId: dag.dagId,
        runId,
        runType: 'asset_triggered',
        state: 'queued',
        queuedAt,
        logicalDate: null,
        partitionKey: null,
        partitionDate: null,
        dataIntervalStart: null,
        dataIntervalEnd: null,
        runAfter,
        startDate: null,
        endDate: null,
      });
      const event: Extract<DagRunEvent, { type: 'dag_run_state' }> = Object.freeze({
        type: 'dag_run_state',
        dagId: dag.dagId,
        runId,
        state: 'queued',
        timestamp: queuedAt,
      });
      const created = await this.metadataStore.tryCreateAssetTriggeredDagRun(
        dagRun,
        event,
        {},
        dag.maxActiveRuns,
        match.events.map((assetEvent) => assetEvent.eventId),
        match.queuedEventIds,
      );
      if (!created) {
        return;
      }
    }
  }

  async #createPartitionedAssetTriggeredRuns(dag: DAG, now: Date): Promise<void> {
    const schedule = dag.partitionedAssetTimetable;
    if (schedule === null) {
      return;
    }
    const fingerprint = getPartitionedAssetFingerprint(serializeTimetable(schedule), serializeAssetSchedule(schedule.assets));
    if (fingerprint === null || !(await this.metadataStore.preparePartitionedAssetSchedule(dag.dagId, fingerprint, now))) {
      return;
    }
    const activeRuns = await this.metadataStore.countActiveDagRuns(dag.dagId);
    const availableRunSlots = dag.maxActiveRuns - activeRuns;
    const references = getAssetScheduleReferences(schedule.assets);
    const events = await this.metadataStore.listPartitionedAssetCandidateEvents(dag.dagId, references);
    const unmappedEventIds: string[] = [];
    const matches = selectPartitionedAssetEventMatches(
      schedule,
      events,
      schedule.batchAssetEvents,
      (event, referenceKey, error) => {
        const message = error instanceof Error ? error.message : String(error);
        const errorKey = [event.eventId, referenceKey, message].join('\u0000');
        if (!this.#reportedPartitionMapperErrors.has(errorKey)) {
          this.#reportedPartitionMapperErrors.add(errorKey);
          if (this.#reportedPartitionMapperErrors.size > 10_000) {
            const oldestError = this.#reportedPartitionMapperErrors.values().next().value;
            if (oldestError !== undefined) {
              this.#reportedPartitionMapperErrors.delete(oldestError);
            }
          }
          this.#onError(
            new Error(
              'Could not map partitioned asset event ' + event.eventId +
              ' for ' + referenceKey + ': ' + message,
              { cause: error },
            ),
            dag.dagId,
          );
        }
      },
      (event) => unmappedEventIds.push(event.eventId),
    );
    await this.metadataStore.recordPartitionedAssetRunMappings(
      dag.dagId,
      matches.map((match) => ({
        partitionKey: match.partitionKey,
        clauseKey: match.clauseKey,
        partitionDate: match.partitionDate,
        runAfter: match.runAfter,
        batchAssetEvents: schedule.batchAssetEvents,
        keyLogs: match.keyLogs,
      })),
      now,
      fingerprint,
      unmappedEventIds,
    );
    if (availableRunSlots < 1) {
      return;
    }
    const runLimit = Math.min(this.maxRunsPerDagPerLoop, availableRunSlots);
    if (schedule.batchAssetEvents) await this.metadataStore.mergePendingPartitionBatches(dag.dagId);
    const pageSize = 1000;
    let after: Pick<PartitionedAssetPendingRunRecord, 'id' | 'runAfter'> | undefined;
    let createdRuns = 0;
    while (createdRuns < runLimit && !this.#stopRequested) {
      const pendingRuns = await this.metadataStore.listPendingPartitionedAssetRuns(dag.dagId, pageSize, after);
      if (pendingRuns.length === 0) return;
      for (const pendingRun of pendingRuns) {
        if (createdRuns >= runLimit) {
          return;
        }
        const readyEventIds = selectPartitionedAssetPendingRunEvents(schedule, pendingRun, (referenceKey, reason) => {
          const errorKey = pendingRun.id + '\u0000' + referenceKey + '\u0000' + reason;
          if (!this.#reportedPartitionReadinessErrors.has(errorKey)) {
            this.#reportedPartitionReadinessErrors.add(errorKey);
            if (this.#reportedPartitionReadinessErrors.size > 10_000) {
              const oldestError = this.#reportedPartitionReadinessErrors.values().next().value;
              if (oldestError !== undefined) {
                this.#reportedPartitionReadinessErrors.delete(oldestError);
              }
            }
            this.#onError(new Error(
              'Partitioned DAG run ' + dag.dagId + '/' + pendingRun.id +
              ' cannot evaluate the partition for ' + referenceKey + ': ' + reason,
            ), dag.dagId);
          }
        });
        if (readyEventIds === null) {
          continue;
        }
        const runAfter = new Date(now);
        const queuedAt = new Date(now);
        const runId = generateDagRunId('asset_triggered', runAfter, null);
        const dagRun: DagRun = Object.freeze({
          dagId: dag.dagId,
          runId,
          runType: 'asset_triggered',
          state: 'queued',
          queuedAt,
          logicalDate: null,
          partitionKey: pendingRun.partitionKey,
          partitionDate: pendingRun.partitionDate,
          dataIntervalStart: null,
          dataIntervalEnd: null,
          runAfter,
          startDate: null,
          endDate: null,
        });
        const event: Extract<DagRunEvent, { type: 'dag_run_state' }> = Object.freeze({
          type: 'dag_run_state',
          dagId: dag.dagId,
          runId,
          state: 'queued',
          timestamp: queuedAt,
        });
        const created = await this.metadataStore.tryCreatePartitionedAssetDagRun(
          pendingRun.id,
          dagRun,
          event,
          {},
          dag.maxActiveRuns,
          readyEventIds,
          fingerprint,
        );
        if (created) {
          createdRuns += 1;
        }
      }
      if (pendingRuns.length < pageSize) return;
      after = pendingRuns[pendingRuns.length - 1];
    }
  }

  async #recoverExpiredRuns(now: Date): Promise<void> {
    let offset = 0;
    const pageSize = 100;
    while (this.#activeRuns.size < this.maxActiveRuns && !this.#stopRequested) {
      const records = await this.metadataStore.listExpiredDagRunExecutionLeases(
        now, pageSize, this.#schedulingScope(), offset,
      );
      if (records.length === 0) return;
      let removed = 0;
      for (const record of records) {
        if (this.#activeRuns.size >= this.maxActiveRuns || this.#stopRequested) return;
        const { dagId, runId } = record.dagRun;
        const key = keyForRun(dagId, runId);
        if (this.#activeRuns.has(key)) continue;
        let dag: DAG | undefined;
        try {
          dag = await this.#resolveDagForRun(record.dagRun);
        } catch (error) {
          if (!this.#reportedBundleResolutionErrors.has(key)) {
            this.#reportedBundleResolutionErrors.add(key);
            this.#onError(error, dagId, runId);
          }
          continue;
        }
        if (dag === undefined) continue;
        const leaseState = { expiresAtMs: Date.now() + DAG_RUN_EXECUTION_LEASE_MS };
        const lease = await this.metadataStore.claimDagRunExecutionLease(
          dagId, runId, 'running', DAG_RUN_EXECUTION_LEASE_MS, true,
        );
        if (lease === null) continue;
        try {
          if (!(await this.metadataStore.quiesceDagRunWorkloads(dagId, runId, lease))) {
            await this.metadataStore.expireDagRunExecutionLease(dagId, runId, lease);
            removed += 1;
            continue;
          }
        } catch (error) {
          await this.metadataStore.expireDagRunExecutionLease(dagId, runId, lease);
          if (!(error instanceof DagRunLeaseLostError)) this.#onError(error, dagId, runId);
          continue;
        }
        removed += 1;
        const resolvedDag = dag;
        this.#startTrackedRun(key, record, lease, async (controller) => {
          const heartbeat = this.#startLeaseHeartbeat(
            dagId,
            runId,
            controller,
            leaseState,
            () => this.metadataStore.renewDagRunExecutionLease(
              dagId, runId, lease, DAG_RUN_EXECUTION_LEASE_MS,
            ),
          );
          try {
            await this.metadataStore.discardDagRunTaskSlotClaims(dagId, runId, lease);
            const instances = await this.metadataStore.listTaskInstances(dagId, runId);
            const prepareRecovery = this.executor.createInterruptedTaskRecovery(resolvedDag, record, lease, controller.signal);
            for (const instance of instances) {
              if (controller.signal.aborted) throw controller.signal.reason;
              if (instance.state !== 'running' && instance.state !== 'queued') continue;
              const timestamp = new Date();
              const event = (state: TaskInstance['state'], tryNumber: number, error: TaskInstance['error']) => ({
                type: 'task_instance_state' as const, dagId, runId, taskId: instance.taskId,
                state, tryNumber, timestamp, error,
              });
              if (instance.state === 'queued') {
                const scheduled = { ...instance, state: 'scheduled' as const, queuedWhen: null };
                await this.metadataStore.recordTaskInstanceState(
                  scheduled, event('scheduled', instance.tryNumber, null), [], undefined, lease,
                );
                continue;
              }
              const error = { name: 'TaskInstanceLostError', message: 'The scheduler stopped while the task was running.', stack: null };
              const failed: TaskInstance = {
                ...instance, state: 'failed', error, endDate: timestamp,
                durationMs: instance.startDate === null ? 0 : Math.max(0, timestamp.getTime() - instance.startDate.getTime()),
              };
              const task = resolvedDag.getTask(instance.taskId);
              const { decision, notify } = await waitForAbortable(prepareRecovery(instance), controller.signal);
              if (controller.signal.aborted) throw controller.signal.reason;
              let action = decision.action;
              let reason = decision.reason;
              if (action === RetryAction.RESCHEDULE && task !== undefined) {
                const count = (instance.rescheduleCount ?? 0) + 1;
                const started = instance.rescheduleStartedAt ?? timestamp;
                const bounded = (decision.maxReschedules !== null && count > decision.maxReschedules) ||
                  (decision.rescheduleTimeoutMs !== null &&
                    timestamp.getTime() - started.getTime() >= decision.rescheduleTimeoutMs);
                if (!bounded) {
                  const rescheduled: TaskInstance = {
                    ...instance, state: 'up_for_reschedule', error,
                    rescheduleCount: count, rescheduleStartedAt: started,
                    nextRunAt: new Date(Math.min(timestamp.getTime() + (decision.delayMs ?? task.retryDelayMs), 8_640_000_000_000_000)),
                    retryReason: reason,
                  };
                  await this.metadataStore.recordTaskInstanceState(
                    rescheduled, event('up_for_reschedule', instance.tryNumber, error), [], undefined, lease,
                  );
                  continue;
                }
                action = RetryAction.DEFAULT;
                reason = 'Reschedule limit reached.';
              }
              if (task !== undefined && action !== RetryAction.FAIL && instance.tryNumber < instance.maxTries) {
                const delay = action === RetryAction.RETRY && decision.delayMs !== null ? decision.delayMs : computeTaskRetryDelayMs({
                  baseDelayMs: task.retryDelayMs, exponentialBackoff: task.retryExponentialBackoff,
                  maxRetryDelayMs: task.maxRetryDelayMs, globalMaxRetryDelayMs: getMaxTaskRetryDelayMs(),
                  dagId, taskId: instance.taskId, logicalDate: record.dagRun.logicalDate,
                  failedTryNumber: instance.tryNumber,
                });
                const retry: TaskInstance = {
                  ...instance, state: 'up_for_retry', tryNumber: instance.tryNumber + 1,
                  nextRunAt: new Date(Math.min(timestamp.getTime() + delay, 8_640_000_000_000_000)), retryReason: reason,
                  startDate: null, endDate: null, durationMs: null, error: null,
                  hostname: null, unixname: null, pid: null, queuedWhen: null, scheduledWhen: null,
                  rescheduleCount: 0, rescheduleStartedAt: null,
                };
                await this.metadataStore.recordTaskInstanceRetry(
                  failed, event('failed', failed.tryNumber, error),
                  retry, event('up_for_retry', retry.tryNumber, null), lease,
                );
                await waitForAbortable(notify(retry, 'retry'), controller.signal);
              } else {
                const finalFailure = { ...failed, retryReason: reason };
                await this.metadataStore.recordTaskInstanceState(
                  finalFailure, event('failed', failed.tryNumber, error), [], undefined, lease,
                );
                await waitForAbortable(notify(finalFailure, 'failure'), controller.signal);
              }
            }
          } catch (error) {
            if (!(error instanceof DagRunLeaseLostError)) this.#onError(error, dagId, runId);
            await this.metadataStore.expireDagRunExecutionLease(dagId, runId, lease);
            return;
          } finally {
            await heartbeat.stop();
          }
          if (controller.signal.aborted) return;
          try {
            await this.metadataStore.reclaimDagRunTriggerClaims(dagId, runId, lease);
            const owner = randomUUID();
            const claimedAt = new Date();
            const triggerLeaseState = { expiresAtMs: claimedAt.getTime() + DAG_RUN_EXECUTION_LEASE_MS };
            const triggers = await this.metadataStore.claimReadyTaskTriggers(
              dagId, runId, owner, claimedAt, new Date(triggerLeaseState.expiresAtMs), lease,
            );
            await this.#resumeWithTriggers(
              record, resolvedDag, lease, controller, triggers, owner, leaseState, triggerLeaseState,
            );
          } catch (error) {
            await this.metadataStore.expireDagRunExecutionLease(dagId, runId, lease);
            if (!(error instanceof DagRunLeaseLostError)) this.#onError(error, dagId, runId);
          }
        });
      }
      // Claimed runs and runs waiting for cancellation leave the result set.
      offset += records.length - removed;
      if (records.length < pageSize) return;
    }
  }

  async #dispatchReadyDeferredRuns(now: Date): Promise<void> {
    let offset = 0;
    const pageSize = 100;
    while (this.#activeRuns.size < this.maxActiveRuns && !this.#stopRequested) {
      const readyRuns = await this.metadataStore.listReadyDeferredDagRuns(now, pageSize, this.#schedulingScope(), offset);
      if (readyRuns.length === 0) return;
      let removed = 0;
      for (const record of readyRuns) {
        if (this.#activeRuns.size >= this.maxActiveRuns || this.#stopRequested) return;
        const key = keyForRun(record.dagRun.dagId, record.dagRun.runId);
        if (this.#activeRuns.has(key)) {
          continue;
        }

        let dag: DAG | undefined;
        try {
          dag = await this.#resolveDagForRun(record.dagRun);
          this.#reportedBundleResolutionErrors.delete(key);
        } catch (error) {
          if (!this.#reportedBundleResolutionErrors.has(key)) {
            this.#reportedBundleResolutionErrors.add(key);
            this.#onError(error, record.dagRun.dagId, record.dagRun.runId);
          }
          continue;
        }
        if (dag === undefined) {
          if (!this.#reportedMissingDagIds.has(record.dagRun.dagId)) {
            this.#reportedMissingDagIds.add(record.dagRun.dagId);
            this.#onError(
              new Error('No loaded DAG is registered for deferred run "' + record.dagRun.dagId + '".'),
              record.dagRun.dagId,
              record.dagRun.runId,
            );
          }
          continue;
        }
        this.#reportedMissingDagIds.delete(record.dagRun.dagId);

        const leaseState = { expiresAtMs: Date.now() + DAG_RUN_EXECUTION_LEASE_MS };
        const lease = await this.metadataStore.claimDagRunExecutionLease(
          record.dagRun.dagId, record.dagRun.runId, 'running', DAG_RUN_EXECUTION_LEASE_MS,
        );
        if (lease === null) continue;
        const owner = randomUUID();
        const claimedAt = new Date();
        const triggerLeaseState = { expiresAtMs: claimedAt.getTime() + DAG_RUN_EXECUTION_LEASE_MS };
        let triggers: readonly import('./storage/metadata-store.js').TaskTriggerRecord[];
        try {
          triggers = await this.metadataStore.claimReadyTaskTriggers(
            record.dagRun.dagId, record.dagRun.runId, owner,
            claimedAt, new Date(triggerLeaseState.expiresAtMs), lease,
          );
        } catch (error) {
          await this.metadataStore.releaseDagRunExecutionLease(record.dagRun.dagId, record.dagRun.runId, lease);
          throw error;
        }
        if (triggers.length === 0) {
          await this.metadataStore.releaseDagRunExecutionLease(record.dagRun.dagId, record.dagRun.runId, lease);
          continue;
        }
        removed += 1;
        this.#startTrackedRun(key, record, lease, (controller) =>
          this.#resumeWithTriggers(record, dag, lease, controller, triggers, owner, leaseState, triggerLeaseState));
      }
      // Claimed runs are no longer eligible for this page.
      offset += readyRuns.length - removed;
      if (readyRuns.length < pageSize) return;
    }
  }

  async #resumeWithTriggers(
    record: DagRunRecord, dag: DAG, lease: string, controller: AbortController,
    triggers: readonly import('./storage/metadata-store.js').TaskTriggerRecord[], owner: string,
    leaseState: DagRunExecutionLeaseState,
    triggerLeaseState: DagRunExecutionLeaseState,
  ): Promise<void> {
    const { dagId, runId } = record.dagRun;
    const triggerIds = triggers.map((trigger) => trigger.triggerId);
    const heartbeat = this.#startLeaseHeartbeat(
      dagId,
      runId,
      controller,
      triggerLeaseState,
      () => this.metadataStore.renewTaskTriggerClaims(
        triggerIds,
        owner,
        new Date(Date.now() + DAG_RUN_EXECUTION_LEASE_MS),
      ),
    );
    try {
      await this.#runWithExecutionLease(record, lease, controller, () =>
        this.executor.resumePersisted(dag, record, triggers, lease, controller.signal), leaseState);
    } finally {
      await heartbeat.stop();
      try {
        if (controller.signal.aborted) await this.metadataStore.releaseTaskTriggerClaims(triggerIds, owner);
        else await this.metadataStore.acknowledgeTaskTriggerClaims(triggerIds, owner);
      } catch (error) {
        this.#onError(error, dagId, runId);
      }
    }
  }

  #startTrackedRun(
    key: string, record: DagRunRecord, lease: string, operation: (controller: AbortController) => Promise<void>,
  ): void {
    const { dagId, runId } = record.dagRun;
    const controller = new AbortController();
    this.#runControls.set(key, { dagId, runId, lease, controller });
    const promise = Promise.resolve().then(() => operation(controller))
      .catch((error: unknown) => this.#onError(error, dagId, runId))
      .finally(() => {
        this.#activeRuns.delete(key);
        this.#runControls.delete(key);
      });
    this.#activeRuns.set(key, promise);
  }

  #startLeaseHeartbeat(
    dagId: string,
    runId: string,
    controller: AbortController,
    leaseState: DagRunExecutionLeaseState,
    renew: (renewedAtMs: number) => Promise<boolean>,
    leaseDurationMs = DAG_RUN_EXECUTION_LEASE_MS,
    onLeaseLost?: () => void,
    onError?: (error: unknown) => void,
  ): DagRunExecutionLeaseHeartbeat {
    return startLeaseHeartbeat(
      controller, leaseState, renew, onError ?? ((error) => this.#onError(error, dagId, runId)),
      leaseDurationMs, onLeaseLost,
    );
  }

  async #runWithExecutionLease(
    record: DagRunRecord,
    lease: string,
    controller: AbortController,
    run: () => Promise<unknown>,
    leaseState: DagRunExecutionLeaseState,
  ): Promise<void> {
    const { dagId, runId } = record.dagRun;
    let lost = false;
    const heartbeat = this.#startLeaseHeartbeat(
      dagId,
      runId,
      controller,
      leaseState,
      () => this.metadataStore.renewDagRunExecutionLease(
        dagId, runId, lease, DAG_RUN_EXECUTION_LEASE_MS,
      ),
    );
    try {
      if (controller.signal.aborted) throw controller.signal.reason;
      await waitForAbortable(run(), controller.signal);
      if (controller.signal.aborted) throw controller.signal.reason;
    } catch (error) {
      if (error instanceof DagRunPausedError) {
        lost = true;
        if (!controller.signal.aborted) controller.abort(error);
      } else {
        const ownershipLost = lost || controller.signal.aborted || error instanceof DagRunLeaseLostError;
        if (ownershipLost && !controller.signal.aborted) controller.abort(new DagRunLeaseLostError());
        lost = true;
        if (!ownershipLost) lost = !(await this.#markRunFailed(record, error, lease));
      }
    } finally {
      await heartbeat.stop();
      if (controller.signal.aborted) lost = true;
      try {
        if (lost) {
          await this.metadataStore.expireDagRunExecutionLease(dagId, runId, lease);
        } else {
          await this.metadataStore.releaseDagRunExecutionLease(dagId, runId, lease);
        }
      } catch (error) {
        this.#onError(error, dagId, runId);
      }
    }
  }

  async #markRunFailed(record: DagRunRecord, error: unknown, lease?: string): Promise<boolean> {
    const dagId = record.dagRun.dagId;
    const runId = record.dagRun.runId;
    this.#onError(error, dagId, runId);
    let currentRun;
    try {
      currentRun = await this.metadataStore.getDagRunRecord(dagId, runId);
    } catch (readError) {
      this.#onError(readError, dagId, runId);
      return false;
    }
    if (currentRun === null || currentRun.dagRun.state !== 'running') {
      return true;
    }
    const versionId = getDagRunDefinitionVersionId(record.dagRun);
    if (getDagRunDefinitionVersionId(currentRun.dagRun) !== versionId) return false;
    const finishedAt = new Date();
    const failedRun: DagRun = Object.freeze({
      ...currentRun.dagRun,
      state: 'failed',
      startDate: currentRun.dagRun.startDate ?? finishedAt,
      endDate: finishedAt,
    });
    const event: Extract<DagRunEvent, { type: 'dag_run_state' }> = Object.freeze({
      type: 'dag_run_state',
      dagId,
      runId,
      state: 'failed',
      timestamp: finishedAt,
    });
    try {
      await this.metadataStore.recordDagRunState(failedRun, event, lease, versionId);
      return true;
    } catch (stateError) {
      if (stateError instanceof DagRunDefinitionChangedError) return false;
      this.#onError(stateError, dagId, runId);
      return false;
    }
  }

  async #dispatchReadyRuns(now: Date): Promise<void> {
    let offset = 0;
    const pageSize = 100;
    const blockedDagLimits = new Set<string>();
    while (this.#activeRuns.size < this.maxActiveRuns && !this.#stopRequested) {
      const page = await this.metadataStore.listReadyDagRunRecords(
        now, { limit: pageSize, offset }, this.#schedulingScope(),
      );
      if (page.items.length === 0) return;
      let admitted = 0;
      for (const record of page.items) {
        if (this.#activeRuns.size >= this.maxActiveRuns || this.#stopRequested) return;
        let dag: DAG | undefined;
        try {
          dag = await this.#resolveDagForRun(record.dagRun);
          this.#reportedBundleResolutionErrors.delete(keyForRun(record.dagRun.dagId, record.dagRun.runId));
        } catch (error) {
          const resolutionKey = keyForRun(record.dagRun.dagId, record.dagRun.runId);
          if (!this.#reportedBundleResolutionErrors.has(resolutionKey)) {
            this.#reportedBundleResolutionErrors.add(resolutionKey);
            this.#onError(error, record.dagRun.dagId, record.dagRun.runId);
          }
          continue;
        }
        if (dag === undefined) {
          if (!this.#reportedMissingDagIds.has(record.dagRun.dagId)) {
            this.#reportedMissingDagIds.add(record.dagRun.dagId);
            this.#onError(
              new Error('No loaded DAG is registered for queued run "' + record.dagRun.dagId + '".'),
              record.dagRun.dagId,
              record.dagRun.runId,
            );
          }
          continue;
        }
        const limitKey = JSON.stringify([dag.dagId, dag.maxActiveRuns]);
        if (record.backfillId === null && blockedDagLimits.has(limitKey)) continue;
        this.#reportedMissingDagIds.delete(record.dagRun.dagId);

        const key = record.dagRun.dagId + '\u0000' + record.dagRun.runId;
        if (this.#activeRuns.has(key)) {
          continue;
        }
        const leaseState = { expiresAtMs: Date.now() + DAG_RUN_EXECUTION_LEASE_MS };
        const lease = await this.metadataStore.claimDagRunExecutionLease(
          record.dagRun.dagId, record.dagRun.runId, 'queued', DAG_RUN_EXECUTION_LEASE_MS,
        );
        if (lease === null) continue;
        const startedAt = new Date();
        let claimed: boolean;
        try {
          const backfill = record.backfillId === null ? null : await this.metadataStore.getBackfillRecord(record.backfillId);
          if (record.backfillId !== null && backfill === null) {
            await this.metadataStore.releaseDagRunExecutionLease(record.dagRun.dagId, record.dagRun.runId, lease);
            continue;
          }
          claimed = await this.metadataStore.claimQueuedDagRun(
            record.dagRun.dagId, record.dagRun.runId, startedAt, dag.maxActiveRuns,
            backfill === null ? undefined : { id: backfill.id, maxActiveRuns: backfill.maxActiveRuns }, lease,
          );
        } catch (error) {
          await this.metadataStore.expireDagRunExecutionLease(record.dagRun.dagId, record.dagRun.runId, lease);
          this.#onError(error, record.dagRun.dagId, record.dagRun.runId);
          continue;
        }
        if (!claimed) {
          await this.metadataStore.releaseDagRunExecutionLease(record.dagRun.dagId, record.dagRun.runId, lease);
          if (record.backfillId === null &&
              await this.metadataStore.countRunningDagRuns(dag.dagId, true) >= dag.maxActiveRuns) {
            blockedDagLimits.add(limitKey);
          }
          continue;
        }
        admitted += 1;
        this.#startTrackedRun(key, record, lease, (controller) =>
          this.#runWithExecutionLease(record, lease, controller, () =>
            this.executor.runClaimed(dag, record, startedAt, lease, controller.signal), leaseState));
      }
      // Admitted runs leave the queue while blocked runs remain in place.
      offset += page.items.length - admitted;
      if (page.items.length < pageSize) return;
    }
  }

  #schedulingScope(): DagRunSchedulingScope | undefined {
    if (this.#useSerializedDagDefinitions) return undefined;
    const bundleName = this.#currentBundle?.bundleName ?? this.#dagSource?.bundleName;
    return {
      dagIds: [...this.#dagsById.keys()].filter((dagId) => !this.#blockedStaticDagIds.has(dagId)),
      ...(bundleName === undefined ? {} : { bundleName }),
    };
  }

  async #loadSerializedDags(): Promise<Map<string, DAG>> {
    const dags = new Map<string, DAG>();
    const activeDagIds = new Set<string>();
    const pageSize = 1000;
    let offset = 0;
    while (true) {
      const page = await this.metadataStore.listDagDefinitions({ limit: pageSize, offset });
      for (const record of page.items) {
        if (record.isStale) {
          continue;
        }
        activeDagIds.add(record.definition.dagId);
        const limitations = getDagDefinitionRuntimeLimitations(record.definition);
        if (limitations.length > 0) {
          this.#reportSerializedDagIssue(
            record.definition.dagId + '\u0000' + record.versionNumber + '\u0000' + limitations.join(','),
            'DAG "' + record.definition.dagId + '" needs ' + limitations.join(', ') +
              ' before serialized scheduling can execute it.',
            record.definition.dagId,
          );
          continue;
        }
        if (record.bundleName === null || record.bundleVersion === null) {
          this.#reportSerializedDagIssue(
            record.definition.dagId + '\u0000' + record.versionNumber + '\u0000missing-bundle',
            'DAG "' + record.definition.dagId + '" has no pinned source bundle for worker execution.',
            record.definition.dagId,
          );
          continue;
        }
        const sourceRoot = record.sourceRoot ?? process.cwd();
        const version = JSON.stringify([
          record.versionNumber,
          record.updatedAt.toISOString(),
          record.bundleName,
          record.bundleVersion,
          record.teamName,
        ]);
        const cached = this.#serializedDagCache.get(record.definition.dagId);
        if (cached?.version === version) {
          dags.set(record.definition.dagId, cached.dag);
          continue;
        }
        const source: DagTaskSourceDescriptor = Object.freeze({
          dagId: record.definition.dagId,
          sourceRoot,
          bundleCacheDir: this.#bundleCacheDir ?? resolve(sourceRoot, '.airflow-ts/bundles'),
          bundleName: record.bundleName,
          bundleVersion: record.bundleVersion,
        });
        try {
          const dag = deserializeDAGDefinition(record.definition, source);
          const callbackLimitations = this.executor.getSerializedDagRuntimeLimitations(dag, record.teamName);
          if (callbackLimitations.length > 0) {
            this.#reportSerializedDagIssue(
              record.definition.dagId + '\u0000' + record.versionNumber + '\u0000callbacks',
              'DAG "' + record.definition.dagId + '" needs ' + callbackLimitations.join(', ') + '.',
              record.definition.dagId,
            );
            continue;
          }
          this.#serializedDagCache.set(record.definition.dagId, { version, versionNumber: record.versionNumber, dag });
          this.#reportedSerializedDagIssues.delete(
            record.definition.dagId + '\u0000' + record.versionNumber + '\u0000missing-bundle',
          );
          dags.set(record.definition.dagId, dag);
        } catch (error) {
          this.#reportSerializedDagIssue(
            record.definition.dagId + '\u0000' + record.versionNumber + '\u0000deserialize',
            'DAG "' + record.definition.dagId + '" could not be rehydrated from its serialized definition: ' +
              (error instanceof Error ? error.message : String(error)),
            record.definition.dagId,
          );
        }
      }
      offset += page.items.length;
      if (page.items.length < pageSize || offset >= page.totalEntries) {
        break;
      }
    }
    for (const dagId of this.#serializedDagCache.keys()) {
      if (!activeDagIds.has(dagId)) {
        this.#serializedDagCache.delete(dagId);
      }
    }
    return dags;
  }

  #reportSerializedDagIssue(key: string, message: string, dagId: string): void {
    if (this.#reportedSerializedDagIssues.has(key)) {
      return;
    }
    this.#reportedSerializedDagIssues.add(key);
    this.#onError(new Error(message), dagId);
    if (this.#reportedSerializedDagIssues.size > 10_000) {
      const oldest = this.#reportedSerializedDagIssues.values().next().value;
      if (oldest !== undefined) {
        this.#reportedSerializedDagIssues.delete(oldest);
      }
    }
  }

  async #resolveDagForRun(dagRun: DagRun): Promise<DAG | undefined> {
    const cache = this.#resolvedDagsForTick;
    const key = JSON.stringify([
      dagRun.dagId, getDagRunDefinitionVersionId(dagRun), dagRun.bundleName ?? null, dagRun.bundleVersion ?? null,
    ]);
    if (cache?.has(key)) return cache.get(key);
    const dag = await this.#loadDagForRun(dagRun);
    if (cache !== null) {
      if (cache.size >= 4096) cache.clear();
      cache.set(key, dag);
    }
    return dag;
  }

  async #loadDagForRun(dagRun: DagRun): Promise<DAG | undefined> {
    if (this.#blockedStaticDagIds.has(dagRun.dagId)) return undefined;
    if (this.#useSerializedDagDefinitions) {
      return await this.#resolveSerializedDagForRun(dagRun);
    }
    const sourceBundleName = this.#currentBundle?.bundleName ?? this.#dagSource?.bundleName;
    if (sourceBundleName !== undefined) {
      if (dagRun.bundleName != null && dagRun.bundleName !== sourceBundleName) return undefined;
      if (dagRun.bundleName == null && !this.#dagsById.has(dagRun.dagId)) return undefined;
    } else if (!this.#dagsById.has(dagRun.dagId)) {
      return undefined;
    }
    const currentDag = this.#dagsById.get(dagRun.dagId);
    const versionId = getDagRunDefinitionVersionId(dagRun);
    const unversionedSnapshot = dagRun.bundleVersioningDisabled && dagRun.bundleVersion == null && versionId !== null
      ? await this.metadataStore.getDagVersionById(dagRun.dagId, versionId) : null;
    const bundleName = dagRun.bundleName ?? unversionedSnapshot?.bundleName;
    const bundleVersion = dagRun.bundleVersion ?? unversionedSnapshot?.bundleVersion;
    if (bundleVersion == null || bundleName == null) {
      return await this.#validateLoadedDagForRun(dagRun, currentDag);
    }
    if (
      currentDag !== undefined &&
      this.#currentBundle?.bundleName === bundleName &&
      this.#currentBundle.bundleVersion === bundleVersion
    ) {
      return await this.#validateLoadedDagForRun(dagRun, currentDag);
    }
    if (this.#dagSource?.loadVersion === undefined) {
      throw new Error(`DAG run "${dagRun.dagId}/${dagRun.runId}" requires bundle "${bundleName}/${bundleVersion}".`);
    }
    const key = bundleName + '\u0000' + bundleVersion;
    let dags = this.#loadedBundleDags.get(key);
    if (dags === undefined) {
      const bundle = await this.metadataStore.getDagBundleSnapshot(bundleName, bundleVersion);
      if (bundle === null) {
        throw new Error(`DAG bundle snapshot "${bundleName}/${bundleVersion}" was not found.`);
      }
      const loaded = await this.#dagSource.loadVersion(bundle);
      dags = new Map(loaded.dags.map((entry) => [entry.dag.dagId, entry.dag]));
    }
    this.#loadedBundleDags.delete(key);
    this.#loadedBundleDags.set(key, dags);
    while (this.#loadedBundleDags.size > 16) {
      const oldestKey = this.#loadedBundleDags.keys().next().value;
      if (oldestKey === undefined) {
        break;
      }
      this.#loadedBundleDags.delete(oldestKey);
    }
    return await this.#validateLoadedDagForRun(dagRun, dags.get(dagRun.dagId));
  }

  async #validateLoadedDagForRun(dagRun: DagRun, currentDag: DAG | undefined): Promise<DAG | undefined> {
    const versionId = getDagRunDefinitionVersionId(dagRun);
    if (currentDag === undefined || versionId == null) return currentDag;
    const version = await this.metadataStore.getDagVersionById(dagRun.dagId, versionId);
    if (version === null) {
      throw new Error(`DAG run "${dagRun.dagId}/${dagRun.runId}" requires an unavailable DAG version.`);
    }
    if (dagRun.bundleName != null && dagRun.bundleVersion != null &&
        (version.bundleName !== dagRun.bundleName || version.bundleVersion !== dagRun.bundleVersion)) {
      throw new Error(`DAG run "${dagRun.dagId}/${dagRun.runId}" has an inconsistent bundle version.`);
    }
    const cached = this.#serializedDagCache.get(dagRun.dagId);
    const matches = this.#useSerializedDagDefinitions
      ? cached?.dag === currentDag && cached.versionNumber === version.versionNumber
      : isDeepStrictEqual(
          JSON.parse(JSON.stringify(currentDag.toDefinition())),
          normalizeLegacyDagDefinition(version.versionData),
        );
    if (!matches) {
      throw new Error(
        `DAG run "${dagRun.dagId}/${dagRun.runId}" requires DAG version ${version.versionNumber}. ` +
        'Load the matching DAG definition to continue.',
      );
    }
    return currentDag;
  }

  async #resolveSerializedDagForRun(dagRun: DagRun): Promise<DAG | undefined> {
    const currentDag = this.#dagsById.get(dagRun.dagId);
    let pinnedVersion: DagVersionRecord | null = null;
    const versionId = getDagRunDefinitionVersionId(dagRun);
    if (versionId !== null) {
      pinnedVersion = await this.metadataStore.getDagVersionById(dagRun.dagId, versionId);
      if (pinnedVersion === null || (!dagRun.bundleVersioningDisabled &&
          dagRun.bundleVersion != null && (pinnedVersion.bundleName !== dagRun.bundleName ||
            pinnedVersion.bundleVersion !== dagRun.bundleVersion))) {
        throw new Error(`DAG run "${dagRun.dagId}/${dagRun.runId}" requires an unavailable serialized DAG version.`);
      }
    }
    const bundleName = dagRun.bundleName ?? (dagRun.bundleVersioningDisabled ? pinnedVersion?.bundleName : null);
    const bundleVersion = dagRun.bundleVersion ?? (dagRun.bundleVersioningDisabled ? pinnedVersion?.bundleVersion : null);
    if (bundleName == null || bundleVersion == null) {
      return await this.#validateLoadedDagForRun(dagRun, currentDag);
    }
    if (pinnedVersion !== null && (pinnedVersion.bundleName !== bundleName || pinnedVersion.bundleVersion !== bundleVersion)) {
      throw new Error(`DAG run "${dagRun.dagId}/${dagRun.runId}" has an inconsistent serialized DAG version.`);
    }
    const currentSource = currentDag === undefined ? null : getDagSourceDescriptor(currentDag);
    const currentCache = this.#serializedDagCache.get(dagRun.dagId);
    if (
      currentDag !== undefined &&
      currentSource?.bundleName === bundleName &&
      currentSource.bundleVersion === bundleVersion &&
      (pinnedVersion === null ||
        (currentCache?.dag === currentDag && currentCache.versionNumber === pinnedVersion.versionNumber))
    ) {
      return currentDag;
    }

    const currentRecord = await this.metadataStore.getDagDefinitionRecord(dagRun.dagId);
    const cacheKey = JSON.stringify([dagRun.dagId, pinnedVersion?.id ?? null, bundleName, bundleVersion, currentRecord?.teamName ?? null]);
    const cached = this.#serializedVersionDags.get(cacheKey);
    if (cached !== undefined) {
      return cached;
    }
    const version = pinnedVersion ?? (await this.metadataStore.listDagVersions(dagRun.dagId, {
      limit: 1, orderBy: ['-version_number'], bundleName, bundleVersion,
    })).items[0];
    if (version == null) {
      throw new Error(
        'DAG run "' + dagRun.dagId + '/' + dagRun.runId + '" requires an unavailable serialized bundle definition.',
      );
    }
    const limitations = getDagDefinitionRuntimeLimitations(version.versionData);
    if (limitations.length > 0) {
      throw new Error(
        'Pinned DAG version "' + dagRun.dagId + '/' + version.versionNumber +
          '" needs ' + limitations.join(', ') + ' before serialized scheduling can execute it.',
      );
    }
    const sourceRoot = currentRecord?.sourceRoot ?? process.cwd();
    const source: DagTaskSourceDescriptor = Object.freeze({
      dagId: dagRun.dagId,
      sourceRoot,
      bundleCacheDir: this.#bundleCacheDir ?? resolve(sourceRoot, '.airflow-ts/bundles'),
      bundleName,
      bundleVersion,
    });
    const dag = deserializeDAGDefinition(version.versionData, source);
    const callbackLimitations = this.executor.getSerializedDagRuntimeLimitations(dag, currentRecord?.teamName ?? null);
    if (callbackLimitations.length > 0) {
      throw new Error(
        'Pinned DAG version "' + dagRun.dagId + '/' + version.versionNumber + '" needs ' +
          callbackLimitations.join(', ') + '.',
      );
    }
    this.#serializedVersionDags.set(cacheKey, dag);
    if (this.#serializedVersionDags.size > 256) {
      const oldest = this.#serializedVersionDags.keys().next().value;
      if (oldest !== undefined) {
        this.#serializedVersionDags.delete(oldest);
      }
    }
    return dag;
  }
}

function prepareDagPublication(
  loaded: LoadedDag, snapshot: Awaited<ReturnType<DagSource['load']>>, sourceBundleName?: string,
) {
  const definition = loaded.dag.toDefinition();
  const source = dagSourceLocation(snapshot.sourceRoot, loaded, snapshot.bundle, sourceBundleName);
  const version = JSON.stringify({
    definition,
    parsedAt: loaded.parsedAt.toISOString(),
    sourceFile: loaded.sourceFile,
    sourceLanguage: source.sourceLanguage,
    bundleName: source.bundleName,
    bundleVersion: source.bundleVersion,
  });
  return { loaded, definition, version, source };
}

function keyForRun(dagId: string, runId: string): string {
  return dagId + '\u0000' + runId;
}

const deadlineLeaseDurationMs = 30_000;

class DeadlineTimeOutOfRangeError extends RangeError {}

function deadlineErrorKey(dagId: string, runId: string, name: string): string {
  return dagId + '\u0000' + runId + '\u0000' + name;
}

function deadlinePlanningTarget(record: DagRunRecord): DagRunDeadlinePlanningTarget {
  const run = record.dagRun;
  return { dagId: run.dagId, runId: run.runId, dagVersionId: getDagRunDefinitionVersionId(run),
    recordId: record.id, queuedAt: run.queuedAt, startDate: run.startDate, state: run.state };
}

async function resolveDeadlineTime(
  alert: DeadlineAlert,
  dagRun: DagRun,
  metadataStore: MetadataStore,
  durationsByLimit: Map<number, readonly number[]>,
): Promise<Pick<DagRunDeadlinePlanInput, 'deadlineAt' | 'state'>> {
  let referenceTime: Date | null;
  switch (alert.reference.kind) {
    case 'dagrun_queued_at':
      referenceTime = dagRun.queuedAt;
      break;
    case 'dagrun_logical_date':
      referenceTime = dagRun.logicalDate;
      break;
    case 'fixed_datetime':
      referenceTime = new Date(alert.reference.datetime);
      break;
    case 'average_runtime': {
      if (dagRun.state === 'queued' || dagRun.startDate === null) {
        return { deadlineAt: null, state: 'waiting' };
      }
      let durations = durationsByLimit.get(alert.reference.maxRuns);
      if (durations === undefined) {
        durations = await metadataStore.getRecentSuccessfulDagRunDurations(
          dagRun.dagId,
          alert.reference.maxRuns,
          dagRun.startDate,
          dagRun.runId,
        );
        durationsByLimit.set(alert.reference.maxRuns, durations);
      }
      if (durations.length < alert.reference.minRuns) {
        return { deadlineAt: null, state: 'skipped' };
      }
      const averageRuntimeMs = Math.round(durations.reduce((total, duration) => total + duration, 0) / durations.length);
      referenceTime = new Date(dagRun.startDate.getTime() + averageRuntimeMs);
      break;
    }
  }
  if (referenceTime === null || Number.isNaN(referenceTime.getTime())) {
    return { deadlineAt: null, state: 'skipped' };
  }
  const deadlineAt = new Date(referenceTime.getTime() + alert.intervalMs);
  if (Number.isNaN(deadlineAt.getTime())) {
    throw new DeadlineTimeOutOfRangeError(`Deadline "${alert.name ?? ''}" resolves outside the supported date range.`);
  }
  return { deadlineAt, state: 'pending' };
}

function toTaskFailure(error: unknown): TaskFailure {
  if (error instanceof Error) {
    return Object.freeze({ name: error.name, message: error.message, stack: error.stack ?? null });
  }
  return Object.freeze({ name: 'Error', message: String(error), stack: null });
}

interface PartitionedAssetEventMapping {
  readonly event: AssetEvent;
  readonly referenceKey: string;
  readonly mapping: PartitionMapping;
}

interface PartitionedAssetEventMatch {
  readonly partitionKey: string;
  readonly clauseKey: string;
  readonly partitionDate: Date | null;
  readonly runAfter: Date;
  readonly keyLogs: readonly {
    readonly eventId: string;
    readonly referenceKey: string;
    readonly sourcePartitionKey: string;
    readonly targetPartitionKey: string;
  }[];
}

function latestAssetEventTime(events: readonly AssetEvent[]): number {
  let latest = Number.NEGATIVE_INFINITY;
  for (const event of events) latest = Math.max(latest, event.timestamp.getTime());
  return latest;
}

function selectPartitionedAssetEventMatches(
  schedule: PartitionedAssetTimetable,
  events: readonly AssetEvent[],
  batchAssetEvents: boolean,
  onMappingError: (event: AssetEvent, referenceKey: string, error: unknown) => void,
  onUnmapped: (event: AssetEvent) => void,
): readonly PartitionedAssetEventMatch[] {
  const eventsByReference = new Map<string, Map<string, Map<string, PartitionedAssetEventMapping>>>();
  const scheduledReferences = new Set(getAssetScheduleReferences(schedule.assets).map(getAssetScheduleReferenceKey));
  for (const event of events) {
    if (event.partitionKey === null) {
      continue;
    }
    const references: AssetScheduleReference[] = [
      { type: 'asset', uri: event.asset.uri },
      ...(event.aliases ?? []).map((name) => ({ type: 'asset_alias' as const, name })),
    ];
    let evaluated = false;
    let mapped = false;
    let failed = false;
    for (const reference of references) {
      const referenceKey = getAssetScheduleReferenceKey(reference);
      if (!scheduledReferences.has(referenceKey)) continue;
      evaluated = true;
      let mappedPartitions: readonly PartitionMapping[];
      try {
        mappedPartitions = schedule.getPartitionMapper(reference).mapPartitionKey(event.partitionKey, event.partitionDate);
        validatePartitionMappings(mappedPartitions);
      } catch (error) {
        failed = true;
        onMappingError(event, referenceKey, error);
        continue;
      }
      if (mappedPartitions.length > 0) mapped = true;
      for (const mapping of mappedPartitions) {
        const byPartition: Map<string, Map<string, PartitionedAssetEventMapping>> =
          eventsByReference.get(referenceKey) ?? new Map();
        const partitionEvents = byPartition.get(mapping.partitionKey) ?? new Map();
        if (!partitionEvents.has(event.eventId)) {
          partitionEvents.set(event.eventId, { event, referenceKey, mapping });
          byPartition.set(mapping.partitionKey, partitionEvents);
          eventsByReference.set(referenceKey, byPartition);
        }
      }
    }
    if (evaluated && !mapped && !failed) onUnmapped(event);
  }

  const candidates = getAssetScheduleClauses(schedule.assets).flatMap((clause) => {
    const clauseKey = JSON.stringify(clause.map(getAssetScheduleReferenceKey).sort());
    const partitionKeySets = clause.map((reference) =>
      new Set(eventsByReference.get(getAssetScheduleReferenceKey(reference))?.keys() ?? []),
    );
    const candidateKeys = new Set(partitionKeySets.flatMap((keys) => [...keys]));
    return [...candidateKeys].flatMap((partitionKey) => {
      if (!batchAssetEvents && clause.length === 1) {
        const reference = clause[0]!;
        const available = [...(eventsByReference
          .get(getAssetScheduleReferenceKey(reference))
          ?.get(partitionKey)?.values() ?? [])];
        return available.map((item) => makePartitionedAssetEventMatch(partitionKey, clauseKey, [item]));
      }
      const selected = clause.flatMap((reference) => {
        const available = [...(eventsByReference
          .get(getAssetScheduleReferenceKey(reference))
          ?.get(partitionKey)?.values() ?? [])];
        return (batchAssetEvents ? available : available.slice(0, 1));
      });
      if (selected.length === 0) {
        return [];
      }
      return [makePartitionedAssetEventMatch(partitionKey, clauseKey, selected)];
    });
  });
  const uniqueCandidates = new Map<string, PartitionedAssetEventMatch>();
  for (const candidate of candidates) {
    const key = JSON.stringify([
      candidate.partitionKey,
      candidate.clauseKey,
      candidate.keyLogs.map((keyLog) => [keyLog.referenceKey, keyLog.eventId]),
    ]);
    uniqueCandidates.set(key, candidate);
  }
  return Object.freeze([...uniqueCandidates.values()].sort((left, right) =>
    left.runAfter.getTime() - right.runAfter.getTime() ||
    left.partitionKey.localeCompare(right.partitionKey) ||
    left.keyLogs.map((keyLog) => keyLog.eventId).join('\u0000').localeCompare(
      right.keyLogs.map((keyLog) => keyLog.eventId).join('\u0000'),
    ),
  ));
}

function validatePartitionMappings(mappings: readonly PartitionMapping[]): void {
  if (!Array.isArray(mappings)) throw new TypeError('Partition mapper must return an array.');
  for (const mapping of mappings) {
    if (mapping === null || typeof mapping !== 'object' || !isValidPartitionKey(mapping.partitionKey) ||
        !Array.isArray(mapping.upstreamPartitionKeys) ||
        (mapping.partitionDate !== null &&
          (!(mapping.partitionDate instanceof Date) || Number.isNaN(mapping.partitionDate.getTime())))) {
      throw new TypeError('Partition mapper returned an invalid mapping.');
    }
    for (const key of mapping.upstreamPartitionKeys) {
      if (!isValidPartitionKey(key)) throw new TypeError('Partition mapper returned an invalid upstream key.');
    }
  }
}

function makePartitionedAssetEventMatch(
  partitionKey: string,
  clauseKey: string,
  mappings: readonly PartitionedAssetEventMapping[],
): PartitionedAssetEventMatch {
  const events = new Map(mappings.map((item) => [item.event.eventId, item.event]));
  const dates = mappings
    .map((item) => item.mapping.partitionDate)
    .filter((date): date is Date => date !== null);
  const partitionDate = dates.length > 0 && dates.every((date) => date.getTime() === dates[0]!.getTime())
    ? new Date(dates[0]!)
    : null;
  const keyLogs = mappings.flatMap((item) => item.event.partitionKey === null ? [] : [{
    eventId: item.event.eventId,
    referenceKey: item.referenceKey,
    sourcePartitionKey: item.event.partitionKey,
    targetPartitionKey: partitionKey,
  }]);
  return Object.freeze({
    partitionKey,
    clauseKey,
    partitionDate,
    runAfter: new Date(latestAssetEventTime([...events.values()])),
    keyLogs: Object.freeze(keyLogs),
  });
}

function selectPartitionedAssetPendingRunEvents(
  schedule: PartitionedAssetTimetable,
  pendingRun: PartitionedAssetPendingRunRecord,
  onUnreachable: (referenceKey: string, reason: string) => void,
): readonly string[] | null {
  const scheduledReferences = new Set(getAssetScheduleReferences(schedule.assets).map(getAssetScheduleReferenceKey));
  const keyLogsByReference = new Map<string, typeof pendingRun.keyLogs[number][]>();
  for (const keyLog of pendingRun.keyLogs) {
    if (!scheduledReferences.has(keyLog.referenceKey)) continue;
    const keyLogs = keyLogsByReference.get(keyLog.referenceKey) ?? [];
    keyLogs.push(keyLog);
    keyLogsByReference.set(keyLog.referenceKey, keyLogs);
  }
  const readyReferences = new Set<string>();
  for (const clause of getAssetScheduleClauses(schedule.assets)) {
    const clauseReady = clause.every((reference) => {
      const referenceKey = getAssetScheduleReferenceKey(reference);
      const keyLogs = keyLogsByReference.get(referenceKey) ?? [];
      if (keyLogs.length === 0) {
        return false;
      }
      const mapper = schedule.getPartitionMapper(reference);
      if (!(mapper instanceof RollupMapper)) {
        return true;
      }
      try {
        const satisfaction = mapper.evaluateReadiness(
          pendingRun.partitionKey,
          new Set(keyLogs.map((keyLog) => keyLog.sourcePartitionKey)),
        );
        if (satisfaction.unreachable && satisfaction.unreachableReason !== null) {
          onUnreachable(referenceKey, satisfaction.unreachableReason);
        }
        return satisfaction.satisfied;
      } catch (error) {
        onUnreachable(referenceKey, error instanceof Error ? error.message : String(error));
        return false;
      }
    });
    if (clauseReady) {
      for (const reference of clause) readyReferences.add(getAssetScheduleReferenceKey(reference));
    }
  }
  if (readyReferences.size === 0) return null;
  const eventIds = [...keyLogsByReference].flatMap(([reference, logs]) =>
    readyReferences.has(reference) ? logs.map((log) => log.eventId) : [],
  );
  return Object.freeze([...new Set(eventIds)]);
}

function selectAssetEventMatch(
  schedule: NonNullable<DAG['assetSchedule']>,
  events: readonly AssetEvent[],
  batchAssetEvents: boolean,
): readonly AssetEvent[] | null {
  const eventsByReference = new Map<string, Map<string, AssetEvent>>();
  for (const event of events) {
    const references: AssetScheduleReference[] = [
      { type: 'asset', uri: event.asset.uri },
      ...(event.aliases ?? []).map((name) => ({ type: 'asset_alias' as const, name })),
    ];
    for (const reference of references) {
      const key = getAssetScheduleReferenceKey(reference);
      const items = eventsByReference.get(key) ?? new Map<string, AssetEvent>();
      if (!items.has(event.eventId)) {
        items.set(event.eventId, event);
        eventsByReference.set(key, items);
      }
    }
  }

  const candidates = getAssetScheduleClauses(schedule)
    .map((clause) => {
      const firstEvents = clause.map((reference) =>
        eventsByReference.get(getAssetScheduleReferenceKey(reference))?.values().next().value,
      );
      if (firstEvents.some((event) => event === undefined)) {
        return null;
      }
      return {
        clause,
        completionTime: latestAssetEventTime(firstEvents.filter((event): event is AssetEvent => event !== undefined)),
      };
    })
    .filter((candidate): candidate is NonNullable<typeof candidate> => candidate !== null)
    .sort((left, right) =>
      left.completionTime - right.completionTime ||
      left.clause.map(getAssetScheduleReferenceKey).join('\u0000').localeCompare(
        right.clause.map(getAssetScheduleReferenceKey).join('\u0000'),
      ),
    );

  const selected = candidates[0];
  if (selected === undefined) {
    return null;
  }
  if (batchAssetEvents) {
    const references = new Set(candidates.flatMap(({ clause }) => clause.map(getAssetScheduleReferenceKey)));
    const eligible = events.filter((event) => references.has(getAssetScheduleReferenceKey({ type: 'asset', uri: event.asset.uri })) ||
      (event.aliases ?? []).some((name) => references.has(getAssetScheduleReferenceKey({ type: 'asset_alias', name }))));
    return Object.freeze([...new Map(eligible.map((event) => [event.eventId, event])).values()]);
  }
  const selectedEvents = selected.clause.flatMap((reference) => {
    const available = [...(eventsByReference.get(getAssetScheduleReferenceKey(reference))?.values() ?? [])];
    return available.slice(0, 1);
  });
  const uniqueEvents = new Map(selectedEvents.map((event) => [event.eventId, event]));
  return Object.freeze([...uniqueEvents.values()]);
}

function reportSchedulerError(error: unknown, dagId?: string, runId?: string): void {
  const runLabel = dagId === undefined ? '' : ' (' + dagId + (runId === undefined ? '' : '/' + runId) + ')';
  const message = error instanceof Error ? error.message : String(error);
  console.error('Scheduler error' + runLabel + ': ' + message);
}

function delay(durationMs: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolveDelay) => {
    if (signal?.aborted) return resolveDelay();
    const finish = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      resolveDelay();
    };
    const timer = setTimeout(finish, durationMs);
    signal?.addEventListener('abort', finish, { once: true });
  });
}
