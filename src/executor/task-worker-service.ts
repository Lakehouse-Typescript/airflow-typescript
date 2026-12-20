import { hostname } from 'node:os';
import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { resolve } from 'node:path';
import { DagDirectorySource } from '../dag-directory.js';
import type { DagBundleSnapshot } from '../dag-directory.js';
import type { TaskContextOptions, TaskExecutionMetadata } from '../context.js';
import type {
  ConnectionInput,
  TaskWorkloadPayloadUploadReference,
  TaskWorkloadRecord,
} from '../storage/metadata-store.js';
import type { Task } from '../task.js';
import type { ConnectionResult } from '../types.js';
import { createConnectionTestProviderMap, testConnection } from '../connection-testing.js';
import type { ConnectionTestProvider, ConnectionTestResponse } from '../connection-testing.js';
import {
  decodeExecutionPayload,
  decodeExecutionPayloadChunkStream,
  encodeExecutionPayload,
  EXECUTION_PAYLOAD_CHUNK_SIZE,
  EXECUTION_PAYLOAD_INLINE_LIMIT,
  executionPayloadSha256,
} from './execution-api.js';
import type { TaskExecutionContext, TaskExecutionPayload } from './execution-api.js';
import { ProcessTaskRunner } from './process-task-runner.js';
import type { TaskRuntimeApiRequest, TaskWorkerReply } from './task-runner.js';
import {
  collectTaskWorkerContextChanges,
  hydrateTaskWorkerError,
  serializeTaskWorkerError,
  serializeTaskWorkerResult,
} from './task-runner.js';
import { noopMetricRecorder, teamMetricAttributes, withMetricAttributes } from '../metrics.js';
import type { MetricRecorder } from '../metrics.js';
import { waitForAbortable, WorkerLeaseLostError, WorkerShutdownError } from '../abort.js';

const MAX_WORKER_TIMER_DURATION_MS = 2_147_483_647;

export interface TaskWorkerServiceOptions {
  readonly apiUrl: string;
  readonly executionApiToken: string;
  readonly workerId?: string;
  readonly bundleRoot?: string;
  readonly bundleCacheDir?: string;
  readonly maxConcurrency?: number;
  readonly pollIntervalMs?: number;
  readonly shutdownGracePeriodMs?: number;
  readonly executorName?: string;
  readonly queue?: string;
  readonly providerConfigPath?: string;
  readonly connectionTestProviders?: readonly ConnectionTestProvider[];
  readonly metrics?: MetricRecorder;
  readonly onError?: (error: unknown, workloadId?: string) => void;
}

interface ApiTaskWorkloadRecord extends Omit<TaskWorkloadRecord, 'leaseExpiresAt' | 'createdAt' | 'updatedAt' | 'finishedAt'> {
  readonly leaseExpiresAt: string | null;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly finishedAt: string | null;
}

interface ClaimedTaskWorkload {
  readonly workload: ApiTaskWorkloadRecord;
  readonly bundle: DagBundleSnapshot;
  readonly teamName?: string;
  readonly leaseToken: string;
  readonly leaseDurationMs: number;
  readonly leaseRequestStartedAtMs: number;
}

interface ClaimedConnectionTest {
  readonly connectionTest: {
    readonly requestId: string;
    readonly connection: ConnectionInput;
    readonly commitOnSuccess: boolean;
  };
  readonly leaseToken: string;
  readonly leaseDurationMs: number;
  readonly leaseRequestStartedAtMs: number;
}

interface ActiveWorkload {
  readonly controller: AbortController;
  readonly shutdownController: AbortController;
  readonly promise: Promise<void>;
}

export class TaskWorkerService {
  readonly apiUrl: URL;
  readonly executionApiToken: string;
  readonly workerId: string;
  readonly maxConcurrency: number;
  readonly pollIntervalMs: number;
  readonly shutdownGracePeriodMs: number | null;
  readonly executorName: string;
  readonly queue: string;
  readonly metrics: MetricRecorder;
  readonly #bundleRoot: string;
  readonly #bundleCacheDir: string;
  readonly #dagSourcesByBundleName = new Map<string, DagDirectorySource>();
  readonly #connectionTestProviders: ReadonlyMap<string, ConnectionTestProvider>;
  readonly #providerConfigPath: string | undefined;
  readonly #onError: (error: unknown, workloadId?: string) => void;
  readonly #active = new Map<string, ActiveWorkload>();
  #loop: Promise<void> | null = null;
  #tickPromise: Promise<void> | null = null;
  #loopWakeup = new AbortController();
  #stopRequested = false;
  #preferConnectionTest = false;

  constructor(options: TaskWorkerServiceOptions) {
    this.apiUrl = new URL(options.apiUrl);
    this.executionApiToken = options.executionApiToken;
    this.workerId = options.workerId ?? `${hostname()}-${randomUUID()}`;
    this.maxConcurrency = options.maxConcurrency ?? 4;
    this.pollIntervalMs = options.pollIntervalMs ?? 500;
    this.shutdownGracePeriodMs = options.shutdownGracePeriodMs ?? null;
    this.executorName = options.executorName ?? 'LocalExecutor';
    this.queue = options.queue ?? 'default';
    this.metrics = options.metrics ?? noopMetricRecorder;
    this.#connectionTestProviders = createConnectionTestProviderMap(options.connectionTestProviders);
    this.#providerConfigPath = options.providerConfigPath === undefined
      ? undefined
      : resolve(options.providerConfigPath);
    this.#onError = options.onError ?? reportWorkerError;
    if (this.apiUrl.protocol !== 'http:' && this.apiUrl.protocol !== 'https:') {
      throw new TypeError('Execution API URL must use HTTP or HTTPS.');
    }
    if (this.executionApiToken.trim().length === 0) {
      throw new TypeError('Execution API token must not be empty.');
    }
    if (this.workerId.trim().length === 0 || this.workerId.length > 250) {
      throw new TypeError('Worker ID must be from 1 through 250 characters.');
    }
    if (!Number.isSafeInteger(this.maxConcurrency) || this.maxConcurrency < 1) {
      throw new RangeError('Worker concurrency must be a positive safe integer.');
    }
    if (!Number.isSafeInteger(this.pollIntervalMs) || this.pollIntervalMs < 25 || this.pollIntervalMs > 60_000) {
      throw new RangeError('Worker polling interval must be from 25 through 60000 milliseconds.');
    }
    if (this.shutdownGracePeriodMs !== null &&
        (!Number.isSafeInteger(this.shutdownGracePeriodMs) || this.shutdownGracePeriodMs < 0 ||
          this.shutdownGracePeriodMs > 2_147_483_647)) {
      throw new RangeError('shutdownGracePeriodMs must be an integer from 0 through 2147483647.');
    }
    if (this.queue.trim().length === 0 || this.queue.length > 250) {
      throw new TypeError('Worker queue must be from 1 through 250 characters.');
    }
    if (this.executorName.trim().length === 0 || this.executorName.length > 250) {
      throw new TypeError('Worker executor name must be from 1 through 250 characters.');
    }
    this.#bundleRoot = resolve(options.bundleRoot ?? process.cwd());
    this.#bundleCacheDir = resolve(
      this.#bundleRoot,
      options.bundleCacheDir ?? '.airflow-ts/worker-bundles',
    );
  }

  start(): void {
    if (this.#loop !== null) {
      throw new Error('Task worker service is already running.');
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
    const timer = this.shutdownGracePeriodMs === null ? undefined : setTimeout(() => {
      for (const workload of this.#active.values()) {
        workload.shutdownController.abort(new WorkerShutdownError());
        workload.controller.abort(new WorkerShutdownError());
      }
    }, this.shutdownGracePeriodMs);
    try {
      await this.#loop;
      await this.#tickPromise;
      await Promise.all([...this.#active.values()].map((workload) => workload.promise));
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  runOnce(): Promise<void> {
    if (this.#stopRequested) return Promise.resolve();
    if (this.#tickPromise !== null) return this.#tickPromise;
    const tick = this.#runOnce().finally(() => {
      if (this.#tickPromise === tick) this.#tickPromise = null;
    });
    this.#tickPromise = tick;
    return tick;
  }

  async #runOnce(): Promise<void> {
    const tickStartedAt = performance.now();
    try {
      while (!this.#stopRequested && this.#active.size < this.maxConcurrency) {
        let claim: ClaimedTaskWorkload | null = null;
        let connectionTest: ClaimedConnectionTest | null = null;
        if (this.#preferConnectionTest) {
          connectionTest = await this.#claimConnectionTest();
          if (connectionTest === null && !this.#stopRequested) {
            claim = await this.#claimWorkload();
          }
        } else {
          claim = await this.#claimWorkload();
          if (claim === null && !this.#stopRequested) {
            connectionTest = await this.#claimConnectionTest();
          }
        }
        this.#preferConnectionTest = !this.#preferConnectionTest;
        if (this.#stopRequested) {
          if (claim !== null) await this.#releaseWorkload(claim);
          if (connectionTest !== null) await this.#releaseConnectionTest(connectionTest);
          return;
        }
        if (claim !== null) {
          const workloadId = claim.workload.workloadId;
          const existing = this.#active.get(workloadId);
          existing?.controller.abort(new WorkerLeaseLostError());
          const controller = new AbortController();
          const shutdownController = new AbortController();
          const promise = this.#executeWorkload(claim, controller, existing?.promise)
            .catch((error: unknown) => this.#onError(error, workloadId))
            .finally(() => {
              if (this.#active.get(workloadId)?.promise === promise) {
                this.#active.delete(workloadId);
              }
            });
          this.#active.set(workloadId, { controller, shutdownController, promise });
          continue;
        }
        if (connectionTest === null) {
          return;
        }
        const requestId = connectionTest.connectionTest.requestId;
        const existing = this.#active.get(requestId);
        existing?.controller.abort();
        const controller = new AbortController();
        const shutdownController = new AbortController();
        const promise = this.#executeConnectionTest(connectionTest, controller, shutdownController.signal)
          .catch((error: unknown) => this.#onError(error, requestId))
          .finally(() => {
            if (this.#active.get(requestId)?.promise === promise) {
              this.#active.delete(requestId);
            }
          });
        this.#active.set(requestId, { controller, shutdownController, promise });
      }
    } finally {
      const attributes = { component: 'worker' };
      this.metrics.timing('worker.loop_duration', performance.now() - tickStartedAt, attributes);
      this.metrics.gauge('worker.workloads.running', this.#active.size, attributes);
      this.metrics.gauge('worker.capacity_left', this.maxConcurrency - this.#active.size, attributes);
    }
  }

  async #runLoop(): Promise<void> {
    while (!this.#stopRequested) {
      try {
        await this.runOnce();
      } catch (error) {
        this.metrics.increment('worker.loop_failures', 1, { component: 'worker' });
        this.#onError(error);
      }
      if (!this.#stopRequested) await delay(this.pollIntervalMs, this.#loopWakeup.signal);
    }
  }

  async #claimWorkload(): Promise<ClaimedTaskWorkload | null> {
    const leaseRequestStartedAtMs = performance.now();
    const response = await this.#request<Omit<ClaimedTaskWorkload, 'leaseRequestStartedAtMs'> | null>(
      '/api/v2/execution/workloads/claim',
      {
        method: 'POST',
        body: JSON.stringify({ worker_id: this.workerId, executor: this.executorName, queue: this.queue }),
        token: this.executionApiToken,
        allowNoContent: true,
        signal: AbortSignal.timeout(10_000),
      },
    );
    if (response === null) return null;
    if (!Number.isSafeInteger(response.leaseDurationMs) || response.leaseDurationMs < 1) {
      throw new TypeError('Execution API claim returned an invalid lease duration.');
    }
    return { ...response, leaseRequestStartedAtMs };
  }

  #dagSourceForBundle(bundleName: string): DagDirectorySource {
    let source = this.#dagSourcesByBundleName.get(bundleName);
    if (source === undefined) {
      source = new DagDirectorySource({
        rootDir: this.#bundleRoot,
        bundleName,
        bundleCacheDir: this.#bundleCacheDir,
      });
    }
    this.#dagSourcesByBundleName.delete(bundleName);
    this.#dagSourcesByBundleName.set(bundleName, source);
    while (this.#dagSourcesByBundleName.size > 16) {
      const oldestName = this.#dagSourcesByBundleName.keys().next().value;
      if (oldestName === undefined) {
        break;
      }
      this.#dagSourcesByBundleName.delete(oldestName);
    }
    return source;
  }

  async #claimConnectionTest(): Promise<ClaimedConnectionTest | null> {
    const leaseRequestStartedAtMs = performance.now();
    const response = await this.#request<Omit<ClaimedConnectionTest, 'leaseRequestStartedAtMs'> | null>(
      '/api/v2/execution/workloads/connection-tests/claim',
      {
        method: 'POST',
        body: JSON.stringify({ worker_id: this.workerId, executor: this.executorName, queue: this.queue }),
        token: this.executionApiToken,
        allowNoContent: true,
        signal: AbortSignal.timeout(10_000),
      },
    );
    if (response === null) return null;
    if (!Number.isSafeInteger(response.leaseDurationMs) || response.leaseDurationMs < 1) {
      throw new TypeError('Execution API connection-test claim returned an invalid lease duration.');
    }
    return { ...response, leaseRequestStartedAtMs };
  }

  async #releaseWorkload(claim: ClaimedTaskWorkload, token = claim.leaseToken): Promise<void> {
    await this.#releaseLease(
      `/api/v2/execution/workloads/${encodeURIComponent(claim.workload.workloadId)}/release`, token,
    );
  }

  async #releaseConnectionTest(claim: ClaimedConnectionTest): Promise<void> {
    await this.#releaseLease(
      `/api/v2/execution/workloads/connection-tests/${encodeURIComponent(claim.connectionTest.requestId)}/release`,
      claim.leaseToken,
    );
  }

  async #releaseLease(path: string, token: string): Promise<void> {
    const signal = AbortSignal.timeout(10_000);
    for (let attempt = 0; ; attempt++) {
      try {
        await this.#request<void>(path, { method: 'POST', token, allowNoContent: true, signal });
        return;
      } catch (error) {
        if (error instanceof TaskWorkerApiResponseError && (error.status === 401 || error.status === 409)) return;
        const retryable = !(error instanceof TaskWorkerApiResponseError) ||
          error.status === 408 || error.status === 429 || error.status >= 500;
        if (!retryable || signal.aborted || attempt >= 2) throw error;
        await new Promise<void>((resolve) => setTimeout(resolve, 100 * (attempt + 1)));
      }
    }
  }

  async #executeWorkload(
    claim: ClaimedTaskWorkload,
    controller: AbortController,
    previousAttempt?: Promise<void>,
  ): Promise<void> {
    const metrics = withMetricAttributes(this.metrics, teamMetricAttributes(claim.teamName));
    const workloadStartedAt = performance.now();
    let leaseToken = claim.leaseToken;
    let leaseLost = false;
    let cancellationRequested = false;
    let heartbeatPromise: Promise<void> = Promise.resolve();
    const leaseSafetyMarginMs = Math.min(250, claim.leaseDurationMs / 10);
    let leaseDeadlineAtMs = claim.leaseRequestStartedAtMs + claim.leaseDurationMs - leaseSafetyMarginMs;
    let heartbeatActive = true;
    let renewalFailed = false;
    let retryDelayMs = 500;
    let heartbeatTimer: NodeJS.Timeout | undefined;
    let leaseDeadlineTimer: NodeJS.Timeout | undefined;
    const heartbeatController = new AbortController();
    const heartbeatIntervalMs = Math.max(250, Math.floor(claim.leaseDurationMs / 3));
    const initialRemainingMs = leaseDeadlineAtMs - performance.now();
    const initialLeaseCheckRequired = initialRemainingMs <= 0;
    const heartbeatCanRun = (): boolean => heartbeatActive &&
      (!controller.signal.aborted || cancellationRequested);
    const stopHeartbeat = (): void => {
      heartbeatActive = false;
      if (heartbeatTimer !== undefined) {
        clearTimeout(heartbeatTimer);
        heartbeatTimer = undefined;
      }
      if (leaseDeadlineTimer !== undefined) {
        clearTimeout(leaseDeadlineTimer);
        leaseDeadlineTimer = undefined;
      }
    };
    const loseLease = (): void => {
      if (leaseLost) return;
      leaseLost = true;
      stopHeartbeat();
      heartbeatController.abort();
      controller.abort(new WorkerLeaseLostError());
    };
    const scheduleDeadline = (): void => {
      if (!heartbeatCanRun()) return;
      if (leaseDeadlineTimer !== undefined) clearTimeout(leaseDeadlineTimer);
      const remainingMs = leaseDeadlineAtMs - performance.now();
      if (remainingMs <= 0) {
        loseLease();
        return;
      }
      leaseDeadlineTimer = setTimeout(() => {
        leaseDeadlineTimer = undefined;
        if (!heartbeatCanRun()) return;
        if (leaseDeadlineAtMs <= performance.now()) {
          loseLease();
        } else {
          scheduleDeadline();
        }
      }, Math.min(MAX_WORKER_TIMER_DURATION_MS, Math.max(1, Math.ceil(remainingMs))));
      leaseDeadlineTimer.unref?.();
    };
    const scheduleHeartbeat = (delayMs: number): void => {
      if (!heartbeatCanRun()) return;
      if (heartbeatTimer !== undefined) clearTimeout(heartbeatTimer);
      heartbeatTimer = setTimeout(() => {
        heartbeatTimer = undefined;
        if (!heartbeatCanRun()) return;
        heartbeatPromise = renewHeartbeat();
      }, Math.min(MAX_WORKER_TIMER_DURATION_MS, Math.max(0, Math.ceil(delayMs))));
      heartbeatTimer.unref?.();
    };
    const renewHeartbeat = async (allowExpiredEstimate = false): Promise<void> => {
      if (!heartbeatCanRun()) return;
      const heartbeatStartedAtMs = performance.now();
      const remainingMs = leaseDeadlineAtMs - heartbeatStartedAtMs;
      if (remainingMs <= 0 && !allowExpiredEstimate) {
        loseLease();
        return;
      }
      let invalidLeaseResponse = false;
      try {
        const result = await this.#request<{
          leaseToken: string;
          leaseExpiresAt: string;
          cancelRequested: boolean;
        }>(
          `/api/v2/execution/workloads/${encodeURIComponent(claim.workload.workloadId)}/heartbeat`,
          {
            method: 'POST',
            token: leaseToken,
            signal: AbortSignal.any([
              AbortSignal.timeout(Math.min(
                MAX_WORKER_TIMER_DURATION_MS,
                Math.max(1, Math.ceil(remainingMs > 0 ? remainingMs : claim.leaseDurationMs)),
              )),
              heartbeatController.signal,
            ]),
          },
        );
        if (typeof result !== 'object' || result === null || typeof result.leaseExpiresAt !== 'string' ||
            typeof result.leaseToken !== 'string' || result.leaseToken.length === 0 ||
            typeof result.cancelRequested !== 'boolean') {
          invalidLeaseResponse = true;
          throw new TypeError('Execution API heartbeat returned an invalid lease.');
        }
        const nextLeaseExpiresAtMs = Date.parse(result.leaseExpiresAt);
        if (!Number.isFinite(nextLeaseExpiresAtMs)) {
          invalidLeaseResponse = true;
          throw new TypeError('Execution API heartbeat returned an invalid lease.');
        }
        leaseToken = result.leaseToken;
        // The API can renew only after this request starts, so this is a safe
        // monotonic lower bound that does not depend on the worker clock. Keep
        // a small buffer for request scheduling and timer precision.
        leaseDeadlineAtMs = heartbeatStartedAtMs + claim.leaseDurationMs - leaseSafetyMarginMs;
        if (leaseDeadlineAtMs <= performance.now()) {
          loseLease();
          return;
        }
        renewalFailed = false;
        retryDelayMs = 500;
        scheduleDeadline();
        if (result.cancelRequested) {
          cancellationRequested = true;
          controller.abort();
        }
      } catch (error) {
        if (heartbeatController.signal.aborted || (controller.signal.aborted && !cancellationRequested)) return;
        try {
          this.#onError(error, claim.workload.workloadId);
        } catch {
          // Keep lease recovery independent from error reporting.
        }
        if (invalidLeaseResponse || performance.now() >= leaseDeadlineAtMs ||
            isTerminalLeaseResponseError(error)) {
          loseLease();
          return;
        }
        renewalFailed = true;
        retryDelayMs = Math.min(retryDelayMs * 2, 10_000);
      } finally {
        if (!heartbeatCanRun()) return;
        const nextRemainingMs = leaseDeadlineAtMs - performance.now();
        if (nextRemainingMs <= 0) {
          loseLease();
          return;
        }
        const delayMs = renewalFailed ? Math.min(retryDelayMs, nextRemainingMs / 3) :
          Math.min(heartbeatIntervalMs, nextRemainingMs / 3);
        scheduleHeartbeat(delayMs);
      }
    };
    const onControllerAbort = (): void => {
      if (!cancellationRequested) {
        stopHeartbeat();
        heartbeatController.abort();
      }
    };
    if (controller.signal.aborted) {
      stopHeartbeat();
    } else {
      controller.signal.addEventListener('abort', onControllerAbort, { once: true });
      if (initialLeaseCheckRequired) {
        heartbeatPromise = renewHeartbeat(true);
      } else {
        scheduleDeadline();
        scheduleHeartbeat(Math.min(heartbeatIntervalMs, initialRemainingMs / 3));
      }
    }
    const closeHeartbeat = async (): Promise<void> => {
      stopHeartbeat();
      controller.signal.removeEventListener('abort', onControllerAbort);
      heartbeatController.abort();
      await heartbeatPromise;
    };
    const submitTaskResult = async (
      state: 'succeeded' | 'failed' | 'cancelled',
      resultPayload: string | null,
      resultUpload?: TaskWorkloadPayloadUploadReference,
    ): Promise<boolean> => {
      let resultRetryDelayMs = 500;
      while (true) {
        if (leaseLost || controller.signal.reason instanceof WorkerShutdownError ||
            (cancellationRequested && this.#stopRequested)) {
          return false;
        }
        const token = leaseToken;
        const submittingAfterCancellation = controller.signal.aborted && cancellationRequested;
        const submissionState = cancellationRequested ? 'cancelled' : state;
        const submissionUpload = cancellationRequested ? undefined : resultUpload;
        try {
          const completedState = await this.#request<string | null>(
            `/api/v2/execution/workloads/${encodeURIComponent(claim.workload.workloadId)}/result`,
            {
              method: 'POST',
              token,
              body: JSON.stringify(submissionUpload === undefined
                ? { state: submissionState, result_payload: cancellationRequested ? '' : resultPayload ?? '' }
                : {
                  state: submissionState,
                  result_upload_id: submissionUpload.uploadId,
                  result_chunk_count: submissionUpload.chunkCount,
                  result_payload_sha256: submissionUpload.payloadSha256,
                }),
              allowNoContent: true,
              responseHeader: 'x-task-workload-state',
              signal: submittingAfterCancellation
                ? AbortSignal.timeout(10_000)
                : AbortSignal.any([AbortSignal.timeout(10_000), controller.signal]),
            },
          );
          if (completedState === 'cancelled') cancellationRequested = true;
          return true;
        } catch (error) {
          if (leaseLost || controller.signal.reason instanceof WorkerShutdownError ||
              (cancellationRequested && this.#stopRequested)) {
            return false;
          }
          if (!submittingAfterCancellation && controller.signal.aborted && cancellationRequested) continue;
          if (error instanceof TaskWorkerApiResponseError) {
            if (error.status === 401 && token !== leaseToken) continue;
            if (error.status === 401 || error.status === 409) {
              loseLease();
              return false;
            }
            const retryable = error.status === 408 || error.status === 429 || error.status >= 500;
            if (!retryable) throw error;
          }
          try {
            this.#onError(error, claim.workload.workloadId);
          } catch {
            // Keep result delivery independent from error reporting.
          }
          await delay(resultRetryDelayMs, heartbeatController.signal);
          if (leaseLost) return false;
          resultRetryDelayMs = Math.min(resultRetryDelayMs * 2, 10_000);
        }
      }
    };

    const loadTaskExecutionPayload = async (): Promise<TaskExecutionPayload> => {
      const uploadId = claim.workload.payloadUploadId;
      if (uploadId === null) {
        if (claim.workload.payload.length === 0 || claim.workload.payloadChunkCount !== null ||
            claim.workload.payloadSha256 !== null) {
          throw new TypeError('Task workload has an invalid inline payload.');
        }
        return decodeExecutionPayload<TaskExecutionPayload>(claim.workload.payload);
      }

      const chunkCount = claim.workload.payloadChunkCount;
      const payloadSha256 = claim.workload.payloadSha256;
      if (claim.workload.payload !== '' || chunkCount === null || !Number.isSafeInteger(chunkCount) ||
          chunkCount < 1 || payloadSha256 === null || !/^[0-9a-f]{64}$/.test(payloadSha256)) {
        throw new TypeError('Task workload has an invalid chunked payload reference.');
      }

      const workerService = this;
      const workloadPath = `/api/v2/execution/workloads/${encodeURIComponent(claim.workload.workloadId)}`;
      const payloadChunks = async function* (): AsyncGenerator<string> {
        for (let chunkIndex = 0; chunkIndex < chunkCount; chunkIndex++) {
          let retryDelayMs = 500;
          while (true) {
            controller.signal.throwIfAborted();
            const token = leaseToken;
            let chunk: {
              readonly chunkIndex: number;
              readonly chunkCount: number;
              readonly payloadSha256: string;
              readonly payloadChunk: string;
            };
            try {
              chunk = await workerService.#request<{
                readonly chunkIndex: number;
                readonly chunkCount: number;
                readonly payloadSha256: string;
                readonly payloadChunk: string;
              }>(
                `${workloadPath}/payload/chunks/${chunkIndex}`,
                {
                  token,
                  signal: AbortSignal.any([AbortSignal.timeout(30_000), controller.signal]),
                },
              );
            } catch (error) {
              if (controller.signal.aborted) throw error;
              if (error instanceof TaskWorkerApiResponseError) {
                if (error.status === 401 && token !== leaseToken) continue;
                if (error.status === 401) {
                  loseLease();
                  throw error;
                }
                if (error.status === 409) {
                  await heartbeatPromise;
                  if (controller.signal.aborted) throw error;
                  await renewHeartbeat(true);
                  if (controller.signal.aborted) throw error;
                  await delay(500, controller.signal);
                  continue;
                }
                const retryable = error.status === 408 || error.status === 429 || error.status >= 500;
                if (!retryable) throw error;
              }
              try {
                workerService.#onError(error, claim.workload.workloadId);
              } catch {
                // Keep reporting failures from interrupting the payload transfer.
              }
              await delay(retryDelayMs, controller.signal);
              retryDelayMs = Math.min(retryDelayMs * 2, 10_000);
              continue;
            }
            if (chunk.chunkIndex !== chunkIndex || chunk.chunkCount !== chunkCount ||
                chunk.payloadSha256 !== payloadSha256 || typeof chunk.payloadChunk !== 'string') {
              throw new TypeError('Task workload returned inconsistent input payload chunks.');
            }
            yield chunk.payloadChunk;
            break;
          }
        }
      };
      return await decodeExecutionPayloadChunkStream<TaskExecutionPayload>(
        payloadChunks(),
        chunkCount,
        payloadSha256,
      );
    };

    let reply: TaskWorkerReply;
    let executionMetadata: TaskExecutionMetadata | null = null;
    try {
      if (initialLeaseCheckRequired) await heartbeatPromise;
      controller.signal.throwIfAborted();
      if (previousAttempt !== undefined) {
        await previousAttempt;
        controller.signal.throwIfAborted();
      }
      const payload = await loadTaskExecutionPayload();
      const snapshot = await waitForAbortable(
        this.#dagSourceForBundle(claim.bundle.bundleName).loadVersion(claim.bundle), controller.signal,
      );
      const dag = snapshot.dags.find((loaded) => loaded.dag.dagId === claim.workload.dagId)?.dag;
      if (dag === undefined) {
        throw new Error(`DAG "${claim.workload.dagId}" is missing from its pinned bundle.`);
      }
      if (payload.kind === 'deadline_callback' || payload.kind === 'async_deadline_callback') {
        const processRunner = new ProcessTaskRunner({
          ...(this.#providerConfigPath === undefined ? {} : { providerConfigPath: this.#providerConfigPath }),
        });
        const runCallback = payload.kind === 'deadline_callback'
          ? processRunner.runDeadlineCallback.bind(processRunner)
          : processRunner.runAsyncDeadlineCallback.bind(processRunner);
        await runCallback(
          dag,
          payload.deadlineName,
          payload.context,
          controller.signal,
        );
        reply = {
          ok: true,
          result: serializeTaskWorkerResult(undefined),
          changes: emptyTaskWorkerContextChanges(),
        };
      } else {
        const task = dag.tasks.find((candidate) => candidate.taskId === claim.workload.taskId);
        if (task === undefined) {
          throw new Error(`Task "${claim.workload.taskId}" is missing from DAG "${claim.workload.dagId}".`);
        }
        const context: TaskContextOptions = {
          ...createWorkerTaskContext(payload.context, task),
          onExecutionMetadata: async (metadata) => {
            executionMetadata = metadata;
            await this.#request<void>(
              `/api/v2/execution/workloads/${encodeURIComponent(claim.workload.workloadId)}/task-instance-metadata`,
              {
                method: 'POST',
                token: leaseToken,
                body: JSON.stringify(metadata),
                signal: controller.signal,
                allowNoContent: true,
              },
            );
          },
        };
        let logWrites = Promise.resolve();
        let logWriteFailed = false;
        let logWriteError: unknown;
        const writeTaskLog: NonNullable<TaskContextOptions['writeTaskLog']> = (stream, content) => {
          if (content.length === 0) {
            return;
          }
          logWrites = logWrites
            .then(() => this.#request<void>(
              `/api/v2/execution/workloads/${encodeURIComponent(claim.workload.workloadId)}/logs`,
              {
                method: 'POST',
                token: leaseToken,
                body: JSON.stringify({ stream, content }),
                signal: controller.signal,
                allowNoContent: true,
              },
            ))
            .catch((error: unknown) => {
              if (!logWriteFailed) {
                logWriteFailed = true;
                logWriteError = error;
              }
            });
        };
        const processRunner = new ProcessTaskRunner({
          ...(this.#providerConfigPath === undefined ? {} : { providerConfigPath: this.#providerConfigPath }),
          runtimeApiHandler: (runtimeRequest) => this.#handleRuntimeApiRequest(
            claim.workload.workloadId,
            runtimeRequest,
            () => leaseToken,
            controller.signal,
          ),
        });
        try {
          const result = await (async () => {
            if (payload.kind === 'render_map_index') {
              return await processRunner.renderMapIndex(
                task,
                { ...context, writeTaskLog },
                payload.arguments_,
                controller.signal,
                claim.workload.executor,
              );
            }
            if (payload.kind === 'retry_policy') {
              return await processRunner.runRetryPolicy(
                task,
                hydrateTaskWorkerError(payload.error),
                payload.tryNumber,
                payload.maxTries,
                { ...context, writeTaskLog },
                controller.signal,
                claim.workload.executor,
              );
            }
            if (payload.kind === 'task_callback') {
              await processRunner.runTaskCallbacks(
                task,
                payload.callbackType,
                { ...context, writeTaskLog },
                controller.signal,
              );
              return undefined;
            }
            if (payload.kind === 'dag_callback') {
              await processRunner.runDagCallbacks(
                dag,
                task,
                payload.callbackType,
                { ...context, writeTaskLog },
                controller.signal,
              );
              return undefined;
            }
            return await processRunner.run(
              task,
              { ...context, writeTaskLog },
              payload.arguments_,
              controller.signal,
            );
          })().finally(async () => {
            await logWrites;
            if (logWriteFailed) {
              throw logWriteError;
            }
          });
          reply = {
            ok: true,
            result: serializeTaskWorkerResult(result),
            changes: collectTaskWorkerContextChanges(context),
          };
        } catch (error) {
          reply = {
            ok: false,
            error: serializeTaskWorkerError(error),
            changes: collectTaskWorkerContextChanges(context),
          };
        }
      }
    } catch (error) {
      reply = {
        ok: false,
        error: serializeTaskWorkerError(error),
        changes: {
          xcomEntries: [],
          templateVariables: [],
          outletEventExtras: [],
          outletAliasEvents: [],
          outletPartitionEvents: [],
        },
      };
    }
    if (executionMetadata !== null) {
      reply = { ...reply, executionMetadata };
    }
    if (!leaseLost && !cancellationRequested && controller.signal.reason instanceof WorkerShutdownError) {
      await closeHeartbeat();
      await this.#releaseWorkload(claim, leaseToken);
      metrics.increment('worker.workloads.requeued', 1, { component: 'worker', dag_id: claim.workload.dagId });
      return;
    }
    if (leaseLost || (controller.signal.aborted && !cancellationRequested)) {
      await closeHeartbeat();
      const attributes = {
        component: 'worker',
        dag_id: claim.workload.dagId,
        task_id: claim.workload.taskId,
        state: 'abandoned',
      };
      metrics.increment('worker.workloads.abandoned', 1, attributes);
      metrics.timing('worker.workload_duration', performance.now() - workloadStartedAt, attributes);
      return;
    }
    if (cancellationRequested) {
      const attributes = {
        component: 'worker',
        dag_id: claim.workload.dagId,
        task_id: claim.workload.taskId,
        state: 'cancelled',
      };
      const workloadDurationMs = performance.now() - workloadStartedAt;
      let resultAccepted: boolean;
      try {
        resultAccepted = await submitTaskResult('cancelled', '');
      } finally {
        await closeHeartbeat();
      }
      if (resultAccepted) {
        metrics.increment('worker.workloads.cancelled', 1, attributes);
        metrics.timing('worker.workload_duration', workloadDurationMs, attributes);
      } else if (!leaseLost && this.#stopRequested) {
        await this.#releaseWorkload(claim, leaseToken);
        metrics.increment('worker.workloads.requeued', 1, { component: 'worker', dag_id: claim.workload.dagId });
      } else {
        metrics.increment('worker.workloads.abandoned', 1, { ...attributes, state: 'abandoned' });
        metrics.timing('worker.workload_duration', workloadDurationMs, { ...attributes, state: 'abandoned' });
      }
      return;
    }
    const state = reply.ok ? 'success' : 'failed';
    const attributes = {
      component: 'worker',
      dag_id: claim.workload.dagId,
      task_id: claim.workload.taskId,
      state,
    };
    const workloadDurationMs = performance.now() - workloadStartedAt;
    let resultAccepted: boolean;
    try {
      const resultPayload = encodeExecutionPayload(reply);
      try {
        if (resultPayload.length > EXECUTION_PAYLOAD_INLINE_LIMIT) {
          const resultUpload = await this.#uploadExecutionPayloadChunks(
            claim.workload.workloadId,
            `/api/v2/execution/workloads/${encodeURIComponent(claim.workload.workloadId)}`,
            resultPayload,
            () => leaseToken,
            controller.signal,
          );
          resultAccepted = cancellationRequested
            ? await submitTaskResult('cancelled', '')
            : await submitTaskResult(reply.ok ? 'succeeded' : 'failed', null, resultUpload);
        } else {
          resultAccepted = cancellationRequested
            ? await submitTaskResult('cancelled', '')
            : await submitTaskResult(reply.ok ? 'succeeded' : 'failed', resultPayload);
        }
      } catch (error) {
        if (leaseLost || controller.signal.reason instanceof WorkerShutdownError) {
          resultAccepted = false;
        } else if (cancellationRequested) {
          resultAccepted = await submitTaskResult('cancelled', '');
        } else if (error instanceof TaskWorkerApiResponseError &&
            (error.status === 401 || error.status === 409)) {
          loseLease();
          resultAccepted = false;
        } else {
          try {
            this.#onError(error, claim.workload.workloadId);
          } catch {
            // Keep task completion independent from error reporting.
          }
          const detail = error instanceof Error ? error.message : String(error);
          reply = {
            ok: false,
            error: {
              name: 'TaskResultTransferError',
              message: `Task result could not be stored: ${detail.slice(0, 1_000)}`,
            },
            changes: emptyTaskWorkerContextChanges(),
            ...(executionMetadata === null ? {} : { executionMetadata }),
          };
          resultAccepted = await submitTaskResult('failed', encodeExecutionPayload(reply));
        }
      }
    } finally {
      await closeHeartbeat();
    }
    if (resultAccepted) {
      if (cancellationRequested) {
        metrics.increment('worker.workloads.cancelled', 1, { ...attributes, state: 'cancelled' });
        metrics.timing('worker.workload_duration', workloadDurationMs, { ...attributes, state: 'cancelled' });
      } else {
        metrics.increment(reply.ok ? 'worker.workloads.succeeded' : 'worker.workloads.failed', 1, {
          ...attributes,
          state: reply.ok ? 'succeeded' : 'failed',
        });
        metrics.timing('worker.workload_duration', workloadDurationMs, {
          ...attributes,
          state: reply.ok ? 'succeeded' : 'failed',
        });
      }
    } else if (controller.signal.reason instanceof WorkerShutdownError) {
      await this.#releaseWorkload(claim, leaseToken);
      metrics.increment('worker.workloads.requeued', 1, { component: 'worker', dag_id: claim.workload.dagId });
    } else {
      const abandonedAttributes = { ...attributes, state: 'abandoned' };
      metrics.increment('worker.workloads.abandoned', 1, abandonedAttributes);
      metrics.timing('worker.workload_duration', workloadDurationMs, abandonedAttributes);
    }
  }

  async #executeConnectionTest(
    claim: ClaimedConnectionTest,
    controller: AbortController,
    shutdownSignal: AbortSignal,
  ): Promise<void> {
    const metrics = withMetricAttributes(this.metrics, teamMetricAttributes(claim.connectionTest.connection.teamName));
    const startedAt = performance.now();
    const requestId = claim.connectionTest.requestId;
    const leaseSafetyMarginMs = Math.min(250, claim.leaseDurationMs / 10);
    const leaseExpiryEstimateAtMs = claim.leaseRequestStartedAtMs + claim.leaseDurationMs;
    const testDeadlineAtMs = leaseExpiryEstimateAtMs - leaseSafetyMarginMs;
    let leaseDeadlineAtMs = testDeadlineAtMs;
    let leaseToken = claim.leaseToken;
    let leaseLost = false;
    let heartbeatUnsupported = false;
    let heartbeatActive = true;
    let heartbeatPromise: Promise<void> = Promise.resolve();
    let renewalFailed = false;
    let retryDelayMs = 500;
    let heartbeatTimer: NodeJS.Timeout | undefined;
    let leaseDeadlineTimer: NodeJS.Timeout | undefined;
    const heartbeatController = new AbortController();
    const heartbeatIntervalMs = Math.max(250, Math.floor(claim.leaseDurationMs / 3));
    const initialRemainingMs = leaseDeadlineAtMs - performance.now();
    const stopHeartbeat = (): void => {
      heartbeatActive = false;
      if (heartbeatTimer !== undefined) {
        clearTimeout(heartbeatTimer);
        heartbeatTimer = undefined;
      }
      if (leaseDeadlineTimer !== undefined) {
        clearTimeout(leaseDeadlineTimer);
        leaseDeadlineTimer = undefined;
      }
    };
    const loseLease = (): void => {
      if (leaseLost) return;
      leaseLost = true;
      stopHeartbeat();
      heartbeatController.abort();
      controller.abort(new WorkerLeaseLostError());
    };
    const scheduleDeadline = (): void => {
      if (!heartbeatActive) return;
      if (leaseDeadlineTimer !== undefined) clearTimeout(leaseDeadlineTimer);
      const remainingMs = leaseDeadlineAtMs - performance.now();
      if (remainingMs <= 0) {
        loseLease();
        return;
      }
      leaseDeadlineTimer = setTimeout(() => {
        leaseDeadlineTimer = undefined;
        if (!heartbeatActive) return;
        if (leaseDeadlineAtMs <= performance.now()) {
          loseLease();
        } else {
          scheduleDeadline();
        }
      }, Math.min(MAX_WORKER_TIMER_DURATION_MS, Math.max(1, Math.ceil(remainingMs))));
      leaseDeadlineTimer.unref?.();
    };
    const scheduleHeartbeat = (delayMs: number): void => {
      if (!heartbeatActive) return;
      if (heartbeatTimer !== undefined) clearTimeout(heartbeatTimer);
      heartbeatTimer = setTimeout(() => {
        heartbeatTimer = undefined;
        if (!heartbeatActive) return;
        heartbeatPromise = renewHeartbeat();
      }, Math.min(MAX_WORKER_TIMER_DURATION_MS, Math.max(0, Math.ceil(delayMs))));
      heartbeatTimer.unref?.();
    };
    const renewHeartbeat = async (allowExpiredEstimate = false): Promise<void> => {
      if (!heartbeatActive) return;
      const heartbeatStartedAtMs = performance.now();
      const remainingMs = leaseDeadlineAtMs - heartbeatStartedAtMs;
      if (remainingMs <= 0 && !allowExpiredEstimate) {
        loseLease();
        return;
      }
      let invalidLeaseResponse = false;
      try {
        const result = await this.#request<{
          leaseToken: string;
          leaseExpiresAt: string;
        }>(
          `/api/v2/execution/workloads/connection-tests/${encodeURIComponent(requestId)}/heartbeat`,
          {
            method: 'POST',
            token: leaseToken,
            signal: AbortSignal.any([
              AbortSignal.timeout(Math.min(
                MAX_WORKER_TIMER_DURATION_MS,
                Math.max(1, Math.ceil(remainingMs > 0 ? remainingMs : claim.leaseDurationMs)),
              )),
              heartbeatController.signal,
            ]),
          },
        );
        if (typeof result !== 'object' || result === null || typeof result.leaseExpiresAt !== 'string' ||
            typeof result.leaseToken !== 'string' || result.leaseToken.length === 0) {
          invalidLeaseResponse = true;
          throw new TypeError('Execution API connection-test heartbeat returned an invalid lease.');
        }
        if (!Number.isFinite(Date.parse(result.leaseExpiresAt))) {
          invalidLeaseResponse = true;
          throw new TypeError('Execution API connection-test heartbeat returned an invalid lease.');
        }
        leaseToken = result.leaseToken;
        leaseDeadlineAtMs = heartbeatStartedAtMs + claim.leaseDurationMs - leaseSafetyMarginMs;
        if (leaseDeadlineAtMs <= performance.now()) {
          loseLease();
          return;
        }
        renewalFailed = false;
        retryDelayMs = 500;
        scheduleDeadline();
      } catch (error) {
        if (heartbeatController.signal.aborted) return;
        if (error instanceof TaskWorkerApiResponseError && error.status === 404) {
          heartbeatUnsupported = true;
          leaseDeadlineAtMs = leaseExpiryEstimateAtMs;
          stopHeartbeat();
          heartbeatController.abort();
          return;
        }
        try {
          this.#onError(error, requestId);
        } catch {
          // Keep lease recovery independent from error reporting.
        }
        if (invalidLeaseResponse || performance.now() >= leaseDeadlineAtMs ||
            isTerminalLeaseResponseError(error)) {
          loseLease();
          return;
        }
        renewalFailed = true;
        retryDelayMs = Math.min(retryDelayMs * 2, 10_000);
      } finally {
        if (!heartbeatActive) return;
        const nextRemainingMs = leaseDeadlineAtMs - performance.now();
        if (nextRemainingMs <= 0) {
          loseLease();
          return;
        }
        const delayMs = renewalFailed ? Math.min(retryDelayMs, nextRemainingMs / 3) :
          Math.min(heartbeatIntervalMs, nextRemainingMs / 3);
        scheduleHeartbeat(delayMs);
      }
    };
    const onControllerAbort = (): void => {
      if (controller.signal.reason instanceof WorkerShutdownError) {
        stopHeartbeat();
        heartbeatController.abort();
      }
    };
    const onForcedShutdown = (): void => {
      stopHeartbeat();
      heartbeatController.abort();
    };
    if (controller.signal.reason instanceof WorkerShutdownError || shutdownSignal.aborted) {
      stopHeartbeat();
    } else {
      controller.signal.addEventListener('abort', onControllerAbort, { once: true });
      shutdownSignal.addEventListener('abort', onForcedShutdown, { once: true });
      if (initialRemainingMs <= 0) {
        heartbeatPromise = renewHeartbeat(true);
        await heartbeatPromise;
      } else {
        scheduleDeadline();
        scheduleHeartbeat(Math.min(heartbeatIntervalMs, initialRemainingMs / 3));
      }
    }
    const closeHeartbeat = async (): Promise<void> => {
      stopHeartbeat();
      controller.signal.removeEventListener('abort', onControllerAbort);
      shutdownSignal.removeEventListener('abort', onForcedShutdown);
      heartbeatController.abort();
      await heartbeatPromise;
    };
    const timedOutResult: ConnectionTestResponse = {
      status: false,
      message: 'Connection test timed out.',
    };
    let result: ConnectionTestResponse;
    const testRemainingMs = testDeadlineAtMs - performance.now();
    if (leaseLost || testRemainingMs <= 0 || controller.signal.aborted) {
      result = timedOutResult;
    } else {
      let testTimeout: NodeJS.Timeout | undefined;
      const scheduleTimeout = (): void => {
        if (controller.signal.aborted) return;
        const remainingMs = testDeadlineAtMs - performance.now();
        if (remainingMs <= 0) {
          controller.abort();
          return;
        }
        testTimeout = setTimeout(
          scheduleTimeout,
          Math.min(MAX_WORKER_TIMER_DURATION_MS, Math.max(1, Math.ceil(remainingMs))),
        );
        testTimeout.unref?.();
      };
      let onTestAbort: (() => void) | undefined;
      const timedOut = new Promise<ConnectionTestResponse>((resolveResult) => {
        if (controller.signal.aborted) {
          resolveResult(timedOutResult);
          return;
        }
        onTestAbort = () => resolveResult(timedOutResult);
        controller.signal.addEventListener('abort', onTestAbort, { once: true });
      });
      try {
        scheduleTimeout();
        result = await Promise.race([
          testConnection(
            connectionResultFromInput(claim.connectionTest.connection),
            this.#connectionTestProviders,
            controller.signal,
          ),
          timedOut,
        ]);
      } finally {
        if (testTimeout !== undefined) clearTimeout(testTimeout);
        if (onTestAbort !== undefined) controller.signal.removeEventListener('abort', onTestAbort);
      }
    }
    if (controller.signal.reason instanceof WorkerShutdownError || shutdownSignal.aborted) {
      await closeHeartbeat();
      await this.#releaseConnectionTest(claim);
      metrics.increment('worker.connection_tests.requeued', 1, { component: 'worker' });
      return;
    }
    if (leaseLost) {
      await closeHeartbeat();
      metrics.increment('worker.connection_tests.abandoned', 1, { component: 'worker' });
      metrics.timing('worker.connection_test_duration', performance.now() - startedAt, { component: 'worker' });
      return;
    }
    const state = result.status ? 'succeeded' : 'failed';
    metrics.increment(`worker.connection_tests.${state}`, 1, { component: 'worker' });
    metrics.timing('worker.connection_test_duration', performance.now() - startedAt, { component: 'worker' });
    let resultAccepted = false;
    try {
      let resultRetryDelayMs = 500;
      let confirmationAttemptAfterLeaseLoss = false;
      while (true) {
        if (controller.signal.reason instanceof WorkerShutdownError) break;
        if (shutdownSignal.aborted) break;
        if (leaseLost) {
          if (confirmationAttemptAfterLeaseLoss) break;
          confirmationAttemptAfterLeaseLoss = true;
        }
        const token = leaseToken;
        const remainingMs = leaseDeadlineAtMs - performance.now();
        if (heartbeatUnsupported && remainingMs <= 0) break;
        try {
          await this.#request<void>(
            `/api/v2/execution/workloads/connection-tests/${encodeURIComponent(requestId)}/result`,
            {
              method: 'POST',
              token,
              body: JSON.stringify(result),
              allowNoContent: true,
              signal: AbortSignal.any([
                AbortSignal.timeout(Math.min(
                  MAX_WORKER_TIMER_DURATION_MS,
                  Math.max(1, Math.ceil(heartbeatUnsupported ? Math.min(10_000, remainingMs) : 10_000)),
                )),
                shutdownSignal,
              ]),
            },
          );
          resultAccepted = true;
          break;
        } catch (error) {
          if (controller.signal.reason instanceof WorkerShutdownError || shutdownSignal.aborted) break;
          if (error instanceof TaskWorkerApiResponseError && error.status === 401 && token !== leaseToken) {
            continue;
          }
          if (error instanceof TaskWorkerApiResponseError && (error.status === 401 || error.status === 409)) {
            if (!leaseLost) loseLease();
            if (confirmationAttemptAfterLeaseLoss) break;
            continue;
          }
          if (error instanceof TaskWorkerApiResponseError &&
              error.status !== 408 && error.status !== 429 && error.status < 500) {
            throw error;
          }
          try {
            this.#onError(error, requestId);
          } catch {
            // Keep result delivery independent from error reporting.
          }
          if (heartbeatUnsupported && performance.now() >= leaseDeadlineAtMs) break;
          await delay(resultRetryDelayMs, shutdownSignal);
          resultRetryDelayMs = Math.min(resultRetryDelayMs * 2, 10_000);
        }
      }
    } catch (error) {
      throw error;
    } finally {
      await closeHeartbeat();
    }
    if (!resultAccepted && (controller.signal.reason instanceof WorkerShutdownError || shutdownSignal.aborted)) {
      await this.#releaseConnectionTest(claim);
      metrics.increment('worker.connection_tests.requeued', 1, { component: 'worker' });
    }
  }

  async #request<T>(
    path: string,
    options: {
      readonly method?: string;
      readonly body?: string;
      readonly token?: string;
      readonly allowNoContent?: boolean;
      readonly responseHeader?: string;
      readonly signal?: AbortSignal;
    } = {},
  ): Promise<T> {
    const response = await fetch(new URL(path, this.apiUrl), {
      method: options.method ?? 'GET',
      headers: {
        authorization: `Bearer ${options.token ?? this.executionApiToken}`,
        ...(options.body === undefined ? {} : { 'content-type': 'application/json' }),
      },
      ...(options.signal === undefined ? {} : { signal: options.signal }),
      ...(options.body === undefined ? {} : { body: options.body }),
    });
    if (!response.ok) {
      throw new TaskWorkerApiResponseError(response.status, await response.text());
    }
    if (options.responseHeader !== undefined) {
      return response.headers.get(options.responseHeader) as T;
    }
    if (options.allowNoContent && response.status === 204) {
      return null as T;
    }
    if (response.status === 204) {
      return undefined as T;
    }
    return await response.json() as T;
  }

  async #uploadExecutionPayloadChunks(
    workloadId: string,
    workloadPath: string,
    payload: string,
    leaseToken: () => string,
    signal: AbortSignal,
  ): Promise<TaskWorkloadPayloadUploadReference> {
    const uploadId = randomUUID();
    const chunkCount = Math.ceil(payload.length / EXECUTION_PAYLOAD_CHUNK_SIZE);
    const payloadSha256 = executionPayloadSha256(payload);
    let retryDelayMs = 500;
    for (let chunkIndex = 0; chunkIndex < chunkCount; chunkIndex++) {
      const payloadChunk = payload.slice(
        chunkIndex * EXECUTION_PAYLOAD_CHUNK_SIZE,
        (chunkIndex + 1) * EXECUTION_PAYLOAD_CHUNK_SIZE,
      );
      while (true) {
        signal.throwIfAborted();
        const token = leaseToken();
        try {
          await this.#request<void>(`${workloadPath}/payload-chunks`, {
            method: 'POST',
            token,
            body: JSON.stringify({
              upload_id: uploadId,
              chunk_index: chunkIndex,
              chunk_count: chunkCount,
              payload_sha256: payloadSha256,
              payload_chunk: payloadChunk,
            }),
            signal,
            allowNoContent: true,
          });
          retryDelayMs = 500;
          break;
        } catch (error) {
          if (signal.aborted) throw error;
          if (error instanceof TaskWorkerApiResponseError) {
            if (error.status === 401 && token !== leaseToken()) continue;
            const retryable = error.status === 408 || error.status === 429 || error.status >= 500;
            if (!retryable) throw error;
          }
          try {
            this.#onError(error, workloadId);
          } catch {
            // Keep payload delivery independent from error reporting.
          }
          await delay(retryDelayMs, signal);
          retryDelayMs = Math.min(retryDelayMs * 2, 10_000);
        }
      }
    }
    return { uploadId, chunkCount, payloadSha256 };
  }

  async #handleRuntimeApiRequest(
    workloadId: string,
    request: TaskRuntimeApiRequest,
    leaseToken: () => string,
    signal: AbortSignal,
  ): Promise<unknown> {
    if (signal.aborted) {
      throw new Error('Task workload lease is no longer active.');
    }
    const workloadPath = `/api/v2/execution/workloads/${encodeURIComponent(workloadId)}`;
    switch (request.operation) {
      case 'external_task_states':
        return await this.#request(`${workloadPath}/external-task-states`, {
          method: 'POST', token: leaseToken(), body: JSON.stringify(request.query), signal,
        });
      case 'trigger_dag_run':
        return await this.#request(`${workloadPath}/trigger-dag-run`, {
          method: 'POST', token: leaseToken(), body: JSON.stringify(request.request), signal,
        });
      case 'dag_run_state': {
        const response = await this.#request<{ readonly state: unknown }>(`${workloadPath}/dag-run-state`, {
          method: 'POST', token: leaseToken(), body: JSON.stringify(request.identity), signal,
        });
        return response.state;
      }
      case 'rendered_fields':
        return await this.#request<void>(`${workloadPath}/rendered-fields`, {
          method: 'POST', token: leaseToken(), body: JSON.stringify({ fields: request.fields }),
          signal, allowNoContent: true,
        });
      case 'xcom_pull': {
        const query = new URLSearchParams({ task_id: request.taskId, key: request.key });
        const response = await this.#request<{ entries: readonly {
          readonly mapIndex: number;
          readonly regionId: string | null;
          readonly regionIndex: number | null;
          readonly value: unknown;
        }[] }>(
          `${workloadPath}/xcom?${query.toString()}`,
          { token: leaseToken(), signal },
        );
        return response.entries;
      }
      case 'xcom_push':
        {
          const valuePayload = encodeExecutionPayload(request.value);
          if (valuePayload.length <= EXECUTION_PAYLOAD_INLINE_LIMIT) {
            return await this.#request<void>(`${workloadPath}/xcom`, {
              method: 'POST',
              token: leaseToken(),
              body: JSON.stringify({ key: request.key, value_payload: valuePayload }),
              signal,
              allowNoContent: true,
            });
          }
          const upload = await this.#uploadExecutionPayloadChunks(
            workloadId,
            workloadPath,
            valuePayload,
            leaseToken,
            signal,
          );
          return await this.#request<void>(`${workloadPath}/xcom`, {
            method: 'POST',
            token: leaseToken(),
            body: JSON.stringify({ key: request.key, value_upload_id: upload.uploadId }),
            signal,
            allowNoContent: true,
          });
        }
      case 'xcom_get': {
        const xcomRequest = request.request;
        const query = new URLSearchParams({
          dag_id: xcomRequest.dagId,
          run_id: xcomRequest.runId,
          task_id: xcomRequest.taskId,
          key: xcomRequest.key,
          include_prior_dates: String(xcomRequest.includePriorDates),
        });
        if (xcomRequest.mapIndex !== null) {
          query.set('map_index', String(xcomRequest.mapIndex));
        }
        if (xcomRequest.regionId != null && xcomRequest.regionIndex != null) {
          query.set('region_id', xcomRequest.regionId);
          query.set('region_index', String(xcomRequest.regionIndex));
        }
        const response = await this.#request<{ value: unknown | null }>(
          `${workloadPath}/xcom/value?${query.toString()}`,
          { token: leaseToken(), signal },
        );
        return response.value;
      }
      case 'xcom_set':
        {
          const xcomRequest = request.request;
          const valuePayload = encodeExecutionPayload(xcomRequest.value);
          const payloadFields = valuePayload.length <= EXECUTION_PAYLOAD_INLINE_LIMIT
            ? { value_payload: valuePayload }
            : {
              value_upload_id: (await this.#uploadExecutionPayloadChunks(
                workloadId,
                workloadPath,
                valuePayload,
                leaseToken,
                signal,
              )).uploadId,
            };
          return await this.#request<void>(`${workloadPath}/xcom`, {
            method: 'POST',
            token: leaseToken(),
            body: JSON.stringify({
              key: xcomRequest.key,
              ...payloadFields,
              dag_id: xcomRequest.dagId,
              run_id: xcomRequest.runId,
              task_id: xcomRequest.taskId,
              map_index: xcomRequest.mapIndex,
              ...(xcomRequest.regionId == null || xcomRequest.regionIndex == null
                ? {}
                : {
                  region_id: xcomRequest.regionId,
                  region_index: xcomRequest.regionIndex,
                }),
            }),
            signal,
            allowNoContent: true,
          });
        }
      case 'variable_get': {
        const response = await this.#request<{ value: string | null }>(
          `${workloadPath}/variables/${encodeURIComponent(request.key)}`,
          { token: leaseToken(), signal },
        );
        return response.value;
      }
      case 'variable_set':
        return await this.#request<void>(`${workloadPath}/variables/${encodeURIComponent(request.key)}`, {
          method: 'PUT',
          token: leaseToken(),
          body: JSON.stringify({ value: request.value, description: request.description }),
          signal,
          allowNoContent: true,
        });
      case 'variable_delete':
        return await this.#request<void>(`${workloadPath}/variables/${encodeURIComponent(request.key)}`, {
          method: 'DELETE',
          token: leaseToken(),
          signal,
          allowNoContent: true,
        });
      case 'connection_get': {
        const response = await this.#request<{ connection: ConnectionResult | null }>(
          `${workloadPath}/connections/${encodeURIComponent(request.connId)}`,
          { token: leaseToken(), signal },
        );
        return response.connection;
      }
      case 'task_state_get': {
        const query = new URLSearchParams({ key: request.key });
        const response = await this.#request<{ exists: boolean; value: unknown }>(
          `${workloadPath}/task-state-store?${query.toString()}`,
          { token: leaseToken(), signal },
        );
        return response;
      }
      case 'task_state_has': {
        const query = new URLSearchParams({ key: request.key, exists_only: 'true' });
        const response = await this.#request<{ exists: boolean }>(
          `${workloadPath}/task-state-store?${query.toString()}`,
          { token: leaseToken(), signal },
        );
        return response.exists;
      }
      case 'task_state_set':
        return await this.#request<void>(`${workloadPath}/task-state-store`, {
          method: 'PUT',
          token: leaseToken(),
          body: JSON.stringify({ key: request.key, value: request.value, expires_at: request.expiresAt }),
          signal,
          allowNoContent: true,
        });
      case 'task_state_delete': {
        const query = new URLSearchParams({ key: request.key });
        return await this.#request<void>(`${workloadPath}/task-state-store?${query.toString()}`, {
          method: 'DELETE',
          token: leaseToken(),
          signal,
          allowNoContent: true,
        });
      }
      case 'task_state_clear':
        return await this.#request<void>(`${workloadPath}/task-state-store`, {
          method: 'DELETE',
          token: leaseToken(),
          signal,
          allowNoContent: true,
        });
      case 'asset_state_get': {
        const query = new URLSearchParams({
          [request.asset.kind === 'name' ? 'asset_name' : 'asset_uri']: request.asset.value,
          key: request.key,
        });
        const response = await this.#request<{ exists: boolean; value: unknown }>(
          `${workloadPath}/asset-state-store?${query.toString()}`,
          { token: leaseToken(), signal },
        );
        return response;
      }
      case 'asset_state_has': {
        const query = new URLSearchParams({
          [request.asset.kind === 'name' ? 'asset_name' : 'asset_uri']: request.asset.value,
          key: request.key,
          exists_only: 'true',
        });
        const response = await this.#request<{ exists: boolean }>(
          `${workloadPath}/asset-state-store?${query.toString()}`,
          { token: leaseToken(), signal },
        );
        return response.exists;
      }
      case 'asset_state_set':
        return await this.#request<void>(`${workloadPath}/asset-state-store`, {
          method: 'PUT',
          token: leaseToken(),
          body: JSON.stringify({
            [request.asset.kind === 'name' ? 'asset_name' : 'asset_uri']: request.asset.value,
            key: request.key,
            value: request.value,
          }),
          signal,
          allowNoContent: true,
        });
      case 'asset_state_delete': {
        const query = new URLSearchParams({
          [request.asset.kind === 'name' ? 'asset_name' : 'asset_uri']: request.asset.value,
          key: request.key,
        });
        return await this.#request<void>(`${workloadPath}/asset-state-store?${query.toString()}`, {
          method: 'DELETE',
          token: leaseToken(),
          signal,
          allowNoContent: true,
        });
      }
      case 'asset_state_clear': {
        const query = new URLSearchParams({
          [request.asset.kind === 'name' ? 'asset_name' : 'asset_uri']: request.asset.value,
        });
        return await this.#request<void>(`${workloadPath}/asset-state-store?${query.toString()}`, {
          method: 'DELETE',
          token: leaseToken(),
          signal,
          allowNoContent: true,
        });
      }
    }
  }
}

class TaskWorkerApiResponseError extends Error {
  readonly status: number;

  constructor(status: number, detail: string) {
    super(`Execution API request failed with ${status}: ${detail}`);
    this.name = 'TaskWorkerApiResponseError';
    this.status = status;
  }
}

function isTerminalLeaseResponseError(error: unknown): boolean {
  return error instanceof TaskWorkerApiResponseError &&
    error.status >= 400 && error.status < 500 && error.status !== 408 && error.status !== 429;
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

function emptyTaskWorkerContextChanges(): TaskWorkerReply['changes'] {
  return {
    xcomEntries: [],
    templateVariables: [],
    outletEventExtras: [],
    outletAliasEvents: [],
    outletPartitionEvents: [],
  };
}

function createWorkerTaskContext(
  context: TaskExecutionContext,
  task: Task<unknown>,
): TaskContextOptions {
  return {
    ...context,
    xcomValues: new Map(context.xcomValues),
    mappedTaskLengths: new Map(context.mappedTaskLengths),
    outlets: task.outlets,
    outletEventExtras: new Map(),
    outletAliasEvents: new Map(),
    outletPartitionEvents: new Map(),
  };
}

function delay(milliseconds: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolveDelay) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', finish);
      resolveDelay();
    };
    const timer = setTimeout(finish, milliseconds);
    signal.addEventListener('abort', finish, { once: true });
  });
}

function reportWorkerError(error: unknown, workloadId?: string): void {
  const message = error instanceof Error ? error.message : String(error);
  console.error('[task-worker]' + (workloadId === undefined ? '' : ` ${workloadId}`) + ': ' + message);
}
