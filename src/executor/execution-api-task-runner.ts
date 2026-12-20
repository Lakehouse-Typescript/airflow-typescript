import { randomUUID } from 'node:crypto';
import { getDagSourceDescriptor, getDagTaskSourceDescriptor } from '../dag-directory.js';
import type {
  TaskWorkloadInput,
  TaskWorkloadPayloadUploadReference,
  TaskWorkloadRecord,
} from '../storage/metadata-store.js';
import type { TaskContextOptions } from '../context.js';
import type { DAG } from '../dag.js';
import type { DeadlineRunContext } from '../deadlines.js';
import type { Task } from '../task.js';
import {
  decodeExecutionPayload,
  decodeExecutionPayloadChunkStream,
  encodeExecutionPayload,
  EXECUTION_PAYLOAD_CHUNK_SIZE,
  EXECUTION_PAYLOAD_INLINE_LIMIT,
  executionPayloadSha256,
} from './execution-api.js';
import type { TaskExecutionContext, TaskExecutionPayload } from './execution-api.js';
import { TaskExecutionCancelledError } from './task-runner.js';
import { DagRunLeaseLostError } from '../dag-run-lease.js';
import { hydrateRetryDecision } from '../retry-policy.js';
import type { RetryDecision } from '../retry-policy.js';
import type { TaskRunner, TaskWorkerReply } from './task-runner.js';
import type { DagCallbackType, TaskCallbackType } from './task-runner.js';
import {
  applyTaskWorkerContextChanges,
  hydrateTaskWorkerError,
  hydrateTaskWorkerResult,
  serializeTaskWorkerError,
} from './task-runner.js';

export interface ExecutionApiTaskRunnerOptions {
  readonly apiUrl: string;
  readonly apiToken?: string;
  readonly pollIntervalMs?: number;
  readonly requestTimeoutMs?: number;
  readonly executorName?: string;
}

export class ExecutionApiTaskRunner implements TaskRunner {
  readonly supportsMultiTeam = true;
  readonly waitsForCancellation = true;
  readonly runsPinnedBundleCode = true;
  readonly apiUrl: URL;
  readonly apiToken: string;
  readonly pollIntervalMs: number;
  readonly requestTimeoutMs: number;
  readonly executorName: string;

  constructor(options: ExecutionApiTaskRunnerOptions) {
    this.apiUrl = new URL(options.apiUrl);
    this.apiToken = options.apiToken ?? '';
    this.pollIntervalMs = options.pollIntervalMs ?? 500;
    this.requestTimeoutMs = options.requestTimeoutMs ?? 30_000;
    this.executorName = options.executorName ?? 'LocalExecutor';
    if (this.apiUrl.protocol !== 'http:' && this.apiUrl.protocol !== 'https:') {
      throw new TypeError('Execution API URL must use HTTP or HTTPS.');
    }
    if (!Number.isSafeInteger(this.pollIntervalMs) || this.pollIntervalMs < 25 || this.pollIntervalMs > 60_000) {
      throw new RangeError('Execution API polling interval must be from 25 through 60000 milliseconds.');
    }
    if (!Number.isSafeInteger(this.requestTimeoutMs) || this.requestTimeoutMs < 1 ||
        this.requestTimeoutMs > 2_147_483_647) {
      throw new RangeError('Execution API request timeout must be from 1 through 2147483647 milliseconds.');
    }
    if (this.executorName.trim().length === 0 || this.executorName.length > 250) {
      throw new TypeError('Execution API executor name must be from 1 through 250 characters.');
    }
  }

  async run(
    task: Task<unknown>,
    context: TaskContextOptions,
    arguments_: Readonly<Record<string, unknown>>,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<unknown> {
    const reply = await this.#runWorkload(task, context, {
      kind: 'task',
      context: cloneSerializableContext(context),
      arguments_,
    }, signal, executorName);
    if (reply.ok) {
      return hydrateTaskWorkerResult(reply.result);
    }
    throw hydrateTaskWorkerError(reply.error);
  }

  async runTaskCallbacks(
    task: Task<unknown>,
    callbackType: TaskCallbackType,
    context: TaskContextOptions,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<void> {
    const reply = await this.#runWorkload(task, context, {
      kind: 'task_callback',
      callbackType,
      context: cloneSerializableContext(context),
    }, signal, executorName);
    if (!reply.ok) {
      throw hydrateTaskWorkerError(reply.error);
    }
  }

  async runDagCallbacks(
    dag: DAG,
    task: Task<unknown>,
    callbackType: DagCallbackType,
    context: TaskContextOptions,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<void> {
    if (dag.dagId !== context.dagId || dag.getTask(task.taskId) !== task) {
      throw new TypeError('DAG callback task and context must belong to the supplied DAG.');
    }
    const reply = await this.#runWorkload(task, context, {
      kind: 'dag_callback',
      callbackType,
      context: cloneSerializableContext(context),
    }, signal, executorName);
    if (!reply.ok) {
      throw hydrateTaskWorkerError(reply.error);
    }
  }

  async runRetryPolicy(
    task: Task<unknown>,
    exception: Error,
    tryNumber: number,
    maxTries: number,
    context: TaskContextOptions,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<RetryDecision> {
    const reply = await this.#runWorkload(task, context, {
      kind: 'retry_policy',
      error: serializeTaskWorkerError(exception),
      tryNumber,
      maxTries,
      context: cloneSerializableContext(context),
    }, signal, executorName);
    if (!reply.ok) {
      throw hydrateTaskWorkerError(reply.error);
    }
    return hydrateRetryDecision(hydrateTaskWorkerResult(reply.result));
  }

  async renderMapIndex(
    task: Task<unknown>,
    context: TaskContextOptions,
    arguments_: Readonly<Record<string, unknown>>,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<string | null> {
    const reply = await this.#runWorkload(task, context, {
      kind: 'render_map_index',
      arguments_,
      context: cloneSerializableContext(context),
    }, signal, executorName);
    if (!reply.ok) {
      throw hydrateTaskWorkerError(reply.error);
    }
    const rendered = hydrateTaskWorkerResult(reply.result);
    if (rendered !== null && typeof rendered !== 'string') {
      throw new TypeError('Task worker returned an invalid map index rendering result.');
    }
    return rendered;
  }

  async runDeadlineCallback(
    dag: DAG,
    deadlineName: string,
    context: DeadlineRunContext,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<void> {
    await this.#runDeadlineCallback(dag, deadlineName, context, 'sync', signal, executorName);
  }

  async runAsyncDeadlineCallback(
    dag: DAG,
    deadlineName: string,
    context: DeadlineRunContext,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<void> {
    await this.#runDeadlineCallback(dag, deadlineName, context, 'async', signal, executorName);
  }

  async #workloadPayloadFields(
    value: TaskExecutionPayload,
    signal?: AbortSignal,
  ): Promise<Pick<TaskWorkloadInput, 'payload' | 'payloadUploadId' | 'payloadChunkCount' | 'payloadSha256'>> {
    const payload = encodeExecutionPayload(value);
    if (payload.length <= EXECUTION_PAYLOAD_INLINE_LIMIT) return { payload };
    const upload = await this.#uploadWorkloadPayload(payload, signal);
    return {
      payload: '',
      payloadUploadId: upload.uploadId,
      payloadChunkCount: upload.chunkCount,
      payloadSha256: upload.payloadSha256,
    };
  }

  async #uploadWorkloadPayload(
    payload: string,
    signal?: AbortSignal,
  ): Promise<TaskWorkloadPayloadUploadReference> {
    const uploadId = randomUUID();
    const chunkCount = Math.ceil(payload.length / EXECUTION_PAYLOAD_CHUNK_SIZE);
    const payloadSha256 = executionPayloadSha256(payload);
    for (let chunkIndex = 0; chunkIndex < chunkCount; chunkIndex++) {
      const payloadChunk = payload.slice(
        chunkIndex * EXECUTION_PAYLOAD_CHUNK_SIZE,
        (chunkIndex + 1) * EXECUTION_PAYLOAD_CHUNK_SIZE,
      );
      await this.#requestWithRetry<void>('/api/v2/execution/payload-chunks', {
        method: 'POST',
        body: JSON.stringify({
          upload_id: uploadId,
          chunk_index: chunkIndex,
          chunk_count: chunkCount,
          payload_sha256: payloadSha256,
          payload_chunk: payloadChunk,
        }),
        ...(signal === undefined ? {} : { signal }),
      });
    }
    return { uploadId, chunkCount, payloadSha256 };
  }

  async #runDeadlineCallback(
    dag: DAG,
    deadlineName: string,
    context: DeadlineRunContext,
    callbackKind: 'sync' | 'async',
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<void> {
    const alert = dag.deadline.find((candidate) => candidate.name === deadlineName);
    if (alert === undefined || alert.callback.kind !== callbackKind) {
      throw new Error(`Deadline callback "${deadlineName}" was not found in DAG "${dag.dagId}".`);
    }
    if (context.dag_run.dagId !== dag.dagId) {
      throw new TypeError('Deadline callback context must belong to the supplied DAG.');
    }
    const source = getDagSourceDescriptor(dag);
    if (source === null) {
      throw new Error(`DAG "${dag.dagId}" must be loaded through DagDirectorySource for remote deadline callbacks.`);
    }
    const workloadId = randomUUID();
    const payloadFields = await this.#workloadPayloadFields({
      kind: alert.callback.kind === 'sync' ? 'deadline_callback' : 'async_deadline_callback',
      deadlineName,
      context: structuredClone(context),
    }, signal);
    const workload: TaskWorkloadInput = {
      workloadId,
      dagId: dag.dagId,
      runId: context.dag_run.runId,
      taskId: '__deadline_callback__',
      executor: executorName ?? (alert.callback.kind === 'sync'
        ? alert.callback.executor ?? this.executorName : this.executorName),
      queue: alert.callback.kind === 'async' ? alert.callback.queue : 'default',
      mapIndex: -1,
      tryNumber: 1,
      bundleName: source.bundleName,
      bundleVersion: source.bundleVersion,
      ...payloadFields,
    };
    const reply = await this.#runWorkloadRecord(workload, signal);
    if (!reply.ok) {
      throw hydrateTaskWorkerError(reply.error);
    }
  }

  async #runWorkload(
    task: Task<unknown>,
    context: TaskContextOptions,
    payload: TaskExecutionPayload,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<TaskWorkerReply> {
    const source = getDagTaskSourceDescriptor(task);
    if (source === null) {
      throw new Error(`Task "${task.taskId}" must be loaded through DagDirectorySource for remote execution.`);
    }
    if (source.dagId !== context.dagId) {
      throw new TypeError('Execution task and context must belong to the same DAG.');
    }
    const workloadId = randomUUID();
    const payloadFields = await this.#workloadPayloadFields(payload, signal);
    const workload: TaskWorkloadInput = {
      workloadId,
      dagId: context.dagId,
      ...(context.executionLease === undefined ? {} : { executionLease: context.executionLease }),
      runId: context.runId,
      taskId: context.taskId,
      executor: executorName ?? task.executor ?? this.executorName,
      queue: task.queue,
      mapIndex: context.mapIndex,
      ...(context.loop === undefined ? {} : { regionId: context.loop.regionId, regionIndex: context.loop.index }),
      tryNumber: context.tryNumber,
      bundleName: source.bundleName,
      bundleVersion: source.bundleVersion,
      ...payloadFields,
    };
    const reply = await this.#runWorkloadRecord(workload, signal, context);
    return reply;
  }

  async #runWorkloadRecord(
    workload: TaskWorkloadInput,
    signal?: AbortSignal,
    context?: TaskContextOptions,
  ): Promise<TaskWorkerReply> {
    if (signal?.aborted) throw signal.reason instanceof Error ? signal.reason : createAbortError();
    let submitted = false;
    try {
      await this.#requestWithRetry('/api/v2/execution/workloads', {
        method: 'POST',
        body: JSON.stringify(workload),
        ...(signal === undefined ? {} : { signal }),
      });
      submitted = true;
      return await this.#waitForWorkload(workload.workloadId, signal, context);
    } catch (caught) {
      const error = caught instanceof ExecutionApiResponseError && caught.status === 409 &&
        caught.code === 'dag_run_lease_lost' ? new DagRunLeaseLostError() : caught;
      if (!signal?.aborted && !submitted && error instanceof ExecutionApiResponseError) throw error;
      if (error instanceof TaskExecutionCancelledError) throw error;
      try {
        await this.#cancelAndWaitForWorkload(workload);
      } catch (cleanupError) {
        const lost = new DagRunLeaseLostError();
        lost.cause = cleanupError;
        throw lost;
      }
      if (signal?.aborted) throw signal.reason instanceof Error ? signal.reason : createAbortError();
      throw error;
    }
  }

  async #cancelAndWaitForWorkload(workload: TaskWorkloadInput): Promise<void> {
    const path = `/api/v2/execution/workloads/${encodeURIComponent(workload.workloadId)}/cancel`;
    let body: string | undefined = JSON.stringify(workload);
    while (true) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), this.requestTimeoutMs);
      timer.unref();
      let result: { state: TaskWorkloadRecord['state'] };
      try {
        result = await this.#requestWithRetry(path, {
          method: 'POST',
          ...(body === undefined ? {} : { body }),
          signal: controller.signal,
        });
      } finally {
        clearTimeout(timer);
      }
      body = undefined;
      if (result.state === 'cancelled' || result.state === 'succeeded' || result.state === 'failed') return;
      if (result.state !== 'cancelling') throw new Error('Execution API returned an invalid cancellation state.');
      await delay(this.pollIntervalMs);
    }
  }

  async #waitForWorkload(
    workloadId: string,
    signal?: AbortSignal,
    context?: TaskContextOptions,
  ): Promise<TaskWorkerReply> {
    while (true) {
      if (signal?.aborted) {
        throw createAbortError();
      }
      const record = await this.#requestWithRetry<Pick<
        TaskWorkloadRecord,
        'state' | 'resultPayload' | 'resultUploadId' | 'resultChunkCount' | 'resultPayloadSha256'
      >>(
        `/api/v2/execution/workloads/${encodeURIComponent(workloadId)}`,
        signal === undefined ? {} : { signal },
      );
      if (record.state === 'cancelled') {
        throw new TaskExecutionCancelledError();
      }
      if (record.state === 'succeeded' || record.state === 'failed') {
        let reply: TaskWorkerReply;
        if (record.resultPayload !== null) {
          if (record.resultPayload.length === 0) {
            throw new Error(`Task workload "${workloadId}" finished with an empty result payload.`);
          }
          reply = decodeExecutionPayload<TaskWorkerReply>(record.resultPayload);
        } else {
          const resultChunkCount = record.resultChunkCount;
          const resultPayloadSha256 = record.resultPayloadSha256;
          if (record.resultUploadId === null || resultChunkCount === null ||
              resultPayloadSha256 === null || !Number.isSafeInteger(resultChunkCount) || resultChunkCount < 1) {
            throw new Error(`Task workload "${workloadId}" finished without a result payload.`);
          }
          const runner = this;
          const resultChunks = async function* (): AsyncGenerator<string> {
            for (let chunkIndex = 0; chunkIndex < resultChunkCount; chunkIndex++) {
              const chunk = await runner.#requestWithRetry<{
                readonly chunkIndex: number;
                readonly chunkCount: number;
                readonly payloadSha256: string;
                readonly payloadChunk: string;
              }>(
                `/api/v2/execution/workloads/${encodeURIComponent(workloadId)}/result/chunks/${chunkIndex}`,
                signal === undefined ? {} : { signal },
              );
              if (chunk.chunkIndex !== chunkIndex || chunk.chunkCount !== resultChunkCount ||
                  chunk.payloadSha256 !== resultPayloadSha256) {
                throw new Error(`Task workload "${workloadId}" returned inconsistent result chunks.`);
              }
              yield chunk.payloadChunk;
            }
          };
          reply = await decodeExecutionPayloadChunkStream<TaskWorkerReply>(
            resultChunks(),
            resultChunkCount,
            resultPayloadSha256,
          );
        }
        if (context !== undefined) {
          if (reply.executionMetadata !== undefined) {
            await context.onExecutionMetadata?.(reply.executionMetadata);
          }
          applyTaskWorkerContextChanges(context, reply.changes);
        }
        if (reply.ok && record.state !== 'succeeded') {
          throw new Error(`Task workload "${workloadId}" returned a success result with failed state.`);
        }
        if (!reply.ok && record.state !== 'failed') {
          throw new Error(`Task workload "${workloadId}" returned a failure result with success state.`);
        }
        return reply;
      }
      await delay(this.pollIntervalMs, signal);
    }
  }

  async #requestWithRetry<T = unknown>(path: string, options: RequestInit = {}): Promise<T> {
    let retryDelayMs = this.pollIntervalMs;
    const maxRetryDelayMs = Math.max(this.pollIntervalMs, 30_000);
    const signal = options.signal ?? undefined;
    while (true) {
      if (signal?.aborted) {
        throw createAbortError();
      }
      try {
        return await this.#request<T>(path, options);
      } catch (error) {
        if (signal?.aborted) {
          throw createAbortError();
        }
        if (!isRetryableExecutionApiError(error)) {
          throw error;
        }
        await delay(retryDelayMs, signal);
        retryDelayMs = Math.min(retryDelayMs * 2, maxRetryDelayMs);
      }
    }
  }

  async #request<T = unknown>(path: string, options: RequestInit = {}): Promise<T> {
    const timeout = new AbortController();
    const timer = setTimeout(() => timeout.abort(), this.requestTimeoutMs);
    timer.unref();
    const signal = options.signal == null ? timeout.signal : AbortSignal.any([options.signal, timeout.signal]);
    try {
      const response = await fetch(new URL(path, this.apiUrl), {
        ...options,
        signal,
        headers: {
          ...(this.apiToken.length === 0 ? {} : { authorization: `Bearer ${this.apiToken}` }),
          ...(options.body === undefined ? {} : { 'content-type': 'application/json' }),
          ...options.headers,
        },
      });
      if (!response.ok) {
        const detail = await response.text();
        throw new ExecutionApiResponseError(response.status, detail);
      }
      if (response.status === 204) return undefined as T;
      return await response.json() as T;
    } catch (error) {
      if (timeout.signal.aborted && !options.signal?.aborted) {
        throw new ExecutionApiTimeoutError(this.requestTimeoutMs, { cause: error });
      }
      throw error;
    } finally {
      clearTimeout(timer);
    }
  }
}

class ExecutionApiTimeoutError extends Error {
  constructor(timeoutMs: number, options: ErrorOptions) {
    super(`Execution API request timed out after ${timeoutMs} milliseconds.`, options);
    this.name = 'ExecutionApiTimeoutError';
  }
}

class ExecutionApiResponseError extends Error {
  readonly status: number;
  readonly code: string | undefined;

  constructor(status: number, detail: string) {
    super(`Execution API request failed with ${status}: ${detail}`);
    this.name = 'ExecutionApiResponseError';
    this.status = status;
    let response: unknown = null;
    try { response = JSON.parse(detail); } catch { /* Responses can be plain text. */ }
    this.code = typeof response === 'object' && response !== null &&
      'code' in response && typeof response.code === 'string' ? response.code : undefined;
  }
}

function isRetryableExecutionApiError(error: unknown): boolean {
  if (error instanceof ExecutionApiResponseError) {
    return error.status === 408 || error.status === 429 || error.status >= 500;
  }
  return error instanceof TypeError || error instanceof ExecutionApiTimeoutError;
}

function cloneSerializableContext(
  context: TaskContextOptions,
): TaskExecutionContext {
  const {
    executionLease: _executionLease,
    outlets: _outlets,
    outletEventExtras: _outletEventExtras,
    outletAliasEvents: _outletAliasEvents,
    outletPartitionEvents: _outletPartitionEvents,
    xcomRuntime: _xcomRuntime,
    taskClientRuntime: _taskClientRuntime,
    taskDagRuntime: _taskDagRuntime,
    writeTaskLog: _writeTaskLog,
    onExecutionMetadata: _onExecutionMetadata,
    onRenderedFields: _onRenderedFields,
    signal: _signal,
    ...serializable
  } = context;
  return structuredClone(serializable);
}

function delay(milliseconds: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolveDelay, rejectDelay) => {
    if (signal?.aborted) {
      rejectDelay(createAbortError());
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolveDelay();
    }, milliseconds);
    const onAbort = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
      rejectDelay(createAbortError());
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function createAbortError(): Error {
  const error = new Error('Execution API task request was aborted.');
  error.name = 'AbortError';
  return error;
}
