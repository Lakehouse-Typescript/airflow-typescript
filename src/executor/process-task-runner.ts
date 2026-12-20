import { execFile, fork } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { getKilledTaskCleanupTimeMs } from '../config.js';
import { WorkerLeaseLostError, WorkerShutdownError } from '../abort.js';
import { currentTaskExecutionMetadata } from './task-execution-metadata.js';
import { getDagSourceDescriptor, getDagTaskSourceDescriptor } from '../dag-directory.js';
import type { DagTaskSourceDescriptor } from '../dag-directory.js';
import type { DAG } from '../dag.js';
import type { DeadlineRunContext } from '../deadlines.js';
import type { TaskContextOptions, TaskExecutionMetadata } from '../context.js';
import type { Task } from '../task.js';
import { hydrateRetryDecision } from '../retry-policy.js';
import type { RetryDecision } from '../retry-policy.js';
import { isRenderedFields } from '../rendered-fields.js';
import { normalizeExternalTaskStateQuery } from '../external-task-states.js';
import { normalizeDagRunIdentity, normalizeTriggerDagRunRequest } from '../trigger-dag-run-types.js';
import type {
  TaskRuntimeApiHandler,
  TaskRuntimeApiRequest,
  TaskWorkerIpcMessage,
  TaskWorkerIpcResponse,
  TaskRunner,
  TaskWorkerReply,
  TaskWorkerRequest,
  TaskCallbackType,
  DagCallbackType,
  TaskWorkerExecutionRequest,
  DeadlineCallbackWorkerRequest,
  RenderMapIndexWorkerRequest,
  TaskWorkerAbortRequest,
  RetryPolicyWorkerRequest,
} from './task-runner.js';
import {
  applyTaskWorkerContextChanges,
  hydrateTaskWorkerError,
  hydrateTaskWorkerResult,
  serializeTaskWorkerError,
} from './task-runner.js';

const workerPath = fileURLToPath(new URL('./task-worker.js', import.meta.url));

export interface ProcessTaskRunnerOptions {
  readonly runtimeApiHandler?: TaskRuntimeApiHandler;
  readonly killedTaskCleanupTimeMs?: number;
  readonly providerConfigPath?: string;
}

export class ProcessTaskRunner implements TaskRunner {
  readonly supportsMultiTeam = true;
  readonly waitsForCancellation = true;
  readonly runsPinnedBundleCode = true;
  readonly #runtimeApiHandler: TaskRuntimeApiHandler | undefined;
  readonly #killedTaskCleanupTimeMs: number;
  readonly #providerConfigPath: string | undefined;

  constructor(options: ProcessTaskRunnerOptions = {}) {
    this.#runtimeApiHandler = options.runtimeApiHandler;
    this.#killedTaskCleanupTimeMs = options.killedTaskCleanupTimeMs ?? getKilledTaskCleanupTimeMs();
    this.#providerConfigPath = options.providerConfigPath === undefined
      ? undefined
      : resolve(options.providerConfigPath);
    if (!Number.isSafeInteger(this.#killedTaskCleanupTimeMs) || this.#killedTaskCleanupTimeMs < 0) {
      throw new RangeError('killedTaskCleanupTimeMs must be a non-negative safe integer.');
    }
  }

  async run(
    task: Task<unknown>,
    context: TaskContextOptions,
    arguments_: Readonly<Record<string, unknown>>,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const source = getDagTaskSourceDescriptor(task);
    if (source === null) {
      throw new Error(
        `Task "${task.taskId}" must be loaded through DagDirectorySource to use ProcessTaskRunner.`,
      );
    }

    const contextRuntimeHandler = createContextRuntimeHandler(context);
    const runtimeApiHandler = this.#runtimeApiHandler ?? contextRuntimeHandler;
    const request: TaskWorkerRequest = {
      type: 'task',
      source,
      dagId: source.dagId,
      taskId: task.taskId,
      context: cloneSerializableContext(context),
      arguments_,
      xcomRuntimeEnabled: this.#runtimeApiHandler !== undefined || context.xcomRuntime !== undefined,
      taskClientRuntimeEnabled: this.#runtimeApiHandler !== undefined || context.taskClientRuntime !== undefined,
      renderedFieldsEnabled: this.#runtimeApiHandler !== undefined || context.onRenderedFields !== undefined,
    };
    const reply = await runWorker(
      request,
      signal,
      runtimeApiHandler,
      context.writeTaskLog,
      this.#killedTaskCleanupTimeMs,
      this.#providerConfigPath,
      context.onExecutionMetadata,
    );
    applyTaskWorkerContextChanges(context, reply.changes);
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
  ): Promise<void> {
    const source = getDagTaskSourceDescriptor(task);
    if (source === null) {
      throw new Error(
        `Task "${task.taskId}" must be loaded through DagDirectorySource to run callbacks in ProcessTaskRunner.`,
      );
    }
    const request = {
      type: 'task_callback' as const,
      source,
      dagId: source.dagId,
      taskId: task.taskId,
      callbackType,
      context: cloneSerializableContext(context),
      xcomRuntimeEnabled: this.#runtimeApiHandler !== undefined || context.xcomRuntime !== undefined,
      taskClientRuntimeEnabled: this.#runtimeApiHandler !== undefined || context.taskClientRuntime !== undefined,
    };
    const runtimeApiHandler = this.#runtimeApiHandler ?? createContextRuntimeHandler(context);
    const reply = await runWorker(
      request,
      signal,
      runtimeApiHandler,
      context.writeTaskLog,
      this.#killedTaskCleanupTimeMs,
      this.#providerConfigPath,
    );
    applyTaskWorkerContextChanges(context, reply.changes);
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
  ): Promise<void> {
    const source = getDagSourceDescriptor(dag);
    if (source === null) {
      throw new Error(
        `DAG "${dag.dagId}" must be loaded through DagDirectorySource to run callbacks in ProcessTaskRunner.`,
      );
    }
    const request = {
      type: 'dag_callback' as const,
      source,
      dagId: dag.dagId,
      taskId: task.taskId,
      callbackType,
      context: cloneSerializableContext(context),
      xcomRuntimeEnabled: this.#runtimeApiHandler !== undefined || context.xcomRuntime !== undefined,
      taskClientRuntimeEnabled: this.#runtimeApiHandler !== undefined || context.taskClientRuntime !== undefined,
    };
    const runtimeApiHandler = this.#runtimeApiHandler ?? createContextRuntimeHandler(context);
    const reply = await runWorker(
      request,
      signal,
      runtimeApiHandler,
      context.writeTaskLog,
      this.#killedTaskCleanupTimeMs,
      this.#providerConfigPath,
    );
    applyTaskWorkerContextChanges(context, reply.changes);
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
    _executorName?: string,
  ): Promise<RetryDecision> {
    const source = getDagTaskSourceDescriptor(task);
    if (source === null) {
      throw new Error(
        `Task "${task.taskId}" must be loaded through DagDirectorySource to evaluate retry policies in ProcessTaskRunner.`,
      );
    }
    const request: RetryPolicyWorkerRequest = {
      type: 'retry_policy',
      source,
      dagId: source.dagId,
      taskId: task.taskId,
      error: serializeTaskWorkerError(exception),
      tryNumber,
      maxTries,
      context: cloneSerializableContext(context),
      xcomRuntimeEnabled: this.#runtimeApiHandler !== undefined || context.xcomRuntime !== undefined,
      taskClientRuntimeEnabled: this.#runtimeApiHandler !== undefined || context.taskClientRuntime !== undefined,
    };
    const runtimeApiHandler = this.#runtimeApiHandler ?? createContextRuntimeHandler(context);
    const reply = await runWorker(
      request,
      signal,
      runtimeApiHandler,
      context.writeTaskLog,
      this.#killedTaskCleanupTimeMs,
      this.#providerConfigPath,
    );
    applyTaskWorkerContextChanges(context, reply.changes);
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
    _executorName?: string,
  ): Promise<string | null> {
    const source = getDagTaskSourceDescriptor(task);
    if (source === null) {
      throw new Error(
        `Task "${task.taskId}" must be loaded through DagDirectorySource to render map indexes in ProcessTaskRunner.`,
      );
    }
    const request: RenderMapIndexWorkerRequest = {
      type: 'render_map_index',
      source,
      dagId: source.dagId,
      taskId: task.taskId,
      context: cloneSerializableContext(context),
      arguments_,
      xcomRuntimeEnabled: this.#runtimeApiHandler !== undefined || context.xcomRuntime !== undefined,
      taskClientRuntimeEnabled: this.#runtimeApiHandler !== undefined || context.taskClientRuntime !== undefined,
    };
    const runtimeApiHandler = this.#runtimeApiHandler ?? createContextRuntimeHandler(context);
    const reply = await runWorker(
      request,
      signal,
      runtimeApiHandler,
      context.writeTaskLog,
      this.#killedTaskCleanupTimeMs,
      this.#providerConfigPath,
    );
    applyTaskWorkerContextChanges(context, reply.changes);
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
  ): Promise<void> {
    await this.#runDeadlineCallback(dag, deadlineName, context, 'deadline_callback', signal);
  }

  async runAsyncDeadlineCallback(
    dag: DAG,
    deadlineName: string,
    context: DeadlineRunContext,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.#runDeadlineCallback(dag, deadlineName, context, 'async_deadline_callback', signal);
  }

  async runPinnedAsyncDeadlineCallback(
    source: DagTaskSourceDescriptor,
    deadlineName: string,
    context: DeadlineRunContext,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.#runPinnedDeadlineCallback(source, deadlineName, context, 'async_deadline_callback', signal);
  }

  async #runDeadlineCallback(
    dag: DAG,
    deadlineName: string,
    context: DeadlineRunContext,
    type: DeadlineCallbackWorkerRequest['type'],
    signal?: AbortSignal,
  ): Promise<void> {
    const source = getDagSourceDescriptor(dag);
    if (source === null) {
      throw new Error(`DAG "${dag.dagId}" must be loaded through DagDirectorySource to use ProcessTaskRunner for deadline callbacks.`);
    }
    await this.#runPinnedDeadlineCallback(source, deadlineName, context, type, signal);
  }

  async #runPinnedDeadlineCallback(
    source: DagTaskSourceDescriptor,
    deadlineName: string,
    context: DeadlineRunContext,
    type: DeadlineCallbackWorkerRequest['type'],
    signal?: AbortSignal,
  ): Promise<void> {
    const request: DeadlineCallbackWorkerRequest = {
      type,
      source,
      dagId: source.dagId,
      deadlineName,
      context: structuredClone(context),
    };
    const reply = await runWorker(
      request,
      signal,
      undefined,
      undefined,
      this.#killedTaskCleanupTimeMs,
      this.#providerConfigPath,
    );
    if (!reply.ok) {
      throw hydrateTaskWorkerError(reply.error);
    }
  }
}

function cloneSerializableContext(
  context: TaskContextOptions,
): TaskWorkerRequest['context'] {
  const {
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

function createContextRuntimeHandler(context: TaskContextOptions): TaskRuntimeApiHandler | undefined {
  if (context.xcomRuntime === undefined && context.taskClientRuntime === undefined && context.onRenderedFields === undefined) {
    return undefined;
  }
  return async (request) => {
    if (request.operation === 'rendered_fields') {
      if (context.onRenderedFields === undefined) throw new Error('Rendered fields storage is not available.');
      await context.onRenderedFields(request.fields);
      return undefined;
    }
    if (request.operation === 'xcom_pull') {
      if (context.xcomRuntime === undefined) {
        throw new Error('XCom runtime is not available for this execution.');
      }
      return await context.xcomRuntime.pull(
        request.taskId,
        request.key,
        request.regionId,
        request.regionIndex,
      );
    }
    if (request.operation === 'xcom_push') {
      if (context.xcomRuntime === undefined) {
        throw new Error('XCom runtime is not available for this execution.');
      }
      await context.xcomRuntime.push(request.key, request.value);
      return undefined;
    }
    const runtime = context.taskClientRuntime;
    if (runtime === undefined) {
      throw new Error('Task resource runtime is not available for this execution.');
    }
    if (request.operation === 'xcom_get') {
      if (runtime.getXCom === undefined) {
        throw new Error('XCom reads are not available for this execution.');
      }
      return await runtime.getXCom(request.request);
    }
    if (request.operation === 'xcom_set') {
      if (runtime.setXCom === undefined) {
        throw new Error('XCom writes are not available for this execution.');
      }
      await runtime.setXCom(request.request);
      return undefined;
    }
    switch (request.operation) {
      case 'external_task_states': {
        if (runtime.getExternalTaskStates === undefined) {
          throw new Error('External task state reads are not available for this execution.');
        }
        return await runtime.getExternalTaskStates(request.query);
      }
      case 'trigger_dag_run':
        if (runtime.triggerDagRun === undefined) throw new Error('DAG triggering is not available for this execution.');
        return await runtime.triggerDagRun(request.request);
      case 'dag_run_state':
        if (runtime.getDagRunState === undefined) throw new Error('DAG run state reads are not available for this execution.');
        return await runtime.getDagRunState(request.identity);
      case 'variable_get': return await runtime.getVariable(request.key);
      case 'variable_set': return await runtime.setVariable(request.key, request.value, request.description);
      case 'variable_delete': return await runtime.deleteVariable(request.key);
      case 'connection_get': return await runtime.getConnection(request.connId);
      case 'task_state_get': return await runtime.getTaskStateStoreValue(contextScope(context), request.key);
      case 'task_state_has': {
        const scope = contextScope(context);
        if (runtime.hasTaskStateStoreValue !== undefined) {
          return await runtime.hasTaskStateStoreValue(scope, request.key);
        }
        return (await runtime.getTaskStateStoreValue(scope, request.key)).exists;
      }
      case 'task_state_set':
        return await runtime.setTaskStateStoreValue(contextScope(context), request.key, request.value, request.expiresAt);
      case 'task_state_delete': return await runtime.deleteTaskStateStoreValue(contextScope(context), request.key);
      case 'task_state_clear': return await runtime.clearTaskStateStore(contextScope(context));
      case 'asset_state_get':
        return await runtime.getAssetStateStoreValue(contextScope(context), request.asset, request.key);
      case 'asset_state_has': {
        const scope = contextScope(context);
        if (runtime.hasAssetStateStoreValue !== undefined) {
          return await runtime.hasAssetStateStoreValue(scope, request.asset, request.key);
        }
        return (await runtime.getAssetStateStoreValue(scope, request.asset, request.key)).exists;
      }
      case 'asset_state_set':
        return await runtime.setAssetStateStoreValue(contextScope(context), request.asset, request.key, request.value);
      case 'asset_state_delete':
        return await runtime.deleteAssetStateStoreValue(contextScope(context), request.asset, request.key);
      case 'asset_state_clear':
        return await runtime.clearAssetStateStore(contextScope(context), request.asset);
    }
  };
}

function contextScope(context: TaskContextOptions): import('../task-client.js').TaskClientXComScope {
  return {
    dagId: context.dagId,
    runId: context.runId,
    taskId: context.taskId,
    mapIndex: context.mapIndex,
    regionId: context.loop?.regionId ?? null,
    regionIndex: context.loop?.index ?? null,
  };
}

function runWorker(
  request: TaskWorkerExecutionRequest,
  signal: AbortSignal | undefined,
  runtimeApiHandler: TaskRuntimeApiHandler | undefined,
  writeTaskLog: TaskContextOptions['writeTaskLog'],
  killedTaskCleanupTimeMs: number,
  providerConfigPath: string | undefined,
  onExecutionMetadata?: (metadata: TaskExecutionMetadata) => void | Promise<void>,
): Promise<TaskWorkerReply> {
  return new Promise((resolveReply, rejectReply) => {
    const child: ChildProcess = fork(workerPath, [], {
      cwd: request.source.sourceRoot,
      stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
      serialization: 'advanced',
      detached: process.platform !== 'win32',
      env: createTaskWorkerEnvironment(providerConfigPath),
    });
    let settled = false;
    let finishing = false;
    let childClosed = false;
    let abortError: Error | null = null;
    let failureError: Error | null = null;
    let taskReply: TaskWorkerReply | null = null;
    let logWriteError: Error | null = null;
    let logWrites = Promise.resolve();
    let executionMetadataUpdate = Promise.resolve();
    let sigtermTimer: NodeJS.Timeout | undefined;
    let sigkillTimer: NodeJS.Timeout | undefined;
    let terminationPending = false;
    let terminationCleanupTimeMs = killedTaskCleanupTimeMs;
    const cleanup = (): void => {
      signal?.removeEventListener('abort', handleAbort);
      if (sigtermTimer !== undefined) {
        clearTimeout(sigtermTimer);
      }
      if (sigkillTimer !== undefined) {
        clearTimeout(sigkillTimer);
      }
    };
    const finish = (): void => {
      if (settled || finishing || !childClosed || terminationPending) {
        return;
      }
      finishing = true;
      cleanup();
      void Promise.all([logWrites, executionMetadataUpdate]).then(() => {
        finishing = false;
        if (terminationPending) {
          return;
        }
        settled = true;
        cleanup();
        if (failureError !== null) {
          rejectReply(failureError);
        } else if (abortError !== null) {
          rejectReply(abortError);
        } else if (logWriteError !== null) {
          rejectReply(logWriteError);
        } else if (taskReply === null) {
          rejectReply(new Error('Task worker exited without a reply.'));
        } else {
          resolveReply(taskReply);
        }
      });
    };
    const scheduleForceKill = (cleanupTimeMs: number): void => {
      const deadline = Date.now() + cleanupTimeMs;
      const waitForTree = (): void => {
        if (process.platform !== 'win32' && !hasTaskWorkerProcessGroup(child)) {
          sigkillTimer = undefined;
          terminationPending = false;
          finish();
          return;
        }
        const remainingMs = deadline - Date.now();
        if (remainingMs <= 0) {
          sigkillTimer = undefined;
          signalTaskWorkerTree(child, 'SIGKILL', true);
          terminationPending = false;
          finish();
          return;
        }
        sigkillTimer = setTimeout(waitForTree, Math.min(100, remainingMs));
      };
      waitForTree();
    };
    const sendTreeTerminationSignal = (cleanupTimeMs: number): void => {
      sigtermTimer = undefined;
      signalTaskWorkerTree(child, 'SIGTERM');
      if (child.pid === undefined ||
          (process.platform !== 'win32' && !hasTaskWorkerProcessGroup(child))) {
        terminationPending = false;
        finish();
      } else {
        scheduleForceKill(cleanupTimeMs);
      }
    };
    const startTreeTermination = (cleanupTimeMs: number, delayMs = 0): void => {
      if (terminationPending) {
        return;
      }
      terminationPending = true;
      terminationCleanupTimeMs = cleanupTimeMs;
      if (delayMs === 0) {
        sendTreeTerminationSignal(cleanupTimeMs);
      } else {
        sigtermTimer = setTimeout(() => sendTreeTerminationSignal(cleanupTimeMs), delayMs);
      }
    };
    const terminateChild = (): void => startTreeTermination(killedTaskCleanupTimeMs);
    const fail = (error: Error): void => {
      if (settled || failureError !== null || abortError !== null) {
        return;
      }
      failureError = error;
      signal?.removeEventListener('abort', handleAbort);
      if (childClosed) {
        startTreeTermination(killedTaskCleanupTimeMs);
        finish();
        return;
      }
      terminateChild();
    };
    child.once('spawn', () => {
      if (onExecutionMetadata === undefined || child.pid === undefined) {
        return;
      }
      const pid = child.pid;
      executionMetadataUpdate = Promise.resolve().then(() => onExecutionMetadata(currentTaskExecutionMetadata(pid)))
        .catch((error: unknown) => {
          if (signal?.aborted) {
            handleAbort();
            return;
          }
          fail(error instanceof Error ? error : new Error(String(error)));
        });
    });
    const captureOutput = (stream: 'stdout' | 'stderr', chunk: string | Buffer): void => {
      const content = chunk.toString();
      if (stream === 'stdout') {
        process.stdout.write(content);
      } else {
        process.stderr.write(content);
      }
      if (writeTaskLog !== undefined) {
        logWrites = logWrites
          .then(() => writeTaskLog(stream, content))
          .catch((error: unknown) => {
            logWriteError ??= error instanceof Error ? error : new Error(String(error));
          });
      }
    };
    child.stdout?.setEncoding('utf8');
    child.stderr?.setEncoding('utf8');
    child.stdout?.on('data', (chunk: string | Buffer) => captureOutput('stdout', chunk));
    child.stderr?.on('data', (chunk: string | Buffer) => captureOutput('stderr', chunk));
    const respondToRuntimeRequest = (requestId: string, runtimeRequest: TaskRuntimeApiRequest): void => {
      if (runtimeApiHandler === undefined) {
        sendRuntimeResponse(child, {
          type: 'runtime_response',
          requestId,
          ok: false,
          error: { name: 'Error', message: 'Task runtime API is not available for this execution.' },
        }, fail, () => settled);
        return;
      }
      void Promise.resolve()
        .then(() => runtimeApiHandler(runtimeRequest))
        .then((value) => sendRuntimeResponse(child, {
          type: 'runtime_response', requestId, ok: true, value,
        }, fail, () => settled || failureError !== null))
        .catch((error: unknown) => {
          const candidate = error instanceof Error ? error : new Error(String(error));
          sendRuntimeResponse(child, {
            type: 'runtime_response',
            requestId,
            ok: false,
            error: { name: candidate.name, message: candidate.message },
          }, fail, () => settled || failureError !== null);
        });
    };
    const handleAbort = (): void => {
      if (settled || abortError !== null || failureError !== null) {
        return;
      }
      const reason = signal?.reason;
      abortError = reason instanceof Error ? new Error(reason.message) : new Error('Task worker execution was aborted.');
      abortError.name = reason instanceof Error ? reason.name : 'AbortError';
      if (child.connected) {
        const abortRequest: TaskWorkerAbortRequest = {
          type: 'abort_task',
          error: { name: abortError.name, message: abortError.message },
        };
        child.send(abortRequest, () => undefined);
      }
      const cleanupTimeMs = reason instanceof WorkerShutdownError || reason instanceof WorkerLeaseLostError
        ? 1_000
        : killedTaskCleanupTimeMs;
      startTreeTermination(cleanupTimeMs, childClosed ? 0 : cleanupTimeMs);
      finish();
    };
    child.on('message', (message: unknown) => {
      if (settled || failureError !== null) {
        return;
      }
      if (!isTaskWorkerIpcMessage(message)) {
        fail(new Error('Task worker sent an invalid IPC message.'));
        return;
      }
      if (message.type === 'runtime_request') {
        respondToRuntimeRequest(message.requestId, message.request);
        return;
      }
      taskReply = message.reply;
      finish();
    });
    child.once('error', (error) => fail(error));
    child.once('close', (code, signal) => {
      childClosed = true;
      // IPC messages can still be delivered after exit and before close.
      if (failureError === null && abortError === null && taskReply === null) {
        failureError = new Error(
          `Task worker exited before replying (code ${code ?? 'unknown'}, signal ${signal ?? 'none'}).`,
        );
      }
      if (failureError !== null || abortError !== null) {
        if (!terminationPending) {
          startTreeTermination(killedTaskCleanupTimeMs);
        } else if (sigtermTimer !== undefined) {
          clearTimeout(sigtermTimer);
          sendTreeTerminationSignal(terminationCleanupTimeMs);
        }
      }
      if (!terminationPending) cleanup();
      finish();
    });
    if (signal?.aborted) {
      handleAbort();
      return;
    }
    signal?.addEventListener('abort', handleAbort, { once: true });
    child.send(request, (error) => {
      if (error !== null) {
        fail(error);
      }
    });
  });
}

function signalTaskWorkerTree(child: ChildProcess, signal: NodeJS.Signals, force = false): void {
  const pid = child.pid;
  if (pid === undefined) {
    child.kill(signal);
    return;
  }
  if (process.platform !== 'win32') {
    try {
      process.kill(-pid, signal);
    } catch {
      child.kill(signal);
    }
    return;
  }

  execFile('taskkill', ['/PID', String(pid), '/T', ...(force ? ['/F'] : [])], { windowsHide: true }, (error) => {
    if (error !== null) {
      child.kill(signal);
    }
  });
}

function hasTaskWorkerProcessGroup(child: ChildProcess): boolean {
  const pid = child.pid;
  if (pid === undefined) {
    return false;
  }
  try {
    process.kill(-pid, 0);
    return true;
  } catch (error) {
    return typeof error === 'object' && error !== null && 'code' in error && error.code === 'EPERM';
  }
}

function isTaskWorkerIpcMessage(message: unknown): message is TaskWorkerIpcMessage {
  if (typeof message !== 'object' || message === null || !('type' in message)) {
    return false;
  }
  if (message.type === 'task_reply') {
    return 'reply' in message && typeof message.reply === 'object' && message.reply !== null;
  }
  if (message.type !== 'runtime_request' || !('requestId' in message) || typeof message.requestId !== 'string' ||
      !('request' in message) || typeof message.request !== 'object' || message.request === null) {
    return false;
  }
  const runtimeRequest = message.request;
  if (!('operation' in runtimeRequest)) {
    return false;
  }
  switch (runtimeRequest.operation) {
    case 'rendered_fields': return 'fields' in runtimeRequest && isRenderedFields(runtimeRequest.fields);
    case 'xcom_pull': return 'taskId' in runtimeRequest && typeof runtimeRequest.taskId === 'string' &&
      'key' in runtimeRequest && typeof runtimeRequest.key === 'string';
    case 'xcom_push': return 'key' in runtimeRequest && typeof runtimeRequest.key === 'string' &&
      'value' in runtimeRequest;
    case 'xcom_get': return 'request' in runtimeRequest && isTaskClientGetXComRequest(runtimeRequest.request);
    case 'xcom_set': return 'request' in runtimeRequest && isTaskClientSetXComRequest(runtimeRequest.request);
    case 'variable_get':
    case 'variable_delete': return 'key' in runtimeRequest && typeof runtimeRequest.key === 'string';
    case 'variable_set': return 'key' in runtimeRequest && typeof runtimeRequest.key === 'string' &&
      'value' in runtimeRequest && typeof runtimeRequest.value === 'string' &&
      (!('description' in runtimeRequest) || typeof runtimeRequest.description === 'string' || runtimeRequest.description === null);
    case 'connection_get': return 'connId' in runtimeRequest && typeof runtimeRequest.connId === 'string';
    case 'external_task_states': {
      if (!('query' in runtimeRequest)) return false;
      try {
        normalizeExternalTaskStateQuery(runtimeRequest.query);
        return true;
      } catch {
        return false;
      }
    }
    case 'trigger_dag_run':
    case 'dag_run_state': {
      try {
        if (runtimeRequest.operation === 'trigger_dag_run') {
          if (!('request' in runtimeRequest)) return false;
          normalizeTriggerDagRunRequest(runtimeRequest.request);
        } else {
          if (!('identity' in runtimeRequest)) return false;
          normalizeDagRunIdentity(runtimeRequest.identity);
        }
        return true;
      } catch {
        return false;
      }
    }
    case 'task_state_get':
    case 'task_state_has':
    case 'task_state_delete': return 'key' in runtimeRequest && typeof runtimeRequest.key === 'string';
    case 'task_state_clear': return true;
    case 'task_state_set': return 'key' in runtimeRequest && typeof runtimeRequest.key === 'string' &&
      'value' in runtimeRequest && 'expiresAt' in runtimeRequest &&
      (runtimeRequest.expiresAt === null || typeof runtimeRequest.expiresAt === 'string');
    case 'asset_state_get':
    case 'asset_state_has':
    case 'asset_state_delete':
      return 'key' in runtimeRequest && typeof runtimeRequest.key === 'string' &&
        'asset' in runtimeRequest && isAssetStateIdentifier(runtimeRequest.asset);
    case 'asset_state_set':
      return 'key' in runtimeRequest && typeof runtimeRequest.key === 'string' && 'value' in runtimeRequest &&
        'asset' in runtimeRequest && isAssetStateIdentifier(runtimeRequest.asset);
    case 'asset_state_clear': return 'asset' in runtimeRequest && isAssetStateIdentifier(runtimeRequest.asset);
    default: return false;
  }
}

function isAssetStateIdentifier(value: unknown): boolean {
  return typeof value === 'object' && value !== null && 'kind' in value &&
    (value.kind === 'name' || value.kind === 'uri') && 'value' in value && typeof value.value === 'string';
}

function isTaskClientGetXComRequest(value: unknown): value is import('../task-client.js').TaskClientGetXComRequest {
  return typeof value === 'object' && value !== null &&
    'key' in value && typeof value.key === 'string' &&
    'dagId' in value && typeof value.dagId === 'string' &&
    'runId' in value && typeof value.runId === 'string' &&
    'taskId' in value && typeof value.taskId === 'string' &&
    'mapIndex' in value && (value.mapIndex === null || (typeof value.mapIndex === 'number' && Number.isSafeInteger(value.mapIndex))) &&
    'includePriorDates' in value && typeof value.includePriorDates === 'boolean';
}

function isTaskClientSetXComRequest(value: unknown): value is import('../task-client.js').TaskClientSetXComRequest {
  return typeof value === 'object' && value !== null &&
    'key' in value && typeof value.key === 'string' &&
    'dagId' in value && typeof value.dagId === 'string' &&
    'runId' in value && typeof value.runId === 'string' &&
    'taskId' in value && typeof value.taskId === 'string' &&
    'mapIndex' in value && typeof value.mapIndex === 'number' && Number.isSafeInteger(value.mapIndex) &&
    'value' in value;
}

function sendRuntimeResponse(
  child: ChildProcess,
  response: TaskWorkerIpcResponse,
  fail: (error: Error) => void,
  isSettled: () => boolean,
): void {
  if (isSettled() || !child.connected) {
    return;
  }
  child.send(response, (error) => {
    if (error !== null) {
      fail(error);
    }
  });
}

function createTaskWorkerEnvironment(providerConfigPath: string | undefined): NodeJS.ProcessEnv {
  const environment = { ...process.env };
  if (providerConfigPath !== undefined) {
    environment.AIRFLOW_TS_PROVIDER_CONFIG = providerConfigPath;
  }
  delete environment.AIRFLOW_TS_API_TOKEN;
  delete environment.AIRFLOW_TS_EXECUTION_API_TOKEN;
  delete environment.AIRFLOW_TS_EXECUTION_API_SIGNING_KEY;
  delete environment.AIRFLOW_TS_DATABASE_URL;
  delete environment.AIRFLOW__DATABASE__SQL_ALCHEMY_CONN;
  return environment;
}

