import { randomUUID } from 'node:crypto';
import { loadAirflowPluginsFromConfig } from '../airflow-plugin.js';
import { createTaskContext, runWithTaskContext } from '../context.js';
import type { TaskContextOptions, TaskXComRuntime, TaskXComRuntimeEntry } from '../context.js';
import { taskDagRuntime } from '../task-dag-runtime.js';
import { getConnectionFromEnvironment } from '../task-client.js';
import type {
  TaskClientGetXComRequest,
  TaskClientRuntime,
  TaskClientSetXComRequest,
  TaskClientStateStoreRead,
} from '../task-client.js';
import { DagDirectorySource } from '../dag-directory.js';
import { renderTaskMapIndexTemplate } from '../templates.js';
import type { TaskCallback } from '../callbacks.js';
import type { Task } from '../task.js';
import { hydrateRetryDecision, serializeRetryDecision } from '../retry-policy.js';
import type {
  TaskWorkerContextChanges,
  TaskWorkerReply,
  TaskCallbackWorkerRequest,
  TaskWorkerExecutionRequest,
  TaskWorkerAbortRequest,
  TaskRuntimeApiRequest,
  TaskWorkerIpcResponse,
} from './task-runner.js';
import {
  collectTaskWorkerContextChanges,
  hydrateTaskWorkerError,
  serializeTaskWorkerError,
  serializeTaskWorkerResult,
} from './task-runner.js';

const taskAbortController = new AbortController();
let executionFinished = false;

process.once('message', (message: TaskWorkerExecutionRequest | TaskWorkerAbortRequest) => {
  if (isTaskWorkerAbortRequest(message)) {
    abortTaskWorker(message);
    return;
  }
  void handleRequest(message);
});

const pendingRuntimeRequests = new Map<string, {
  readonly resolve: (value: unknown) => void;
  readonly reject: (error: Error) => void;
}>();

process.on('message', (message: unknown) => {
  if (isTaskWorkerAbortRequest(message)) {
    abortTaskWorker(message);
    return;
  }
  if (!isRuntimeResponse(message)) {
    return;
  }
  const pending = pendingRuntimeRequests.get(message.requestId);
  if (pending === undefined) {
    return;
  }
  pendingRuntimeRequests.delete(message.requestId);
  if (message.ok) {
    pending.resolve(message.value);
  } else {
    const error = new Error(message.error.message);
    error.name = message.error.name;
    pending.reject(error);
  }
});

process.once('disconnect', () => {
  if (!executionFinished) {
    taskAbortController.abort(new Error('Task worker parent disconnected.'));
    setTimeout(() => process.exit(1), 2_000).unref();
  }
  for (const pending of pendingRuntimeRequests.values()) {
    pending.reject(new Error('Task runtime API connection closed.'));
  }
  pendingRuntimeRequests.clear();
});

async function handleRequest(request: TaskWorkerExecutionRequest): Promise<void> {
  let changes: TaskWorkerContextChanges = {
    xcomEntries: [],
    templateVariables: [],
    outletEventExtras: [],
    outletAliasEvents: [],
    outletPartitionEvents: [],
  };
  let reply: TaskWorkerReply;
  try {
    await loadAirflowPluginsFromConfig();
    const source = new DagDirectorySource({
      rootDir: request.source.sourceRoot,
      bundleName: request.source.bundleName,
      bundleCacheDir: request.source.bundleCacheDir,
    });
    const snapshot = await source.loadMaterializedVersion(
      request.source.bundleName,
      request.source.bundleVersion,
      request.type === 'deadline_callback' || request.type === 'async_deadline_callback'
        ? { dagId: request.dagId, taskId: null }
        : { dagId: request.dagId, taskId: request.taskId },
    );
    const dag = snapshot.dags.find((loaded) => loaded.dag.dagId === request.dagId)?.dag;
    if (dag === undefined) {
      throw new Error(`DAG "${request.dagId}" was not found in its pinned bundle.`);
    }
    if (request.type === 'deadline_callback' || request.type === 'async_deadline_callback') {
      const alert = dag.deadline.find((candidate) => candidate.name === request.deadlineName);
      const callbackKind = request.type === 'deadline_callback' ? 'sync' : 'async';
      if (alert === undefined || alert.callback.kind !== callbackKind) {
        throw new Error(`Deadline callback "${request.deadlineName}" was not found in DAG "${request.dagId}".`);
      }
      await alert.callback.callback({ ...alert.callback.kwargs, context: request.context });
      reply = { ok: true, result: serializeTaskWorkerResult(undefined), changes };
    } else {
      const task = dag.tasks.find((candidate) => candidate.taskId === request.taskId);
      if (task === undefined) {
        throw new Error(`Task "${request.taskId}" was not found in DAG "${request.dagId}".`);
      }

      if (request.type === 'render_map_index') {
        const contextOptions: TaskContextOptions = {
          ...request.context,
          taskDagRuntime: taskDagRuntime(dag, task.taskId),
          signal: taskAbortController.signal,
          xcomValues: new Map(request.context.xcomValues),
          mappedTaskLengths: new Map(request.context.mappedTaskLengths),
          ...(request.xcomRuntimeEnabled ? { xcomRuntime: createTaskXComRuntime() } : {}),
          ...(request.taskClientRuntimeEnabled ? { taskClientRuntime: createTaskClientRuntime() } : {}),
          outlets: task.outlets,
          outletEventExtras: new Map(),
          outletAliasEvents: new Map(),
          outletPartitionEvents: new Map(),
        };
        try {
          const context = createTaskContext(contextOptions);
          const rendered = await runWithTaskContext(context, () =>
            renderTaskMapIndexTemplate(task, context, request.arguments_),
          );
          changes = collectTaskWorkerContextChanges(contextOptions);
          reply = { ok: true, result: serializeTaskWorkerResult(rendered), changes };
        } catch (error) {
          changes = collectTaskWorkerContextChanges(contextOptions);
          reply = { ok: false, error: serializeTaskWorkerError(error), changes };
        }
      } else if (request.type === 'retry_policy') {
        const contextOptions: TaskContextOptions = {
          ...request.context,
          taskDagRuntime: taskDagRuntime(dag, task.taskId),
          signal: taskAbortController.signal,
          xcomValues: new Map(request.context.xcomValues),
          mappedTaskLengths: new Map(request.context.mappedTaskLengths),
          ...(request.xcomRuntimeEnabled ? { xcomRuntime: createTaskXComRuntime() } : {}),
          ...(request.taskClientRuntimeEnabled ? { taskClientRuntime: createTaskClientRuntime() } : {}),
          outlets: task.outlets,
          outletEventExtras: new Map(),
          outletAliasEvents: new Map(),
          outletPartitionEvents: new Map(),
        };
        try {
          if (task.retryPolicy === null) {
            throw new Error(`Retry policy for task "${request.dagId}.${request.taskId}" was not found in its pinned bundle.`);
          }
          const context = createTaskContext(contextOptions);
          const decision = await runWithTaskContext(context, async () => {
            const result = await task.retryPolicy!.evaluate(
              hydrateTaskWorkerError(request.error),
              request.tryNumber,
              request.maxTries,
              context,
            );
            return serializeRetryDecision(hydrateRetryDecision(result));
          });
          changes = collectTaskWorkerContextChanges(contextOptions);
          reply = { ok: true, result: serializeTaskWorkerResult(decision), changes };
        } catch (error) {
          changes = collectTaskWorkerContextChanges(contextOptions);
          reply = { ok: false, error: serializeTaskWorkerError(error), changes };
        }
      } else if (request.type === 'task_callback' || request.type === 'dag_callback') {
        const contextOptions: TaskContextOptions = {
          ...request.context,
          taskDagRuntime: taskDagRuntime(dag, task.taskId),
          signal: taskAbortController.signal,
          xcomValues: new Map(request.context.xcomValues),
          mappedTaskLengths: new Map(request.context.mappedTaskLengths),
          ...(request.xcomRuntimeEnabled ? { xcomRuntime: createTaskXComRuntime() } : {}),
          ...(request.taskClientRuntimeEnabled ? { taskClientRuntime: createTaskClientRuntime() } : {}),
          outlets: task.outlets,
          outletEventExtras: new Map(),
          outletAliasEvents: new Map(),
          outletPartitionEvents: new Map(),
        };
        const context = createTaskContext(contextOptions);
        const callbacks = request.type === 'task_callback'
          ? getTaskCallbacks(task, request.callbackType)
          : request.callbackType === 'success'
            ? dag.onSuccessCallbacks
            : dag.onFailureCallbacks;
        const callbackName = request.type === 'dag_callback'
          ? `DAG on_${request.callbackType}_callback`
          : `on_${request.callbackType}_callback`;
        await runWithTaskContext(context, async () => {
          for (const callback of callbacks) {
            try {
              await callback(context);
            } catch (error) {
              const details = error instanceof Error ? error.stack ?? error.message : String(error);
              console.error(`${callbackName} failed for ${request.dagId}.${request.taskId}: ${details}\n`);
            }
          }
        });
        changes = collectTaskWorkerContextChanges(contextOptions);
        reply = { ok: true, result: serializeTaskWorkerResult(undefined), changes };
      } else {
        const contextOptions: TaskContextOptions = {
          ...request.context,
          taskDagRuntime: taskDagRuntime(dag, task.taskId),
          ...(request.renderedFieldsEnabled ? {
            onRenderedFields: async (fields: Readonly<Record<string, unknown>>) => {
              await requestRuntimeApi({ operation: 'rendered_fields', fields });
            },
          } : {}),
          signal: taskAbortController.signal,
          xcomValues: new Map(request.context.xcomValues),
          mappedTaskLengths: new Map(request.context.mappedTaskLengths),
          ...(request.xcomRuntimeEnabled ? { xcomRuntime: createTaskXComRuntime() } : {}),
          ...(request.taskClientRuntimeEnabled ? { taskClientRuntime: createTaskClientRuntime() } : {}),
          outlets: task.outlets,
          outletEventExtras: new Map(),
          outletAliasEvents: new Map(),
          outletPartitionEvents: new Map(),
        };
        const context = createTaskContext(contextOptions);
        try {
          const result = await runWithTaskContext(
            context,
            () => task.invokeWithArguments(context, request.arguments_),
          );
          changes = collectTaskWorkerContextChanges(contextOptions);
          reply = { ok: true, result: serializeTaskWorkerResult(result), changes };
        } catch (error) {
          changes = collectTaskWorkerContextChanges(contextOptions);
          reply = { ok: false, error: serializeTaskWorkerError(error), changes };
        }
      }
    }
  } catch (error) {
    reply = { ok: false, error: serializeTaskWorkerError(error), changes };
  }
  executionFinished = true;
  sendReply(reply);
}

function getTaskCallbacks(
  task: Task<unknown>,
  callbackType: TaskCallbackWorkerRequest['callbackType'],
): readonly TaskCallback[] {
  switch (callbackType) {
    case 'execute': return task.onExecuteCallbacks;
    case 'success': return task.onSuccessCallbacks;
    case 'failure': return task.onFailureCallbacks;
    case 'retry': return task.onRetryCallbacks;
    case 'skipped': return task.onSkippedCallbacks;
  }
}

function sendReply(reply: TaskWorkerReply): void {
  if (process.send === undefined || !process.connected) {
    process.exitCode = 1;
    return;
  }
  process.send({ type: 'task_reply', reply }, (error) => {
    if (error !== null) {
      process.exitCode = 1;
    }
    if (process.connected) process.disconnect();
  });
}

function createTaskXComRuntime(): TaskXComRuntime {
  return {
    async pull(
      taskId: string,
      key: string,
      regionId?: string | null,
      regionIndex?: number | null,
    ): Promise<readonly TaskXComRuntimeEntry[]> {
      return await requestRuntimeApi({
        operation: 'xcom_pull',
        taskId,
        key,
        ...(regionId === undefined ? {} : { regionId }),
        ...(regionIndex === undefined ? {} : { regionIndex }),
      }) as readonly TaskXComRuntimeEntry[];
    },
    async push(key: string, value: unknown): Promise<void> {
      await requestRuntimeApi({ operation: 'xcom_push', key, value });
    },
  };
}

function createTaskClientRuntime(): TaskClientRuntime {
  return {
    async getVariable(key: string): Promise<string | null> {
      return await requestRuntimeApi({ operation: 'variable_get', key }) as string | null;
    },
    async setVariable(key: string, value: string, description?: string | null): Promise<void> {
      await requestRuntimeApi({
        operation: 'variable_set',
        key,
        value,
        ...(description === undefined ? {} : { description }),
      });
    },
    async deleteVariable(key: string): Promise<void> {
      await requestRuntimeApi({ operation: 'variable_delete', key });
    },
    async getConnection(connId: string) {
      const environmentConnection = getConnectionFromEnvironment(connId);
      if (environmentConnection !== null) {
        return environmentConnection;
      }
      return await requestRuntimeApi({ operation: 'connection_get', connId }) as Awaited<ReturnType<TaskClientRuntime['getConnection']>>;
    },
    async getExternalTaskStates(query) {
      return await requestRuntimeApi({ operation: 'external_task_states', query }) as
        Awaited<ReturnType<NonNullable<TaskClientRuntime['getExternalTaskStates']>>>;
    },
    async triggerDagRun(request) {
      return await requestRuntimeApi({ operation: 'trigger_dag_run', request }) as
        Awaited<ReturnType<NonNullable<TaskClientRuntime['triggerDagRun']>>>;
    },
    async getDagRunState(identity) {
      return await requestRuntimeApi({ operation: 'dag_run_state', identity }) as
        Awaited<ReturnType<NonNullable<TaskClientRuntime['getDagRunState']>>>;
    },
    async getXCom(request: TaskClientGetXComRequest): Promise<unknown | null> {
      return await requestRuntimeApi({ operation: 'xcom_get', request }) as unknown | null;
    },
    async setXCom(request: TaskClientSetXComRequest): Promise<void> {
      await requestRuntimeApi({ operation: 'xcom_set', request });
    },
    async getTaskStateStoreValue(_scope, key: string): Promise<TaskClientStateStoreRead> {
      return await requestRuntimeApi({ operation: 'task_state_get', key }) as TaskClientStateStoreRead;
    },
    async hasTaskStateStoreValue(_scope, key: string): Promise<boolean> {
      return await requestRuntimeApi({ operation: 'task_state_has', key }) as boolean;
    },
    async setTaskStateStoreValue(_scope, key: string, value: unknown, expiresAt: string | null | 'default'): Promise<void> {
      await requestRuntimeApi({ operation: 'task_state_set', key, value, expiresAt });
    },
    async deleteTaskStateStoreValue(_scope, key: string): Promise<void> {
      await requestRuntimeApi({ operation: 'task_state_delete', key });
    },
    async clearTaskStateStore(_scope): Promise<void> {
      await requestRuntimeApi({ operation: 'task_state_clear' });
    },
    async getAssetStateStoreValue(_scope, asset, key: string): Promise<TaskClientStateStoreRead> {
      return await requestRuntimeApi({ operation: 'asset_state_get', asset, key }) as TaskClientStateStoreRead;
    },
    async hasAssetStateStoreValue(_scope, asset, key: string): Promise<boolean> {
      return await requestRuntimeApi({ operation: 'asset_state_has', asset, key }) as boolean;
    },
    async setAssetStateStoreValue(_scope, asset, key: string, value: unknown): Promise<void> {
      await requestRuntimeApi({ operation: 'asset_state_set', asset, key, value });
    },
    async deleteAssetStateStoreValue(_scope, asset, key: string): Promise<void> {
      await requestRuntimeApi({ operation: 'asset_state_delete', asset, key });
    },
    async clearAssetStateStore(_scope, asset): Promise<void> {
      await requestRuntimeApi({ operation: 'asset_state_clear', asset });
    },
  };
}

function requestRuntimeApi(request: TaskRuntimeApiRequest): Promise<unknown> {
  if (process.send === undefined || !process.connected) {
    return Promise.reject(new Error('Task runtime API connection is unavailable.'));
  }
  const requestId = randomUUID();
  return new Promise((resolveRequest, rejectRequest) => {
    pendingRuntimeRequests.set(requestId, { resolve: resolveRequest, reject: rejectRequest });
    process.send!({ type: 'runtime_request', requestId, request }, (error) => {
      if (error === null) {
        return;
      }
      pendingRuntimeRequests.delete(requestId);
      rejectRequest(error);
    });
  });
}

function isRuntimeResponse(message: unknown): message is TaskWorkerIpcResponse {
  if (typeof message !== 'object' || message === null || !('type' in message) ||
      message.type !== 'runtime_response' || !('requestId' in message) || typeof message.requestId !== 'string' ||
      !('ok' in message) || typeof message.ok !== 'boolean') {
    return false;
  }
  return message.ok
    ? 'value' in message
    : 'error' in message && typeof message.error === 'object' && message.error !== null &&
      'name' in message.error && typeof message.error.name === 'string' &&
      'message' in message.error && typeof message.error.message === 'string';
}

function isTaskWorkerAbortRequest(message: unknown): message is TaskWorkerAbortRequest {
  return typeof message === 'object' && message !== null &&
    'type' in message && message.type === 'abort_task' &&
    'error' in message && typeof message.error === 'object' && message.error !== null &&
    'name' in message.error && typeof message.error.name === 'string' &&
    'message' in message.error && typeof message.error.message === 'string';
}

function abortTaskWorker(request: TaskWorkerAbortRequest): void {
  if (taskAbortController.signal.aborted) {
    return;
  }
  const error = new Error(request.error.message);
  error.name = request.error.name;
  taskAbortController.abort(error);
}
