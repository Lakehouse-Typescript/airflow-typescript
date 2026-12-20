import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { performance } from 'node:perf_hooks';
import type {
  AssetWatcherRecord,
  DagRunDeadlineRecord,
  MetadataStore,
  TaskTriggerRecord,
} from './storage/metadata-store.js';
import type { TaskFailure } from './types.js';
import { getDagRunDefinitionVersionId } from './dag-run-types.js';
import { createDeadlineRunContext } from './deadlines.js';
import { DeadlinePoller } from './deadline-polling.js';
import type {
  AsyncCallback,
  DeadlineCallbackFunction,
  DeadlineCallbackInvocation,
  DeadlineRunContext,
} from './deadlines.js';
import type { AssetStateStoreAccessor } from './types.js';
import { defaultTriggerRegistry } from './triggers.js';
import './hitl-trigger.js';
import './external-task-trigger.js';
import './trigger-dag-run-trigger.js';
import type { TriggerRegistry } from './triggers.js';
import type { EventTriggerContext } from './triggers.js';
import { AssetTriggerEvent } from './triggers.js';
import type { EventTriggerValue, JsonValue } from './triggers.js';
import { dagTeamMetricAttributes, noopMetricRecorder, teamMetricAttributes, withMetricAttributes } from './metrics.js';
import { waitForAbortable } from './abort.js';
import type { MetricRecorder } from './metrics.js';
import { ConnectionNotFoundError, getConnectionFromEnvironment } from './task-client.js';
import { createPinnedDeadlineResolver } from './deadline-callback-resolver.js';
import { normalizeDeadlineCallbackQueues } from './deadline-callback-queues.js';
import { getAirflowConfigBoolean } from './config.js';
import { validateTeamName } from './team-ownership.js';
import { normalizeTriggerQueues } from './trigger-queues.js';

export interface TriggererServiceOptions {
  readonly metadataStore: MetadataStore;
  readonly teamName?: string;
  readonly allTeams?: boolean;
  readonly queues?: readonly string[];
  readonly triggerRegistry?: TriggerRegistry;
  readonly maxConcurrency?: number;
  readonly pollIntervalMs?: number;
  readonly leaseDurationMs?: number;
  readonly pollTriggers?: boolean;
  readonly pollAsyncDeadlineCallbacks?: boolean;
  readonly bundleCacheDir?: string;
  readonly providerConfigPath?: string;
  readonly deadlineCallbackQueues?: Readonly<Record<string, AsyncDeadlineCallbackQueueRunner>>;
  readonly metrics?: MetricRecorder;
  readonly onError?: (error: unknown, triggerId?: string) => void;
}

export type AsyncDeadlineCallbackQueueRunner = (
  callback: DeadlineCallbackFunction,
  invocation: DeadlineCallbackInvocation,
  signal: AbortSignal,
) => Promise<void>;

export interface AsyncDeadlineCallbackExecution {
  readonly deadline: DagRunDeadlineRecord;
  readonly callback: Pick<AsyncCallback, 'queue' | 'kwargs'> & Partial<Pick<AsyncCallback, 'callback'>>;
  readonly context: DeadlineRunContext;
  readonly callbackRunner?: (
    invocation: DeadlineCallbackInvocation,
    signal: AbortSignal,
  ) => Promise<void>;
  readonly runnerWaitsForCancellation?: boolean;
}

interface ActiveTrigger {
  readonly controller: AbortController;
  readonly promise: Promise<void>;
}

const maximumTimerDurationMs = 2_147_483_647;

export class TriggererService {
  readonly metadataStore: MetadataStore;
  readonly triggerRegistry: TriggerRegistry;
  readonly maxConcurrency: number;
  readonly pollIntervalMs: number;
  readonly leaseDurationMs: number;
  readonly pollTriggers: boolean;
  readonly queues: readonly string[] | undefined;
  readonly metrics: MetricRecorder;
  readonly #owner = randomUUID();
  readonly #active = new Map<string, ActiveTrigger>();
  readonly #claiming = new Set<string>();
  readonly #operations = new Set<Promise<unknown>>();
  readonly #deadlineCallbackQueues: ReadonlyMap<string, AsyncDeadlineCallbackQueueRunner>;
  readonly #deadlinePoller: DeadlinePoller;
  readonly #teamScope: string | null | undefined;
  #initialization: Promise<void> | undefined;
  readonly #resolveAsyncDeadline: ((deadline: DagRunDeadlineRecord) => Promise<AsyncDeadlineCallbackExecution | null>) | undefined;
  readonly #onError: (error: unknown, triggerId?: string) => void;
  #loop: Promise<void> | null = null;
  #loopWakeup = new AbortController();
  #stopRequested = false;
  #tickRunning = false;

  constructor(options: TriggererServiceOptions) {
    if (options.pollAsyncDeadlineCallbacks !== undefined && typeof options.pollAsyncDeadlineCallbacks !== 'boolean') {
      throw new TypeError('Triggerer pollAsyncDeadlineCallbacks must be a boolean.');
    }
    this.metadataStore = options.metadataStore;
    this.queues = normalizeTriggerQueues(options.queues);
    const multiTeam = getAirflowConfigBoolean('core', 'multi_team') === true;
    if (options.allTeams !== undefined && typeof options.allTeams !== 'boolean') {
      throw new TypeError('Triggerer allTeams must be a boolean.');
    }
    if (options.teamName !== undefined) {
      validateTeamName(options.teamName);
      if (!multiTeam) throw new TypeError('A team triggerer requires core.multi_team.');
      if (options.allTeams) throw new TypeError('Choose a team or all teams for the triggerer.');
    }
    this.#teamScope = !multiTeam || options.allTeams ? undefined : options.teamName ?? null;
    this.#deadlinePoller = new DeadlinePoller(this.metadataStore, 'async', this.#teamScope);
    this.triggerRegistry = options.triggerRegistry ?? defaultTriggerRegistry;
    this.maxConcurrency = options.maxConcurrency ?? 100;
    this.pollIntervalMs = options.pollIntervalMs ?? 1000;
    this.leaseDurationMs = options.leaseDurationMs ?? 30_000;
    this.pollTriggers = options.pollTriggers ?? true;
    this.#resolveAsyncDeadline = options.pollAsyncDeadlineCallbacks === false
      ? undefined : createPinnedDeadlineResolver(options);
    this.metrics = withMetricAttributes(options.metrics ?? noopMetricRecorder, teamMetricAttributes(this.#teamScope));
    this.#onError = options.onError ?? reportTriggererError;
    this.#deadlineCallbackQueues = new Map(Object.entries(normalizeDeadlineCallbackQueues(options.deadlineCallbackQueues)));
    if (!Number.isSafeInteger(this.maxConcurrency) || this.maxConcurrency < 1) {
      throw new RangeError('Triggerer maxConcurrency must be a positive safe integer.');
    }
    if (!Number.isSafeInteger(this.pollIntervalMs) || this.pollIntervalMs < 10 || this.pollIntervalMs > 60_000) {
      throw new RangeError('Triggerer pollIntervalMs must be an integer from 10 through 60000.');
    }
    if (!Number.isSafeInteger(this.leaseDurationMs) || this.leaseDurationMs < 1000) {
      throw new RangeError('Triggerer leaseDurationMs must be at least 1000 milliseconds.');
    }
    if (typeof this.pollTriggers !== 'boolean') throw new TypeError('Triggerer pollTriggers must be a boolean.');
  }

  get isRunning(): boolean {
    return this.#loop !== null;
  }

  get availableCapacity(): number {
    return Math.max(0, this.maxConcurrency - this.#active.size - this.#claiming.size);
  }

  async #metricsForDag(dagId: string): Promise<MetricRecorder> {
    return this.#teamScope === undefined
      ? withMetricAttributes(this.metrics, await dagTeamMetricAttributes(this.metadataStore, dagId))
      : this.metrics;
  }

  initialize(): Promise<void> {
    return this.#initialization ??= (async () => {
      if (typeof this.#teamScope === 'string' && !(await this.metadataStore.listTeams()).includes(this.#teamScope)) {
        throw new TypeError(`Team "${this.#teamScope}" does not exist.`);
      }
    })();
  }

  dispatchDeadlineCallback(execution: AsyncDeadlineCallbackExecution, now = new Date()): Promise<boolean> {
    return this.#trackOperation(this.#dispatchDeadlineCallback(execution, now));
  }

  async #dispatchDeadlineCallback(execution: AsyncDeadlineCallbackExecution, now: Date): Promise<boolean> {
    await this.initialize();
    if (this.#stopRequested || this.availableCapacity === 0) {
      return false;
    }
    const activeKey = deadlineActiveKey(execution.deadline);
    if (this.#active.has(activeKey) || this.#claiming.has(activeKey)) {
      return true;
    }
    if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
      throw new TypeError('Deadline callback start time must be a valid Date.');
    }
    const leaseStartedAt = new Date();
    const run = execution.context.dag_run;
    const versionId = run.createdDagVersionId === undefined && run.executionDagVersionId === undefined
      ? undefined : getDagRunDefinitionVersionId(run);
    this.#claiming.add(activeKey);
    try {
      const claimed = await this.metadataStore.claimDagRunDeadline(
        execution.deadline.dagId,
        execution.deadline.runId,
        execution.deadline.name,
        randomUUID(),
        now,
        new Date(leaseStartedAt.getTime() + this.leaseDurationMs),
        leaseStartedAt,
        this.#owner,
        versionId,
        this.#teamScope,
      );
      if (claimed === null) return true;
      if (this.#stopRequested) {
        await this.metadataStore.releaseDagRunDeadline(
          claimed.dagId, claimed.runId, claimed.name, requireLeaseOwner(claimed.leaseOwner),
        );
        return false;
      }
      const claimedExecution = { ...execution, deadline: claimed,
        context: createDeadlineRunContext(execution.context.dag_run, claimed) };
      const controller = new AbortController();
      const promise = this.#executeDeadlineCallback(claimedExecution, controller)
        .catch((error: unknown) => this.#onError(error, activeKey))
        .finally(() => this.#active.delete(activeKey));
      this.#active.set(activeKey, { controller, promise });
      return true;
    } finally {
      this.#claiming.delete(activeKey);
    }
  }

  start(): void {
    if (this.#loop !== null) {
      throw new Error('Triggerer is already running.');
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
    for (const active of this.#active.values()) {
      active.controller.abort();
    }
    await this.#loop;
    await Promise.allSettled([...this.#operations]);
    await Promise.all([...this.#active.values()].map((active) => active.promise));
    await this.metadataStore.stopComponentHeartbeat(this.#owner);
  }

  runOnce(now = new Date()): Promise<void> {
    return this.#trackOperation(this.#runOnce(now));
  }

  #trackOperation<T>(operation: Promise<T>): Promise<T> {
    const tracked = operation.finally(() => this.#operations.delete(tracked));
    this.#operations.add(tracked);
    return tracked;
  }

  async #runOnce(now: Date): Promise<void> {
    if (Number.isNaN(now.getTime())) {
      throw new TypeError('Triggerer time must be a valid Date.');
    }
    if (this.#tickRunning || this.#stopRequested) {
      return;
    }
    this.#tickRunning = true;
    const tickStartedAt = performance.now();
    try {
      if (!this.pollTriggers) return;
      await this.initialize();
      await this.metadataStore.heartbeatComponent({
        instanceId: this.#owner,
        component: 'triggerer',
        hostname: hostname(),
        heartbeatAt: new Date(),
      });
      this.metrics.increment('triggerer_heartbeat', 1, { component: 'triggerer' });
      if (this.#resolveAsyncDeadline !== undefined && this.availableCapacity > 0) {
        const deadlines = await this.#deadlinePoller.poll(now, this.availableCapacity, new Date(), undefined, true);
        for (const deadline of deadlines) {
          if (this.#stopRequested || this.availableCapacity === 0) break;
          const execution = await this.#resolveAsyncDeadline(deadline);
          if (execution !== null && !await this.dispatchDeadlineCallback(execution, now)) break;
        }
      }
      const available = this.availableCapacity;
      if (available < 1) {
        return;
      }
      const pending = await this.metadataStore.listTaskTriggersForExecution(now, available, this.#teamScope, this.queues);
      for (const trigger of pending) {
        if (this.#stopRequested) {
          break;
        }
        if (this.availableCapacity === 0) break;
        const key = 'task:' + trigger.triggerId;
        if (this.#active.has(key) || this.#claiming.has(key)) continue;
        this.#claiming.add(key);
        try {
          const leaseStartedAt = new Date();
          const claimed = await this.metadataStore.claimTaskTriggerForExecution(
            trigger.triggerId, randomUUID(), leaseStartedAt,
            new Date(leaseStartedAt.getTime() + this.leaseDurationMs),
            this.#owner,
            this.#teamScope,
            this.queues,
          );
          if (claimed === null) continue;
          if (this.#stopRequested) {
            await this.metadataStore.releaseTaskTriggerExecution(claimed.triggerId, requireLeaseOwner(claimed.leaseOwner));
            continue;
          }
          this.#startTrigger(claimed);
        } finally {
          this.#claiming.delete(key);
        }
      }
      const watcherSlots = this.availableCapacity;
      if (watcherSlots < 1 || this.#stopRequested || typeof this.#teamScope === 'string') {
        return;
      }
      const watchers = await this.metadataStore.listAssetWatchersForExecution(now, watcherSlots);
      for (const watcher of watchers) {
        if (this.#stopRequested || this.availableCapacity === 0) {
          break;
        }
        const key = 'asset:' + watcher.watcherId;
        if (this.#active.has(key) || this.#claiming.has(key)) continue;
        this.#claiming.add(key);
        try {
          const leaseStartedAt = new Date();
          const claimed = await this.metadataStore.claimAssetWatcherForExecution(
            watcher.watcherId, randomUUID(), leaseStartedAt,
            new Date(leaseStartedAt.getTime() + this.leaseDurationMs),
            this.#owner,
          );
          if (claimed === null) continue;
          if (this.#stopRequested) {
            await this.metadataStore.releaseAssetWatcherExecution(claimed.watcherId, requireLeaseOwner(claimed.leaseOwner));
            continue;
          }
          this.#startAssetWatcher(claimed);
        } finally {
          this.#claiming.delete(key);
        }
      }
    } finally {
      const attributes = { component: 'triggerer' };
      this.metrics.timing('triggerer.loop_duration', performance.now() - tickStartedAt, attributes);
      this.metrics.gauge('triggerer.triggers.running', this.#active.size, attributes);
      this.metrics.gauge('triggerer.capacity_left', this.availableCapacity, attributes);
      this.#tickRunning = false;
    }
  }

  async #runLoop(): Promise<void> {
    while (!this.#stopRequested) {
      try {
        await this.runOnce();
      } catch (error) {
        this.metrics.increment('triggerer.loop_failures', 1, { component: 'triggerer' });
        this.#onError(error);
      }
      if (!this.#stopRequested) {
        await delay(this.pollIntervalMs, this.#loopWakeup.signal);
      }
    }
  }

  #startTrigger(trigger: TaskTriggerRecord): void {
    const controller = new AbortController();
    const promise = this.#executeTrigger(trigger, controller)
      .catch((error: unknown) => this.#onError(error, trigger.triggerId))
      .finally(() => {
        this.#active.delete('task:' + trigger.triggerId);
      });
    this.#active.set('task:' + trigger.triggerId, { controller, promise });
  }

  async #executeTrigger(trigger: TaskTriggerRecord, controller: AbortController): Promise<void> {
    let metrics = this.metrics;
    const owner = requireLeaseOwner(trigger.leaseOwner);
    let leaseLost = false;
    const heartbeat = startTriggerLeaseHeartbeat({
      controller,
      leaseExpiresAt: trigger.leaseExpiresAt,
      leaseDurationMs: this.leaseDurationMs,
      renew: (leaseExpiresAt) => this.metadataStore.renewTaskTriggerLease(
        trigger.triggerId, owner, leaseExpiresAt,
      ),
      onError: (error) => this.#onError(error, trigger.triggerId),
      onLeaseLost: () => { leaseLost = true; },
    });

    try {
      metrics = await this.#metricsForDag(trigger.dagId);
      if (trigger.timeoutAt !== null && trigger.timeoutAt.getTime() <= Date.now()) {
        throw triggerTimeoutError(trigger);
      }
      const registry = this.triggerRegistry.has(trigger.specification.type) ||
          !defaultTriggerRegistry.has(trigger.specification.type)
        ? this.triggerRegistry : defaultTriggerRegistry;
      const runtime = registry.create(trigger.specification, {
        getExternalTaskStates: (query) => this.metadataStore.getExternalTaskStates(query),
        getDagRunState: async (identity) => (await this.metadataStore.getDagRun(identity.dagId, identity.runId))?.state ?? null,
        getConnectionOrThrow: async (connectionId) => {
          const teamName = await this.metadataStore.getDagTeamName(trigger.dagId);
          const connection = getConnectionFromEnvironment(connectionId, process.env, teamName)
            ?? await this.metadataStore.getTaskConnection(connectionId, teamName);
          if (connection === null) throw new ConnectionNotFoundError(connectionId);
          return connection;
        },
      });
      const runPromise = runtime.run(controller.signal, {
        write: (message) => controller.signal.aborted ? Promise.resolve(false)
          : this.metadataStore.writeTaskTriggerLog(trigger.triggerId, owner, message),
      });
      const event = await this.#waitForTrigger(trigger, runPromise, controller);
      if (trigger.timeoutAt !== null && trigger.timeoutAt.getTime() <= Date.now()) {
        throw triggerTimeoutError(trigger);
      }
      if (!controller.signal.aborted) {
        const persisted = await this.metadataStore.fireTaskTrigger(trigger.triggerId, owner, event);
        if (!persisted) {
          leaseLost = true;
          controller.abort();
          return;
        }
        metrics.increment('triggers.succeeded', 1, {
          component: 'triggerer', trigger_type: trigger.specification.type, state: 'success',
        });
      }
    } catch (error) {
      if (this.#stopRequested && !leaseLost) {
        await this.metadataStore.releaseTaskTriggerExecution(trigger.triggerId, owner);
      } else if (error instanceof Error &&
          (error.name === 'TriggerTimeoutError' || error.name === 'TaskExecutionTimeoutError' ||
            (controller.signal.aborted && trigger.timeoutError?.name === error.name))) {
        const failed = await this.metadataStore.failTaskTrigger(trigger.triggerId, owner, toTaskFailure(error));
        if (!failed) return;
        metrics.increment('triggers.failed', 1, {
          component: 'triggerer', trigger_type: trigger.specification.type, state: 'failed',
        });
        this.#onError(error, trigger.triggerId);
      } else if (!leaseLost && !controller.signal.aborted) {
        await this.metadataStore.failTaskTrigger(trigger.triggerId, owner, toTaskFailure(error));
        metrics.increment('triggers.failed', 1, {
          component: 'triggerer', trigger_type: trigger.specification.type, state: 'failed',
        });
        this.#onError(error, trigger.triggerId);
      }
    } finally {
      await heartbeat.stop();
      if (this.#stopRequested && !leaseLost) {
        await this.metadataStore.releaseTaskTriggerExecution(trigger.triggerId, owner);
      }
    }
  }

  async #executeDeadlineCallback(
    execution: AsyncDeadlineCallbackExecution,
    controller: AbortController,
  ): Promise<void> {
    const owner = requireLeaseOwner(execution.deadline.leaseOwner);
    const { deadline, callback, context } = execution;
    let metrics = this.metrics;
    let leaseLost = false;
    const leaseController = new AbortController();
    const heartbeat = startTriggerLeaseHeartbeat({
      controller: leaseController,
      leaseExpiresAt: deadline.leaseExpiresAt,
      leaseDurationMs: this.leaseDurationMs,
      renew: (leaseExpiresAt) => this.metadataStore.renewDagRunDeadlineLease(
        deadline.dagId, deadline.runId, deadline.name, owner, leaseExpiresAt,
      ),
      onError: (error) => this.#onError(
        error, deadline.dagId + '/' + deadline.runId + '/' + deadline.name,
      ),
      onLeaseLost: () => { leaseLost = true; controller.abort(); },
    });
    try {
      metrics = await this.#metricsForDag(deadline.dagId);
      const invocation: DeadlineCallbackInvocation = { ...callback.kwargs, context };
      const queueRunner = this.#deadlineCallbackQueues.get(callback.queue);
      if (callback.queue !== 'default' && queueRunner === undefined) {
        throw new Error(`Async deadline callback queue "${callback.queue}" is not configured.`);
      }
      const pending = new Set<Promise<unknown>>();
      let accepting = true;
      const callbackFunction: DeadlineCallbackFunction = (callbackInvocation) => {
        if (!accepting) throw new Error('The asynchronous deadline callback has finished.');
        controller.signal.throwIfAborted();
        const operation = execution.callbackRunner === undefined
          ? callback.callback?.(callbackInvocation)
          : execution.callbackRunner(callbackInvocation, controller.signal);
        if (execution.callbackRunner === undefined && callback.callback === undefined) {
          throw new Error('The asynchronous deadline callback is not configured.');
        }
        if (execution.runnerWaitsForCancellation) {
          const tracked = Promise.resolve(operation);
          pending.add(tracked);
          void tracked.catch(() => {});
          return tracked;
        }
        return operation;
      };
      try {
        if (queueRunner === undefined) {
          await waitForAbortable(Promise.resolve(callbackFunction(invocation)), controller.signal);
        } else {
          await waitForAbortable(queueRunner(callbackFunction, invocation, controller.signal), controller.signal);
        }
      } finally {
        accepting = false;
        await Promise.allSettled(pending);
      }
      if (!controller.signal.aborted) {
        const finished = await this.metadataStore.finishDagRunDeadline(
          deadline.dagId,
          deadline.runId,
          deadline.name,
          owner,
        );
        if (finished) {
          metrics.increment('deadline_callbacks.succeeded', 1, {
            component: 'triggerer', callback_kind: 'async', queue: callback.queue,
          });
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
        metrics.increment('deadline_callbacks.failed', 1, {
          component: 'triggerer', callback_kind: 'async', queue: callback.queue,
        });
        this.#onError(error, deadline.dagId + '/' + deadline.runId + '/' + deadline.name);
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

  async #waitForTrigger(
    trigger: TaskTriggerRecord,
    runPromise: Promise<JsonValue>,
    controller: AbortController,
  ): Promise<JsonValue> {
    let timedOut = false;
    let abortHandler: (() => void) | null = null;
    const aborted = new Promise<never>((_resolve, reject) => {
      abortHandler = (): void => {
        if (timedOut) {
          return;
        }
        const error = new Error('Trigger execution was stopped.');
        error.name = 'AbortError';
        reject(error);
      };
      if (controller.signal.aborted) {
        abortHandler();
      } else {
        controller.signal.addEventListener('abort', abortHandler, { once: true });
      }
    });
    const timeoutController = trigger.timeoutAt === null ? null : new AbortController();
    const timeoutPromise = trigger.timeoutAt === null || timeoutController === null
      ? null
      : waitUntil(trigger.timeoutAt, timeoutController.signal).then(() => {
          const error = triggerTimeoutError(trigger);
          timedOut = true;
          controller.abort();
          throw error;
        });
    try {
      return await Promise.race(timeoutPromise === null
        ? [runPromise, aborted]
        : [runPromise, aborted, timeoutPromise]);
    } finally {
      if (abortHandler !== null) {
        controller.signal.removeEventListener('abort', abortHandler);
      }
      timeoutController?.abort();
    }
  }

  #startAssetWatcher(watcher: AssetWatcherRecord): void {
    const activeKey = 'asset:' + watcher.watcherId;
    const controller = new AbortController();
    const promise = this.#executeAssetWatcher(watcher, controller)
      .catch((error: unknown) => this.#onError(error, watcher.watcherId))
      .finally(() => {
        this.#active.delete(activeKey);
      });
    this.#active.set(activeKey, { controller, promise });
  }

  async #executeAssetWatcher(watcher: AssetWatcherRecord, controller: AbortController): Promise<void> {
    const owner = requireLeaseOwner(watcher.leaseOwner);
    let leaseLost = false;
    let eventCount = 0;
    let iterator: AsyncIterator<EventTriggerValue> | null = null;
    const heartbeat = startTriggerLeaseHeartbeat({
      controller,
      leaseExpiresAt: watcher.leaseExpiresAt,
      leaseDurationMs: this.leaseDurationMs,
      renew: (leaseExpiresAt) => this.metadataStore.renewAssetWatcherLease(
        watcher.watcherId, owner, leaseExpiresAt,
      ),
      onError: (error) => this.#onError(error, watcher.watcherId),
      onLeaseLost: () => { leaseLost = true; },
    });

    try {
      const registry = this.triggerRegistry.hasEvent(watcher.specification.type) ||
          !defaultTriggerRegistry.hasEvent(watcher.specification.type)
        ? this.triggerRegistry : defaultTriggerRegistry;
      const runtime = registry.createEvent(
        watcher.specification,
        createAssetWatcherTriggerContext(this.metadataStore, watcher, owner),
      );
      const events = runtime.run(controller.signal, {
        write: (message) => controller.signal.aborted ? Promise.resolve(false)
          : this.metadataStore.writeAssetWatcherTriggerLog(watcher.watcherId, owner, message),
      });
      if (typeof events?.[Symbol.asyncIterator] !== 'function') {
        throw new TypeError(
          'Event trigger "' + watcher.specification.type + '" must return an async iterable from run().',
        );
      }
      iterator = events[Symbol.asyncIterator]();
      while (!controller.signal.aborted) {
        const next = await nextWithAbort(iterator, controller.signal);
        if (next === null || next.done) {
          break;
        }
        const event = next.value;
        const payload = event instanceof AssetTriggerEvent ? event.payload : event;
        const partitionKey = event instanceof AssetTriggerEvent ? event.partitionKey : null;
        const persisted = await this.metadataStore.fireAssetWatcherEvent(
          watcher.watcherId,
          owner,
          payload,
          partitionKey,
        );
        if (!persisted) {
          leaseLost = true;
          controller.abort();
          return;
        }
        eventCount += 1;
        this.metrics.increment('asset_watcher.events', 1, {
          component: 'triggerer', trigger_type: watcher.specification.type,
        });
      }
      if (!controller.signal.aborted) {
        if (eventCount === 0) {
          const error = new Error(
            'Event trigger "' + watcher.specification.type + '" completed without emitting an event.',
          );
          const failedAt = new Date();
          await this.metadataStore.failAssetWatcherExecution(
            watcher.watcherId,
            owner,
            toTaskFailure(error),
            failedAt,
            getAssetWatcherRetryAt(watcher.consecutiveFailures, failedAt),
          );
          this.metrics.increment('triggers.failed', 1, {
            component: 'triggerer', trigger_type: watcher.specification.type, state: 'failed',
          });
          this.#onError(error, watcher.watcherId);
        } else {
          const finished = await this.metadataStore.finishAssetWatcherExecution(watcher.watcherId, owner);
          if (finished) {
            this.metrics.increment('triggers.succeeded', 1, {
              component: 'triggerer', trigger_type: watcher.specification.type, state: 'success',
            });
          } else {
            leaseLost = true;
            controller.abort();
          }
        }
      }
    } catch (error) {
      if (this.#stopRequested && !leaseLost) {
        await this.metadataStore.releaseAssetWatcherExecution(watcher.watcherId, owner);
      } else if (!leaseLost && !controller.signal.aborted) {
        const failedAt = new Date();
        await this.metadataStore.failAssetWatcherExecution(
          watcher.watcherId,
          owner,
          toTaskFailure(error),
          failedAt,
          getAssetWatcherRetryAt(watcher.consecutiveFailures, failedAt),
        );
        this.metrics.increment('triggers.failed', 1, {
          component: 'triggerer', trigger_type: watcher.specification.type, state: 'failed',
        });
        this.#onError(error, watcher.watcherId);
      }
    } finally {
      await heartbeat.stop();
      if (controller.signal.aborted && iterator?.return !== undefined) {
        try {
          void Promise.resolve(iterator.return()).catch(() => undefined);
        } catch {
          // The watcher is already being cancelled; the lease is released below.
        }
      }
      if (this.#stopRequested && !leaseLost) {
        await this.metadataStore.releaseAssetWatcherExecution(watcher.watcherId, owner);
      }
    }
  }
}

interface TriggerLeaseHeartbeatOptions {
  readonly controller: AbortController;
  readonly leaseExpiresAt: Date | null;
  readonly leaseDurationMs: number;
  readonly renew: (leaseExpiresAt: Date) => Promise<boolean>;
  readonly onError: (error: unknown) => void;
  readonly onLeaseLost: () => void;
}

interface TriggerLeaseHeartbeat {
  stop(): Promise<void>;
}

function startTriggerLeaseHeartbeat(options: TriggerLeaseHeartbeatOptions): TriggerLeaseHeartbeat {
  const { controller, leaseDurationMs, renew, onError, onLeaseLost } = options;
  const heartbeatIntervalMs = Math.max(250, Math.floor(leaseDurationMs / 3));
  let leaseExpiresAtMs = options.leaseExpiresAt?.getTime() ?? Date.now() + leaseDurationMs;
  let leaseLost = false;
  let active = true;
  let renewalFailed = false;
  let retryDelayMs = 500;
  let timer: NodeJS.Timeout | undefined;
  let deadlineTimer: NodeJS.Timeout | undefined;
  let renewal: Promise<void> | null = null;

  const stopScheduling = (): void => {
    active = false;
    if (timer !== undefined) {
      clearTimeout(timer);
      timer = undefined;
    }
    if (deadlineTimer !== undefined) {
      clearTimeout(deadlineTimer);
      deadlineTimer = undefined;
    }
  };
  const loseLease = (): void => {
    if (leaseLost) return;
    leaseLost = true;
    onLeaseLost();
    controller.abort();
  };
  const scheduleDeadline = (): void => {
    if (!active || controller.signal.aborted) return;
    if (deadlineTimer !== undefined) clearTimeout(deadlineTimer);
    const remainingMs = leaseExpiresAtMs - Date.now();
    deadlineTimer = setTimeout(() => {
      deadlineTimer = undefined;
      if (!active || controller.signal.aborted) return;
      if (leaseExpiresAtMs <= Date.now()) {
        loseLease();
      } else {
        scheduleDeadline();
      }
    }, Math.min(maximumTimerDurationMs, Math.max(1, remainingMs)));
    deadlineTimer.unref?.();
  };
  const schedule = (delayMs: number): void => {
    if (!active || controller.signal.aborted) return;
    timer = setTimeout(() => {
      timer = undefined;
      if (!active || controller.signal.aborted) return;
      const startedAtMs = Date.now();
      const remainingMs = leaseExpiresAtMs - startedAtMs;
      if (remainingMs <= 0) {
        loseLease();
        return;
      }
      const nextLeaseExpiresAtMs = startedAtMs + leaseDurationMs;
      const currentRenewal = Promise.resolve()
        .then(() => renew(new Date(nextLeaseExpiresAtMs)))
        .then((renewed) => {
          if (!renewed) {
            loseLease();
            return;
          }
          leaseExpiresAtMs = nextLeaseExpiresAtMs;
          renewalFailed = false;
          retryDelayMs = 500;
          scheduleDeadline();
        })
        .catch((error: unknown) => {
          try {
            onError(error);
          } catch {
            // Keep lease recovery independent from error reporting.
          }
          if (Date.now() >= leaseExpiresAtMs) {
            loseLease();
            return;
          }
          renewalFailed = true;
          retryDelayMs = Math.min(retryDelayMs * 2, 10_000);
        })
        .finally(() => {
          if (renewal === currentRenewal) renewal = null;
          if (!active || controller.signal.aborted) return;
          const remainingMs = leaseExpiresAtMs - Date.now();
          if (remainingMs <= 0) {
            loseLease();
            return;
          }
          schedule(renewalFailed
            ? Math.min(retryDelayMs, remainingMs)
            : Math.min(heartbeatIntervalMs, remainingMs));
        });
      renewal = currentRenewal;
    }, Math.min(maximumTimerDurationMs, Math.max(1, delayMs)));
    timer.unref?.();
  };
  const onAbort = (): void => stopScheduling();

  if (controller.signal.aborted) {
    stopScheduling();
  } else {
    controller.signal.addEventListener('abort', onAbort, { once: true });
    if (!Number.isFinite(leaseExpiresAtMs) || leaseExpiresAtMs <= Date.now()) {
      loseLease();
    } else {
      scheduleDeadline();
      schedule(Math.min(heartbeatIntervalMs, leaseExpiresAtMs - Date.now()));
    }
  }

  return {
    async stop(): Promise<void> {
      stopScheduling();
      controller.signal.removeEventListener('abort', onAbort);
      await renewal;
    },
  };
}

function requireLeaseOwner(owner: string | null): string {
  if (owner === null) throw new Error('Execution lease owner is missing.');
  return owner;
}

function createAssetWatcherTriggerContext(
  metadataStore: MetadataStore,
  watcher: AssetWatcherRecord,
  owner: string,
): EventTriggerContext {
  const assetStateStore: AssetStateStoreAccessor = Object.freeze({
    async get<T = unknown>(key: string, defaultValue?: T): Promise<T | null> {
      const entry = await metadataStore.getWatcherAssetStateStoreEntry(watcher.watcherId, owner, key);
      return entry === null ? defaultValue ?? null : entry.value as T;
    },
    async has(key: string): Promise<boolean> {
      return await metadataStore.hasWatcherAssetStateStoreEntry(watcher.watcherId, owner, key);
    },
    async set(key: string, value: JsonValue): Promise<void> {
      await metadataStore.setWatcherAssetStateStoreEntry(watcher.watcherId, owner, key, value);
    },
    async delete(key: string): Promise<void> {
      await metadataStore.deleteWatcherAssetStateStoreEntry(watcher.watcherId, owner, key);
    },
    async clear(): Promise<void> {
      await metadataStore.clearWatcherAssetStateStore(watcher.watcherId, owner);
    },
  });
  return Object.freeze({
    asset: Object.freeze({ uri: watcher.asset.uri, name: watcher.asset.name }),
    assetStateStore,
  });
}

function triggerTimeoutError(trigger: TaskTriggerRecord): Error {
  const error = new Error(trigger.timeoutError?.message ?? `Trigger "${trigger.specification.type}" exceeded its timeout.`);
  error.name = trigger.timeoutError?.name ?? 'TriggerTimeoutError';
  return error;
}

function waitUntil(target: Date, signal: AbortSignal): Promise<void> {
  return new Promise((resolveWait, rejectWait) => {
    let timer: NodeJS.Timeout | null = null;
    const cleanup = (): void => {
      if (timer !== null) {
        clearTimeout(timer);
        timer = null;
      }
      signal.removeEventListener('abort', abort);
    };
    const abort = (): void => {
      cleanup();
      const error = new Error('Trigger timeout timer was stopped.');
      error.name = 'AbortError';
      rejectWait(error);
    };
    const schedule = (): void => {
      if (signal.aborted) {
        abort();
        return;
      }
      const remaining = target.getTime() - Date.now();
      if (remaining <= 0) {
        cleanup();
        resolveWait();
        return;
      }
      timer = setTimeout(schedule, Math.min(remaining, maximumTimerDurationMs));
    };
    signal.addEventListener('abort', abort, { once: true });
    schedule();
  });
}

function delay(milliseconds: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolveDelay) => {
    if (signal.aborted) return resolveDelay();
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', finish);
      resolveDelay();
    };
    const timer = setTimeout(finish, milliseconds);
    signal.addEventListener('abort', finish, { once: true });
  });
}

function nextWithAbort<T>(
  iterator: AsyncIterator<T>,
  signal: AbortSignal,
): Promise<IteratorResult<T> | null> {
  if (signal.aborted) {
    return Promise.resolve(null);
  }
  return new Promise((resolveNext, rejectNext) => {
    let settled = false;
    const cleanup = (): void => {
      signal.removeEventListener('abort', abort);
    };
    const abort = (): void => {
      if (settled) {
        return;
      }
      settled = true;
      cleanup();
      resolveNext(null);
    };
    signal.addEventListener('abort', abort, { once: true });
    if (signal.aborted) {
      abort();
    }
    if (settled) {
      return;
    }
    let pendingNext: Promise<IteratorResult<T>>;
    try {
      pendingNext = Promise.resolve(iterator.next());
    } catch (error) {
      settled = true;
      cleanup();
      rejectNext(error);
      return;
    }
    pendingNext.then(
      (result) => {
        if (settled) {
          return;
        }
        settled = true;
        cleanup();
        resolveNext(result);
      },
      (error: unknown) => {
        if (settled) {
          return;
        }
        settled = true;
        cleanup();
        rejectNext(error);
      },
    );
  });
}

function getAssetWatcherRetryAt(consecutiveFailures: number, failedAt: Date): Date {
  const delayMs = Math.min(5 * 60_000, 1000 * 2 ** Math.min(consecutiveFailures, 9));
  return new Date(failedAt.getTime() + delayMs);
}

function toTaskFailure(error: unknown): TaskFailure {
  if (error instanceof Error) {
    return Object.freeze({ name: error.name, message: error.message, stack: error.stack ?? null });
  }
  return Object.freeze({ name: 'Error', message: String(error), stack: null });
}

function deadlineActiveKey(deadline: DagRunDeadlineRecord): string {
  return 'deadline:' + JSON.stringify([deadline.dagId, deadline.runId, deadline.name]);
}

function reportTriggererError(error: unknown, triggerId?: string): void {
  const message = error instanceof Error ? error.message : String(error);
  console.error('Triggerer error' + (triggerId === undefined ? '' : ' (' + triggerId + ')') + ': ' + message);
}
