import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { performance } from 'node:perf_hooks';
import type { DagImportError, DagSource } from './dag-directory.js';
import { addDagSourceConflict, dagSourceLocation, getOwnedDagSourceIds } from './dag-source-publication.js';
import { DagSourceConflictError } from './storage/metadata-store.js';
import type { MetricRecorder } from './metrics.js';
import { noopMetricRecorder, teamMetricAttributes, withMetricAttributes } from './metrics.js';
import { getAirflowConfigBoolean } from './config.js';
import type { MetadataStore } from './storage/metadata-store.js';

export interface DagProcessorServiceOptions {
  readonly dagSource: DagSource;
  readonly metadataStore: MetadataStore;
  readonly pollIntervalMs?: number;
  readonly metrics?: MetricRecorder;
  readonly onError?: (error: unknown) => void;
}

export class DagProcessorService {
  readonly dagSource: DagSource;
  readonly metadataStore: MetadataStore;
  readonly metrics: MetricRecorder;
  readonly pollIntervalMs: number;
  readonly #instanceId = randomUUID();
  readonly #persistedDefinitionVersions = new Map<string, string>();
  readonly #reportedDagOwnershipErrors = new Map<string, string>();
  readonly #onError: (error: unknown) => void;
  #loop: Promise<void> | null = null;
  #stopping: Promise<void> | null = null;
  #stopRequested = false;
  #tickPromise: Promise<void> | null = null;
  #loopWakeup = new AbortController();

  constructor(options: DagProcessorServiceOptions) {
    this.dagSource = options.dagSource;
    this.metadataStore = options.metadataStore;
    this.metrics = options.metrics ?? noopMetricRecorder;
    this.pollIntervalMs = options.pollIntervalMs ?? 1000;
    this.#onError = options.onError ?? reportDagProcessorError;
    if (!Number.isSafeInteger(this.pollIntervalMs) || this.pollIntervalMs < 10 || this.pollIntervalMs > 60_000) {
      throw new RangeError('pollIntervalMs must be an integer from 10 through 60000.');
    }
  }

  get isRunning(): boolean {
    return this.#loop !== null;
  }

  start(): void {
    if (this.#stopping !== null) {
      throw new Error('DAG processor is stopping.');
    }
    if (this.#loop !== null) {
      throw new Error('DAG processor is already running.');
    }
    this.#stopRequested = false;
    this.#loopWakeup = new AbortController();
    this.#loop = this.#runLoop().finally(() => {
      this.#loop = null;
    });
  }

  stop(): Promise<void> {
    if (this.#stopping !== null) return this.#stopping;
    this.#stopRequested = true;
    this.#loopWakeup.abort();
    const stopping = this.#finishStopping().finally(() => {
      if (this.#stopping === stopping) this.#stopping = null;
    });
    this.#stopping = stopping;
    return stopping;
  }

  async #finishStopping(): Promise<void> {
    try {
      await this.#loop;
    } finally {
      try {
        await this.#tickPromise;
      } finally {
        await this.metadataStore.stopComponentHeartbeat(this.#instanceId);
      }
    }
  }

  runOnce(now = new Date()): Promise<void> {
    if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
      return Promise.reject(new TypeError('DAG processor time must be a valid Date.'));
    }
    if (this.#tickPromise !== null || this.#stopRequested) return Promise.resolve();
    const tick = this.#runOnce(now).finally(() => {
      if (this.#tickPromise === tick) this.#tickPromise = null;
    });
    this.#tickPromise = tick;
    return tick;
  }

  async #runOnce(now: Date): Promise<void> {
    const tickStartedAt = performance.now();
    let metrics = this.metrics;
    try {
      await this.metadataStore.heartbeatComponent({
        instanceId: this.#instanceId,
        component: 'dag_processor',
        hostname: hostname(),
        heartbeatAt: new Date(),
      });
      this.metrics.increment('dag_processor.heartbeat', 1, { component: 'dag_processor' });

      const bundleName = this.dagSource.bundleName;
      const reparseRequests = bundleName === undefined || this.dagSource.requestFileReparse === undefined
        ? []
        : await this.metadataStore.listDagFileReparseRequests(bundleName);
      for (const request of reparseRequests) {
        this.dagSource.requestFileReparse?.(request.relativeFileloc);
      }

      const snapshot = await this.dagSource.load();
      const dagsById = new Map<string, (typeof snapshot.dags)[number]>();
      const importErrors = new Map<string, DagImportError>(
        (snapshot.importErrors ?? []).map((error) => [error.relativeFileloc, error]),
      );
      const sources = new Map<string, ReturnType<typeof dagSourceLocation>>();
      for (const loaded of snapshot.dags) {
        if (dagsById.has(loaded.dag.dagId)) {
          throw new Error('DAG source returned duplicate DAG ID "' + loaded.dag.dagId + '".');
        }
        dagsById.set(loaded.dag.dagId, loaded);
        sources.set(loaded.dag.dagId, dagSourceLocation(snapshot.sourceRoot, loaded, snapshot.bundle, bundleName));
      }

      if (snapshot.bundle !== null && snapshot.bundle !== undefined) {
        await this.metadataStore.saveDagBundleSnapshot(snapshot.bundle, now);
      }
      const processingBundle = snapshot.bundle?.bundleName ?? bundleName;
      if (processingBundle !== undefined && getAirflowConfigBoolean('core', 'multi_team') === true) {
        const bundle = await this.metadataStore.getDagBundle(processingBundle).catch(() => null);
        metrics = withMetricAttributes(this.metrics, teamMetricAttributes(bundle?.teamName));
      }

      const ownedIds = await getOwnedDagSourceIds(this.metadataStore,
        [...sources].filter(([dagId]) => this.#persistedDefinitionVersions.has(dagId))
          .map(([dagId, source]) => ({ dagId, source })),
      );

      for (const loaded of snapshot.dags) {
        const source = sources.get(loaded.dag.dagId)!;
        const definition = loaded.dag.toDefinition();
        const version = JSON.stringify({
          definition,
          parsedAt: loaded.parsedAt.toISOString(),
          sourceFile: loaded.sourceFile,
          sourceLanguage: source.sourceLanguage,
          bundleName: source.bundleName,
          bundleVersion: source.bundleVersion,
        });
        if (this.#persistedDefinitionVersions.get(loaded.dag.dagId) === version && ownedIds.has(loaded.dag.dagId)) {
          continue;
        }
        try {
          await this.metadataStore.saveDagDefinition(definition, loaded.parsedAt, source, undefined, loaded.dag.timetable);
        } catch (error) {
          if (!(error instanceof DagSourceConflictError)) throw error;
          dagsById.delete(loaded.dag.dagId);
          this.#persistedDefinitionVersions.delete(loaded.dag.dagId);
          if (this.#reportedDagOwnershipErrors.get(error.dagId) !== error.message) {
            this.#reportedDagOwnershipErrors.set(error.dagId, error.message);
            metrics.increment('dag_processor.dag_source_conflicts', 1, { component: 'dag_processor' });
            this.#onError(error);
          }
          addDagSourceConflict(importErrors, snapshot.sourceRoot, loaded.sourceFile, error);
          continue;
        }
        this.#reportedDagOwnershipErrors.delete(loaded.dag.dagId);
        this.#persistedDefinitionVersions.set(loaded.dag.dagId, version);
        metrics.increment('dag_processor.dags_published', 1, { component: 'dag_processor', dag_id: loaded.dag.dagId });
      }

      if (snapshot.bundle !== null && snapshot.bundle !== undefined) {
        await this.metadataStore.saveDagImportErrors(
          snapshot.bundle.bundleName, snapshot.bundle.bundleVersion, [...importErrors.values()], now,
        );
      }

      for (const dagId of this.#persistedDefinitionVersions.keys()) {
        if (!dagsById.has(dagId)) {
          this.#persistedDefinitionVersions.delete(dagId);
        }
      }

      const publishedBundleName = snapshot.bundle?.bundleName ?? bundleName;
      await this.metadataStore.syncDagSourceDefinitions(
        snapshot.sourceRoot,
        snapshot.filePaths,
        [...dagsById.keys()],
        publishedBundleName,
      );
      await this.metadataStore.syncDagSourceWarnings(snapshot.warnings ?? [], now, {
        sourceRoot: snapshot.sourceRoot,
        ...(publishedBundleName === undefined ? {} : { bundleName: publishedBundleName }),
      });
      await this.metadataStore.syncRegisteredAssetWatcherDefinitions(now);

      if (
        reparseRequests.length > 0 &&
        bundleName !== undefined &&
        snapshot.bundle?.bundleName === bundleName
      ) {
        await this.metadataStore.deleteDagFileReparseRequests(
          bundleName,
          reparseRequests.map((request) => request.relativeFileloc),
        );
      }
    } finally {
      metrics.timing('dag_processor.loop_duration', performance.now() - tickStartedAt, {
        component: 'dag_processor',
      });
    }
  }

  async #runLoop(): Promise<void> {
    while (!this.#stopRequested) {
      try {
        await this.runOnce();
      } catch (error) {
        this.metrics.increment('dag_processor.loop_failures', 1, { component: 'dag_processor' });
        this.#onError(error);
      }
      if (!this.#stopRequested) {
        await delay(this.pollIntervalMs, this.#loopWakeup.signal);
      }
    }
  }
}

function reportDagProcessorError(error: unknown): void {
  const message = error instanceof Error ? error.stack ?? error.message : String(error);
  console.error('[dag-processor] ' + message);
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
