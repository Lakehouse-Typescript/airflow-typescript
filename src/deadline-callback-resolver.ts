import { resolve } from 'node:path';
import { stat } from 'node:fs/promises';
import { DagDirectorySource } from './dag-directory.js';
import type { DagTaskSourceDescriptor } from './dag-directory.js';
import { getDagRunDefinitionVersionId } from './dag-run-types.js';
import { createDeadlineRunContext } from './deadlines.js';
import { ProcessTaskRunner } from './executor/process-task-runner.js';
import type { DagRunDeadlineRecord, MetadataStore } from './storage/metadata-store.js';
import type { AsyncDeadlineCallbackExecution } from './triggerer-service.js';

export interface PinnedDeadlineResolverOptions {
  readonly metadataStore: MetadataStore;
  readonly bundleCacheDir?: string;
  readonly providerConfigPath?: string;
}

export function createPinnedDeadlineResolver(options: PinnedDeadlineResolverOptions): (
  deadline: DagRunDeadlineRecord,
) => Promise<AsyncDeadlineCallbackExecution | null> {
  const store = options.metadataStore;
  const runner = new ProcessTaskRunner(options.providerConfigPath === undefined
    ? {} : { providerConfigPath: options.providerConfigPath });
  const materialized = new Map<string, Promise<void>>();

  async function prepare(source: DagTaskSourceDescriptor): Promise<void> {
    const key = JSON.stringify([source.bundleCacheDir, source.bundleName, source.bundleVersion]);
    let operation = materialized.get(key);
    if (operation === undefined) {
      operation = (async () => {
        const bundle = await store.getDagBundleSnapshot(source.bundleName, source.bundleVersion);
        if (bundle === null) throw new Error('The pinned deadline DAG bundle is unavailable.');
        const directory = new DagDirectorySource({
          rootDir: source.sourceRoot, bundleName: source.bundleName, bundleCacheDir: source.bundleCacheDir,
        });
        await directory.materializeVersion(bundle);
      })();
      materialized.set(key, operation);
      if (materialized.size > 32) {
        const oldest = materialized.keys().next().value;
        if (oldest !== undefined) materialized.delete(oldest);
      }
    }
    try { await operation; }
    catch (error) {
      if (materialized.get(key) === operation) materialized.delete(key);
      throw error;
    }
  }

  return async (deadline) => {
    const record = await store.getDagRunRecord(deadline.dagId, deadline.runId);
    if (record === null) return null;
    const context = createDeadlineRunContext(record.dagRun, deadline);
    const fallback = { queue: deadline.queue ?? 'default', kwargs: {} };
    try {
      const dag = await store.getDagDefinitionRecord(deadline.dagId);
      const versionId = getDagRunDefinitionVersionId(record.dagRun);
      const run = record.dagRun;
      const version = versionId !== null ? await store.getDagVersionById(deadline.dagId, versionId)
        : run.bundleVersioningDisabled && dag !== null ? await store.getDagVersion(deadline.dagId, dag.versionNumber)
        : run.bundleName != null && run.bundleVersion != null
          ? (await store.listDagVersions(deadline.dagId, {
              limit: 1, orderBy: ['-version_number'], bundleName: run.bundleName, bundleVersion: run.bundleVersion,
            })).items[0] ?? null
          : null;
      if (version === null || version.bundleName === null || version.bundleVersion === null ||
          (!run.bundleVersioningDisabled &&
            (version.bundleName !== run.bundleName || version.bundleVersion !== run.bundleVersion))) {
        throw new Error('The pinned deadline DAG version is unavailable or inconsistent.');
      }
      const { bundleName, bundleVersion } = version;
      const alert = version.versionData.deadline?.find((candidate) => candidate.name === deadline.name);
      if (alert === undefined || alert.callbackKind !== 'async') {
        throw new Error('The pinned asynchronous deadline callback is unavailable.');
      }
      const recordedRoot = dag?.sourceRoot;
      const sourceRoot = recordedRoot != null && await stat(recordedRoot).then((entry) => entry.isDirectory(), () => false)
        ? recordedRoot : process.cwd();
      const source: DagTaskSourceDescriptor = Object.freeze({
        dagId: deadline.dagId, sourceRoot,
        bundleCacheDir: resolve(options.bundleCacheDir ?? resolve(sourceRoot, '.airflow-ts/bundles')),
        bundleName, bundleVersion,
      });
      return {
        deadline, context,
        callback: { queue: alert.queue ?? 'default', kwargs: alert.kwargs ?? {} },
        runnerWaitsForCancellation: true,
        callbackRunner: async (invocation, signal) => {
          signal.throwIfAborted();
          await prepare(source);
          signal.throwIfAborted();
          try { await runner.runPinnedAsyncDeadlineCallback(source, deadline.name, invocation.context, signal); }
          catch (error) {
            materialized.delete(JSON.stringify([source.bundleCacheDir, source.bundleName, source.bundleVersion]));
            throw error;
          }
        },
      };
    } catch (error) {
      return { deadline, context, callback: fallback, callbackRunner: async () => { throw error; } };
    }
  };
}
