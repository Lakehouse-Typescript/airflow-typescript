import { resolve } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { Asset, AssetAlias } from './assets.js';
import { getAirflowConfigBoolean } from './config.js';
import { createTaskContext, runWithTaskContext } from './context.js';
import { DagDirectorySource } from './dag-directory.js';
import { getDagRunDefinitionVersionId } from './dag-run-types.js';
import { deserializeDAGDefinition, normalizeLegacyDagDefinition } from './dag-serialization.js';
import { createLocalTaskClientRuntime, prepareTaskRenderingInputs } from './executor/local-executor.js';
import { resolveParamValues, mergeParamDefinitions } from './params.js';
import { taskDagRuntime } from './task-dag-runtime.js';
import { renderTaskArguments } from './templates.js';
import type { AssetEvent } from './assets.js';
import type { DagDefinitionRecord, DagRunRecord, MetadataStore } from './storage/metadata-store.js';
import type { TaskClientRuntime } from './task-client.js';
import type { TaskInstance } from './types.js';

export async function renderTaskInstanceFields(
  store: MetadataStore, dagRecord: DagDefinitionRecord, run: DagRunRecord, instance: TaskInstance,
  bundleCacheDir?: string, persisted = true,
): Promise<Readonly<Record<string, unknown>>> {
  const versionId = instance.dagVersionId ?? (run.dagRun.bundleVersioningDisabled ? null : getDagRunDefinitionVersionId(run.dagRun));
  const version = versionId === null ? await store.getDagVersion(dagRecord.definition.dagId, dagRecord.versionNumber)
    : await store.getDagVersionById(dagRecord.definition.dagId, versionId);
  if (version === null) throw new Error('The task DAG version is unavailable.');
  const sourceRoot = dagRecord.sourceRoot ?? process.cwd();
  const cacheDir = resolve(sourceRoot, bundleCacheDir ?? '.airflow-ts/bundles');
  let dag;
  if (version.bundleName !== null && version.bundleVersion !== null) {
    const bundle = await store.getDagBundleSnapshot(version.bundleName, version.bundleVersion);
    if (bundle === null) throw new Error('The pinned DAG bundle is unavailable.');
    const source = new DagDirectorySource({ rootDir: sourceRoot, bundleName: version.bundleName, bundleCacheDir: cacheDir });
    const snapshot = await source.loadVersion(bundle, { dagId: instance.dagId, taskId: instance.taskId });
    dag = snapshot.dags.find((entry) => entry.dag.dagId === instance.dagId)?.dag;
    if (dag === undefined || !isDeepStrictEqual(
      JSON.parse(JSON.stringify(dag.toDefinition())), normalizeLegacyDagDefinition(version.versionData),
    )) throw new Error('The pinned bundle does not match the stored DAG definition.');
  } else {
    if (version.versionData.hasUserDefinedMacros || version.versionData.hasUserDefinedFilters) {
      throw new Error('The task requires template extensions from an unavailable DAG bundle.');
    }
    dag = deserializeDAGDefinition(version.versionData);
  }
  const task = dag.getTask(instance.taskId);
  if (task === undefined) throw new Error('The task is absent from its DAG version.');
  const { dagId, runId } = instance;
  const [instances, trajectories, xcoms, previous, triggering] = await Promise.all([
    persisted ? store.listTaskInstances(dagId, runId) : Promise.resolve([instance]),
    persisted ? store.listTaskLoopTrajectories(dagId, runId) : Promise.resolve([]),
    persisted ? store.listXComRecords(dagId, runId) : Promise.resolve([]),
    run.dagRun.logicalDate === null ? Promise.resolve(null) : store.getPreviousSuccessfulDagRun(dagId, run.dagRun.logicalDate),
    persisted ? store.getAssetEventsForDagRun(dagId, runId) : Promise.resolve([]),
  ]);
  const inputs = prepareTaskRenderingInputs(dag, instance, instances, trajectories, xcoms);
  const uris = task.inlets.filter((inlet): inlet is Asset => inlet instanceof Asset).map((inlet) => inlet.uri);
  const aliases = task.inlets.filter((inlet): inlet is AssetAlias => inlet instanceof AssetAlias).map((inlet) => inlet.name);
  const [assetEvents, aliasEvents] = await Promise.all([store.listAssetEvents(uris), store.listAssetEventsForAliases(aliases)]);
  let fields: Readonly<Record<string, unknown>> = {};
  const confOverrides = getAirflowConfigBoolean('core', 'dag_run_conf_overrides_params') ?? true;
  const context = createTaskContext({
    dagId, runId, taskId: instance.taskId, tryNumber: instance.tryNumber, mapIndex: instance.mapIndex,
    logicalDate: run.dagRun.logicalDate, partitionKey: run.dagRun.partitionKey, partitionDate: run.dagRun.partitionDate,
    dataIntervalStart: run.dagRun.dataIntervalStart, dataIntervalEnd: run.dagRun.dataIntervalEnd,
    dagRun: run.dagRun, taskInstance: instance, previousSuccessfulDagRun: previous,
    params: resolveParamValues(mergeParamDefinitions(dag.paramDefinitions, task.paramDefinitions), confOverrides ? run.conf : {}),
    dagRunConf: run.conf, xcomValues: inputs.xcomValues, mappedTaskLengths: inputs.mappedTaskLengths,
    ...(inputs.mappedGroupTaskIds === undefined ? {} : { mappedGroupTaskIds: inputs.mappedGroupTaskIds }),
    ...(inputs.loop === undefined ? {} : { loop: inputs.loop }),
    taskDagRuntime: taskDagRuntime(dag, instance.taskId), taskClientRuntime: readOnlyTaskRuntime(store, dagId, runId),
    inletEvents: groupEvents([...assetEvents, ...aliasEvents]), triggeringAssetEvents: groupEvents(triggering),
    outlets: task.outlets, triggerEvent: undefined, onRenderedFields: (value) => { fields = value; },
  });
  await runWithTaskContext(context, async () => {
    const args = task.groupMapping !== null ? await task.resolveGroupArguments(inputs.arguments_)
      : await task.resolveMappingArguments(inputs.arguments_);
    await renderTaskArguments(task, context, args);
  });
  return fields;
}

function readOnlyTaskRuntime(store: MetadataStore, dagId: string, runId: string): TaskClientRuntime {
  const runtime = createLocalTaskClientRuntime(store, dagId, runId, undefined);
  const denyWrite = async (): Promise<never> => { throw new Error('Task rendering cannot modify metadata.'); };
  return {
    ...runtime, setVariable: denyWrite, deleteVariable: denyWrite, triggerDagRun: denyWrite, setXCom: denyWrite,
    setTaskStateStoreValue: denyWrite, deleteTaskStateStoreValue: denyWrite, clearTaskStateStore: denyWrite,
    setAssetStateStoreValue: denyWrite, deleteAssetStateStoreValue: denyWrite, clearAssetStateStore: denyWrite,
  };
}

function groupEvents(events: readonly AssetEvent[]): Readonly<Record<string, readonly AssetEvent[]>> {
  const grouped = new Map<string, Map<string, AssetEvent>>();
  for (const event of events) {
    for (const key of [event.asset.uri, ...(event.aliases ?? [])]) {
      const values = grouped.get(key) ?? new Map<string, AssetEvent>();
      values.set(event.eventId, event);
      grouped.set(key, values);
    }
  }
  return Object.fromEntries([...grouped].map(([key, values]) => [key, [...values.values()]]));
}
