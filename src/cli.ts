#!/usr/bin/env node
import { createRequire } from 'node:module';
import { cliName } from './cli-name.js';
import { readFile, stat } from 'node:fs/promises';
import { extname, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { AirflowApiServer } from './api/server.js';
import { runAdminCli } from './admin-cli.js';
import { runAssetCli } from './asset-cli.js';
import { runBackfillCli } from './backfill-cli.js';
import { runCatalogCli } from './catalog-cli.js';
import { confirmAction } from './cli-common.js';
import { runConnectionCli } from './connection-cli.js';
import { DAG } from './dag.js';
import { runDagCli } from './dag-cli.js';
import { runDatabaseCli } from './database-cli.js';
import { loadDeadlineCallbackQueues } from './deadline-callback-queues.js';
import { runTaskCli } from './task-cli.js';
import { DagDirectorySource, importDagModule } from './dag-directory.js';
import { defaultDagFolder, getConfiguredDagBundles } from './dag-bundle-config.js';
import { DagProcessorService } from './dag-processor-service.js';
import { LocalExecutor } from './executor/local-executor.js';
import { ProcessTaskRunner } from './executor/process-task-runner.js';
import { ExecutionApiTaskRunner } from './executor/execution-api-task-runner.js';
import { loadTaskRunners } from './executor/task-runner-config.js';
import { TaskWorkerService } from './executor/task-worker-service.js';
import { createMetricRecorderFromEnvironment } from './metrics.js';
import { isYamlDagFile, parseYamlDags } from './yaml-dag.js';
import { SchedulerService } from './scheduler-service.js';
import { TriggererService } from './triggerer-service.js';
import { createMetadataStore } from './storage/metadata-store.js';
import { requireFernetKey } from './storage/fernet.js';
import { loadAirflowPluginsFromConfig } from './airflow-plugin.js';
import type { AirflowPluginDefinition, AirflowPluginImportError } from './airflow-plugin.js';
import type { AuthRedirectProvider } from './auth-redirect.js';
import type { AuthManager } from './auth-manager.js';
import type { ConnectionProvider } from './connection-provider.js';
import type { TaskExtraLinkProvider } from './task-extra-links.js';
import {
  getAirflowConfigBoolean,
  getYamlDagExtensions,
  getYamlDagsEnabled,
  resolveApiHost,
  resolveApiPort,
  resolveMetadataDatabaseUrl,
  resolveSchedulerPollIntervalMs,
} from './config.js';

async function main(arguments_: readonly string[]): Promise<void> {
  if (arguments_.length === 1 && arguments_[0] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
    console.log(version);
    return;
  }
  const [command, ...rest] = arguments_[0] === 'help'
    ? [...arguments_.slice(1), '--help']
    : arguments_;
  if (command && Object.hasOwn(serviceUsage, command) &&
      (rest.includes('--help') || rest.includes('-h'))) {
    console.log(`Usage: ${cliName} ${command} ${serviceUsage[command]}`);
    return;
  }
  if (command === undefined || command === '--help' || command === '-h') {
    printUsage();
    return;
  }
  if (command === 'dags') {
    await runDagCli(rest);
    return;
  }
  if (command === 'tasks') {
    await runTaskCli(rest);
    return;
  }
  if (command === 'backfill' || command === 'backfills') {
    await runBackfillCli(rest);
    return;
  }
  if (command === 'assets') {
    await runAssetCli(rest);
    return;
  }
  if (command === 'config' || command === 'providers' || command === 'plugins') {
    await runCatalogCli(command, rest);
    return;
  }
  if (command === 'db') {
    await runDatabaseCli(rest);
    return;
  }
  if (command === 'pools' || command === 'variables' || command === 'teams') {
    await runAdminCli(command, rest);
    return;
  }
  if (command === 'connections') {
    await runConnectionCli(rest);
    return;
  }
  if (command === 'rotate-fernet-key') {
    await runRotateFernetKey(rest);
    return;
  }
  if (command === 'api-server') {
    await runApiServer(parseOptions(rest, ['database', 'host', 'port', 'provider-config']));
    return;
  }
  if (command === 'scheduler') {
    await runScheduler(rest);
    return;
  }
  if (command === 'triggerer') {
    await runTriggerer(rest);
    return;
  }
  if (command === 'dag-processor') {
    await runDagProcessor(rest);
    return;
  }
  if (command === 'worker') {
    await runTaskWorker(rest);
    return;
  }
  if (command === 'state-store') {
    await runTaskStateStoreCommand(rest);
    return;
  }
  if (command !== 'run') {
    throw new Error(`Unknown command "${command}". Run ${cliName} --help for usage.`);
  }

  const dagFile = rest[0];
  if (dagFile === undefined || dagFile.startsWith('--')) {
    throw new Error('Provide a DAG module or an enabled YAML DAG file.');
  }

  const options = parseOptions(rest.slice(1), ['dag-id', 'parallelism', 'run-id', 'database', 'provider-config']);
  const providerConfigPath = resolveProviderConfigPath(options);
  await loadAirflowPluginsFromConfig(providerConfigPath);
  const dags = await loadDagsFromFile(resolve(dagFile));
  const dagId = options.get('dag-id');
  const matchingDags = dagId === undefined ? dags : dags.filter((dag) => dag.dagId === dagId);
  if (matchingDags.length === 0) {
    throw new Error(dagId === undefined ? 'The file contains no DAGs.' : `No DAG with ID "${dagId}" was found.`);
  }
  if (matchingDags.length > 1) {
    throw new Error('The file contains multiple DAGs. Select one with --dag-id.');
  }

  const dag = matchingDags[0];
  if (dag === undefined) {
    throw new Error('Unable to select a DAG.');
  }

  const parallelismOption = options.get('parallelism');
  const parallelism = parallelismOption === undefined ? 4 : Number(parallelismOption);
  if (!Number.isSafeInteger(parallelism) || parallelism < 1) {
    throw new Error('--parallelism must be a positive integer.');
  }

  const metadataStore = createMetadataStore(options.get('database'));
  const metrics = createMetricRecorderFromEnvironment();
  const executor = new LocalExecutor({ maxConcurrency: parallelism, metadataStore, metrics });
  const runId = options.get('run-id');
  try {
    const result = await executor.run(dag, runId === undefined ? {} : { runId });

    console.log(`DAG ${result.dagRun.dagId} run ${result.dagRun.runId}: ${result.dagRun.state}`);
    for (const instance of result.taskInstances) {
      const attempt = instance.tryNumber === 1 ? '' : ` (attempt ${instance.tryNumber})`;
      console.log(`  ${instance.taskId}: ${instance.state}${attempt}`);
      if (instance.error !== null) {
        console.error(`    ${instance.error.name}: ${instance.error.message}`);
      }
    }

    if (result.dagRun.state === 'failed') {
      process.exitCode = 1;
    }
  } finally {
    await metrics.close();
    await metadataStore.close();
  }
}

async function runApiServer(options: ReadonlyMap<string, string>): Promise<void> {
  const portValue = resolveApiPort(options.get('port'));
  const port = portValue === undefined ? 8080 : Number(portValue);
  if (!Number.isSafeInteger(port) || port < 1 || port > 65_535) {
    throw new RangeError('API port must be an integer from 1 through 65535.');
  }
  const host = resolveApiHost(options.get('host')) ?? '127.0.0.1';
  const providerConfigPath = options.get('provider-config') ?? process.env.AIRFLOW_TS_PROVIDER_CONFIG;
  await loadAirflowPluginsFromConfig(providerConfigPath);
  const providerConfig = await loadApiProviderConfig(providerConfigPath);
  const metadataStore = createMetadataStore(options.get('database'));
  const metrics = createMetricRecorderFromEnvironment();
  const server = new AirflowApiServer({
    metadataStore,
    host,
    port,
    metrics,
    connectionProviders: providerConfig.connectionProviders,
    taskExtraLinkProviders: providerConfig.taskExtraLinkProviders,
    ...(providerConfig.authRedirectProvider === undefined
      ? {}
      : { authRedirectProvider: providerConfig.authRedirectProvider }),
    ...(providerConfig.authManager === undefined ? {} : { authManager: providerConfig.authManager }),
    airflowPlugins: providerConfig.airflowPlugins,
    pluginImportErrors: providerConfig.pluginImportErrors,
  });
  let listening = false;
  try {
    const address = await server.listen();
    listening = true;
    console.log(`API server listening at ${address}`);
    await waitForShutdownSignal();
  } finally {
    if (listening) {
      await server.close();
    }
    await metrics.close();
    await metadataStore.close();
  }
}

interface ApiProviderConfig {
  readonly connectionProviders: readonly ConnectionProvider[];
  readonly taskExtraLinkProviders: readonly TaskExtraLinkProvider[];
  readonly authRedirectProvider?: AuthRedirectProvider;
  readonly authManager?: AuthManager;
  readonly airflowPlugins: readonly AirflowPluginDefinition[];
  readonly pluginImportErrors: readonly AirflowPluginImportError[];
}

async function loadApiProviderConfig(
  configPath: string | undefined,
): Promise<ApiProviderConfig> {
  if (configPath === undefined) {
    return Object.freeze({
      connectionProviders: Object.freeze([]),
      taskExtraLinkProviders: Object.freeze([]),
      airflowPlugins: Object.freeze([]),
      pluginImportErrors: Object.freeze([]),
    });
  }
  const moduleUrl = pathToFileURL(resolve(configPath)).href;
  const loadedModule: unknown = await import(moduleUrl);
  if (typeof loadedModule !== 'object' || loadedModule === null) {
    throw new TypeError(`Provider config module "${configPath}" must export a provider configuration object.`);
  }
  const moduleExports = loadedModule as Record<string, unknown>;
  const exportNames = [
    'connectionProviders',
    'taskExtraLinkProviders',
    'authRedirectProvider',
    'authManager',
    'airflowPlugins',
    'timetableFactories',
    'partitionMapperFactories',
    'partitionWindowFactories',
    'pluginImportErrors',
    'deadlineCallbackQueues',
  ] as const;
  if (!exportNames.some((name) => Object.hasOwn(moduleExports, name))) {
    throw new TypeError(
      `Provider config module "${configPath}" must export at least one provider or plugin configuration.`,
    );
  }
  const connectionProviders = moduleExports.connectionProviders ?? [];
  const taskExtraLinkProviders = moduleExports.taskExtraLinkProviders ?? [];
  const authRedirectProvider = moduleExports.authRedirectProvider;
  const authManager = moduleExports.authManager;
  const airflowPlugins = moduleExports.airflowPlugins ?? [];
  const pluginImportErrors = moduleExports.pluginImportErrors ?? [];
  if (
    !Array.isArray(connectionProviders) ||
    !Array.isArray(taskExtraLinkProviders) ||
    (authRedirectProvider !== undefined && !isAuthRedirectProvider(authRedirectProvider)) ||
    (authManager !== undefined && !isAuthManager(authManager)) ||
    !Array.isArray(airflowPlugins) ||
    !Array.isArray(pluginImportErrors)
  ) {
    throw new TypeError(
      `Provider config module "${configPath}" must export arrays for provider catalogs and valid authentication providers.`,
    );
  }
  return Object.freeze({
    connectionProviders: connectionProviders as readonly ConnectionProvider[],
    taskExtraLinkProviders: taskExtraLinkProviders as readonly TaskExtraLinkProvider[],
    ...(authRedirectProvider === undefined
      ? {}
      : { authRedirectProvider: authRedirectProvider as AuthRedirectProvider }),
    ...(authManager === undefined ? {} : { authManager: authManager as AuthManager }),
    airflowPlugins: airflowPlugins as readonly AirflowPluginDefinition[],
    pluginImportErrors: pluginImportErrors as readonly AirflowPluginImportError[],
  });
}

function isAuthRedirectProvider(value: unknown): value is AuthRedirectProvider {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  const provider = value as Partial<AuthRedirectProvider>;
  return typeof provider.getLoginUrl === 'function' &&
    (provider.getLogoutUrl === undefined || typeof provider.getLogoutUrl === 'function');
}

function isAuthManager(value: unknown): value is AuthManager {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  const manager = value as Partial<AuthManager>;
  return typeof manager.authenticate === 'function' &&
    typeof manager.authorizeRequest === 'function' &&
    (manager.authorizeTeam === undefined || typeof manager.authorizeTeam === 'function') &&
    (manager.createAccessToken === undefined || typeof manager.createAccessToken === 'function');
}

async function runScheduler(arguments_: readonly string[]): Promise<void> {
  const dagPath = arguments_[0] === undefined || arguments_[0].startsWith('--')
    ? undefined
    : arguments_[0];
  const useSerializedDagDefinitions = dagPath === undefined;
  const options = parseOptions(useSerializedDagDefinitions ? arguments_ : arguments_.slice(1), [
    'database',
    'max-active-runs',
    'shutdown-grace-period',
    'parallelism',
    'poll-interval',
    'task-runner',
    'api-url',
    'api-token',
    'execution-api-request-timeout',
    'provider-config',
    'bundle-name',
    'team-name',
    'bundle-cache-dir',
    'triggerer-mode',
    'triggerer-capacity',
  ]);
  if (dagPath === undefined && (options.has('bundle-name') || options.has('team-name'))) {
    throw new Error('--bundle-name and --team-name require a DAG directory.');
  }
  const providerConfigPath = resolveProviderConfigPath(options);
  await loadAirflowPluginsFromConfig(providerConfigPath);
  const deadlineCallbackQueues = await loadDeadlineCallbackQueues(providerConfigPath);
  const taskRunners = await loadTaskRunners(providerConfigPath);
  const databaseUrl = resolveMetadataDatabaseUrl(options.get('database'));
  const sqliteDatabaseFile = getSqliteDatabaseFile(databaseUrl);
  let dags: DAG[] = [];
  let dagSource: DagDirectorySource | null = null;
  if (dagPath !== undefined) {
    const resolvedDagPath = resolve(dagPath);
    const sourceStats = await stat(resolvedDagPath);
    if (sourceStats.isDirectory()) {
      dagSource = new DagDirectorySource({
        rootDir: resolvedDagPath,
        ...(options.has('bundle-name') ? { bundleName: options.get('bundle-name')! } : {}),
        ...(options.has('team-name') ? { teamName: options.get('team-name')! } : {}),
        ...(options.has('bundle-cache-dir') ? { bundleCacheDir: options.get('bundle-cache-dir')! } : {}),
        ...(sqliteDatabaseFile === null ? {} : { excludePaths: [sqliteDatabaseFile] }),
      });
      const snapshot = await dagSource.load();
      dags = snapshot.dags.map((loaded) => loaded.dag);
    } else if (sourceStats.isFile()) {
      if (options.has('bundle-name') || options.has('team-name')) {
        throw new Error('--bundle-name and --team-name require a DAG directory.');
      }
      dags = await loadDagsFromFile(resolvedDagPath);
      if (dags.length === 0) {
        throw new Error('The file does not contain a DAG.');
      }
    } else {
      throw new TypeError('DAG source path must be a file or directory.');
    }
  }

  const parallelismOption = options.get('parallelism');
  const parallelism = parallelismOption === undefined ? undefined : Number(parallelismOption);
  if (parallelism !== undefined && (!Number.isSafeInteger(parallelism) || parallelism < 1)) {
    throw new Error('--parallelism must be a positive integer.');
  }
  const maxActiveRunsOption = options.get('max-active-runs');
  const maxActiveRuns = maxActiveRunsOption === undefined ? 16 : Number(maxActiveRunsOption);
  if (!Number.isSafeInteger(maxActiveRuns) || maxActiveRuns < 1) {
    throw new Error('--max-active-runs must be a positive integer.');
  }
  const pollIntervalMs = resolveSchedulerPollIntervalMs(options.get('poll-interval'));
  const triggererMode = options.get('triggerer-mode') ??
    (getAirflowConfigBoolean('core', 'multi_team') === true ? 'external' : 'embedded');
  if (triggererMode !== 'embedded' && triggererMode !== 'external') {
    throw new Error('--triggerer-mode must be embedded or external.');
  }
  const triggererCapacity = positiveOption(options, 'triggerer-capacity');
  if (triggererMode === 'external' && triggererCapacity !== undefined) {
    console.warn('--triggerer-capacity applies to embedded triggerers. Set --capacity on each standalone triggerer.');
  }
  const shutdownGraceOption = options.get('shutdown-grace-period');
  const shutdownGracePeriodMs = shutdownGraceOption === undefined ? undefined : Number(shutdownGraceOption);
  if (shutdownGracePeriodMs !== undefined &&
      (!Number.isSafeInteger(shutdownGracePeriodMs) || shutdownGracePeriodMs < 0 || shutdownGracePeriodMs > 2_147_483_647)) {
    throw new Error('--shutdown-grace-period must be an integer from 0 through 2147483647 milliseconds.');
  }
  const taskRunnerOption = options.get('task-runner') ??
    (useSerializedDagDefinitions ? 'execution-api' : 'inline');
  if (taskRunnerOption !== 'inline' && taskRunnerOption !== 'process' && taskRunnerOption !== 'execution-api') {
    throw new Error('--task-runner must be "inline", "process", or "execution-api".');
  }
  if (useSerializedDagDefinitions && taskRunnerOption !== 'execution-api') {
    throw new Error('Serialized DAG scheduling requires --task-runner execution-api.');
  }
  if (!useSerializedDagDefinitions && taskRunnerOption !== 'inline' && dagSource === null) {
    throw new Error('The selected task runner requires a DAG directory source.');
  }
  const apiUrl = options.get('api-url') ?? process.env.AIRFLOW_TS_API_URL ?? 'http://127.0.0.1:8080';
  const apiToken = options.get('api-token') ?? process.env.AIRFLOW_TS_API_TOKEN;
  const requestTimeoutOption = options.get('execution-api-request-timeout');
  const requestTimeoutMs = requestTimeoutOption === undefined ? undefined : Number(requestTimeoutOption);
  if (requestTimeoutMs !== undefined &&
      (!Number.isSafeInteger(requestTimeoutMs) || requestTimeoutMs < 1 || requestTimeoutMs > 2_147_483_647)) {
    throw new Error('--execution-api-request-timeout must be an integer from 1 through 2147483647 milliseconds.');
  }
  const bundleCacheDir = options.get('bundle-cache-dir');
  const metadataStore = createMetadataStore(options.get('database'));
  const metrics = createMetricRecorderFromEnvironment();
  const scheduler = new SchedulerService({
    ...(useSerializedDagDefinitions
      ? { useSerializedDagDefinitions: true }
      : dagSource === null
        ? { dags }
        : { dagSource }),
    metadataStore,
    ...(parallelism === undefined ? {} : { maxConcurrency: parallelism }),
    maxActiveRuns,
    pollIntervalMs,
    embeddedTriggerer: triggererMode === 'embedded',
    asyncDeadlineCallbackQueues: deadlineCallbackQueues,
    taskRunners,
    ...(triggererCapacity === undefined ? {} : { triggererConcurrency: triggererCapacity }),
    ...(shutdownGracePeriodMs === undefined ? {} : { shutdownGracePeriodMs }),
    metrics,
    ...(bundleCacheDir === undefined ? {} : { bundleCacheDir }),
    ...(taskRunnerOption === 'process'
      ? {
          taskRunner: new ProcessTaskRunner(
            providerConfigPath === undefined ? {} : { providerConfigPath },
          ),
        }
      : taskRunnerOption === 'execution-api'
        ? { taskRunner: new ExecutionApiTaskRunner({
            apiUrl,
            ...(apiToken === undefined ? {} : { apiToken }),
            ...(requestTimeoutMs === undefined ? {} : { requestTimeoutMs }),
          }) }
        : {}),
  });
  let started = false;
  try {
    await metadataStore.initialize();
    await scheduler.executor.initialize();
    scheduler.start();
    started = true;
    console.log(useSerializedDagDefinitions
      ? 'Scheduler started from serialized DAG definitions.'
      : 'Scheduler started for DAGs: ' + dags.map((dag) => dag.dagId).join(', '));
    await waitForShutdownSignal();
  } finally {
    if (started) {
      await scheduler.stop();
    }
    await metrics.close();
    await metadataStore.close();
  }
}

async function runTriggerer(arguments_: readonly string[]): Promise<void> {
  if (arguments_.includes('--help') || arguments_.includes('-h')) {
    console.log(`Usage: ${cliName} triggerer [--team-name NAME] [--queues Q1,Q2] [--capacity N] [--poll-interval MS] [--lease-duration MS] [--database URL] [--provider-config MODULE] [--bundle-cache-dir PATH]`);
    return;
  }
  const options = parseOptions(arguments_, ['team-name', 'queues', 'capacity', 'poll-interval', 'lease-duration', 'database', 'provider-config', 'bundle-cache-dir']);
  const teamName = options.get('team-name');
  const queues = options.get('queues')?.split(',');
  const capacity = positiveOption(options, 'capacity');
  const pollIntervalMs = positiveOption(options, 'poll-interval');
  const leaseDurationMs = positiveOption(options, 'lease-duration');
  const providerConfigPath = resolveProviderConfigPath(options);
  const bundleCacheDir = options.get('bundle-cache-dir');
  await loadAirflowPluginsFromConfig(providerConfigPath);
  const deadlineCallbackQueues = await loadDeadlineCallbackQueues(providerConfigPath);
  const store = createMetadataStore(options.get('database'));
  const metrics = createMetricRecorderFromEnvironment();
  let triggerer: TriggererService | undefined;
  let started = false;
  try {
    triggerer = new TriggererService({ metadataStore: store, metrics,
      deadlineCallbackQueues,
      ...(teamName === undefined ? {} : { teamName }),
      ...(queues === undefined ? {} : { queues }),
      ...(providerConfigPath === undefined ? {} : { providerConfigPath }),
      ...(bundleCacheDir === undefined ? {} : { bundleCacheDir }),
      ...(capacity === undefined ? {} : { maxConcurrency: capacity }),
      ...(pollIntervalMs === undefined ? {} : { pollIntervalMs }),
      ...(leaseDurationMs === undefined ? {} : { leaseDurationMs }),
    });
    await store.initialize();
    await triggerer.initialize();
    triggerer.start();
    started = true;
    console.log('Triggerer started.');
    await waitForShutdownSignal();
  } finally {
    if (started) await triggerer!.stop();
    await metrics.close();
    await store.close();
  }
}

function positiveOption(options: ReadonlyMap<string, string>, name: string): number | undefined {
  const raw = options.get(name);
  if (raw === undefined) return undefined;
  const value = Number(raw);
  if (!/^\d+$/u.test(raw) || !Number.isSafeInteger(value) || value < 1) {
    throw new Error('--' + name + ' must be a positive safe integer.');
  }
  return value;
}

async function runDagProcessor(arguments_: readonly string[]): Promise<void> {
  const dagPath = arguments_[0] === undefined || arguments_[0].startsWith('--') ? undefined : arguments_[0];
  const { options, bundleNames } = parseDagProcessorOptions(dagPath === undefined ? arguments_ : arguments_.slice(1));
  if (dagPath !== undefined && bundleNames.length > 1) {
    throw new Error('A DAG directory accepts only one --bundle-name.');
  }
  if (dagPath === undefined && options.has('team-name')) {
    throw new Error('--team-name requires a DAG directory. Configure team_name on each bundle instead.');
  }
  const configured = dagPath === undefined ? getConfiguredDagBundles() ?? [{
    name: 'dags-folder', path: resolve(defaultDagFolder()),
  }] : [{
    name: bundleNames[0] ?? 'dags-folder', path: resolve(dagPath),
    ...(options.has('team-name') ? { teamName: options.get('team-name')! } : {}),
  }];
  const selected = dagPath !== undefined || bundleNames.length === 0 ? configured : bundleNames.map((name) => {
    const bundle = configured.find((entry) => entry.name === name);
    if (bundle === undefined) throw new Error('DAG bundle "' + name + '" is not configured.');
    return bundle;
  });
  if (selected.length === 0) throw new Error('Configure at least one DAG bundle to start the DAG processor.');
  if (selected.some((bundle) => bundle.teamName !== undefined) && getAirflowConfigBoolean('core', 'multi_team') !== true) {
    throw new Error('Team-owned DAG bundles require core.multi_team to be enabled.');
  }
  for (const bundle of selected) {
    if (!(await stat(bundle.path)).isDirectory()) {
      throw new TypeError('DAG processor source path must be a directory: ' + bundle.path);
    }
  }
  const providerConfigPath = resolveProviderConfigPath(options);
  await loadAirflowPluginsFromConfig(providerConfigPath);
  const databaseUrl = resolveMetadataDatabaseUrl(options.get('database'));
  const sqliteDatabaseFile = getSqliteDatabaseFile(databaseUrl);
  const bundleCacheDir = options.get('bundle-cache-dir');
  const sources = selected.map((bundle) => new DagDirectorySource({
    rootDir: bundle.path,
    bundleName: bundle.name,
    ...(bundle.teamName === undefined ? {} : { teamName: bundle.teamName }),
    ...(bundleCacheDir === undefined ? {} : { bundleCacheDir }),
    ...(sqliteDatabaseFile === null ? {} : { excludePaths: [sqliteDatabaseFile] }),
  }));
  const pollIntervalMs = resolveSchedulerPollIntervalMs(options.get('poll-interval'));
  if (!Number.isSafeInteger(pollIntervalMs) || pollIntervalMs < 10 || pollIntervalMs > 60_000) {
    throw new Error('--poll-interval must be an integer from 10 through 60000 milliseconds.');
  }
  const metadataStore = createMetadataStore(options.get('database'));
  const metrics = createMetricRecorderFromEnvironment();
  const processors = sources.map((dagSource) => new DagProcessorService({ dagSource, metadataStore, pollIntervalMs, metrics }));
  const started: DagProcessorService[] = [];
  try {
    await metadataStore.initialize();
    const teams = new Set(await metadataStore.listTeams());
    for (const [index, bundle] of selected.entries()) {
      if (bundle.teamName !== undefined && !teams.has(bundle.teamName)) {
        throw new Error('Team "' + bundle.teamName + '" must exist before processing bundle "' + bundle.name + '".');
      }
      if (dagPath === undefined) {
        const existing = await metadataStore.getDagBundle(sources[index]!.bundleName);
        if (existing?.teamName != null && existing.teamName !== bundle.teamName) {
          throw new Error('Bundle "' + bundle.name + '" belongs to another team. Update its ownership before starting.');
        }
      }
    }
    for (const processor of processors) {
      processor.start();
      started.push(processor);
    }
    console.log('DAG processor started for bundles: ' + selected.map((bundle) => bundle.name).join(', '));
    await waitForShutdownSignal();
  } finally {
    try {
      const stopped = await Promise.allSettled(started.map((processor) => processor.stop()));
      const errors = stopped.flatMap((result) => result.status === 'rejected' ? [result.reason as unknown] : []);
      if (errors.length > 0) throw new AggregateError(errors, 'DAG processors could not all stop cleanly.');
    } finally {
      try {
        await metrics.close();
      } finally {
        await metadataStore.close();
      }
    }
  }
}

function parseDagProcessorOptions(arguments_: readonly string[]): { options: Map<string, string>; bundleNames: string[] } {
  const bundleNames: string[] = [];
  const remaining: string[] = [];
  for (let index = 0; index < arguments_.length; index += 2) {
    const option = arguments_[index]!;
    const value = arguments_[index + 1];
    if (option === '--bundle-name') {
      if (value === undefined || value.startsWith('--') || value.trim().length === 0) {
        throw new Error('Option "--bundle-name" requires a value.');
      }
      if (bundleNames.includes(value)) throw new Error('DAG bundle names must be unique.');
      bundleNames.push(value);
    } else {
      remaining.push(option);
      if (value !== undefined) remaining.push(value);
    }
  }
  const options = parseOptions(remaining, [
    'database',
    'poll-interval',
    'provider-config',
    'team-name',
    'bundle-cache-dir',
  ]);
  return { options, bundleNames };
}

async function runTaskWorker(arguments_: readonly string[]): Promise<void> {
  const options = parseOptions(arguments_, [
    'api-url',
    'token',
    'worker-id',
    'bundle-root',
    'bundle-cache-dir',
    'parallelism',
    'poll-interval',
    'shutdown-grace-period',
    'queue',
    'executor',
    'provider-config',
  ]);
  const providerConfigPath = resolveProviderConfigPath(options);
  await loadAirflowPluginsFromConfig(providerConfigPath);
  const executionApiToken = options.get('token') ?? process.env.AIRFLOW_TS_EXECUTION_API_TOKEN ??
    process.env.AIRFLOW_TS_API_TOKEN;
  if (executionApiToken === undefined) {
    throw new Error('Set AIRFLOW_TS_EXECUTION_API_TOKEN or provide --token to start a worker.');
  }
  const apiUrl = options.get('api-url') ?? process.env.AIRFLOW_TS_API_URL ?? 'http://127.0.0.1:8080';
  const parallelismValue = options.get('parallelism');
  const maxConcurrency = parallelismValue === undefined ? 4 : Number(parallelismValue);
  if (!Number.isSafeInteger(maxConcurrency) || maxConcurrency < 1) {
    throw new Error('--parallelism must be a positive integer.');
  }
  const pollIntervalValue = options.get('poll-interval');
  const pollIntervalMs = pollIntervalValue === undefined ? 500 : Number(pollIntervalValue);
  const shutdownGraceOption = options.get('shutdown-grace-period');
  const shutdownGracePeriodMs = shutdownGraceOption === undefined ? undefined : Number(shutdownGraceOption);
  if (shutdownGracePeriodMs !== undefined &&
      (!Number.isSafeInteger(shutdownGracePeriodMs) || shutdownGracePeriodMs < 0 || shutdownGracePeriodMs > 2_147_483_647)) {
    throw new Error('--shutdown-grace-period must be an integer from 0 through 2147483647 milliseconds.');
  }
  const workerId = options.get('worker-id');
  const queue = options.get('queue');
  const executorName = options.get('executor') ?? process.env.AIRFLOW_TS_EXECUTOR ?? 'LocalExecutor';
  const bundleRoot = options.get('bundle-root');
  const bundleCacheDir = options.get('bundle-cache-dir');
  const metrics = createMetricRecorderFromEnvironment();
  let worker: TaskWorkerService | null = null;
  let started = false;
  try {
    worker = new TaskWorkerService({
      apiUrl,
      executionApiToken,
      ...(workerId === undefined ? {} : { workerId }),
      ...(queue === undefined ? {} : { queue }),
      executorName,
      ...(bundleRoot === undefined ? {} : { bundleRoot }),
      ...(bundleCacheDir === undefined ? {} : { bundleCacheDir }),
      ...(providerConfigPath === undefined ? {} : { providerConfigPath }),
      maxConcurrency,
      pollIntervalMs,
      ...(shutdownGracePeriodMs === undefined ? {} : { shutdownGracePeriodMs }),
      metrics,
    });
    worker.start();
    started = true;
    console.log(`Task worker ${worker.workerId} connected to ${worker.apiUrl.href}`);
    await waitForShutdownSignal();
  } finally {
    if (started && worker !== null) {
      await worker.stop();
    }
    await metrics.close();
  }
}

async function runRotateFernetKey(arguments_: readonly string[]): Promise<void> {
  if (arguments_.includes('--help') || arguments_.includes('-h')) {
    console.log(`Usage: ${cliName} rotate-fernet-key [--dry-run] [--yes] [--database URL]`);
    return;
  }
  for (const flag of ['--dry-run', '--yes']) {
    if (arguments_.filter((argument) => argument === flag).length > 1) throw new Error('Option "' + flag + '" must not be repeated.');
  }
  const dryRun = arguments_.includes('--dry-run');
  const confirmed = arguments_.includes('--yes');
  const options = parseOptions(arguments_.filter((argument) => argument !== '--dry-run' && argument !== '--yes'), ['database']);
  requireFernetKey();
  if (!dryRun) await confirmAction('Rotate encrypted metadata with the first configured Fernet key?', confirmed);
  const store = createMetadataStore(options.get('database'));
  try {
    const result = await store.rotateFernetKey(dryRun);
    console.log((dryRun ? 'Validated' : 'Rotated') + ' encrypted records');
    console.log('  Variables ' + result.variables);
    console.log('  Connections ' + result.connections);
    console.log('  Task trigger arguments ' + result.triggerArguments);
    console.log('  Connection test requests ' + result.connectionTests);
  } finally { await store.close(); }
}

async function runTaskStateStoreCommand(arguments_: readonly string[]): Promise<void> {
  const [subcommand, ...rest] = arguments_;
  if (subcommand !== 'clean') {
    throw new Error(`Use "${cliName} state-store clean" to remove expired task state entries.`);
  }
  const dryRunCount = rest.filter((argument) => argument === '--dry-run').length;
  if (dryRunCount > 1) {
    throw new Error('Option "--dry-run" must not be repeated.');
  }
  const dryRun = dryRunCount === 1;
  const options = parseOptions(rest.filter((argument) => argument !== '--dry-run'), ['database']);
  const metadataStore = createMetadataStore(options.get('database'));
  try {
    await metadataStore.initialize();
    if (dryRun) {
      const expiredEntries = await metadataStore.listExpiredTaskStateStoreEntries();
      if (expiredEntries.length === 0) {
        console.log('Nothing to delete.');
        return;
      }
      console.log(`Would delete ${expiredEntries.length} task state store row(s):\n`);
      for (const entry of expiredEntries) {
        console.log(
          `  DAG ${JSON.stringify(entry.dagId)}, run ${JSON.stringify(entry.runId)}, task ${JSON.stringify(entry.taskId)}, map_index ${entry.mapIndex}, key ${JSON.stringify(entry.key)}`,
        );
      }
      return;
    }
    const deletedCount = await metadataStore.cleanupExpiredTaskStateStoreEntries();
    console.log(`Deleted ${deletedCount} expired task state store row(s).`);
  } finally {
    await metadataStore.close();
  }
}

function getSqliteDatabaseFile(databaseUrl: string): string | null {
  if (!databaseUrl.startsWith('sqlite:')) {
    return null;
  }
  const filename = databaseUrl.slice('sqlite:'.length);
  const path = filename.startsWith('///')
    ? filename.replace(/^\/+/, '/')
    : filename.startsWith('//')
      ? filename.slice(2)
      : filename;
  return resolve(path);
}

function waitForShutdownSignal(): Promise<void> {
  return new Promise((resolveSignal) => {
    const shutdown = (): void => {
      process.off('SIGINT', shutdown);
      process.off('SIGTERM', shutdown);
      resolveSignal();
    };
    process.once('SIGINT', shutdown);
    process.once('SIGTERM', shutdown);
  });
}

function parseOptions(arguments_: readonly string[], allowedOptions: readonly string[]): Map<string, string> {
  const options = new Map<string, string>();
  for (let index = 0; index < arguments_.length; index += 1) {
    const argument = arguments_[index];
    if (argument === undefined || !argument.startsWith('--')) {
      throw new Error(`Unexpected argument "${String(argument)}".`);
    }
    const key = argument.slice(2);
    if (key.length === 0 || options.has(key)) {
      throw new Error(`Invalid or repeated option "${argument}".`);
    }
    const value = arguments_[index + 1];
    if (value === undefined || value.startsWith('--')) {
      throw new Error(`Option "${argument}" requires a value.`);
    }
    options.set(key, value);
    index += 1;
  }

  for (const key of options.keys()) {
    if (!allowedOptions.includes(key)) {
      throw new Error(`Unknown option "--${key}".`);
    }
  }

  return options;
}

function resolveProviderConfigPath(options: ReadonlyMap<string, string>): string | undefined {
  const configuredPath = options.get('provider-config') ?? process.env.AIRFLOW_TS_PROVIDER_CONFIG;
  return configuredPath === undefined ? undefined : resolve(configuredPath);
}

async function loadDagsFromFile(path: string): Promise<DAG[]> {
  if (getYamlDagsEnabled() && isYamlDagFile(path, getYamlDagExtensions())) {
    return parseYamlDags(path, await readFile(path, 'utf8'));
  }
  if (['.yaml', '.yml'].includes(extname(path).toLowerCase())) {
    throw new Error(getYamlDagsEnabled()
      ? 'Include this file extension in YAML_DAG_EXTENSIONS or the YAML importer configuration.'
      : 'Enable YAML DAGs with AIRFLOW__DAG_PROCESSOR__YAML_DAGS=True.');
  }
  const loadedModule = await importDagModule(path);
  if (typeof loadedModule !== 'object' || loadedModule === null) {
    throw new Error('DAG module "' + path + '" did not export a module object.');
  }
  return Object.values(loadedModule).filter((value): value is DAG => value instanceof DAG);
}

const serviceUsage: Readonly<Record<string, string>> = {
  'run': '<dag-file> [--dag-id <id>] [--parallelism <count>] [--run-id <id>] [--database <url>] [--provider-config <module.js>]',
  'api-server': '[--host <address>] [--port <number>] [--database <url>] [--provider-config <module.js>]',
  'scheduler': '[dag-module.{js,ts}|dag-folder] [--parallelism <count>] [--max-active-runs <count>] [--poll-interval <ms>] [--shutdown-grace-period <ms>] [--triggerer-mode <embedded|external>] [--triggerer-capacity <count>] [--task-runner <inline|process|execution-api>] [--api-url <url>] [--api-token <token>] [--execution-api-request-timeout <ms>] [--database <url>] [--provider-config <module.js>] [--bundle-cache-dir <path>]',
  'dag-processor': '[dag-folder] [--bundle-name NAME]... [--team-name NAME] [--poll-interval MS] [--bundle-cache-dir PATH] [--database URL] [--provider-config MODULE]',
  'worker': '[--api-url <url>] [--token <token>] [--worker-id <id>] [--parallelism <count>] [--poll-interval <ms>] [--shutdown-grace-period <ms>] [--executor <name>] [--queue <name>] [--bundle-root <path>] [--bundle-cache-dir <path>] [--provider-config <module.js>]',
  'state-store': 'clean [--dry-run] [--database <url>]',
};

function printUsage(): void {
  console.log('Usage:');
  console.log(`  ${cliName} dags <list|details|show|show-dependencies|delete|clear|reserialize|list-runs|state|trigger|pause|unpause|next-execution|list-import-errors|list-jobs> [options]`);
  console.log(`  ${cliName} tasks <list|state|states-for-dag-run|failed-deps|render|clear> [options]`);
  console.log(`  ${cliName} backfill <create|list|get|list-runs|pause|unpause|cancel> [options]`);
  console.log(`  ${cliName} assets <list|details|materialize> [options]`);
  console.log(`  ${cliName} config <list|get-value> [options]`);
  console.log(`  ${cliName} providers <list|get> [options]`);
  console.log(`  ${cliName} plugins [list|import-errors] [options]`);
  console.log(`  ${cliName} db <check|check-migrations|migrate> [options]`);
  console.log(`  ${cliName} pools <list|get|set|delete|import|export> [options]`);
  console.log(`  ${cliName} teams <list|create|delete|sync|verify|assign-bundle|unassign-bundle> [options]`);
  console.log(`  ${cliName} variables <list|get|set|delete|import|export> [options]`);
  console.log(`  ${cliName} connections <list|get|add|delete|import|export|test|create-default-connections> [options]`);
  console.log(`  ${cliName} rotate-fernet-key [--dry-run] [--yes] [--database URL]`);
  console.log(`  ${cliName} run ${serviceUsage['run']}`);
  console.log(`  ${cliName} api-server ${serviceUsage['api-server']}`);
  console.log(`  ${cliName} scheduler ${serviceUsage['scheduler']}`);
  console.log(`  ${cliName} triggerer [--team-name NAME] [--queues Q1,Q2] [--capacity N] [--poll-interval MS] [--lease-duration MS] [--database URL] [--provider-config MODULE] [--bundle-cache-dir PATH]`);
  console.log(`  ${cliName} dag-processor ${serviceUsage['dag-processor']}`);
  console.log(`  ${cliName} worker ${serviceUsage['worker']}`);
  console.log(`  ${cliName} state-store ${serviceUsage['state-store']}`);
  console.log('\nOptions:\n  -h, --help  Show this help\n  --version   Print the version');
}

main(process.argv.slice(2)).catch((error: unknown) => {
  const message = error instanceof Error ? error.message : String(error);
  console.error(`${cliName}: ${message}`);
  process.exitCode = 1;
});
