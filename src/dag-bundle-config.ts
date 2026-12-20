import { homedir } from 'node:os';
import { resolve } from 'node:path';
import { getAirflowConfigEnvironmentValue } from './config.js';
import { validateTeamName } from './team-ownership.js';

export interface LocalDagBundleConfig {
  readonly name: string;
  readonly path: string;
  readonly teamName?: string;
}

const localBundleClass = 'airflow.dag_processing.bundles.local.LocalDagBundle';

export function getConfiguredDagBundles(): readonly LocalDagBundleConfig[] | undefined {
  const value = getAirflowConfigEnvironmentValue('dag_processor', 'dag_bundle_config_list')?.trim();
  if (value === undefined || value === '') return undefined;

  let entries: unknown;
  try {
    entries = JSON.parse(value);
  } catch (error) {
    throw new TypeError('AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST must be valid JSON.', { cause: error });
  }
  if (!Array.isArray(entries)) throw new TypeError('DAG bundle configuration must be a list.');

  const names = new Set<string>();
  return Object.freeze(entries.map((entry: unknown): LocalDagBundleConfig => {
    if (!isConfigObject(entry) || Object.keys(entry).some((key) =>
      !['name', 'classpath', 'kwargs', 'team_name'].includes(key))) {
      throw new TypeError('Each DAG bundle must contain a name and optional classpath, kwargs, and team_name.');
    }
    const { name, classpath, team_name: teamName } = entry;
    if (typeof name !== 'string' || !/^[A-Za-z0-9_.-]{1,250}$/.test(name) || name === '.' || name === '..') {
      throw new TypeError('DAG bundle names must contain 1 through 250 letters, digits, dots, underscores, or hyphens.');
    }
    if (names.has(name)) throw new TypeError('DAG bundle names must be unique.');
    names.add(name);
    if (classpath !== undefined && classpath !== localBundleClass) {
      throw new TypeError('Only the local DAG bundle class is supported.');
    }
    const kwargs = entry.kwargs === undefined ? {} : entry.kwargs;
    if (!isConfigObject(kwargs) || Object.keys(kwargs).some((key) => key !== 'path') ||
      (kwargs.path !== undefined && (typeof kwargs.path !== 'string' || kwargs.path.trim().length === 0))) {
      throw new TypeError('Local DAG bundle kwargs may contain only a non-empty path.');
    }
    if (teamName != null) {
      if (typeof teamName !== 'string') throw new TypeError('DAG bundle team_name must be a string or null.');
      validateTeamName(teamName);
    }
    return Object.freeze({
      name,
      path: resolve(typeof kwargs.path === 'string' ? kwargs.path : defaultDagFolder()),
      ...(typeof teamName === 'string' ? { teamName } : {}),
    });
  }));
}

export function defaultDagFolder(): string {
  const folder = getAirflowConfigEnvironmentValue('core', 'dags_folder');
  if (folder !== undefined && folder.trim().length === 0) throw new TypeError('The configured DAG folder must not be empty.');
  return folder ?? resolve(process.env.AIRFLOW_HOME ?? resolve(homedir(), 'airflow'), 'dags');
}

function isConfigObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
