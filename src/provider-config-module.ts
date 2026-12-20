import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

export async function loadProviderConfigModule(path?: string): Promise<Readonly<Record<string, unknown>>> {
  const configured = path ?? process.env.AIRFLOW_TS_PROVIDER_CONFIG;
  if (configured === undefined) return Object.freeze({});
  if (configured.trim().length === 0) throw new Error('The provider configuration path must not be empty.');
  const module: unknown = await import(pathToFileURL(resolve(configured)).href);
  if (typeof module !== 'object' || module === null) throw new Error('The provider configuration is invalid.');
  return module as Readonly<Record<string, unknown>>;
}
