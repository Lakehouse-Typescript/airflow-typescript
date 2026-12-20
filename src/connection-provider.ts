import type { ConnectionInput } from './storage/metadata-store.js';
import { validateConnectionInput } from './storage/metadata-store.js';
import type { ConnectionTestProvider } from './connection-testing.js';
import { cloneJsonValue } from './triggers.js';
import type { JsonValue } from './triggers.js';

export interface AirflowProviderMetadata {
  readonly packageName: string;
  readonly name?: string;
  readonly description: string;
  readonly version: string;
  readonly documentationUrl?: string | null;
  readonly providerInfo?: Readonly<Record<string, JsonValue>>;
}

export interface CollectedAirflowProviderMetadata {
  readonly packageName: string;
  readonly name: string;
  readonly description: string;
  readonly version: string;
  readonly documentationUrl: string | null;
  readonly providerInfo: Readonly<Record<string, JsonValue>>;
}

export interface ConnectionProvider {
  readonly name: string;
  readonly airflowProvider?: AirflowProviderMetadata;
  readonly defaultConnections?: readonly ConnectionInput[];
  readonly connectionTestProvider?: ConnectionTestProvider;
}

export function collectAirflowProviderMetadata(
  providers: readonly ConnectionProvider[] = [],
): readonly CollectedAirflowProviderMetadata[] {
  const packageNames = new Set<string>();
  const metadataEntries: CollectedAirflowProviderMetadata[] = [];

  for (const provider of providers) {
    const metadata = provider.airflowProvider;
    if (metadata === undefined) {
      continue;
    }
    if (metadata === null || typeof metadata !== 'object' || Array.isArray(metadata)) {
      throw new TypeError(`Connection provider "${provider.name}" airflowProvider metadata must be an object.`);
    }
    if (typeof metadata.packageName !== 'string' || metadata.packageName.trim().length === 0 ||
        metadata.packageName.length > 250) {
      throw new TypeError(`Connection provider "${provider.name}" packageName must contain 1 through 250 characters.`);
    }
    if (packageNames.has(metadata.packageName)) {
      throw new TypeError(`Airflow provider package "${metadata.packageName}" is registered more than once.`);
    }
    packageNames.add(metadata.packageName);
    if (typeof metadata.description !== 'string') {
      throw new TypeError(`Airflow provider "${metadata.packageName}" description must be a string.`);
    }
    if (typeof metadata.version !== 'string' || metadata.version.trim().length === 0) {
      throw new TypeError(`Airflow provider "${metadata.packageName}" version must be a non-empty string.`);
    }
    if (metadata.name !== undefined &&
        (typeof metadata.name !== 'string' || metadata.name.trim().length === 0)) {
      throw new TypeError(`Airflow provider "${metadata.packageName}" name must be a non-empty string.`);
    }
    const documentationUrl = metadata.documentationUrl ?? null;
    if (documentationUrl !== null && typeof documentationUrl !== 'string') {
      throw new TypeError(`Airflow provider "${metadata.packageName}" documentationUrl must be a string or null.`);
    }

    const clonedInfo = cloneJsonValue(metadata.providerInfo ?? {}, `Airflow provider "${metadata.packageName}" info`);
    if (!isJsonObject(clonedInfo)) {
      throw new TypeError(`Airflow provider "${metadata.packageName}" providerInfo must be a JSON object.`);
    }
    const providerInfo = Object.freeze({
      ...clonedInfo,
      package_name: metadata.packageName,
      name: metadata.name ?? provider.name,
      description: metadata.description,
      documentation_url: documentationUrl,
    });
    metadataEntries.push(Object.freeze({
      packageName: metadata.packageName,
      name: metadata.name ?? provider.name,
      description: metadata.description,
      version: metadata.version,
      documentationUrl,
      providerInfo,
    }));
  }

  metadataEntries.sort((left, right) => left.packageName < right.packageName ? -1 :
    left.packageName > right.packageName ? 1 : 0);
  return Object.freeze(metadataEntries);
}

function isJsonObject(value: JsonValue): value is Readonly<Record<string, JsonValue>> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

export function collectProviderDefaultConnections(
  providers: readonly ConnectionProvider[] = [],
): readonly ConnectionInput[] {
  const providerNames = new Set<string>();
  const connectionIds = new Map<string, string>();
  const defaults: ConnectionInput[] = [];

  for (const provider of providers) {
    if (provider === null || typeof provider !== 'object') {
      throw new TypeError('Connection providers must be objects.');
    }
    if (typeof provider.name !== 'string' || provider.name.trim().length === 0 || provider.name.length > 250) {
      throw new TypeError('Connection provider names must contain 1 through 250 characters.');
    }
    if (providerNames.has(provider.name)) {
      throw new TypeError(`Connection provider "${provider.name}" is registered more than once.`);
    }
    providerNames.add(provider.name);
    const providerDefaults = provider.defaultConnections ?? [];
    if (!Array.isArray(providerDefaults)) {
      throw new TypeError(`Connection provider "${provider.name}" must declare default connections as an array.`);
    }

    for (const input of providerDefaults) {
      validateConnectionInput(input);
      if (input.teamName != null) {
        throw new TypeError(`Connection provider "${provider.name}" default connections must be global.`);
      }
      const previousProvider = connectionIds.get(input.connectionId);
      if (previousProvider !== undefined) {
        throw new TypeError(
          `Connection providers "${previousProvider}" and "${provider.name}" both declare "${input.connectionId}".`,
        );
      }
      connectionIds.set(input.connectionId, provider.name);
      const copy = structuredClone(input);
      defaults.push(Object.freeze({
        ...copy,
        ...(copy.extra === undefined || copy.extra === null
          ? {}
          : { extra: Object.freeze({ ...copy.extra }) }),
      }));
    }
  }

  return Object.freeze(defaults);
}

export function collectProviderConnectionTestProviders(
  providers: readonly ConnectionProvider[] = [],
): readonly ConnectionTestProvider[] {
  return Object.freeze(providers.flatMap((provider) =>
    provider.connectionTestProvider === undefined ? [] : [provider.connectionTestProvider],
  ));
}
