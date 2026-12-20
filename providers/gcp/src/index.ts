import { GoogleAuth, Impersonated } from 'google-auth-library';
import type { GoogleAuthOptions } from 'google-auth-library';
import type { ConnectionResult } from 'airflow-typescript';

export const DEFAULT_GCP_CONN_ID = 'google_cloud_default';
const CLOUD_PLATFORM_SCOPE = 'https://www.googleapis.com/auth/cloud-platform';

export type GoogleCloudNativeAuthOptions = Pick<
  GoogleAuthOptions,
  'projectId' | 'keyFilename' | 'credentials' | 'scopes' | 'apiKey' | 'universeDomain' | 'clientOptions'
>;

export interface GoogleCloudAuthOverrides {
  readonly projectId?: string | null;
  readonly quotaProjectId?: string | null;
  readonly impersonationChain?: string | readonly string[] | null;
}

export interface GoogleCloudAuthConfiguration {
  readonly projectId: string | null;
  readonly googleAuthOptions: GoogleCloudNativeAuthOptions;
  readonly quotaProjectId: string | null;
  readonly impersonationChain: readonly string[] | null;
  readonly nativeAuthClientProvided: boolean;
}

export function readGoogleCloudAuthConfiguration(
  connection: ConnectionResult,
  overrides: GoogleCloudAuthOverrides = {},
  nativeOptions: GoogleCloudNativeAuthOptions = {},
  nativeAuthClientProvided = false,
): GoogleCloudAuthConfiguration {
  validateGoogleCloudConnection(connection);
  const extra = connection.extra ?? {};
  const keyPath = stringExtra(extra, 'key_path');
  const credentialConfigFile = readCredentialConfigFile(stringExtra(extra, 'credential_config_file'));
  const keyfileCredentials = readServiceAccountCredentials(extra.keyfile_dict);
  const credentialSourceCount = Number(keyPath !== null) +
    Number(credentialConfigFile !== null) + Number(keyfileCredentials !== null);
  if (credentialSourceCount > 1) {
    throw new TypeError(
      'Set Google Cloud credentials using only one of key_path, credential_config_file, or keyfile_dict.',
    );
  }

  const projectFromExtra = stringExtra(extra, 'project') ?? stringExtra(extra, 'project_id');
  const connectionCredentials = keyfileCredentials ?? credentialConfigFile?.credentials ?? null;
  const nativeCredentialOverride = nativeAuthClientProvided || nativeOptions.credentials !== undefined ||
    nativeOptions.keyFilename !== undefined;
  const effectiveCredentials = nativeCredentialOverride
    ? nativeOptions.credentials
    : connectionCredentials;
  const credentialProject = isRecord(effectiveCredentials) &&
      typeof effectiveCredentials.project_id === 'string'
    ? effectiveCredentials.project_id
    : null;
  const projectId = nativeOptions.projectId ?? overrides.projectId ?? projectFromExtra ?? credentialProject;
  const extraQuotaProjectId = stringExtra(extra, 'quota_project_id');
  const nativeQuotaProjectId = nativeOptions.clientOptions?.quotaProjectId;
  const quotaProjectId = nativeQuotaProjectId ?? overrides.quotaProjectId ?? extraQuotaProjectId;
  const scopes = nativeOptions.scopes ?? readScopes(extra.scope);
  const apiKey = nativeOptions.apiKey ?? stringExtra(extra, 'api_key');
  const universeDomain = nativeOptions.universeDomain ?? stringExtra(extra, 'universe_domain');
  const keyFilename = nativeOptions.keyFilename ?? (nativeCredentialOverride
    ? null
    : keyPath ?? credentialConfigFile?.path ?? null);
  const credentials = nativeOptions.credentials ?? (nativeCredentialOverride ? null : connectionCredentials);
  const clientOptions = {
    ...(nativeOptions.clientOptions ?? {}),
    ...(quotaProjectId === null ? {} : { quotaProjectId }),
  };
  const googleAuthOptions: GoogleCloudNativeAuthOptions = {
    ...(projectId === null ? {} : { projectId }),
    ...(keyFilename === null ? {} : { keyFilename }),
    ...(credentials === null ? {} : { credentials }),
    ...(scopes === null ? {} : { scopes }),
    ...(apiKey === null ? {} : { apiKey }),
    ...(universeDomain === null ? {} : { universeDomain }),
    ...(Object.keys(clientOptions).length === 0 ? {} : { clientOptions }),
  };

  if (apiKey !== null && (credentials !== null || keyFilename !== null)) {
    throw new TypeError('Google Cloud API-key authentication cannot be combined with credential files or objects.');
  }
  const impersonationChain = overrides.impersonationChain === undefined
    ? readGoogleCloudImpersonationChain(extra.impersonation_chain)
    : readGoogleCloudImpersonationChain(overrides.impersonationChain);
  if (impersonationChain !== null && apiKey !== null && !nativeAuthClientProvided) {
    throw new TypeError('Google Cloud API-key authentication cannot be combined with impersonation_chain.');
  }

  return Object.freeze({
    projectId,
    googleAuthOptions: Object.freeze(googleAuthOptions),
    quotaProjectId,
    impersonationChain,
    nativeAuthClientProvided,
  });
}

export async function createGoogleCloudAuthClient(
  configuration: GoogleCloudAuthConfiguration,
): Promise<GoogleAuthOptions['authClient'] | undefined> {
  if (configuration.nativeAuthClientProvided) {
    return undefined;
  }
  if (configuration.impersonationChain === null && configuration.quotaProjectId === null) {
    return undefined;
  }
  const googleAuth = new GoogleAuth(configuration.googleAuthOptions);
  if (configuration.impersonationChain === null) {
    return await googleAuth.getClient();
  }

  const sourceClient = await googleAuth.getClient();
  const targetPrincipal = configuration.impersonationChain.at(-1);
  if (targetPrincipal === undefined) {
    throw new TypeError('Google Cloud impersonation_chain must include a target service account.');
  }
  return new Impersonated({
    sourceClient,
    targetPrincipal,
    delegates: configuration.impersonationChain.slice(0, -1),
    targetScopes: readTargetScopes(configuration.googleAuthOptions.scopes),
    ...(configuration.quotaProjectId === null ? {} : { quotaProjectId: configuration.quotaProjectId }),
  });
}

function readCredentialConfigFile(value: string | null): {
  readonly path: string | null;
  readonly credentials: GoogleAuthOptions['credentials'] | null;
} | null {
  if (value === null) {
    return null;
  }
  const content = value.trim();
  if (!content.startsWith('{')) {
    return { path: value, credentials: null };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(content) as unknown;
  } catch {
    throw new TypeError('Google Cloud credential_config_file must contain valid JSON or a file path.');
  }
  if (!isRecord(parsed) || typeof parsed.type !== 'string') {
    throw new TypeError('Google Cloud credential_config_file must contain a supported credential configuration.');
  }
  try {
    new GoogleAuth().fromJSON(parsed as Parameters<GoogleAuth['fromJSON']>[0]);
  } catch {
    throw new TypeError('Google Cloud credential_config_file must contain a supported credential configuration.');
  }
  return {
    path: null,
    credentials: parsed as GoogleAuthOptions['credentials'],
  };
}

function readServiceAccountCredentials(value: unknown): GoogleAuthOptions['credentials'] | null {
  if (value === undefined || value === null || value === '') {
    return null;
  }
  let credentials: unknown = value;
  if (typeof value === 'string') {
    try {
      credentials = JSON.parse(value) as unknown;
    } catch {
      throw new TypeError('Google Cloud keyfile_dict must contain valid JSON.');
    }
  }
  if (!isRecord(credentials) ||
      (credentials.type !== undefined && credentials.type !== 'service_account') ||
      typeof credentials.client_email !== 'string' || credentials.client_email.trim().length === 0 ||
      typeof credentials.private_key !== 'string' || credentials.private_key.trim().length === 0) {
    throw new TypeError('Google Cloud keyfile_dict must be a service account JSON object.');
  }
  return credentials as GoogleAuthOptions['credentials'];
}

function readScopes(value: unknown): string | string[] | null {
  if (value === undefined || value === null || value === '') {
    return null;
  }
  if (typeof value === 'string') {
    const scopes = value.split(',').map((scope) => scope.trim()).filter((scope) => scope.length > 0);
    if (scopes.length === 0) {
      throw new TypeError('Google Cloud connection extra "scope" must include at least one scope.');
    }
    return scopes;
  }
  if (Array.isArray(value) && value.every((scope) => typeof scope === 'string' && scope.trim().length > 0)) {
    return value.map((scope) => scope.trim());
  }
  throw new TypeError('Google Cloud connection extra "scope" must be a string or array of strings.');
}

export function readGoogleCloudImpersonationChain(value: unknown): readonly string[] | null {
  if (value === undefined || value === null || value === '') {
    return null;
  }
  const chain = typeof value === 'string'
    ? value.split(',').map((principal) => principal.trim())
    : Array.isArray(value)
      ? value.map((principal) => typeof principal === 'string' ? principal.trim() : '')
      : null;
  if (chain === null || chain.length === 0 || chain.some((principal) => principal.length === 0)) {
    throw new TypeError('Google Cloud impersonation_chain must be a service-account email or a non-empty list.');
  }
  return Object.freeze(chain);
}

function readTargetScopes(scopes: GoogleAuthOptions['scopes']): string[] {
  if (scopes === undefined) {
    return [CLOUD_PLATFORM_SCOPE];
  }
  const values = typeof scopes === 'string'
    ? scopes.split(/[\s,]+/u).filter((scope) => scope.length > 0)
    : [...scopes];
  if (values.length === 0 || values.some((scope) => scope.trim().length === 0)) {
    throw new TypeError('Google Cloud impersonation requires at least one non-empty scope.');
  }
  return values;
}

function stringExtra(extra: Readonly<Record<string, unknown>>, key: string): string | null {
  const value = extra[key];
  if (value === undefined || value === null || value === '') {
    return null;
  }
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError('Google Cloud connection extra "' + key + '" must be a non-empty string.');
  }
  return value;
}

function validateGoogleCloudConnection(connection: ConnectionResult): void {
  const type = connection.type.trim().toLowerCase();
  if (!['google_cloud_platform', 'google-cloud-platform', 'gcpbigquery'].includes(type)) {
    throw new TypeError(
      'Connection "' + connection.id + '" has type "' + connection.type + '"; a Google Cloud connection is required.',
    );
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}
