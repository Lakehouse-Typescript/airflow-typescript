export interface AuthManagerUser {
  readonly username: string;
  readonly displayName?: string;
  readonly roles?: readonly string[];
  readonly attributes?: Readonly<Record<string, unknown>>;
}

export interface AuthManagerRequestContext {
  readonly method: string;
  readonly path: string;
  readonly url: string;
  readonly route: string;
  readonly params: Readonly<Record<string, unknown>>;
  readonly query: Readonly<Record<string, unknown>>;
  readonly headers: Readonly<Record<string, string | readonly string[] | undefined>>;
  readonly body?: unknown;
}

export interface AuthManagerToken {
  readonly accessToken: string;
  readonly tokenType?: string;
  readonly expiresInSeconds?: number;
}

export type AuthManagerTeamResource = 'pool' | 'variable' | 'connection' | 'dag' | 'asset';
export type AuthManagerTeamAction = 'read' | 'create' | 'update' | 'delete';

export interface AuthManagerTeamContext {
  readonly teamName: string;
  readonly resource: AuthManagerTeamResource;
  readonly action: AuthManagerTeamAction;
  readonly request: AuthManagerRequestContext;
}

export interface AuthManagerCliLoginMethods {
  readonly grantTypesSupported: readonly string[];
  readonly codeChallengeMethodsSupported: readonly string[];
  readonly authorizationEndpoint: string | null;
  readonly deviceAuthorizationEndpoint: string | null;
  readonly tokenEndpoint: string | null;
}

export interface AuthManager {
  authenticate(
    request: AuthManagerRequestContext,
  ): AuthManagerUser | null | Promise<AuthManagerUser | null>;
  authorizeRequest(
    user: AuthManagerUser,
    request: AuthManagerRequestContext,
  ): boolean | Promise<boolean>;
  authorizeTeam?(
    user: AuthManagerUser,
    context: AuthManagerTeamContext,
  ): boolean | Promise<boolean>;
  createAccessToken?(
    credentials: unknown,
    request: AuthManagerRequestContext,
  ): AuthManagerToken | null | Promise<AuthManagerToken | null>;
  getCliLoginMethods?(): AuthManagerCliLoginMethods | Promise<AuthManagerCliLoginMethods>;
}

export function serializeCliLoginMethods(methods?: AuthManagerCliLoginMethods) {
  const list = (values: readonly string[]): string[] => {
    if (!Array.isArray(values) || values.some((value) => typeof value !== 'string' || value.trim().length === 0)) {
      throw new TypeError('CLI login methods must contain non-empty strings.');
    }
    return [...values];
  };
  const endpoint = (value: string | null): string | null => {
    if (value === null) return null;
    if (typeof value !== 'string' || value.length === 0 || /[\s\\\u0000-\u001f\u007f]/.test(value) || value.startsWith('//')) {
      throw new TypeError('CLI login endpoints must be HTTP URLs or root-relative paths.');
    }
    let url: URL;
    try { url = new URL(value, value.startsWith('/') ? 'http://localhost' : undefined); }
    catch { throw new TypeError('CLI login endpoints must be HTTP URLs or root-relative paths.'); }
    if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password) {
      throw new TypeError('CLI login endpoints must be HTTP URLs or root-relative paths.');
    }
    return value;
  };
  return {
    grant_types_supported: list(methods?.grantTypesSupported ?? []),
    code_challenge_methods_supported: list(methods?.codeChallengeMethodsSupported ?? []),
    authorization_endpoint: endpoint(methods?.authorizationEndpoint ?? null),
    device_authorization_endpoint: endpoint(methods?.deviceAuthorizationEndpoint ?? null),
    token_endpoint: endpoint(methods?.tokenEndpoint ?? null),
  };
}
