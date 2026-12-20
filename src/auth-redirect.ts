export interface AuthRedirectContext {
  readonly baseUrl: string;
  readonly requestUrl: string;
}

export interface AuthRedirectProvider {
  getLoginUrl(context: AuthRedirectContext): string | Promise<string>;
  getLogoutUrl?(context: AuthRedirectContext): string | null | undefined | Promise<string | null | undefined>;
}
