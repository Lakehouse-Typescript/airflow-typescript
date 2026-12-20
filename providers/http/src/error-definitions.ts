export class HttpResponseError extends Error {
  readonly status: number;
  readonly statusText: string;

  constructor(response: Response) {
    super(
      `${response.status}:${response.statusText || 'HTTP request failed'}`,
    );
    this.name = 'HttpResponseError';
    this.status = response.status;
    this.statusText = response.statusText;
  }
}
