import type { DagRun, TaskInstance } from './types.js';

export interface ExternalLogUrlContext {
  readonly dagRun: DagRun;
  readonly dagRunConf: Readonly<Record<string, unknown>>;
  readonly taskInstance: TaskInstance;
  readonly tryNumber: number;
}

export type ExternalLogUrlProvider = (
  context: ExternalLogUrlContext,
) => string | null | Promise<string | null>;
