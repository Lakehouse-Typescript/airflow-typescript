import { AsyncLocalStorage } from 'node:async_hooks';

export interface AirflowParsingContext {
  readonly dagId: string | null;
  readonly taskId: string | null;
}

const parsingContextStorage = new AsyncLocalStorage<AirflowParsingContext>();

export function getParsingContext(): AirflowParsingContext {
  const context = parsingContextStorage.getStore();
  if (context !== undefined) {
    return context;
  }
  return Object.freeze({
    dagId: process.env._AIRFLOW_PARSING_CONTEXT_DAG_ID ?? null,
    taskId: process.env._AIRFLOW_PARSING_CONTEXT_TASK_ID ?? null,
  });
}

export function runWithParsingContext<T>(context: AirflowParsingContext, callback: () => T): T {
  return parsingContextStorage.run(Object.freeze({ ...context }), callback);
}
