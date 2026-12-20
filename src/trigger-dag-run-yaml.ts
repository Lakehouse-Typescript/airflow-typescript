import { triggerDagRunOperator } from './trigger-dag-run-operator.js';
import type { TriggerDagRunOperatorOptions } from './trigger-dag-run-operator.js';
import { durationMs } from './yaml-dag-options.js';
import type { YamlDagOperator } from './yaml-dag-registry.js';

const operator: YamlDagOperator = {
  templateFields: ['trigger_dag_id', 'trigger_run_id', 'logical_date', 'conf', 'wait_for_completion', 'skip_when_already_exists'],
  requiredFields: ['trigger_dag_id'],
  argumentNames: {
    trigger_dag_id: 'triggerDagId', trigger_run_id: 'triggerRunId', logical_date: 'triggerLogicalDate',
    wait_for_completion: 'waitForCompletion', skip_when_already_exists: 'skipWhenAlreadyExists', run_after: 'runAfter',
  },
  create(taskId, options, settings) {
    const supported = new Set([
      'run_after', 'reset_dag_run', 'poke_interval', 'allowed_states', 'failed_states',
      'fail_when_dag_is_paused', 'note', 'deferrable',
    ]);
    const unknown = Object.keys(settings).filter((key) => !supported.has(key));
    if (unknown.length > 0) throw new TypeError('Unsupported TriggerDagRunOperator arguments: ' + unknown.join(', ') + '.');
    const settings_ = {
      ...options,
      ...(settings.run_after === undefined ? {} : { runAfter: settings.run_after as string | null }),
      ...(settings.reset_dag_run === undefined ? {} : { resetDagRun: settings.reset_dag_run as boolean }),
      ...(settings.poke_interval === undefined ? {} : { pokeIntervalMs: durationMs(settings.poke_interval, 'poke_interval') }),
      ...(settings.allowed_states === undefined ? {} : { allowedStates: settings.allowed_states as Exclude<TriggerDagRunOperatorOptions['allowedStates'], undefined> }),
      ...(settings.failed_states === undefined ? {} : { failedStates: settings.failed_states as Exclude<TriggerDagRunOperatorOptions['failedStates'], undefined> }),
      ...(settings.fail_when_dag_is_paused === undefined ? {} : { failWhenDagIsPaused: settings.fail_when_dag_is_paused as boolean }),
      ...(settings.note === undefined ? {} : { note: settings.note as string | null }),
      ...(settings.deferrable === undefined ? {} : { deferrable: settings.deferrable as boolean }),
    } satisfies TriggerDagRunOperatorOptions;
    return triggerDagRunOperator(taskId, settings_);
  },
};

export const triggerDagRunYamlOperators: Readonly<Record<string, YamlDagOperator>> = Object.freeze({
  TriggerDagRunOperator: operator,
  'airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator': operator,
  'airflow.operators.trigger_dagrun.TriggerDagRunOperator': operator,
});
