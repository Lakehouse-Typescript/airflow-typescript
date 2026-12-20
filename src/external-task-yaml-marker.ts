import { externalTaskMarker } from './external-task-marker.js';
import type { YamlDagOperator } from './yaml-dag-registry.js';

const marker: YamlDagOperator = {
  templateFields: ['external_dag_id', 'external_task_id', 'logical_date'],
  requiredFields: ['external_dag_id', 'external_task_id'],
  argumentNames: {
    external_dag_id: 'externalDagId', external_task_id: 'externalTaskId', logical_date: 'targetLogicalDate',
  },
  create(taskId, options, arguments_) {
    if (Object.keys(arguments_).some((key) => key !== 'recursion_depth')) {
      throw new TypeError('ExternalTaskMarker accepts only recursion_depth and its template fields.');
    }
    return externalTaskMarker(taskId, {
      ...options,
      ...(arguments_.recursion_depth === undefined ? {} : { recursionDepth: arguments_.recursion_depth as number }),
    });
  },
};

export const externalYamlMarkers: Readonly<Record<string, YamlDagOperator>> = Object.freeze({
  ExternalTaskMarker: marker,
  'airflow.providers.standard.sensors.external_task.ExternalTaskMarker': marker,
  'airflow.sensors.external_task.ExternalTaskMarker': marker,
});
