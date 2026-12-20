import { createTemporalSensor } from './temporal-sensor.js';
import type { YamlDagOperator } from './yaml-dag-registry.js';
import { yamlSensorOptions } from './yaml-sensor-options.js';

type TemporalSensorKind = 'dateTime' | 'time' | 'delta' | 'wait';

function temporalSensor(kind: TemporalSensorKind, asyncByDefault = false): YamlDagOperator {
  const field = kind === 'delta' ? 'delta' : kind === 'wait' ? 'time_to_wait' : 'target_time';
  const argument = kind === 'delta' ? 'delta' : kind === 'wait' ? 'timeToWait' : 'targetTime';
  return {
    templateFields: [field],
    requiredFields: [field],
    argumentNames: { [field]: argument },
    create(taskId, options, settings, dag) {
      const { deferrable, sensorOptions } = yamlSensorOptions(settings, asyncByDefault);
      return createTemporalSensor(taskId, kind, { ...options, ...sensorOptions, deferrable }, dag?.timezone ?? 'UTC');
    },
  };
}

const dateTime = temporalSensor('dateTime');
const time = temporalSensor('time');
const delta = temporalSensor('delta');
const wait = temporalSensor('wait');
const dateTimeAsync = temporalSensor('dateTime', true);
const timeAsync = temporalSensor('time', true);
const deltaAsync = temporalSensor('delta', true);

export const temporalYamlSensors: Readonly<Record<string, YamlDagOperator>> = Object.freeze({
  DateTimeSensor: dateTime,
  'airflow.providers.standard.sensors.date_time.DateTimeSensor': dateTime,
  'airflow.sensors.date_time.DateTimeSensor': dateTime,
  DateTimeSensorAsync: dateTimeAsync,
  'airflow.providers.standard.sensors.date_time.DateTimeSensorAsync': dateTimeAsync,
  TimeSensor: time,
  'airflow.providers.standard.sensors.time.TimeSensor': time,
  'airflow.sensors.time_sensor.TimeSensor': time,
  TimeSensorAsync: timeAsync,
  'airflow.providers.standard.sensors.time.TimeSensorAsync': timeAsync,
  TimeDeltaSensor: delta,
  'airflow.providers.standard.sensors.time_delta.TimeDeltaSensor': delta,
  'airflow.sensors.time_delta.TimeDeltaSensor': delta,
  TimeDeltaSensorAsync: deltaAsync,
  'airflow.providers.standard.sensors.time_delta.TimeDeltaSensorAsync': deltaAsync,
  WaitSensor: wait,
  'airflow.providers.standard.sensors.time_delta.WaitSensor': wait,
});
