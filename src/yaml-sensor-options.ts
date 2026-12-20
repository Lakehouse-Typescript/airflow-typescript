import { getDefaultDeferrable } from './config.js';
import type { SensorOptions } from './task.js';
import { durationMs } from './yaml-dag-options.js';

export function yamlSensorOptions(
  settings: Readonly<Record<string, unknown>>, asyncByDefault = false,
): { readonly deferrable: boolean; readonly sensorOptions: SensorOptions } {
  const allowed = [
    'deferrable', 'poke_interval', 'timeout', 'mode', 'soft_fail', 'silent_fail', 'never_fail',
    'exponential_backoff', 'max_wait',
  ];
  const unknown = Object.keys(settings).filter((key) => !allowed.includes(key));
  if (unknown.length > 0) throw new TypeError('Unsupported sensor arguments: ' + unknown.join(', ') + '.');
  const boolean = (key: string, fallback = false): boolean => {
    const value = settings[key] ?? fallback;
    if (typeof value !== 'boolean') throw new TypeError(key + ' must be a boolean.');
    return value;
  };
  const mode = settings.mode ?? 'poke';
  if (mode !== 'poke' && mode !== 'reschedule') throw new TypeError('Sensor mode must be poke or reschedule.');
  const deferrable = settings.deferrable == null
    ? asyncByDefault || getDefaultDeferrable() : boolean('deferrable');
  const sensorOptions: SensorOptions = {
    mode,
    ...(settings.poke_interval == null ? {} : { pokeIntervalMs: durationMs(settings.poke_interval, 'poke_interval') }),
    ...(settings.timeout == null ? {} : { timeoutMs: durationMs(settings.timeout, 'timeout') }),
    ...(settings.max_wait == null ? {} : { maxWaitMs: durationMs(settings.max_wait, 'max_wait') }),
    softFail: boolean('soft_fail'), silentFail: boolean('silent_fail'), neverFail: boolean('never_fail'),
    exponentialBackoff: boolean('exponential_backoff'),
  };
  return {
    deferrable: (asyncByDefault || deferrable) && !sensorOptions.silentFail &&
      !sensorOptions.neverFail && !sensorOptions.exponentialBackoff,
    sensorOptions,
  };
}
