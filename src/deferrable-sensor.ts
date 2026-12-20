import { setTimeout as sleep } from 'node:timers/promises';
import { getDefaultSensorTimeoutMs } from './config.js';
import { sensor } from './task.js';
import type { SensorOptions, Task } from './task.js';
import { cloneJsonValue, normalizeTriggerSpecification } from './triggers.js';
import type { JsonValue, TriggerContext, TriggerFactory } from './triggers.js';
import type { TaskContext } from './types.js';

export type DeferrableSensorPoke = (
  context: TaskContext,
  arguments_: Readonly<Record<string, unknown>>,
) => boolean | Promise<boolean>;

export type PollingSensorTriggerPoke = (
  context: TriggerContext,
  arguments_: Readonly<Record<string, JsonValue>>,
  configuration: JsonValue,
  signal: AbortSignal,
) => boolean | Promise<boolean>;

export function deferrableSensor(
  taskId: string,
  poke: DeferrableSensorPoke,
  options: SensorOptions,
  triggerType: string,
  configuration: JsonValue = null,
): Task<unknown> {
  normalizeTriggerSpecification({ type: triggerType, args: {} });
  const timeoutMs = options.timeoutMs ?? getDefaultSensorTimeoutMs();
  const pokeIntervalMs = options.pokeIntervalMs ?? 60_000;
  const savedConfiguration = cloneJsonValue(configuration, 'Sensor trigger configuration');
  return sensor(taskId, async (context, arguments_) => {
    if (context.triggerEvent !== undefined) {
      const event = context.triggerEvent;
      if (!isJsonRecord(event) || event.type !== triggerType || event.status !== 'success') {
        throw new Error('The sensor received an unexpected trigger event.');
      }
      return true;
    }
    if (await poke(context, arguments_)) return true;
    const elapsedMs = Math.max(0, Date.now() - (context.taskInstance.startDate?.getTime() ?? Date.now()));
    const remainingMs = timeoutMs - elapsedMs;
    if (remainingMs < 1) return false;
    return context.defer({
      type: triggerType,
      args: {
        arguments: cloneJsonValue(arguments_, 'Sensor trigger arguments'),
        configuration: savedConfiguration,
        pokeIntervalMs,
      },
    }, {
      timeoutMs: remainingMs,
      timeoutError: {
        name: 'SensorTimeoutError',
        message: `Sensor task "${context.taskId}" timed out after ${timeoutMs}ms.`,
      },
    });
  }, options);
}

export function createPollingSensorTrigger(type: string, poke: PollingSensorTriggerPoke): TriggerFactory {
  normalizeTriggerSpecification({ type, args: {} });
  if (typeof poke !== 'function') throw new TypeError('A polling sensor trigger requires a poke function.');
  return (args, context) => {
    const arguments_ = args.arguments;
    const interval = args.pokeIntervalMs;
    const configuration = args.configuration;
    if (context === undefined || !isJsonRecord(arguments_) || configuration === undefined ||
        typeof interval !== 'number' || !Number.isSafeInteger(interval) || interval < 1) {
      throw new TypeError('A polling sensor trigger requires a connection context, arguments, configuration and interval.');
    }
    return {
      async run(signal): Promise<JsonValue> {
        while (true) {
          let remaining = interval;
          while (remaining > 0) {
            const duration = Math.min(remaining, 2_147_483_647);
            await sleep(duration, undefined, { signal });
            remaining -= duration;
          }
          signal.throwIfAborted();
          const done = await poke(context, arguments_, configuration, signal);
          signal.throwIfAborted();
          if (done) return { type, status: 'success' };
        }
      },
    };
  };
}

function isJsonRecord(value: JsonValue | undefined): value is Readonly<Record<string, JsonValue>> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
