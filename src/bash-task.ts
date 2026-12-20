import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { constants } from 'node:fs';
import { access, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { delimiter, isAbsolute, join, resolve } from 'node:path';
import { StringDecoder } from 'node:string_decoder';
import { Task, TaskFailedError, TaskSkippedError, sensor } from './task.js';
import type { SensorOptions, TaskOptions } from './task.js';
import type { TaskContext } from './types.js';
import { isRenderedBashScript } from './templates.js';

export interface BashTaskOptions<T = string> extends Omit<TaskOptions, 'templateFields' | 'operatorName'> {
  readonly bashCommand?: string;
  readonly env?: Readonly<Record<string, string>> | null;
  readonly appendEnv?: boolean;
  readonly cwd?: string | null;
  readonly outputEncoding?: BufferEncoding;
  readonly skipOnExitCode?: number | readonly number[] | null;
  readonly outputProcessor?: (output: string) => T | Promise<T>;
}

export interface BashSensorOptions extends Omit<SensorOptions, 'templateFields' | 'operatorName'> {
  readonly bashCommand?: string;
  readonly env?: Readonly<Record<string, string>> | null;
  readonly appendEnv?: boolean;
  readonly cwd?: string | null;
  readonly outputEncoding?: BufferEncoding;
  readonly retryExitCode?: number | null;
}

export function bashTask<T>(
  taskId: string, options: BashTaskOptions<T> & { readonly outputProcessor: (output: string) => T | Promise<T> },
): Task<T>;
export function bashTask(taskId: string, options?: BashTaskOptions<string>): Task<string>;
export function bashTask(taskId: string, options: BashTaskOptions<unknown> = {}): Task<unknown> {
  const {
    bashCommand, env, cwd, appendEnv = false, outputEncoding = 'utf8', skipOnExitCode = 99,
    outputProcessor, ...taskOptions
  } = options;
  if (bashCommand !== undefined && typeof bashCommand !== 'string') throw new TypeError('bashCommand must be a string.');
  if (env != null && !isStringRecord(env)) throw new TypeError('Bash env must map names to strings.');
  if (cwd != null && typeof cwd !== 'string') throw new TypeError('Bash cwd must be a string.');
  if (typeof appendEnv !== 'boolean') throw new TypeError('appendEnv must be a boolean.');
  if (!Buffer.isEncoding(outputEncoding)) throw new TypeError('Unsupported Bash output encoding.');
  if (outputProcessor !== undefined && typeof outputProcessor !== 'function') {
    throw new TypeError('outputProcessor must be a function.');
  }
  const skipCodes = skipOnExitCode === null ? [] : typeof skipOnExitCode === 'number' ? [skipOnExitCode] : skipOnExitCode;
  if (!Array.isArray(skipCodes) || skipCodes.some((code) => !Number.isInteger(code) || code < 0 || code > 255)) {
    throw new RangeError('skipOnExitCode must contain exit codes from 0 through 255.');
  }
  const skippedCodes = new Set(skipCodes);
  const task = new Task<unknown>(taskId, async (context, arguments_) => {
    const result = await executeBash(context, arguments_.bashCommand, arguments_.env, arguments_.cwd, appendEnv, outputEncoding);
    if (skippedCodes.has(result.exitCode)) throw new TaskSkippedError('Bash command returned exit code ' + result.exitCode + '.');
    if (result.exitCode !== 0) throw new Error('Bash command returned non-zero exit code ' + result.exitCode + '.');
    return outputProcessor === undefined ? result.output : await outputProcessor(result.output);
  }, { ...taskOptions, operatorName: 'BashOperator', templateFields: ['bashCommand', 'env', 'cwd'] });
  const initial = {
    ...(bashCommand === undefined ? {} : { bashCommand }),
    ...(env === undefined ? {} : { env }),
    ...(cwd === undefined ? {} : { cwd }),
  };
  return Object.keys(initial).length === 0 ? task : task.partial(initial);
}

export function bashSensor(taskId: string, options: BashSensorOptions = {}): Task<boolean> {
  const {
    bashCommand, env, cwd, appendEnv = false, outputEncoding = 'utf8', retryExitCode = null,
    ...sensorOptions
  } = options;
  if (bashCommand !== undefined && typeof bashCommand !== 'string') throw new TypeError('bashCommand must be a string.');
  if (env != null && !isStringRecord(env)) throw new TypeError('Bash env must map names to strings.');
  if (cwd != null && typeof cwd !== 'string') throw new TypeError('Bash cwd must be a string.');
  if (typeof appendEnv !== 'boolean') throw new TypeError('appendEnv must be a boolean.');
  if (!Buffer.isEncoding(outputEncoding)) throw new TypeError('Unsupported Bash output encoding.');
  if (retryExitCode !== null && (!Number.isInteger(retryExitCode) || retryExitCode < 0 || retryExitCode > 255)) {
    throw new RangeError('retryExitCode must be an exit code from 0 through 255 or null.');
  }
  const task = sensor<boolean>(taskId, async (context, arguments_) => {
    const result = await executeBash(context, arguments_.bashCommand, arguments_.env, arguments_.cwd,
      appendEnv, outputEncoding);
    if (result.exitCode === 0) return true;
    if (retryExitCode !== null && result.exitCode !== retryExitCode) {
      throw new TaskFailedError('Bash sensor command returned exit code ' + result.exitCode + '.');
    }
    return false;
  }, { ...sensorOptions, operatorName: 'BashSensor', templateFields: ['bashCommand', 'env', 'cwd'] });
  const initial = {
    ...(bashCommand === undefined ? {} : { bashCommand }),
    ...(env === undefined ? {} : { env }),
    ...(cwd === undefined ? {} : { cwd }),
  };
  return Object.keys(initial).length === 0 ? task : task.partial(initial);
}

async function executeBash(
  context: TaskContext,
  commandValue: unknown,
  environmentValue: unknown,
  cwdValue: unknown,
  appendEnv: boolean,
  outputEncoding: BufferEncoding,
): Promise<{ readonly exitCode: number; readonly output: string }> {
  const command = commandValue;
  const workingDirectory = cwdValue ?? null;
  const environment = environmentValue ?? null;
  if (typeof command !== 'string') throw new TypeError('Bash task requires a string bashCommand.');
  if (workingDirectory !== null && typeof workingDirectory !== 'string') throw new TypeError('Bash cwd must be a string.');
  if (environment !== null && !isStringRecord(environment)) throw new TypeError('Bash env must map names to strings.');
  const envVars: NodeJS.ProcessEnv = {
    ...(environment === null || appendEnv ? process.env : {}),
    ...(environment ?? {}),
    ...bashContextEnvironment(context),
  };
  context.signal?.throwIfAborted();
  const temporaryDirectory = workingDirectory === null ? await mkdtemp(join(tmpdir(), 'airflow-bash-')) : null;
  const directory = resolve(workingDirectory ?? temporaryDirectory!);
  let scriptFile: string | null = null;
  try {
    let argumentsList = ['-c', command];
    if (isRenderedBashScript(context)) {
      const filename = join(directory, '.airflow-' + randomUUID() + '.sh');
      await writeFile(filename, command, { flag: 'wx', mode: 0o600 });
      scriptFile = filename;
      argumentsList = [filename];
    }
    const bash = await findBash();
    return await runBash(bash, argumentsList, directory, envVars, outputEncoding, context.signal);
  } finally {
    if (scriptFile !== null) await rm(scriptFile, { force: true });
    if (temporaryDirectory !== null) await rm(temporaryDirectory, { recursive: true, force: true });
  }
}

function isStringRecord(value: unknown): value is Readonly<Record<string, string>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    Object.values(value).every((item) => typeof item === 'string');
}

function bashContextEnvironment(context: TaskContext): NodeJS.ProcessEnv {
  const date = context.logicalDate?.toISOString();
  return {
    AIRFLOW_CTX_DAG_ID: context.dagId,
    AIRFLOW_CTX_TASK_ID: context.taskId,
    AIRFLOW_CTX_DAG_RUN_ID: context.runId,
    AIRFLOW_CTX_TRY_NUMBER: String(context.tryNumber),
    AIRFLOW_CTX_MAP_INDEX: String(context.mapIndex),
    ...(date === undefined ? {} : { AIRFLOW_CTX_EXECUTION_DATE: date, AIRFLOW_CTX_LOGICAL_DATE: date }),
  };
}

async function findBash(): Promise<string> {
  for (const directory of (process.env.PATH ?? '/usr/bin:/bin').split(delimiter)) {
    const candidate = join(directory || '.', 'bash');
    try {
      await access(candidate, constants.X_OK);
      return isAbsolute(candidate) ? candidate : join(process.cwd(), candidate);
    } catch { /* Try the next PATH entry. */ }
  }
  return 'bash';
}

async function runBash(
  executable: string, args: readonly string[], cwd: string, env: NodeJS.ProcessEnv,
  encoding: BufferEncoding, signal?: AbortSignal,
): Promise<{ readonly exitCode: number; readonly output: string }> {
  signal?.throwIfAborted();
  return await new Promise((resolve, reject) => {
    // Merge the streams in the child so the last output line follows shell order.
    const mergeStreams = process.platform !== 'win32';
    const child = spawn(mergeStreams ? '/bin/sh' : executable,
      mergeStreams ? ['-c', 'exec "$@" 2>&1', 'airflow-bash', executable, ...args] : [...args], {
      cwd, env, detached: process.platform !== 'win32', stdio: ['ignore', 'pipe', 'pipe'],
    });
    let lastLine = '';
    let killTimer: NodeJS.Timeout | undefined;
    let aborted = false;
    const terminate = (terminationSignal: NodeJS.Signals): void => {
      if (child.pid === undefined) return;
      try {
        if (process.platform === 'win32') child.kill(terminationSignal);
        else process.kill(-child.pid, terminationSignal);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ESRCH') throw error;
      }
    };
    const abort = (): void => {
      if (aborted) return;
      aborted = true;
      terminate('SIGTERM');
      killTimer = setTimeout(() => terminate('SIGKILL'), 1_000);
      killTimer.unref();
    };
    signal?.addEventListener('abort', abort, { once: true });
    if (signal?.aborted) abort();
    const consume = (stream: NodeJS.ReadableStream): void => {
      const decoder = new StringDecoder(encoding);
      let pending = '';
      const append = (text: string): void => {
        pending += text;
        let newline: number;
        while ((newline = pending.indexOf('\n')) >= 0) {
          lastLine = pending.slice(0, newline).trimEnd();
          console.log(lastLine);
          pending = pending.slice(newline + 1);
        }
      };
      stream.on('data', (chunk: Buffer) => append(decoder.write(chunk)));
      stream.on('end', () => {
        append(decoder.end());
        if (pending.length > 0) {
          lastLine = pending.trimEnd();
          console.log(lastLine);
        }
      });
    };
    consume(child.stdout);
    consume(child.stderr);
    child.once('error', reject);
    child.once('close', (code, exitSignal) => {
      signal?.removeEventListener('abort', abort);
      if (killTimer !== undefined) clearTimeout(killTimer);
      if (aborted) {
        terminate('SIGKILL');
        reject(signal?.reason ?? new Error('Bash task was aborted.'));
      }
      else if (code === null) reject(new Error('Bash command terminated with signal ' + String(exitSignal) + '.'));
      else resolve({ exitCode: code, output: lastLine });
    });
  });
}
