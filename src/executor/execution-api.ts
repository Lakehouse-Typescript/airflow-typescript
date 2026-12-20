import { createHash } from 'node:crypto';
import { deserialize, serialize } from 'node:v8';

export const EXECUTION_PAYLOAD_INLINE_LIMIT = 15 * 1024 * 1024;
export const EXECUTION_PAYLOAD_CHUNK_SIZE = 8 * 1024 * 1024;

export function encodeExecutionPayload(value: unknown): string {
  return serialize(value).toString('base64');
}

export function decodeExecutionPayload<T>(value: string): T {
  if (typeof value !== 'string' || value.length === 0) {
    throw new TypeError('Execution payload must be a non-empty serialized value.');
  }
  try {
    return deserialize(Buffer.from(value, 'base64')) as T;
  } catch (error) {
    throw new TypeError('Execution payload could not be decoded.', { cause: error });
  }
}

export function executionPayloadSha256(value: string): string {
  return createHash('sha256').update(value, 'ascii').digest('hex');
}

export function decodeExecutionPayloadChunks<T>(chunks: readonly string[], expectedSha256: string): T {
  if (chunks.length === 0 || !/^[0-9a-f]{64}$/.test(expectedSha256)) {
    throw new TypeError('Execution payload chunks are invalid.');
  }
  const hash = createHash('sha256');
  const buffers: Buffer[] = [];
  for (const [index, chunk] of chunks.entries()) {
    validateExecutionPayloadChunk(chunk, index, chunks.length);
    hash.update(chunk, 'ascii');
    buffers.push(Buffer.from(chunk, 'base64'));
  }
  if (hash.digest('hex') !== expectedSha256) {
    throw new TypeError('Execution payload chunks failed integrity verification.');
  }
  return deserializeExecutionPayloadChunks<T>(buffers);
}

export async function decodeExecutionPayloadChunkStream<T>(
  chunks: AsyncIterable<string>,
  expectedChunkCount: number,
  expectedSha256: string,
): Promise<T> {
  if (!Number.isSafeInteger(expectedChunkCount) || expectedChunkCount < 1 ||
      !/^[0-9a-f]{64}$/.test(expectedSha256)) {
    throw new TypeError('Execution payload chunks are invalid.');
  }
  const hash = createHash('sha256');
  const buffers: Buffer[] = [];
  let chunkIndex = 0;
  for await (const chunk of chunks) {
    if (chunkIndex >= expectedChunkCount) {
      throw new TypeError('Execution payload chunks are incomplete.');
    }
    validateExecutionPayloadChunk(chunk, chunkIndex, expectedChunkCount);
    hash.update(chunk, 'ascii');
    buffers.push(Buffer.from(chunk, 'base64'));
    chunkIndex++;
  }
  if (chunkIndex !== expectedChunkCount) {
    throw new TypeError('Execution payload chunks are incomplete.');
  }
  if (hash.digest('hex') !== expectedSha256) {
    throw new TypeError('Execution payload chunks failed integrity verification.');
  }
  return deserializeExecutionPayloadChunks<T>(buffers);
}

export function isValidExecutionPayloadChunk(chunk: unknown, index: number, chunkCount: number): chunk is string {
  if (typeof chunk !== 'string' || chunk.length === 0 || chunk.length > EXECUTION_PAYLOAD_CHUNK_SIZE ||
      chunk.length % 4 !== 0 || /[^A-Za-z0-9+/=]/.test(chunk)) return false;
  const padding = chunk.indexOf('=');
  if (padding !== -1 && padding !== chunk.length - 1 &&
      (padding !== chunk.length - 2 || chunk[padding + 1] !== '=')) return false;
  return index >= chunkCount - 1 || (chunk.length === EXECUTION_PAYLOAD_CHUNK_SIZE && padding === -1);
}

function validateExecutionPayloadChunk(chunk: unknown, index: number, chunkCount: number): asserts chunk is string {
  if (!isValidExecutionPayloadChunk(chunk, index, chunkCount)) {
    throw new TypeError('Execution payload chunks are incomplete.');
  }
}

function deserializeExecutionPayloadChunks<T>(buffers: readonly Buffer[]): T {
  try {
    return deserialize(Buffer.concat(buffers)) as T;
  } catch (error) {
    throw new TypeError('Execution payload could not be decoded.', { cause: error });
  }
}

export type TaskExecutionContext = import('./task-runner.js').TaskWorkerRequest['context'];

export type TaskExecutionPayload =
  | {
      readonly kind?: 'task';
      readonly context: TaskExecutionContext;
      readonly arguments_: Readonly<Record<string, unknown>>;
    }
  | {
      readonly kind: 'task_callback';
      readonly callbackType: import('./task-runner.js').TaskCallbackType;
      readonly context: TaskExecutionContext;
    }
  | {
      readonly kind: 'dag_callback';
      readonly callbackType: import('./task-runner.js').DagCallbackType;
      readonly context: TaskExecutionContext;
    }
  | {
      readonly kind: 'retry_policy';
      readonly error: import('./task-runner.js').TaskWorkerError;
      readonly tryNumber: number;
      readonly maxTries: number;
      readonly context: TaskExecutionContext;
    }
  | {
      readonly kind: 'render_map_index';
      readonly arguments_: Readonly<Record<string, unknown>>;
      readonly context: TaskExecutionContext;
    }
  | {
      readonly kind: 'deadline_callback';
      readonly deadlineName: string;
      readonly context: import('../deadlines.js').DeadlineRunContext;
    }
  | {
      readonly kind: 'async_deadline_callback';
      readonly deadlineName: string;
      readonly context: import('../deadlines.js').DeadlineRunContext;
    };
