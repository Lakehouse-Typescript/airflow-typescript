import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import {
  decodeExecutionPayload, decodeExecutionPayloadChunkStream, decodeExecutionPayloadChunks, encodeExecutionPayload,
  EXECUTION_PAYLOAD_CHUNK_SIZE, executionPayloadSha256, isValidExecutionPayloadChunk,
} from '../dist/executor/execution-api.js';

test('execution payload decoding reports invalid and incomplete values', async () => {
  const payload = encodeExecutionPayload({ value: 42 });
  const hash = executionPayloadSha256(payload);
  const invalidHash = '0'.repeat(64);
  const invalidPayload = 'AAAA';
  const invalidPayloadHash = executionPayloadSha256(invalidPayload);
  async function* stream(...chunks) { yield* chunks; }
  assert.deepEqual(decodeExecutionPayload(payload), { value: 42 });
  for (const value of ['', null, 0]) assert.throws(() => decodeExecutionPayload(value), /non-empty/);
  assert.throws(() => decodeExecutionPayload(invalidPayload), /could not be decoded/);
  assert.throws(() => decodeExecutionPayloadChunks([], hash), /invalid/);
  assert.throws(() => decodeExecutionPayloadChunks([payload], 'invalid'), /invalid/);
  assert.throws(() => decodeExecutionPayloadChunks(['invalid'], hash), /incomplete/);
  assert.throws(() => decodeExecutionPayloadChunks([invalidPayload], invalidPayloadHash), /could not be decoded/);
  await assert.rejects(decodeExecutionPayloadChunkStream(stream(payload), 0, hash), /invalid/);
  await assert.rejects(decodeExecutionPayloadChunkStream(stream(payload), 1, 'invalid'), /invalid/);
  await assert.rejects(decodeExecutionPayloadChunkStream(stream(), 1, hash), /incomplete/);
  await assert.rejects(decodeExecutionPayloadChunkStream(stream(payload, payload), 1, hash), /incomplete/);
  await assert.rejects(decodeExecutionPayloadChunkStream(stream(payload), 1, invalidHash), /integrity/);
  await assert.rejects(decodeExecutionPayloadChunkStream(stream(invalidPayload), 1, invalidPayloadHash), /could not be decoded/);
});

test('execution payload chunks validate large base64 values and integrity', async () => {
  const value = { bytes: Buffer.alloc(6 * 1024 * 1024 + 32, 42) };
  const payload = encodeExecutionPayload(value);
  const chunks = [payload.slice(0, EXECUTION_PAYLOAD_CHUNK_SIZE), payload.slice(EXECUTION_PAYLOAD_CHUNK_SIZE)];
  const hash = executionPayloadSha256(payload);
  assert.equal(isValidExecutionPayloadChunk(chunks[0], 0, 2), true);
  assert.equal(isValidExecutionPayloadChunk(chunks[1], 1, 2), true);
  for (const invalid of ['', 'AAA\n', 'A===', '=AAA', 'AA=A', 'abc', '!!!!']) {
    assert.equal(isValidExecutionPayloadChunk(invalid, 0, 1), false, JSON.stringify(invalid));
  }
  assert.equal(decodeExecutionPayloadChunks(chunks, hash).bytes.length, value.bytes.length);
  async function* stream() { yield* chunks; }
  assert.equal((await decodeExecutionPayloadChunkStream(stream(), 2, hash)).bytes[0], 42);
  assert.throws(() => decodeExecutionPayloadChunks(chunks, '0'.repeat(64)), /integrity/);
  await assert.rejects(decodeExecutionPayloadChunkStream(stream(), 3, hash), /incomplete/);
});

test('chunked workload inputs and results round-trip through the execution API', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const dagId = 'chunks';
  const workloadId = randomUUID();
  const uploadId = randomUUID();
  const resultId = randomUUID();
  const value = { bytes: Buffer.alloc(6 * 1024 * 1024 + 32, 42) };
  const payload = encodeExecutionPayload(value);
  const hash = executionPayloadSha256(payload);
  const chunks = [payload.slice(0, EXECUTION_PAYLOAD_CHUNK_SIZE), payload.slice(EXECUTION_PAYLOAD_CHUNK_SIZE)];
  const request = async (method, url, token, body, status = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/execution/' + url,
      headers: { authorization: 'Bearer ' + token }, ...(body === undefined ? {} : { payload: body }) });
    assert.equal(response.statusCode, status, method + ' ' + url + ': ' + response.statusCode);
    return response.body ? response.json() : null;
  };
  const chunk = (id, index, data = chunks[index]) => ({ upload_id: id, chunk_index: index,
    chunk_count: 2, payload_sha256: hash, payload_chunk: data });
  try {
    await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId, tasks: [task('work', () => 1)] }), { runId: 'run' });
    store.getDagBundleSnapshot = async () => ({ bundleName: 'bundle' });
    const workload = { workloadId, dagId, runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 1,
      bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: '', payloadUploadId: uploadId,
      payloadChunkCount: 2, payloadSha256: hash };
    await request('POST', 'payload-chunks', 'api', chunk(uploadId, 0), 204);
    await request('POST', 'workloads', 'api', workload, 400);
    await request('POST', 'payload-chunks', 'api', chunk(uploadId, 0), 204);
    await request('POST', 'payload-chunks', 'api', chunk(uploadId, 1), 204);
    assert.equal((await request('POST', 'workloads', 'api', workload, 202)).state, 'queued');
    const claim = await request('POST', 'workloads/claim', 'worker', { worker_id: 'worker' });
    const token = claim.leaseToken;
    const first = await request('GET', `workloads/${workloadId}/payload/chunks/0`, token);
    assert.equal(first.payloadChunk.length, EXECUTION_PAYLOAD_CHUNK_SIZE);
    assert.equal((await store.decodeTaskWorkloadPayloadUpload(workloadId, claim.workload.workerId, uploadId)).value.bytes.length,
      value.bytes.length);
    await request('POST', `workloads/${workloadId}/payload-chunks`, token, chunk(resultId, 0), 204);
    const result = { state: 'succeeded', result_upload_id: resultId, result_chunk_count: 2, result_payload_sha256: hash };
    await request('POST', `workloads/${workloadId}/result`, token, result, 409);
    await request('POST', `workloads/${workloadId}/payload-chunks`, token, chunk(resultId, 1), 204);
    await request('POST', `workloads/${workloadId}/payload-chunks`, token, chunk(resultId, 1, 'AAAA'), 400);
    await request('POST', `workloads/${workloadId}/result`, token, result, 204);
    assert.equal((await store.getTaskWorkload(workloadId)).state, 'succeeded');
    const last = await request('GET', `workloads/${workloadId}/result/chunks/1`, 'api');
    assert.equal(last.payloadChunk, chunks[1]);
    assert.equal(await store.getTaskWorkloadInputPayloadChunk(workloadId, claim.workload.workerId, 0), null);
  } finally { await api.close(); await store.close(); }
});
