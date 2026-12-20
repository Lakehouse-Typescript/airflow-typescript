import assert from 'node:assert/strict';
import test from 'node:test';
import { runWithTaskContext } from '../dist/context.js';
import { BigQueryHook } from '../providers/bigquery/dist/index.js';
import { GCSHook } from '../providers/gcs/dist/index.js';
import { S3Hook } from '../providers/s3/dist/index.js';
import { SqsHook } from '../providers/sqs/dist/index.js';

function withConnection(type, extra, action) {
  const value = { id: 'cloud', type, host: null, schema: null, login: null, password: null, port: null, extra };
  const client = {
    async getConnection(id) { return id === value.id ? value : null; },
    async getConnectionOrThrow(id) {
      if (id !== value.id) throw new Error('Connection not found: ' + id);
      return value;
    },
  };
  return runWithTaskContext({ client }, action);
}

test('S3 hook sends object operations and follows listing pages', async () => {
  await withConnection('aws', { region_name: 'eu-central-1', bucket_name: 'reports' }, async () => {
    const hook = new S3Hook({ awsConnId: 'cloud' });
    const calls = [];
    try {
      const client = await hook.getConnection();
      client.send = async (command) => {
        const name = command.constructor.name;
        calls.push([name, command.input]);
        if (name === 'GetObjectCommand') return { Body: { async transformToString() { return 'contents'; } } };
        if (name === 'HeadObjectCommand' && command.input.Key === 'missing') throw Object.assign(new Error('missing'), { name: 'NotFound' });
        if (name === 'HeadObjectCommand' && command.input.Key === 'missing_status') throw { $metadata: { httpStatusCode: 404 } };
        if (name === 'HeadObjectCommand' && command.input.Key === 'unavailable') throw 'storage unavailable';
        if (name === 'ListObjectsV2Command') return command.input.ContinuationToken
          ? { Contents: [{ Key: 'b' }] }
          : { Contents: [{ Key: 'a' }, {}], IsTruncated: true, NextContinuationToken: 'next' };
        return { ok: true };
      };
      assert.equal(await hook.readKey('a'), 'contents');
      assert.equal(await hook.checkForKey('a'), true);
      assert.equal(await hook.checkForKey('missing'), false);
      assert.equal(await hook.checkForKey('missing_status'), false);
      await assert.rejects(hook.checkForKey('unavailable'), (error) => error === 'storage unavailable');
      assert.deepEqual(await hook.putObject('a', 'data'), { ok: true });
      assert.deepEqual(await hook.deleteObject('a'), { ok: true });
      assert.deepEqual(await hook.listKeys(undefined, { prefix: 'p' }), ['a', 'b']);
      assert.deepEqual(calls.at(-1), ['ListObjectsV2Command', { Bucket: 'reports', Prefix: 'p', ContinuationToken: 'next' }]);
      assert.deepEqual(calls[0][1], { Bucket: 'reports', Key: 'a' });
      await assert.rejects(hook.getObject(''), /key/);
      await assert.rejects(hook.listKeys(undefined, null), /options/);
    } finally { await hook.close(); }
  });
});

test('S3 accepts configuration without an addressing style', async () => {
  for (const config_kwargs of [{}, { s3: {} }]) {
    await withConnection('aws', { config_kwargs }, async () => {
      const hook = new S3Hook({ awsConnId: 'cloud', bucketName: 'reports' });
      try { assert.ok(await hook.getConnection()); } finally { await hook.close(); }
    });
  }
});

test('SQS hook builds queue commands and validates message settings', async () => {
  const queueUrl = 'https://sqs.example.test/123/queue';
  await withConnection('aws', { region_name: 'eu-central-1' }, async () => {
    const hook = new SqsHook({ awsConnId: 'cloud', queueUrl });
    const calls = [];
    try {
      const client = await hook.getConnection();
      client.send = async (command) => {
        calls.push([command.constructor.name, command.input]);
        return command.constructor.name === 'GetQueueUrlCommand' ? { QueueUrl: queueUrl } : { ok: true };
      };
      await hook.createQueue('queue', { DelaySeconds: '2' });
      assert.equal(await hook.getQueueUrl('queue'), queueUrl);
      await hook.getQueueAttributes(['All']);
      await hook.sendMessage('hello', undefined, { DelaySeconds: 2 });
      await hook.receiveMessages(undefined, { MaxNumberOfMessages: 2 });
      await hook.deleteMessage('receipt');
      await hook.changeMessageVisibility('receipt', 30);
      assert.deepEqual(calls.map(([name]) => name), [
        'CreateQueueCommand', 'GetQueueUrlCommand', 'GetQueueAttributesCommand', 'SendMessageCommand',
        'ReceiveMessageCommand', 'DeleteMessageCommand', 'ChangeMessageVisibilityCommand',
      ]);
      assert.deepEqual(calls[3][1], { QueueUrl: queueUrl, MessageBody: 'hello', DelaySeconds: 2 });
      await assert.rejects(hook.sendMessage(''), /body/);
      await assert.rejects(hook.changeMessageVisibility('receipt', 43_201), RangeError);
      await assert.rejects(hook.receiveMessages('file:///queue'), /HTTP/);
    } finally { await hook.close(); }
  });
});

test('GCS hook resolves buckets and delegates object operations', async () => {
  await withConnection('google_cloud_platform', { project_id: 'project', bucket_name: 'reports' }, async () => {
    const hook = new GCSHook({ gcpConnId: 'cloud' });
    const calls = [];
    const files = new Map();
    const bucket = (bucketName) => ({
      file(name) {
        const file = {
          name,
          async save(data) { calls.push(['save', bucketName, name]); files.set(bucketName + '/' + name, data); },
          async download(options) {
            calls.push(['download', bucketName, name, options]);
            return [Buffer.from(files.get(bucketName + '/' + name) ?? '')];
          },
          async exists() { return [files.has(bucketName + '/' + name)]; },
          async delete() { files.delete(bucketName + '/' + name); },
          async copy(destination) { calls.push(['copy', destination.name]); return [destination]; },
        };
        return file;
      },
      async upload(path, options) { calls.push(['upload', path, options.destination]); return [{ name: options.destination }]; },
      async getFiles() { return [[{ name: 'a' }, { name: 'b' }]]; },
    });
    try {
      const storage = await hook.getConnection();
      storage.bucket = bucket;
      await hook.writeKey('a', 'hello');
      assert.equal(await hook.readKey('a'), 'hello');
      assert.equal(await hook.checkForKey('a'), true);
      assert.deepEqual(await hook.listKeys(), ['a', 'b']);
      assert.equal((await hook.uploadFile('/tmp/input', 'b')).name, 'b');
      await hook.downloadFile('a', '/tmp/output');
      assert.equal((await hook.copy('a', 'copy', undefined, 'other')).name, 'copy');
      await hook.deleteObject('a');
      assert.equal(await hook.exists('a'), false);
      await assert.rejects(hook.getBucket(''), /bucket name/);
      await assert.rejects(hook.getObject(''), /object name/);
      await assert.rejects(hook.listKeys(undefined, null), /options/);
      assert.ok(calls.some(([name]) => name === 'copy'));
    } finally { await hook.close(); }
  });
});

test('BigQuery hook handles query results, job completion, and job errors', async () => {
  await withConnection('gcpbigquery', { project_id: 'project', location: 'EU' }, async () => {
    const hook = new BigQueryHook({ gcpConnId: 'cloud' });
    const requests = [];
    try {
      const client = await hook.getConnection();
      client.query = async (options) => { requests.push(options); return [[{ value: 1 }]]; };
      let polls = 0;
      client.createQueryJob = async (options) => {
        requests.push(options);
        return [{
          async getQueryResults() { return ++polls === 1 ? [[], { job: 'next' }, { jobComplete: false }] : [[], null, { jobComplete: true }]; },
          async getMetadata() { return [{ status: {} }]; },
        }];
      };
      assert.deepEqual(await hook.getFirst('SELECT 1'), { value: 1 });
      assert.deepEqual(await hook.getRecords('SELECT 2'), [{ value: 1 }]);
      await hook.run('CREATE TABLE example');
      assert.equal(polls, 2);
      assert.equal(requests[0].location, 'EU');
      client.createQueryJob = async () => [{
        async getQueryResults() { return [[], null, { jobComplete: true }]; },
        async getMetadata() { return [{ status: { errorResult: { message: 'query failed' } } }]; },
      }];
      await assert.rejects(hook.run('bad query'), /query failed/);
      await assert.rejects(hook.query(' '), /SQL/);
    } finally { await hook.close(); }
  });
});
