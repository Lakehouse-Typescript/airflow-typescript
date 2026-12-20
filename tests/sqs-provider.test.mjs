import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createServer } from 'node:http';
import test from 'node:test';
import { createAwsClientOptions, awsConnectionProvider } from 'airflow-typescript-provider-aws';
import { s3ConnectionProvider, S3Hook } from 'airflow-typescript-provider-s3';
import { SqsHook, sqsConnectionProvider } from 'airflow-typescript-provider-sqs';
import { createTaskClient } from '../dist/task-client.js';
import { runWithTaskContext } from '../dist/context.js';
import { collectProviderDefaultConnections } from '../dist/connection-provider.js';

const aws = (extra = {}) => ({ id: 'aws_default', type: 'aws', host: null, schema: null,
  login: 'key', password: 'secret', port: null, extra });

test('shared AWS settings validate credentials and endpoints', () => {
  assert.deepEqual(createAwsClientOptions(aws({ region_name: 'eu-west-1', aws_session_token: 'token',
    endpoint_url: 'http://localhost:4566/' }), 'us-east-1'), {
    region: 'us-east-1', credentials: { accessKeyId: 'key', secretAccessKey: 'secret', sessionToken: 'token' },
    endpoint: 'http://localhost:4566',
  });
  assert.throws(() => createAwsClientOptions({ ...aws(), password: null }), /together/);
  assert.throws(() => createAwsClientOptions({ ...aws(), login: null, password: null,
    extra: { aws_session_token: 'token' } }), /session token/);
  assert.throws(() => createAwsClientOptions(aws({ endpoint_url: 'ftp://localhost' })), /HTTP or HTTPS/);
  assert.throws(() => createAwsClientOptions({ ...aws(), type: 'sqlite' }), /AWS connection/);
  assert.equal(collectProviderDefaultConnections([awsConnectionProvider, sqsConnectionProvider]).length, 1);
  assert.equal(collectProviderDefaultConnections([s3ConnectionProvider, sqsConnectionProvider]).length, 1);
});

test('SQS sends, receives and acknowledges messages through the AWS SDK', async () => {
  const requests = [];
  let queueUrl;
  const server = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString());
    const target = request.headers['x-amz-target'];
    requests.push({ target, body, authorization: request.headers.authorization });
    const operation = target.split('.').at(-1);
    const outputs = {
      CreateQueue: { QueueUrl: queueUrl }, GetQueueUrl: { QueueUrl: queueUrl },
      GetQueueAttributes: { Attributes: { ApproximateNumberOfMessages: '1' } },
      SendMessage: { MessageId: 'message-1', MD5OfMessageBody: createHash('md5').update(body.MessageBody ?? '').digest('hex') },
      ReceiveMessage: { Messages: [{ MessageId: 'message-1', ReceiptHandle: 'receipt', Body: 'hello',
        MD5OfBody: createHash('md5').update('hello').digest('hex') }] },
      DeleteMessage: {}, ChangeMessageVisibility: {},
    };
    response.writeHead(200, { 'content-type': 'application/x-amz-json-1.0' });
    response.end(JSON.stringify(outputs[operation] ?? {}));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const endpoint = `http://127.0.0.1:${server.address().port}`;
  queueUrl = `${endpoint}/123456789012/orders`;
  const environment = { AIRFLOW_CONN_AWS_DEFAULT: JSON.stringify({ conn_type: 'aws', login: 'key', password: 'secret',
    extra: { region_name: 'us-east-1', endpoint_url: endpoint } }) };
  const hook = new SqsHook({ queueUrl });
  try {
    await runWithTaskContext({ client: createTaskClient(undefined, environment) }, async () => {
      assert.equal((await hook.createQueue('orders', { VisibilityTimeout: '30' })).QueueUrl, queueUrl);
      assert.equal(await hook.getQueueUrl('orders'), queueUrl);
      assert.equal((await hook.getQueueAttributes(['All'])).Attributes.ApproximateNumberOfMessages, '1');
      assert.equal((await hook.sendMessage('hello', undefined, { MessageGroupId: 'group' })).MessageId, 'message-1');
      const received = await hook.receiveMessages(undefined, { MaxNumberOfMessages: 2, WaitTimeSeconds: 1 });
      assert.equal(received.Messages[0].ReceiptHandle, 'receipt');
      await hook.changeMessageVisibility('receipt', 30);
      await hook.deleteMessage('receipt');
      const first = await hook.getConnection();
      assert.equal(await hook.getConnection(), first);
      await hook.close();
      assert.notEqual(await hook.getConnection(), first);
    });
    assert.deepEqual(requests.map(({ target }) => target.split('.').at(-1)), [
      'CreateQueue', 'GetQueueUrl', 'GetQueueAttributes', 'SendMessage', 'ReceiveMessage', 'ChangeMessageVisibility', 'DeleteMessage',
    ]);
    assert.equal(requests[3].body.MessageGroupId, 'group');
    assert.equal(requests[4].body.MaxNumberOfMessages, 2);
    assert.equal(requests[6].body.ReceiptHandle, 'receipt');
    assert.match(requests[3].authorization, /Credential=key\//);
  } finally {
    await hook.close();
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test('S3 continues to use shared AWS settings and path-style addressing', async () => {
  const requests = [];
  const server = createServer((request, response) => {
    requests.push({ url: request.url, authorization: request.headers.authorization });
    response.writeHead(request.url.includes('missing') ? 404 : 200);
    response.end();
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const endpoint = `http://127.0.0.1:${server.address().port}`;
  const environment = { AIRFLOW_CONN_AWS_DEFAULT: JSON.stringify({ conn_type: 'aws', login: 'key', password: 'secret',
    extra: { region_name: 'us-east-1', endpoint_url: endpoint, force_path_style: true } }) };
  const hook = new S3Hook({ bucketName: 'orders' });
  try {
    await runWithTaskContext({ client: createTaskClient(undefined, environment) }, async () => {
      assert.equal(await hook.checkForKey('present'), true);
      assert.equal(await hook.checkForKey('missing'), false);
    });
    assert.deepEqual(requests.map(({ url }) => url), ['/orders/present', '/orders/missing']);
    assert.match(requests[0].authorization, /Credential=key\//);
  } finally {
    await hook.close();
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test('SQS validates queue URLs, messages and visibility', async () => {
  assert.throws(() => new SqsHook({ queueUrl: 'file:///tmp/q' }), /HTTP or HTTPS/);
  assert.throws(() => new SqsHook({ awsConnId: ' ' }), /connection ID/);
  const hook = new SqsHook();
  await assert.rejects(hook.sendMessage(''), /message body/);
  await assert.rejects(hook.receiveMessages(), /queue URL/);
  await assert.rejects(hook.deleteMessage(''), /receipt handle/);
  await assert.rejects(hook.changeMessageVisibility('receipt', 43_201), /visibility timeout/);
  await hook.close();
});

test('SQS can retry connection creation after a concurrent close', async () => {
  const failure = new Error('Connection lookup failed');
  let rejectLookup, lookups = 0;
  const client = { getConnection() {
    if (++lookups === 1) return new Promise((_resolve, reject) => { rejectLookup = reject; });
    return Promise.resolve(aws({ region_name: 'us-east-1' }));
  } };
  await runWithTaskContext({ client }, async () => {
    const hook = new SqsHook({ awsConnId: 'aws_default' });
    const pending = hook.getConnection();
    const closing = hook.close();
    rejectLookup(failure);
    await assert.rejects(pending, (error) => error === failure);
    await closing;
    try {
      const sqs = await hook.getConnection();
      assert.equal(lookups, 2);
      sqs.send = async () => ({});
      await assert.rejects(hook.getQueueUrl('orders'), /queue URL/);
      for (const attributes of [null, [], { DelaySeconds: 2 }]) {
        await assert.rejects(hook.createQueue('orders', attributes), /attributes/);
      }
    } finally { await hook.close(); }
  });
});
