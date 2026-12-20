import assert from 'node:assert/strict';
import test from 'node:test';
import { GetCallerIdentityCommand, STSClient } from '@aws-sdk/client-sts';
import { awsConnectionTestProvider, createAwsClientOptions } from '../providers/aws/dist/index.js';

const connection = {
  id: 'aws', type: 'aws', login: 'access', password: 'secret',
  extra: { region_name: 'eu-west-1', aws_session_token: 'token', endpoint_url: 'localhost:4566' },
};

test('AWS connection options validate credentials and endpoints', () => {
  assert.deepEqual(createAwsClientOptions(connection, 'us-east-1'), {
    region: 'us-east-1', credentials: { accessKeyId: 'access', secretAccessKey: 'secret', sessionToken: 'token' },
    endpoint: 'https://localhost:4566',
  });
  assert.deepEqual(createAwsClientOptions({ ...connection, login: null, password: null, extra: null }), {});
  for (const [changes, message] of [
    [{ type: 'other' }, /AWS connection/],
    [{ password: null }, /provided together/],
    [{ login: null, password: null }, /session token/],
    [{ extra: { region_name: '' } }, /region_name/],
    [{ extra: { aws_session_token: 3 } }, /aws_session_token/],
    [{ extra: { endpoint_url: 'http://[' } }, /valid URL/],
    [{ extra: { endpoint_url: 'ftp://example.org' } }, /HTTP or HTTPS/],
  ]) assert.throws(() => createAwsClientOptions({ ...connection, ...changes }), message);
});

test('AWS connection tests close the STS client after success and failure', async (t) => {
  const sent = [];
  let destroyed = 0;
  let failure;
  const destroy = STSClient.prototype.destroy;
  t.mock.method(STSClient.prototype, 'send', async function (command, options) {
    sent.push([command, options.abortSignal]);
    if (failure) throw failure;
    return { Account: '123456789012' };
  });
  t.mock.method(STSClient.prototype, 'destroy', function () { destroyed++; destroy.call(this); });
  const controller = new AbortController();
  assert.match(await awsConnectionTestProvider.testConnection(connection, { signal: controller.signal }), /succeeded/);
  assert.ok(sent[0][0] instanceof GetCallerIdentityCommand);
  assert.ok(sent[0][1] instanceof AbortSignal);
  controller.abort();
  assert.equal(sent[0][1].aborted, true);
  failure = new Error('STS unavailable');
  await assert.rejects(awsConnectionTestProvider.testConnection(connection), /STS unavailable/);
  await assert.rejects(awsConnectionTestProvider.testConnection(connection, { signal: AbortSignal.abort() }), /aborted/);
  assert.equal(sent.length, 2);
  assert.equal(destroyed, 2);
});
