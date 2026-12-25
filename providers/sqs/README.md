# Amazon SQS provider

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-sqs)

The provider shares connection settings with `airflow-typescript-provider-aws`. npm installs that peer automatically.

```sh
npm install airflow-typescript airflow-typescript-provider-sqs
```

The `airflow-typescript-provider-sqs` package provides `SqsHook` for sending,
receiving, and acknowledging queue messages from tasks.

```ts
import { task } from 'airflow-typescript';
import { SqsHook } from 'airflow-typescript-provider-sqs';

const publish = task('publish', async () => {
  const sqs = new SqsHook({ queueUrl: 'https://sqs.eu-west-1.amazonaws.com/123456789012/orders' });
  try {
    return await sqs.sendMessage(JSON.stringify({ orderId: 42 }));
  } finally {
    await sqs.close();
  }
});
```

`sendMessage()` accepts AWS SDK message options, including FIFO group and
deduplication IDs. `receiveMessages()` returns the SDK response, and
`deleteMessage()` acknowledges a message using its receipt handle.
`changeMessageVisibility()` adjusts the visibility timeout. Queue creation,
URL lookup, and attribute inspection are available through `createQueue()`,
`getQueueUrl()`, and `getQueueAttributes()`. Pass a queue URL per call to
override the hook's default. `getConnection()` exposes the SDK client for
additional operations.

The hook uses `aws_default` unless `awsConnId` is supplied. Set `regionName`
on the hook or `region_name` in the connection extras. AWS credentials and
custom endpoints follow the [AWS connection guide](../aws/README.md).

To expose provider metadata and manage the shared AWS connection, register
the providers with the API server:

```js
import { awsConnectionProvider } from 'airflow-typescript-provider-aws';
import { sqsConnectionProvider } from 'airflow-typescript-provider-sqs';

export const connectionProviders = [awsConnectionProvider, sqsConnectionProvider];
```

When the S3 provider is registered, use `s3ConnectionProvider` alongside
`sqsConnectionProvider` to share its AWS default connection and tester.
