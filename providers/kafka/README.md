# Apache Kafka provider

Node.js 22.22+ or 24.6+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-kafka)

```sh
npm install airflow-typescript airflow-typescript-provider-kafka
```

The `airflow-typescript-provider-kafka` package provides `KafkaHook` for
publishing Kafka messages and managing producer, consumer, and admin clients.
It uses `@platformatic/kafka`, a pure TypeScript client with promise-based
producer, consumer, and admin APIs.

```ts
import { task } from 'airflow-typescript';
import { KafkaHook } from 'airflow-typescript-provider-kafka';

const publishOrder = task('publish_order', async (context) => {
  const kafka = new KafkaHook({ kafkaConnId: 'events_kafka' });
  return await kafka.send('orders', [{
    key: context.runId,
    value: JSON.stringify({ orderId: context.runId }),
  }]);
});
```

`send()` opens and closes a producer for the operation. Use `withProducer()`,
`withConsumer()`, and `withAdmin()` to work with a client directly while keeping
its connection scoped to the callback:

```ts
await kafka.withProducer(async (producer) => await producer.send({
  messages: [{
    topic: 'orders',
    key: 'order-42',
    value: JSON.stringify({ orderId: 42 }),
  }],
}));
```

For consumers, pass a group ID and iterate the topic stream inside the callback.
Both `createConsumer()` and `withConsumer()` resume each partition at the group's
committed offset. A new group starts at the earliest retained message. For new
messages only, pass `mode: 'latest'` to `consume()`. To resume existing offsets
but skip history on new partitions, pass `fallbackMode: 'latest'`.

The underlying client automatically commits fetched messages by default. For
tasks that must finish processing before committing, disable autocommit and
commit each successful message. Make the handler safe to retry if a task stops
between processing and committing. The consumer closes when the callback exits:

```ts
await kafka.withConsumer('orders-reader', async (consumer) => {
  const messages = await consumer.consume({ topics: ['orders'], autocommit: false });
  for await (const message of messages) {
    await processOrder(message.value);
    await message.commit();
    if (shouldFinishTask(message)) break;
  }
});
```

The default connection ID is `kafka_default`. It uses `localhost:9092` for a
local broker. Set `bootstrap.servers` in the connection `extra` field to a
comma-separated broker list or an array of brokers:

```json
{
  "bootstrap.servers": "broker-1:9092,broker-2:9092",
  "security.protocol": "SASL_SSL",
  "sasl.mechanism": "SCRAM-SHA-512"
}
```

Use the connection login and password for SASL credentials. Supported
mechanisms from connection fields are `PLAIN`, `SCRAM-SHA-256`, and
`SCRAM-SHA-512`. `SSL` and `SASL_SSL` enable TLS. For OAuth bearer
authentication, pass a token provider through `KafkaHook`'s `clientOptions.sasl`
setting. TLS certificate options can be supplied through `clientOptions.tls` or
the connection's `tls` extra.

Register `kafkaConnectionProvider` with the API server to create
`kafka_default`, publish provider metadata, and enable connection tests:

```js
import { kafkaConnectionProvider } from 'airflow-typescript-provider-kafka';

export const connectionProviders = [kafkaConnectionProvider];
```

Install the provider with `@platformatic/kafka` in API and worker environments
that use the hook. The Kafka provider supports Node.js 22.22+ or 24.6+.
