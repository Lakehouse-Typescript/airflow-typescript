# Redis provider

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-redis)

```sh
npm install airflow-typescript airflow-typescript-provider-redis
```

The `airflow-typescript-provider-redis` package provides `RedisHook` for tasks
that work with a Redis connection.

```ts
import { task } from 'airflow-typescript';
import { RedisHook } from 'airflow-typescript-provider-redis';

const cacheResult = task('cache_result', async () => {
  const redis = new RedisHook({ redisConnId: 'cache' });
  return await redis.withConnection(async (client) => {
    await client.set('report:latest', 'ready');
    return await client.get('report:latest');
  });
});
```

The default connection ID is `redis_default`, with host `localhost`, port
`6379`, and database `0`. Connection fields provide the host, port, username,
and password. Set the `db` connection extra to select a database. Set
`cluster: true` to connect to a Redis Cluster, and list comma-separated
`host:port` entries in `startup_nodes` to provide bootstrap nodes.

Set `ssl: true` to enable TLS. The Redis connection extras also support
`ssl_cert_reqs`, `ssl_ca_certs`, `ssl_certfile`, `ssl_keyfile`, and
`ssl_check_hostname`. Certificate values are paths to PEM files. Set
`connectionTimeoutMs` on `RedisHook` to configure connection attempts, and pass
`onError` to receive client errors.

`withConnection()` opens a client for the callback and closes it when the
callback finishes. Use `getConnection()` when you want to manage the client
directly, then call `close()` when the work is complete.

The package exports `redisConnectionProvider`, which declares
`redis_default` and registers the Redis connection tester. Register it with the
API server to create the default and enable connection tests through the
connection test API:

```ts
import { AirflowApiServer } from 'airflow-typescript';
import { redisConnectionProvider } from 'airflow-typescript-provider-redis';

const server = new AirflowApiServer({
  metadataStore,
  connectionProviders: [redisConnectionProvider],
});
```

For the CLI, export the provider from a JavaScript config module:

```js
import { redisConnectionProvider } from 'airflow-typescript-provider-redis';

export const connectionProviders = [redisConnectionProvider];
```

Start the API server with `airflow-ts api-server --provider-config
./airflow-provider-config.js` to load the declaration.
