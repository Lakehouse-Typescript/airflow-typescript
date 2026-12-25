# S3 provider

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-s3)

The provider shares connection settings with `airflow-typescript-provider-aws`. npm installs that peer automatically.

```sh
npm install airflow-typescript airflow-typescript-provider-s3
```

The `airflow-typescript-provider-s3` package provides `S3Hook` for reading,
writing, listing, and managing objects in Amazon S3 and S3-compatible services.

```ts
import { task } from 'airflow-typescript';
import { S3Hook } from 'airflow-typescript-provider-s3';

const publishReport = task('publish_report', async () => {
  const s3 = new S3Hook({ bucketName: 'reports' });
  try {
    await s3.putObject('daily/latest.json', JSON.stringify({ ready: true }));
    return await s3.readKey('daily/latest.json');
  } finally {
    await s3.close();
  }
});
```

The default connection ID is `aws_default`. Store an AWS access key ID and
secret access key in the connection login and password fields. Leave both
fields empty or omit the connection to use the AWS SDK credential provider
chain. Connection extras support `region_name`, `aws_session_token`, and
`endpoint_url`. Configure a default
bucket with `service_config.s3.bucket_name` or pass `bucketName` to `S3Hook`.
The `config_kwargs.s3.addressing_style` extra supports `path` and `virtual`
addressing for S3-compatible endpoints.

`S3Hook` exposes `getObject`, `readKey`, `putObject`, `deleteObject`,
`headObject`, `checkForKey`, and paginated `listKeys` methods. `readKey()` reads
the response body as text; `getObject()` returns the AWS SDK response so you can
process a stream directly. The hook reuses its S3 client. Call `close()` when
the hook is finished to release its client resources.

The package exports `s3ConnectionProvider`, which declares `aws_default` and
registers the AWS connection tester. The tester verifies AWS credentials with
STS `GetCallerIdentity`. Register the provider with the API server to create
the default and enable connection tests through the connection test API:

```ts
import { AirflowApiServer } from 'airflow-typescript';
import { s3ConnectionProvider } from 'airflow-typescript-provider-s3';

const server = new AirflowApiServer({
  metadataStore,
  connectionProviders: [s3ConnectionProvider],
});
```

For the CLI, export the provider from a JavaScript config module:

```js
import { s3ConnectionProvider } from 'airflow-typescript-provider-s3';

export const connectionProviders = [s3ConnectionProvider];
```

Start the API server with `airflow-ts api-server --provider-config
./airflow-provider-config.js` to load the declaration.
