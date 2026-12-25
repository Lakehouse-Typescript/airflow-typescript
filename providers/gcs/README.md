# Google Cloud Storage provider

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-gcs)

The provider shares connection settings with `airflow-typescript-provider-gcp`. npm installs that peer automatically.

```sh
npm install airflow-typescript airflow-typescript-provider-gcs
```

The `airflow-typescript-provider-gcs` package provides `GCSHook` for working
with Google Cloud Storage through the official Node.js client. It supports
Application Default Credentials (ADC), Airflow Google Cloud connections, and
native client access for advanced workflows.

```ts
import { task } from 'airflow-typescript';
import { GCSHook } from 'airflow-typescript-provider-gcs';

const publishReport = task('publish_report', async () => {
  const gcs = new GCSHook({ bucketName: 'reports' });
  await gcs.upload('daily/latest.json', JSON.stringify({ ready: true }));
  return await gcs.readKey('daily/latest.json');
});
```

The default connection ID is `google_cloud_default`. When no connection is
stored, the hook uses ADC from the runtime environment. A connection can set
its project with the `project` extra, and can provide service-account
credentials with `key_path`, `credential_config_file`, or `keyfile_dict`.
`keyfile_dict` accepts a service-account object or its JSON string;
`credential_config_file` accepts a file path or supported credential JSON.
The `scope`, `quota_project_id`, `impersonation_chain`, `num_retries`, and
`retry_options` extras configure authentication and requests. Set `bucket_name`
to select the default bucket. The `api_key` extra supports API-key access to
public data. The `api_endpoint`, `endpoint_url`, and `universe_domain` extras
configure compatible endpoints.

`GCSHook` exposes `upload`, `writeKey`, `uploadFile`, `download`, `readKey`,
`downloadFile`, `exists`, `checkForKey`, `deleteObject`, `listKeys`, and `copy`.
`getConnection`, `getBucket`, and `getObject` return native objects from the
Google Cloud Storage client, so tasks can use its complete SDK surface. Set
`clientOptions` to pass native `StorageOptions`; explicitly supplied native
credential options take precedence over credential sources in connection
extras, and a native `authClient` takes precedence over connection
impersonation. `quotaProjectId` and `impersonationChain` provide hook-level
overrides for the matching connection extras. The hook reuses its Storage
client. `close()` releases the cached reference, and the Google client manages
its own transport lifecycle.

The package exports `gcsConnectionProvider`, which declares
`google_cloud_default`, publishes provider metadata, and registers the Google
Cloud connection tester. The tester checks bucket access when `bucket_name` is
configured; otherwise it verifies that Google Cloud credentials are available.
Register it with the API server to create the default and enable connection
tests:

```ts
import { AirflowApiServer } from 'airflow-typescript';
import { gcsConnectionProvider } from 'airflow-typescript-provider-gcs';

const server = new AirflowApiServer({
  metadataStore,
  connectionProviders: [gcsConnectionProvider],
});
```

For the CLI, export the provider from a JavaScript config module:

```js
import { gcsConnectionProvider } from 'airflow-typescript-provider-gcs';

export const connectionProviders = [gcsConnectionProvider];
```

Install `@google-cloud/storage`, `airflow-typescript-provider-gcp`, and
`google-auth-library` in API and worker environments that use the hook.
