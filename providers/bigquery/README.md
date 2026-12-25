# Google BigQuery provider

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-bigquery)

The provider shares connection settings with `airflow-typescript-provider-gcp`. npm installs that peer automatically.

```sh
npm install airflow-typescript airflow-typescript-provider-bigquery
```

The `airflow-typescript-provider-bigquery` package provides `BigQueryHook` for
running queries with the official Google Cloud Node.js client. It supports
Application Default Credentials (ADC), Airflow Google Cloud connections,
quota projects, and service-account impersonation.

```ts
import { task } from 'airflow-typescript';
import { BigQueryHook } from 'airflow-typescript-provider-bigquery';

const reportCount = task('report_count', async () => {
  const bigquery = new BigQueryHook({ location: 'US' });
  return await bigquery.getFirst(
    'SELECT COUNT(*) AS total FROM `analytics.events`',
  );
});
```

The default connection ID is `google_cloud_bigquery_default`, with connection
type `gcpbigquery`. When no connection is stored, the hook uses ADC from the
runtime environment. Connection credentials support `project` or `project_id`,
`key_path`, `credential_config_file`, and `keyfile_dict`. The `scope`,
`quota_project_id`, and `impersonation_chain` extras configure authentication.
The `api_endpoint`, `endpoint_url`, `num_retries`, and `retry_options` extras
configure requests. Set `location` on the hook, native client options, or
connection extra to choose the job region.

`BigQueryHook` exposes `query`, `run`, `getRecords`, and `getFirst` for SQL
work, and `getConnection` for the native BigQuery client. Standard SQL is the
default; set `useLegacySql: true` or pass native query options for a specific
query. `clientOptions` accepts native `BigQueryOptions`, and explicitly
provided credential options or an `authClient` take precedence over connection
credentials. The hook reuses its client, and `close()` releases its cached
reference.

The package exports `bigqueryConnectionProvider`, which declares the default
connection, publishes provider metadata, and registers a connection tester.
The tester submits a Standard SQL dry run for `SELECT 1` to verify BigQuery
access without running a query that scans data.

```ts
import { AirflowApiServer } from 'airflow-typescript';
import { bigqueryConnectionProvider } from 'airflow-typescript-provider-bigquery';

const server = new AirflowApiServer({
  metadataStore,
  connectionProviders: [bigqueryConnectionProvider],
});
```

For the CLI, export the provider from a JavaScript config module:

```js
import { bigqueryConnectionProvider } from 'airflow-typescript-provider-bigquery';

export const connectionProviders = [bigqueryConnectionProvider];
```

Install `@google-cloud/bigquery`, `airflow-typescript-provider-gcp`, and
`google-auth-library` in API and worker environments that use the hook.
