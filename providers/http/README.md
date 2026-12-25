# HTTP provider

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-http)

```sh
npm install airflow-typescript airflow-typescript-provider-http
```

The `airflow-typescript-provider-http` package provides `HttpHook` for tasks
that call HTTP services through the task client.

```ts
import { task } from 'airflow-typescript';
import { HttpHook } from 'airflow-typescript-provider-http';

const loadOrders = task('load_orders', async () => {
  const http = new HttpHook({ method: 'GET' });
  const response = await http.run('v1/orders');
  return await response.json();
});
```

The default connection ID is `http_default`, and the default method is `POST`.
The provider declares `http_default` at `https://www.httpbin.org/`; register
provider defaults with `POST /api/v2/connections/defaults`. Set the connection
host to a base URL such as `https://api.example.com`; a host without a scheme
uses the connection schema, which defaults to `http`. The connection port
overrides the URL port when provided. Store Basic credentials in the
connection login and password fields. Put service headers in the connection
`extra.headers` object, then pass per-request headers to `run()` to override
them.

`run(endpoint, options)` accepts Fetch request options such as `body`,
`signal`, and `redirect`, with `method`, `headers`, and `query` available directly.
Pass `URLSearchParams` as `query` to append parameters to the endpoint URL.
Successful requests return a native `Response`. Responses with status 400 or
higher raise `HttpResponseError` by default; use `checkResponse: false` to
inspect an error response directly.

Register `httpConnectionProvider` with `AirflowApiServer` to enable HTTP
connection tests through the connection test API. A connection test sends a
`POST` request to the connection base URL:

```ts
import { AirflowApiServer } from 'airflow-typescript';
import { httpConnectionProvider } from 'airflow-typescript-provider-http';

const server = new AirflowApiServer({
  metadataStore,
  connectionProviders: [httpConnectionProvider],
});
```

For the CLI, export the provider from a JavaScript config module:

```js
import { httpConnectionProvider } from 'airflow-typescript-provider-http';

export const connectionProviders = [httpConnectionProvider];
```

Start the API server with `airflow-ts api-server --provider-config
./airflow-provider-config.js` to load the declaration.

## YAML DAGs

Export the HTTP bindings from the provider configuration used by each service.

```js
import { httpConnectionProvider, httpYamlDagOperators } from 'airflow-typescript-provider-http';

export const connectionProviders = [httpConnectionProvider];
export const yamlDagOperators = httpYamlDagOperators;
```

Use `HttpOperator` or `HttpSensor` as the task's `uses` value. The Airflow
provider class paths are also accepted. For example

```yaml
- id: wait_for_orders
  uses: airflow.providers.http.sensors.http.HttpSensor
  with:
    endpoint: v1/orders/ready
    http_conn_id: orders_api
    deferrable: true
    poke_interval: 30
    timeout: 600
- id: fetch_orders
  needs: [wait_for_orders]
  uses: HttpOperator
  with:
    method: GET
    endpoint: v1/orders
    http_conn_id: orders_api
    data: {limit: 100}
```

The operator returns response text. Both bindings support templated endpoints,
connection IDs, headers, and request data. `extra_options` accepts `timeout`
in seconds, `allow_redirects`, and `check_response`. `request_kwargs` accepts
`params` and `json`. Sensors support `poke`, `reschedule`, and
`deferrable: true`. The `response_error_codes_allowlist` accepts status-code
strings and defaults to `["404"]`.

Set `deferrable: true` on an HTTP operator to run its request in the triggerer.
The response text is returned when the task resumes. Triggerer restarts can
repeat a request, so use an idempotent method or an idempotency key when
appropriate. The operator warns for non-idempotent methods. Set
`warn_on_non_idempotent: false` to turn off that warning.

`AIRFLOW__OPERATORS__DEFAULT_DEFERRABLE=True` enables deferral by default for
HTTP operators and sensors. Set `deferrable: false` on a task to use the
worker. Run the scheduler with its metadata store and the same provider
configuration used by the DAG processor and workers.
