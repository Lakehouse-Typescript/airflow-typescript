# PostgreSQL provider

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-postgres)

```sh
npm install airflow-typescript airflow-typescript-provider-postgres
```

The `airflow-typescript-provider-postgres` package provides `PostgresHook` for
tasks that use a PostgreSQL connection stored through Airflow's task client.

```ts
import { task } from 'airflow-typescript';
import { PostgresHook } from 'airflow-typescript-provider-postgres';

const loadCounts = task('load_counts', async () => {
  const postgres = new PostgresHook({ postgresConnId: 'warehouse' });
  return await postgres.getFirst<{ total: string }>(
    'select count(*)::text as total from orders where region = $1',
    ['eu'],
  );
});
```

`getRecords()` returns all rows, `getFirst()` returns the first row or `null`,
and `run()` returns the PostgreSQL query result. Pass query values separately
to use parameterized queries. Use `withConnection()` when several statements
share a connection or transaction; it closes the client when the callback
finishes.

The default connection ID is `postgres_default`. Connection fields provide the
host, database, login, password, and port. Scalar connection extras are passed
to the PostgreSQL driver, including the standard `sslmode` settings, certificate
paths, and session options. The `allow` and `prefer` modes retry when the server
reports that the requested transport is unavailable.
Set `database` on `PostgresHook` to select another database for the connection.

For YAML DAGs, register `postgresSqlYamlAdapter` with
`createSqlYamlDagOperators` from `airflow-typescript` to enable
`SQLExecuteQueryOperator` and `SqlSensor`.

The package exports `postgresConnectionProvider`, which declares the
`postgres_default` connection. Register it with the API server to make it
available through `POST /api/v2/connections/defaults`:

```ts
import { AirflowApiServer } from 'airflow-typescript';
import { postgresConnectionProvider } from 'airflow-typescript-provider-postgres';

const server = new AirflowApiServer({
  metadataStore,
  connectionProviders: [postgresConnectionProvider],
});
```

The endpoint creates missing provider defaults and returns `204`. Existing
connections keep their configured fields.

For the CLI, place the provider in a small config module:

```js
import { postgresConnectionProvider } from 'airflow-typescript-provider-postgres';

export const connectionProviders = [postgresConnectionProvider];
```

Start the API server with `airflow-ts api-server --provider-config
./airflow-provider-config.js` to load the declaration.
