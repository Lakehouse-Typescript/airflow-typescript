# MySQL provider

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-mysql)

```sh
npm install airflow-typescript airflow-typescript-provider-mysql
```

The `airflow-typescript-provider-mysql` package provides `MySqlHook` for tasks
that query MySQL through an Airflow connection.

```ts
import { task } from 'airflow-typescript';
import { MySqlHook } from 'airflow-typescript-provider-mysql';

const loadOrders = task('load_orders', async () => {
  const mysql = new MySqlHook({ mysqlConnId: 'warehouse' });
  return await mysql.getRecords(
    'select id, total from orders where region = ?',
    ['eu'],
  );
});
```

The default connection ID is `mysql_default`. Its provider default uses host
`mysql`, login `root`, and database `airflow`. Connection fields provide the
host, database, login, password, and port. Set the `charset` connection extra
to choose a MySQL character set, and `unix_socket` to connect through a Unix
socket. The `ssl` extra accepts MySQL TLS profile names or an options object;
JSON encoded options are also supported. `schema` on `MySqlHook` overrides the
database from the connection, and `connectionTimeoutMs` configures the initial
connection timeout.

`run()` executes parameterized SQL and returns the MySQL result. `getRecords()`
returns rows, and `getFirst()` returns the first row or `null`. Pass query
values separately from SQL. Use `withConnection()` when several statements
share a connection or transaction; it closes the connection after the callback
finishes. You can configure an `initCommand` to execute when each hook
connection opens.

For YAML DAGs, register `mysqlSqlYamlAdapter` with
`createSqlYamlDagOperators` from `airflow-typescript` to enable
`SQLExecuteQueryOperator` and `SqlSensor`.

The package exports `mysqlConnectionProvider`, which declares
`mysql_default` and registers the MySQL connection tester. Register it with the
API server to create the default and enable connection tests through the
connection test API:

```ts
import { AirflowApiServer } from 'airflow-typescript';
import { mysqlConnectionProvider } from 'airflow-typescript-provider-mysql';

const server = new AirflowApiServer({
  metadataStore,
  connectionProviders: [mysqlConnectionProvider],
});
```

For the CLI, export the provider from a JavaScript config module:

```js
import { mysqlConnectionProvider } from 'airflow-typescript-provider-mysql';

export const connectionProviders = [mysqlConnectionProvider];
```

Start the API server with `airflow-ts api-server --provider-config
./airflow-provider-config.js` to load the declaration.
