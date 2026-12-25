# SQLite provider

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-sqlite)

```sh
npm install airflow-typescript airflow-typescript-provider-sqlite
```

The `airflow-typescript-provider-sqlite` package provides `SqliteHook` for
parameterized SQLite queries from tasks.

```ts
import { task } from 'airflow-typescript';
import { SqliteHook } from 'airflow-typescript-provider-sqlite';

const loadOrders = task('load_orders', async () => {
  const sqlite = new SqliteHook({ sqliteConnId: 'orders' });
  return await sqlite.getRecords<{ id: number }>(
    'select id from orders where status = @status',
    { status: 'ready' },
  );
});
```

`getRecords()` returns rows, `getFirst()` returns a row or `null`, and `run()`
returns the SQLite write result. Pass positional values as an array or named
values as an object. Use `withConnection()` to share a connection across
statements. The connection closes when the callback finishes. SQLite's
`transaction()` callbacks must be synchronous.

The default connection ID is `sqlite_default`. Set the connection `host` to a
database filename, or leave it empty for an in-memory database. URI values can
use `sqlite:///absolute/path.db` or `sqlite://relative/path.db`. Each hook call
opens a connection, so an in-memory database lasts for the lifetime of that
connection. Use `withConnection()` to work with the same in-memory database.
Set `database` on `SqliteHook` to select another database filename.

For YAML DAGs, register `sqliteSqlYamlAdapter` with
`createSqlYamlDagOperators` from `airflow-typescript` to enable
`SQLExecuteQueryOperator` and `SqlSensor`.

The `mode` extra accepts `ro`, `rw`, `rwc`, or `memory`. Read-only and `rw` modes
require an existing file. The default `rwc` mode creates a file as needed.
`memory` requires an empty host or `:memory:`. The `timeout` extra sets the
SQLite busy timeout in milliseconds. `connectionTimeoutMs` on the hook takes
precedence.

Register `sqliteConnectionProvider` with the API server to create the default
connection through `POST /api/v2/connections/defaults` and enable connection
tests. Tests open existing files without creating them.

```js
import { sqliteConnectionProvider } from 'airflow-typescript-provider-sqlite';

export const connectionProviders = [sqliteConnectionProvider];
```

Load this module with `airflow-ts api-server --provider-config ./provider-config.js`.
