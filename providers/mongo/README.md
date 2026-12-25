# MongoDB provider

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-mongo)

```sh
npm install airflow-typescript airflow-typescript-provider-mongo
```

The airflow-typescript MongoDB package provides MongoHook for connecting to
MongoDB through an Airflow connection. It exposes the official MongoDB Node.js
driver so tasks can use its database, collection, transaction, aggregation, and
change stream APIs.

    import { task } from 'airflow-typescript';
    import { MongoHook } from 'airflow-typescript-provider-mongo';

    interface Order {
      status: string;
      total: number;
    }

    const loadQueuedOrders = task('load_queued_orders', async () => {
      const mongo = new MongoHook({ mongoConnId: 'orders_mongo' });
      return await mongo.withCollection<Order>('orders', (orders) =>
        orders.find({ status: 'queued' }).toArray(),
      );
    });

The default connection ID is mongo_default, with host localhost and port
27017. Connection fields provide the host, port, username, password, and
database name. Set srv: true in connection extras for a DNS seed list. The
ssl extra maps to the driver's tls option. Set allow_insecure: true together
with TLS when a deployment uses certificates outside the default trust store.
Other connection extras are passed to MongoClient as options.

The connection schema can name the default database. It can also include query
options such as ?authSource=admin. Set databaseName on MongoHook to override
the connection database. clientOptions supplies driver options for one hook,
and connectionTimeoutMs sets its server selection timeout.

withConnection(), withDatabase(), and withCollection() connect for the callback
and close the client when it finishes. The callback is the right place to
consume cursors and finish transactions. getConnection(), getDatabase(), and
getCollection() return objects backed by the hook's reusable client; call
close() when that work is complete.

The package exports mongoConnectionProvider, which declares mongo_default,
publishes provider metadata, and registers the MongoDB connection tester:

    import { mongoConnectionProvider } from 'airflow-typescript-provider-mongo';

    export const connectionProviders = [mongoConnectionProvider];

Register the provider with AirflowApiServer or export it from a CLI provider
configuration module. Install mongodb in API and worker environments that use
the hook.
