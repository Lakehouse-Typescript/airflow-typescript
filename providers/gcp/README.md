# Google Cloud connection support

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-gcp)

```sh
npm install airflow-typescript airflow-typescript-provider-gcp
```

The `airflow-typescript-provider-gcp` package shares Google Cloud connection
credential parsing and authentication across Google Cloud providers. It
supports Application Default Credentials (ADC), service-account files and
objects, supported external credential configurations, quota projects, and
service-account impersonation chains.

Provider packages use this package internally. Applications generally install
the provider they use, such as
[`airflow-typescript-provider-gcs`](../gcs/README.md) or
[`airflow-typescript-provider-bigquery`](../bigquery/README.md).
