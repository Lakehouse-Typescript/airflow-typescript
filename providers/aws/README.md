# AWS connection support

Node.js 22.15+ · [Core quick start](https://github.com/Lakehouse-Typescript/airflow-typescript#quick-start) · [All providers](https://github.com/Lakehouse-Typescript/airflow-typescript#add-a-provider) · [npm](https://www.npmjs.com/package/airflow-typescript-provider-aws)

```sh
npm install airflow-typescript airflow-typescript-provider-aws
```

The `airflow-typescript-provider-aws` package supplies shared AWS connection
settings for the S3 and SQS providers. It also exports `awsConnectionProvider`
for the `aws_default` connection and AWS credential testing.

Connection login and password hold the access key ID and secret access key.
The `aws_session_token`, `region_name`, and `endpoint_url` extras configure
temporary credentials, the region, and a service endpoint. The AWS SDK resolves
credentials and region from its standard configuration when those fields are
unset.

Register `awsConnectionProvider` with the API server when using SQS on its own.
The S3 provider also registers `aws_default` and its credential tester. Register
either provider to manage that shared connection.
