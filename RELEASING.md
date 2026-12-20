# Release process

The core package and provider packages share a version. Publish the core first,
then publish providers after their package dependencies are available.

## Check the release

```sh
npm ci
npm run lint
npm run build
npm test
npm pack --dry-run --json --ignore-scripts
npm pack --workspaces --dry-run --json --ignore-scripts
```

The full test suite takes several minutes. Run it from the manual **Full test
suite** GitHub workflow to include PostgreSQL integration tests. For local runs,
set `AIRFLOW_TEST_POSTGRES_URL` to a disposable database to enable them.

## Publish in dependency order

Publish the core package first.

```sh
npm publish --access public
```

Then publish providers that depend directly on the core package.

```sh
npm publish --workspace=airflow-typescript-provider-postgres --access public
npm publish --workspace=airflow-typescript-provider-http --access public
npm publish --workspace=airflow-typescript-provider-mysql --access public
npm publish --workspace=airflow-typescript-provider-mongo --access public
npm publish --workspace=airflow-typescript-provider-gcp --access public
npm publish --workspace=airflow-typescript-provider-aws --access public
npm publish --workspace=airflow-typescript-provider-redis --access public
npm publish --workspace=airflow-typescript-provider-sqlite --access public
npm publish --workspace=airflow-typescript-provider-kafka --access public
```

Publish Google Cloud and AWS dependent providers after their base provider.

```sh
npm publish --workspace=airflow-typescript-provider-gcs --access public
npm publish --workspace=airflow-typescript-provider-bigquery --access public
npm publish --workspace=airflow-typescript-provider-s3 --access public
npm publish --workspace=airflow-typescript-provider-sqs --access public
```

Create a GitHub release tag such as `v0.1.0` after the npm packages are
available. Use the matching section in `CHANGELOG.md` for the release notes.
