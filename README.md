# airflow-typescript

Node.js 22.15.0+ · [`npm install airflow-typescript`][lh-pkg] ·
[Ecosystem][lh-hub]

Define workflows in TypeScript and run dependency-aware tasks with retries,
task context, XCom values, and observable DAG and task states.

[Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/airflow-typescript/blob/main/FEATURES.md) · [Development](#development) · [Release process](RELEASING.md) · [License](LICENSE)

## Quick start

In a new directory, run `npm install airflow-typescript`. Save the code as
`example.mts` and run `node --experimental-strip-types example.mts`.
The DAG prints `success` and the states of the `extract` and `total` tasks.

Later snippets show individual DAG definitions and configuration options.
Use them in the indicated DAG or configuration file with the imports and
connections for that section.

```ts
import { DAG, LocalExecutor, task } from 'airflow-typescript';

const extract = task('extract', async () => ({ orders: [12, 18, 25] }));

const total = task('total', ({ xcom }) => {
  const extracted = xcom.pull<{ orders: number[] }>('extract');
  return extracted?.orders.reduce((sum, order) => sum + order, 0) ?? 0;
}).dependsOn(extract);

export const orders = new DAG({
  dagId: 'orders',
  description: 'Summarize incoming orders.',
  tasks: [extract, total],
  tags: ['example'],
});

const result = await new LocalExecutor({ maxConcurrency: 4 }).run(orders);
console.log(result.dagRun.state);
console.log(result.taskInstances.map(({ taskId, state }) => ({ taskId, state })));
```

### Add a provider

The DAG above runs with the core package alone. Install a provider in each
environment that loads its hooks. For example, a SQLite task uses
`npm install airflow-typescript airflow-typescript-provider-sqlite`.

| Task | Provider guides |
| --- | --- |
| Query a database | [SQLite](providers/sqlite/README.md), [PostgreSQL](providers/postgres/README.md), [MySQL](providers/mysql/README.md), [MongoDB](providers/mongo/README.md) |
| Exchange messages or cache results | [Kafka](providers/kafka/README.md), [Redis](providers/redis/README.md), [SQS](providers/sqs/README.md) |
| Access cloud data | [S3](providers/s3/README.md), [Cloud Storage](providers/gcs/README.md), [BigQuery](providers/bigquery/README.md) |
| Configure shared connections | [AWS](providers/aws/README.md), [Google Cloud](providers/gcp/README.md), [HTTP](providers/http/README.md) |

### Task callbacks

Tasks support `onExecuteCallback`, `onSuccessCallback`, `onFailureCallback`,
`onRetryCallback`, and `onSkippedCallback`. DAGs support `onSuccessCallback` and
`onFailureCallback`. Each callback receives a `TaskContext`, and each option
accepts one callback or a list.

```ts
import { DAG, task } from 'airflow-typescript';
import type { TaskContext } from 'airflow-typescript';

const report = async ({ dagId, taskId, reason }: TaskContext) => {
  console.log(`${dagId}.${taskId}: ${reason ?? 'completed'}`);
};

const extract = task('extract', async () => [], { onSuccessCallback: report });
const orders = new DAG({
  dagId: 'orders',
  tasks: [extract],
  onFailureCallback: report,
});
```

Task callbacks run at the matching task lifecycle event. DAG callbacks run when
the run reaches success or failure. Callback errors are logged while the task
and DAG run keep their computed outcome. `onSkippedCallback` runs when task
execution raises `TaskSkippedError`.
Process and Execution API task runners execute task and DAG callback code from
the run's pinned DAG bundle, then return callback context changes for normal
scheduler persistence.

Route a DAG through selected direct downstream tasks or task groups with
`branch()`. Return one task or group ID, a list of IDs, or `null` to skip every
direct branch. Shared joins remain available to selected paths. Use
`shortCircuit()` to skip downstream work when its result is falsey; the default
also skips descendants regardless of their trigger rules. Set
`ignoreDownstreamTriggerRules` to `false` to skip direct downstream tasks and
let later tasks follow their trigger rules. Teardown tasks continue to run.

```ts
import { branch, DAG, shortCircuit, task } from 'airflow-typescript';

const chooseRoute = branch('choose_route', ({ params }) =>
  params.route === 'fast' ? 'fast' : 'safe',
);
const fast = task('fast', async () => 'fast').dependsOn(chooseRoute);
const safe = task('safe', async () => 'safe').dependsOn(chooseRoute);
const finish = task('finish', async () => 'finished', {
  triggerRule: 'none_failed_min_one_success',
}).dependsOn(fast, safe);
const gate = shortCircuit('gate', ({ params }) => params.enabled === true);
const gated = task('gated', async () => 'enabled').dependsOn(gate);

export const routed = new DAG({
  dagId: 'routed',
  tasks: [chooseRoute, fast, safe, finish, gate, gated],
});
```

<details>
<summary>Contents</summary>

- [YAML DAGs](#yaml-dags)
  - [Time sensors](#time-sensors)
  - [Latest scheduled run](#latest-scheduled-run)
  - [Cross-DAG sensors](#cross-dag-sensors)
  - [Cross-DAG clearing](#cross-dag-clearing)
  - [Triggering another DAG](#triggering-another-dag)
  - [SQL operators in YAML](#sql-operators-in-yaml)
  - [SQL row insertion](#sql-row-insertion)
  - [SQL quality checks](#sql-quality-checks)
  - [SQL branching](#sql-branching)
  - [SQL sensors](#sql-sensors)
- [DAG processor](#dag-processor)
  - [Configuring multiple DAG bundles](#configuring-multiple-dag-bundles)
- [Quick start](#quick-start)
- [Fluent task authoring](#fluent-task-authoring)
  - [Team-scoped pools](#team-scoped-pools)
  - [Team-scoped executors](#team-scoped-executors)
  - [Team-scoped variables and connections](#team-scoped-variables-and-connections)
  - [Team-scoped asset scheduling](#team-scoped-asset-scheduling)
  - [Team-scoped triggerers](#team-scoped-triggerers)
- [Dependency helpers](#dependency-helpers)
- [Edge labels](#edge-labels)
- [Task groups](#task-groups)
- [Asset scheduling](#asset-scheduling)
  - [Partition-aware scheduling](#partition-aware-scheduling)
  - [Pull-based asset watchers](#pull-based-asset-watchers)
- [Scheduling](#scheduling)
  - [Custom timetables](#custom-timetables)
- [Command line](#command-line)
  - [Inspect configuration and providers](#inspect-configuration-and-providers)
  - [Manage the metadata database](#manage-the-metadata-database)
  - [Manage persisted DAGs](#manage-persisted-dags)
  - [Manage task instances](#manage-task-instances)
  - [Inspect and materialize assets](#inspect-and-materialize-assets)
  - [Manage pools and variables](#manage-pools-and-variables)
  - [Manage connections](#manage-connections)
- [REST API](#rest-api)
- [Development](#development)

</details>

## YAML DAGs

Enable YAML discovery on the processor, scheduler, and workers with Airflow's
importer configuration:

```sh
export AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS='["airflow.sdk.importers.yaml_importer.YamlDagImporter"]'
```

The shorthand `AIRFLOW__DAG_PROCESSOR__YAML_DAGS=True` also enables discovery.
Set `AIRFLOW__DAG_PROCESSOR__YAML_DAG_EXTENSIONS=.yaml,.yml,.json` to include
JSON documents, or supply `extensions` in the importer configuration to select
other file suffixes.
The processor includes YAML files in the same versioned bundles as TypeScript
DAGs. Safe discovery recognizes the Airflow DAG schema URL.

```yaml
$schema: https://airflow.apache.org/schemas/dag/2026-10-30.json
dag_id: orders
start_date: '2026-01-01'
schedule: '@daily'
catchup: false
templates:
  retryable:
    retries: 2
    retry_delay: 5m
tasks:
  - id: produce
    extends: retryable
    uses: airflow.providers.standard.operators.bash.BashOperator
    with:
      bash_command: {$t: 'echo {{ ds }}'}
  - id: report
    run:
      value: {$x: produce}
```

Register the `run` handler in a provider configuration module:

```js
export const yamlDagTaskHandlers = {
  orders: {
    report: async (_context, { value }) => console.log(value),
  },
};
```

Pass the module with `--provider-config ./providers.js` to each service or set
`AIRFLOW_TS_PROVIDER_CONFIG`. Run a file directly with
`airflow-ts run ./dags/orders.yaml --provider-config ./providers.js`.

The value markers can be nested in operator template fields.

| Marker | Value |
| --- | --- |
| `$t` or `$template` | A Jinja string rendered when the task runs |
| `$f` or `$file` | UTF-8 content from a file relative to the YAML document |
| `$x` or `$xcom` | An upstream task result, optionally `{task: id, key: name}` |
| `$const` | A literal value, including values with dollar-prefixed keys |

Use `{$t: {$f: query.sql}}` to render a file as a template. Plain strings remain
literal. `needs` adds explicit dependencies, and `$x` adds dependencies from
references. Task templates support recursive `extends`, with `with` and `run`
arguments merged by key. A file can contain multiple YAML documents separated
by `---`.

Set `owner` on individual tasks or in a task template. By default, DAG ownership
is derived from task owners. Set the DAG's `owner` to choose it explicitly.
The default task owner is `airflow` and can be set with
`AIRFLOW__OPERATORS__DEFAULT_OWNER`.

Use `default_args` in a YAML DAG to share task options such as `owner`,
`start_date`, and `retries`. Task options override these defaults. Parameters
under `default_args.params` are merged into the DAG's parameters.

Set `AIRFLOW__OPERATORS__DEFAULT_QUEUE` and
`AIRFLOW__CORE__DEFAULT_TASK_WEIGHT_RULE` to configure task routing and priority
weighting. Task options and DAG defaults can select values for individual tasks.

Set `AIRFLOW__CORE__DEFAULT_TIMEZONE` to `utc`, `system`, or an IANA timezone
such as `Etc/GMT-1`. DAGs can set `timezone` explicitly. YAML dates and
timestamps without an offset use the selected DAG timezone.
Set `AIRFLOW__SCHEDULER__CATCHUP_BY_DEFAULT` to choose the default catchup
behavior for DAGs that do not set `catchup`.

The built-in bindings include `EmptyOperator`, `BashOperator`, `BashSensor`,
and the time-based sensors below. Sensor options such as `mode`, `poke_interval`, and `timeout`
can be set under `with`. The default sensor timeout is configurable through
`AIRFLOW__SENSORS__DEFAULT_TIMEOUT` in seconds.
The HTTP provider also exports `httpYamlDagOperators` for `HttpOperator` and
`HttpSensor` bindings.
Register additional bindings through `yamlDagOperators` in the provider module.
Each binding supplies `templateFields`, optional `requiredFields` and
`argumentNames`, and a `create(taskId, options, staticArguments)` function
returning an unbound `Task`. The task callable receives the resolved arguments.
Bindings can also supply `triggerFactories` for durable deferral.
Factories can supply literal defaults with `Task.partial()`. Explicit YAML inputs
override matching defaults.

```js
import { Task } from 'airflow-typescript';

export const yamlDagOperators = {
  'example.UppercaseOperator': {
    templateFields: ['text'],
    requiredFields: ['text'],
    create(taskId, options, staticArguments) {
      if (Object.keys(staticArguments).length) throw new Error('Unexpected arguments');
      return new Task(taskId, (_context, { text }) => {
        if (typeof text !== 'string') throw new TypeError('text must be a string');
        return text.toUpperCase();
      }, { ...options, operatorName: 'UppercaseOperator' });
    },
  },
};
```

The module can also register custom timetable factories using the existing
`timetableFactories` configuration.

### Time sensors

`DateTimeSensor` waits for an absolute `target_time`. `TimeSensor` waits for a
local time on the task's starting date, using the DAG timezone.
`TimeDeltaSensor` waits for `delta` after the data interval ends, or after
`run_after` when the interval end is absent. `WaitSensor` waits for
`time_to_wait` after the task starts.

```yaml
- id: wait_for_publication
  uses: TimeDeltaSensor
  with:
    delta: 15
    deferrable: true
    timeout: 3600

- id: wait_until_release
  uses: DateTimeSensor
  with:
    target_time: {$t: '{{ ds }}T11:00:00'}
    mode: reschedule
```

Numeric deltas and wait values are minutes. Duration strings such as `15m`
and `PT15M` are also accepted. Sensor `timeout` and `poke_interval` values
are seconds or duration strings. Set `deferrable` to release the worker while
waiting, or configure `AIRFLOW__OPERATORS__DEFAULT_DEFERRABLE` for the default.
The `DateTimeSensorAsync`, `TimeSensorAsync`, and `TimeDeltaSensorAsync`
bindings enable deferral directly.

The TypeScript factories use the same behavior and accept standard sensor
options. A `DateTimeSensor` also accepts a `Date` value.

```ts
import { dateTimeSensor, timeDeltaSensor } from 'airflow-typescript';

const release = dateTimeSensor('release', {
  targetTime: '{{ ds }}T11:00:00',
  mode: 'reschedule',
});
const publication = timeDeltaSensor('publication', {
  delta: '15m',
  deferrable: true,
});
```

`timeSensor` accepts a local `targetTime`, and `waitSensor` accepts
`timeToWait`. Numeric values for `delta` and `timeToWait` are minutes.
Local times use the DAG timezone.

### Latest scheduled run

`LatestOnlyOperator` selects its direct downstream tasks when the current time
falls within the run's timetable window. Manual runs and schedules without a
next interval select every direct downstream task. Other scheduled runs skip
the downstream branch according to the tasks' trigger rules.

```yaml
- id: latest
  uses: LatestOnlyOperator
- id: publish
  uses: BashOperator
  needs: [latest]
  with:
    bash_command: publish.sh
```

```ts
import { latestOnlyOperator } from 'airflow-typescript';

const latest = latestOnlyOperator('latest');
```

Connect `latest` to the tasks it should select using normal DAG dependencies.
The same timetable window is used in local and isolated worker execution.

### Cross-DAG sensors

`ExternalTaskSensor` waits for a DAG, task, list of tasks, or task group at
the current logical date. It uses `run_after` when the current run has no
logical date. A positive `execution_delta` selects an earlier logical date.

```yaml
- id: wait_for_ingest
  uses: ExternalTaskSensor
  with:
    external_dag_id: ingest
    external_task_group_id: load
    execution_delta: 1d
    failed_states: [failed, upstream_failed]
    skipped_states: [skipped]
    check_existence: true
    deferrable: true
```

Use `external_task_id`, `external_task_ids`, or `external_task_group_id` to
select tasks. Omit them to select the DAG run. The default allowed state is
`success`. Configure `failed_states` and `skipped_states` to react to other
states. The matched run IDs are available in the `external_run_ids` XCom.
Mapped tasks complete when every current map index reaches an allowed state.
The sensor supports the standard polling, timeout, reschedule, and deferral
options.

The task client also exposes `getExternalTaskStates` for custom sensors. It
accepts a DAG ID, ISO logical dates, and an optional task list or group ID.

The native TypeScript factory supports the same targets and a custom date
selector.

```ts
import { externalTaskSensor } from 'airflow-typescript';

const waitForLoad = externalTaskSensor('wait_for_load', {
  externalDagId: 'ingest',
  externalTaskGroupId: 'load',
  executionDeltaMs: 24 * 60 * 60 * 1000,
  failedStates: ['failed', 'upstream_failed'],
  deferrable: true,
});
```

Set `executionDateFn` to select one or more dates from the current logical
date and task context. Choose either `executionDateFn` or `executionDeltaMs`.

### Cross-DAG clearing

`ExternalTaskMarker` links a task to a task in another DAG. Recursive clears
include the linked task and its downstream tasks at the selected logical date.
The date defaults to the marker's run date. Set `recursion_depth` to control
the number of linked levels, with a default of 10.

```yaml
- id: mark_publish
  uses: ExternalTaskMarker
  with:
    external_dag_id: publish
    external_task_id: publish_data
    recursion_depth: 10
```

```ts
import { externalTaskMarker } from 'airflow-typescript';

const markPublish = externalTaskMarker('mark_publish', {
  externalDagId: 'publish',
  externalTaskId: 'publish_data',
  recursionDepth: 10,
});
```

The `clearTaskInstances` endpoint accepts `include_dependent_dags` to follow
these links. Its default follows `include_downstream`. Use `dry_run: true` to
preview the full selection and `only_failed: false` to include successful
markers. Literal targets are available from the DAG definition. Templated and
mapped targets become available after a successful marker execution. Each
linked DAG is included according to the caller's clear permissions.

### Triggering another DAG

`TriggerDagRunOperator` creates a run in another DAG. Set `trigger_run_id`
to give the run a stable identity and `conf` to pass its configuration.
`wait_for_completion` waits for the target run and `deferrable` releases the
worker while it waits.

```yaml
- id: publish
  uses: TriggerDagRunOperator
  with:
    trigger_dag_id: publish
    trigger_run_id: {$t: 'from__{{ run_id }}'}
    conf:
      source_run_id: {$t: '{{ run_id }}'}
    wait_for_completion: true
    deferrable: true
```

The task stores the target run ID in the `trigger_run_id` XCom. Set
`reset_dag_run` to clear an existing run while preserving its configuration,
or `skip_when_already_exists` to skip the task when the ID already exists.
Use `allowed_states` and `failed_states` to choose the outcomes that end
the wait. The defaults are `success` and `failed`, respectively.
`fail_when_dag_is_paused` checks the target's scheduling state before triggering.

```ts
import { triggerDagRunOperator } from 'airflow-typescript';

const publish = triggerDagRunOperator('publish', {
  triggerDagId: 'publish',
  triggerRunId: 'daily_publish',
  conf: { source: 'warehouse' },
  waitForCompletion: true,
  deferrable: true,
});
```

The factory accepts `logicalDate` and `runAfter` as dates or ISO timestamps.
An explicit null logical date creates a run without a logical date. The task
client also exposes `triggerDagRun` and `getDagRunState` for custom operators.

### SQL operators in YAML

Register the database adapters available in your deployment. The SQL operator
selects an adapter from the connection type at execution time.

~~~js
import { createSqlYamlDagOperators } from 'airflow-typescript';
import { postgresSqlYamlAdapter } from 'airflow-typescript-provider-postgres';
import { mysqlSqlYamlAdapter } from 'airflow-typescript-provider-mysql';
import { sqliteSqlYamlAdapter } from 'airflow-typescript-provider-sqlite';

export const yamlDagOperators = createSqlYamlDagOperators([
  postgresSqlYamlAdapter,
  mysqlSqlYamlAdapter,
  sqliteSqlYamlAdapter,
]);
~~~

Use the binding in a DAG task.

~~~yaml
- id: load_orders
  uses: airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator
  with:
    conn_id: warehouse
    sql: "select id, total from orders where region = %s"
    parameters: [eu]
~~~

The `SQLExecuteQueryOperator` shorthand is also available. The SQL, parameters,
connection ID, database, and hook parameters accept YAML template and XCom
values. Set `split_statements: true` to execute a SQL script in sequence, or
provide a list of individual statements. Use a list for routine bodies that
contain semicolons. Parameters apply to each statement. PostgreSQL and MySQL
accept DB-API-style `%s` and `%(name)s` bindings and their native placeholders.
SQLite also accepts `?` and named placeholders such as `:name`.

By default, statements run in a transaction. Set `autocommit: true` for
per-statement commits. Results contain rows as arrays, with `null` for
statements without rows. A SQL list returns one result per statement. For a
split SQL string, set `return_last: false` to receive every result. Dates are
formatted as ISO strings, binary values as base64, and integers outside the
safe JavaScript range as strings. Use `show_return_value_in_logs` to log
results and `requires_result_fetch` to fetch when XCom output is disabled.
Custom hook parameters and result handlers can be implemented in a TypeScript
task.

### SQL row insertion

`SQLInsertRowsOperator` inserts a list of row arrays or objects. Supply
`columns` to choose the target order, or let the operator discover table columns.
`ignored_columns` removes columns from the target list. Rows can come from XCom.

```yaml
- id: insert_orders
  uses: SQLInsertRowsOperator
  with:
    conn_id: warehouse
    table_name: orders
    columns: [id, total]
    rows: {$x: extract_orders}
    insert_args:
      commit_every: 1000
      replace: true
```

The qualified name is
`airflow.providers.common.sql.operators.sql.SQLInsertRowsOperator`.
Set `schema` for a qualified table, or include the schema in `table_name`.
`preoperator` and `postoperator` accept SQL strings or lists of statements
and run in their own transactions. Each insertion batch commits independently.
Set `commit_every: 0` for one transaction, or `autocommit: true` for
statement-level commits.

`replace` uses the database's replacement syntax. PostgreSQL uses the primary
key by default and accepts `replace_index` and `replace_target` to select
conflict and updated columns. An empty `replace_target` selects `DO NOTHING`.
MySQL and SQLite use their native replacement statements. Use
`executemany` or `fast_executemany` to enable driver-specific batch paths
where available. Object and array cell values are encoded as JSON.

### SQL quality checks

The SQL registration also provides `SQLCheckOperator`, `SQLValueCheckOperator`,
`SQLThresholdCheckOperator`, `SQLTableCheckOperator`, `SQLColumnCheckOperator`,
and `SQLIntervalCheckOperator`. Each supports its shorthand and the
`airflow.providers.common.sql.operators.sql.` qualified name.

```yaml
- id: check_orders
  uses: SQLCheckOperator
  with:
    conn_id: warehouse
    sql: "select count(*) > 0 from orders where status = %s"
    parameters: [ready]

- id: check_order_columns
  uses: SQLColumnCheckOperator
  with:
    conn_id: warehouse
    table: orders
    partition_clause: "status = 'ready'"
    column_mapping:
      id:
        null_check: {equal_to: 0}
        unique_check: {equal_to: 0}
      total:
        min: {geq_to: 0}
        max: {leq_to: 10000, tolerance: 0.05}

- id: check_order_volume
  uses: SQLIntervalCheckOperator
  with:
    conn_id: warehouse
    table: daily_orders
    metrics_thresholds: {"count(*)": 1.5}
    days_back: 7
    ratio_formula: max_over_min
```

`SQLCheckOperator` evaluates every value in the first row.
`SQLValueCheckOperator` compares that row with `pass_value` and accepts a
fractional numeric `tolerance`. `SQLThresholdCheckOperator` compares the first
value with inclusive `min_threshold` and `max_threshold` bounds, which may be
numbers or SQL queries. `SQLTableCheckOperator` accepts named `checks` with
`check_statement` expressions and optional per-check `partition_clause` values.

Column checks support `null_check`, `distinct_check`, `unique_check`, `min`, and
`max`, with `equal_to`, `greater_than`, `geq_to`, `less_than`, or `leq_to` bounds.
Table and column checks support a shared partition clause and `accept_none`.
Interval checks compare the logical date with `days_back` days earlier using
`max_over_min` or `relative_diff`. The ratio must be below the configured
threshold. Set `ignore_zero` to control zero-valued metrics. Set
`retry_on_failure: false` to end a failed check without further task retries.

### SQL branching

`BranchSQLOperator` selects directly downstream tasks from the first SQL value.
It accepts booleans, integers, and boolean strings such as `yes` and `false`.
Each branch may name one task or a list of task IDs.

```yaml
- id: choose_order_path
  uses: BranchSQLOperator
  with:
    conn_id: warehouse
    sql: "select count(*) > 0 from orders where status = %s"
    parameters: [ready]
    follow_task_ids_if_true: process_orders
    follow_task_ids_if_false: wait_for_orders

- id: process_orders
  uses: EmptyOperator
  needs: [choose_order_path]

- id: wait_for_orders
  uses: EmptyOperator
  needs: [choose_order_path]
```

The qualified name is `airflow.providers.common.sql.operators.sql.BranchSQLOperator`.

### SQL sensors

The same registration enables `SqlSensor` and
`airflow.providers.common.sql.sensors.sql.SqlSensor`. The sensor checks the
first cell of the first row and supports `fail_on_empty`, `poke` and
`reschedule` modes, timeouts, and backoff.

~~~yaml
- id: wait_for_orders
  uses: SqlSensor
  with:
    conn_id: warehouse
    sql: "select count(*) from orders where status = %s"
    parameters: [ready]
    mode: reschedule
    poke_interval: 30
    timeout: 600
~~~

The default condition follows Python truthiness for the returned value.
TypeScript tasks can implement custom selectors and success or failure checks.
Set `deferrable: true` to check once on the worker and continue polling in the
triggerer. Sensors with `silent_fail`, `never_fail`, or
`exponential_backoff` enabled use the configured worker polling mode.
Set `AIRFLOW__OPERATORS__DEFAULT_DEFERRABLE=True` to enable deferral by default
for supported SQL sensors and HTTP operators and sensors.
The SQL adapter receives the resolved connection in `options.connection` so
custom adapters can open it from the triggerer as well.

## DAG processor

Run DAG discovery and parsing as a dedicated service that writes to the shared
metadata database:

```sh
airflow-ts dag-processor ./dags --database sqlite:./airflow.db
```

The processor refreshes serialized DAG definitions, immutable source bundles,
parse errors, warnings, and asset watcher definitions each polling cycle. Use a
distinct bundle name when one metadata database receives DAGs from multiple
sources.
Stopping the processor wakes its polling loop immediately and waits for any
active parse to finish before removing its heartbeat.
Each refreshed bundle stays active independently. Warning updates are scoped
to their source, and asset watchers are reconciled across registered active
DAGs.
Schedulers configured with a DAG source select runs and deadlines for that
source, including runs pinned to earlier versions of its bundle. A scheduler
started from serialized definitions can serve all registered bundles.
When a source refresh fails, the scheduler continues with its last published
definitions and retries the refresh on the next cycle. A source with no
successful refresh begins scheduling after its first publication. Refresh
failures are reported through the scheduler error handler and metrics.

Queued runs are considered in queue order as capacity becomes available.
Other DAGs can start while a run waits for its DAG's concurrency limit.

Run the scheduler in a separate process without a DAG folder to plan from the
stored definitions and dispatch task attempts through pinned source bundles.

```sh
airflow-ts scheduler --task-runner execution-api --database sqlite:./airflow.db
```

The scheduler, processor, and API server share the same metadata database.
Workers use the API server's Execution API to claim and complete task attempts.

### Configuring multiple DAG bundles

Set `AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST` to a JSON list of local
bundles. Each bundle has a unique name, a directory in `kwargs.path`, and an
optional `team_name`. Relative paths are resolved from the process working
directory. An omitted path uses `AIRFLOW__CORE__DAGS_FOLDER`, then the `dags`
directory under `AIRFLOW_HOME` or `~/airflow`.

```sh
export AIRFLOW__CORE__MULTI_TEAM=True
export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[
  {"name":"analytics-dags","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{"path":"/opt/airflow/dags/analytics"},"team_name":"analytics"},
  {"name":"finance-dags","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{"path":"/opt/airflow/dags/finance"},"team_name":"finance"},
  {"name":"shared-dags","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{"path":"/opt/airflow/dags/shared"}}
]'
airflow-ts teams sync
airflow-ts teams verify
airflow-ts dag-processor --bundle-name analytics-dags
```

Repeat `--bundle-name` to select several configured bundles. Run
`airflow-ts dag-processor` to refresh every configured bundle. Run separate processes for teams
when their DAG parsing should be isolated. `teams sync` creates missing teams
and their default pools. `teams verify` checks the configured teams and default
pools. Update existing bundle ownership after active runs finish before changing
its `team_name` in the configuration.

The folder-based command remains available for a single bundle.

```sh
airflow-ts dag-processor ./dags --bundle-name analytics-dags --team-name analytics
```

## Fluent task authoring

Start with `new DagBuilder(dagId)` to declare tasks as factories, pass task outputs as named inputs, and
wire conditional cases by task reference. `build()` returns the immutable
`DAG` consumed by the scheduler and executors.
Named handlers supply their task IDs; anonymous handlers take `taskId` in
options. Input references create dependency edges and resolve from XCom when
the task runs.

```ts
import { DagBuilder, Label } from 'airflow-typescript';

const orders = new DagBuilder('orders', { schedule: '@daily' });
const extract = orders.task('extract', async () => [12, 18, 25]);
const loaded = orders.task('load', async ({ rows }: { rows: number[] }) => rows.length);
const empty = orders.task('report_empty', async () => 'No orders arrived.');

const rows = extract();
const loadTask = loaded({ rows });
const emptyTask = empty();
const cadence = orders.task('get_cadence', async () => 'weekly')();
const daily = orders.task('daily_report', async () => 'Daily report sent.')();
const weekly = orders.task('weekly_report', async () => 'Weekly report sent.')();

orders.if(
  async ({ rows: extracted }: { rows: number[] }) => extracted.length > 0,
  { rows },
  { taskId: 'has_orders' },
).then(Label.of('has orders').on(loadTask)).else(Label.of('empty').on(emptyTask));

orders.switch(
  async ({ cadence: selected }: { cadence: string }) => selected === 'weekly' ? weekly : daily,
  { cadence },
  { taskId: 'pick_report' },
).case(Label.of('daily').on(daily)).case(Label.of('weekly').on(weekly));

export const ordersDag = orders.build();
```

`if` handlers return a boolean. `then` is required, and `else` adds the false
case. `switch` handlers return a task reference, and each `.case(task)` adds a
candidate. The selected case runs, and unselected named cases are skipped;
downstream tasks follow their own trigger rules.

`DagBuilder.taskGroup()` returns a group reference with the same task factory methods.
Nested groups keep their qualified IDs, inherit group defaults, and can be used
as dependency nodes with `before` and `after`.

```ts
import { DagBuilder } from 'airflow-typescript';

const groupedOrders = new DagBuilder('grouped_orders');
const staging = groupedOrders.taskGroup('staging');
const stageRows = staging.task('stage_rows', async () => [12, 18, 25])();
const checks = staging.taskGroup('checks');
const validateRows = checks.task('validate_rows', async () => true)();
const load = groupedOrders.task('load', async () => 'Loaded.')();

validateRows.after(stageRows);
staging.before(load);
export const groupedDag = groupedOrders.build();
```

TaskGroup options, including `prefixGroupId`, `defaultArgs`, and display colors,
are available on `taskGroup(groupId, options)`. Fluent task and group IDs use
letters, numbers, dashes, and underscores; a qualified group ID is at most 200
characters.

Each task receives a `TaskContext`. Use `context.xcom.pull(taskId)` to read a
successful upstream return value, or `context.xcom.push(key, value)` to publish
an additional value. `getCurrentContext()` provides the active context to
helpers called from inside a task. The promise-based `pullAsync` and
`pushAsync` methods provide the same XCom operations for async task code. They
work with every runner; distributed workers proxy live reads and writes through
the task execution API.

Set `multipleOutputs: true` to publish each property of an object result as
its own XCom alongside `return_value`. The named values can also be mapped
with `task.outputFor(key)`. Set `doXcomPush: false` to publish only values
explicitly pushed by the task.

```ts
const extract = task('extract', () => ({ files: ['a.csv', 'b.csv'], count: 2 }), {
  multipleOutputs: true,
});
const load = task('load', (_, args) => args.file)
  .expand({ file: extract.outputFor('files') });
```

```ts
const publish = task('publish', async ({ xcom }) => {
  await xcom.pushAsync('row_count', 125);
});
const summarize = task('summarize', async ({ xcom }) =>
  await xcom.pullAsync<number>('publish', 'row_count'),
).dependsOn(publish);
```

Use `context.client` or `getClient()` for runtime Variables, Connections, and
XComs. Task client XCom calls default their DAG, run, task, and map locators to
the current task. `getXCom()` returns `null` when no value is available, and
`includePriorDates` reads earlier runs by logical date. A null `mapIndex` reads
the collective mapped result.
Variable values are strings; use `getVariable()` for an optional value or
`getVariableOrThrow()` when the task requires it. `setVariable()` stores or
replaces a value, and `deleteVariable()` removes it. `getConnection()` returns
connection fields or `null`, while `getConnectionOrThrow()` requires a match.

```ts
import { getClient, task } from 'airflow-typescript';

const loadWarehouse = task('load_warehouse', async () => {
  const client = getClient();
  const region = await client.getVariableOrThrow('region');
  const warehouse = await client.getConnectionOrThrow('warehouse');
  await client.setXCom({ key: 'warehouse_host', value: warehouse.host });
  return { region, host: warehouse.host, login: warehouse.login };
});
```

Read a task's XCom directly with an optional locator, or publish one with
`setXCom()`. `context.xcom` remains available for task-to-task pulls and pushes.

```ts
const summarize = task('summarize', async () => {
  const total = await getClient().getXCom<number>({
    key: 'row_count',
    taskId: 'load_rows',
  });
  return total ?? 0;
});
```

`client.taskStateStore` persists JSON checkpoints for the current task instance
across retries in the same DAG run. Use `get`, `has`, `set`, `delete`, or `clear`;
`has` distinguishes a stored `null` from a missing key. `set` accepts retention
in seconds, and `NEVER_EXPIRE` stores a value without an expiry.

```ts
import { getClient, NEVER_EXPIRE, task } from 'airflow-typescript';

const resumeImport = task('resume_import', async () => {
  const store = getClient().taskStateStore;
  const page = await store.get<number>('last_page');
  await store.set('last_page', (page ?? 0) + 1, { retention: NEVER_EXPIRE });
});
```

The default retention is 30 days and can be set with
`AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS`. Set
`AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS=true` to remove task state after a task
succeeds. Expired keys read as missing when their expiry time passes. Run
`airflow-ts state-store clean --dry-run` to preview expired rows, then
`airflow-ts state-store clean` to remove them. Public REST writes default to
65,535 bytes per value; configure
`AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES` or set it to `0` for larger
values. Worker writes continue and log when a value exceeds that limit.

The `airflow-typescript-provider-postgres` workspace provides a PostgreSQL
hook that reads its connection through the task client. It offers parameterized
`run`, `getRecords`, and `getFirst` methods, plus `withConnection` for work that
uses one client across several statements. See the
[PostgreSQL provider guide](providers/postgres/README.md) for an example.

The `airflow-typescript-provider-http` workspace provides `HttpHook` for native
Fetch requests. It resolves the `http_default` connection, combines its URL,
Basic authentication, and extra headers with per-request options, and checks
error status codes by default. Its provider registers the standard
`http_default` connection and an HTTP connection tester. See the
[HTTP provider guide](providers/http/README.md) for setup and examples.

The `airflow-typescript-provider-mysql` workspace provides `MySqlHook` for
parameterized queries, row fetching, and managed MySQL connection lifetimes.
Its provider registers the `mysql_default` connection and a MySQL connection
tester. See the [MySQL provider guide](providers/mysql/README.md) for setup and
examples.

The airflow-typescript-provider-mongo workspace provides MongoHook for the
official MongoDB driver, with reusable clients, scoped database and collection
helpers, Airflow-style connection options, and connection testing. See the
[MongoDB provider guide](providers/mongo/README.md).

The `airflow-typescript-provider-gcs` workspace provides `GCSHook` for Google
Cloud Storage, with ADC, Airflow connection credentials, quota project and
impersonation support, object helpers, native Storage client access, and
connection testing. See the
[Google Cloud Storage provider guide](providers/gcs/README.md).

The `airflow-typescript-provider-bigquery` workspace provides `BigQueryHook`
for SQL queries, job execution, and native BigQuery client access. It uses
Standard SQL by default, shares Google Cloud authentication with GCS, and
registers the `google_cloud_bigquery_default` connection and BigQuery access
tester. See the [BigQuery provider guide](providers/bigquery/README.md).

The `airflow-typescript-provider-redis` workspace provides `RedisHook` for
Redis commands through scoped clients. Its provider registers the
`redis_default` connection, supports standalone and cluster connections, and
includes a Redis connection tester. See the
[Redis provider guide](providers/redis/README.md) for setup and examples.

The `airflow-typescript-provider-s3` workspace provides `S3Hook` for object
storage operations with AWS SDK credentials, S3-compatible endpoints, and
connection testing. See the
[S3 provider guide](providers/s3/README.md) for setup and examples.

The `airflow-typescript-provider-sqlite` workspace provides `SqliteHook` for
parameterized queries and scoped connections. Its provider registers
`sqlite_default` and a SQLite connection tester. See the
[SQLite provider guide](providers/sqlite/README.md) for setup and examples.

The `airflow-typescript-provider-sqs` workspace provides `SqsHook` for sending,
receiving, and acknowledging Amazon SQS messages. It shares AWS connection
settings with S3. See the [SQS provider guide](providers/sqs/README.md).

The `airflow-typescript-provider-kafka` workspace provides `KafkaHook` for
publishing messages and working with Kafka producers, consumers, and admin
clients. It uses Airflow-style Kafka connection extras and includes a Kafka
connection tester. See the
[Kafka provider guide](providers/kafka/README.md).

`AIRFLOW_VAR_{KEY}` environment values take precedence over stored Variables.
Connections can be provided with `AIRFLOW_CONN_{CONN_ID}` as a URI or JSON
object, or stored through the `/api/v2/connections` REST endpoints. Task clients
check their environment first, then read a stored connection. The API lists and
returns stored connections with passwords and sensitive `extra` fields masked.
Use `PATCH /api/v2/connections` for bulk create, update, and delete actions.
Set `AIRFLOW__CORE__TEST_CONNECTION=Enabled` to test connections with
`POST /api/v2/connections/test`. Send only `connection_id` to test its
environment or stored value, or send the complete connection fields to test
those values as submitted.
The built-in PostgreSQL tester supports `postgres` and `postgresql`; pass
additional `ConnectionTestProvider` implementations through
`AirflowApiServer`'s `connectionTestProviders` option.
Custom testers receive an `AbortSignal`; propagate it to in-flight network or
driver calls so cancellation can finish the check promptly. Custom testers may
replace a built-in connection type; register each custom connection type once.
Register `mysqlConnectionProvider` to make MySQL connection tests available.
Register `mongoConnectionProvider` to make MongoDB connection tests available.
Register `gcsConnectionProvider` to make Google Cloud connection tests available.
Register `redisConnectionProvider` to make Redis connection tests available.
Register `s3ConnectionProvider` to make AWS connection tests available through
STS `GetCallerIdentity`.
Register `kafkaConnectionProvider` to enable Kafka connection tests.
Built-in connection providers declare package metadata for the provider API;
custom providers can publish the same fields with `airflowProvider` metadata.
Use `POST /api/v2/connections/enqueue-test` to run a connection test through a
worker. The response contains a polling token; send it in the
`Airflow-Connection-Test-Token` header to `GET /api/v2/connections/enqueue-test`
for the request state and result. `commit_on_success` saves the connection
after a successful test and defaults to `false`. Set `queue` on the request to
route it to workers started with `airflow-ts worker --queue <name>`; both sides
use `default` when no queue is specified. Tasks can set the same routing field,
for example `task('load', run, { queue: 'warehouse' })`. Workers claim tasks and
connection tests from their configured queue. Register worker-side testers
through `TaskWorkerService`'s `connectionTestProviders` option. Set `executor` on
the request to route a test to workers started with `--executor <name>`.
Connection-test workers renew their leases while a test runs and keep the claim
active until its result is recorded.
Providers can declare default Connections and register them through
`AirflowApiServer`'s `connectionProviders` option. Call
`POST /api/v2/connections/defaults` to create the registered defaults; the
endpoint returns `204` and retains any already configured connections.
The `api-server` command can load an explicit JavaScript module that exports
any combination of `connectionProviders`, `taskExtraLinkProviders`,
`authRedirectProvider`, `authManager`, `airflowPlugins`, `timetableFactories`,
`partitionMapperFactories`, `partitionWindowFactories`, and `pluginImportErrors`,
selected with `--provider-config <module.js>` or `AIRFLOW_TS_PROVIDER_CONFIG`.
The `scheduler`, `worker`, and `run` commands accept the same configuration to
load plugin template macros and scheduling factories. The plugin arrays populate `GET /api/v2/plugins` and
`GET /api/v2/plugins/importErrors` with Airflow-compatible response fields.
The plugin catalog supports offset pagination, and the import-error route
returns all registered entries.

Provide an `authRedirectProvider` to configure the stable login and logout
redirect routes. Its `getLoginUrl` method returns the sign-in URL; optional
`getLogoutUrl` returns the sign-out URL, and an omitted URL falls back to the
sign-in URL. `GET /api/v2/auth/login?next=...` forwards a same-origin `next`
value to the sign-in URL and rejects unsafe destinations. Both routes return a
307 redirect. When no provider is configured, they return 503.

```ts
import type { AuthRedirectProvider } from 'airflow-typescript';

export const authRedirectProvider: AuthRedirectProvider = {
  getLoginUrl: () => 'https://login.example.com/sign-in',
  getLogoutUrl: () => 'https://login.example.com/sign-out',
};
```

Provide an `authManager` to authenticate API requests and authorize each request
against its method, route, and request context. Its `authenticate` method
returns a user or `null`; `authorizeRequest` returns whether that user can use
the requested route. `POST /auth/token` delegates credential validation and
access-token creation to the manager and returns the Airflow token response
fields. Configure it in the API provider module with `--provider-config` or
`AIRFLOW_TS_PROVIDER_CONFIG`:

```ts
import type { AuthManager } from 'airflow-typescript';

export const authManager: AuthManager = {
  authenticate: ({ headers }) => identityService.authenticate(headers.authorization),
  authorizeRequest: (user, request) =>
    accessPolicy.allows(user, request.method, request.route),
  createAccessToken: (credentials) => identityService.createAccessToken(credentials),
  getCliLoginMethods: () => ({
    grantTypesSupported: ['authorization_code'],
    codeChallengeMethodsSupported: ['S256'],
    authorizationEndpoint: 'https://identity.example.com/authorize',
    deviceAuthorizationEndpoint: null,
    tokenEndpoint: 'https://identity.example.com/token',
  }),
};
```

Health, version, login, logout, and token routes support service setup. The
existing `AIRFLOW_TS_API_TOKEN` remains available, and execution workload
endpoints continue to use their workload credentials.

For CLI login discovery, implement `getCliLoginMethods()` on the authentication
manager. The public `GET /api/v2/auth/cli/metadata` route returns the advertised
grant types, challenge methods, and endpoints. Managers can return empty lists
and `null` endpoints when they offer no CLI login flow.

Tasks can declare named extra links with `extraLinks` in their options. Register
matching `TaskExtraLinkProvider` entries through `AirflowApiServer`'s
`taskExtraLinkProviders` option or export a `taskExtraLinkProviders` array from
the API provider module. A resolver receives the DAG run, run configuration,
and task instance, then returns a URL or `null`. The stable
`GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links`
route resolves the declared links for the selected task instance.

```ts
const inspectWarehouse = task('inspect_warehouse', run, {
  extraLinks: ['Warehouse job'],
});

export const taskExtraLinkProviders = [{
  name: 'Warehouse job',
  getLink: ({ dagRunConf }) =>
    typeof dagRunConf.job_url === 'string' ? dagRunConf.job_url : null,
}];
```

Provide `externalLogUrlProvider` when task logs are hosted by an external
service. The resolver receives the task attempt, DAG run, run configuration,
and try number. The API exposes its result at
`GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}`.

```ts
import type { ExternalLogUrlProvider } from 'airflow-typescript';

export const externalLogUrlProvider: ExternalLogUrlProvider = ({ taskInstance, tryNumber }) =>
  `https://logs.example/tasks/${encodeURIComponent(taskInstance.runId)}/${encodeURIComponent(taskInstance.taskId)}/${tryNumber}`;
```

Set `AIRFLOW__CORE__FERNET_KEY` to an Airflow Fernet key to encrypt stored
passwords, `extra` values, Variables, and task trigger arguments at rest.
Existing Variables remain readable and use the configured key when their value
is next written. Comma-separated keys support reading values during key
rotation. Use the same keys on the scheduler, triggerer, and API server.

To rotate encrypted records, place the new key first and the previous key
second in `AIRFLOW__CORE__FERNET_KEY` on every metadata reader and writer.
Then validate and rotate the stored records.

```sh
airflow-ts rotate-fernet-key --dry-run
airflow-ts rotate-fernet-key --yes
```

Rotation covers Variables, connection passwords and extras, task trigger
arguments, and connection-test payloads. Once rotation succeeds, keep the new
key configured and retire the previous key. Plaintext values use the configured
key on their next write.

Set task retries with `task('name', run, { retries: 2, retryDelayMs: 500 })`.
The core defaults are zero retries and a five-minute retry delay. Configure the
defaults in seconds with `AIRFLOW__CORE__DEFAULT_TASK_RETRIES` and
`AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY`; task options override those values.
Set `retryExponentialBackoff` to a positive multiplier such as `2` to grow retry
delays exponentially. The delay uses stable per-task-attempt jitter and is capped
at one day by default. Set `AIRFLOW__CORE__MAX_TASK_RETRY_DELAY` to change the
global cap, or set `maxRetryDelayMs` on a task for a lower task-specific cap.
Set `retryDelayMs: 0` with `retryExponentialBackoff: 0` for immediate retries.
Choose retry behavior by exception with `retryPolicy`. Rules run in order;
exception constructors match subclasses by default, and names can be supplied as
strings for errors returned by remote task workers. A policy can retry with its
own delay, fail immediately, reschedule without spending a retry, or defer to
the task's normal retry settings. Process and Execution API runners evaluate
policies from the run's pinned DAG bundle, so metadata-only scheduling supports
custom retry policies while keeping retry timing and reschedule bounds in the
scheduler.

```ts
import { ExceptionRetryPolicy, RetryAction, RetryRule, task } from 'airflow-typescript';

class WarehouseBusyError extends Error {}

const warehouseRetryPolicy = new ExceptionRetryPolicy({
  rules: [
    new RetryRule({
      exception: WarehouseBusyError,
      action: RetryAction.RESCHEDULE,
      retryDelayMs: 10 * 60_000,
      maxReschedules: 24,
      reason: 'Warehouse capacity is full',
    }),
    new RetryRule({
      exception: 'UnauthorizedError',
      action: RetryAction.FAIL,
      reason: 'Credentials need attention',
    }),
  ],
});

const loadWarehouse = task('load_warehouse', async () => {}, {
  retries: 3,
  retryDelayMs: 60_000,
  retryPolicy: warehouseRetryPolicy,
});
```

`RetryDecision.retry({ delayMs, reason })`, `RetryDecision.fail(reason)`,
`RetryDecision.reschedule({ delayMs, maxReschedules, rescheduleTimeoutMs, reason })`,
and `RetryDecision.default()` are available to custom `RetryPolicy` evaluators.
Policies may return a promise and receive the exception, current try number,
maximum tries, and task context. Built-in errors such as `RangeError` and
`TypeError` retain their types across worker boundaries. `ChainRetryPolicy` runs
policies in order and uses the first non-default decision. A retry still follows the configured
maximum try count. A reschedule keeps the current try, requires at least one
bound, records its next run time, and resumes at that time after a persisted DAG
run restarts. Its bounds count reschedules made by a reschedule-mode sensor as
well; when a bound is reached, normal task retry settings apply.
Limit each task attempt with `executionTimeoutMs`, in milliseconds. A timed-out
attempt follows the task's retry policy. Set
`AIRFLOW__CORE__DEFAULT_TASK_EXECUTION_TIMEOUT` to an integer number of seconds
to apply a default to tasks that do not set the option. A value of `0` leaves
the task attempt unbounded. Active runners receive
an abort signal through `context.signal`. The process runner gives the task the
configured cleanup window, then sends `SIGTERM` and `SIGKILL` if needed. Set
`AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME` in seconds; it defaults to 60 seconds.
Tasks can use named queues, named pools, and weighted scheduling with
`task('load', run, { queue: 'warehouse', pool: 'analytics', poolSlots: 2, priorityWeight: 5 })`.
`poolSlots` and `priorityWeight` default to 1; `weightRule` accepts
`downstream`, `upstream`, or `absolute`, with `downstream` as the default. The
metadata store creates Airflow's `default_pool` with 128 slots. Create and
manage pools through the REST API. Set `AIRFLOW__CORE__DEFAULT_POOL_TASK_SLOT_COUNT`
to choose the initial slot count. A value of `-1` allows unlimited slots.
`PATCH /api/v2/pools` applies
ordered bulk create, update, and delete actions with per-action results.
Use `update_mask` on a single-pool patch to select fields. The default pool
accepts `slots` and `include_deferred` through this mask. Pool descriptions can
be set to `null`. Pool requests accept either `name` or `pool` for the name.
Queued and running tasks occupy pool slots. Set `include_deferred` on a pool
to include deferred tasks as well. Tasks awaiting human input release their
pool slots.

### Team-scoped pools

Enable multi-team pool scheduling with `AIRFLOW__CORE__MULTI_TEAM=True` on
the scheduler, DAG processor, and administration processes that manage teams.
Create the team before publishing its DAG bundle. Each team receives a
`default_pool_<team>` with the configured default slot count.

```sh
export AIRFLOW__CORE__MULTI_TEAM=True
airflow-ts teams create analytics
airflow-ts pools set warehouse 4 "Analytics warehouse" --team-name analytics
airflow-ts dag-processor ./dags --bundle-name analytics-dags --team-name analytics
```

Tasks in the bundle use the team's default pool when their task, group, and
DAG defaults leave the pool unset. Set `pool: 'warehouse'` to use the named
team pool. An explicitly selected `default_pool` or another global pool is
available to every team. The scheduler checks bundle ownership when admitting
tasks to a team pool.

Republish older bundles to preserve an explicitly selected `default_pool`.
Older serialized tasks use the team's default pool until republished.

Use `teams assign-bundle BUNDLE TEAM` or `teams unassign-bundle BUNDLE` to
change an existing bundle's ownership after its active runs finish. Keep the
DAG processor's `--team-name` aligned with the bundle's intended owner.
Team pools can also be managed through the pool API's `team_name` field.
Team deletion releases its default pool once its other resources are removed.
The metadata migration registers teams from existing connections and creates
their default pools. Existing pools with the same names must have matching
ownership before the migration runs.

### Team-scoped executors

Set `AIRFLOW__CORE__EXECUTOR` to a comma-separated global executor list,
followed by optional team lists. The first executor in each list is its default.
Use `alias:Name` to give an executor a task-facing name.

```sh
export AIRFLOW__CORE__EXECUTOR='LocalExecutor;analytics=warehouse:ExecutionApi'
export AIRFLOW__ANALYTICS___EXECUTION_API__API_URL=https://airflow.example
```

Register runner implementations in the provider configuration module. Each
team's registered name uses `team::alias` or `team::Name`. The selected name
is included in remote workloads and can be used with `worker --executor`.

```js
import { ExecutionApiTaskRunner, getAirflowTeamConfigEnvironmentValue } from 'airflow-typescript';

/** @param {string} key */
function setting(key) {
  const value = getAirflowTeamConfigEnvironmentValue('analytics', 'execution_api', key);
  if (!value) throw new Error(`Set the analytics execution API setting ${key}`);
  return value;
}

export const taskRunners = {
  'analytics::warehouse': new ExecutionApiTaskRunner({
    apiUrl: setting('api_url'),
    apiToken: setting('api_token'),
  }),
};
```

Start the scheduler with `--provider-config ./runners.mjs` and the DAG directory.
Start a matching worker with `--executor 'analytics::warehouse'`. A task can
select `warehouse`, `ExecutionApi`, or a configured global executor by name.
Team configuration values use `AIRFLOW__TEAM___SECTION__KEY` and can be read
with `getAirflowTeamConfigEnvironmentValue`. Custom runners set
`supportsMultiTeam: true` and receive the selected executor name on task and
callback operations.

### Team-scoped variables and connections

Assign variables and connections to a team with the CLI or the API's
`team_name` field. Keys and connection IDs remain unique across the deployment.

```sh
airflow-ts variables set region eu-central-1 --team-name analytics
airflow-ts connections add warehouse --conn-type postgres --team-name analytics
airflow-ts variables get region --team-name analytics
airflow-ts connections get warehouse --team-name analytics
```

Tasks read resources owned by their bundle's team and global resources. A task
can create and update its team's variables. Use `variables set KEY VALUE --global`
to move a stored variable to the global scope. Variable JSON exports and
connection JSON and YAML exports include ownership. Connection environment exports use the team prefix when
the team and ID form valid environment names.

Environment values support `AIRFLOW_VAR__ANALYTICS___REGION` and
`AIRFLOW_CONN__ANALYTICS___WAREHOUSE`. A team-specific environment value takes
precedence over the global environment value. The metadata store supplies the
remaining lookup. Environment resource IDs containing `___` are reserved for
this format.

For an auth manager, add `authorizeTeam(user, context)` to grant access to
team-owned DAGs, pools, variables, and connections. The context includes
`teamName`, `resource`, `action`, and the request. Team-owned list entries are
filtered before pagination. DAG access also covers bundle files, runs, task
instances, XCom administration, and backfills. Global resources follow
`authorizeRequest`. The API token grants deployment-wide access. Use request
authorization for deployment-wide endpoints such as event logs, assets, and
triggers.

### Team-scoped asset scheduling

In multi-team mode, a DAG receives asset events from its own team and global
DAGs by default. Use `AssetAccessControl` on a schedule to accept events from
other teams. Use it on a task outlet to select the teams that can receive that
task's events.

```ts
import { Asset, AssetAccessControl } from 'airflow-typescript';

const output = new Asset('s3://warehouse/orders', {
  accessControl: new AssetAccessControl({ consumerTeams: ['analytics'] }),
});
const input = new Asset('s3://warehouse/orders', {
  accessControl: new AssetAccessControl({ producerTeams: ['commerce'] }),
});
```

Use `output` as a task outlet in the `commerce` team and `input` as a DAG
schedule in `analytics`. Both settings apply to cross-team delivery.
`consumerTeams: []` limits delivery to the producing team and global DAGs.
`allowGlobal: false` on a schedule limits global producers, and on an outlet
limits global consumers. Same-team delivery remains available.

Asset events created through `POST /api/v2/assets/events` can include a
`team_name`. An auth manager grants that action through
`authorizeTeam` with resource `asset` and action `create`. Events created
without a team through the API can trigger global DAGs. The scheduler retains
the producer's team and outlet settings with each event.

Task XCom reads can access the task's own team and global DAGs. Task XCom writes
stay within the task's team. Tasks in global DAGs use global XComs. These rules
apply to local execution and the Execution API when multi-team mode is enabled.
Administration API access follows the configured request authorization.

### Team-scoped triggerers

In multi-team mode, run a triggerer for each team and a global triggerer for
global DAGs and asset watchers. Each team triggerer handles its team's deferred
tasks and async deadline callbacks.

```sh
airflow-ts triggerer --team-name analytics --capacity 100
airflow-ts triggerer --capacity 100
```

Use `--queues q1,q2` to select task queues. Queue and team selection apply
together. Run a triggerer for each required team and queue combination.
Asset watchers and deadline callback queues keep their own scheduling behavior.

The scheduler uses external triggerers by default in multi-team mode. Set
`--triggerer-mode embedded` to run a shared triggerer in the scheduler process.
For a separately managed TypeScript service, pass `teamName` to
`TriggererService` and call `initialize()` before `start()`.

The default trigger rule is `all_success`. Airflow 3.4 trigger rules include
`all_failed`, `all_done`, `all_done_setup_success`,
`all_done_min_one_success`, `all_skipped`, `one_failed`, `one_success`,
`one_done`, `none_failed`, `none_failed_min_one_success`, `none_skipped`,
and `always`. Use `skipTask('reason')` to mark a task skipped and propagate
that state through its default-rule downstream tasks. Use `failTask('reason')`
to mark a task failed immediately without using remaining retries. Mark setup
and teardown tasks with `.asSetup()` and `.asTeardown(...)`, or use the
`setup: true` and `teardown: true` task options. Work in a setup's scope waits
for that setup to succeed. Teardowns use `all_done_setup_success`. DAG run
outcomes follow the effective leaves, which include teardowns with
`onFailureFailDagRun: true`. When no effective leaves remain, the physical
leaves provide the run outcome.

Use `dependsOnPast: true` to wait for the task's instances in the previous
logical run to succeed or be skipped. With catchup enabled, the previous run
is selected from non-manual runs. `waitForDownstream: true` also waits for
the previous run's direct downstream tasks and enables `dependsOnPast`.
`ignoreFirstDependsOnPast: true` allows a newly introduced task to start when
it has no earlier task instances. The first run in a backfill can start immediately.
Use a metadata store to share this history across executors and restarts.

Set `failFast: true` on a DAG to stop running tasks and skip pending tasks
after a task fails. Teardown tasks can still run. Fail-fast DAGs use the
`all_success` and `all_done_setup_success` trigger rules.

Set `maxActiveTisPerDag` on a task to limit its active instances across runs.
Set `maxActiveTisPerDagRun` to limit its active instances within each run.
Both options apply to mapped instances and count running, deferred, and
awaiting-input instances. For example, use `{ maxActiveTisPerDag: 4,
maxActiveTisPerDagRun: 2 }` to share four slots across runs with at most two
per run.

Schedulers sharing a metadata database coordinate pool and task slots through
short-lived claims. A claim becomes a running task in the same transaction
that consumes it. Expired claims are released on the next scheduling attempt,
and an expired owner can retry admission.

Schedulers also renew a DAG-run execution lease every 20 seconds. After a
lease expires, another scheduler can recover the run. Interrupted running tasks
use their retry policy, count, and delay, and queued tasks return to scheduling.
Retry and failure callbacks run for the recovered task transitions.
Use `TaskInstanceLostError` in a retry policy to choose how interrupted tasks
are handled.
Remote workloads are asked to stop before recovery proceeds. Use idempotent task
operations to support replay after an interruption.

Triggerers and deadline workers renew execution leases while work is active.
Expired leases can be reclaimed, and only the current owner can update
execution metadata. Use idempotent callbacks and watcher operations to support
replay after a worker interruption.

When upgrading to execution leases, stop older schedulers before starting the
new version. Keep the clocks of hosts sharing the metadata database synchronized
so lease expiry is consistent.

Define DAG-wide and task-specific parameters with JSON Schema validation. Task
parameters override DAG parameters, and DAG-run configuration overrides those
values by default. Set `AIRFLOW__CORE__DAG_RUN_CONF_OVERRIDES_PARAMS=false` to
keep run configuration separate; tasks can read validated values through
`context.params` and the original configuration through `context.dagRunConf`.
TaskFlow tasks can also inspect immutable run and task snapshots through
`context.dagRun` and `context.taskInstance`.

```ts
import { DAG, LocalExecutor, Param, task } from 'airflow-typescript';

const summarize = task('summarize', ({ params }) => ({
  region: params.region,
  limit: params.limit,
}), {
  params: { limit: new Param(100, { type: 'integer', minimum: 1, maximum: 500 }) },
});

const regionalOrders = new DAG({
  dagId: 'regional-orders',
  params: { region: new Param('eu', { type: 'string', enum: ['eu', 'us'] }) },
  tasks: [summarize],
});

await new LocalExecutor().run(regionalOrders, { params: { region: 'us', limit: 25 } });
```

Pair a setup with its teardown:

```ts
const prepare = task('prepare', async () => 'ready').asSetup();
const process = task('process', async () => 'done').dependsOn(prepare);
const cleanup = task('cleanup', async () => 'clean')
  .asTeardown({ setups: prepare })
  .dependsOn(process);
```

`asTeardown({ setups })` marks the setup task and adds the direct setup
dependency. Tasks between the setup and teardown inherit the setup success
requirement, and the teardown runs after its upstream tasks finish.
The teardown also waits for every task between its setup and teardown to
finish, including tasks behind an early-running join.

Map one task over a literal array or object, or an array or object returned by
an upstream task. Arrays map by element and objects map by value. A
`TaskOutput` reference adds the upstream dependency automatically. Multiple
mapped arguments expand as a Cartesian product. Each mapped task context exposes
its zero-based `mapIndex`.

Set `AIRFLOW__CORE__MAX_MAP_LENGTH` to limit the array or object returned by
an unmapped task used as a mapping source. The default is 1,024. A source that
exceeds the limit fails through the usual task retry handling. Set
`AIRFLOW_TS_MAX_MAPPED_INSTANCES` to a positive integer to configure the
separate limit on total instances per mapped task, including Cartesian products
and literal inputs. Its default is also 1,024.

```ts
const listRegions = task('list_regions', async () => ['eu', 'us']);
const loadRegion = task('load_region', async (context, arguments_) => ({
  source: arguments_.source,
  region: arguments_.region,
  mapIndex: context.mapIndex,
}))
  .partial({ source: 'orders' })
  .expand({ region: listRegions.output });
const summarizeRegions = task('summarize_regions', ({ xcom }) =>
  xcom.pull<readonly unknown[]>('load_region') ?? [],
).dependsOn(loadRegion);

const regionalOrders = new DAG({
  dagId: 'regional-orders',
  tasks: [listRegions, loadRegion, summarizeRegions],
});
```

Mapped task return values can be collected with `context.xcom.pull(taskId)` in
map-index order. Returning `null` or `undefined` omits that instance from the
automatic return-value collection. Use `.partial({...})` for shared callable arguments and
`.expand({...})` for values to map. Mapping inputs may be literal arrays or
upstream task outputs. Object inputs produce `[key, value]` pairs. For parse-time
inputs, pass a literal array such as
`.expand({ region: ['eu', 'us'] })`, or an object such as
`.expand({ region: { europe: 'eu', america: 'us' } })`.

Use `.expandKwargs()` when each mapped value contains several task arguments:

```ts
const listPartitions = task('list_partitions', async () => [
  { table: 'orders', partition: '2026-01' },
  { table: 'customers', partition: '2026-01' },
]);
const loadPartition = task('load_partition', async (_context, arguments_) => arguments_)
  .expandKwargs(listPartitions.output);
```

`expandKwargs()` accepts a literal array of argument objects or an upstream task
output containing that array, and combines each object with any `.partial()`
arguments.

Use `.map()`, `.zip()`, and `.concat()` to prepare mapping inputs from task
outputs. Transformations run with the downstream task in its execution environment.
They can call `skipTask()` to skip the corresponding mapped instance.

```ts
const files = task('files', () => ['a.csv', 'b.csv']);
const names = task('names', () => ['first', 'second']);
const load = task('load', async (_context, args) => args)
  .expandKwargs(files.output.zip(names.output)
    .map(([file, name]) => ({ file, name })));

const combined = files.output.concat(['c.csv']);
const loadAll = task('load_all', async (_context, args) => args)
  .expand({ file: combined });
```

`zip()` stops at the shortest input. Use `zipLongest(fillValue, ...sources)`
to fill missing entries. Expressions can be chained and can include literal arrays.
Keep transformation functions free of side effects because rendering a mapped
instance label may evaluate them again.

Map a whole group when several tasks should process each input together.
Pass group inputs into task arguments with `.partial()`.

```ts
const files = task('files', () => ['a.csv', 'b.csv']);
const processFiles = mappedTaskGroup('process_files', { file: files.output }, ({ file }) => {
  const parsed = task('parse', async (_context, args) => args.file).partial({ file });
  return task('store', async ({ xcom }) => xcom.pull('process_files.parse'))
    .dependsOn(parsed);
});
const report = task('report', ({ xcom }) => xcom.pull('process_files.store'))
  .dependsOn(processFiles);
```

Each index can advance as soon as its own upstream tasks finish. XCom reads
within the group use the matching index, while reads outside it collect the
group's mapped results. Use `mappedTaskGroupKwargs(id, keys, source, builder)`
when each input is an object of named values. Mapped groups can contain ordinary
task groups. Nested mapping and loops are supported in separate groups.

Give each mapped task instance a readable label with `mapIndexTemplate`. The
Jinja template can use mapped arguments through `task.parameters`, or values
computed by the task through `context.templateVariables`:

```ts
const loadPartition = task(
  'load_partition',
  async (_context, arguments_) => arguments_,
  { mapIndexTemplate: '{{ task.parameters.partition }}' },
).expand({ partition: ['2026-01', '2026-02'] });

const labelPartition = task(
  'label_partition',
  async (context, arguments_) => {
    context.templateVariables.label = `partition-${arguments_.partition}`;
    return arguments_;
  },
  { mapIndexTemplate: '{{ label }}' },
).expand({ partition: ['2026-01', '2026-02'] });
```

Labels render after each mapped task body and appear as `rendered_map_index` in
task-instance API responses.

Create a sensor with `sensor(taskId, poke, options)`. A poke returns a boolean or
`PokeReturnValue`; its optional XCom value is published when the sensor succeeds.
The default interval is 60 seconds and the default timeout is seven days.
`mode: 'poke'` keeps its worker and pool slots while waiting. Set
`mode: 'reschedule'` to release those slots between checks. `softFail` marks a
timed-out sensor skipped, and exponential backoff can be capped with `maxWaitMs`.
Exponential waits use a repeatable task-specific jitter to spread polling load.
Rescheduled sensors estimate their backoff stage from elapsed time.
Set `silentFail` to log ordinary poke errors and continue polling. Set
`neverFail` to skip on poke errors. `neverFail` and `softFail` are mutually
exclusive. A sensor's own timeout still follows `softFail`.
In reschedule mode, `timeoutMs` covers the time since the first attempt,
including retry delays. `executionTimeoutMs` sets the limit for each rescheduled
execution. In poke mode, it covers the whole execution, including waits.

```ts
import { PokeReturnValue, sensor, task } from 'airflow-typescript';

let checks = 0;
const waitForReady = sensor(
  'wait_for_ready',
  async () => new PokeReturnValue(++checks >= 2, { checks }),
  { mode: 'reschedule', pokeIntervalMs: 10, timeoutMs: 1_000 },
);
const reportChecks = task('report_checks', ({ xcom }) =>
  xcom.pull<{ checks: number }>('wait_for_ready')?.checks ?? 0,
).dependsOn(waitForReady);
```

Use `context.defer(trigger, { timeoutMs })` when a task can wait for an external
event without holding an execution slot. Trigger specifications contain a
registered trigger type and JSON arguments. When the trigger returns a JSON
event, the task callable runs again with that value in `context.triggerEvent`.
Sensors can use the same mechanism in either polling mode. XCom values written
before deferral remain available when the sensor resumes.
Run deferrable tasks with `SchedulerService` and a metadata store so trigger
state, task instances, and XCom values survive process restarts.
The task's `executionTimeoutMs` covers the whole attempt, including time spent
deferred. A trigger timeout can also be set independently with `timeoutMs`.
Retries start with a fresh execution timeout. Ready tasks can resume while other
tasks in the DAG are still running, subject to available execution slots.

```ts
import {
  createSqliteMetadataStore,
  DAG,
  SchedulerService,
  task,
  timeTrigger,
} from 'airflow-typescript';

const waitForWindow = task('wait_for_window', async (context) => {
  if (context.triggerEvent !== undefined) {
    return context.triggerEvent;
  }
  context.defer(timeTrigger(new Date(Date.now() + 30_000)), { timeoutMs: 60_000 });
});

const maintenance = new DAG({ dagId: 'maintenance', tasks: [waitForWindow] });
const metadataStore = createSqliteMetadataStore('./airflow.db');
const scheduler = new SchedulerService({ dags: [maintenance], metadataStore });
scheduler.start();
```

`timeTrigger(date)` is included. Register other trigger types with
`registerTrigger(type, factory)`, or pass a `TriggerRegistry` to
`SchedulerService` to add or override trigger types. A factory receives the saved JSON arguments and returns a
runtime with `run(signal)`, which resolves to a JSON event. The factory's
optional second argument provides `getConnectionOrThrow(connectionId)` for
connection lookup in the triggerer. Trigger runtimes
can use the `AbortSignal` to release resources when a run completes or the
triggerer shuts down. A runtime can also accept a second argument, `logs`, and
call `await logs?.write('Waiting for the source')` to record a message. Messages
are visible to readers of the task logs, so keep credentials and sensitive data
out of them. The write returns `false` if the trigger lease has ended.
Event trigger runtimes can use the same optional log writer. Inspect task,
asset watcher, and async deadline callback triggers with `GET /api/v2/triggers` and read their logs at
`GET /api/v2/triggers/{trigger_id}/logs`.
`SchedulerService` starts an embedded triggerer by default in single-team mode.
Run standalone
triggerers to scale deferred tasks, asset watchers, and async deadline callbacks
across processes. Set `--triggerer-mode external` on the scheduler to route
their polling to the standalone processes. Each standalone triggerer uses its
own `--capacity` setting.

```sh
airflow-ts scheduler --triggerer-mode external
airflow-ts triggerer --capacity 100 --poll-interval 1000 --lease-duration 30000 --bundle-cache-dir ./triggerer-bundles
```

`TriggererService` is also exported for deployments that manage service
lifecycles in TypeScript. Standalone triggerers share the scheduler's metadata
database and provider configuration.
Standalone triggerers materialize pinned DAG bundles in their local cache for
async callbacks. Use `--bundle-cache-dir` to select a writable directory on
each host where Node can resolve the DAG's dependencies. Configure named callback
queues through the triggerer service's
`deadlineCallbackQueues` option or export `deadlineCallbackQueues` from the
provider configuration module used by the CLI. In-memory DAGs with async
callbacks run through the embedded triggerer.

```js
export const deadlineCallbackQueues = {
  notifications: async (run, invocation, signal) => {
    signal.throwIfAborted();
    await run(invocation);
  },
};
```

Tasks can request a durable human response with `context.requestInput()`. The
task enters `awaiting_input` while the triggerer waits, then resumes with the
recorded choice and parameter values. Set `responseTimeoutMs` and `defaults` to
resume with selected defaults when a response window expires.

```ts
import { task } from 'airflow-typescript';

const requestApproval = task('request_approval', async ({ requestInput }) => {
  const response = await requestInput({
    subject: 'Approve the release',
    options: ['approve', 'decline'],
    params: {
      comment: {
        value: '',
        description: 'Add a note for the release record.',
        schema: { type: 'string', maxLength: 500 },
      },
    },
    responseTimeoutMs: 86_400_000,
    defaults: ['decline'],
  });
  return { decision: response.chosenOptions[0], comment: response.paramsInput.comment };
});
```

Manage requests through `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails`
and the task-instance `GET` and `PATCH` route at
`/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails`.
The collection accepts `limit`, `offset`, `response_received`, `task_id`,
`map_index`, DAG and task ID patterns, subject and body searches, task state,
teams, respondent IDs and names, and creation date ranges. Use `order_by` to
sort by task instance ID, subject, response time, creation time, or respondent.
Use `~` for either path ID to include all matching DAGs or runs.
A response contains `chosen_options` and optional `params_input`;
include `request_created_at` from the GET response to identify the request
being answered. Request history is available at the task-instance route's
`/tries/{try_number}` path.

## Dependency helpers

Use `chain` for pairwise dependency chains, `chainLinear` for all-to-all
connections between adjacent layers, and `crossDownstream` to connect every
upstream node to every downstream node. Each helper accepts tasks, task outputs,
and task groups.

```ts
import { chain, chainLinear, crossDownstream, task } from 'airflow-typescript';

const readNorth = task('read_north', async () => 'north');
const readSouth = task('read_south', async () => 'south');
const validateNorth = task('validate_north', async () => 'valid');
const validateSouth = task('validate_south', async () => 'valid');
const publish = task('publish', async () => 'published');
const archiveNorth = task('archive_north', async () => 'archived');
const archiveSouth = task('archive_south', async () => 'archived');

chain([readNorth, readSouth], [validateNorth, validateSouth]);
chainLinear([validateNorth, validateSouth], publish);
crossDownstream([readNorth, readSouth], [archiveNorth, archiveSouth]);
```

`chain` connects matching entries when both adjacent elements are arrays of the
same length. A single task or group fans out to an array, and an array fans in
to a single task or group.

## Edge labels

Use `Label.of(text).on(reference)` with `before`, `after`, or `dependsOn` to
label a dependency in the DAG graph. One label can name several edges, and a
label can be added to a dependency that was already declared through a task
input or a dependency helper.

```ts
import { DAG, Label, task } from 'airflow-typescript';

const inspect = task('inspect', async () => 'accepted');
const publish = task('publish', async () => 'published')
  .dependsOn(Label.of('accepted rows').on(inspect));
const review = task('review', async () => 'reviewed');
inspect.before(Label.of('needs review').on(review));

const labeledDag = new DAG({ dagId: 'labeled', tasks: [inspect, publish, review] });
console.log(labeledDag.toDefinition().edgeInfo);
```

## Task groups

Use `taskGroup(groupId, build, options)` to organize related tasks. Tasks and
nested groups receive qualified IDs such as `ingest.read` and
`ingest.validate.parse`. Return task references from the builder through its
`value` property. Define the graph synchronously in the builder. A group
dependency connects every upstream leaf task to the downstream group's root
tasks, and a task can depend on a group directly.

```ts
import { DAG, task, taskGroup } from 'airflow-typescript';

const ingest = taskGroup('ingest', () => {
  const read = task('read', async () => ['a.csv', 'b.csv']);
  const validate = task('validate', async () => 'valid').dependsOn(read);
  return { read, validate };
}, {
  defaultArgs: { retries: 2 },
  tooltip: 'Read and validate source files',
});

const transform = taskGroup('transform', () => {
  const normalize = task('normalize', async () => 'normalized');
  const summarize = task('summarize', async () => 'summary').dependsOn(normalize);
  return { normalize, summarize };
}).dependsOn(ingest);

const publish = task('publish', async () => 'published').dependsOn(transform);

const pipeline = new DAG({
  dagId: 'pipeline',
  tasks: [ingest, transform, publish],
});

console.log(ingest.value.validate.taskId); // ingest.validate
console.log(pipeline.toDefinition().taskGroups.map(({ groupId }) => groupId));
```

Task groups can be nested, and their hierarchy and display metadata are
available in serialized DAG definitions. `uiColor`, `uiFgColor`, and
`displayName` customize group presentation metadata. `defaultArgs` flow into
nested groups; child group defaults override inherited values, and explicit
task options override group defaults.

Set `defaultArgs` on a `DAG` or `DagBuilder` to provide defaults for every task.
Group defaults override DAG defaults, and task options take precedence over both.
For example, use `defaultArgs: { retries: 2, retryDelayMs: 1000 }` to share a
retry policy across the DAG.

Set `prefixGroupId: false` to keep task and nested-group IDs written inside a
group as written. Those IDs must be unique across the DAG. Prefixing remains
enabled by default.

```ts
const checks = taskGroup('checks', () => {
  const validate = task('validate_rows', async () => 'valid');
  return validate;
}, { prefixGroupId: false });
```

Call `.loop({ maxIterations, until })` on a task group to repeat its tasks.
The group needs one non-teardown terminal task. Its loop context uses a
one-based `index`; `previous` contains the terminal result from the prior
iteration, and the `until` callback receives the current terminal result as
`result`. Returning `true` stops the loop. Without `until`, the loop stops at
`maxIterations`. Teardown tasks run alongside the loop's normal teardown
semantics and do not hold up the next iteration.
The generated gate task evaluates `until` from the run's pinned DAG bundle,
including when the scheduler plans from serialized definitions.

```ts
import { DAG, task, taskGroup } from 'airflow-typescript';

const converge = taskGroup('converge', () => {
  const advance = task('advance', ({ loop }) =>
    (typeof loop?.previous === 'number' ? loop.previous : 0) + 1,
  );
  return advance;
}).loop({
  maxIterations: 5,
  until: ({ result }) => typeof result === 'number' && result >= 3,
});

const report = task('report', ({ xcom }) => xcom.pull('converge.advance'))
  .dependsOn(converge);

const convergenceDag = new DAG({ dagId: 'convergence', tasks: [converge, report] });
```

Loop task XCom reads inside the group are scoped to the current iteration. A
read outside the group returns current results in iteration order. Clearing a
loop gate through the REST API includes later iterations by default, including
when the gate is selected through downstream dependencies. Set
`include_later_loop_iterations` to `false` to keep those iterations current.
Replaced iterations remain available through their region-specific try and log
routes.

## Asset scheduling

Create assets with `asset(uri)`. Declare task outputs with `outlets`, and
declare the assets a task reads with `inlets`. A successful task publishes one
event for each outlet. Use `context.outletEvents.set(asset, extra)` to attach
JSON metadata to that event.

```ts
import { asset, DAG, task } from 'airflow-typescript';

const orders = asset('s3://warehouse/orders.parquet');
const inventory = asset('s3://warehouse/inventory.parquet');

const publishOrders = task('publish_orders', async ({ outletEvents }) => {
  outletEvents.set(orders, { rowCount: 125 });
}, { outlets: [orders] });

const summarize = task('summarize', ({ inletEvents, triggeringAssetEvents }) => ({
  orderUpdates: triggeringAssetEvents[orders.uri]?.length ?? 0,
  latestInventory: inletEvents[inventory.uri]?.at(-1)?.timestamp ?? null,
}), { inlets: [orders, inventory] });

const producer = new DAG({ dagId: 'publish-orders', tasks: [publishOrders] });
const consumer = new DAG({
  dagId: 'summarize-warehouse',
  schedule: orders.and(inventory),
  tasks: [summarize],
});
```

An asset array is an AND schedule. Use `.or()` for a choice of assets and
nested `.and()` / `.or()` expressions for combined conditions. Single-asset and
OR schedules create one run per event by default; AND schedules batch the
events needed to satisfy the condition. Set `batchAssetEvents` to control
batching for single-asset and OR schedules. Asset-triggered run contexts have
`null` logical dates and data intervals, and expose events in
`triggeringAssetEvents`. Asset events are queued for active DAGs. With
`catchup: true`, once queued events satisfy a schedule, the run can also
include earlier unconsumed events. When `batchAssetEvents` is omitted, the DAG uses
`AIRFLOW__SCHEDULER__BATCH_ASSET_EVENTS` (default `false`); an explicit DAG or
partition-timetable value takes precedence. Asset AND conditions and rollup
partition mappers batch the events they need. When batching is enabled, completed
alternatives contribute their events to the run. Events for alternatives still
waiting remain available for a later run. Partition keys and dates flow into
task context. Batched events for the same downstream partition share a pending
run, while fan-out targets are scheduled independently. A ready partition can
run while an older partition waits for more events. Pending runs are rebuilt
from their events when a mapper changes. Existing pending groups retain their
grouping when the batching setting changes.

Filter asset events through `GET /api/v2/assets/events` with repeated
`extra=key=value` query parameters. The filters are combined with AND and
match string values in the event's extra metadata. For example,
`?extra=region%3Dus&extra=env%3Dprod` selects events with both values.
The endpoint also accepts `source_dag_id`, `source_task_id`, `source_run_id`,
`source_map_index`, `source_task_instance_id`, `partition_key` and the timestamp bounds `timestamp_gte`,
`timestamp_gt`, `timestamp_lte` and `timestamp_lt`. Repeat `order_by` to sort
by multiple source fields or `timestamp`, and prefix a field with `-` for
descending order. Filters and sorting apply before pagination.
Events emitted by tasks retain their task-instance UUID. Events created before
the UUID was recorded can have a null `source_task_instance_id`.
Use `name_pattern` for case-insensitive searches with `%` and `_` wildcards, or
`name_prefix_pattern` for case-sensitive prefixes. Separate alternatives with `|`.
To enable `partition_key_regexp_pattern`, set `AIRFLOW__API__REGEXP_QUERY_TIMEOUT`
to a positive timeout in seconds. The API server also accepts `regexpQueryTimeoutMs`.
PostgreSQL uses its regular-expression engine with a statement timeout. SQLite
uses JavaScript regular expressions in a worker with a request timeout.

### Partition-aware scheduling

Custom partition mappers can be saved with a DAG and restored by the scheduler.
Implement `SerializablePartitionMapper` and export a `partitionMapperFactories`
map from the provider configuration. Factories also work inside `RollupMapper`,
`FanOutMapper`, `ChainMapper`, and `ProductMapper`.

```ts
import type { PartitionMapperFactory, SerializablePartitionMapper } from 'airflow-typescript';

export class PrefixMapper implements SerializablePartitionMapper {
  readonly type = 'company.prefix.v1';

  constructor(readonly prefix: string) {
    if (!prefix.length) throw new TypeError('A prefix is required.');
  }

  serialize() {
    return { prefix: this.prefix };
  }

  mapPartitionKey(key: string) {
    const partitionKey = key.startsWith(this.prefix) ? key.slice(this.prefix.length) : key;
    return [{ partitionKey, upstreamPartitionKeys: [key], partitionDate: null }];
  }
}

export const partitionMapperFactories: Record<string, PartitionMapperFactory> = {
  'company.prefix.v1': ({ prefix }) => {
    if (typeof prefix !== 'string') throw new TypeError('Expected a prefix.');
    return new PrefixMapper(prefix);
  },
};
```

Pass the module through `--provider-config` or `AIRFLOW_TS_PROVIDER_CONFIG`
to each service. Programmatic applications can call
`registerPartitionMapper(type, factory)` before reading stored definitions.
Mappers used with a window can also implement `decodeDownstream`,
`encodeUpstream`, and `formatDownstream`.

Custom windows extend `Window` with the `custom` type, a stable
`windowType`, and a JSON `serialize()` method. Export their factories from
the same configuration module. Each factory receives the saved data and direction.

```ts
import { Window, WindowDirection } from 'airflow-typescript';
import type {
  PartitionWindowFactory, SerializablePartitionWindow, WindowDirectionType,
} from 'airflow-typescript';

class SelectedKeysWindow extends Window implements SerializablePartitionWindow {
  readonly windowType = 'company.selected-keys.v1';
  readonly expectedDecodedType = 'string' as const;

  constructor(readonly keys: readonly string[], direction: WindowDirectionType) {
    super('custom', direction);
  }

  serialize() {
    return { keys: this.keys };
  }

  toUpstream() {
    return this.direction === WindowDirection.BACKWARD ? [...this.keys].reverse() : this.keys;
  }
}

export const partitionWindowFactories: Record<string, PartitionWindowFactory> = {
  'company.selected-keys.v1': ({ keys }, direction) => {
    if (!Array.isArray(keys) || !keys.every((key) => typeof key === 'string')) {
      throw new TypeError('Expected string keys.');
    }
    return new SelectedKeysWindow(keys, direction);
  },
};
```

Programmatic applications can register a window with
`registerPartitionWindow(type, factory)`.

Use `CronPartitionTimetable` when a cron cadence determines the partition key.
Its default key format is `YYYY-MM-DDTHH:mm:ss` in the timetable timezone.
Use `keyFormat` with `%z` to distinguish repeated local times during
daylight-saving changes. The partition date identifies each tick even when
local-time keys repeat.
`runOffset` shifts the partition date by cron occurrences. Outlets inherit the
run partition automatically. Scheduled partition runs carry their cron tick as
`runAfter`. Backfills walk the inclusive partition-date window and use each
partition date as `runAfter`. The bounds use the timetable’s local wall time,
preserving the clock fields supplied in API requests.
Partition runs have a partition key and date, with a null logical date and data
interval. Finite cron schedules stop at their available ticks.
Partition keys contain up to 250 characters and include at least one
non-whitespace character.

```ts
import { CronPartitionTimetable, DAG, asset, task } from 'airflow-typescript';

const hourlySales = asset('s3://warehouse/sales/hourly.parquet');
const ingest = task('ingest', async ({ partitionKey, partitionDate }) => ({
  partitionKey,
  partitionDate,
}), { outlets: [hourlySales] });

const producer = new DAG({
  dagId: 'ingest-hourly-sales',
  schedule: new CronPartitionTimetable('0 * * * *', { timezone: 'UTC' }),
  tasks: [ingest],
});
```

For asset-driven consumers, use `PartitionedAssetTimetable`. Its default
`IdentityMapper` keeps each upstream key as the downstream run key. A mapper
can be selected for an asset URI with `partitionMapperConfig`:

```ts
import { DAG, PartitionedAssetTimetable, asset, task } from 'airflow-typescript';

const hourlySales = asset('s3://warehouse/sales/hourly.parquet');
const summarize = task('summarize', async ({ partitionKey, partitionDate }) => ({
  partitionKey,
  partitionDate,
}), { inlets: [hourlySales] });

const consumer = new DAG({
  dagId: 'summarize-hourly-sales',
  schedule: new PartitionedAssetTimetable({ assets: hourlySales }),
  tasks: [summarize],
});
```

Use a temporal mapper to normalize timestamp keys to a calendar period. The
default formats match Airflow 3.4. Compose it with a window and rollup mapper
when a run should wait for every upstream partition in that period:

```ts
import {
  DAG,
  DayWindow,
  PartitionedAssetTimetable,
  RollupMapper,
  StartOfDayMapper,
  asset,
  task,
} from 'airflow-typescript';

const hourlySales = asset('s3://warehouse/sales/hourly.parquet');
const summarizeDay = task('summarize_day', async ({ partitionKey, partitionDate }) => ({
  partitionKey,
  partitionDate,
}), { inlets: [hourlySales] });

const dailySummary = new DAG({
  dagId: 'daily-sales-summary',
  schedule: new PartitionedAssetTimetable({
    assets: hourlySales,
    defaultPartitionMapper: new RollupMapper({
      upstreamMapper: new StartOfDayMapper(),
      window: new DayWindow(),
    }),
  }),
  tasks: [summarizeDay],
});
```

For hourly rollups across daylight-saving transitions, use a UTC-based mapper
with the day window to cover its 24 hourly members consistently.

Use fan-out when one upstream partition represents several downstream runs.
This weekly model artifact schedules one daily inference run for each day in
its week:

```ts
import {
  DAG,
  FanOutMapper,
  PartitionedAssetTimetable,
  StartOfWeekMapper,
  WeekWindow,
  asset,
  task,
} from 'airflow-typescript';

const weeklyModel = asset('s3://warehouse/models/weekly.bin');
const runInference = task('run_inference', async ({ partitionKey }) => partitionKey, {
  inlets: [weeklyModel],
});

const dailyInference = new DAG({
  dagId: 'daily-inference',
  schedule: new PartitionedAssetTimetable({
    assets: weeklyModel,
    defaultPartitionMapper: new FanOutMapper({
      upstreamMapper: new StartOfWeekMapper(),
      window: new WeekWindow(),
      maxDownstreamKeys: 7,
    }),
  }),
  tasks: [runInference],
});
```

When a producer discovers keys while it runs, schedule it with
`PartitionedAtRuntime` and record the keys through
`context.outletEvents.addPartitions(asset, keys)`. Each unique key becomes a
partitioned asset event. The DAG run retains the partition key supplied when it
was triggered. Declared outlets without explicit keys publish an event using the
run's partition key and date. Events for other keys leave the date unset.

```ts
import { DAG, PartitionedAtRuntime, asset, task } from 'airflow-typescript';

const regionalSales = asset('s3://warehouse/sales/regions.parquet');
const publishRegions = task('publish_regions', async ({ outletEvents }) => {
  outletEvents.addPartitions(regionalSales, ['us', 'eu', 'apac']);
}, { outlets: [regionalSales] });

const producer = new DAG({
  dagId: 'publish-regional-sales',
  schedule: new PartitionedAtRuntime(),
  tasks: [publishRegions],
});
```

Use `assetAlias(name)` when a task knows what it will publish only at runtime.
Declare the alias in `outlets`, then resolve it with
`context.outletEvents.add(alias, concreteAsset, extra)`. A DAG can schedule on
the alias, and tasks can read its events through `triggeringAssetEvents` or
`inletEvents` using the alias name. The concrete asset is registered with its
event, so DAGs scheduled directly on that asset receive the same update. Alias
events use the DAG run's partition key and date. Record additional partition keys
on a declared concrete asset outlet.

```ts
import { asset, assetAlias, DAG, task } from 'airflow-typescript';

const exportsAlias = assetAlias('daily-exports');

const publishExport = task('publish_export', async ({ outletEvents }) => {
  const exportAsset = asset(`s3://warehouse/exports/${new Date().toISOString()}.parquet`);
  outletEvents.add(exportsAlias, exportAsset, { format: 'parquet' });
}, { outlets: [exportsAlias] });

const consumeExport = task('consume_export', ({ triggeringAssetEvents }) => {
  return triggeringAssetEvents[exportsAlias.name]?.map((event) => event.asset.uri) ?? [];
}, { inlets: [exportsAlias] });

const producer = new DAG({ dagId: 'publish-export', tasks: [publishExport] });
const consumer = new DAG({ dagId: 'consume-export', schedule: exportsAlias, tasks: [consumeExport] });
```

### Pull-based asset watchers

Attach an AssetWatcher to an asset when an external event source should publish
asset updates. Register an event trigger whose async iterable yields each source
event; the triggerer stores every yield as an asset event and the scheduler
creates runs through the usual asset schedule. Connect `receiveNextMessage` in
the example to the queue client used by your application.

```ts
import {
  AssetWatcher,
  AssetTriggerEvent,
  DAG,
  asset,
  eventTrigger,
  registerEventTrigger,
  task,
} from 'airflow-typescript';

registerEventTrigger('orders_queue', (args) => ({
  async *run(signal) {
    const queueName = args.queue;
    if (typeof queueName !== 'string') {
      throw new TypeError('queue must be a string.');
    }
    while (!signal.aborted) {
      const message = await receiveNextMessage(queueName, signal);
      if (message !== null) {
        yield message;
      }
    }
  },
}));

const orders = asset('queue://warehouse/orders', {
  watchers: [
    new AssetWatcher('warehouse-orders', eventTrigger('orders_queue', { queue: 'orders' })),
  ],
});

const processOrder = task('process_order', async ({ triggeringAssetEvents }) => {
  const event = triggeringAssetEvents[orders.uri]?.at(-1);
  return event?.extra.payload;
}, { inlets: [orders] });

const orderConsumer = new DAG({
  dagId: 'process-warehouse-orders',
  schedule: orders,
  tasks: [processOrder],
});
```

The watcher is identified by its asset URI and name, so DAGs that reference the
same watcher share one triggerer subscription. When a source event includes a
partition key, yield an `AssetTriggerEvent` with that key to create a partitioned
asset event. Failed subscriptions restart automatically with increasing delays
capped at five minutes.

Aliases are available from `GET /api/v2/assets/aliases` and
`GET /api/v2/assets/aliases/{asset_alias_id}`. Asset responses list the aliases
that have resolved to each concrete asset.

The REST API lists active assets and publishes externally produced events.
Use `uri` for an exact URI match, or filter by `name_pattern`,
`name_prefix_pattern`, `uri_pattern`, `uri_prefix_pattern`, and `dag_ids`.
Repeat `uri` or `dag_ids` to match several values. Set `only_active=false`
to include historical assets. Use `order_by` with `id`, `name`, `uri`,
`created_at`, or `updated_at` and prefix a field with `-` for descending order.
Asset responses include watchers and the latest event summary.
Asset and event responses mask sensitive metadata fields using the configured
Airflow sensitive-name settings.

Use an asset ID from `GET /api/v2/assets` when posting an event.

```sh
curl -X POST 'http://127.0.0.1:8080/api/v2/assets/events' \
  -H 'Content-Type: application/json' \
  -d '{"asset_id":1,"extra":{"source":"warehouse-load"},"partition_key":"2026-12-13"}'
```

Events are also available from `GET /api/v2/assets/events`, with optional
`asset_id`, `limit`, and `offset` query parameters.
Events emitted by a task in a loop include the source region ID and iteration
index. Each iteration retains its own event.

Inspect pending asset-triggered work with
`GET /api/v2/assets/{asset_id}/queuedEvents`,
`GET /api/v2/dags/{dag_id}/assets/queuedEvents`, or
`GET /api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents`. Add `before` to
select queue entries created before a date-time; collection routes also accept
`limit` and `offset`. The matching `DELETE` routes remove pending entries and
cancel their scheduler dispatch. New asset events continue to enter the queue
for their subscribed DAGs.

Combine an asset condition with a timetable using `AssetOrTimeSchedule` or
`AssetAndTimeSchedule`:

```ts
import {
  AssetAndTimeSchedule,
  AssetOrTimeSchedule,
  CronTriggerTimetable,
  DAG,
  asset,
  task,
} from 'airflow-typescript';

const orders = asset('s3://warehouse/orders.parquet');
const inventory = asset('s3://warehouse/inventory.parquet');
const hourly = new CronTriggerTimetable('0 * * * *', { timezone: 'UTC' });

const eventOrHourly = new DAG({
  dagId: 'orders-refresh',
  schedule: new AssetOrTimeSchedule({ timetable: hourly, assets: orders.or(inventory) }),
  tasks: [task('refresh', async () => 'complete')],
});

const hourlyWhenReady = new DAG({
  dagId: 'hourly-summary',
  schedule: new AssetAndTimeSchedule({ timetable: hourly, assets: orders.and(inventory) }),
  tasks: [task('summarize', async () => 'complete')],
});
```

`AssetOrTimeSchedule` creates time-scheduled runs and asset-triggered runs
independently. `AssetAndTimeSchedule` keeps the time cadence and waits for the
required asset events before creating each scheduled run. It holds the oldest
due time slot until matching events arrive, attaches those events to
`triggeringAssetEvents`, and consumes them with the run creation transaction.
Manual and backfill runs keep their regular behavior.

## Scheduling

For a cron trigger without a start date, `runImmediately=true` selects the latest
tick. A number sets the allowed age of that tick in milliseconds. The default
`false` and `null` use the larger of five minutes and ten percent of the gap
between ticks, matching Airflow 3.4's implementation. Use `0` to select a tick
only at its scheduled time.

### Custom timetables

Implement `SerializableTimetable` to persist a custom schedule. Give it a stable
`timetableType` and return a plain JSON object from `serialize()`. Register a
factory for that type before a scheduler, API server, or backfill planner reads
the DAG definition. Return valid dates and an ordered data interval from
`nextRunInfo()`, with `logicalDate` equal to the interval start. Partitioned
runs can return a null logical date and interval.
Periodic schedules advance `runAfter` with each run. A periodic partitioned
timetable also implements `iterPartitionRunInfos(earliest, latest)` to enumerate
the inclusive backfill window. Custom timetable backfills preserve the cadence
from the DAG’s schedule start for later windows. Earlier windows begin at the
requested start.

Implement `generateRunId({ runType, runAfter, dataInterval, partitionKey })` to
choose IDs for scheduled, backfill, manual, and asset-materialization runs.
Return a unique string of 1 through 250 characters matching the configured run ID
pattern. Cron partition timetables include
the partition key for scheduled and backfill runs and add a random suffix.
Explicit IDs and existing runs retain their IDs.

New run IDs use `AIRFLOW__SCHEDULER__ALLOWED_RUN_ID_PATTERN` to validate custom
values. The default accepts letters, numbers, `.`, `_`, `~`, `:`, `+`, and `-`.
Patterns match from the start. JavaScript syntax is supported alongside Python's
leading `i`, `m`, `s`, `u`, and `x` flags, named groups and references, and
`\A` and `\Z` anchors. Character classes use JavaScript's Unicode semantics.
Manual runs can use `manual__` or a custom prefix. Other Airflow run type prefixes
identify their corresponding run types. Set
`AIRFLOW__CORE__ALLOW_DOUBLE_DOT_IN_IDS=true` to retain consecutive dots in
existing DAG and run IDs. Asset-triggered IDs include an eight-character suffix
when the logical date is absent.

```ts
import { CronDataIntervalTimetable } from 'airflow-typescript';
import type { TimetableFactory } from 'airflow-typescript';

export class WeekdayTimetable extends CronDataIntervalTimetable {
  readonly timetableType = 'company.weekday.v1';

  constructor(timezone: string) {
    super('0 9 * * 1-5', { timezone });
  }

  serialize() {
    return { timezone: this.timezone };
  }
}

export const timetableFactories: Record<string, TimetableFactory> = {
  'company.weekday.v1': ({ timezone }) => {
    if (typeof timezone !== 'string') throw new TypeError('Expected a timezone.');
    return new WeekdayTimetable(timezone);
  },
};
```

Use `new WeekdayTimetable('Etc/GMT-1')` as the DAG's schedule and pass the
module through `--provider-config` or `AIRFLOW_TS_PROVIDER_CONFIG` to each
service. In a programmatic application, call `registerTimetable(type, factory)`
or `loadAirflowPluginsFromConfig(path)` before reading stored definitions.
Version the type name when the stored configuration changes incompatibly.

A DAG accepts a cron expression, a timetable, `@once`, `@continuous`, an asset
schedule, or `null` for a manually triggered DAG. A bare cron expression uses
`CronTriggerTimetable` by default, matching Airflow 3. Set
`AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS=true` to select
`CronDataIntervalTimetable` for bare cron expressions. Explicit timetable
objects keep their selected behavior. Set `timezone` to an IANA timezone
(UTC by default), and set `startDate`,
`endDate`, and `catchup` to define the schedule window. Catchup is disabled
by default. The scheduler honors `maxActiveRuns` for each DAG and
`maxActiveTasks` for each DAG run. Their defaults are 16 and can be configured
with `AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG` and
`AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG`. Explicit DAG options take precedence.
Timetables can impose a
stricter active-run limit, as the continuous timetable does. These limits work
alongside scheduler-wide run and executor parallelism settings. Each scheduler
defaults to `AIRFLOW__CORE__PARALLELISM` (32 task instances). Set
`maxConcurrency` on the scheduler or pass `--parallelism` to override it.
Set `dagDisplayName` to choose the name shown by DAG and related API responses;
the default is the `dagId`. Set `maxConsecutiveFailedDagRuns` to pause a DAG
when that many latest runs have failed. Runs are ordered by their run-after time
and then by insertion ID, and queued and running runs count in the sequence.
Its default comes from
`AIRFLOW__CORE__MAX_CONSECUTIVE_FAILED_DAG_RUNS_PER_DAG` and is `0`.
Set `dagRunTimeoutMs` to bound a run's active duration. When the deadline
expires, the scheduler marks the run failed, skips unfinished task instances,
cancels queued or leased worker workloads, and signals active task runners to
stop. A value of `0` leaves the run unbounded. Persisted running runs are
checked after scheduler restarts as well.

Tasks can also set `startDate` and `endDate` in their options or inherit them
from `defaultArgs`. The DAG bounds limit each task's window. Ordinary runs
create task instances for logical dates within the inclusive window, while
backfills include tasks across the requested range. The earliest task start
and the latest bounded task end help determine the DAG's schedule window.
An open-ended task keeps the schedule open when the DAG has no end date.

Use `deadline` to configure one or more durable Deadline Alerts. Each alert
combines a reference time, an interval, and a callback. The built-in references
are `DAGRUN_QUEUED_AT`, `DAGRUN_LOGICAL_DATE`, `FIXED_DATETIME(date)`, and
`AVERAGE_RUNTIME({ maxRuns, minRuns })`. An average-runtime reference uses
recent successful run durations once the current run starts and the configured
minimum history is available.

The scheduler prioritizes queued and running runs when planning alerts. It
processes completed runs in bounded batches and revisits each planning sweep
after reaching the run ID recorded at its start.

```ts
import {
  AsyncCallback,
  DeadlineAlert,
  DeadlineReference,
  DAG,
  SyncCallback,
  task,
} from 'airflow-typescript';

const reconcile = task('reconcile', async () => 'complete');

const queuedTooLong = new DeadlineAlert({
  name: 'queued_too_long',
  reference: DeadlineReference.DAGRUN_QUEUED_AT,
  intervalMs: 15 * 60_000,
  callback: new SyncCallback(({ context }) => {
    console.log(`${context.dag_run.runId} waited until ${context.deadline.deadline_time}`);
  }),
});

const runtimeExceeded = new DeadlineAlert({
  name: 'runtime_exceeded',
  reference: DeadlineReference.AVERAGE_RUNTIME({ maxRuns: 10, minRuns: 5 }),
  intervalMs: 2 * 60_000,
  callback: new AsyncCallback(async ({ context }) => {
    console.log(`${context.dag_run.runId} passed ${context.deadline.deadline_time}`);
  }),
});

export const reconciliation = new DAG({
  dagId: 'reconciliation',
  tasks: [reconcile],
  deadline: [queuedTooLong, runtimeExceeded],
});
```

Callbacks receive configured `kwargs` plus a reserved `context` with the DAG
run and resolved deadline time. `SyncCallback` uses the selected executor, and
`AsyncCallback` runs through the triggerer. Set an async callback's `queue` and
provide a matching `asyncDeadlineCallbackQueues` handler on `SchedulerService`
for an embedded triggerer, or `deadlineCallbackQueues` on `TriggererService`
for a standalone triggerer. The CLI reads `deadlineCallbackQueues` from
`--provider-config`. Callback failures persist their attempt
state and retry with backoff; make external actions idempotent so recovery
retries remain safe.
When a run switches DAG versions, pending alerts are planned from the new
definition. Delivered alerts retain their delivery history. Active callbacks
finish under their existing leases before the remaining alerts are replanned.
During shutdown, deadline leases are renewed while cancellable workers stop.
Queue handlers receive an abort signal and can use it to stop their own work.
Serialized scheduling runs both callback kinds from the run's pinned DAG bundle.
Synchronous callbacks keep their selected executor. Asynchronous callbacks use
the triggerer's named queue handler when configured. Remote execution through
the execution API also uses that queue for the worker workload.

`CronDataIntervalTimetable` creates contiguous intervals between cron
boundaries. Use it when tasks should process the data interval leading up to a
scheduled run:

```ts
import {
  CronDataIntervalTimetable,
  DAG,
  SchedulePlanner,
  task,
} from 'airflow-typescript';

const orders = new DAG({
  dagId: 'daily-orders',
  tasks: [task('summarize', async () => 'ready')],
  schedule: new CronDataIntervalTimetable('0 0 * * *', {
    timezone: 'Etc/GMT+8',
  }),
  startDate: new Date('2026-01-01T00:00:00-08:00'),
  catchup: true,
  maxActiveRuns: 4,
  maxActiveTasks: 8,
});

const planner = new SchedulePlanner();
const dueRuns = planner.planDueRuns(orders, null, new Date());
// Pass each DagRunInfo to LocalExecutor.runScheduled(orders, runInfo).
```

`CronTriggerTimetable` supports `intervalMs`, `interval`, and `runImmediately`.
Use `interval: { months: 1 }` for a calendar month or combine years, months,
and elapsed units. Calendar intervals are subtracted in UTC, following Airflow's
cron trigger arithmetic. Set either `interval` or `intervalMs`. The `interval`
property contains the normalized duration. The `intervalMs` property returns
milliseconds for elapsed intervals and raises an error for calendar intervals.
YAML schedules accept calendar durations such as `P1M` for `interval`.
The `SchedulePlanner` returns logical dates, data intervals, and run-after times;
the task context exposes those dates as `logicalDate`,
`dataIntervalStart`, and `dataIntervalEnd`.
For a DAG without a start date, the scheduler remembers the first planned cron
tick across polls and restarts. `runImmediately` controls how that tick is chosen.

Cron expressions use minute, hour, day, month, and weekday fields. An optional
sixth field specifies seconds, as in `15 8 * * * 30` for 08:15:30.
An optional seventh field specifies years from 1970 through 2099. Expressions
also support nearest weekdays such as `15W`, last weekdays such as `L5`,
and ordinal weekdays such as `MON#2`.
Year-limited schedules finish when no further run can be planned.
Timezone-aware schedules follow Airflow 3.4's handling of daylight-saving changes.
Schedules covering every hour include both occurrences of a repeated local time
and advance past missing times. Fixed-hour schedules use the later occurrence of
a repeated time and shift a missing time forward by the clock change.

Use `EventsTimetable` for a finite list of irregular run times.

```ts
import { DAG, EventsTimetable, task } from 'airflow-typescript';

const releases = new DAG({
  dagId: 'release-checks',
  schedule: new EventsTimetable([
    new Date('2027-01-12T09:00:00Z'),
    new Date('2027-02-04T15:30:00Z'),
  ], { restrictToEvents: true }),
  tasks: [task('check', () => 'ready')],
});
```

Dates are sorted and duplicates are combined. Set `presorted` for an
already ordered list, or provide a `description` for the timetable.
Catchup includes each eligible event. With catchup disabled, the scheduler
remembers the next event across polls and restarts, then advances to the
next eligible event after creating its run. Manual runs use the requested
time by default. With `restrictToEvents`, their inferred interval uses the
most recent event, or the first event when the requested time precedes it.
An empty event list uses the requested time for manual intervals.

Use `MultipleCronTriggerTimetable` to schedule from several cron expressions.
It shares a timezone and run interval across expressions, and a coincident
time produces one run. Selection follows Airflow's logical-date ordering.

```ts
import { MultipleCronTriggerTimetable } from 'airflow-typescript';

const businessHours = new MultipleCronTriggerTimetable(
  ['0 9 * * 1-5', '0 13 * * 1-5', '0 17 * * 1-5'],
  { timezone: 'Etc/GMT+5' },
);
```

Catchup selects the earliest logical date. With catchup disabled, selection
uses the latest logical date at or before the current time, or the earliest
future logical date when none is due. The timetable definition is persisted
with the DAG and restored by scheduler and backfill planning.

Use `DeltaTriggerTimetable` for a recurring elapsed-time cadence, optionally
giving each run a preceding data interval. Use `DeltaDataIntervalTimetable` to
create contiguous intervals between runs. A numeric duration is milliseconds;
a duration object supports elapsed `weeks`, `days`, `hours`, `minutes`,
`seconds`, and `milliseconds`, plus timezone-aware calendar `months` and
`years`. With catchup disabled, calendar scheduling selects the latest completed
interval on the schedule's original boundary sequence.

```ts
import {
  DeltaDataIntervalTimetable,
  DeltaTriggerTimetable,
  DAG,
  task,
} from 'airflow-typescript';

const pollingDag = new DAG({
  dagId: 'polling',
  tasks: [task('check', async () => 'ready')],
  schedule: new DeltaTriggerTimetable({ minutes: 15 }, { interval: { hours: 1 } }),
});

const monthlyDag = new DAG({
  dagId: 'monthly-report',
  tasks: [task('summarize', async () => 'ready')],
  schedule: new DeltaDataIntervalTimetable({ months: 1 }, { timezone: 'Etc/GMT-1' }),
  startDate: new Date('2026-01-01T00:00:00+01:00'),
  catchup: true,
});
```

Delta timetable definitions retain their duration and timezone settings when
the scheduler stores DAG versions and resumes them after restart.

## Command line

Build a DAG module to JavaScript, then run its exported DAG:

```sh
npm run build
node dist/cli.js run ./examples/orders.mjs --parallelism 4
```

The `airflow-ts` executable is available when the package is installed. It
accepts `--dag-id`, `--parallelism`, `--run-id`, and `--database` options.
The default metadata database is `./airflow.db`. PostgreSQL is selected with a
`postgresql://` or `postgres://` URL, and `AIRFLOW_TS_DATABASE_URL` sets the
database URL for each CLI invocation.

### Inspect configuration and providers

Configuration listings show option names by default. Add `--show-values` to
display values, with sensitive fields hidden. Use `--include-secrets` when
you explicitly need a sensitive value. Provider and plugin commands read the
same `--provider-config` module used by the API server.

```sh
airflow-ts config list --section core --show-values
airflow-ts config get-value core default_timezone
airflow-ts providers list --provider-config ./providers.js
airflow-ts providers get airflow-provider-example --full --provider-config ./providers.js
airflow-ts plugins --provider-config ./providers.js
airflow-ts plugins import-errors --provider-config ./providers.js
```

### Manage the metadata database

Use `db migrate` to initialize or upgrade the metadata schema. The scheduler,
API server, and DAG processor also apply migrations during initialization.
Use the check commands for connection and migration readiness checks.

```sh
airflow-ts db check --retry 3 --retry-delay 1
airflow-ts db check-migrations --migration-wait-timeout 60
airflow-ts db check-migrations --migration-wait-timeout 0 --output json
airflow-ts db migrate --database postgresql://airflow@localhost/airflow
```

The checks inspect the existing database. SQLite checks open the database
read-only and leave a missing file uncreated. `check-migrations` waits for
pending migrations, exits with a nonzero status when they remain, and reports
unknown or out-of-order migrations immediately. A zero timeout performs one
inspection. PostgreSQL connections and queries have a five-second inspection
limit, and positive migration wait timeouts also bound the remaining inspection
time. Use `--output json` for the migration names and status.

### Manage persisted DAGs

The `dags` commands use the same metadata database as the scheduler and API.
Use `--help` after a command to see its options.

```sh
airflow-ts dags list --columns dag_id,owners,is_paused --output table
airflow-ts dags details orders --output json
airflow-ts dags show orders --save orders.dot
airflow-ts dags show-dependencies --save dependencies.svg
airflow-ts dags trigger orders --logical-date 2026-12-16T00:00:00Z --run-id regional_orders --conf '{"region":"eu"}'
airflow-ts dags list-runs orders --state queued --output json
airflow-ts dags state orders regional_orders
airflow-ts dags clear orders --run-id regional_orders --dry-run
airflow-ts dags reserialize --bundle-name dags-folder --wait --timeout 120
airflow-ts dags pause orders
airflow-ts dags unpause orders
airflow-ts dags next-execution orders --num-executions 3 --table
airflow-ts dags list-import-errors --output yaml
airflow-ts dags list-jobs --state success --output json
```

`list`, `list-runs`, `list-import-errors`, and `list-jobs` accept `--limit` and
`--offset`. All DAG commands accept `--database`, `--provider-config`, and
`--output` with `table`, `json`, `yaml`, or `plain`. List columns can be selected
with `--columns`. `trigger` accepts a run ID, configuration, interval bounds,
partition key, bundle version, and note. It queues the run for the scheduler.
Use `--drain-dag` to stop creating scheduled runs and pause the DAG after
unfinished runs complete.

For a bulk scheduling change, pass a regular expression and confirm the selected
DAGs. Add `--yes` for a noninteractive invocation.

```sh
airflow-ts dags pause '^daily_' --treat-dag-id-as-regex --yes
```

`next-execution` prints logical dates by default. Use `--field` to select
`run_after`, `data_interval.start`, `data_interval.end`, `partition_key`, or
`partition_date`.

`show` prints a Graphviz graph. Save it as `.dot`, `.svg`, `.png`, or `.pdf`.
Image and PDF formats use the `dot` command from Graphviz. `delete` removes the
DAG's metadata after confirmation. Use `--yes` for a noninteractive invocation.
The DAG source remains available for the processor to discover again.
`show-dependencies` displays static asset, trigger, and external-task connections
across DAGs. Use `--bundle-name` to select a bundle.

`clear` selects a run by ID, an exact partition key, or an inclusive partition
date range in the timetable timezone. Use `--dry-run` to preview task counts,
`--only-failed` or `--only-running` to select task states, and `--yes` to confirm
noninteractively. Add `--keep-task-state` to preserve resumable task state.

`reserialize` queues the bundle's DAG files for the running DAG processor.
Use `--dry-run` to preview the file count and `--wait` to wait for processing.
The command exits with a failure status when processing times out or reports
import errors. Without `--bundle-name`, it selects all active bundles.
`list-import-errors` also exits with a failure status when it returns errors.

### Manage task instances

The `tasks` commands inspect and clear instances in the metadata database.
Run IDs and ISO logical dates can both identify a DAG run.

```sh
airflow-ts tasks list orders
airflow-ts tasks state orders load regional_orders --map-index 2
airflow-ts tasks states-for-dag-run orders regional_orders --output json
airflow-ts tasks failed-deps orders load regional_orders --map-index 2
airflow-ts tasks render orders load regional_orders --map-index 2
airflow-ts tasks clear orders --task-regex '^load$' --start-date 2026-12-01 --only-failed --dry-run
airflow-ts tasks clear '^daily_' --dag-regex --downstream --keep-task-state --yes
```

Use `--region-id` and `--region-index` to select a loop iteration. `render`
uses the task's pinned DAG bundle and masks sensitive values. An ISO date can
also render a task with an in-memory run context. Set `--bundle-cache-dir` to
choose where pinned bundles are materialized.

`clear` includes all matching runs when date bounds are omitted. Use
`--upstream` or `--downstream` to include dependencies. The preview identifies
later loop iterations that will be superseded when a loop gate is cleared.
Use `--keep-task-state` to preserve resumable state and `--yes` to confirm
noninteractively. All task commands accept `--database`, `--provider-config`,
and `--output`.

### Inspect and materialize assets

List active assets, inspect their references and watchers, or queue the DAG that
produces an asset. Asset details mask sensitive extra fields.

```sh
airflow-ts assets list --columns id,name,uri --output json
airflow-ts assets details --uri warehouse://orders
airflow-ts assets materialize --uri warehouse://orders --conf '{"source":"cli"}'
```

Select an asset by ID, name, or URI. Materialization accepts a logical date,
data interval, partition key, bundle version, and run configuration. Use
`--conf-file FILE` for JSON configuration and `--drain-dag --yes` to request
draining while creating the run. The `list` command supports name and URI
patterns, DAG IDs, pagination, ordering, and `--include-inactive`.

### Manage pools and variables

Pool commands report live slot usage and support JSON import and export.
Use `-1` for an unlimited pool. Deletion preserves the default pool and pools
with active tasks.

```sh
airflow-ts pools list --output json
airflow-ts pools set warehouse 4 "Warehouse concurrency" --include-deferred
airflow-ts pools export pools.json
airflow-ts pools import pools.json
airflow-ts pools delete warehouse --yes
```

For team-scoped pools, create a team with `airflow-ts teams create NAME` and
set `--team-name NAME` on `pools set`. Use `teams list --output json` to
inspect teams. Pool imports and exports include `team_name`.

Variable listings show keys by default. Use `--show-values` to display values,
and add `--hide-sensitive` to mask sensitive names and nested fields. A single `get` reads an environment
override first, then the metadata store. Use `--json` for structured values.

```sh
airflow-ts variables set region eu-central-1 --description "Deployment region"
airflow-ts variables set settings '{"batch_size": 100}' --json
airflow-ts variables get settings --json
airflow-ts variables list --show-values --hide-sensitive
airflow-ts variables export variables.json --include-secrets
airflow-ts variables import variables.json --action-on-existing-key skip
airflow-ts variables delete region --yes
```

Variable imports accept JSON, YAML, and environment files. Choose `overwrite`,
`fail`, or `skip` for existing keys. Exports use JSON and require
`--include-secrets`. File exports are written with owner-only permissions.
Use `-` for JSON on standard input or output. Both command groups accept
`--database` and `--provider-config`.

### Manage connections

Connection listings show IDs and types by default. Use `--show-values` for
connection details and `--include-secrets` to reveal passwords and extras.
`get` and `test` resolve environment overrides first. Stored connections can be
added from fields, a URI, or JSON.

```sh
airflow-ts connections list --show-values
airflow-ts connections add warehouse --conn-type postgres --conn-host database.example --conn-port 5432
airflow-ts connections add warehouse_from_json --conn-json -
airflow-ts connections export connections.json --include-secrets
airflow-ts connections import connections.json --overwrite
airflow-ts connections create-default-connections --provider-config ./providers.js
airflow-ts connections test warehouse
airflow-ts connections delete warehouse --yes
```

Imports and exports support JSON, YAML, and environment files. Use
`--file-format` to select a format for standard input or output. Environment
exports use `AIRFLOW_CONN_` names and require IDs that are unique ignoring case.
JSON and YAML support the full connection ID format. File exports use
owner-only permissions. Enable connection testing with
`AIRFLOW__CORE__TEST_CONNECTION=Enabled` and register provider testers through
`--provider-config`.

The TypeScript API offers `createSqliteMetadataStore(filename)`,
`createPostgresMetadataStore(connectionString)`, and
`createMetadataStore(databaseUrl)`. Pass the store to `LocalExecutor` to
persist DAG definitions, DAG runs, task instances, state events, and JSON
serializable XCom values.

```ts
import { createSqliteMetadataStore, LocalExecutor } from 'airflow-typescript';

const metadataStore = createSqliteMetadataStore('./airflow.db');
const executor = new LocalExecutor({ metadataStore });
try {
  await executor.run(orders);
} finally {
  await metadataStore.close();
}
```

SQLite supports local workflows, and PostgreSQL provides the shared metadata
backend for deployments. Metadata-backed local runs hold a renewable execution
lease so a scheduler with the DAG code can recover them after a process stops. An explicit
`LocalExecutor.run()` call runs directly even when the DAG is paused. Scheduler
recovery follows the DAG’s current scheduling state.

## REST API

Start the metadata-backed API server with:

```sh
npm run build
node dist/cli.js api-server --host 127.0.0.1 --port 8080
```

The API route set provides Airflow 3 v2 health, DAG, DAG run, and task
instance inspection, manual run triggering, pool management, backfills, DAG
bundle inspection, DAG source and version history, and asset event publishing
and inspection. `GET /api/v2/version` reports the installed package version
and the optional `AIRFLOW_TS_GIT_VERSION`. DAG responses include the next
planned logical date, data interval, and run-after time. The scheduler refreshes
these values for time-based schedules, including paused and asset-gated DAGs.
The `next_dagrun` ordering uses the planned logical date. Partitioned timetable
metadata and allowed run types are reflected in the DAG response.
`GET /api/v2/providers` lists
registered provider metadata with pagination, and
`GET /api/v2/providers/{provider_name}` returns details by package name.
`GET /api/v2/plugins` lists registered Airflow plugin metadata, and
`GET /api/v2/plugins/importErrors` lists plugin import errors. The plugin
catalog supports offset pagination, and both routes return `total_entries`.
`GET /api/v2/jobs` lists scheduler, triggerer, and DAG-processor heartbeat jobs
with date, state, type, host, alive, ordering, and pagination filters.
`GET /api/v2/eventLogs` and `GET /api/v2/eventLogs/{event_log_id}` expose durable
API-action and DAG/task-state audit records with resource, actor, event, time,
pattern, team, and region filters. The collection supports offset and cursor
pagination, and request context is redacted for connection secrets, variable
values, XCom values, and run configuration. Cursor listings use stable keyset
ordering, support backward paging through `previous_cursor`, and report the
count cap through `total_entries_limit`.
Favorite a DAG with `POST /api/v2/dags/{dag_id}/favorite` and remove the
favorite with `POST /api/v2/dags/{dag_id}/unfavorite`. Favorites persist by API
user identity, appear on DAG details, and can filter `GET /api/v2/dags` with
`is_favorite`.
Pause, resume, and drain a DAG with
`PATCH /api/v2/dags/{dag_id}` using either `{"is_paused":true}` or
`{"scheduling_state":"draining"}`. DAG scheduling state persists across
definition refreshes. Paused and draining DAGs hold new scheduled and
asset-triggered runs while manual runs remain available. A draining DAG pauses
after its queued and running runs and active backfills finish. Pass
`drain_dag: true` when creating a manual run, asset materialization, or backfill
to drain the DAG with that creation. Pausing lets running tasks finish and holds
new task starts, including queued backfill work, until the DAG resumes. Explicit
manual runs and asset materializations remain available. Apply ordered state
updates to multiple DAGs with `PATCH /api/v2/dags/bulk` and an `update` action.
Delete DAG metadata with `DELETE /api/v2/dags/{dag_id}`. The route removes
stored runs and tasks, retains the source file, and reports active task
execution with a `409` response.
Use `PATCH /api/v2/dags` with `dag_id_pattern` or `dag_id_prefix_pattern` to
update a filtered collection; pass `~` or `%` to select every DAG. The filtered
route also accepts tag, owner, current pause state, stale-state, and pagination
filters.
`GET /api/v2/dags/{dag_id}/dagRuns` supports offset pagination, state and run
type filters, date and duration ranges, configuration search, identifier
patterns, bundle version filtering, multi-field ordering, and stable numeric run
IDs for `order_by=id`. Partitioned DAGs also support inclusive
`partition_date_gte` and `partition_date_lte` calendar-day filters in the
timetable timezone, and `consuming_asset_pattern` searches consumed asset
names and URIs case-insensitively. Use `~` for
`{dag_id}` to list runs across all DAGs. Filter by `teams` and `tags`, with
`tags_match_mode=any` or `all`. Start and end dates accept the same range
bounds as logical dates. Authenticated manual and asset materialization runs
record the user's display name, with the username as a fallback. Search it with
`triggering_user_name_pattern` or `triggering_user_name_prefix_pattern`.
Shared-token and scheduled runs use a null name.
The run response includes `triggered_by` for timetable, asset, backfill, and
API triggers. Historical runs receive an origin when their run type identifies
it. Local executions can supply `triggeredBy` and `triggeringUserName` in
`RunOptions`.
`POST /api/v2/dags/~/dagRuns/list`
provides filtered, paginated batch listings across DAGs by DAG, state, date
range, duration, and configuration text. For keyset pagination on the GET
route, pass `cursor=` for the first page and follow `next_cursor`; use
`previous_cursor` to page backward. Cursor listings ignore `offset` and cap
`total_entries` at 50,000, reported through `total_entries_limit`.

`GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances` lists task
instances for one run or, with `~` in both path segments, across DAG runs. It
supports task, state, date, duration, pool, queue, executor, version, try,
mapping, task-group, loop, team, and pattern filters. Use `cursor=` to request
the first keyset page and follow `next_cursor` or `previous_cursor`; cursor
responses report a 50,000-entry count cap through `total_entries_limit`.
Use `state=none` or `state=no_status` to select task instances with no state.
Define the task and DAG labels used by these filters with `taskDisplayName`,
`operatorName`, and `teamName`:

```ts
const transform = task('transform', async () => 'complete', {
  taskDisplayName: 'Transform orders',
  operatorName: 'PythonOperator',
});

const orders = new DAG({
  dagId: 'orders',
  teamName: 'analytics',
  tasks: [transform],
});
```

Update one DAG run with `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}` or
apply ordered bulk updates and deletions with `PATCH /api/v2/dags/{dag_id}/dagRuns`.
Run updates accept notes and the mutable states `queued`, `success`, and
`failed`; single-run updates also accept an `update_mask`. Bulk responses report
successes and errors for each action. Marking a run terminal updates unfinished
task instances, requests cancellation for active workers, and lets unfinished
teardown tasks complete.

Mark a task's return value as the DAG result with
`task('summarize', run, { returnsDagResult: true })`. Clients can wait for a
run with `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait?interval=1`;
the route streams newline-delimited JSON state updates and includes marked
results in its terminal entry. Repeat `result=task_id` to select specific task
returns, or use `result=` to receive state updates without XCom values. Mapped
task results are returned in map-index order. For a loop result, publish it from
a task outside the loop.

`GET /api/v2/config` reports the implemented runtime settings as JSON or
`text/plain`; add `?section=api` to select one section. Read an individual
setting with `/api/v2/config/section/{section}/option/{option}`. Set
`AIRFLOW__API__EXPOSE_CONFIG=True` to enable configuration reads. Sensitive
settings are always returned as `< hidden >`.
Variables are available through
`GET /api/v2/variables`, `GET /api/v2/variables/{key}`, and `POST /api/v2/variables`.
Use `PATCH /api/v2/variables/{key}` to update a Variable and
`DELETE /api/v2/variables/{key}` to remove it. The collection is paginated and accepts key pattern
filters. `PATCH /api/v2/variables` accepts ordered bulk create, update, and
delete actions and reports per-action successes and errors. Public routes manage
metadata Variables. Task reads resolve `AIRFLOW_VAR_{KEY}` before the metadata store.

Sensitive Variable names and JSON fields are masked in public API responses.
Updates preserve stored values for masked fields. Configure additional names
with `AIRFLOW__CORE__SENSITIVE_VAR_CONN_NAMES` and control masking with
`AIRFLOW__CORE__HIDE_SENSITIVE_VAR_CONN_FIELDS`.

Run the scheduler and API server with the same metadata database.

The command line reads `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`,
`AIRFLOW__API__HOST`, `AIRFLOW__API__PORT`, and
`AIRFLOW__SCHEDULER__SCHEDULER_IDLE_SLEEP_TIME`. Explicit command line options
take precedence, followed by these Airflow settings and then the existing
`AIRFLOW_TS_*` settings. SQLite and PostgreSQL SQLAlchemy URLs are accepted for
the metadata database.

```sh
node dist/cli.js scheduler ./examples --database sqlite:./airflow.db
node dist/cli.js api-server --database sqlite:./airflow.db
```

Use `--task-runner process` with a DAG directory to run each task attempt in a
fresh Node.js child process. The scheduler continues to own task state and
persists the result, XCom values, and asset events after the worker returns.
Cancellation stops the worker's process group on POSIX and its process tree on
Windows.
The default `inline` runner executes task code in the scheduler process.

Scheduler shutdown drains active runs by default. Set
`shutdownGracePeriodMs` on `SchedulerService` or pass
`--shutdown-grace-period 30000` to the scheduler CLI to allow 30 seconds
for draining. After the grace period, execution leases are expired and active
work is signalled to stop. Another scheduler can recover interrupted tasks using
their retry policies. Use process or Execution API workers for managed process
termination, and keep task side effects idempotent for recovery.

Workers also drain active work by default. Set `shutdownGracePeriodMs` on
`TaskWorkerService` or pass `--shutdown-grace-period 30000` to the worker CLI
to allow 30 seconds for draining. After that period, the worker signals active
work to stop and returns its leases to the queue. Task processes receive a
short cleanup period before termination. Connection test providers can use
the supplied abort signal to stop their work. Keep task side effects
idempotent when work can be resumed by another worker.

Tasks can select a named runner with `executor`. Register runner implementations
on `SchedulerService` by name; the default name is `LocalExecutor`:

```ts
const load = task('load', async () => 'complete', {
  executor: 'WarehouseExecutor',
  queue: 'warehouse',
});
const dag = new DAG({ dagId: 'warehouse-load', tasks: [load] });

const scheduler = new SchedulerService({
  dags: [dag],
  metadataStore,
  taskRunners: {
    WarehouseExecutor: new ExecutionApiTaskRunner({ apiUrl, apiToken }),
  },
});
```

Start matching workers with `airflow-ts worker --executor WarehouseExecutor
--queue warehouse`. Task instances and remote workloads retain the selected
executor name, and workers claim only workloads assigned to their executor and
queue.

For workers on separate hosts, use the authenticated Execution API queue. The
scheduler submits task workloads and polls their results while workers claim
leased workloads, fetch the pinned DAG bundle, and return task outputs.

Each Execution API request has a 30-second timeout. Set
`requestTimeoutMs` on `ExecutionApiTaskRunner` or pass
`--execution-api-request-timeout 60000` to the scheduler CLI to change it.
Timed-out requests are retried while the task remains active. Cancelling the
task also cancels an in-flight request. The scheduler requests cancellation
of the remote workload and waits for its acknowledgement before retrying the
task. If the worker lease expires, the workload is fenced and can be
cancelled. When API confirmation is unavailable, lease recovery takes over.
An identical submission using the same workload ID returns the recorded state,
including after completion. A matching workload can be cancelled after its run
lease expires. A cancellation recorded before completion takes precedence over
the worker result. The completion response includes the recorded state in the
`x-task-workload-state` header.
Task side effects should remain idempotent across worker failures.

```sh
AIRFLOW_TS_API_TOKEN=replace-with-scheduler-token \
AIRFLOW_TS_EXECUTION_API_TOKEN=replace-with-worker-token \
AIRFLOW_TS_EXECUTION_API_SIGNING_KEY=replace-with-32-character-signing-key \
  node dist/cli.js api-server --host 0.0.0.0

AIRFLOW_TS_API_TOKEN=replace-with-scheduler-token \
  node dist/cli.js scheduler ./dags --task-runner execution-api --api-url https://airflow.example

AIRFLOW_TS_EXECUTION_API_TOKEN=replace-with-worker-token \
  node dist/cli.js worker --api-url https://airflow.example --parallelism 8 --executor LocalExecutor
```

Set `AIRFLOW_TS_API_TOKEN` on the API server for scheduler access and
`AIRFLOW_TS_EXECUTION_API_TOKEN` for worker claims. The API server issues a
signed lease token for each workload; `AIRFLOW_TS_EXECUTION_API_SIGNING_KEY`
can provide a dedicated signing key with at least 32 characters. Workers use
`--bundle-root` to select the project environment where task dependencies are
installed. Each worker reads the bundle name from the claimed workload, so it
can execute workloads from multiple named bundles on the same executor and
queue. Workers retry transient heartbeat failures while the latest lease is
valid, keep task leases active while posting results, and retry transient result
delivery errors with capped backoff until the API accepts the outcome.
The execution API runner retries network failures and 408, 429, and 5xx
responses with capped exponential backoff; permanent HTTP errors fail the
request, and task cancellation interrupts both requests and backoff waits.
Task contexts, execution results, and direct XCom values use inline requests up
to 15 MiB and authenticated, idempotent 8 MiB chunks for larger payloads.
Workers verify task inputs, the scheduler verifies results, and the API verifies
chunked XCom values with SHA-256 before decoding them.
Staged task-input chunks are reclaimed after seven days during regular workload
enqueue and claim activity.

`GET /api/v2/dagTags` lists distinct DAG tags with pagination and name filters.
`GET /api/v2/dagStats` returns each DAG's persisted run counts by state; pass
`dag_ids` one or more times to select specific DAGs.
`GET /api/v2/dagBundles` lists known bundles, and each bundle's `/files` route
lists its archived file manifest with live DAG and import-error counts.
`GET /api/v2/importErrors` lists current file import errors with filename and
bundle filters, ordering, and pagination; use
`GET /api/v2/importErrors/{import_error_id}` to inspect one error.
`GET /api/v2/dagWarnings` lists persisted DAG warnings with `dag_id` and
`warning_type` filters, multi-field ordering, and offset pagination. The parser
records duplicate DAG ID, runtime-varying value, missing-pool, task-group
dependency-cycle, and asset-identity warnings; later parsed definitions take
precedence when multiple files define the same DAG ID. Set
`AIRFLOW__DAG_PROCESSOR__DAG_VERSION_INFLATION_CHECK_LEVEL` to `off`, `warning`,
or `error` to control runtime-varying value checks; the default is `warning`.
The scheduler adds pending-partition warnings when configured with
`AIRFLOW__SCHEDULER__PENDING_PARTITIONED_DAG_RUN_TIMEOUT`, a JSON object mapping
DAG IDs to positive timeout seconds. Each scheduler checks up to 100 configured
or previously warned DAGs every minute and rotates through the remaining DAGs.
Use the same configuration on every scheduler. Warnings reflect the oldest
pending partition for active partitioned DAGs. The scheduler reports configured
IDs awaiting registration once per configuration entry.
Set `AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE=False` to pause automatic time- and
asset-triggered run creation. Queued, manual, and backfill runs continue through
the scheduler, and asset events remain available for later scheduling.
DAG and import-error responses include signed `file_token` values; send
`PUT /api/v2/parseDagFile/{file_token}` to queue that file for reparsing on the
next scheduler poll.
`GET /api/v2/dags/{dag_id}/dagVersions` lists
the DAG's stored versions; use `dag_id=~` to list versions across DAGs. Each
version has its own increasing number and points to an immutable bundle hash.
`GET /api/v2/dags/{dag_id}/details` returns the DAG definition’s schedule,
parameters, owners, template settings, documentation, and run-time settings,
along with the latest version and count of currently running runs. Set these
details on `DAG` with `owner`, `ownerLinks`, `docMd`, `dagRunTimeoutMs`,
`isPausedUponCreation`, `renderTemplateAsNativeObj`, `templateSearchPath`, and
`defaultArgs`.
Set `templateFields` in task options to render selected task arguments with the
run context. Nested strings under a selected argument are rendered too, and
includes use the DAG's `templateSearchPath`. Templates can read runtime
Variables as text or JSON through `var.value` and `var.json`, and Connections
through `conn`; `.get()` and bracket lookups support keys assembled from the
run context, including expressions evaluated inside Jinja conditionals, loops,
macros, and dynamically selected includes. Connection templates expose `host`,
`login`, `password`, `schema`, `port`, `conn_type`, and `extra_dejson`.

Use `bashTask` for Bash commands and templated script files.

```ts
import { bashTask, DAG } from 'airflow-typescript';

const dag = new DAG({
  dagId: 'daily_export',
  params: { region: 'eu' },
  tasks: [bashTask('export', {
    bashCommand: 'printf "Exporting %s\\n" "$REGION"',
    env: { REGION: '{{ params.region }}' },
  })],
});
```

Commands, environment values, and the working directory support templates.
Script references ending in `.sh` or `.bash` load from the DAG's template
search path. A supplied environment is combined with Airflow context variables.
Set `appendEnv: true` to include the worker environment as well. The default
working directory is temporary and is cleaned up after execution.

The last output line becomes the task result. Use `outputProcessor` to
transform it, `outputEncoding` to select a Node.js text encoding, and
`skipOnExitCode` to choose skipped exit codes. The default skip code is 99.
Task timeouts and cancellation terminate the Bash process group. Use
`.partial()` and `.expand()` to supply mapped command arguments.

Use `bashSensor` when a Bash check determines readiness. Exit code 0 marks the
sensor ready. Other nonzero codes retry until the sensor timeout unless
`retryExitCode` selects one code as the retry result and treats other codes as
task errors. Sensor poke, reschedule, backoff, and timeout options apply.

Task console messages and Bash output mask sensitive Variables and accessed
Connection passwords and extra fields. Register additional values with
`maskSecret` before logging them.

```ts
import { maskSecret, task } from 'airflow-typescript';

const report = task('report', () => {
  const value = 'custom-sensitive-value';
  maskSecret(value);
  console.log('Value received', value);
});
```

`AIRFLOW__LOGGING__MIN_LENGTH_MASKED_SECRET` controls the minimum masked
value length and defaults to 5. Values read by a task are masked in that task.
Calling `maskSecret` during DAG loading registers a process-wide mask.

Rendered task arguments are saved with each attempt and appear in the task
instance API as `rendered_fields`. Sensitive field names, accessed connection
passwords, and sensitive Variable values are masked before storage. Set
`AIRFLOW__CORE__SENSITIVE_VAR_CONN_NAMES` to add comma-separated sensitive
names. `AIRFLOW__CORE__MAX_TEMPLATED_FIELD_LENGTH` controls the maximum
serialized length of each saved field and defaults to 4096.
`AIRFLOW__CORE__HIDE_SENSITIVE_VAR_CONN_FIELDS` controls automatic masking
and defaults to true.

```ts
const extractOrders = task('extract_orders', async (_context, arguments_) =>
  arguments_.sql,
  { templateFields: ['sql'] },
);

const dailyOrders = new DAG({
  dagId: 'daily-orders',
  params: { region: 'eu' },
  userDefinedMacros: {
    sourceForRegion: (region: string) => `orders_${region}`,
  },
  userDefinedFilters: {
    quoteIdentifier: (value: string) => `"${value.replaceAll('"', '""')}"`,
  },
  tasks: [extractOrders.partial({
    sql: 'SELECT * FROM {{ sourceForRegion(params.region) | quoteIdentifier }} WHERE date = {{ ds }}',
  })],
});
```

`userDefinedMacros` exposes top-level Jinja globals, and
`userDefinedFilters` adds or customizes Jinja filters. Their functions are
available when the DAG bundle is parsed for local and isolated task execution.
`mapIndexTemplate` labels also use the DAG's custom macros and filters; pinned
workers render those labels for metadata-only scheduling.

Template resource lookups use the task runtime, including environment-provided
and metadata-backed resources. For example,
`{{ var.json.get('sources.' + params.source, {}).table }}` reads a JSON Variable,
and `{{ conn.get('warehouse_' + params.region).host }}` resolves a Connection
using a key assembled from DAG parameters.

Templates can read `params`, `dag_run`, `task`, `task_instance` (or `ti`),
`logical_date`, `data_interval_start`, `data_interval_end`, `ds`, `run_id`,
`task_instance_key_str`, `task_reschedule_count`, `test_mode`,
`expanded_ti_count`, `inlets`, `outlets`, and the asset partition values from
the execution context. Prior successful run intervals and start/end dates are
available through `prev_data_interval_start_success`,
`prev_data_interval_end_success`, `prev_start_date_success`, and
`prev_end_date_success`. `expanded_ti_count` is `null` for tasks without a
mapped expansion. Airflow's macros namespace includes Python-shaped datetime,
timedelta, dateutil, time, uuid, and random helpers, plus ds_add, ds_format,
ds_format_locale, and datetime_diff_for_humans. Templates also receive outlet
event accessors, loop metadata when available, and the current task reason.
With
`renderTemplateAsNativeObj: true`, a field containing one `{{ expression }}`
receives that expression's native value.
Plugin macros are available under `macros.<plugin_name>.<macro>` in local,
process, and worker task execution. Define named functions in `airflowPlugins`
and load that provider configuration in each task execution process:

```ts
import type { AirflowPluginDefinition } from 'airflow-typescript';

function normalizeRegion(value: string): string {
  return value.toLowerCase();
}

export const airflowPlugins: readonly AirflowPluginDefinition[] = [
  { name: 'company', macros: { normalizeRegion } },
];
```

Templates can call `{{ macros.company.normalizeRegion(params.region) }}`.
New DAGs are paused by default. Set `isPausedUponCreation` to choose the initial
state for a DAG, or configure `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION` for
the default across DAGs. Later parses preserve the saved scheduling state.
The experimental `GET /api/v2/dags/{dag_id}/dagVersions/diff` compares two versions with
`base_version_number` and `target_version_number` query parameters, and returns
bounded structured changes with value digests.
`GET /api/v2/dagSources/{dag_id}` serves source for the current version or a
requested `version_number`, as JSON by default or plain text with
`Accept: text/plain`. JSON responses include the source language for each
published version, including YAML documents with custom file extensions.
Task definitions are available from `/api/v2/dags/{dag_id}/tasks` and
`/api/v2/dags/{dag_id}/tasks/{task_id}`. The list defaults to `task_id` order
and accepts `order_by=-task_id` for reverse order.

Mapped task instances are available from
`/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped`.
The collection supports region selection, date and duration ranges, state, pool,
queue, executor, DAG version, try number, and map index filters, plus multi-field
ordering and offset pagination. Task instances expose `updated_at` for filtering
through the same endpoint.

Task instances across DAGs and runs are available from
`POST /api/v2/dags/~/dagRuns/~/taskInstances/list`. Filter by DAG IDs, run IDs,
task IDs, state, run and instance dates, duration, pool, queue, or executor.
Empty filter lists leave that field unfiltered.
Results default to 100 entries ordered by ID; `page_offset`, `page_limit`, and
`order_by` support offset pagination and ordering by ID, state, duration, start
date, end date, or map index. The endpoint streams matching instances and keeps
the requested page window in memory while counting all matches. SQLite reads a
single snapshot, and PostgreSQL streams through a cursor. Set `page_limit` to
zero to request the count alone.

Update one task instance with `PATCH` on
`/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}`. Set
`new_state` to `success`, `failed`, or `skipped`, and update its `note` in the
same request. Use `update_mask` to select which supplied fields to update; an
empty note clears the note, and `note: null` clears it when `note` is selected
in the mask. Add `map_index` to select one mapped instance, or use the path form
`.../taskInstances/{task_id}/{map_index}`. Omitting the map index updates every
mapped instance of that task.

Loop tasks accept `region_id` and `region_index` together in the body or query.
State updates support `include_upstream`, `include_downstream`, `include_past`,
and `include_future`; past and future runs follow the DAG timetable. Task-wide
state updates also make failed downstream instances eligible for another
attempt, and queue a finished DAG run when that recovery is needed.

Update all task instances in a task group with
`PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}`.
Task group updates accept the same state, note, dependency, and timetable scopes
as individual task updates. Use the `dry_run` suffix to preview affected task
instances, and pass `region_id` with `region_index` to select one loop pass.

Apply ordered bulk task-instance updates and deletions with `PATCH` on
`/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances`. Each action returns
its successful identities and any per-entity errors. Update actions accept the
same state, note, dependency, and timetable fields as the single-instance route,
plus an `update_mask` and an `action_on_non_existence` policy. Delete actions
accept task IDs or task objects; omit `map_index` to select all mapped instances.
Loop task objects include `region_id` and `region_index` together. The wildcard
path uses `dag_id` and `dag_run_id` on each task object.

Delete one task instance with `DELETE` on the same route. Set `map_index` to
select a mapped instance; loop tasks also require `region_id` and
`region_index` together. Deletion removes the selected instance, its recorded
attempts, and its associated logs, events, XComs, triggers, workload records,
and task state entries.

Task scheduling dependencies are available from
`/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies`.
Select a mapped instance with the `map_index` query parameter or path segment;
loop instances accept `region_id` and `region_index`. Responses report applicable
trigger-rule, DAG-run, pool-slot, and task concurrency blockers using the task
definition pinned to that run.

XCom entries are available under
`/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries`.
The collection lists entry metadata with pagination and optional `map_index`,
`xcom_key`, `xcom_key_pattern`, and `xcom_key_prefix_pattern` filters. Item routes
return values and support create, update, and delete operations; keys can include
`/`, and mapped task entries use `map_index` to select an instance. Detail reads
support `deserialize` and `stringify` query options, and writes validate Airflow's
reserved XCom formats.

Task state entries are available from
`/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store`.
The collection supports pagination and `map_index`; item keys can include `/`.
Use `GET`, `PUT`, `PATCH`, and `DELETE` on an item to read, replace, update, or
remove a value, and `DELETE` on the collection to clear a task's state. A `PUT`
can set `expires_at` to an ISO timestamp, `"default"`, or `null` for no expiry.
Use `all_map_indices=true` when clearing every mapped instance.

Tasks can keep durable values with `context.client.assetStateStore`. Pass an
`Asset` with a name to use the name-based execution route; URI-only assets use
their URI. The store offers `get`, `has`, `set`, `delete`, and `clear`:

```ts
import { asset, task } from 'airflow-typescript';

const orders = asset('s3://warehouse/orders/daily', { name: 'orders/daily' });

const updateWatermark = task('update_watermark', async (context) => {
  const watermark = await context.client.assetStateStore.get(
    orders,
    'watermark',
    '2026-01-01T00:00:00Z',
  );
  await context.client.assetStateStore.set(orders, 'watermark', new Date().toISOString());
  return watermark;
});
```

Registered asset watcher triggers receive the watched asset and a bound
`assetStateStore` accessor as the optional second argument to their factory.
Its async `get`, `has`, `set`, `delete`, and `clear` methods share state with task
accessors and record watcher writes in the writer metadata.

The stable asset state API lists entries at
`GET /api/v2/assets/{asset_id}/state-store` with `limit` and `offset`, and
clears them with `DELETE` on the collection. Use
`GET`, `PUT`, and `DELETE /api/v2/assets/{asset_id}/state-store/{key}` for a
single key; keys may include `/`. Send `{"value": ...}` to `PUT`. Responses
include the JSON value, update time, and last writer details. Values support any
JSON value, including `null`, with their size limited by
`AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES` (default `65535`, or `0` for no
limit).

Materialize an asset with `POST /api/v2/assets/{asset_id}/materialize`. The API
resolves its producing DAG and queues an `asset_materialization` run with
validated parameters, intervals, and partition metadata. Requests can pin a
`bundle_version` or set `drain_dag: true` to drain the producing DAG alongside
the run. Set `allowedRunTypes` on a DAG to select accepted run types across
scheduling, manual triggers, backfills, and asset materialization. A single type
or a list can be supplied. The default and an empty list allow every type.

Task attempt history and task logs are available from the stable API. Try
collections use `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries`;
add a `map_index` query or path segment to select mapped task instances. Logs use
the matching `.../taskInstances/{task_id}/logs/{try_number}` route and support
`full_content`, `token`, and `map_index`. JSON responses include log chunks and a
continuation token, and `Accept: application/x-ndjson` streams each chunk as a
JSON line. Inline and process workers persist task output in the metadata
database, so the API can serve logs across worker processes.

Clear task instances with `POST /api/v2/dags/{dag_id}/clearTaskInstances`. The
request supports one `dag_run_id` or a logical-date range, task IDs or task
groups, mapped task selectors such as `['transform', 2]`, and upstream or
downstream dependency scopes. It also accepts current execution UUIDs from task
instance responses, with `whole_expansion_ids` to clear every mapped instance of
selected tasks. A supplied `note` is stored on each selected task instance. Dry
run defaults to `true`, and `only_failed` defaults to `true`; set `dry_run` to
`false` to apply the clear. Cleared task instances start a new try while previous
try history and logs remain available. The operation removes their XCom values
and task state by default; set `keep_task_state` to `true` to resume from stored
checkpoints. Terminal DAG runs are requeued when `reset_dag_runs` is enabled. A
running remote task returns `202` while its worker stops the task process and
acknowledges cancellation; the scheduler then resumes the DAG run from its
persisted task state.

Set `run_on_latest_version` to pin the DAG run and selected task instances to
the current DAG and bundle version. Its default comes from the DAG's
`rerunWithLatestVersion` option, then `AIRFLOW__CORE__RERUN_WITH_LATEST_VERSION`,
and finally `false`. A run without a recorded DAG version uses the current
version. Task instances outside the clear retain their own version. New attempts
record the run's execution version when they start, and resumed attempts retain
their original recorded version.

When a running DAG is cleared onto the latest version, other active tasks can
finish. The scheduler reloads the definition before starting more tasks.

When a run ID is supplied, task groups and dependencies are selected from the
run's DAG definition. Upstream and downstream selections each follow the
originally selected tasks. Date-range requests use the current DAG definition.

Clear a whole DAG run with
`POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear`. Preview mode defaults
to `true`, and `only_failed` defaults to `false`. Set `dry_run` to `false` to
clear the selected task instances while retaining task state. Use `only_new` to
queue tasks added to the current DAG version while keeping existing task
instances and their state. Their version follows the latest DAG definition,
while prior attempts retain their recorded versions. The optional `note`
updates the DAG run note.

Clear several runs with `POST /api/v2/dags/{dag_id}/clearDagRuns`. Pass
`dag_runs` entries to select run IDs, or use `~` with a concrete `dag_id` in
each entry to select across DAGs. With no explicit run list, select runs by an
exact `partition_key` or an inclusive `partition_date_start` and
`partition_date_end` window. Date-window bounds use the DAG timetable timezone.
Bulk previews return the selected task instances; applying the request returns
the updated DAG runs.

Reset partition fields with `POST /api/v2/dags/{dag_id}/clearPartitions`.
Select runs by `run_id`, `partition_key`, or an inclusive partition-date window;
the default preview covers runs that carry partition data. `dry_run` defaults to
`true`; set `clear_task_instances` to `true` to also clear the matched runs'
task instances.

Create a pool for tasks that target a shared resource:

```sh
curl -X POST 'http://127.0.0.1:8080/api/v2/pools' -H 'Content-Type: application/json' -d '{"name":"warehouse","slots":4,"description":"Warehouse concurrency"}'
```

Preview and create a backfill for a time-based DAG. Reprocessing accepts
`none`, `failed`, or `completed`; `max_active_runs` controls concurrency for
that backfill independently from the DAG run limit. Dry run shows the dates
eligible for creation under the selected reprocessing policy. Creation checks
the current run states again when the backfill is submitted.
For time-based schedules, the requested range includes both logical-date
endpoints and can extend before or after the DAG’s scheduling dates. Runs are
eligible when their data intervals have ended. For
partitioned schedules, the range selects partition dates.

The CLI can preview eligible runs and manage the backfill lifecycle using the
same metadata store as the scheduler.

```sh
airflow-ts backfill create --dag-id daily-orders --from-date 2026-01-01 --to-date 2026-01-07 --dry-run
airflow-ts backfill create --dag-id daily-orders --from-date 2026-01-01 --to-date 2026-01-07 --max-active-runs 3
airflow-ts backfill list daily-orders --output json
airflow-ts backfill get 1
airflow-ts backfill list-runs 1 --limit 20
airflow-ts backfill pause 1
airflow-ts backfill unpause 1
airflow-ts backfill cancel 1 --yes
```

Dates without an offset use the DAG timezone. Use `--dag-run-conf-file FILE`
or `--dag-run-conf JSON` for run configuration. Use `--show-conf` on `get`
or `list` to display it. Creation accepts `--reprocess-behavior`,
`--run-backwards`, `--run-on-latest-version`, `--no-run-on-latest-version`,
and `--drain-dag`. Cancellation marks queued runs failed and allows running
work to finish. All backfill commands accept `--database` and
`--provider-config`. The `backfills` spelling is also available as an alias.

For DAGs with tasks that depend on past runs, choose `failed` or `completed`
reprocessing and run the backfill in chronological order. The optional sixth
argument to `planBackfillRuns` selects the reprocessing behavior for these DAGs.

```sh
curl -X POST 'http://127.0.0.1:8080/api/v2/backfills/dry_run' -H 'Content-Type: application/json' -d '{"dag_id":"daily-orders","from_date":"2026-01-01T00:00:00Z","to_date":"2026-01-07T00:00:00Z","reprocess_behavior":"none"}'
curl -X POST 'http://127.0.0.1:8080/api/v2/backfills' -H 'Content-Type: application/json' -d '{"dag_id":"daily-orders","from_date":"2026-01-01T00:00:00Z","to_date":"2026-01-07T00:00:00Z","max_active_runs":3,"run_backwards":false}'
```

Backfills can be listed by DAG, inspected with their runs, paused, resumed, or
cancelled through `/api/v2/backfills`.
Use `order_by=id` or `order_by=-id` for the backfill list. The run list also
accepts `sort_ordinal` and `-sort_ordinal`, with ascending ordinal as its default.
One backfill per DAG can run at a time. Backfill runs use the latest loaded DAG
definition by default. Set `run_on_latest_version` to `false` to reuse the
bundle version from an existing run when reprocessing that logical date. The
default follows the request value, the DAG's `rerunWithLatestVersion` option,
`AIRFLOW__CORE__RERUN_WITH_LATEST_VERSION`, then `true`.

For an existing time-based run, reprocessing clears its task instances and
queues the same run ID with its attempt history intact. Partitioned backfills
create a new run for each eligible partition. Supplied run configuration replaces
the existing configuration when a run is cleared.

Trigger a run with:

```sh
curl -X POST 'http://127.0.0.1:8080/api/v2/dags/orders/dagRuns' -H 'Content-Type: application/json' -d '{"logical_date":null,"conf":{"requested_by":"api"}}'
```

Include `bundle_version` to trigger a run from a stored version of the DAG.
The selected version supplies the parameters and timetable used for the run.

Update a DAG run note with `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}`
and a `note` value of up to 1000 characters. Use `null` or an empty string to
clear it. `DELETE` removes queued, successful, or failed runs and returns 204.

The scheduler accepts one JavaScript or TypeScript module or a directory of
modules. For a directory, it discovers `.js`, `.mjs`, `.cjs`, `.ts`, `.mts`,
`.cts`, and `.tsx` files recursively, refreshes changed modules while running,
honors nested `.airflowignore` files with
Airflow's default `glob` syntax or configured `regexp` syntax, reports file
errors, and retains run history as DAG source files change. Discovery uses
Airflow's safe-mode heuristic by default and imports files containing both
`DAG` and `airflow` (case-insensitive). Set
`AIRFLOW__CORE__DAG_DISCOVERY_SAFE_MODE=False` to scan every supported module.
Set `AIRFLOW__CORE__DAG_IGNORE_FILE_SYNTAX` to select the ignore pattern syntax.
Generated DAG modules can use `getParsingContext()` to read the requested
`dagId` and `taskId`. Full scheduler discovery returns `null` for each field
whose parsing context environment variable is unset. Task workers set both
fields while loading the pinned bundle. The helper also reads
`_AIRFLOW_PARSING_CONTEXT_DAG_ID` and `_AIRFLOW_PARSING_CONTEXT_TASK_ID` from
the environment, matching Airflow's parsing context contract.
Each directory is a versioned `dags-folder` bundle by
default. The scheduler stores immutable source snapshots in the metadata
database, pins each scheduled and manual run to the bundle version it used, and
loads that version when dispatching queued work. API DAG records expose
`bundle_name` and `bundle_version`; DAG run records expose `bundle_version`.

Set `disableBundleVersioning: true` on a DAG to use the latest bundle for
unfinished tasks as the bundle changes. The setting can also be enabled with
`AIRFLOW__DAG_PROCESSOR__DISABLE_BUNDLE_VERSIONING=True` and overridden on
individual DAGs. Running attempts finish with their original definition, and
attempt history retains the version used for each attempt. Runs with versioning
disabled report a null `bundle_version` and accept no explicit bundle version
when triggered through the API.

For directly registered DAGs without a bundle, the scheduler compares the
loaded definition with the run's stored version before resuming the run.
Versioned bundles also preserve the source used by tasks.

Bundle snapshots include the source directory and associated resources. They
exclude `node_modules`, `.git`, `.airflow-ts`, common local configuration and
credential files, SQLite files, and any paths passed through
`DagDirectorySourceOptions.excludePaths`. Set `bundleName` to choose a stable
name across deployments, and `bundleCacheDir` to choose where a scheduler
materializes stored versions. Package dependencies are resolved from the
installed project environment.

Named bundles can run alongside each other. Each DAG ID has one active source
owner. When another source declares the same ID, the first active owner keeps
publishing and the competing file receives an import error. The competing
source can publish the ID after the original source removes it and its DAG
becomes stale. Manual runs preserve the published source and bundle metadata.

The scheduler plans scheduled runs and dispatches due queued runs. The API
server binds to 127.0.0.1 by default. Set AIRFLOW_TS_API_TOKEN to use Bearer
token authentication and enable a non-loopback listener. AIRFLOW_TS_API_HOST,
AIRFLOW_TS_API_PORT, AIRFLOW_TS_SCHEDULER_INTERVAL_MS,
AIRFLOW_TS_COMPONENT_HEALTH_THRESHOLD_MS, and AIRFLOW_TS_DATABASE_URL configure
the services through the environment. The health endpoint's threshold defaults
to 30 seconds.
The health endpoint reports live scheduler and triggerer heartbeats using a
30-second threshold, alongside metadata database status.

Enable StatsD metric export with `AIRFLOW_TS_STATSD_ON=true`. The default
destination is `127.0.0.1:8125` with the `airflow` prefix; configure it with
`AIRFLOW_TS_STATSD_HOST`, `AIRFLOW_TS_STATSD_PORT`, and
`AIRFLOW_TS_STATSD_PREFIX`. StatsD drops dimensions by default, matching the
classic wire format. Set `AIRFLOW_TS_STATSD_TAG_FORMAT=datadog` or `influxdb` to
emit DogStatsD or InfluxDB tags.

Enable OpenTelemetry metric export with `AIRFLOW_TS_OTEL_ON=true`, or set
`OTEL_METRICS_EXPORTER=otlp` when `AIRFLOW_TS_OTEL_ON` is unset. Use
`OTEL_EXPORTER_OTLP_PROTOCOL` to select
`http/protobuf` (default), `http/json`, or `grpc`. For example, an HTTP collector
at `http://localhost:4318` receives metrics at `/v1/metrics`:

```sh
AIRFLOW_TS_OTEL_ON=true \
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 \
OTEL_SERVICE_NAME=airflow-scheduler \
airflow-ts scheduler ./dags
```

`OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` overrides the metrics endpoint; provide
the full endpoint URL, including `/v1/metrics` for HTTP. Set
`OTEL_EXPORTER_OTLP_METRICS_HEADERS` for exporter authentication,
`OTEL_METRIC_EXPORT_INTERVAL` and `OTEL_METRIC_EXPORT_TIMEOUT` for collection
timing, and `OTEL_SERVICE_NAME` or `OTEL_RESOURCE_ATTRIBUTES` to identify the
service. `AIRFLOW_TS_OTEL_PREFIX` sets the default `airflow` metric prefix.
`OTEL_METRICS_EXPORTER=none` disables OpenTelemetry export.

Metrics include component dimensions, API method, normalized route and status,
DAG and task identifiers, run or task state, and trigger type where available.
In multi-team mode, team-owned DAG, task, trigger, callback, worker, and
connection-test metrics also carry a `team_name` dimension. Team-scoped
triggerer and DAG-processor metrics include their team. Shared service metrics
remain available as deployment-wide measurements.
Task workers also report workload duration and success, failure, and abandonment
outcomes. OpenTelemetry sends dimensions as native attributes; tagged StatsD
formats encode them as wire tags.

## Size concurrent runs

With `maxActiveRuns: 2` and `maxActiveTasks: 1`, the local executor can run
one task from run A and one from run B at the same time. A second ready task
in A waits for A's slot. If the first task enters `up_for_retry`, it releases
the slot during the delay. The retry competes for a slot again when due.

For a shared ceiling across both runs, put the tasks in the same pool. A
one-slot pool admits one single-slot task across A and B combined.

## Development

```sh
npm ci
npm test
npm run typecheck
npm run build
```

Run `npm run coverage` to generate local reports in `coverage/`. The report includes
the core package and every provider. Compiled source maps keep coverage aligned
with TypeScript sources, and duplicate transformed copies are omitted. Run
`npm run coverage:check` to check the 99% line coverage target against the latest report.

The test suite uses temporary SQLite databases. Set `AIRFLOW_TEST_POSTGRES_URL`
to a disposable PostgreSQL database URL to include the PostgreSQL integration
check. The suite applies metadata migrations to that database.

The public TypeScript API follows Airflow 3's Task SDK model for DAG and task authorship and uses Airflow 3 timetable semantics for scheduling. See the official [public interface](https://airflow.apache.org/docs/apache-airflow/stable/public-airflow-interface.html), [timetable guide](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html), [Task SDK](https://airflow.apache.org/docs/task-sdk/stable/index.html), and [REST API](https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html) references.

See the [roadmap](ROADMAP.md) for the platform milestones.

[lh-pkg]: https://www.npmjs.com/package/airflow-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
