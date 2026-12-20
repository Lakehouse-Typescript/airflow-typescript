import { randomUUID } from 'node:crypto';
import { isAbsolute, relative, resolve, sep } from 'node:path';
import { SqliteAdapter } from 'kysely';
import type { ColumnDefinitionBuilder, Kysely } from 'kysely';
import { sql } from 'kysely';
import type { Migration, MigrationProvider } from 'kysely/migration';
import { getDefaultPoolTaskSlotCount } from '../config.js';
import type { DAGDefinition } from '../dag.js';
import { collectAssetDagReferences } from './asset-dag-references.js';
import { assetEventSourceIdentity } from './asset-event-identity.js';
import { decodeStoredTaskId } from './task-identity.js';
import { createTaskInstanceId } from '../task-instance-id.js';
import { defaultTeamPoolName, validateTeamName } from '../team-ownership.js';

function generatedPrimaryKey(db: Kysely<any>): (column: ColumnDefinitionBuilder) => ColumnDefinitionBuilder {
  return (column) => db.getExecutor().adapter instanceof SqliteAdapter
    ? column.primaryKey().autoIncrement()
    : column.generatedByDefaultAsIdentity().primaryKey();
}

async function createCoreMetadataSchema(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('dags')
    .addColumn('dag_id', 'text', (column) => column.primaryKey())
    .addColumn('description', 'text', (column) => column.notNull())
    .addColumn('tags_json', 'text', (column) => column.notNull())
    .addColumn('schedule', 'text')
    .addColumn('schedule_description', 'text')
    .addColumn('start_date', 'text')
    .addColumn('end_date', 'text')
    .addColumn('catchup', 'integer', (column) => column.notNull())
    .addColumn('timezone', 'text', (column) => column.notNull())
    .addColumn('definition_json', 'text', (column) => column.notNull())
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .execute();

  await db.schema
    .createTable('dag_runs')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('run_type', 'text', (column) => column.notNull())
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('logical_date', 'text', (column) => column.notNull())
    .addColumn('data_interval_start', 'text', (column) => column.notNull())
    .addColumn('data_interval_end', 'text', (column) => column.notNull())
    .addColumn('run_after', 'text', (column) => column.notNull())
    .addColumn('start_date', 'text', (column) => column.notNull())
    .addColumn('end_date', 'text')
    .addColumn('conf_json', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('dag_runs_pk', ['dag_id', 'run_id'])
    .addForeignKeyConstraint('dag_runs_dag_fk', ['dag_id'], 'dags', ['dag_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();

  await db.schema
    .createTable('task_instances')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('task_id', 'text', (column) => column.notNull())
    .addColumn('map_index', 'integer', (column) => column.notNull())
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('try_number', 'integer', (column) => column.notNull())
    .addColumn('max_tries', 'integer', (column) => column.notNull())
    .addColumn('start_date', 'text')
    .addColumn('end_date', 'text')
    .addColumn('duration_ms', 'integer')
    .addColumn('result_json', 'text')
    .addColumn('error_json', 'text')
    .addPrimaryKeyConstraint('task_instances_pk', ['dag_id', 'run_id', 'task_id', 'map_index'])
    .addForeignKeyConstraint(
      'task_instances_dag_run_fk',
      ['dag_id', 'run_id'],
      'dag_runs',
      ['dag_id', 'run_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();

  await db.schema
    .createTable('xcoms')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('task_id', 'text', (column) => column.notNull())
    .addColumn('map_index', 'integer', (column) => column.notNull())
    .addColumn('xcom_key', 'text', (column) => column.notNull())
    .addColumn('try_number', 'integer', (column) => column.notNull())
    .addColumn('value_json', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint(
      'xcoms_pk',
      ['dag_id', 'run_id', 'task_id', 'map_index', 'xcom_key'],
    )
    .addForeignKeyConstraint(
      'xcoms_task_instance_fk',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      'task_instances',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();

  await db.schema
    .createTable('dag_run_events')
    .addColumn('event_id', 'text', (column) => column.primaryKey())
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('timestamp', 'text', (column) => column.notNull())
    .addForeignKeyConstraint(
      'dag_run_events_dag_run_fk',
      ['dag_id', 'run_id'],
      'dag_runs',
      ['dag_id', 'run_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();

  await db.schema
    .createTable('task_instance_events')
    .addColumn('event_id', 'text', (column) => column.primaryKey())
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('task_id', 'text', (column) => column.notNull())
    .addColumn('map_index', 'integer', (column) => column.notNull())
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('try_number', 'integer', (column) => column.notNull())
    .addColumn('timestamp', 'text', (column) => column.notNull())
    .addColumn('error_json', 'text')
    .addForeignKeyConstraint(
      'task_instance_events_task_instance_fk',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      'task_instances',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();

  await db.schema
    .createIndex('dag_runs_state_run_after_idx')
    .on('dag_runs')
    .columns(['state', 'run_after'])
    .execute();
  await db.schema
    .createIndex('task_instances_run_state_idx')
    .on('task_instances')
    .columns(['dag_id', 'run_id', 'state'])
    .execute();
  await db.schema
    .createIndex('dag_run_events_run_timestamp_idx')
    .on('dag_run_events')
    .columns(['dag_id', 'run_id', 'timestamp'])
    .execute();
  await db.schema
    .createIndex('task_instance_events_run_timestamp_idx')
    .on('task_instance_events')
    .columns(['dag_id', 'run_id', 'task_id', 'timestamp'])
    .execute();
}

async function dropCoreMetadataSchema(db: Kysely<any>): Promise<void> {
  await db.schema.dropTable('task_instance_events').execute();
  await db.schema.dropTable('dag_run_events').execute();
  await db.schema.dropTable('xcoms').execute();
  await db.schema.dropTable('task_instances').execute();
  await db.schema.dropTable('dag_runs').execute();
  await db.schema.dropTable('dags').execute();
}

const coreMetadataMigration: Migration = {
  up: createCoreMetadataSchema,
  down: dropCoreMetadataSchema,
};

async function addDagRunQueueFields(db: Kysely<any>): Promise<void> {
  await db.schema
    .alterTable('dag_runs')
    .addColumn('queued_at', 'text', (column) => column.notNull().defaultTo(''))
    .execute();
  await db.schema.alterTable('dag_runs').addColumn('note', 'text').execute();
  await db
    .updateTable('dag_runs')
    .set({ queued_at: sql.ref('start_date') })
    .execute();
}

async function dropDagRunQueueFields(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('dag_runs').dropColumn('note').execute();
  await db.schema.alterTable('dag_runs').dropColumn('queued_at').execute();
}

const dagRunQueueMigration: Migration = {
  up: addDagRunQueueFields,
  down: dropDagRunQueueFields,
};

async function addDagSourceFields(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('dags').addColumn('source_root', 'text').execute();
  await db.schema.alterTable('dags').addColumn('source_file', 'text').execute();
  await db.schema
    .alterTable('dags')
    .addColumn('is_stale', 'integer', (column) => column.notNull().defaultTo(0))
    .execute();
}

async function dropDagSourceFields(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('dags').dropColumn('is_stale').execute();
  await db.schema.alterTable('dags').dropColumn('source_file').execute();
  await db.schema.alterTable('dags').dropColumn('source_root').execute();
}

const dagSourceMigration: Migration = {
  up: addDagSourceFields,
  down: dropDagSourceFields,
};

async function addPoolScheduling(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('pools')
    .addColumn('pool_name', 'text', (column) => column.primaryKey())
    .addColumn('slots', 'integer', (column) => column.notNull())
    .addColumn('description', 'text', (column) => column.notNull())
    .addColumn('include_deferred', 'integer', (column) => column.notNull())
    .execute();
  await db
    .insertInto('pools')
    .values({
      pool_name: 'default_pool',
      slots: getDefaultPoolTaskSlotCount(),
      description: 'Default pool',
      include_deferred: 0,
    })
    .execute();
  await db.schema
    .alterTable('task_instances')
    .addColumn('pool_name', 'text', (column) => column.notNull().defaultTo('default_pool'))
    .execute();
  await db.schema
    .alterTable('task_instances')
    .addColumn('pool_slots', 'integer', (column) => column.notNull().defaultTo(1))
    .execute();
  await db.schema
    .createIndex('task_instances_pool_state_idx')
    .on('task_instances')
    .columns(['pool_name', 'state'])
    .execute();
}

async function dropPoolScheduling(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_instances_pool_state_idx').execute();
  await db.schema.alterTable('task_instances').dropColumn('pool_slots').execute();
  await db.schema.alterTable('task_instances').dropColumn('pool_name').execute();
  await db.schema.dropTable('pools').execute();
}

const poolSchedulingMigration: Migration = {
  up: addPoolScheduling,
  down: dropPoolScheduling,
};

async function addBackfills(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('backfills')
    .addColumn('id', 'integer', generatedPrimaryKey(db))
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('from_date', 'text', (column) => column.notNull())
    .addColumn('to_date', 'text', (column) => column.notNull())
    .addColumn('dag_run_conf_json', 'text', (column) => column.notNull())
    .addColumn('reprocess_behavior', 'text', (column) => column.notNull())
    .addColumn('max_active_runs', 'integer', (column) => column.notNull())
    .addColumn('run_backwards', 'integer', (column) => column.notNull())
    .addColumn('run_on_latest_version', 'integer', (column) => column.notNull())
    .addColumn('is_paused', 'integer', (column) => column.notNull())
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .addColumn('completed_at', 'text')
    .addForeignKeyConstraint('backfills_dag_fk', ['dag_id'], 'dags', ['dag_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('backfills_dag_created_idx')
    .on('backfills')
    .columns(['dag_id', 'created_at'])
    .execute();
  await db.schema.alterTable('dag_runs').addColumn('backfill_id', 'integer').execute();
  await db.schema
    .createIndex('dag_runs_backfill_state_idx')
    .on('dag_runs')
    .columns(['backfill_id', 'state'])
    .execute();
}

async function dropBackfills(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('dag_runs_backfill_state_idx').execute();
  await db.schema.alterTable('dag_runs').dropColumn('backfill_id').execute();
  await db.schema.dropIndex('backfills_dag_created_idx').execute();
  await db.schema.dropTable('backfills').execute();
}

const backfillMigration: Migration = {
  up: addBackfills,
  down: dropBackfills,
};

async function addBackfillRunSlots(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('backfill_run_slots')
    .addColumn('id', 'integer', generatedPrimaryKey(db))
    .addColumn('backfill_id', 'integer', (column) => column.notNull())
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text')
    .addColumn('logical_date', 'text', (column) => column.notNull())
    .addColumn('sort_ordinal', 'integer', (column) => column.notNull())
    .addColumn('exception_reason', 'text')
    .addForeignKeyConstraint('backfill_run_slots_backfill_fk', ['backfill_id'], 'backfills', ['id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('backfill_run_slots_order_idx')
    .on('backfill_run_slots')
    .columns(['backfill_id', 'sort_ordinal'])
    .unique()
    .execute();
  await db.schema
    .createIndex('backfill_run_slots_run_idx')
    .on('backfill_run_slots')
    .columns(['dag_id', 'run_id'])
    .execute();
}

async function dropBackfillRunSlots(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('backfill_run_slots_run_idx').execute();
  await db.schema.dropIndex('backfill_run_slots_order_idx').execute();
  await db.schema.dropTable('backfill_run_slots').execute();
}

const backfillRunSlotMigration: Migration = {
  up: addBackfillRunSlots,
  down: dropBackfillRunSlots,
};

async function addAssetEvents(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('dag_runs').alterColumn('logical_date', (column) => column.dropNotNull()).execute();
  await db.schema.alterTable('dag_runs').alterColumn('data_interval_start', (column) => column.dropNotNull()).execute();
  await db.schema.alterTable('dag_runs').alterColumn('data_interval_end', (column) => column.dropNotNull()).execute();
  await db.schema
    .createTable('assets')
    .addColumn('uri', 'text', (column) => column.primaryKey())
    .addColumn('name', 'text')
    .addColumn('extra_json', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .execute();
  await db.schema
    .createTable('asset_events')
    .addColumn('event_id', 'text', (column) => column.primaryKey())
    .addColumn('asset_uri', 'text', (column) => column.notNull())
    .addColumn('timestamp', 'text', (column) => column.notNull())
    .addColumn('extra_json', 'text', (column) => column.notNull())
    .addColumn('source_dag_id', 'text')
    .addColumn('source_run_id', 'text')
    .addColumn('source_task_id', 'text')
    .addColumn('source_map_index', 'integer')
    .addUniqueConstraint('asset_events_task_outlet_unique', [
      'asset_uri', 'source_dag_id', 'source_run_id', 'source_task_id', 'source_map_index',
    ])
    .addForeignKeyConstraint('asset_events_asset_fk', ['asset_uri'], 'assets', ['uri'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('asset_events_asset_time_idx')
    .on('asset_events')
    .columns(['asset_uri', 'timestamp'])
    .execute();
  await db.schema
    .createTable('asset_event_consumptions')
    .addColumn('event_id', 'text', (column) => column.notNull())
    .addColumn('consumer_dag_id', 'text', (column) => column.notNull())
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('consumed_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('asset_event_consumptions_pk', ['event_id', 'consumer_dag_id'])
    .addForeignKeyConstraint('asset_event_consumptions_event_fk', ['event_id'], 'asset_events', ['event_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .addForeignKeyConstraint(
      'asset_event_consumptions_dag_run_fk', ['dag_id', 'run_id'], 'dag_runs', ['dag_id', 'run_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('asset_event_consumptions_consumer_idx')
    .on('asset_event_consumptions')
    .columns(['consumer_dag_id', 'event_id'])
    .execute();
}

async function dropAssetEvents(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('asset_event_consumptions_consumer_idx').execute();
  await db.schema.dropTable('asset_event_consumptions').execute();
  await db.schema.dropIndex('asset_events_asset_time_idx').execute();
  await db.schema.dropTable('asset_events').execute();
  await db.schema.dropTable('assets').execute();
}

const assetEventsMigration: Migration = {
  up: addAssetEvents,
  down: dropAssetEvents,
};

async function addAssetApiIds(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('asset_api_ids')
    .addColumn('asset_id', 'integer', generatedPrimaryKey(db))
    .addColumn('asset_uri', 'text', (column) => column.notNull())
    .addUniqueConstraint('asset_api_ids_uri_unique', ['asset_uri'])
    .addForeignKeyConstraint('asset_api_ids_asset_fk', ['asset_uri'], 'assets', ['uri'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db
    .insertInto('asset_api_ids')
    .columns(['asset_uri'])
    .expression((expression) => expression.selectFrom('assets').select('uri'))
    .execute();

  await db.schema
    .createTable('asset_event_api_ids')
    .addColumn('id', 'integer', generatedPrimaryKey(db))
    .addColumn('event_id', 'text', (column) => column.notNull())
    .addUniqueConstraint('asset_event_api_ids_event_unique', ['event_id'])
    .addForeignKeyConstraint(
      'asset_event_api_ids_event_fk', ['event_id'], 'asset_events', ['event_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db
    .insertInto('asset_event_api_ids')
    .columns(['event_id'])
    .expression((expression) => expression.selectFrom('asset_events').select('event_id'))
    .execute();
}

async function dropAssetApiIds(db: Kysely<any>): Promise<void> {
  await db.schema.dropTable('asset_event_api_ids').execute();
  await db.schema.dropTable('asset_api_ids').execute();
}

const assetApiIdsMigration: Migration = {
  up: addAssetApiIds,
  down: dropAssetApiIds,
};

async function addAssetEventPartitionKey(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('asset_events').addColumn('partition_key', 'text').execute();
}

async function dropAssetEventPartitionKey(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('asset_events').dropColumn('partition_key').execute();
}

const assetEventPartitionKeyMigration: Migration = {
  up: addAssetEventPartitionKey,
  down: dropAssetEventPartitionKey,
};

async function addAssetDagConsumers(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('asset_dag_consumers')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('asset_uri', 'text', (column) => column.notNull())
    .addColumn('registered_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('asset_dag_consumers_pk', ['dag_id', 'asset_uri'])
    .addForeignKeyConstraint('asset_dag_consumers_dag_fk', ['dag_id'], 'dags', ['dag_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .addForeignKeyConstraint('asset_dag_consumers_asset_fk', ['asset_uri'], 'assets', ['uri'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('asset_dag_consumers_asset_idx')
    .on('asset_dag_consumers')
    .columns(['asset_uri', 'dag_id'])
    .execute();
}

async function dropAssetDagConsumers(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('asset_dag_consumers_asset_idx').execute();
  await db.schema.dropTable('asset_dag_consumers').execute();
}

const assetDagConsumersMigration: Migration = {
  up: addAssetDagConsumers,
  down: dropAssetDagConsumers,
};

async function addDagBundleVersioning(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('dags').addColumn('bundle_name', 'text').execute();
  await db.schema.alterTable('dags').addColumn('bundle_version', 'text').execute();
  await db.schema.alterTable('dag_runs').addColumn('bundle_name', 'text').execute();
  await db.schema.alterTable('dag_runs').addColumn('bundle_version', 'text').execute();
  await db.schema
    .createTable('dag_bundle_versions')
    .addColumn('bundle_name', 'text', (column) => column.notNull())
    .addColumn('bundle_version', 'text', (column) => column.notNull())
    .addColumn('archive', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('dag_bundle_versions_pk', ['bundle_name', 'bundle_version'])
    .execute();
  await db.schema
    .createIndex('dag_runs_bundle_version_idx')
    .on('dag_runs')
    .columns(['bundle_name', 'bundle_version'])
    .execute();
}

async function dropDagBundleVersioning(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('dag_runs_bundle_version_idx').execute();
  await db.schema.dropTable('dag_bundle_versions').execute();
  await db.schema.alterTable('dag_runs').dropColumn('bundle_version').execute();
  await db.schema.alterTable('dag_runs').dropColumn('bundle_name').execute();
  await db.schema.alterTable('dags').dropColumn('bundle_version').execute();
  await db.schema.alterTable('dags').dropColumn('bundle_name').execute();
}

const dagBundleVersioningMigration: Migration = {
  up: addDagBundleVersioning,
  down: dropDagBundleVersioning,
};

async function addTaskTriggers(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('task_triggers')
    .addColumn('trigger_id', 'text', (column) => column.primaryKey())
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('task_id', 'text', (column) => column.notNull())
    .addColumn('map_index', 'integer', (column) => column.notNull())
    .addColumn('trigger_type', 'text', (column) => column.notNull())
    .addColumn('args_json', 'text', (column) => column.notNull())
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('event_json', 'text')
    .addColumn('error_json', 'text')
    .addColumn('timeout_at', 'text')
    .addColumn('lease_owner', 'text')
    .addColumn('lease_expires_at', 'text')
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addForeignKeyConstraint(
      'task_triggers_task_instance_fk',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      'task_instances',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('task_triggers_state_lease_idx')
    .on('task_triggers')
    .columns(['state', 'lease_expires_at'])
    .execute();
  await db.schema
    .createIndex('task_triggers_run_state_idx')
    .on('task_triggers')
    .columns(['dag_id', 'run_id', 'state'])
    .execute();
}

async function dropTaskTriggers(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_triggers_run_state_idx').execute();
  await db.schema.dropIndex('task_triggers_state_lease_idx').execute();
  await db.schema.dropTable('task_triggers').execute();
}

const taskTriggersMigration: Migration = {
  up: addTaskTriggers,
  down: dropTaskTriggers,
};

async function setAssetEventTaskOutletIdentity(db: Kysely<any>, includePayload: boolean): Promise<void> {
  const columns: ('asset_uri' | 'source_dag_id' | 'source_run_id' | 'source_task_id' | 'source_map_index' | 'partition_key' | 'extra_json')[] = includePayload
    ? ['asset_uri', 'source_dag_id', 'source_run_id', 'source_task_id', 'source_map_index', 'partition_key', 'extra_json']
    : ['asset_uri', 'source_dag_id', 'source_run_id', 'source_task_id', 'source_map_index'];
  if (!(db.getExecutor().adapter instanceof SqliteAdapter)) {
    if (!includePayload) {
      await assertLegacyAssetEventIdentityIsRepresentable(db);
    }
    await db.schema.alterTable('asset_events').dropConstraint('asset_events_task_outlet_unique').execute();
    await db.schema.alterTable('asset_events')
      .addUniqueConstraint('asset_events_task_outlet_unique', columns)
      .execute();
    return;
  }

  if (!includePayload) {
    await assertLegacyAssetEventIdentityIsRepresentable(db);
  }
  await sql`PRAGMA foreign_keys = OFF`.execute(db);
  try {
    await sql`drop table if exists asset_events_next`.execute(db);
    const table = db.schema
      .createTable('asset_events_next')
      .addColumn('event_id', 'text', (column: any) => column.primaryKey())
      .addColumn('asset_uri', 'text', (column: any) => column.notNull())
      .addColumn('timestamp', 'text', (column: any) => column.notNull())
      .addColumn('partition_key', 'text')
      .addColumn('extra_json', 'text', (column: any) => column.notNull())
      .addColumn('source_dag_id', 'text')
      .addColumn('source_run_id', 'text')
      .addColumn('source_task_id', 'text')
      .addColumn('source_map_index', 'integer')
      .addUniqueConstraint('asset_events_task_outlet_unique', columns)
      .addForeignKeyConstraint('asset_events_asset_fk', ['asset_uri'], 'assets', ['uri'], (constraint: any) =>
        constraint.onDelete('cascade'),
      );
    await table.execute();
    await sql`
      insert into asset_events_next (
        event_id, asset_uri, timestamp, partition_key, extra_json,
        source_dag_id, source_run_id, source_task_id, source_map_index
      )
      select
        event_id, asset_uri, timestamp, partition_key, extra_json,
        source_dag_id, source_run_id, source_task_id, source_map_index
      from asset_events
    `.execute(db);
    await db.schema.dropTable('asset_events').execute();
    await db.schema.alterTable('asset_events_next').renameTo('asset_events').execute();
    await db.schema
      .createIndex('asset_events_asset_time_idx')
      .on('asset_events')
      .columns(['asset_uri', 'timestamp'])
      .execute();
  } catch (error) {
    await sql`drop table if exists asset_events_next`.execute(db);
    throw error;
  } finally {
    await sql`PRAGMA foreign_keys = ON`.execute(db);
  }
}

async function assertLegacyAssetEventIdentityIsRepresentable(db: Kysely<any>): Promise<void> {
  const duplicates = await sql<{ readonly found: number }>`
    select 1 as found
    from asset_events
    where source_dag_id is not null
    group by asset_uri, source_dag_id, source_run_id, source_task_id, source_map_index
    having count(*) > 1
    limit 1
  `.execute(db);
  if (duplicates.rows.length > 0) {
    throw new Error('Asset events with distinct payloads must be archived before this migration can be rolled back.');
  }
}

const assetEventIdentityMigration: Migration = {
  up: (db) => setAssetEventTaskOutletIdentity(db, true),
  down: (db) => setAssetEventTaskOutletIdentity(db, false),
};

async function addAssetAliases(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('asset_aliases')
    .addColumn('alias_name', 'text', (column) => column.primaryKey())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .execute();
  await db.schema
    .createTable('asset_alias_api_ids')
    .addColumn('alias_id', 'integer', generatedPrimaryKey(db))
    .addColumn('alias_name', 'text', (column) => column.notNull().unique())
    .addForeignKeyConstraint('asset_alias_api_ids_alias_fk', ['alias_name'], 'asset_aliases', ['alias_name'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createTable('asset_alias_event_links')
    .addColumn('alias_name', 'text', (column) => column.notNull())
    .addColumn('event_id', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('asset_alias_event_links_pk', ['alias_name', 'event_id'])
    .addForeignKeyConstraint('asset_alias_event_links_alias_fk', ['alias_name'], 'asset_aliases', ['alias_name'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .addForeignKeyConstraint('asset_alias_event_links_event_fk', ['event_id'], 'asset_events', ['event_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('asset_alias_event_links_event_idx')
    .on('asset_alias_event_links')
    .columns(['event_id', 'alias_name'])
    .execute();
  await db.schema
    .createTable('asset_alias_dag_consumers')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('alias_name', 'text', (column) => column.notNull())
    .addColumn('registered_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('asset_alias_dag_consumers_pk', ['dag_id', 'alias_name'])
    .addForeignKeyConstraint('asset_alias_dag_consumers_dag_fk', ['dag_id'], 'dags', ['dag_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .addForeignKeyConstraint('asset_alias_dag_consumers_alias_fk', ['alias_name'], 'asset_aliases', ['alias_name'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('asset_alias_dag_consumers_alias_idx')
    .on('asset_alias_dag_consumers')
    .columns(['alias_name', 'dag_id'])
    .execute();
}

async function dropAssetAliases(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('asset_alias_dag_consumers_alias_idx').execute();
  await db.schema.dropIndex('asset_alias_event_links_event_idx').execute();
  await db.schema.dropTable('asset_alias_dag_consumers').execute();
  await db.schema.dropTable('asset_alias_event_links').execute();
  await db.schema.dropTable('asset_alias_api_ids').execute();
  await db.schema.dropTable('asset_aliases').execute();
}

const assetAliasesMigration: Migration = {
  up: addAssetAliases,
  down: dropAssetAliases,
};

async function addDagRunPartitionFields(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('dag_runs').addColumn('partition_key', 'text').execute();
  await db.schema.alterTable('dag_runs').addColumn('partition_date', 'text').execute();
  await db.schema
    .createIndex('dag_runs_partition_key_idx')
    .on('dag_runs')
    .columns(['dag_id', 'partition_key'])
    .execute();
  await db.schema
    .createIndex('dag_runs_partition_date_idx')
    .on('dag_runs')
    .columns(['dag_id', 'partition_date'])
    .execute();
}

async function dropDagRunPartitionFields(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('dag_runs_partition_date_idx').execute();
  await db.schema.dropIndex('dag_runs_partition_key_idx').execute();
  await db.schema.alterTable('dag_runs').dropColumn('partition_date').execute();
  await db.schema.alterTable('dag_runs').dropColumn('partition_key').execute();
}

const dagRunPartitionFieldsMigration: Migration = {
  up: addDagRunPartitionFields,
  down: dropDagRunPartitionFields,
};

async function addAssetEventPartitionDate(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('asset_events').addColumn('partition_date', 'text').execute();
}

async function dropAssetEventPartitionDate(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('asset_events').dropColumn('partition_date').execute();
}

const assetEventPartitionDateMigration: Migration = {
  up: addAssetEventPartitionDate,
  down: dropAssetEventPartitionDate,
};

async function addPartitionedAssetRuns(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('asset_partition_dag_runs')
    .addColumn('id', 'integer', generatedPrimaryKey(db))
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('partition_key', 'text', (column) => column.notNull())
    .addColumn('partition_date', 'text')
    .addColumn('run_after', 'text', (column) => column.notNull())
    .addColumn('batch_key', 'text', (column) => column.notNull())
    .addColumn('created_dag_run_id', 'text')
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .addForeignKeyConstraint('asset_partition_dag_runs_dag_fk', ['dag_id'], 'dags', ['dag_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('asset_partition_dag_runs_batch_idx')
    .on('asset_partition_dag_runs')
    .columns(['dag_id', 'batch_key', 'created_dag_run_id'])
    .execute();
  await db.schema
    .createIndex('asset_partition_dag_runs_pending_idx')
    .on('asset_partition_dag_runs')
    .columns(['dag_id', 'created_dag_run_id', 'run_after'])
    .execute();
  await db.schema
    .createTable('asset_partition_key_logs')
    .addColumn('partition_dag_run_id', 'integer', (column) => column.notNull())
    .addColumn('event_id', 'text', (column) => column.notNull())
    .addColumn('reference_key', 'text', (column) => column.notNull())
    .addColumn('source_partition_key', 'text', (column) => column.notNull())
    .addColumn('target_partition_key', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('asset_partition_key_logs_pk', [
      'partition_dag_run_id', 'event_id', 'reference_key',
    ])
    .addForeignKeyConstraint(
      'asset_partition_key_logs_run_fk',
      ['partition_dag_run_id'],
      'asset_partition_dag_runs',
      ['id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .addForeignKeyConstraint('asset_partition_key_logs_event_fk', ['event_id'], 'asset_events', ['event_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('asset_partition_key_logs_event_idx')
    .on('asset_partition_key_logs')
    .columns(['event_id', 'partition_dag_run_id'])
    .execute();
  await db.schema
    .createIndex('asset_partition_key_logs_run_ref_key_idx')
    .on('asset_partition_key_logs')
    .columns(['partition_dag_run_id', 'reference_key', 'source_partition_key'])
    .execute();
  await db.schema
    .createTable('asset_partition_run_event_links')
    .addColumn('event_id', 'text', (column) => column.notNull())
    .addColumn('consumer_dag_id', 'text', (column) => column.notNull())
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('consumed_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('asset_partition_run_event_links_pk', [
      'event_id', 'consumer_dag_id', 'run_id',
    ])
    .addForeignKeyConstraint(
      'asset_partition_run_event_links_event_fk',
      ['event_id'],
      'asset_events',
      ['event_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .addForeignKeyConstraint(
      'asset_partition_run_event_links_dag_run_fk',
      ['dag_id', 'run_id'],
      'dag_runs',
      ['dag_id', 'run_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('asset_partition_run_event_links_consumer_idx')
    .on('asset_partition_run_event_links')
    .columns(['consumer_dag_id', 'event_id'])
    .execute();
}

async function dropPartitionedAssetRuns(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('asset_partition_run_event_links_consumer_idx').execute();
  await db.schema.dropTable('asset_partition_run_event_links').execute();
  await db.schema.dropIndex('asset_partition_key_logs_run_ref_key_idx').execute();
  await db.schema.dropIndex('asset_partition_key_logs_event_idx').execute();
  await db.schema.dropTable('asset_partition_key_logs').execute();
  await db.schema.dropIndex('asset_partition_dag_runs_pending_idx').execute();
  await db.schema.dropIndex('asset_partition_dag_runs_batch_idx').execute();
  await db.schema.dropTable('asset_partition_dag_runs').execute();
}

const partitionedAssetRunsMigration: Migration = {
  up: addPartitionedAssetRuns,
  down: dropPartitionedAssetRuns,
};

async function addAssetWatchers(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('asset_watchers')
    .addColumn('watcher_id', 'text', (column) => column.primaryKey())
    .addColumn('asset_uri', 'text', (column) => column.notNull())
    .addColumn('asset_name', 'text')
    .addColumn('asset_extra_json', 'text', (column) => column.notNull())
    .addColumn('watcher_name', 'text', (column) => column.notNull())
    .addColumn('trigger_type', 'text', (column) => column.notNull())
    .addColumn('args_json', 'text', (column) => column.notNull())
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('error_json', 'text')
    .addColumn('lease_owner', 'text')
    .addColumn('lease_expires_at', 'text')
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .execute();
  await db.schema
    .createIndex('asset_watchers_state_lease_idx')
    .on('asset_watchers')
    .columns(['state', 'lease_expires_at'])
    .execute();
  await db.schema
    .createIndex('asset_watchers_asset_name_idx')
    .on('asset_watchers')
    .columns(['asset_uri', 'watcher_name'])
    .unique()
    .execute();
}

async function dropAssetWatchers(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('asset_watchers_asset_name_idx').execute();
  await db.schema.dropIndex('asset_watchers_state_lease_idx').execute();
  await db.schema.dropTable('asset_watchers').execute();
}

const assetWatchersMigration: Migration = {
  up: addAssetWatchers,
  down: dropAssetWatchers,
};

async function addAssetWatcherRetryState(db: Kysely<any>): Promise<void> {
  await db.schema
    .alterTable('asset_watchers')
    .addColumn('consecutive_failures', 'integer', (column) => column.notNull().defaultTo(0))
    .execute();
  await db.schema
    .alterTable('asset_watchers')
    .addColumn('next_attempt_at', 'text')
    .execute();
  await db.schema
    .createIndex('asset_watchers_retry_idx')
    .on('asset_watchers')
    .columns(['state', 'next_attempt_at'])
    .execute();
}

async function dropAssetWatcherRetryState(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('asset_watchers_retry_idx').execute();
  await db.schema.alterTable('asset_watchers').dropColumn('next_attempt_at').execute();
  await db.schema.alterTable('asset_watchers').dropColumn('consecutive_failures').execute();
}

const assetWatcherRetryStateMigration: Migration = {
  up: addAssetWatcherRetryState,
  down: dropAssetWatcherRetryState,
};

async function addComponentHeartbeats(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('component_heartbeats')
    .addColumn('instance_id', 'text', (column) => column.primaryKey())
    .addColumn('component', 'text', (column) => column.notNull())
    .addColumn('hostname', 'text', (column) => column.notNull())
    .addColumn('started_at', 'text', (column) => column.notNull())
    .addColumn('heartbeat_at', 'text', (column) => column.notNull())
    .addColumn('stopped_at', 'text')
    .execute();
  await db.schema
    .createIndex('component_heartbeats_component_live_idx')
    .on('component_heartbeats')
    .columns(['component', 'stopped_at', 'heartbeat_at'])
    .execute();
}

async function dropComponentHeartbeats(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('component_heartbeats_component_live_idx').execute();
  await db.schema.dropTable('component_heartbeats').execute();
}

const componentHeartbeatsMigration: Migration = {
  up: addComponentHeartbeats,
  down: dropComponentHeartbeats,
};

async function addTaskWorkloads(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('task_workloads')
    .addColumn('workload_id', 'text', (column) => column.primaryKey())
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('task_id', 'text', (column) => column.notNull())
    .addColumn('map_index', 'integer', (column) => column.notNull())
    .addColumn('region_id', 'text')
    .addColumn('region_index', 'integer')
    .addColumn('try_number', 'integer', (column) => column.notNull())
    .addColumn('bundle_name', 'text', (column) => column.notNull())
    .addColumn('bundle_version', 'text', (column) => column.notNull())
    .addColumn('payload', 'text', (column) => column.notNull())
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('worker_id', 'text')
    .addColumn('lease_expires_at', 'text')
    .addColumn('result_payload', 'text')
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .addColumn('finished_at', 'text')
    .execute();
  await db.schema
    .createIndex('task_workloads_state_created_idx')
    .on('task_workloads')
    .columns(['state', 'created_at', 'workload_id'])
    .execute();
  await db.schema
    .createIndex('task_workloads_lease_idx')
    .on('task_workloads')
    .columns(['state', 'lease_expires_at'])
    .execute();
}

async function dropTaskWorkloads(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_workloads_lease_idx').execute();
  await db.schema.dropIndex('task_workloads_state_created_idx').execute();
  await db.schema.dropTable('task_workloads').execute();
}

const taskWorkloadsMigration: Migration = {
  up: addTaskWorkloads,
  down: dropTaskWorkloads,
};

async function addTaskWorkloadPayloadChunks(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_workloads').addColumn('payload_upload_id', 'text').execute();
  await db.schema.alterTable('task_workloads').addColumn('payload_chunk_count', 'integer').execute();
  await db.schema.alterTable('task_workloads').addColumn('payload_sha256', 'text').execute();
  await db.schema.alterTable('task_workloads').addColumn('result_upload_id', 'text').execute();
  await db.schema.alterTable('task_workloads').addColumn('result_chunk_count', 'integer').execute();
  await db.schema.alterTable('task_workloads').addColumn('result_payload_sha256', 'text').execute();
  await db.schema
    .createTable('task_workload_payload_chunks')
    .addColumn('workload_id', 'text')
    .addColumn('upload_id', 'text', (column) => column.notNull())
    .addColumn('chunk_index', 'integer', (column) => column.notNull())
    .addColumn('chunk_count', 'integer', (column) => column.notNull())
    .addColumn('payload_sha256', 'text', (column) => column.notNull())
    .addColumn('payload_chunk', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('task_workload_payload_chunks_pk', ['upload_id', 'chunk_index'])
    .addForeignKeyConstraint(
      'task_workload_payload_chunks_workload_fk',
      ['workload_id'],
      'task_workloads',
      ['workload_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('task_workload_payload_chunks_workload_upload_idx')
    .on('task_workload_payload_chunks')
    .columns(['workload_id', 'upload_id', 'chunk_index'])
    .execute();
}

async function dropTaskWorkloadPayloadChunks(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_workload_payload_chunks_workload_upload_idx').execute();
  await db.schema.dropTable('task_workload_payload_chunks').execute();
  await db.schema.alterTable('task_workloads').dropColumn('result_payload_sha256').execute();
  await db.schema.alterTable('task_workloads').dropColumn('result_chunk_count').execute();
  await db.schema.alterTable('task_workloads').dropColumn('result_upload_id').execute();
  await db.schema.alterTable('task_workloads').dropColumn('payload_sha256').execute();
  await db.schema.alterTable('task_workloads').dropColumn('payload_chunk_count').execute();
  await db.schema.alterTable('task_workloads').dropColumn('payload_upload_id').execute();
}

const taskWorkloadPayloadChunksMigration: Migration = {
  up: addTaskWorkloadPayloadChunks,
  down: dropTaskWorkloadPayloadChunks,
};

async function addTaskWorkloadPayloadChunkStagedExpiryIndex(db: Kysely<any>): Promise<void> {
  await db.schema
    .createIndex('task_workload_payload_chunks_staged_expiry_idx')
    .on('task_workload_payload_chunks')
    .columns(['workload_id', 'created_at'])
    .execute();
}

async function dropTaskWorkloadPayloadChunkStagedExpiryIndex(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_workload_payload_chunks_staged_expiry_idx').execute();
}

const taskWorkloadPayloadChunkStagedExpiryIndexMigration: Migration = {
  up: addTaskWorkloadPayloadChunkStagedExpiryIndex,
  down: dropTaskWorkloadPayloadChunkStagedExpiryIndex,
};

async function addVariables(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('variables')
    .addColumn('variable_key', 'text', (column) => column.primaryKey())
    .addColumn('value', 'text', (column) => column.notNull())
    .addColumn('description', 'text')
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .execute();
}

async function dropVariables(db: Kysely<any>): Promise<void> {
  await db.schema.dropTable('variables').execute();
}

const variablesMigration: Migration = {
  up: addVariables,
  down: dropVariables,
};

async function addConnections(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('connections')
    .addColumn('id', 'integer', generatedPrimaryKey(db))
    .addColumn('conn_id', 'text', (column) => column.notNull())
    .addColumn('conn_type', 'text', (column) => column.notNull())
    .addColumn('description', 'text')
    .addColumn('host', 'text')
    .addColumn('login', 'text')
    .addColumn('schema', 'text')
    .addColumn('password', 'text')
    .addColumn('port', 'integer')
    .addColumn('extra', 'text')
    .addColumn('is_encrypted', 'integer', (column) => column.notNull().defaultTo(0))
    .addColumn('is_extra_encrypted', 'integer', (column) => column.notNull().defaultTo(0))
    .addColumn('team_name', 'text')
    .addUniqueConstraint('connections_conn_id_unique', ['conn_id'])
    .execute();
}

async function dropConnections(db: Kysely<any>): Promise<void> {
  await db.schema.dropTable('connections').execute();
}

const connectionsMigration: Migration = {
  up: addConnections,
  down: dropConnections,
};

async function addDagVersionHistory(db: Kysely<any>): Promise<void> {
  await db.schema
    .alterTable('dags')
    .addColumn('version_number', 'integer', (column) => column.notNull().defaultTo(0))
    .execute();
  await db.schema.alterTable('dag_bundle_versions').addColumn('last_refreshed', 'text').execute();
  await db.updateTable('dag_bundle_versions').set({ last_refreshed: sql.ref('created_at') }).execute();
  await db.schema
    .createTable('dag_versions')
    .addColumn('id', 'text', (column) => column.primaryKey())
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('version_number', 'integer', (column) => column.notNull())
    .addColumn('bundle_name', 'text')
    .addColumn('bundle_version', 'text')
    .addColumn('relative_fileloc', 'text')
    .addColumn('version_data_json', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addUniqueConstraint('dag_versions_dag_version_unique', ['dag_id', 'version_number'])
    .addForeignKeyConstraint('dag_versions_dag_fk', ['dag_id'], 'dags', ['dag_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  const dags = await db
    .selectFrom('dags')
    .select([
      'dag_id', 'bundle_name', 'bundle_version', 'definition_json', 'updated_at', 'source_root', 'source_file',
    ])
    .execute();
  if (dags.length > 0) {
    await db.updateTable('dags').set({ version_number: 1 }).execute();
    await db.insertInto('dag_versions').values(dags.map((dag) => ({
      id: randomUUID(),
      dag_id: dag.dag_id,
      version_number: 1,
      bundle_name: dag.bundle_name,
      bundle_version: dag.bundle_version,
      relative_fileloc: migrationRelativeDagFileloc(dag.source_root, dag.source_file),
      version_data_json: dag.definition_json,
      created_at: dag.updated_at,
    }))).execute();
  }
}

function migrationRelativeDagFileloc(sourceRoot: string | null, sourceFile: string | null): string | null {
  if (sourceRoot === null || sourceFile === null || !isAbsolute(sourceRoot) || !isAbsolute(sourceFile)) {
    return null;
  }
  const fileloc = relative(resolve(sourceRoot), resolve(sourceFile));
  if (fileloc.length === 0 || fileloc === '..' || fileloc.startsWith('..' + sep) || isAbsolute(fileloc)) {
    return null;
  }
  return fileloc.split(sep).join('/');
}

async function dropDagVersionHistory(db: Kysely<any>): Promise<void> {
  await db.schema.dropTable('dag_versions').execute();
  await db.schema.alterTable('dag_bundle_versions').dropColumn('last_refreshed').execute();
  await db.schema.alterTable('dags').dropColumn('version_number').execute();
}

const dagVersionHistoryMigration: Migration = {
  up: addDagVersionHistory,
  down: dropDagVersionHistory,
};

async function addDagBundleRegistry(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('dag_bundles')
    .addColumn('name', 'text', (column) => column.primaryKey())
    .addColumn('active', 'integer', (column) => column.notNull().defaultTo(0))
    .addColumn('version', 'text')
    .addColumn('last_refreshed', 'text')
    .execute();
  const bundleRows = await db
    .selectFrom('dag_bundle_versions')
    .select(['bundle_name', 'bundle_version', 'created_at', 'last_refreshed'])
    .orderBy('bundle_name')
    .orderBy('last_refreshed', 'desc')
    .orderBy('created_at', 'desc')
    .execute();
  const dagRows = await db
    .selectFrom('dags')
    .select(['bundle_name'])
    .where('bundle_name', 'is not', null)
    .where('is_stale', '=', 0)
    .execute();
  const activeNames = new Set(dagRows.flatMap((row: { bundle_name: string | null }) =>
    row.bundle_name === null ? [] : [row.bundle_name],
  ));
  const latestByName = new Map<string, {
    readonly bundle_version: string;
    readonly created_at: string;
    readonly last_refreshed: string | null;
  }>();
  for (const row of bundleRows) {
    if (!latestByName.has(row.bundle_name)) {
      latestByName.set(row.bundle_name, row);
    }
  }
  if (latestByName.size > 0) {
    await db.insertInto('dag_bundles').values([...latestByName.entries()].map(([name, row]) => ({
      name,
      active: activeNames.has(name) ? 1 : 0,
      version: row.bundle_version,
      last_refreshed: row.last_refreshed ?? row.created_at,
    }))).execute();
  }
}

async function dropDagBundleRegistry(db: Kysely<any>): Promise<void> {
  await db.schema.dropTable('dag_bundles').execute();
}

const dagBundleRegistryMigration: Migration = {
  up: addDagBundleRegistry,
  down: dropDagBundleRegistry,
};

async function addDagImportErrors(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('dag_import_errors')
    .addColumn('id', 'integer', generatedPrimaryKey(db))
    .addColumn('bundle_name', 'text', (column) => column.notNull())
    .addColumn('bundle_version', 'text', (column) => column.notNull())
    .addColumn('relative_fileloc', 'text', (column) => column.notNull())
    .addColumn('error_json', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addUniqueConstraint('dag_import_errors_bundle_file_unique', ['bundle_name', 'relative_fileloc'])
    .addForeignKeyConstraint(
      'dag_import_errors_bundle_fk',
      ['bundle_name', 'bundle_version'],
      'dag_bundle_versions',
      ['bundle_name', 'bundle_version'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('dag_import_errors_bundle_idx')
    .on('dag_import_errors')
    .columns(['bundle_name', 'bundle_version'])
    .execute();
}

async function dropDagImportErrors(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('dag_import_errors_bundle_idx').execute();
  await db.schema.dropTable('dag_import_errors').execute();
}

const dagImportErrorsMigration: Migration = {
  up: addDagImportErrors,
  down: dropDagImportErrors,
};

async function addDagFileReparseRequests(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('dag_file_reparse_requests')
    .addColumn('bundle_name', 'text', (column) => column.notNull())
    .addColumn('relative_fileloc', 'text', (column) => column.notNull())
    .addColumn('requested_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('dag_file_reparse_requests_pk', ['bundle_name', 'relative_fileloc'])
    .execute();
  await db.schema
    .createIndex('dag_file_reparse_requests_order_idx')
    .on('dag_file_reparse_requests')
    .columns(['bundle_name', 'requested_at', 'relative_fileloc'])
    .execute();
}

async function dropDagFileReparseRequests(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('dag_file_reparse_requests_order_idx').execute();
  await db.schema.dropTable('dag_file_reparse_requests').execute();
}

const dagFileReparseRequestsMigration: Migration = {
  up: addDagFileReparseRequests,
  down: dropDagFileReparseRequests,
};

async function addConnectionTestRequests(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('connection_test_requests')
    .addColumn('request_id', 'text', (column) => column.primaryKey())
    .addColumn('token_hash', 'text', (column) => column.notNull().unique())
    .addColumn('connection_id', 'text', (column) => column.notNull())
    .addColumn('queue', 'text', (column) => column.notNull().defaultTo('default'))
    .addColumn('connection_payload', 'text', (column) => column.notNull())
    .addColumn('connection_payload_encrypted', 'integer', (column) => column.notNull())
    .addColumn('commit_on_success', 'integer', (column) => column.notNull())
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('result_message', 'text')
    .addColumn('worker_id', 'text')
    .addColumn('lease_expires_at', 'text')
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .addColumn('finished_at', 'text')
    .execute();
  await db.schema
    .createIndex('connection_test_requests_state_created_idx')
    .on('connection_test_requests')
    .columns(['state', 'queue', 'created_at', 'request_id'])
    .execute();
  await db.schema
    .createIndex('connection_test_requests_lease_idx')
    .on('connection_test_requests')
    .columns(['state', 'lease_expires_at'])
    .execute();
}

async function dropConnectionTestRequests(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('connection_test_requests_lease_idx').execute();
  await db.schema.dropIndex('connection_test_requests_state_created_idx').execute();
  await db.schema.dropTable('connection_test_requests').execute();
}

const connectionTestRequestsMigration: Migration = {
  up: addConnectionTestRequests,
  down: dropConnectionTestRequests,
};

async function addTaskQueueRouting(db: Kysely<any>): Promise<void> {
  await db.schema
    .alterTable('task_instances')
    .addColumn('queue', 'text', (column) => column.notNull().defaultTo('default'))
    .execute();
  await db.schema
    .alterTable('task_instance_attempts')
    .addColumn('queue', 'text', (column) => column.notNull().defaultTo('default'))
    .execute();
  await db.schema
    .alterTable('task_workloads')
    .addColumn('queue', 'text', (column) => column.notNull().defaultTo('default'))
    .execute();
  await db.schema.dropIndex('task_workloads_state_created_idx').execute();
  await db.schema
    .createIndex('task_workloads_state_queue_created_idx')
    .on('task_workloads')
    .columns(['state', 'queue', 'created_at', 'workload_id'])
    .execute();
}

async function dropTaskQueueRouting(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_workloads_state_queue_created_idx').execute();
  await db.schema
    .createIndex('task_workloads_state_created_idx')
    .on('task_workloads')
    .columns(['state', 'created_at', 'workload_id'])
    .execute();
  await db.schema.alterTable('task_workloads').dropColumn('queue').execute();
  await db.schema.alterTable('task_instance_attempts').dropColumn('queue').execute();
  await db.schema.alterTable('task_instances').dropColumn('queue').execute();
}

const taskQueueRoutingMigration: Migration = {
  up: addTaskQueueRouting,
  down: dropTaskQueueRouting,
};

async function addTaskExecutorRouting(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instances')
    .addColumn('executor', 'text', (column) => column.notNull().defaultTo('LocalExecutor'))
    .execute();
  await db.schema.alterTable('task_instance_attempts')
    .addColumn('executor', 'text', (column) => column.notNull().defaultTo('LocalExecutor'))
    .execute();
  await db.schema.alterTable('task_workloads')
    .addColumn('executor', 'text', (column) => column.notNull().defaultTo('LocalExecutor'))
    .execute();
  await db.schema.alterTable('connection_test_requests')
    .addColumn('executor', 'text', (column) => column.notNull().defaultTo('LocalExecutor'))
    .execute();

  await db.schema.dropIndex('task_workloads_state_queue_created_idx').execute();
  await db.schema.createIndex('task_workloads_state_executor_queue_created_idx')
    .on('task_workloads')
    .columns(['state', 'executor', 'queue', 'created_at', 'workload_id'])
    .execute();
  await db.schema.dropIndex('connection_test_requests_state_created_idx').execute();
  await db.schema.createIndex('connection_test_requests_state_executor_queue_created_idx')
    .on('connection_test_requests')
    .columns(['state', 'executor', 'queue', 'created_at', 'request_id'])
    .execute();
}

async function dropTaskExecutorRouting(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('connection_test_requests_state_executor_queue_created_idx').execute();
  await db.schema.createIndex('connection_test_requests_state_created_idx')
    .on('connection_test_requests')
    .columns(['state', 'queue', 'created_at', 'request_id'])
    .execute();
  await db.schema.dropIndex('task_workloads_state_executor_queue_created_idx').execute();
  await db.schema.createIndex('task_workloads_state_queue_created_idx')
    .on('task_workloads')
    .columns(['state', 'queue', 'created_at', 'workload_id'])
    .execute();
  await db.schema.alterTable('connection_test_requests').dropColumn('executor').execute();
  await db.schema.alterTable('task_workloads').dropColumn('executor').execute();
  await db.schema.alterTable('task_instance_attempts').dropColumn('executor').execute();
  await db.schema.alterTable('task_instances').dropColumn('executor').execute();
}

const taskExecutorRoutingMigration: Migration = {
  up: addTaskExecutorRouting,
  down: dropTaskExecutorRouting,
};

async function addTaskAttemptHistory(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('task_instance_attempts')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('task_id', 'text', (column) => column.notNull())
    .addColumn('map_index', 'integer', (column) => column.notNull())
    .addColumn('region_id', 'text')
    .addColumn('region_index', 'integer')
    .addColumn('try_number', 'integer', (column) => column.notNull())
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('max_tries', 'integer', (column) => column.notNull())
    .addColumn('start_date', 'text')
    .addColumn('end_date', 'text')
    .addColumn('duration_ms', 'integer')
    .addColumn('result_json', 'text')
    .addColumn('error_json', 'text')
    .addColumn('pool_name', 'text', (column) => column.notNull())
    .addColumn('pool_slots', 'integer', (column) => column.notNull())
    .addPrimaryKeyConstraint('task_instance_attempts_pk', [
      'dag_id', 'run_id', 'task_id', 'map_index', 'try_number',
    ])
    .addForeignKeyConstraint(
      'task_instance_attempts_task_instance_fk',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      'task_instances',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('task_instance_attempts_task_try_idx')
    .on('task_instance_attempts')
    .columns(['dag_id', 'run_id', 'task_id', 'map_index', 'try_number'])
    .execute();
  await db.schema
    .createTable('task_instance_logs')
    .addColumn('log_id', 'integer', generatedPrimaryKey(db))
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('task_id', 'text', (column) => column.notNull())
    .addColumn('map_index', 'integer', (column) => column.notNull())
    .addColumn('try_number', 'integer', (column) => column.notNull())
    .addColumn('stream', 'text', (column) => column.notNull())
    .addColumn('content', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addForeignKeyConstraint(
      'task_instance_logs_task_instance_fk',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      'task_instances',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('task_instance_logs_task_try_idx')
    .on('task_instance_logs')
    .columns(['dag_id', 'run_id', 'task_id', 'map_index', 'try_number', 'log_id'])
    .execute();
}

async function dropTaskAttemptHistory(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_instance_logs_task_try_idx').execute();
  await db.schema.dropTable('task_instance_logs').execute();
  await db.schema.dropIndex('task_instance_attempts_task_try_idx').execute();
  await db.schema.dropTable('task_instance_attempts').execute();
}

const taskAttemptHistoryMigration: Migration = {
  up: addTaskAttemptHistory,
  down: dropTaskAttemptHistory,
};

async function addTaskInstanceNotes(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instances').addColumn('note', 'text').execute();
}

async function dropTaskInstanceNotes(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instances').dropColumn('note').execute();
}

const taskInstanceNotesMigration: Migration = {
  up: addTaskInstanceNotes,
  down: dropTaskInstanceNotes,
};

async function addTaskStateStore(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('task_state_store')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('task_id', 'text', (column) => column.notNull())
    .addColumn('map_index', 'integer', (column) => column.notNull())
    .addColumn('key', 'text', (column) => column.notNull())
    .addColumn('value_json', 'text', (column) => column.notNull())
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .addColumn('expires_at', 'text')
    .addPrimaryKeyConstraint('task_state_store_pk', ['dag_id', 'run_id', 'task_id', 'map_index', 'key'])
    .addForeignKeyConstraint(
      'task_state_store_dag_run_fk',
      ['dag_id', 'run_id'],
      'dag_runs',
      ['dag_id', 'run_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('task_state_store_expiration_idx')
    .on('task_state_store')
    .column('expires_at')
    .execute();
}

async function dropTaskStateStore(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_state_store_expiration_idx').execute();
  await db.schema.dropTable('task_state_store').execute();
}

const taskStateStoreMigration: Migration = {
  up: addTaskStateStore,
  down: dropTaskStateStore,
};

async function addTaskLoopTrajectories(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('task_loop_trajectories')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('group_id', 'text', (column) => column.notNull())
    .addColumn('region_id', 'text', (column) => column.notNull())
    .addColumn('trajectory', 'integer', (column) => column.notNull())
    .addColumn('forked_from_region_id', 'text')
    .addColumn('resumes_from_index', 'integer')
    .addColumn('superseded_at', 'text')
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('task_loop_trajectories_pk', ['dag_id', 'run_id', 'group_id', 'region_id'])
    .addForeignKeyConstraint(
      'task_loop_trajectories_dag_run_fk',
      ['dag_id', 'run_id'],
      'dag_runs',
      ['dag_id', 'run_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('task_loop_trajectories_order_idx')
    .on('task_loop_trajectories')
    .columns(['dag_id', 'run_id', 'group_id', 'trajectory'])
    .execute();
}

async function dropTaskLoopTrajectories(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_loop_trajectories_order_idx').execute();
  await db.schema.dropTable('task_loop_trajectories').execute();
}

const taskLoopTrajectoriesMigration: Migration = {
  up: addTaskLoopTrajectories,
  down: dropTaskLoopTrajectories,
};

async function addDagRunIdentity(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('dag_runs').addColumn('id', 'integer').execute();
  if (db.getExecutor().adapter instanceof SqliteAdapter) {
    await sql`update dag_runs set id = rowid`.execute(db);
    await sql`create table dag_run_id_sequence (next_id integer not null)`.execute(db);
    await sql`insert into dag_run_id_sequence (next_id) select coalesce(max(id), 0) + 1 from dag_runs`.execute(db);
    await db.schema.createIndex('dag_runs_id_unique_idx').on('dag_runs').column('id').unique().execute();
    await sql`create trigger dag_runs_assign_id after insert on dag_runs
      begin
        update dag_runs
        set id = (select next_id from dag_run_id_sequence)
        where rowid = new.rowid and new.id is null;
        update dag_run_id_sequence
        set next_id = case when new.id is null then next_id + 1 else max(next_id, new.id + 1) end;
      end`.execute(db);
    return;
  }

  await sql`with numbered_runs as (
      select dag_id, run_id, row_number() over (order by queued_at, dag_id, run_id)::integer as id
      from dag_runs
    )
    update dag_runs as target
    set id = numbered_runs.id
    from numbered_runs
    where target.dag_id = numbered_runs.dag_id and target.run_id = numbered_runs.run_id`.execute(db);
  await sql`create sequence dag_runs_id_seq as integer owned by dag_runs.id`.execute(db);
  await sql`select setval('dag_runs_id_seq', coalesce((select max(id) + 1 from dag_runs), 1), false)`.execute(db);
  await sql`alter table dag_runs alter column id set default nextval('dag_runs_id_seq')`.execute(db);
  await sql`alter table dag_runs alter column id set not null`.execute(db);
  await db.schema.createIndex('dag_runs_id_unique_idx').on('dag_runs').column('id').unique().execute();
}

async function dropDagRunIdentity(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('dag_runs_id_unique_idx').execute();
  if (db.getExecutor().adapter instanceof SqliteAdapter) {
    await sql`drop trigger dag_runs_assign_id`.execute(db);
    await sql`drop table dag_run_id_sequence`.execute(db);
  }
  await db.schema.alterTable('dag_runs').dropColumn('id').execute();
}

const dagRunIdentityMigration: Migration = {
  up: addDagRunIdentity,
  down: dropDagRunIdentity,
};

async function addAssetConsumptionRunIndexes(db: Kysely<any>): Promise<void> {
  await db.schema
    .createIndex('asset_event_consumptions_dag_run_idx')
    .on('asset_event_consumptions')
    .columns(['dag_id', 'run_id'])
    .execute();
  await db.schema
    .createIndex('asset_partition_run_event_links_dag_run_idx')
    .on('asset_partition_run_event_links')
    .columns(['dag_id', 'run_id'])
    .execute();
}

async function dropAssetConsumptionRunIndexes(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('asset_partition_run_event_links_dag_run_idx').execute();
  await db.schema.dropIndex('asset_event_consumptions_dag_run_idx').execute();
}

const assetConsumptionRunIndexesMigration: Migration = {
  up: addAssetConsumptionRunIndexes,
  down: dropAssetConsumptionRunIndexes,
};

async function addDagRunVersionLinkage(db: Kysely<any>): Promise<void> {
  await db.schema
    .alterTable('dag_runs')
    .addColumn('created_dag_version_id', 'text', (column) =>
      column.references('dag_versions.id').onDelete('set null'),
    )
    .execute();
  await db.schema
    .alterTable('task_instances')
    .addColumn('dag_version_id', 'text', (column) =>
      column.references('dag_versions.id').onDelete('set null'),
    )
    .execute();
  await db.schema
    .alterTable('task_instance_attempts')
    .addColumn('dag_version_id', 'text', (column) =>
      column.references('dag_versions.id').onDelete('set null'),
    )
    .execute();
  await sql`update dag_runs
    set created_dag_version_id = (
      select dag_versions.id
      from dag_versions
      where dag_versions.dag_id = dag_runs.dag_id
        and (dag_versions.bundle_name = dag_runs.bundle_name
          or (dag_versions.bundle_name is null and dag_runs.bundle_name is null))
        and (dag_versions.bundle_version = dag_runs.bundle_version
          or (dag_versions.bundle_version is null and dag_runs.bundle_version is null))
        and dag_versions.created_at <= dag_runs.queued_at
      order by dag_versions.version_number desc
      limit 1
    )`.execute(db);
  await sql`update task_instances
    set dag_version_id = (
      select dag_runs.created_dag_version_id
      from dag_runs
      where dag_runs.dag_id = task_instances.dag_id
        and dag_runs.run_id = task_instances.run_id
    )`.execute(db);
  await sql`update task_instance_attempts
    set dag_version_id = (
      select dag_runs.created_dag_version_id
      from dag_runs
      where dag_runs.dag_id = task_instance_attempts.dag_id
        and dag_runs.run_id = task_instance_attempts.run_id
    )`.execute(db);
  await db.schema
    .createIndex('dag_runs_created_dag_version_idx')
    .on('dag_runs')
    .column('created_dag_version_id')
    .execute();
  await db.schema
    .createIndex('dag_versions_version_number_idx')
    .on('dag_versions')
    .column('version_number')
    .execute();
}

async function dropDagRunVersionLinkage(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('dag_versions_version_number_idx').execute();
  await db.schema.dropIndex('dag_runs_created_dag_version_idx').execute();
  await db.schema.alterTable('task_instance_attempts').dropColumn('dag_version_id').execute();
  await db.schema.alterTable('task_instances').dropColumn('dag_version_id').execute();
  await db.schema.alterTable('dag_runs').dropColumn('created_dag_version_id').execute();
}

const dagRunVersionLinkageMigration: Migration = {
  up: addDagRunVersionLinkage,
  down: dropDagRunVersionLinkage,
};

async function addTaskInstanceUpdatedAt(db: Kysely<any>): Promise<void> {
  await db.schema
    .alterTable('task_instances')
    .addColumn('updated_at', 'text', (column) => column.notNull().defaultTo('1970-01-01T00:00:00.000Z'))
    .execute();
  await sql`update task_instances
    set updated_at = coalesce(
      (select max(timestamp) from task_instance_events
        where task_instance_events.dag_id = task_instances.dag_id
          and task_instance_events.run_id = task_instances.run_id
          and task_instance_events.task_id = task_instances.task_id
          and task_instance_events.map_index = task_instances.map_index),
      end_date,
      start_date,
      (select queued_at from dag_runs
        where dag_runs.dag_id = task_instances.dag_id
          and dag_runs.run_id = task_instances.run_id),
      CAST(CURRENT_TIMESTAMP AS TEXT)
    )`.execute(db);
  await db.schema
    .createIndex('task_instances_updated_at_idx')
    .on('task_instances')
    .columns(['dag_id', 'run_id', 'updated_at'])
    .execute();
}

async function dropTaskInstanceUpdatedAt(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_instances_updated_at_idx').execute();
  await db.schema.alterTable('task_instances').dropColumn('updated_at').execute();
}

const taskInstanceUpdatedAtMigration: Migration = {
  up: addTaskInstanceUpdatedAt,
  down: dropTaskInstanceUpdatedAt,
};

async function addDagSchedulingState(db: Kysely<any>): Promise<void> {
  await db.schema
    .alterTable('dags')
    .addColumn('is_paused', 'integer', (column) => column.notNull().defaultTo(0))
    .execute();
  await db.schema
    .alterTable('dags')
    .addColumn('is_draining', 'integer', (column) => column.notNull().defaultTo(0))
    .execute();
  await db.schema
    .createIndex('dags_scheduling_state_idx')
    .on('dags')
    .columns(['is_paused', 'is_draining'])
    .execute();
}

async function dropDagSchedulingState(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('dags_scheduling_state_idx').execute();
  await db.schema.alterTable('dags').dropColumn('is_draining').execute();
  await db.schema.alterTable('dags').dropColumn('is_paused').execute();
}

const dagSchedulingStateMigration: Migration = {
  up: addDagSchedulingState,
  down: dropDagSchedulingState,
};

async function addDagFavorites(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('dag_favorites')
    .addColumn('user_id', 'text', (column) => column.notNull())
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('dag_favorites_pk', ['user_id', 'dag_id'])
    .addForeignKeyConstraint('dag_favorites_dag_fk', ['dag_id'], 'dags', ['dag_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
}

async function dropDagFavorites(db: Kysely<any>): Promise<void> {
  await db.schema.dropTable('dag_favorites').execute();
}

const dagFavoritesMigration: Migration = {
  up: addDagFavorites,
  down: dropDagFavorites,
};

async function addEventLogs(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('event_logs')
    .addColumn('event_log_id', 'integer', generatedPrimaryKey(db))
    .addColumn('dttm', 'text', (column) => column.notNull())
    .addColumn('task_instance_id', 'text')
    .addColumn('dag_id', 'text')
    .addColumn('task_id', 'text')
    .addColumn('run_id', 'text')
    .addColumn('map_index', 'integer')
    .addColumn('try_number', 'integer')
    .addColumn('region_id', 'text')
    .addColumn('region_index', 'integer')
    .addColumn('event', 'text', (column) => column.notNull())
    .addColumn('logical_date', 'text')
    .addColumn('owner', 'text')
    .addColumn('owner_display_name', 'text')
    .addColumn('extra', 'text')
    .addColumn('team_name', 'text')
    .execute();
  await db.schema.createIndex('event_logs_dttm_idx').on('event_logs').column('dttm').execute();
  await db.schema.createIndex('event_logs_event_idx').on('event_logs').column('event').execute();
  await db.schema
    .createIndex('event_logs_task_instance_idx')
    .on('event_logs')
    .columns(['dag_id', 'task_id', 'run_id', 'map_index', 'try_number'])
    .execute();
  await db.schema
    .createIndex('event_logs_task_instance_id_idx')
    .on('event_logs')
    .column('task_instance_id')
    .execute();
  await db.schema.createIndex('event_logs_team_name_idx').on('event_logs').column('team_name').execute();
}

async function dropEventLogs(db: Kysely<any>): Promise<void> {
  await db.schema.dropTable('event_logs').execute();
}

const eventLogsMigration: Migration = {
  up: addEventLogs,
  down: dropEventLogs,
};

async function addDagWarnings(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('dag_warning')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('warning_type', 'text', (column) => column.notNull())
    .addColumn('message', 'text', (column) => column.notNull())
    .addColumn('timestamp', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('dag_warning_pk', ['dag_id', 'warning_type'])
    .addForeignKeyConstraint('dag_warning_dag_fk', ['dag_id'], 'dags', ['dag_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema.createIndex('dag_warning_type_idx').on('dag_warning').column('warning_type').execute();
}

async function dropDagWarnings(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('dag_warning_type_idx').execute();
  await db.schema.dropTable('dag_warning').execute();
}

const dagWarningsMigration: Migration = {
  up: addDagWarnings,
  down: dropDagWarnings,
};

async function addTaskRetryPolicyState(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instances').addColumn('next_run_at', 'text').execute();
  await db.schema
    .alterTable('task_instances')
    .addColumn('reschedule_count', 'integer', (column) => column.notNull().defaultTo(0))
    .execute();
  await db.schema.alterTable('task_instances').addColumn('reschedule_started_at', 'text').execute();
  await db.schema.alterTable('task_instances').addColumn('retry_reason', 'text').execute();
  await db.schema
    .createIndex('task_instances_state_next_run_idx')
    .on('task_instances')
    .columns(['state', 'next_run_at'])
    .execute();
}

async function dropTaskRetryPolicyState(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('task_instances_state_next_run_idx').execute();
  await db.schema.alterTable('task_instances').dropColumn('retry_reason').execute();
  await db.schema.alterTable('task_instances').dropColumn('reschedule_started_at').execute();
  await db.schema.alterTable('task_instances').dropColumn('reschedule_count').execute();
  await db.schema.alterTable('task_instances').dropColumn('next_run_at').execute();
}

const taskRetryPolicyStateMigration: Migration = {
  up: addTaskRetryPolicyState,
  down: dropTaskRetryPolicyState,
};

async function addDagResultXComMetadata(db: Kysely<any>): Promise<void> {
  await db.schema
    .alterTable('xcoms')
    .addColumn('is_dag_result', 'integer', (column) => column.notNull().defaultTo(0))
    .execute();
}

async function dropDagResultXComMetadata(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('xcoms').dropColumn('is_dag_result').execute();
}

const dagResultXComMetadataMigration: Migration = {
  up: addDagResultXComMetadata,
  down: dropDagResultXComMetadata,
};

async function addAssetDagRunQueue(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('asset_dag_run_queue')
    .addColumn('target_dag_id', 'text', (column) => column.notNull())
    .addColumn('asset_event_id', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('asset_dag_run_queue_pk', ['target_dag_id', 'asset_event_id'])
    .addForeignKeyConstraint('asset_dag_run_queue_dag_fk', ['target_dag_id'], 'dags', ['dag_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .addForeignKeyConstraint('asset_dag_run_queue_event_fk', ['asset_event_id'], 'asset_events', ['event_id'], (constraint) =>
      constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('asset_dag_run_queue_event_idx')
    .on('asset_dag_run_queue')
    .column('asset_event_id')
    .execute();

  const directEvents = await db
    .selectFrom('asset_events as event')
    .innerJoin('asset_dag_consumers as consumer', 'consumer.asset_uri', 'event.asset_uri')
    .innerJoin('dags as dag', 'dag.dag_id', 'consumer.dag_id')
    .select([
      'consumer.dag_id as target_dag_id',
      'event.event_id as asset_event_id',
      'event.timestamp as created_at',
    ])
    .where(sql<boolean>`(dag.catchup <> 0 or event.timestamp >= consumer.registered_at)`)
    .where(sql<boolean>`not exists (
      select 1 from asset_event_consumptions as consumption
      where consumption.event_id = event.event_id
        and consumption.consumer_dag_id = consumer.dag_id
    )`)
    .where(sql<boolean>`not exists (
      select 1 from asset_partition_run_event_links as consumption
      where consumption.event_id = event.event_id
        and consumption.consumer_dag_id = consumer.dag_id
    )`)
    .where(sql<boolean>`not exists (
      select 1 from asset_partition_key_logs as key_log
      inner join asset_partition_dag_runs as partition_run
        on partition_run.id = key_log.partition_dag_run_id
      where key_log.event_id = event.event_id
        and partition_run.dag_id = consumer.dag_id
        and partition_run.created_dag_run_id is not null
    )`)
    .execute();
  const aliasEvents = await db
    .selectFrom('asset_events as event')
    .innerJoin('asset_alias_event_links as alias_link', 'alias_link.event_id', 'event.event_id')
    .innerJoin('asset_alias_dag_consumers as consumer', 'consumer.alias_name', 'alias_link.alias_name')
    .innerJoin('dags as dag', 'dag.dag_id', 'consumer.dag_id')
    .select([
      'consumer.dag_id as target_dag_id',
      'event.event_id as asset_event_id',
      'event.timestamp as created_at',
    ])
    .where(sql<boolean>`(dag.catchup <> 0 or event.timestamp >= consumer.registered_at)`)
    .where(sql<boolean>`not exists (
      select 1 from asset_event_consumptions as consumption
      where consumption.event_id = event.event_id
        and consumption.consumer_dag_id = consumer.dag_id
    )`)
    .where(sql<boolean>`not exists (
      select 1 from asset_partition_run_event_links as consumption
      where consumption.event_id = event.event_id
        and consumption.consumer_dag_id = consumer.dag_id
    )`)
    .where(sql<boolean>`not exists (
      select 1 from asset_partition_key_logs as key_log
      inner join asset_partition_dag_runs as partition_run
        on partition_run.id = key_log.partition_dag_run_id
      where key_log.event_id = event.event_id
        and partition_run.dag_id = consumer.dag_id
        and partition_run.created_dag_run_id is not null
    )`)
    .execute();
  const queueRows = [...directEvents, ...aliasEvents];
  for (let offset = 0; offset < queueRows.length; offset += 300) {
    await db
      .insertInto('asset_dag_run_queue')
      .values(queueRows.slice(offset, offset + 300))
      .onConflict((conflict) => conflict.columns(['target_dag_id', 'asset_event_id']).doNothing())
      .execute();
  }
}

async function dropAssetDagRunQueue(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('asset_dag_run_queue_event_idx').execute();
  await db.schema.dropTable('asset_dag_run_queue').execute();
}

const assetDagRunQueueMigration: Migration = {
  up: addAssetDagRunQueue,
  down: dropAssetDagRunQueue,
};

async function addAssetStateStore(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('asset_state_store')
    .addColumn('asset_id', 'integer', (column) => column.notNull())
    .addColumn('key', 'text', (column) => column.notNull())
    .addColumn('value_json', 'text', (column) => column.notNull())
    .addColumn('updated_at', 'text', (column) => column.notNull())
    .addColumn('last_updated_by_kind', 'text')
    .addColumn('last_updated_by_dag_id', 'text')
    .addColumn('last_updated_by_run_id', 'text')
    .addColumn('last_updated_by_task_id', 'text')
    .addColumn('last_updated_by_map_index', 'integer')
    .addColumn('last_updated_by_task_instance_id', 'text')
    .addColumn('last_updated_by_region_id', 'text')
    .addColumn('last_updated_by_region_index', 'integer')
    .addColumn('last_updated_by_try_number', 'integer')
    .addPrimaryKeyConstraint('asset_state_store_pk', ['asset_id', 'key'])
    .addForeignKeyConstraint(
      'asset_state_store_asset_fk',
      ['asset_id'],
      'asset_api_ids',
      ['asset_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
}

async function dropAssetStateStore(db: Kysely<any>): Promise<void> {
  await db.schema.dropTable('asset_state_store').execute();
}

const assetStateStoreMigration: Migration = {
  up: addAssetStateStore,
  down: dropAssetStateStore,
};

async function addTaskInstanceStateStoreIdentity(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('task_instance_asset_state_ids')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('task_id', 'text', (column) => column.notNull())
    .addColumn('map_index', 'integer', (column) => column.notNull())
    .addColumn('task_instance_id', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('task_instance_asset_state_ids_pk', ['dag_id', 'run_id', 'task_id', 'map_index'])
    .addUniqueConstraint('task_instance_asset_state_ids_uuid_key', ['task_instance_id'])
    .addForeignKeyConstraint(
      'task_instance_asset_state_ids_task_instance_fk',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      'task_instances',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
}

async function dropTaskInstanceStateStoreIdentity(db: Kysely<any>): Promise<void> {
  await db.schema.dropTable('task_instance_asset_state_ids').execute();
}

const taskInstanceStateStoreIdentityMigration: Migration = {
  up: addTaskInstanceStateStoreIdentity,
  down: dropTaskInstanceStateStoreIdentity,
};

async function addHITLDetails(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('hitl_details')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('task_id', 'text', (column) => column.notNull())
    .addColumn('map_index', 'integer', (column) => column.notNull())
    .addColumn('region_id', 'text')
    .addColumn('region_index', 'integer')
    .addColumn('try_number', 'integer', (column) => column.notNull())
    .addColumn('request_index', 'integer', (column) => column.notNull())
    .addColumn('subject', 'text', (column) => column.notNull())
    .addColumn('options_json', 'text', (column) => column.notNull())
    .addColumn('body', 'text')
    .addColumn('defaults_json', 'text')
    .addColumn('multiple', 'integer', (column) => column.notNull())
    .addColumn('params_json', 'text', (column) => column.notNull())
    .addColumn('assigned_users_json', 'text', (column) => column.notNull())
    .addColumn('created_at', 'text', (column) => column.notNull())
    .addColumn('responded_at', 'text')
    .addColumn('responded_by_json', 'text')
    .addColumn('chosen_options_json', 'text')
    .addColumn('params_input_json', 'text', (column) => column.notNull())
    .addColumn('timed_out', 'integer', (column) => column.notNull())
    .addPrimaryKeyConstraint('hitl_details_pk', [
      'dag_id', 'run_id', 'task_id', 'map_index', 'try_number', 'request_index',
    ])
    .addForeignKeyConstraint(
      'hitl_details_task_instance_fk',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      'task_instances',
      ['dag_id', 'run_id', 'task_id', 'map_index'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('hitl_details_run_created_idx')
    .on('hitl_details')
    .columns(['dag_id', 'run_id', 'created_at'])
    .execute();
  await db.schema
    .createIndex('hitl_details_region_run_created_idx')
    .on('hitl_details')
    .columns(['dag_id', 'run_id', 'region_id', 'region_index', 'created_at'])
    .execute();
}

async function dropHITLDetails(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('hitl_details_region_run_created_idx').execute();
  await db.schema.dropIndex('hitl_details_run_created_idx').execute();
  await db.schema.dropTable('hitl_details').execute();
}

const hitlDetailsMigration: Migration = {
  up: addHITLDetails,
  down: dropHITLDetails,
};

async function addDagRunDeadlines(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('dag_run_deadline_plans')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('planned_at', 'text', (column) => column.notNull())
    .addPrimaryKeyConstraint('dag_run_deadline_plans_pk', ['dag_id', 'run_id'])
    .addForeignKeyConstraint(
      'dag_run_deadline_plans_run_fk',
      ['dag_id', 'run_id'],
      'dag_runs',
      ['dag_id', 'run_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createTable('dag_run_deadlines')
    .addColumn('dag_id', 'text', (column) => column.notNull())
    .addColumn('run_id', 'text', (column) => column.notNull())
    .addColumn('deadline_name', 'text', (column) => column.notNull())
    .addColumn('reference_json', 'text', (column) => column.notNull())
    .addColumn('interval_ms', 'text', (column) => column.notNull())
    .addColumn('callback_kind', 'text', (column) => column.notNull())
    .addColumn('queue', 'text')
    .addColumn('deadline_at', 'text')
    .addColumn('next_attempt_at', 'text')
    .addColumn('state', 'text', (column) => column.notNull())
    .addColumn('attempts', 'integer', (column) => column.notNull())
    .addColumn('lease_owner', 'text')
    .addColumn('lease_expires_at', 'text')
    .addColumn('last_error_json', 'text')
    .addColumn('completed_at', 'text')
    .addPrimaryKeyConstraint('dag_run_deadlines_pk', ['dag_id', 'run_id', 'deadline_name'])
    .addForeignKeyConstraint(
      'dag_run_deadlines_run_fk',
      ['dag_id', 'run_id'],
      'dag_runs',
      ['dag_id', 'run_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db.schema
    .createIndex('dag_run_deadlines_due_idx')
    .on('dag_run_deadlines')
    .columns(['callback_kind', 'state', 'next_attempt_at'])
    .execute();
  await db.schema
    .createIndex('dag_run_deadlines_lease_idx')
    .on('dag_run_deadlines')
    .columns(['state', 'lease_expires_at'])
    .execute();
}

async function dropDagRunDeadlines(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('dag_run_deadlines_lease_idx').execute();
  await db.schema.dropIndex('dag_run_deadlines_due_idx').execute();
  await db.schema.dropTable('dag_run_deadlines').execute();
  await db.schema.dropTable('dag_run_deadline_plans').execute();
}

const dagRunDeadlinesMigration: Migration = {
  up: addDagRunDeadlines,
  down: dropDagRunDeadlines,
};

async function addRenderedMapIndex(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instances').addColumn('rendered_map_index', 'text').execute();
  await db.schema.alterTable('task_instance_attempts').addColumn('rendered_map_index', 'text').execute();
}

async function dropRenderedMapIndex(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instance_attempts').dropColumn('rendered_map_index').execute();
  await db.schema.alterTable('task_instances').dropColumn('rendered_map_index').execute();
}

const renderedMapIndexMigration: Migration = {
  up: addRenderedMapIndex,
  down: dropRenderedMapIndex,
};

async function addTaskInstanceTiming(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instances').addColumn('queued_when', 'text').execute();
  await db.schema.alterTable('task_instances').addColumn('scheduled_when', 'text').execute();
  await db.schema.alterTable('task_instance_attempts').addColumn('queued_when', 'text').execute();
  await db.schema.alterTable('task_instance_attempts').addColumn('scheduled_when', 'text').execute();
}

async function dropTaskInstanceTiming(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instance_attempts').dropColumn('scheduled_when').execute();
  await db.schema.alterTable('task_instance_attempts').dropColumn('queued_when').execute();
  await db.schema.alterTable('task_instances').dropColumn('scheduled_when').execute();
  await db.schema.alterTable('task_instances').dropColumn('queued_when').execute();
}

const taskInstanceTimingMigration: Migration = {
  up: addTaskInstanceTiming,
  down: dropTaskInstanceTiming,
};

async function addTaskInstanceExecutionMetadata(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instances').addColumn('hostname', 'text').execute();
  await db.schema.alterTable('task_instances').addColumn('unixname', 'text').execute();
  await db.schema.alterTable('task_instances').addColumn('pid', 'integer').execute();
  await db.schema.alterTable('task_instance_attempts').addColumn('hostname', 'text').execute();
  await db.schema.alterTable('task_instance_attempts').addColumn('unixname', 'text').execute();
  await db.schema.alterTable('task_instance_attempts').addColumn('pid', 'integer').execute();
}

async function dropTaskInstanceExecutionMetadata(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instance_attempts').dropColumn('pid').execute();
  await db.schema.alterTable('task_instance_attempts').dropColumn('unixname').execute();
  await db.schema.alterTable('task_instance_attempts').dropColumn('hostname').execute();
  await db.schema.alterTable('task_instances').dropColumn('pid').execute();
  await db.schema.alterTable('task_instances').dropColumn('unixname').execute();
  await db.schema.alterTable('task_instances').dropColumn('hostname').execute();
}

const taskInstanceExecutionMetadataMigration: Migration = {
  up: addTaskInstanceExecutionMetadata,
  down: dropTaskInstanceExecutionMetadata,
};

async function addTaskInstanceTriggerMetadata(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('task_trigger_api_ids')
    .addColumn('api_id', 'integer', generatedPrimaryKey(db))
    .addColumn('trigger_id', 'text', (column) => column.notNull().unique())
    .addForeignKeyConstraint(
      'task_trigger_api_ids_trigger_fk',
      ['trigger_id'],
      'task_triggers',
      ['trigger_id'],
      (constraint) => constraint.onDelete('cascade'),
    )
    .execute();
  await db
    .insertInto('task_trigger_api_ids')
    .columns(['trigger_id'])
    .expression((expression) => expression.selectFrom('task_triggers').select('trigger_id'))
    .execute();
  await db.schema.alterTable('task_instances').addColumn('trigger_api_id', 'integer').execute();
  await db.schema.alterTable('task_instances').addColumn('trigger_type', 'text').execute();
  await db.schema.alterTable('task_instances').addColumn('trigger_created_at', 'text').execute();
  await db.schema.alterTable('task_instances').addColumn('triggerer_instance_id', 'text').execute();

  const deferredInstances = await db
    .selectFrom('task_instances')
    .select(['dag_id', 'run_id', 'task_id', 'map_index'])
    .where('state', '=', 'deferred')
    .execute();
  for (const instance of deferredInstances) {
    const trigger = await db
      .selectFrom('task_triggers')
      .innerJoin('task_trigger_api_ids', 'task_trigger_api_ids.trigger_id', 'task_triggers.trigger_id')
      .select([
        'task_trigger_api_ids.api_id as api_id',
        'task_triggers.trigger_type as trigger_type',
        'task_triggers.created_at as created_at',
        'task_triggers.lease_owner as lease_owner',
      ])
      .where('task_triggers.dag_id', '=', instance.dag_id)
      .where('task_triggers.run_id', '=', instance.run_id)
      .where('task_triggers.task_id', '=', instance.task_id)
      .where('task_triggers.map_index', '=', instance.map_index)
      .where('task_triggers.state', '!=', 'consumed')
      .orderBy('task_triggers.created_at', 'desc')
      .executeTakeFirst();
    if (trigger === undefined) {
      continue;
    }
    await db
      .updateTable('task_instances')
      .set({
        trigger_api_id: trigger.api_id,
        trigger_type: trigger.trigger_type,
        trigger_created_at: trigger.created_at,
        triggerer_instance_id: trigger.lease_owner,
      })
      .where('dag_id', '=', instance.dag_id)
      .where('run_id', '=', instance.run_id)
      .where('task_id', '=', instance.task_id)
      .where('map_index', '=', instance.map_index)
      .execute();
  }
}

async function dropTaskInstanceTriggerMetadata(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('task_instances').dropColumn('triggerer_instance_id').execute();
  await db.schema.alterTable('task_instances').dropColumn('trigger_created_at').execute();
  await db.schema.alterTable('task_instances').dropColumn('trigger_type').execute();
  await db.schema.alterTable('task_instances').dropColumn('trigger_api_id').execute();
  await db.schema.dropTable('task_trigger_api_ids').execute();
}

const taskInstanceTriggerMetadataMigration: Migration = {
  up: addTaskInstanceTriggerMetadata,
  down: dropTaskInstanceTriggerMetadata,
};

const taskInstanceConcurrencyIndexMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createIndex('task_instances_dag_state_task_idx')
      .on('task_instances').columns(['dag_id', 'state', 'task_id']).execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropIndex('task_instances_dag_state_task_idx').execute();
  },
};

const taskSlotClaimsMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createTable('task_slot_lock')
      .addColumn('id', 'integer', (column) => column.primaryKey()).execute();
    await db.insertInto('task_slot_lock').values({ id: 1 }).execute();
    await db.schema.createTable('task_slot_claims')
      .addColumn('token', 'text', (column) => column.primaryKey())
      .addColumn('dag_id', 'text', (column) => column.notNull())
      .addColumn('run_id', 'text', (column) => column.notNull())
      .addColumn('task_id', 'text', (column) => column.notNull())
      .addColumn('map_index', 'integer', (column) => column.notNull())
      .addColumn('pool_name', 'text', (column) => column.notNull())
      .addColumn('pool_slots', 'integer', (column) => column.notNull())
      .addColumn('expires_at', 'text', (column) => column.notNull())
      .addUniqueConstraint('task_slot_claim_identity', ['dag_id', 'run_id', 'task_id', 'map_index'])
      .addForeignKeyConstraint(
        'task_slot_claim_instance_fk', ['dag_id', 'run_id', 'task_id', 'map_index'],
        'task_instances', ['dag_id', 'run_id', 'task_id', 'map_index'],
        (constraint) => constraint.onDelete('cascade'),
      )
      .execute();
    await db.schema.createIndex('task_slot_claim_expiry_idx').on('task_slot_claims').column('expires_at').execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropTable('task_slot_claims').execute();
    await db.schema.dropTable('task_slot_lock').execute();
  },
};

const dagRunExecutionLeasesMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createTable('dag_run_execution_leases')
      .addColumn('dag_id', 'text', (column) => column.notNull())
      .addColumn('run_id', 'text', (column) => column.notNull())
      .addColumn('token', 'text', (column) => column.notNull())
      .addColumn('expires_at', 'text', (column) => column.notNull())
      .addPrimaryKeyConstraint('dag_run_execution_leases_pk', ['dag_id', 'run_id'])
      .addForeignKeyConstraint('dag_run_execution_leases_run_fk', ['dag_id', 'run_id'],
        'dag_runs', ['dag_id', 'run_id'], (constraint) => constraint.onDelete('cascade'))
      .execute();
    await db.schema.createIndex('dag_run_execution_leases_expiry_idx')
      .on('dag_run_execution_leases').column('expires_at').execute();
    await db.insertInto('dag_run_execution_leases')
      .columns(['dag_id', 'run_id', 'token', 'expires_at'])
      .expression((eb) => eb.selectFrom('dag_runs')
        .select(['dag_id', 'run_id'])
        .select([sql<string>`'legacy'`.as('token'), sql<string>`'1970-01-01T00:00:00.000Z'`.as('expires_at')])
        .where('state', '=', 'running'))
      .execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropTable('dag_run_execution_leases').execute();
  },
};

const taskTriggerTimeoutErrorMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('task_triggers').addColumn('timeout_error_json', 'text').execute();
    await db.schema.createIndex('task_triggers_state_timeout_idx')
      .on('task_triggers').columns(['state', 'timeout_at']).execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropIndex('task_triggers_state_timeout_idx').execute();
    await db.schema.alterTable('task_triggers').dropColumn('timeout_error_json').execute();
  },
};

const dagRunHistoryIndexMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createIndex('dag_runs_dag_run_after_id_idx')
      .on('dag_runs').columns(['dag_id', 'run_after', 'id']).execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropIndex('dag_runs_dag_run_after_id_idx').execute();
  },
};

const taskLoopHistoryMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('task_instances')
      .addColumn('is_current', 'integer', (column) => column.notNull().defaultTo(1)).execute();
  },
  async down(db: Kysely<any>) {
    for (const table of ['task_state_store', 'task_workloads']) {
      await sql`delete from ${sql.table(table)} where exists (
        select 1 from task_instances as ti
        where ti.dag_id = ${sql.ref(table + '.dag_id')} and ti.run_id = ${sql.ref(table + '.run_id')}
          and ti.task_id = ${sql.ref(table + '.task_id')} and ti.map_index = ${sql.ref(table + '.map_index')}
          and ti.is_current = 0
      )`.execute(db);
    }
    await db.deleteFrom('task_instances').where('is_current', '=', 0).execute();
    await db.schema.alterTable('task_instances').dropColumn('is_current').execute();
  },
};

const dagRunLogicalDateIndexMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createIndex('dag_runs_dag_logical_date_id_idx')
      .on('dag_runs').columns(['dag_id', 'logical_date', 'id']).execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropIndex('dag_runs_dag_logical_date_id_idx').execute();
  },
};

const taskTriggerLogsMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createTable('task_trigger_logs')
      .addColumn('log_id', 'integer', generatedPrimaryKey(db))
      .addColumn('trigger_id', 'text', (column) => column.notNull())
      .addColumn('event', 'text', (column) => column.notNull())
      .addColumn('message', 'text')
      .addColumn('created_at', 'text', (column) => column.notNull())
      .addForeignKeyConstraint('task_trigger_logs_trigger_fk', ['trigger_id'], 'task_triggers', ['trigger_id'],
        (constraint) => constraint.onDelete('cascade')).execute();
    await db.schema.createIndex('task_trigger_logs_trigger_id_idx')
      .on('task_trigger_logs').columns(['trigger_id', 'log_id']).execute();
    await db.insertInto('task_trigger_logs').columns(['trigger_id', 'event', 'created_at'])
      .expression((expression) => expression.selectFrom('task_triggers')
        .select(['trigger_id', sql<string>`'created'`.as('event'), 'created_at'])).execute();
    const triggers = await db.selectFrom('task_triggers as t')
      .innerJoin('task_trigger_api_ids as a', 'a.trigger_id', 't.trigger_id')
      .innerJoin('task_instances as i', (join) => join.onRef('i.dag_id', '=', 't.dag_id')
        .onRef('i.run_id', '=', 't.run_id').onRef('i.task_id', '=', 't.task_id').onRef('i.map_index', '=', 't.map_index'))
      .select(['a.api_id', 't.dag_id', 't.run_id', 't.task_id', 't.map_index', 't.trigger_type', 't.created_at', 't.lease_owner'])
      .where('i.state', '=', 'deferred').where('i.is_current', '=', 1).where('i.trigger_api_id', 'is', null)
      .where('t.state', '!=', 'consumed').orderBy('t.created_at', 'desc').orderBy('a.api_id', 'desc').execute();
    for (const trigger of triggers) {
      await db.updateTable('task_instances').set({ trigger_api_id: trigger.api_id, trigger_type: trigger.trigger_type,
        trigger_created_at: trigger.created_at, triggerer_instance_id: trigger.lease_owner })
        .where('dag_id', '=', trigger.dag_id).where('run_id', '=', trigger.run_id)
        .where('task_id', '=', trigger.task_id).where('map_index', '=', trigger.map_index)
        .where('is_current', '=', 1).where('trigger_api_id', 'is', null).execute();
    }
  },
  async down(db: Kysely<any>) {
    await db.schema.dropTable('task_trigger_logs').execute();
  },
};

async function syncIdentity(db: Kysely<any>, table: 'trigger_api_ids' | 'task_trigger_api_ids') {
  if (db.getExecutor().adapter instanceof SqliteAdapter) return;
  await sql`select setval(pg_get_serial_sequence(${table}, 'api_id'), coalesce(max(api_id), 1),
    max(api_id) is not null) from ${sql.table(table)}`.execute(db);
}

const sharedTriggerIdsMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createTable('trigger_api_ids')
      .addColumn('api_id', 'integer', generatedPrimaryKey(db))
      .addColumn('task_trigger_id', 'text', (column) => column.unique().references('task_triggers.trigger_id').onDelete('cascade'))
      .addColumn('asset_watcher_id', 'text', (column) => column.unique().references('asset_watchers.watcher_id').onDelete('cascade'))
      .execute();
    await db.insertInto('trigger_api_ids').columns(['api_id', 'task_trigger_id'])
      .expression((query) => query.selectFrom('task_trigger_api_ids').select(['api_id', 'trigger_id'])).execute();
    await syncIdentity(db, 'trigger_api_ids');
    await db.insertInto('trigger_api_ids').columns(['asset_watcher_id'])
      .expression((query) => query.selectFrom('asset_watchers').select('watcher_id')).execute();
    await db.schema.createTable('asset_watcher_trigger_logs')
      .addColumn('log_id', 'integer', generatedPrimaryKey(db))
      .addColumn('watcher_id', 'text', (column) => column.notNull().references('asset_watchers.watcher_id').onDelete('cascade'))
      .addColumn('event', 'text', (column) => column.notNull())
      .addColumn('message', 'text')
      .addColumn('created_at', 'text', (column) => column.notNull()).execute();
    await db.schema.createIndex('asset_watcher_trigger_logs_watcher_idx')
      .on('asset_watcher_trigger_logs').columns(['watcher_id', 'log_id']).execute();
    await db.insertInto('asset_watcher_trigger_logs').columns(['watcher_id', 'event', 'created_at'])
      .expression((query) => query.selectFrom('asset_watchers')
        .select(['watcher_id', sql<string>`'created'`.as('event'), 'created_at'])).execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropTable('asset_watcher_trigger_logs').execute();
    await db.schema.dropTable('trigger_api_ids').execute();
    await syncIdentity(db, 'task_trigger_api_ids');
  },
};

const deadlineCallbackTriggersMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createTable('deadline_callback_triggers')
      .addColumn('callback_id', 'text', (column) => column.primaryKey())
      .addColumn('dag_id', 'text', (column) => column.notNull())
      .addColumn('run_id', 'text', (column) => column.notNull())
      .addColumn('deadline_name', 'text', (column) => column.notNull())
      .addColumn('created_at', 'text', (column) => column.notNull())
      .addUniqueConstraint('deadline_callback_trigger_identity', ['dag_id', 'run_id', 'deadline_name'])
      .addForeignKeyConstraint('deadline_callback_trigger_deadline_fk', ['dag_id', 'run_id', 'deadline_name'],
        'dag_run_deadlines', ['dag_id', 'run_id', 'deadline_name'], (constraint) => constraint.onDelete('cascade')).execute();
    await db.schema.alterTable('trigger_api_ids')
      .addColumn('callback_id', 'text', (column) => column.references('deadline_callback_triggers.callback_id').onDelete('cascade')).execute();
    await db.schema.createIndex('trigger_api_ids_callback_idx').unique().on('trigger_api_ids').column('callback_id').execute();
    await db.schema.createTable('deadline_callback_trigger_logs')
      .addColumn('log_id', 'integer', generatedPrimaryKey(db))
      .addColumn('callback_id', 'text', (column) => column.notNull().references('deadline_callback_triggers.callback_id').onDelete('cascade'))
      .addColumn('event', 'text', (column) => column.notNull())
      .addColumn('message', 'text').addColumn('created_at', 'text', (column) => column.notNull()).execute();
    await db.schema.createIndex('deadline_callback_trigger_logs_idx')
      .on('deadline_callback_trigger_logs').columns(['callback_id', 'log_id']).execute();
    const existing = await db.selectFrom('dag_run_deadlines').select(['dag_id', 'run_id', 'deadline_name'])
      .where('callback_kind', '=', 'async').where('attempts', '>', 0).where('state', 'in', ['pending', 'running']).execute();
    const now = new Date().toISOString();
    for (const row of existing) {
      const id = randomUUID();
      await db.insertInto('deadline_callback_triggers').values({ ...row, callback_id: id, created_at: now }).execute();
      await db.insertInto('trigger_api_ids').values({ callback_id: id }).execute();
      await db.insertInto('deadline_callback_trigger_logs').values({ callback_id: id, event: 'created', created_at: now }).execute();
    }
  },
  async down(db: Kysely<any>) {
    await db.schema.dropTable('deadline_callback_trigger_logs').execute();
    await db.schema.dropIndex('trigger_api_ids_callback_idx').execute();
    await db.schema.alterTable('trigger_api_ids').dropColumn('callback_id').execute();
    await db.schema.dropTable('deadline_callback_triggers').execute();
  },
};

const triggererInstanceReferencesMigration: Migration = {
  async up(db: Kysely<any>) {
    for (const table of ['task_triggers', 'asset_watchers', 'dag_run_deadlines']) {
      await db.schema.alterTable(table).addColumn('triggerer_instance_id', 'text').execute();
    }
  },
  async down(db: Kysely<any>) {
    for (const table of ['task_triggers', 'asset_watchers', 'dag_run_deadlines']) {
      await db.schema.alterTable(table).dropColumn('triggerer_instance_id').execute();
    }
  },
};

const assetEventSourceTaskInstanceMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('asset_events').addColumn('source_task_instance_id', 'text').execute();
    await db.schema.createIndex('asset_events_source_task_instance_idx')
      .on('asset_events').column('source_task_instance_id').execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropIndex('asset_events_source_task_instance_idx').execute();
    await db.schema.alterTable('asset_events').dropColumn('source_task_instance_id').execute();
  },
};

const renderedTaskFieldsMigration: Migration = {
  async up(db: Kysely<any>) {
    for (const table of ['task_instances', 'task_instance_attempts']) {
      await db.schema.alterTable(table).addColumn('rendered_fields_json', 'text').execute();
    }
  },
  async down(db: Kysely<any>) {
    for (const table of ['task_instances', 'task_instance_attempts']) {
      await db.schema.alterTable(table).dropColumn('rendered_fields_json').execute();
    }
  },
};

const timeScheduleCursorMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('dags').addColumn('time_schedule_cursor_at', 'text').execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.alterTable('dags').dropColumn('time_schedule_cursor_at').execute();
  },
};

const nextRunInfoMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('dags').addColumn('next_run_info_json', 'text').execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.alterTable('dags').dropColumn('next_run_info_json').execute();
  },
};

const partitionBackfillSlotsMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('backfill_run_slots').alterColumn('logical_date', (column) => column.dropNotNull()).execute();
    await db.schema.alterTable('backfill_run_slots').addColumn('partition_key', 'text').execute();
    await db.schema.alterTable('backfill_run_slots').addColumn('partition_date', 'text').execute();
    await sql`update backfill_run_slots set
      partition_key = (select dag_runs.partition_key from dag_runs
        where dag_runs.dag_id = backfill_run_slots.dag_id and dag_runs.run_id = backfill_run_slots.run_id),
      partition_date = (select dag_runs.partition_date from dag_runs
        where dag_runs.dag_id = backfill_run_slots.dag_id and dag_runs.run_id = backfill_run_slots.run_id)`.execute(db);
    await sql`create index dag_runs_partition_cursor_idx on dag_runs
      (dag_id, run_type, (coalesce(partition_date, run_after)), id)`.execute(db);
  },
  async down(db: Kysely<any>) {
    await db.schema.dropIndex('dag_runs_partition_cursor_idx').execute();
    await sql`update backfill_run_slots set logical_date = coalesce(logical_date, partition_date,
      (select backfills.from_date from backfills where backfills.id = backfill_run_slots.backfill_id))
      where logical_date is null`.execute(db);
    await db.schema.alterTable('backfill_run_slots').dropColumn('partition_date').execute();
    await db.schema.alterTable('backfill_run_slots').dropColumn('partition_key').execute();
    await db.schema.alterTable('backfill_run_slots').alterColumn('logical_date', (column) => column.setNotNull()).execute();
  },
};

const partitionBatchLookupIndexMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createIndex('asset_partition_dag_runs_partition_pending_idx')
      .on('asset_partition_dag_runs').columns(['dag_id', 'partition_key', 'created_dag_run_id']).execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropIndex('asset_partition_dag_runs_partition_pending_idx').execute();
  },
};

const partitionRollupFingerprintMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('asset_partition_dag_runs').addColumn('rollup_fingerprint', 'text').execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.alterTable('asset_partition_dag_runs').dropColumn('rollup_fingerprint').execute();
  },
};

const assetDagReferencesMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createTable('asset_dag_references')
      .addColumn('dag_id', 'text', (column) => column.notNull())
      .addColumn('asset_id', 'integer', (column) => column.notNull())
      .addColumn('reference_kind', 'text', (column) => column.notNull())
      .addColumn('task_id', 'text', (column) => column.notNull())
      .addColumn('team_name', 'text')
      .addColumn('created_at', 'text', (column) => column.notNull())
      .addColumn('updated_at', 'text', (column) => column.notNull())
      .addPrimaryKeyConstraint('asset_dag_references_pk', ['dag_id', 'asset_id', 'reference_kind', 'task_id'])
      .addForeignKeyConstraint('asset_dag_references_dag_fk', ['dag_id'], 'dags', ['dag_id'],
        (constraint) => constraint.onDelete('cascade'))
      .addForeignKeyConstraint('asset_dag_references_asset_fk', ['asset_id'], 'asset_api_ids', ['asset_id'],
        (constraint) => constraint.onDelete('cascade'))
      .execute();
    await db.schema.createIndex('asset_dag_references_asset_dag_idx')
      .on('asset_dag_references').columns(['asset_id', 'dag_id', 'reference_kind']).execute();

    const assets: { asset_uri: string; asset_id: number }[] = await db
      .selectFrom('asset_api_ids').select(['asset_uri', 'asset_id']).execute();
    const assetIds = new Map(assets.map((asset) => [asset.asset_uri, asset.asset_id]));
    let after: string | undefined;
    for (;;) {
      let query = db.selectFrom('dags').select(['dag_id', 'definition_json', 'updated_at'])
        .orderBy('dag_id').limit(250);
      if (after !== undefined) query = query.where('dag_id', '>', after);
      const dags: { dag_id: string; definition_json: string; updated_at: string }[] = await query.execute();
      for (const dag of dags) {
        const definition = (JSON.parse(dag.definition_json) as { value: DAGDefinition }).value;
        const rows = collectAssetDagReferences(definition)
          .filter((reference) => assetIds.has(reference.assetUri))
          .map((reference) => ({
            dag_id: dag.dag_id,
            asset_id: assetIds.get(reference.assetUri)!,
            reference_kind: reference.kind,
            task_id: reference.taskId,
            team_name: definition.teamName ?? null,
            created_at: dag.updated_at,
            updated_at: dag.updated_at,
          }));
        for (let offset = 0; offset < rows.length; offset += 100) {
          await db.insertInto('asset_dag_references').values(rows.slice(offset, offset + 100)).execute();
        }
      }
      if (dags.length < 250) break;
      after = dags[dags.length - 1]!.dag_id;
    }
  },
  async down(db: Kysely<any>) {
    await db.schema.dropTable('asset_dag_references').execute();
  },
};

const assetEventSourceIdentityMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('asset_events').addColumn('source_identity', 'text').execute();
    await db.schema.createIndex('asset_events_source_identity_idx').unique()
      .on('asset_events').column('source_identity').execute();
    let after: string | undefined;
    for (;;) {
      let query = db.selectFrom('asset_events')
        .select([
          'event_id', 'asset_uri', 'source_dag_id', 'source_run_id', 'source_task_id',
          'source_map_index', 'partition_key', 'extra_json',
        ])
        .where('source_dag_id', 'is not', null).orderBy('event_id').limit(250);
      if (after !== undefined) query = query.where('event_id', '>', after);
      const events: {
        event_id: string; asset_uri: string; source_dag_id: string | null; source_run_id: string | null;
        source_task_id: string | null; source_map_index: number | null; partition_key: string | null; extra_json: string;
      }[] = await query.execute();
      const identities = new Map<string, string>();
      for (const event of events) {
        const identity = assetEventSourceIdentity({
          assetUri: event.asset_uri, dagId: event.source_dag_id, runId: event.source_run_id,
          taskId: event.source_task_id, mapIndex: event.source_map_index,
          partitionKey: event.partition_key, extraJson: event.extra_json,
        });
        if (identity !== null && !identities.has(identity)) identities.set(identity, event.event_id);
      }
      if (identities.size > 0) {
        const existing: { source_identity: string }[] = await db.selectFrom('asset_events')
          .select('source_identity').where('source_identity', 'in', [...identities.keys()]).execute();
        for (const row of existing) identities.delete(row.source_identity);
      }
      if (identities.size > 0) {
        const cases = [...identities].map(([identity, eventId]) => sql`when ${eventId} then ${identity}`);
        await db.updateTable('asset_events').set({
          source_identity: sql<string>`case event_id ${sql.join(cases, sql` `)} else source_identity end`,
        }).where('event_id', 'in', [...identities.values()]).execute();
      }
      if (events.length < 250) break;
      after = events[events.length - 1]!.event_id;
    }
  },
  async down(db: Kysely<any>) {
    const rows: { source_task_id: string }[] = await db.selectFrom('asset_events')
      .select('source_task_id').where('source_task_id', 'like', '%\u001f%').execute();
    if (rows.some((row) => decodeStoredTaskId(row.source_task_id).regionId !== null)) {
      throw new Error('Asset events with loop regions must be archived before this migration can be rolled back.');
    }
    await db.schema.dropIndex('asset_events_source_identity_idx').execute();
    await db.schema.alterTable('asset_events').dropColumn('source_identity').execute();
  },
};

async function migrateAliasedAssetEventIdentities(db: Kysely<any>, alias: boolean): Promise<void> {
  let after: string | undefined;
  for (;;) {
    let query = db.selectFrom('asset_events as event')
      .innerJoin('asset_alias_event_links as link', 'link.event_id', 'event.event_id')
      .select([
        'event.event_id', 'event.asset_uri', 'event.source_dag_id', 'event.source_run_id',
        'event.source_task_id', 'event.source_map_index', 'event.partition_key', 'event.extra_json',
      ])
      .where('event.source_dag_id', 'is not', null)
      .distinct().orderBy('event.event_id').limit(250);
    if (after !== undefined) query = query.where('event.event_id', '>', after);
    const events: {
      event_id: string; asset_uri: string; source_dag_id: string | null; source_run_id: string | null;
      source_task_id: string | null; source_map_index: number | null; partition_key: string | null; extra_json: string;
    }[] = await query.execute();
    const identities = new Map<string, string>();
    for (const event of events) {
      const identity = assetEventSourceIdentity({
        assetUri: event.asset_uri, dagId: event.source_dag_id, runId: event.source_run_id,
        taskId: event.source_task_id, mapIndex: event.source_map_index,
        partitionKey: event.partition_key, extraJson: event.extra_json, alias,
      });
      if (identity !== null) identities.set(event.event_id, identity);
    }
    if (identities.size > 0) {
      const rows: { event_id: string; source_identity: string }[] = await db.selectFrom('asset_events')
        .select(['event_id', 'source_identity']).where('source_identity', 'in', [...identities.values()]).execute();
      const occupied = new Map(rows.map((row) => [row.source_identity, row.event_id]));
      const cases = [...identities].map(([eventId, identity]) => {
        const owner = occupied.get(identity);
        if (owner === undefined) occupied.set(identity, eventId);
        // Keep historical events when their identities cannot be distinguished.
        return sql`when ${eventId} then ${owner === undefined || owner === eventId ? identity : null}`;
      });
      await db.updateTable('asset_events').set({
        source_identity: sql<string | null>`case event_id ${sql.join(cases, sql` `)} else source_identity end`,
      }).where('event_id', 'in', [...identities.keys()]).execute();
    }
    if (events.length < 250) break;
    after = events[events.length - 1]!.event_id;
  }
}

const aliasedAssetEventIdentityMigration: Migration = {
  async up(db: Kysely<any>) {
    await migrateAliasedAssetEventIdentities(db, true);
  },
  async down(db: Kysely<any>) {
    await migrateAliasedAssetEventIdentities(db, false);
  },
};

const dagRunTriggeredByMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('dag_runs').addColumn('triggered_by', 'text').execute();
    await db.updateTable('dag_runs').set({
      triggered_by: sql`case run_type
        when 'scheduled' then 'timetable'
        when 'asset_triggered' then 'asset'
        when 'backfill' then 'backfill'
        else null end`,
    }).where('run_type', 'in', ['scheduled', 'asset_triggered', 'backfill']).execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.alterTable('dag_runs').dropColumn('triggered_by').execute();
  },
};

const dagRunTriggeringUserMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('dag_runs').addColumn('triggering_user_name', 'text').execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.alterTable('dag_runs').dropColumn('triggering_user_name').execute();
  },
};

const hitlTaskInstanceIdMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('hitl_details').addColumn('task_instance_id', 'text').execute();
    const key = sql`dag_id, run_id, task_id, map_index, try_number, request_index`;
    type Row = {
      dag_id: string; run_id: string; task_id: string; map_index: number;
      try_number: number; request_index: number; region_id: string | null; region_index: number | null;
    };
    let after: Row | undefined;
    for (;;) {
      let query = db.selectFrom('hitl_details')
        .select(['dag_id', 'run_id', 'task_id', 'map_index', 'try_number', 'request_index', 'region_id', 'region_index'])
        .orderBy('dag_id').orderBy('run_id').orderBy('task_id').orderBy('map_index')
        .orderBy('try_number').orderBy('request_index').limit(50);
      if (after !== undefined) {
        query = query.where(sql<boolean>`(${key}) > (${after.dag_id}, ${after.run_id}, ${after.task_id},
          ${after.map_index}, ${after.try_number}, ${after.request_index})`);
      }
      const rows: Row[] = await query.execute();
      if (rows.length === 0) break;
      const keys = rows.map((row) => sql`(${row.dag_id}, ${row.run_id}, ${row.task_id},
        ${row.map_index}, ${row.try_number}, ${row.request_index})`);
      const cases = rows.map((row, index) => {
        const identity = decodeStoredTaskId(row.task_id);
        const id = createTaskInstanceId({
          dagId: row.dag_id, runId: row.run_id, taskId: identity.taskId, mapIndex: row.map_index,
          tryNumber: row.try_number, regionId: row.region_id ?? identity.regionId,
          regionIndex: row.region_index ?? identity.regionIndex,
        });
        return sql`when (${key}) = ${keys[index]!} then ${id}`;
      });
      const matches = keys.map((rowKey) => sql`(${key}) = ${rowKey}`);
      await db.updateTable('hitl_details')
        .set({ task_instance_id: sql<string>`case ${sql.join(cases, sql` `)} else task_instance_id end` })
        .where(sql<boolean>`(${sql.join(matches, sql` or `)})`).execute();
      after = rows[rows.length - 1];
      if (rows.length < 50) break;
    }
    await db.schema.createIndex('hitl_details_task_instance_id_idx')
      .on('hitl_details').column('task_instance_id').execute();
    await db.schema.createIndex('hitl_details_created_idx').on('hitl_details').column('created_at').execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropIndex('hitl_details_created_idx').execute();
    await db.schema.dropIndex('hitl_details_task_instance_id_idx').execute();
    await db.schema.alterTable('hitl_details').dropColumn('task_instance_id').execute();
  },
};

const poolApiIdsMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createTable('pool_api_ids')
      .addColumn('id', 'integer', generatedPrimaryKey(db))
      .addColumn('pool_name', 'text', (column) => column.notNull().unique().references('pools.pool_name').onDelete('cascade'))
      .execute();
    await db.insertInto('pool_api_ids').columns(['pool_name'])
      .expression((query) => query.selectFrom('pools').select('pool_name')
        .orderBy(sql`case when pool_name = 'default_pool' then 0 else 1 end`).orderBy('pool_name'))
      .execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropTable('pool_api_ids').execute();
  },
};

async function setPoolDescriptionNullable(db: Kysely<any>, nullable: boolean): Promise<void> {
  if (!nullable) {
    const existingNull = await db.selectFrom('pools').select('pool_name')
      .where('description', 'is', null).executeTakeFirst();
    if (existingNull !== undefined) throw new Error('Pool descriptions must be set before reverting this migration.');
  }
  if (!(db.getExecutor().adapter instanceof SqliteAdapter)) {
    await db.schema.alterTable('pools')
      .alterColumn('description', (column) => nullable ? column.dropNotNull() : column.setNotNull()).execute();
    return;
  }
  await db.schema.createTable('pools_next')
    .addColumn('pool_name', 'text', (column) => column.primaryKey())
    .addColumn('slots', 'integer', (column) => column.notNull())
    .addColumn('description', 'text', (column) => nullable ? column : column.notNull())
    .addColumn('include_deferred', 'integer', (column) => column.notNull())
    .execute();
  await db.insertInto('pools_next').columns(['pool_name', 'slots', 'description', 'include_deferred'])
    .expression((query) => query.selectFrom('pools').select(['pool_name', 'slots', 'description', 'include_deferred']))
    .execute();
  await db.schema.dropTable('pools').execute();
  await db.schema.alterTable('pools_next').renameTo('pools').execute();
}

const nullablePoolDescriptionMigration: Migration = {
  async up(db: Kysely<any>) {
    await setPoolDescriptionNullable(db, true);
  },
  async down(db: Kysely<any>) {
    await setPoolDescriptionNullable(db, false);
  },
};

const unversionedDagRunsMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('dags')
      .addColumn('disable_bundle_versioning', 'integer', (column) => column.notNull().defaultTo(0))
      .execute();
    await db.schema.alterTable('dag_runs')
      .addColumn('bundle_versioning_disabled', 'integer', (column) => column.notNull().defaultTo(0))
      .execute();
    await db.schema.alterTable('dag_runs')
      .addColumn('execution_dag_version_id', 'text', (column) => column.references('dag_versions.id').onDelete('set null'))
      .execute();
    await db.schema.createIndex('dag_runs_unversioned_state_idx')
      .on('dag_runs').columns(['bundle_versioning_disabled', 'state', 'dag_id']).execute();
  },
  async down(db: Kysely<any>) {
    const unversioned = await db.selectFrom('dag_runs').select('run_id')
      .where('bundle_versioning_disabled', '=', 1).executeTakeFirst();
    if (unversioned !== undefined) throw new Error('Unversioned DAG runs must be removed before reverting this migration.');
    await db.schema.dropIndex('dag_runs_unversioned_state_idx').execute();
    await db.schema.alterTable('dag_runs').dropColumn('execution_dag_version_id').execute();
    await db.schema.alterTable('dag_runs').dropColumn('bundle_versioning_disabled').execute();
    await db.schema.alterTable('dags').dropColumn('disable_bundle_versioning').execute();
  },
};

const dagSourceLanguageMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('dags').addColumn('source_language', 'text').execute();
    await db.schema.alterTable('dag_versions').addColumn('source_language', 'text').execute();
    const language = (column: string) => sql<string | null>`
      case
        when lower(${sql.ref(column)}) like '%.js' or lower(${sql.ref(column)}) like '%.mjs'
          or lower(${sql.ref(column)}) like '%.cjs' then 'javascript'
        when lower(${sql.ref(column)}) like '%.ts' or lower(${sql.ref(column)}) like '%.mts'
          or lower(${sql.ref(column)}) like '%.cts' or lower(${sql.ref(column)}) like '%.tsx' then 'typescript'
        else null
      end
    `;
    await db.updateTable('dags').set({ source_language: language('source_file') }).execute();
    await db.updateTable('dag_versions').set({ source_language: language('relative_fileloc') }).execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.alterTable('dag_versions').dropColumn('source_language').execute();
    await db.schema.alterTable('dags').dropColumn('source_language').execute();
  },
};

const variableEncryptionMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('variables')
      .addColumn('is_encrypted', 'integer', (column) => column.notNull().defaultTo(0)).execute();
  },
  async down(db: Kysely<any>) {
    const encrypted = await db.selectFrom('variables').select('variable_key')
      .where('is_encrypted', '=', 1).executeTakeFirst();
    if (encrypted !== undefined) throw new Error('Encrypted variables must be decrypted before reverting this migration.');
    await db.schema.alterTable('variables').dropColumn('is_encrypted').execute();
  },
};

const dagRunDeadlinePlanningIndexMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.alterTable('dag_runs')
      .addColumn('deadline_planned', 'integer', (column) => column.notNull().defaultTo(0)).execute();
    await db.updateTable('dag_runs').set({ deadline_planned: 1 })
      .where(sql<boolean>`(dag_id, run_id) in (select dag_id, run_id from dag_run_deadline_plans)`).execute();
    await db.schema.createIndex('dag_runs_deadline_planning_idx')
      .on('dag_runs').columns(['deadline_planned', 'id']).execute();
  },
  async down(db: Kysely<any>) {
    await db.schema.dropIndex('dag_runs_deadline_planning_idx').execute();
    await db.schema.alterTable('dag_runs').dropColumn('deadline_planned').execute();
  },
};

const reconcileDeadlinePlansMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.updateTable('dag_runs').set({ deadline_planned: 0 })
      .where(sql<boolean>`deadline_planned = 1 and exists (
        select 1 from dag_run_deadline_plans as plan
        where plan.dag_id = dag_runs.dag_id and plan.run_id = dag_runs.run_id
      )`).execute();
  },
  async down() {},
};

const teamPoolOwnershipMigration: Migration = {
  async up(db: Kysely<any>) {
    await db.schema.createTable('teams').addColumn('name', 'text', (column) => column.primaryKey()).execute();
    await db.schema.alterTable('pools')
      .addColumn('team_name', 'text', (column) => column.references('teams.name').onDelete('restrict')).execute();
    await db.schema.alterTable('dag_bundles')
      .addColumn('team_name', 'text', (column) => column.references('teams.name').onDelete('restrict')).execute();
    await db.schema.createIndex('pools_team_name_idx').on('pools').column('team_name').execute();
    await db.schema.createIndex('dag_bundles_team_name_idx').on('dag_bundles').column('team_name').execute();
  },
  async down(db: Kysely<any>) {
    if (await db.selectFrom('teams').select('name').executeTakeFirst() !== undefined) {
      throw new Error('Remove teams before reverting team pool ownership.');
    }
    await db.schema.dropIndex('dag_bundles_team_name_idx').execute();
    await db.schema.dropIndex('pools_team_name_idx').execute();
    await db.schema.alterTable('dag_bundles').dropColumn('team_name').execute();
    await db.schema.alterTable('pools').dropColumn('team_name').execute();
    await db.schema.dropTable('teams').execute();
  },
};

const teamResourceOwnershipMigration: Migration = {
  async up(db: Kysely<any>) {
    await runAtomicMigration(db, async (db) => {
        await db.schema.createTable('team_resource_lock')
          .addColumn('id', 'integer', (column) => column.primaryKey()).execute();
        await db.insertInto('team_resource_lock').values({ id: 1 }).execute();
        await db.schema.alterTable('variables')
          .addColumn('team_name', 'text', (column) => column.references('teams.name').onDelete('restrict')).execute();
        await db.schema.createIndex('variables_team_name_idx').on('variables').column('team_name').execute();
        await db.schema.createIndex('connections_team_name_idx').on('connections').column('team_name').execute();
        const existingTeams = await db.selectFrom('connections').select('team_name')
          .distinct().where('team_name', 'is not', null).execute();
        for (const { team_name: name } of existingTeams) {
          validateTeamName(name);
          await db.insertInto('teams').values({ name }).onConflict((conflict) => conflict.column('name').doNothing()).execute();
          const poolName = defaultTeamPoolName(name);
          const pool = await db.selectFrom('pools').select('team_name').where('pool_name', '=', poolName).executeTakeFirst();
          if (pool !== undefined && pool.team_name !== name) {
            throw new Error(`Existing pool "${poolName}" conflicts with the team default pool.`);
          }
          if (pool === undefined) {
            await db.insertInto('pools').values({ pool_name: poolName, slots: getDefaultPoolTaskSlotCount(),
              description: 'Default pool for ' + name, include_deferred: 0, team_name: name }).execute();
          }
          await db.insertInto('pool_api_ids').values({ pool_name: poolName })
            .onConflict((conflict) => conflict.column('pool_name').doNothing()).execute();
        }
    });
  },
  async down(db: Kysely<any>) {
    await runAtomicMigration(db, async (db) => {
        const variable = await db.selectFrom('variables').select('variable_key').where('team_name', 'is not', null).executeTakeFirst();
        const connection = await db.selectFrom('connections').select('conn_id').where('team_name', 'is not', null).executeTakeFirst();
        if (variable !== undefined || connection !== undefined) {
          throw new Error('Move team-scoped variables and connections to global scope before reverting team resource ownership.');
        }
        await db.schema.dropIndex('connections_team_name_idx').execute();
        await db.schema.dropIndex('variables_team_name_idx').execute();
        await db.schema.alterTable('variables').dropColumn('team_name').execute();
        await db.schema.dropTable('team_resource_lock').execute();
    });
  },
};

async function runAtomicMigration(db: Kysely<any>, migrate: (db: Kysely<any>) => Promise<void>): Promise<void> {
  if (db.isTransaction) return migrate(db);
  await db.transaction().execute(migrate);
}

const assetTeamAccessMigration: Migration = {
  async up(db: Kysely<any>) {
    await runAtomicMigration(db, async (db) => {
      await db.schema.alterTable('asset_dag_references').addColumn('producer_teams_json', 'text').execute();
      await db.schema.alterTable('asset_dag_references').addColumn('allow_global', 'integer',
        (column) => column.notNull().defaultTo(1)).execute();
      await db.schema.alterTable('asset_events').addColumn('source_team_name', 'text').execute();
      await db.schema.alterTable('asset_events').addColumn('source_consumer_teams_json', 'text').execute();
      await db.schema.alterTable('asset_events').addColumn('source_allow_global', 'integer',
        (column) => column.notNull().defaultTo(1)).execute();
      await sql`update asset_events set source_team_name = (
        select bundle.team_name from dags as dag
        left join dag_bundles as bundle on bundle.name = dag.bundle_name
        where dag.dag_id = asset_events.source_dag_id
      ) where source_dag_id is not null`.execute(db);
    });
  },
  async down(db: Kysely<any>) {
    await runAtomicMigration(db, async (db) => {
      const reference = await db.selectFrom('asset_dag_references').select('dag_id')
        .where((eb) => eb.or([eb('producer_teams_json', 'is not', null), eb('allow_global', '=', 0)]))
        .executeTakeFirst();
      const event = await db.selectFrom('asset_events').select('event_id')
        .where((eb) => eb.or([eb('source_consumer_teams_json', 'is not', null), eb('source_allow_global', '=', 0),
          eb.and([eb('source_dag_id', 'is', null), eb('source_team_name', 'is not', null)])]))
        .executeTakeFirst();
      if (reference !== undefined || event !== undefined) {
        throw new Error('Remove asset team access settings before reverting this migration.');
      }
      await db.schema.alterTable('asset_events').dropColumn('source_allow_global').execute();
      await db.schema.alterTable('asset_events').dropColumn('source_consumer_teams_json').execute();
      await db.schema.alterTable('asset_events').dropColumn('source_team_name').execute();
      await db.schema.alterTable('asset_dag_references').dropColumn('allow_global').execute();
      await db.schema.alterTable('asset_dag_references').dropColumn('producer_teams_json').execute();
    });
  },
};

export const metadataMigrationProvider: MigrationProvider = {
  async getMigrations() {
    return {
      '20261213_0001_core_metadata': coreMetadataMigration,
      '20261213_0002_dag_run_queue_fields': dagRunQueueMigration,
      '20261213_0003_dag_source_fields': dagSourceMigration,
      '20261213_0004_pool_scheduling': poolSchedulingMigration,
      '20261213_0005_backfills': backfillMigration,
      '20261213_0006_backfill_run_slots': backfillRunSlotMigration,
      '20261213_0007_asset_events': assetEventsMigration,
      '20261213_0008_asset_api_ids': assetApiIdsMigration,
      '20261213_0009_asset_event_partition_key': assetEventPartitionKeyMigration,
      '20261213_0010_asset_dag_consumers': assetDagConsumersMigration,
      '20261213_0011_dag_bundle_versioning': dagBundleVersioningMigration,
      '20261213_0012_task_triggers': taskTriggersMigration,
      '20261213_0013_asset_event_identity': assetEventIdentityMigration,
      '20261213_0014_asset_aliases': assetAliasesMigration,
      '20261213_0015_dag_run_partition_fields': dagRunPartitionFieldsMigration,
      '20261213_0016_asset_event_partition_date': assetEventPartitionDateMigration,
      '20261213_0017_partitioned_asset_runs': partitionedAssetRunsMigration,
      '20261213_0018_asset_watchers': assetWatchersMigration,
      '20261213_0019_asset_watcher_retry_state': assetWatcherRetryStateMigration,
      '20261213_0020_component_heartbeats': componentHeartbeatsMigration,
      '20261213_0021_task_workloads': taskWorkloadsMigration,
      '20261213_0022_variables': variablesMigration,
      '20261213_0023_task_attempt_history': taskAttemptHistoryMigration,
      '20261213_0024_task_instance_notes': taskInstanceNotesMigration,
      '20261213_0025_task_state_store': taskStateStoreMigration,
      '20261213_0026_task_loop_trajectories': taskLoopTrajectoriesMigration,
      '20261213_0027_connections': connectionsMigration,
      '20261213_0028_dag_version_history': dagVersionHistoryMigration,
      '20261213_0029_dag_bundle_registry': dagBundleRegistryMigration,
      '20261213_0030_dag_import_errors': dagImportErrorsMigration,
      '20261213_0031_dag_file_reparse_requests': dagFileReparseRequestsMigration,
      '20261213_0032_connection_test_requests': connectionTestRequestsMigration,
      '20261213_0033_task_queue_routing': taskQueueRoutingMigration,
      '20261213_0034_task_executor_routing': taskExecutorRoutingMigration,
      '20261213_0035_dag_run_identity': dagRunIdentityMigration,
      '20261213_0036_asset_consumption_run_indexes': assetConsumptionRunIndexesMigration,
      '20261213_0037_dag_run_version_linkage': dagRunVersionLinkageMigration,
      '20261213_0038_task_instance_updated_at': taskInstanceUpdatedAtMigration,
      '20261213_0039_dag_scheduling_state': dagSchedulingStateMigration,
      '20261213_0040_dag_result_xcom_metadata': dagResultXComMetadataMigration,
      '20261213_0041_asset_dag_run_queue': assetDagRunQueueMigration,
      '20261213_0042_asset_state_store': assetStateStoreMigration,
      '20261213_0043_task_instance_asset_state_store_identity': taskInstanceStateStoreIdentityMigration,
      '20261214_0044_dag_favorites': dagFavoritesMigration,
      '20261214_0045_event_logs': eventLogsMigration,
      '20261214_0046_dag_warnings': dagWarningsMigration,
      '20261214_0047_task_retry_policy_state': taskRetryPolicyStateMigration,
      '20261214_0048_hitl_details': hitlDetailsMigration,
      '20261214_0049_rendered_map_index': renderedMapIndexMigration,
      '20261214_0050_dag_run_deadlines': dagRunDeadlinesMigration,
      '20261214_0051_task_instance_timing': taskInstanceTimingMigration,
      '20261214_0052_task_instance_execution_metadata': taskInstanceExecutionMetadataMigration,
      '20261214_0053_task_instance_trigger_metadata': taskInstanceTriggerMetadataMigration,
      '20261215_0054_task_instance_concurrency_index': taskInstanceConcurrencyIndexMigration,
      '20261215_0055_task_slot_claims': taskSlotClaimsMigration,
      '20261215_0056_dag_run_execution_leases': dagRunExecutionLeasesMigration,
      '20261215_0057_task_trigger_timeout_error': taskTriggerTimeoutErrorMigration,
      '20261215_0058_dag_run_history_index': dagRunHistoryIndexMigration,
      '20261215_0059_task_loop_history': taskLoopHistoryMigration,
      '20261215_0060_dag_run_logical_date_index': dagRunLogicalDateIndexMigration,
      '20261215_0061_task_trigger_logs': taskTriggerLogsMigration,
      '20261215_0062_shared_trigger_ids': sharedTriggerIdsMigration,
      '20261215_0063_deadline_callback_triggers': deadlineCallbackTriggersMigration,
      '20261215_0064_triggerer_instance_references': triggererInstanceReferencesMigration,
      '20261215_0065_asset_event_source_task_instance': assetEventSourceTaskInstanceMigration,
      '20261215_0066_rendered_task_fields': renderedTaskFieldsMigration,
      '20261216_0067_task_workload_payload_chunks': taskWorkloadPayloadChunksMigration,
      '20261216_0068_task_workload_payload_chunk_staged_expiry_index': taskWorkloadPayloadChunkStagedExpiryIndexMigration,
      '20261216_0069_time_schedule_cursor': timeScheduleCursorMigration,
      '20261216_0070_next_run_info': nextRunInfoMigration,
      '20261216_0071_partition_backfill_slots': partitionBackfillSlotsMigration,
      '20261216_0072_partition_batch_lookup_index': partitionBatchLookupIndexMigration,
      '20261216_0073_partition_rollup_fingerprint': partitionRollupFingerprintMigration,
      '20261216_0074_asset_dag_references': assetDagReferencesMigration,
      '20261216_0075_asset_event_source_identity': assetEventSourceIdentityMigration,
      '20261216_0076_pool_api_ids': poolApiIdsMigration,
      '20261216_0077_hitl_task_instance_id': hitlTaskInstanceIdMigration,
      '20261216_0078_dag_run_triggering_user': dagRunTriggeringUserMigration,
      '20261216_0079_dag_run_triggered_by': dagRunTriggeredByMigration,
      '20261216_0080_nullable_pool_description': nullablePoolDescriptionMigration,
      '20261216_0081_unversioned_dag_runs': unversionedDagRunsMigration,
      '20261216_0082_dag_source_language': dagSourceLanguageMigration,
      '20261216_0083_variable_encryption': variableEncryptionMigration,
      '20261216_0084_aliased_asset_event_identity': aliasedAssetEventIdentityMigration,
      '20261216_0085_dag_run_deadline_planning_index': dagRunDeadlinePlanningIndexMigration,
      '20261216_0086_reconcile_deadline_plans': reconcileDeadlinePlansMigration,
      '20261216_0087_team_pool_ownership': teamPoolOwnershipMigration,
      '20261216_0088_team_resource_ownership': teamResourceOwnershipMigration,
      '20261216_0089_asset_team_access': assetTeamAccessMigration,
    };
  },
};
