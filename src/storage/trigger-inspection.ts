import { SqliteAdapter, sql, type Kysely } from 'kysely';
import { getAirflowConfigBoolean } from '../config.js';
import type { MetadataDatabase } from './schema.js';
import { decodeStoredTaskId } from './task-identity.js';

export type TriggerStatus = 'pending' | 'running' | 'failing' | 'orphaned';
export interface TriggerInspectionOptions {
  readonly limit?: number;
  readonly offset?: number;
  readonly orderBy?: readonly string[];
  readonly kind?: readonly string[];
  readonly status?: readonly TriggerStatus[];
  readonly triggererHostname?: string;
  readonly dagId?: string;
  readonly assetId?: number;
  readonly scheduledDagId?: string;
  readonly teams?: readonly string[];
  readonly id?: number;
  readonly now?: Date;
  readonly heartbeatThresholdMs?: number;
}

interface TriggerRow {
  id: number;
  trigger_id: string;
  kind: 'task' | 'asset_watcher' | 'callback';
  asset_id: number | null;
  asset_uri: string | null;
  asset_name: string | null;
  watcher_name: string | null;
  classpath: string;
  created_date: string;
  status: TriggerStatus;
  triggerer_hostname: string | null;
  lease_owner: string | null;
  consecutive_failures: number | string;
  first_failed_at: string | null;
  last_failed_at: string | null;
  last_event_at: string | null;
  error_json: string | null;
  dag_id: string | null;
  run_id: string | null;
  task_id: string | null;
  map_index: number | null;
  try_number: number | null;
  task_state: string | null;
  team_name: string | null;
  callback_id: string | null;
  callback_state: string | null;
  queue: string | null;
}

const orderFields = new Set(['id', 'created_date', 'consecutive_failures', 'last_failed_at', 'last_event_at']);

export async function listTriggerInspections(db: Kysely<MetadataDatabase>, options: TriggerInspectionOptions = {}) {
  const limit = options.limit ?? 50;
  const offset = options.offset ?? 0;
  if (!Number.isSafeInteger(limit) || limit < 0 || limit > 10_000 || !Number.isSafeInteger(offset) || offset < 0) {
    throw new RangeError('Invalid trigger pagination.');
  }
  const order = options.orderBy?.length ? options.orderBy : ['id'];
  if (order.some((field) => !orderFields.has(field.replace(/^-/, '')))) throw new RangeError('Invalid trigger order_by.');
  const now = options.now ?? new Date();
  const cutoff = new Date(now.getTime() - (options.heartbeatThresholdMs ?? 60_000)).toISOString();
  const bundleTeam = sql<string | null>`(select b.team_name from dag_bundles b where b.name = d.bundle_name)`;
  const legacyTeam = db.getExecutor().adapter instanceof SqliteAdapter
    ? sql<string | null>`json_extract(d.definition_json, '$.value.teamName')`
    : sql<string | null>`cast(d.definition_json as jsonb) -> 'value' ->> 'teamName'`;
  const team = getAirflowConfigBoolean('core', 'multi_team') === true
    ? bundleTeam : sql<string | null>`coalesce(${bundleTeam}, ${legacyTeam})`;
  const filters = [sql`1 = 1`];
  if (options.id !== undefined) filters.push(sql`id = ${options.id}`);
  if (options.kind?.length) filters.push(sql`kind in (${sql.join(options.kind)})`);
  if (options.assetId !== undefined) filters.push(sql`asset_id = ${options.assetId}`);
  if (options.scheduledDagId !== undefined) filters.push(sql`(exists (select 1 from asset_dag_consumers c
    where c.asset_uri = details.asset_uri and c.dag_id = ${options.scheduledDagId}) or exists (
      select 1 from asset_events e join asset_alias_event_links l on l.event_id = e.event_id
      join asset_alias_dag_consumers c on c.alias_name = l.alias_name
      where e.asset_uri = details.asset_uri and c.dag_id = ${options.scheduledDagId}))`);
  if (options.status?.length) filters.push(sql`status in (${sql.join(options.status)})`);
  if (options.triggererHostname !== undefined) filters.push(sql`triggerer_hostname = ${options.triggererHostname}`);
  if (options.dagId !== undefined) filters.push(sql`dag_id = ${options.dagId}`);
  if (options.teams?.length) filters.push(sql`team_name in (${sql.join(options.teams)})`);
  const base = sql`with details as (
    select a.api_id as id, t.trigger_id, 'task' as kind, cast(null as integer) as asset_id,
      cast(null as text) as asset_uri, cast(null as text) as asset_name, cast(null as text) as watcher_name,
      t.trigger_type as classpath, t.created_at as created_date,
      case when t.state = 'failed' then 'failing'
        when t.state <> 'running' then 'pending'
        when t.lease_owner is null or t.lease_expires_at is null or t.lease_expires_at <= ${now.toISOString()} or h.instance_id is null
          or h.stopped_at is not null or h.heartbeat_at < ${cutoff} then 'orphaned'
        else 'running' end as status,
      h.hostname as triggerer_hostname, t.lease_owner, t.error_json, t.dag_id, t.run_id, t.task_id, t.map_index,
      i.try_number, i.state as task_state, ${team} as team_name,
      (select count(*) from task_trigger_logs l where l.trigger_id = t.trigger_id and l.event = 'failed') as consecutive_failures,
      (select min(l.created_at) from task_trigger_logs l where l.trigger_id = t.trigger_id and l.event = 'failed') as first_failed_at,
      (select max(l.created_at) from task_trigger_logs l where l.trigger_id = t.trigger_id and l.event = 'failed') as last_failed_at,
      (select max(l.created_at) from task_trigger_logs l where l.trigger_id = t.trigger_id and l.event = 'fired') as last_event_at,
      cast(null as text) as callback_id, cast(null as text) as callback_state, cast(null as text) as queue
    from task_triggers t join task_trigger_api_ids a on a.trigger_id = t.trigger_id
      join task_instances i on i.trigger_api_id = a.api_id and i.is_current = 1
        and i.dag_id = t.dag_id and i.run_id = t.run_id and i.task_id = t.task_id and i.map_index = t.map_index
      join dags d on d.dag_id = t.dag_id
      left join component_heartbeats h on h.instance_id = coalesce(t.triggerer_instance_id, t.lease_owner)
        and h.component = 'triggerer' and t.state = 'running'
    where i.state = 'deferred' and t.state in ('waiting', 'running', 'fired', 'failed', 'claimed')
    union all
    select a.api_id, w.watcher_id, 'asset_watcher', ai.asset_id, w.asset_uri, coalesce(w.asset_name, w.asset_uri),
      w.watcher_name, w.trigger_type, w.created_at,
      case when w.state = 'failed' then 'failing' when w.state <> 'running' then 'pending'
        when w.lease_owner is null or w.lease_expires_at is null or w.lease_expires_at <= ${now.toISOString()}
          or h.instance_id is null or h.stopped_at is not null or h.heartbeat_at < ${cutoff} then 'orphaned'
        else 'running' end,
      h.hostname, w.lease_owner, w.error_json, null, null, null, null, null, null, null,
      w.consecutive_failures,
      case when w.consecutive_failures = 0 then null else (select min(l.created_at) from asset_watcher_trigger_logs l
        where l.watcher_id = w.watcher_id and l.event = 'failed' and l.log_id > coalesce((select max(f.log_id)
          from asset_watcher_trigger_logs f where f.watcher_id = w.watcher_id and f.event = 'fired'), 0)) end,
      (select max(l.created_at) from asset_watcher_trigger_logs l where l.watcher_id = w.watcher_id and l.event = 'failed'),
      (select max(l.created_at) from asset_watcher_trigger_logs l where l.watcher_id = w.watcher_id and l.event = 'fired'),
      null, null, null
    from asset_watchers w join trigger_api_ids a on a.asset_watcher_id = w.watcher_id
      join asset_api_ids ai on ai.asset_uri = w.asset_uri
      left join component_heartbeats h on h.instance_id = coalesce(w.triggerer_instance_id, w.lease_owner)
        and h.component = 'triggerer' and w.state = 'running'
    union all
    select a.api_id, c.callback_id, 'callback', null, null, null, null, 'airflow_typescript.deadline_callback', c.created_at,
      case when dl.state <> 'running' then 'pending'
        when dl.lease_owner is null or dl.lease_expires_at is null or dl.lease_expires_at <= ${now.toISOString()}
          or h.instance_id is null or h.stopped_at is not null or h.heartbeat_at < ${cutoff} then 'orphaned'
        when dl.last_error_json is not null then 'failing'
        else 'running' end,
      h.hostname, dl.lease_owner, dl.last_error_json, dl.dag_id, dl.run_id, null, null, null, null, ${team},
      (select count(*) from deadline_callback_trigger_logs l where l.callback_id = c.callback_id and l.event = 'failed'),
      (select min(l.created_at) from deadline_callback_trigger_logs l where l.callback_id = c.callback_id and l.event = 'failed'),
      (select max(l.created_at) from deadline_callback_trigger_logs l where l.callback_id = c.callback_id and l.event = 'failed'),
      (select max(l.created_at) from deadline_callback_trigger_logs l where l.callback_id = c.callback_id and l.event = 'fired'),
      c.callback_id, case when dl.state = 'running' then 'running' else 'queued' end, dl.queue
    from deadline_callback_triggers c join trigger_api_ids a on a.callback_id = c.callback_id
      join dag_run_deadlines dl on dl.dag_id = c.dag_id and dl.run_id = c.run_id and dl.deadline_name = c.deadline_name
      join dags d on d.dag_id = dl.dag_id
      left join component_heartbeats h on h.instance_id = coalesce(dl.triggerer_instance_id, dl.lease_owner)
        and h.component = 'triggerer' and dl.state = 'running'
    where dl.state in ('pending', 'running')
  )`;
  const where = sql`where ${sql.join(filters, sql` and `)}`;
  const ordering = order.map((field) => sql`${sql.ref(field.replace(/^-/, ''))} ${sql.raw(field.startsWith('-') ? 'desc' : 'asc')} nulls last`);
  ordering.push(sql`id asc`);
  const [count, page] = await Promise.all([
    sql<{ total: number | string }>`${base} select count(*) as total from details ${where}`.execute(db),
    sql<TriggerRow>`${base} select * from details ${where} order by ${sql.join(ordering)} limit ${limit} offset ${offset}`.execute(db),
  ]);
  const items = page.rows.map(serializeTrigger);
  const uris = [...new Set(page.rows.flatMap((row) => row.asset_uri === null ? [] : [row.asset_uri]))];
  if (uris.length) {
    const [direct, aliases] = await Promise.all([
      db.selectFrom('asset_dag_consumers').select(['asset_uri', 'dag_id']).where('asset_uri', 'in', uris).execute(),
      db.selectFrom('asset_events as e')
        .innerJoin('asset_alias_event_links as l', 'l.event_id', 'e.event_id')
        .innerJoin('asset_alias_dag_consumers as c', 'c.alias_name', 'l.alias_name')
        .select(['e.asset_uri', 'c.dag_id']).distinct().where('e.asset_uri', 'in', uris).execute(),
    ]);
    const scheduled = new Map<string, Set<string>>();
    for (const row of [...direct, ...aliases]) {
      const dags = scheduled.get(row.asset_uri) ?? new Set<string>();
      dags.add(row.dag_id);
      scheduled.set(row.asset_uri, dags);
    }
    for (const item of items) for (const watcher of item.asset_watchers) {
      watcher.scheduled_dag_ids = [...(scheduled.get(watcher.asset_uri) ?? [])].sort();
    }
  }
  return { items, totalEntries: Number(count.rows[0]?.total ?? 0) };
}

function serializeTrigger(row: TriggerRow) {
  const task = row.task_id === null ? null : decodeStoredTaskId(row.task_id);
  let errorName: string | null = null;
  if (row.error_json !== null) {
    try {
      const name = (JSON.parse(row.error_json) as { value?: { name?: unknown } }).value?.name;
      errorName = typeof name === 'string' && /^[a-zA-Z][a-zA-Z0-9_]{0,79}$/.test(name) ? name : 'Error';
    } catch { errorName = 'Error'; }
  }
  return {
    id: row.id, kind: row.kind, classpath: row.classpath, created_date: row.created_date,
    queue: row.queue, team_name: row.team_name, status: row.status, triggerer_hostname: row.triggerer_hostname,
    consecutive_failures: Number(row.consecutive_failures), first_failed_at: row.first_failed_at,
    last_failed_at: row.last_failed_at, last_error: errorName === null ? null : `${errorName}: [redacted]`,
    last_event_at: row.last_event_at, dag_id: row.dag_id,
    task_instance: task === null ? null : { dag_id: row.dag_id!, dag_run_id: row.run_id!, task_id: task.taskId,
      map_index: row.map_index!, try_number: row.try_number!, state: row.task_state! },
    callback: row.callback_id === null ? null : { id: row.callback_id, dag_id: row.dag_id,
      dag_run_id: row.run_id, state: row.callback_state! }, asset_watchers: row.asset_id === null ? [] : [{ asset_id: row.asset_id,
      asset_name: row.asset_name!, asset_uri: row.asset_uri!, watcher_name: row.watcher_name!, scheduled_dag_ids: [] as string[] }],
    internal: { triggerId: row.trigger_id, owner: row.lease_owner, kind: row.kind },
  };
}

const logMessages = {
  created: 'Trigger created.', claimed: 'Trigger claimed by a triggerer.', released: 'Trigger released.',
  fired: 'Trigger fired.', failed: 'Trigger failed.',
} as const;

export async function readTriggerLogs(
  db: Kysely<MetadataDatabase>, triggerId: string, tail: number, after = 0, kind: 'task' | 'asset_watcher' | 'callback' = 'task',
) {
  const direction = after === 0 ? 'desc' : 'asc';
  const rows = kind === 'task'
    ? await db.selectFrom('task_trigger_logs').select(['log_id', 'event', 'message', 'created_at'])
      .where('trigger_id', '=', triggerId).where('log_id', '>', after).orderBy('log_id', direction).limit(tail).execute()
    : kind === 'asset_watcher'
      ? await db.selectFrom('asset_watcher_trigger_logs').select(['log_id', 'event', 'message', 'created_at'])
        .where('watcher_id', '=', triggerId).where('log_id', '>', after).orderBy('log_id', direction).limit(tail).execute()
      : await db.selectFrom('deadline_callback_trigger_logs').select(['log_id', 'event', 'message', 'created_at'])
        .where('callback_id', '=', triggerId).where('log_id', '>', after).orderBy('log_id', direction).limit(tail).execute();
  if (after === 0) rows.reverse();
  return rows.map((row) => ({ id: row.log_id,
    content: `${row.created_at} ${row.event === 'message' ? row.message ?? '' : logMessages[row.event]}` }));
}
