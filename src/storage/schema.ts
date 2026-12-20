import type { DagRunState, DagRunTriggeredBy, DagRunType, TaskState } from '../types.js';
import type { Generated } from 'kysely';

export interface MetadataDatabase {
  dag_run_execution_leases: {
    dag_id: string;
    run_id: string;
    token: string;
    expires_at: string;
  };
  task_slot_lock: {
    id: number;
  };
  team_resource_lock: {
    id: number;
  };
  task_slot_claims: {
    token: string;
    dag_id: string;
    run_id: string;
    task_id: string;
    map_index: number;
    pool_name: string;
    pool_slots: number;
    expires_at: string;
  };
  event_logs: {
    event_log_id: Generated<number>;
    dttm: string;
    task_instance_id: string | null;
    dag_id: string | null;
    task_id: string | null;
    run_id: string | null;
    map_index: number | null;
    try_number: number | null;
    region_id: string | null;
    region_index: number | null;
    event: string;
    logical_date: string | null;
    owner: string | null;
    owner_display_name: string | null;
    extra: string | null;
    team_name: string | null;
  };
  dag_favorites: {
    user_id: string;
    dag_id: string;
  };
  dags: {
    dag_id: string;
    description: string;
    tags_json: string;
    schedule: string | null;
    schedule_description: string | null;
    start_date: string | null;
    end_date: string | null;
    catchup: number;
    timezone: string;
    definition_json: string;
    updated_at: string;
    is_paused: Generated<number>;
    is_draining: Generated<number>;
    source_root: string | null;
    source_file: string | null;
    source_language: string | null;
    is_stale: number;
    bundle_name: string | null;
    bundle_version: string | null;
    disable_bundle_versioning: Generated<number>;
    version_number: number;
    time_schedule_cursor_at: Generated<string | null>;
    next_run_info_json: Generated<string | null>;
  };
  dag_runs: {
    id: Generated<number>;
    dag_id: string;
    run_id: string;
    created_dag_version_id: string | null;
    run_type: DagRunType;
    triggered_by: Generated<DagRunTriggeredBy | null>;
    triggering_user_name: Generated<string | null>;
    state: DagRunState;
    logical_date: string | null;
    partition_key: string | null;
    partition_date: string | null;
    data_interval_start: string | null;
    data_interval_end: string | null;
    run_after: string;
    queued_at: string;
    start_date: string;
    end_date: string | null;
    conf_json: string;
    note: string | null;
    backfill_id: number | null;
    bundle_name: string | null;
    bundle_version: string | null;
    bundle_versioning_disabled: Generated<number>;
    execution_dag_version_id: Generated<string | null>;
    deadline_planned: Generated<number>;
  };
  dag_run_deadline_plans: {
    dag_id: string;
    run_id: string;
    planned_at: string;
  };
  dag_run_deadlines: {
    dag_id: string;
    run_id: string;
    deadline_name: string;
    reference_json: string;
    interval_ms: string;
    callback_kind: 'sync' | 'async';
    queue: string | null;
    deadline_at: string | null;
    next_attempt_at: string | null;
    state: 'waiting' | 'pending' | 'running' | 'delivered' | 'skipped';
    attempts: number;
    lease_owner: string | null;
    triggerer_instance_id: string | null;
    lease_expires_at: string | null;
    last_error_json: string | null;
    completed_at: string | null;
  };
  task_instances: {
    dag_id: string;
    run_id: string;
    task_id: string;
    map_index: number;
    is_current: Generated<number>;
    dag_version_id: string | null;
    state: TaskState;
    try_number: number;
    max_tries: number;
    next_run_at: string | null;
    reschedule_count: number;
    reschedule_started_at: string | null;
    retry_reason: string | null;
    start_date: string | null;
    end_date: string | null;
    hostname: string | null;
    unixname: string | null;
    pid: number | null;
    queued_when: string | null;
    scheduled_when: string | null;
    trigger_api_id: number | null;
    trigger_type: string | null;
    trigger_created_at: string | null;
    triggerer_instance_id: string | null;
    updated_at: string;
    duration_ms: number | null;
    result_json: string | null;
    error_json: string | null;
    rendered_map_index: string | null;
    rendered_fields_json: string | null;
    note: string | null;
    executor: string;
    queue: string;
    pool_name: string;
    pool_slots: number;
  };
  task_instance_asset_state_ids: {
    dag_id: string;
    run_id: string;
    task_id: string;
    map_index: number;
    task_instance_id: string;
  };
  xcoms: {
    dag_id: string;
    run_id: string;
    task_id: string;
    map_index: number;
    xcom_key: string;
    try_number: number;
    value_json: string;
    is_dag_result: Generated<number>;
    created_at: string;
  };
  task_state_store: {
    dag_id: string;
    run_id: string;
    task_id: string;
    map_index: number;
    key: string;
    value_json: string;
    updated_at: string;
    expires_at: string | null;
  };
  task_loop_trajectories: {
    dag_id: string;
    run_id: string;
    group_id: string;
    region_id: string;
    trajectory: number;
    forked_from_region_id: string | null;
    resumes_from_index: number | null;
    superseded_at: string | null;
    created_at: string;
  };
  dag_run_events: {
    event_id: string;
    dag_id: string;
    run_id: string;
    state: DagRunState;
    timestamp: string;
  };
  task_instance_events: {
    event_id: string;
    dag_id: string;
    run_id: string;
    task_id: string;
    map_index: number;
    state: TaskState;
    try_number: number;
    timestamp: string;
    error_json: string | null;
  };
  task_instance_attempts: {
    dag_id: string;
    run_id: string;
    task_id: string;
    map_index: number;
    try_number: number;
    dag_version_id: string | null;
    state: TaskState;
    max_tries: number;
    start_date: string | null;
    end_date: string | null;
    hostname: string | null;
    unixname: string | null;
    pid: number | null;
    queued_when: string | null;
    scheduled_when: string | null;
    duration_ms: number | null;
    result_json: string | null;
    error_json: string | null;
    rendered_map_index: string | null;
    rendered_fields_json: string | null;
    executor: string;
    queue: string;
    pool_name: string;
    pool_slots: number;
  };
  task_instance_logs: {
    log_id: Generated<number>;
    dag_id: string;
    run_id: string;
    task_id: string;
    map_index: number;
    try_number: number;
    stream: 'stdout' | 'stderr';
    content: string;
    created_at: string;
  };
  pools: {
    pool_name: string;
    slots: number;
    description: string | null;
    include_deferred: number;
    team_name: string | null;
  };
  teams: {
    name: string;
  };
  pool_api_ids: {
    id: Generated<number>;
    pool_name: string;
  };
  variables: {
    variable_key: string;
    value: string;
    is_encrypted: Generated<number>;
    description: string | null;
    updated_at: string;
    team_name: Generated<string | null>;
  };
  connections: {
    id: Generated<number>;
    conn_id: string;
    conn_type: string;
    description: string | null;
    host: string | null;
    login: string | null;
    schema: string | null;
    password: string | null;
    port: number | null;
    extra: string | null;
    is_encrypted: number;
    is_extra_encrypted: number;
    team_name: string | null;
  };
  assets: {
    uri: string;
    name: string | null;
    extra_json: string;
    created_at: string;
    updated_at: string;
  };
  asset_dag_references: {
    dag_id: string;
    asset_id: number;
    reference_kind: 'schedule' | 'outlet' | 'inlet';
    task_id: string;
    team_name: string | null;
    producer_teams_json: string | null;
    allow_global: Generated<number>;
    created_at: string;
    updated_at: string;
  };
  asset_aliases: {
    alias_name: string;
    created_at: string;
    updated_at: string;
  };
  asset_alias_api_ids: {
    alias_id: Generated<number>;
    alias_name: string;
  };
  asset_api_ids: {
    asset_id: Generated<number>;
    asset_uri: string;
  };
  asset_events: {
    event_id: string;
    asset_uri: string;
    timestamp: string;
    partition_key: string | null;
    partition_date: string | null;
    extra_json: string;
    source_dag_id: string | null;
    source_run_id: string | null;
    source_task_id: string | null;
    source_map_index: number | null;
    source_task_instance_id: string | null;
    source_identity: string | null;
    source_team_name: string | null;
    source_consumer_teams_json: string | null;
    source_allow_global: Generated<number>;
  };
  asset_event_api_ids: {
    id: Generated<number>;
    event_id: string;
  };
  asset_dag_run_queue: {
    target_dag_id: string;
    asset_event_id: string;
    created_at: string;
  };
  asset_state_store: {
    asset_id: number;
    key: string;
    value_json: string;
    updated_at: string;
    last_updated_by_kind: 'task' | 'watcher' | 'api' | null;
    last_updated_by_dag_id: string | null;
    last_updated_by_run_id: string | null;
    last_updated_by_task_id: string | null;
    last_updated_by_map_index: number | null;
    last_updated_by_task_instance_id: string | null;
    last_updated_by_region_id: string | null;
    last_updated_by_region_index: number | null;
    last_updated_by_try_number: number | null;
  };
  asset_dag_consumers: {
    dag_id: string;
    asset_uri: string;
    registered_at: string;
  };
  asset_alias_event_links: {
    alias_name: string;
    event_id: string;
  };
  asset_alias_dag_consumers: {
    dag_id: string;
    alias_name: string;
    registered_at: string;
  };
  asset_event_consumptions: {
    event_id: string;
    consumer_dag_id: string;
    dag_id: string;
    run_id: string;
    consumed_at: string;
  };
  asset_partition_dag_runs: {
    id: Generated<number>;
    dag_id: string;
    partition_key: string;
    partition_date: string | null;
    run_after: string;
    batch_key: string;
    rollup_fingerprint: string | null;
    created_dag_run_id: string | null;
    created_at: string;
    updated_at: string;
  };
  asset_partition_key_logs: {
    partition_dag_run_id: number;
    event_id: string;
    reference_key: string;
    source_partition_key: string;
    target_partition_key: string;
    created_at: string;
  };
  asset_partition_run_event_links: {
    event_id: string;
    consumer_dag_id: string;
    dag_id: string;
    run_id: string;
    consumed_at: string;
  };
  backfills: {
    id: Generated<number>;
    dag_id: string;
    from_date: string;
    to_date: string;
    dag_run_conf_json: string;
    reprocess_behavior: string;
    max_active_runs: number;
    run_backwards: number;
    run_on_latest_version: number;
    is_paused: number;
    state: string;
    created_at: string;
    updated_at: string;
    completed_at: string | null;
  };
  backfill_run_slots: {
    id: Generated<number>;
    backfill_id: number;
    dag_id: string;
    run_id: string | null;
    logical_date: string | null;
    partition_key: string | null;
    partition_date: string | null;
    sort_ordinal: number;
    exception_reason: string | null;
  };
  dag_bundle_versions: {
    bundle_name: string;
    bundle_version: string;
    archive: string;
    created_at: string;
    last_refreshed: string | null;
  };
  dag_bundles: {
    name: string;
    active: number;
    version: string | null;
    last_refreshed: string | null;
    team_name: string | null;
  };
  dag_import_errors: {
    id: Generated<number>;
    bundle_name: string;
    bundle_version: string;
    relative_fileloc: string;
    error_json: string;
    created_at: string;
  };
  dag_warning: {
    dag_id: string;
    warning_type: string;
    message: string;
    timestamp: string;
  };
  dag_file_reparse_requests: {
    bundle_name: string;
    relative_fileloc: string;
    requested_at: string;
  };
  connection_test_requests: {
    request_id: string;
    token_hash: string;
    connection_id: string;
    executor: string;
    queue: string;
    connection_payload: string;
    connection_payload_encrypted: number;
    commit_on_success: number;
    state: 'queued' | 'running' | 'success' | 'failed';
    result_message: string | null;
    worker_id: string | null;
    lease_expires_at: string | null;
    created_at: string;
    updated_at: string;
    finished_at: string | null;
  };
  dag_versions: {
    id: string;
    dag_id: string;
    version_number: number;
    bundle_name: string | null;
    bundle_version: string | null;
    relative_fileloc: string | null;
    source_language: string | null;
    version_data_json: string;
    created_at: string;
  };
  task_triggers: {
    trigger_id: string;
    dag_id: string;
    run_id: string;
    task_id: string;
    map_index: number;
    trigger_type: string;
    args_json: string;
    state: 'waiting' | 'running' | 'fired' | 'failed' | 'claimed' | 'consumed';
    event_json: string | null;
    error_json: string | null;
    timeout_at: string | null;
    timeout_error_json: string | null;
    lease_owner: string | null;
    triggerer_instance_id: string | null;
    lease_expires_at: string | null;
    created_at: string;
  };
  task_trigger_api_ids: {
    api_id: Generated<number>;
    trigger_id: string;
  };
  trigger_api_ids: {
    api_id: Generated<number>;
    task_trigger_id: string | null;
    asset_watcher_id: string | null;
    callback_id: string | null;
  };
  deadline_callback_triggers: {
    callback_id: string;
    dag_id: string;
    run_id: string;
    deadline_name: string;
    created_at: string;
  };
  deadline_callback_trigger_logs: {
    log_id: Generated<number>;
    callback_id: string;
    event: 'created' | 'claimed' | 'released' | 'fired' | 'failed' | 'message';
    message: string | null;
    created_at: string;
  };
  asset_watcher_trigger_logs: {
    log_id: Generated<number>;
    watcher_id: string;
    event: 'created' | 'claimed' | 'released' | 'fired' | 'failed' | 'message';
    message: string | null;
    created_at: string;
  };
  task_trigger_logs: {
    log_id: Generated<number>;
    trigger_id: string;
    event: 'created' | 'claimed' | 'released' | 'fired' | 'failed' | 'message';
    message: string | null;
    created_at: string;
  };
  hitl_details: {
    task_instance_id: string | null;
    dag_id: string;
    run_id: string;
    task_id: string;
    map_index: number;
    region_id: string | null;
    region_index: number | null;
    try_number: number;
    request_index: number;
    subject: string;
    options_json: string;
    body: string | null;
    defaults_json: string | null;
    multiple: number;
    params_json: string;
    assigned_users_json: string;
    created_at: string;
    responded_at: string | null;
    responded_by_json: string | null;
    chosen_options_json: string | null;
    params_input_json: string;
    timed_out: number;
  };
  asset_watchers: {
    watcher_id: string;
    asset_uri: string;
    asset_name: string | null;
    asset_extra_json: string;
    watcher_name: string;
    trigger_type: string;
    args_json: string;
    state: 'waiting' | 'running' | 'failed';
    consecutive_failures: number;
    next_attempt_at: string | null;
    error_json: string | null;
    lease_owner: string | null;
    triggerer_instance_id: string | null;
    lease_expires_at: string | null;
    created_at: string;
    updated_at: string;
  };
  component_heartbeats: {
    instance_id: string;
    component: 'scheduler' | 'triggerer' | 'dag_processor';
    hostname: string;
    started_at: string;
    heartbeat_at: string;
    stopped_at: string | null;
  };
  task_workloads: {
    workload_id: string;
    dag_id: string;
    run_id: string;
    task_id: string;
    executor: string;
    queue: string;
    map_index: number;
    try_number: number;
    bundle_name: string;
    bundle_version: string;
    payload: string;
    payload_upload_id: string | null;
    payload_chunk_count: number | null;
    payload_sha256: string | null;
    state: 'queued' | 'running' | 'cancelling' | 'succeeded' | 'failed' | 'cancelled';
    worker_id: string | null;
    lease_expires_at: string | null;
    result_payload: string | null;
    result_upload_id: string | null;
    result_chunk_count: number | null;
    result_payload_sha256: string | null;
    created_at: string;
    updated_at: string;
    finished_at: string | null;
  };
  task_workload_payload_chunks: {
    workload_id: string | null;
    upload_id: string;
    chunk_index: number;
    chunk_count: number;
    payload_sha256: string;
    payload_chunk: string;
    created_at: string;
  };
}

export interface XComRecord {
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly mapIndex: number;
  readonly regionId?: string | null;
  readonly regionIndex?: number | null;
  readonly key: string;
  readonly tryNumber: number;
  readonly value: unknown;
  readonly isDagResult?: boolean;
  readonly createdAt: Date;
}

