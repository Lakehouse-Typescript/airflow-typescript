import { createHash } from 'node:crypto';
import type { ComponentJobRecord } from './storage/metadata-store.js';

export function componentJobId(instanceId: string): number {
  return createHash('sha256').update(instanceId).digest().readUIntBE(0, 6);
}

export function serializeComponentJobs(records: readonly ComponentJobRecord[]): readonly {
  readonly id: number;
  readonly dag_id: null;
  readonly state: string;
  readonly job_type: string;
  readonly start_date: string;
  readonly end_date: string | null;
  readonly latest_heartbeat: string;
  readonly executor_class: null;
  readonly hostname: string;
  readonly unixname: string | null;
  readonly team_names: readonly string[];
  readonly bundle_names: null;
  readonly dag_display_name: null;
}[] {
  const jobTypes = {
    scheduler: 'SchedulerJob',
    triggerer: 'TriggererJob',
    dag_processor: 'DagProcessorJob',
  } as const;
  const usedIds = new Set<number>();
  return Object.freeze([...records].sort((left, right) => left.instanceId.localeCompare(right.instanceId))
    .map((record) => {
      let id = componentJobId(record.instanceId);
      while (usedIds.has(id)) id = (id + 1) % (2 ** 48);
      usedIds.add(id);
      return Object.freeze({
        id,
        dag_id: null,
        state: record.stoppedAt === null ? 'running' : 'success',
        job_type: jobTypes[record.component],
        start_date: record.startedAt.toISOString(),
        end_date: record.stoppedAt?.toISOString() ?? null,
        latest_heartbeat: record.heartbeatAt.toISOString(),
        executor_class: null,
        hostname: record.hostname,
        unixname: process.env.USER ?? null,
        team_names: Object.freeze([]),
        bundle_names: null,
        dag_display_name: null,
      });
    }));
}
