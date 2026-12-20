import type {
  DagRunDeadlineRecord,
  DagRunSchedulingScope,
  DueDagRunDeadlineCursor,
  MetadataStore,
} from './storage/metadata-store.js';

export class DeadlinePoller {
  #after: DueDagRunDeadlineCursor | undefined;
  #throughRunId: number | undefined;
  #throughTime: Date | undefined;

  constructor(
    private readonly store: MetadataStore,
    private readonly callbackKind: 'sync' | 'async',
    private readonly teamScope?: string | null,
  ) {}

  async poll(
    now: Date,
    limit: number,
    leaseNow: Date,
    scope?: DagRunSchedulingScope,
    bundleBackedOnly = false,
  ): Promise<readonly DagRunDeadlineRecord[]> {
    this.#throughRunId ??= await this.store.getDagRunHighWaterMark();
    this.#throughTime ??= new Date(now.getTime());
    if (this.#throughRunId === 0) {
      this.#reset();
      return [];
    }
    const deadlines = await this.store.listDueDagRunDeadlines(this.callbackKind, this.#throughTime, limit, leaseNow, scope, {
      throughRunId: this.#throughRunId,
      ...(this.#after === undefined ? {} : { after: this.#after }),
      ...(bundleBackedOnly ? { bundleBackedOnly: true } : {}),
      ...(this.teamScope === undefined ? {} : { teamScope: this.teamScope }),
    });
    if (deadlines.length === 0 && this.#after !== undefined) {
      this.#reset();
      return this.poll(now, limit, leaseNow, scope, bundleBackedOnly);
    }
    const last = deadlines[deadlines.length - 1];
    if (deadlines.length < limit || last?.nextAttemptAt == null) {
      this.#reset();
    } else {
      this.#after = { nextAttemptAt: last.nextAttemptAt, dagId: last.dagId, runId: last.runId, name: last.name };
    }
    return deadlines;
  }

  #reset(): void {
    this.#after = undefined;
    this.#throughRunId = undefined;
    this.#throughTime = undefined;
  }
}
