import { getPendingPartitionedDagRunTimeouts } from './config.js';
import type { MetadataStore } from './storage/metadata-store.js';

const checkIntervalMs = 60_000;
const batchSize = 100;

export class AssetPartitionWaitMonitor {
  readonly #store: MetadataStore;
  readonly #checkedDagIds = new Set<string>();
  #lastAttemptAt: number | null = null;
  #cursor: string | null = null;

  constructor(store: MetadataStore) {
    this.#store = store;
  }

  async check(now: Date): Promise<readonly string[]> {
    const timestamp = now.getTime();
    if (this.#lastAttemptAt !== null && timestamp >= this.#lastAttemptAt &&
        timestamp - this.#lastAttemptAt < checkIntervalMs) {
      return [];
    }
    this.#lastAttemptAt = timestamp;
    const timeouts = getPendingPartitionedDagRunTimeouts();
    const configuredIds = Object.keys(timeouts);
    const configured = new Set(configuredIds);
    const unchecked = configuredIds.filter((id) => !this.#checkedDagIds.has(id)).slice(0, batchSize);
    const missing = await this.#store.listUnregisteredDagIds(unchecked);
    let batch = await this.#store.listPendingPartitionWarningDagIds(configuredIds, this.#cursor, batchSize);
    if (batch.length === 0 && this.#cursor !== null) {
      batch = await this.#store.listPendingPartitionWarningDagIds(configuredIds, null, batchSize);
    }
    if (batch.length > 0) {
      await this.#store.refreshPendingPartitionedDagWarnings(timeouts, now, batch);
    }
    this.#cursor = batch.length === batchSize ? batch.at(-1)! : null;
    for (const id of this.#checkedDagIds) {
      if (!configured.has(id)) this.#checkedDagIds.delete(id);
    }
    for (const id of unchecked) this.#checkedDagIds.add(id);
    return missing;
  }
}
