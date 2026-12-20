import { extname } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { DAG_MODULE_EXTENSIONS, getYamlDagExtensions, getYamlDagsEnabled } from './config.js';
import type { MetadataStore } from './storage/metadata-store.js';

export interface DagReserializeResult {
  readonly bundleName: string;
  readonly fileCount: number;
  readonly state: 'empty' | 'preview' | 'queued' | 'processed' | 'pending';
  readonly importErrors: number | null;
}

export async function reserializeDags(
  store: MetadataStore,
  options: { readonly bundleNames?: readonly string[]; readonly dryRun?: boolean; readonly waitSeconds?: number },
): Promise<readonly DagReserializeResult[]> {
  if (options.waitSeconds !== undefined &&
      (!Number.isSafeInteger(options.waitSeconds) || options.waitSeconds < 1 || options.waitSeconds > 3600 || options.dryRun)) {
    throw new RangeError('The wait timeout must be from 1 through 3600 seconds and requires a write.');
  }
  const available = new Map<string, boolean>();
  for (let offset = 0; ; ) {
    const page = await store.listDagBundles({ limit: 500, offset });
    for (const bundle of page.items) available.set(bundle.name, bundle.active);
    offset += page.items.length;
    if (page.items.length === 0 || offset >= page.totalEntries) break;
  }
  const names = options.bundleNames === undefined
    ? [...available].filter(([, active]) => active).map(([name]) => name) : [...new Set(options.bundleNames)];
  for (const name of names) {
    if (available.get(name) !== true) throw new Error('Active DAG bundle "' + name + '" was not found.');
  }

  const yamlExtensions = getYamlDagsEnabled() ? getYamlDagExtensions() : new Set<string>();
  const plans = new Map<string, readonly string[]>();
  for (const name of names) {
    const files: string[] = [];
    for (let offset = 0; ; ) {
      const page = await store.listDagBundleFiles(name, { limit: 10000, offset });
      if (page === null) throw new Error('DAG bundle "' + name + '" was not found.');
      for (const file of page.items) {
        const extension = extname(file.relativeFileloc).toLowerCase();
        if (DAG_MODULE_EXTENSIONS.has(extension) || yamlExtensions.has(extension)) files.push(file.relativeFileloc);
      }
      offset += page.items.length;
      if (page.items.length === 0 || offset >= page.totalEntries) break;
    }
    plans.set(name, files);
  }

  if (options.dryRun) return [...plans].map(([bundleName, files]) => ({
    bundleName, fileCount: files.length, state: files.length === 0 ? 'empty' : 'preview', importErrors: null,
  }));
  for (const [name, files] of plans) {
    if (files.length > 0) await store.enqueueDagFileReparseRequests(name, files);
  }
  if (options.waitSeconds === undefined) return [...plans].map(([bundleName, files]) => ({
    bundleName, fileCount: files.length, state: files.length === 0 ? 'empty' : 'queued', importErrors: null,
  }));

  const deadline = Date.now() + options.waitSeconds * 1000;
  const pending = new Set<string>();
  do {
    pending.clear();
    for (const [name, files] of plans) {
      if (files.length === 0) continue;
      const requested = new Set(files);
      const queued = await store.listDagFileReparseRequests(name);
      if (queued.some((request) => requested.has(request.relativeFileloc))) pending.add(name);
    }
    if (pending.size === 0 || Date.now() >= deadline) break;
    await delay(Math.min(500, Math.max(1, deadline - Date.now())));
  } while (true);

  const results: DagReserializeResult[] = [];
  for (const [bundleName, files] of plans) {
    const bundle = await store.getDagBundle(bundleName);
    results.push({
      bundleName, fileCount: files.length,
      state: files.length === 0 ? 'empty' : pending.has(bundleName) ? 'pending' : 'processed',
      importErrors: pending.has(bundleName) ? null : bundle?.importErrorCount ?? null,
    });
  }
  return results;
}
