import { isAbsolute, relative, sep } from 'node:path';
import type { DagBundleSnapshot, DagImportError, LoadedDag } from './dag-directory.js';
import type { DagSourceConflictError, DagSourceLocation, MetadataStore } from './storage/metadata-store.js';

export async function getOwnedDagSourceIds(
  store: MetadataStore, publications: readonly { dagId: string; source: DagSourceLocation }[],
): Promise<Set<string>> {
  const groups = new Map<string, { source: DagSourceLocation; ids: string[] }>();
  for (const { dagId, source } of publications) {
    const key = JSON.stringify([source.root, source.bundleName ?? null]);
    const group = groups.get(key) ?? { source, ids: [] };
    group.ids.push(dagId);
    groups.set(key, group);
  }
  const owned = new Set<string>();
  for (const { source, ids } of groups.values()) {
    for (const id of await store.getOwnedDagDefinitionIds(ids, source)) owned.add(id);
  }
  return owned;
}

export function dagSourceLocation(
  root: string, loaded: LoadedDag, bundle: DagBundleSnapshot | null | undefined, sourceBundleName?: string,
): DagSourceLocation {
  const bundleName = bundle?.bundleName ?? sourceBundleName;
  if ((sourceBundleName !== undefined && bundleName !== sourceBundleName) ||
    (loaded.bundleName != null && loaded.bundleName !== bundleName) ||
    (bundle != null && loaded.bundleVersion != null && loaded.bundleVersion !== bundle.bundleVersion)) {
    throw new TypeError('DAG source and bundle snapshot versions must match.');
  }
  return {
    root,
    file: loaded.sourceFile,
    sourceLanguage: loaded.sourceLanguage ?? null,
    bundleName: bundleName ?? null,
    bundleVersion: loaded.bundleVersion ?? bundle?.bundleVersion ?? null,
  };
}

export function addDagSourceConflict(
  errors: Map<string, DagImportError>,
  root: string,
  file: string,
  conflict: DagSourceConflictError,
): void {
  const location = relative(root, file);
  if (location.length === 0 || location === '..' || location.startsWith('..' + sep) || isAbsolute(location)) return;
  const relativeFileloc = location.split(sep).join('/');
  const previous = errors.get(relativeFileloc);
  errors.set(relativeFileloc, Object.freeze({
    relativeFileloc,
    message: previous === undefined ? conflict.message : previous.message + '\n' + conflict.message,
    stack: previous?.stack ?? null,
  }));
}
