import type { DagDefinitionRecord, MetadataStore } from './storage/metadata-store.js';
import { AssetMaterializationError } from './error-definitions.js';


export { AssetMaterializationError } from './error-definitions.js';

export async function resolveAssetMaterializer(store: MetadataStore, assetId: number): Promise<DagDefinitionRecord> {
  const asset = await store.getAssetRecord(assetId);
  if (asset === null) throw new AssetMaterializationError('Asset with ID ' + assetId + ' was not found.', 404);
  const references = await store.listAssetDagReferencesForUris([asset.uri]);
  const dagIds = [...new Set(references.filter((reference) => reference.kind === 'outlet')
    .map((reference) => reference.dagId))];
  const producers: DagDefinitionRecord[] = [];
  for (const dagId of dagIds) {
    const dag = await store.getDagDefinitionRecord(dagId);
    if (dag === null || dag.isStale) continue;
    producers.push(dag);
    if (producers.length > 1) break;
  }
  if (producers.length === 0) throw new AssetMaterializationError('No DAG materializes asset with ID ' + assetId + '.', 404);
  if (producers.length > 1) throw new AssetMaterializationError('More than one DAG materializes asset with ID ' + assetId + '.', 409);
  return producers[0]!;
}
