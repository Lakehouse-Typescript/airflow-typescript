import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DagDirectorySource, DagProcessorService } from '../dist/index.js';
import { reserializeDags } from '../dist/dag-reserialize.js';

async function writable(path) {
  await chmod(path, 0o755);
  for (const entry of await readdir(path, { withFileTypes: true })) if (entry.isDirectory()) await writable(join(path, entry.name));
}

test('DAG reserialization previews, queues, waits and reports pending files', { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-reserialize-'));
  const root = join(directory, 'dags');
  const store = createSqliteMetadataStore(':memory:');
  const processor = new DagProcessorService({ metadataStore: store, dagSource: new DagDirectorySource({
    rootDir: root, bundleName: 'reports', bundleCacheDir: join(directory, 'cache'),
  }) });
  try {
    await mkdir(root);
    await writeFile(join(root, 'report.mjs'), `import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const dag = new DAG({ dagId: 'report', tasks: [task('work', () => 1)] });`);
    await writeFile(join(root, 'readme.txt'), 'Notes');
    await processor.runOnce();
    assert.deepEqual(await reserializeDags(store, { dryRun: true }), [
      { bundleName: 'reports', fileCount: 1, state: 'preview', importErrors: null },
    ]);
    await assert.rejects(reserializeDags(store, { bundleNames: ['missing'] }), /not found/);
    await assert.rejects(reserializeDags(store, { dryRun: true, waitSeconds: 1 }), /requires a write/);
    const queued = await reserializeDags(store, { bundleNames: ['reports', 'reports'] });
    assert.equal(queued[0].state, 'queued');
    assert.equal((await reserializeDags(store, { waitSeconds: 1 }))[0].state, 'pending');
    await processor.runOnce();
    assert.equal((await store.listDagFileReparseRequests('reports')).length, 0);
    const waiting = reserializeDags(store, { waitSeconds: 15 });
    for (let attempt = 0; attempt < 100 && (await store.listDagFileReparseRequests('reports')).length === 0; attempt++) {
      await delay(20);
    }
    await processor.runOnce();
    assert.equal((await waiting)[0].state, 'processed');
  } finally {
    await processor.stop(); await store.close(); await writable(directory); await rm(directory, { recursive: true, force: true });
  }
});
