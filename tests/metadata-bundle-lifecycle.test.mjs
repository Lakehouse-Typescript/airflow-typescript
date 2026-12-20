import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { gzipSync } from 'node:zlib';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';

function bundleSnapshot(bundleName, files) {
  const hash = createHash('sha256');
  const records = files.map(([path, text]) => {
    const name = Buffer.from(path);
    const content = Buffer.from(text);
    const nameLength = Buffer.alloc(4);
    const contentLength = Buffer.alloc(8);
    nameLength.writeUInt32BE(name.length);
    contentLength.writeBigUInt64BE(BigInt(content.length));
    hash.update(nameLength).update(name).update(contentLength).update(content);
    return { path, contents: content.toString('base64') };
  });
  return { bundleName, bundleVersion: hash.digest('hex'), archive: gzipSync(JSON.stringify(records)).toString('base64') };
}

test('bundle activation, immutable versions and file statistics follow metadata changes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const first = bundleSnapshot('first', [['a.mjs', 'first'], ['b.mjs', 'second'], ['notes.txt', 'notes']]);
  const second = bundleSnapshot('second', [['other.mjs', 'other']]);
  const date = new Date('2026-01-01T00:00:00Z');
  try {
    await store.saveDagBundleSnapshot(first, date);
    await store.saveDagBundleSnapshot(second, new Date(+date + 1000));
    await store.saveDagBundleSnapshot(first, new Date(+date + 2000));
    await assert.rejects(store.saveDagBundleSnapshot({ ...first, archive: 'changed' }), /immutable/);
    assert.equal((await store.getLatestDagBundleSnapshot('first')).lastRefreshed.getTime(), +date + 2000);
    await store.setActiveDagBundle('first');
    assert.equal((await store.getDagBundle('first')).active, true);
    assert.equal((await store.getDagBundle('second')).active, false);
    await store.setActiveDagBundle(null);
    assert.ok((await store.listDagBundles()).items.every((bundle) => !bundle.active));
    await store.setActiveDagBundle('second');
    assert.equal((await store.getDagBundle('second')).active, true);
    for (const field of ['name', 'version', 'last_refreshed', 'active', 'dag_count']) {
      const ascending = (await store.listDagBundles({ orderBy: [field, 'name'] })).items.map((bundle) => bundle.name);
      const descending = (await store.listDagBundles({ orderBy: ['-' + field, '-name'] })).items.map((bundle) => bundle.name);
      assert.deepEqual(descending, ascending.toReversed(), field);
    }

    const dag = new DAG({ dagId: 'bundle_dag', tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition(), date, {
      root: '/virtual', file: '/virtual/a.mjs', bundleName: first.bundleName, bundleVersion: first.bundleVersion,
    });
    await store.saveDagImportErrors(first.bundleName, first.bundleVersion, [
      { relativeFileloc: 'b.mjs', message: 'failed', stack: null },
    ], date);
    const files = await store.listDagBundleFiles('first', { orderBy: ['-dag_count', 'relative_fileloc'] });
    assert.deepEqual(files.items.map(({ relativeFileloc, dagCount, importErrorCount }) => [relativeFileloc, dagCount, importErrorCount]),
      [['a.mjs', 1, 0], ['b.mjs', 0, 1], ['notes.txt', 0, 0]]);
    assert.equal(files.items[0].lastParsedTime.getTime(), +date);
    assert.equal(files.items[1].lastParsedTime, null);
    const byParsed = await store.listDagBundleFiles('first', { orderBy: ['-last_parsed_time', 'relative_fileloc'] });
    assert.equal(byParsed.items[0].relativeFileloc, 'a.mjs');
    await store.db.updateTable('dags').set({ source_root: null }).where('dag_id', '=', dag.dagId).execute();
    assert.equal((await store.listDagBundleFiles('first')).items.find((file) => file.relativeFileloc === 'a.mjs').dagCount, 0);
    await store.db.updateTable('dags').set({ source_root: '/virtual', source_file: 'a.mjs' })
      .where('dag_id', '=', dag.dagId).execute();
    assert.equal((await store.listDagBundleFiles('first')).items.find((file) => file.relativeFileloc === 'a.mjs').dagCount, 0);
    assert.equal(await store.listDagBundleFiles('missing'), null);
    assert.deepEqual((await store.listDagBundles({ bundleNamePrefixPattern: 'fir', orderBy: ['-active'] })).items.map((b) => b.name), ['first']);

    await assert.rejects(store.setActiveDagBundle(''), /bundle name/);
    await assert.rejects(store.getDagBundle(''), /bundle name/);
    await assert.rejects(store.getLatestDagBundleSnapshot(''), /bundle name/);
    await assert.rejects(store.listDagBundleFiles('first', { orderBy: [] }), /sort fields/);
    await assert.rejects(store.listDagBundles({ orderBy: ['unknown'] }), /sort fields/);
    await assert.rejects(store.getDagBundleSnapshot('first', 'invalid'), /SHA-256/);
    await assert.rejects(store.saveDagBundleSnapshot({ ...first, bundleVersion: 'invalid' }), /invalid/);
    await assert.rejects(store.saveDagImportErrors('', first.bundleVersion, []), /bundle name/);
    await assert.rejects(store.saveDagImportErrors('first', 'invalid', []), /SHA-256/);
    await assert.rejects(store.saveDagImportErrors('first', first.bundleVersion, [], new Date(NaN)), /valid Date/);
    for (const relativeFileloc of ['', '/absolute', '../escape']) {
      await assert.rejects(store.saveDagImportErrors('first', first.bundleVersion, [{ relativeFileloc, message: 'bad', stack: null }]), /record is invalid/);
    }
    const error = { relativeFileloc: 'b.mjs', message: 'failed', stack: null };
    await assert.rejects(store.saveDagImportErrors('first', first.bundleVersion, [error, error]), /must be unique/);
  } finally { await store.close(); }
});
