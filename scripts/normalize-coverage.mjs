import { readFile, readdir, writeFile } from 'node:fs/promises';
import { join, sep } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

export async function normalizeCoverage(directory, root) {
  const rootUrl = pathToFileURL(root.endsWith(sep) ? root : root + sep).href;
  const originalMappings = new Map();
  let discarded = 0;
  for (const name of await readdir(directory)) {
    if (!name.endsWith('.json')) continue;
    const file = join(directory, name);
    const report = JSON.parse(await readFile(file, 'utf8'));
    const cache = report['source-map-cache'] ?? {};
    const incompatible = new Set();
    for (const [url, entry] of Object.entries(cache)) {
      if (!url.startsWith(rootUrl) || !/^(?:providers\/[^/]+\/)?dist\/.*\.js(?:[?#]|$)/u.test(url.slice(rootUrl.length))) continue;
      const sources = entry?.data?.sources ?? [];
      if (sources.some((source) => source.startsWith(rootUrl) &&
        /^(?:providers\/[^/]+\/)?dist\/.*\.js(?:[?#]|$)/u.test(source.slice(rootUrl.length)))) {
        incompatible.add(url);
        continue;
      }
      const mapFile = fileURLToPath(url) + '.map';
      if (!originalMappings.has(mapFile)) {
        let mappings;
        try { mappings = JSON.parse(await readFile(mapFile, 'utf8')).mappings; }
        catch (error) { if (error.code !== 'ENOENT') throw error; }
        originalMappings.set(mapFile, mappings);
      }
      if (entry?.data?.mappings !== originalMappings.get(mapFile)) incompatible.add(url);
    }
    if (incompatible.size === 0) continue;
    const before = report.result.length;
    report.result = report.result.filter((script) => !incompatible.has(script.url));
    discarded += before - report.result.length;
    for (const url of incompatible) delete cache[url];
    await writeFile(file, JSON.stringify(report));
  }
  return discarded;
}
