import { readFile } from 'node:fs/promises';

const summary = JSON.parse(await readFile(new URL('../coverage/coverage-summary.json', import.meta.url), 'utf8'));
const { covered, total, pct } = summary.total.lines;
console.log(`Line coverage: ${pct}% (${covered}/${total})`);
if (total === 0 || covered * 100 < total * 99) {
  console.error('The 99% line coverage target has not been reached.');
  process.exitCode = 1;
}
