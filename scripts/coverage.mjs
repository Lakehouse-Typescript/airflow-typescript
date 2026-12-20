import { spawn } from 'node:child_process';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { normalizeCoverage } from './normalize-coverage.mjs';

const root = resolve(fileURLToPath(new URL('..', import.meta.url)));
const raw = await mkdtemp(join(tmpdir(), 'airflow-coverage-'));
const require = createRequire(import.meta.url);

function run(args, env = process.env) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, { cwd: root, env, stdio: 'inherit' });
    child.once('error', reject);
    child.once('exit', (code) => resolve(code ?? 1));
  });
}

try {
  const tests = (await readdir(join(root, 'tests'))).filter((name) => name.endsWith('.test.mjs'))
    .sort().map((name) => join('tests', name));
  const testStatus = await run(['--test', '--test-concurrency=2', ...tests], { ...process.env, NODE_V8_COVERAGE: raw });
  // Transformed copies can share a URL with compiled files while using different offsets.
  const discarded = await normalizeCoverage(raw, root);
  if (discarded) console.log(`Ignored ${discarded} transformed coverage entries with incompatible source maps.`);
  const reportStatus = await run(['--max-old-space-size=8192', require.resolve('c8/bin/c8.js'), 'report', '--temp-directory', raw]);
  process.exitCode = testStatus || reportStatus;
} finally {
  await rm(raw, { recursive: true, force: true });
}
