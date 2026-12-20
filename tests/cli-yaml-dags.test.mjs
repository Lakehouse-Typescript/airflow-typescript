import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';

const execute = promisify(execFile);
const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));

test('run loads enabled YAML DAGs and explains importer settings', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-yaml-'));
  const file = join(directory, 'dag.yaml');
  const env = { ...process.env, AIRFLOW_TS_PROVIDER_CONFIG: undefined,
    AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS: undefined,
    AIRFLOW__DAG_PROCESSOR__YAML_DAG_EXTENSIONS: undefined };
  const run = (settings) => execute(process.execPath, [cli, 'run', file, '--run-id', 'run',
    '--database', 'sqlite:' + join(directory, 'metadata.db')], { env: { ...env, ...settings }, timeout: 30_000 });
  try {
    await writeFile(file, '$schema: https://airflow.apache.org/schemas/dag/2026-10-30.json\n' +
      'dag_id: yaml_cli\ntasks:\n  - id: work\n    uses: EmptyOperator\n');
    await assert.rejects(run({ AIRFLOW__DAG_PROCESSOR__YAML_DAGS: 'false' }),
      (error) => error.code === 1 && /Enable YAML DAGs/.test(error.stderr));
    await assert.rejects(run({ AIRFLOW__DAG_PROCESSOR__YAML_DAGS: 'true',
      AIRFLOW__DAG_PROCESSOR__YAML_DAG_EXTENSIONS: '.dag' }),
    (error) => error.code === 1 && /Include this file extension/.test(error.stderr));
    const { stdout } = await run({ AIRFLOW__DAG_PROCESSOR__YAML_DAGS: 'true' });
    assert.match(stdout, /DAG yaml_cli run run: success/);
    assert.match(stdout, /work: success/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
