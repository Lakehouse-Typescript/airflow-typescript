import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

for (const [failures, reportingFails] of [[1, false], [3, false], [1, true]]) {
  test(`persisted execution handles ${failures} scheduling read failure(s), reporting fails: ${reportingFails}`, { timeout: 20_000 }, async (t) => {
    const store = createSqliteMetadataStore(':memory:');
    const read = store.listTaskInstances.bind(store);
    let remaining = 0;
    let observed = 0;
    let reported = 0;
    const messages = [];
    t.mock.method(console, 'error', (...args) => messages.push(args.join(' ')));
    const dag = new DAG({ dagId: 'read_recovery', isPausedUponCreation: false, tasks: [
      task('work', () => { remaining = failures; return 'done'; }),
    ] });
    try {
      await store.saveDagDefinition(dag.toDefinition());
      const { record } = await createManualDagRun(store, {
        dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli',
      });
      store.listTaskInstances = async (...args) => {
        if (remaining > 0) {
          remaining--;
          observed++;
          throw new Error('Metadata read unavailable');
        }
        return read(...args);
      };
      const metrics = {
        increment(name) {
          if (name !== 'dagrun.scheduling_read_errors') return;
          reported++;
          if (reportingFails) throw new Error('Metrics unavailable');
        },
        decrement() {}, gauge() {}, timing() {}, close() {},
      };
      const execution = new LocalExecutor({ metadataStore: store, metrics }).runPersisted(dag, record);
      if (failures === 1) {
        const result = await execution;
        assert.equal(result.dagRun.state, 'success');
        assert.equal(result.taskInstances[0].result, 'done');
      } else {
        await assert.rejects(execution, /Metadata read unavailable/);
      }
      assert.equal(observed, failures);
      assert.ok(reported > 0);
      assert.ok(messages.some((message) => message.includes('Metadata read unavailable')));
    } finally {
      store.listTaskInstances = read;
      await store.close();
    }
  });
}
