import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('DAG filters apply wildcards, alternatives and literal punctuation', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const definitions = [
    ['filter_alpha', 'Daily [Ledger]'], ['filter_bravo', 'Daily Reports'], ['other', 'Weekly Reports'],
  ];
  const ids = (page) => page.items.map((item) => item.definition.dagId).sort();
  try {
    for (const [dagId, dagDisplayName] of definitions) {
      const dag = new DAG({ dagId, dagDisplayName, tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition());
    }
    const list = async (options) => ids(await store.listDagDefinitions(options));
    assert.deepEqual(await list({ dagDisplayNamePattern: '[Ledger]' }), ['filter_alpha']);
    assert.deepEqual(await list({ dagDisplayNamePattern: 'Dai%Rep_rts' }), ['filter_bravo']);
    assert.deepEqual(await list({ dagDisplayNamePattern: 'missing|~' }), ['filter_alpha', 'filter_bravo', 'other']);
    assert.deepEqual(await list({ dagIdPrefixPattern: 'filter!!!' }), ['filter_alpha', 'filter_bravo']);
    const schedule = async (options) => ids(await store.setDagSchedulingStateForFilter('draining', options));
    assert.deepEqual(await schedule({ dagIdPrefixPattern: 'filter!!!' }), ['filter_alpha', 'filter_bravo']);
    assert.deepEqual(await schedule({ dagIdPrefixPattern: '!!!' }), []);
    assert.deepEqual(await schedule({ dagIdPattern: '%' }), ['filter_alpha', 'filter_bravo', 'other']);
  } finally { await store.close(); }
});
