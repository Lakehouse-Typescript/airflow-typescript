import assert from 'node:assert/strict';
import test from 'node:test';
import {
  asset, assetAlias, DAG, externalTaskMarker, externalTaskSensor, Label, task, taskGroup, triggerDagRunOperator,
} from '../dist/index.js';
import { renderDagDependenciesDot, renderDagDot } from '../dist/dag-graph.js';

test('DAG graphs include grouped tasks, labeled edges and cross-DAG dependencies', () => {
  const data = asset('test://data');
  const alias = assetAlias('updates');
  const produce = task('produce', () => 1, { outlets: [data, alias] });
  const inner = taskGroup('outer', () => taskGroup('inner', () => task('work', () => 1), { tooltip: 'Inner group' }),
    { tooltip: 'Outer group', uiColor: 'blue' });
  const finish = task('finish', () => 1, { taskDisplayName: 'Finish "report"' })
    .dependsOn(Label.of('ready').on(produce)).dependsOn(inner);
  const producer = new DAG({ dagId: 'producer', tasks: [produce, inner, finish] });
  const consumer = new DAG({ dagId: 'consumer', schedule: data.and(alias), tasks: [
    externalTaskSensor('sensor', { externalDagId: 'producer' }),
    externalTaskMarker('marker', { externalDagId: 'outside', externalTaskId: 'work' }),
    triggerDagRunOperator('trigger', { triggerDagId: 'other' }),
    triggerDagRunOperator('dynamic', { triggerDagId: '{{ params.target }}' }),
  ] });
  const dot = renderDagDot(producer.toDefinition());
  assert.match(dot, /subgraph "cluster:outer"/);
  assert.match(dot, /subgraph "cluster:outer.inner"/);
  assert.match(dot, /tooltip="Inner group"/);
  assert.match(dot, /color="blue"/);
  assert.match(dot, /Finish \\"report\\"/);
  assert.match(dot, /label="ready"/);
  const graph = renderDagDependenciesDot([producer.toDefinition(), consumer.toDefinition()]);
  assert.equal(graph.unresolved, 1);
  assert.match(graph.dot, /"producer" -> "consumer" \[label="test:\/\/data"\]/);
  assert.match(graph.dot, /"producer" -> "consumer" \[label="updates"\]/);
  assert.match(graph.dot, /"producer" -> "consumer" \[label="external task"\]/);
  assert.match(graph.dot, /"consumer" -> "outside" \[label="external marker"\]/);
  assert.match(graph.dot, /"consumer" -> "other" \[label="trigger"\]/);
  assert.match(graph.dot, /"outside" \[style=dashed\]/);
});
