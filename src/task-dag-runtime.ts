import type { DAG } from './dag.js';
import type { Timetable } from './timetable/types.js';
import type { TaskContext } from './types.js';

export interface TaskDagRuntime {
  readonly timetable: Timetable | null;
  readonly timezone: string;
  readonly downstreamTaskIds: readonly string[];
}

const contexts = new WeakMap<TaskContext, TaskDagRuntime>();
const graphs = new WeakMap<DAG, ReadonlyMap<string, readonly string[]>>();

export function taskDagRuntime(dag: DAG, taskId: string): TaskDagRuntime {
  let graph = graphs.get(dag);
  if (graph === undefined) {
    const children = new Map(dag.tasks.map((task) => [task.taskId, [] as string[]]));
    for (const task of dag.tasks) {
      for (const upstream of task.upstreamTasks) children.get(upstream.taskId)?.push(task.taskId);
    }
    graph = new Map([...children].map(([id, ids]) => [id, Object.freeze(ids)]));
    graphs.set(dag, graph);
  }
  return Object.freeze({
    timetable: dag.timetable, timezone: dag.timezone, downstreamTaskIds: graph.get(taskId) ?? Object.freeze([]),
  });
}

export function setTaskDagRuntime(context: TaskContext, runtime: TaskDagRuntime): void {
  contexts.set(context, runtime);
}

export function getTaskDagRuntime(context: TaskContext): TaskDagRuntime {
  const runtime = contexts.get(context);
  if (runtime === undefined) throw new Error('This task requires its DAG runtime.');
  return runtime;
}
