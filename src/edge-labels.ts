import type { TaskDependency } from './task-group-types.js';
import { isTaskDependencyNode, unwrapTaskGroupDependency } from './task-group-types.js';

export interface LabeledDependencyInfo {
  readonly label: string;
  readonly nodes: readonly TaskDependency[];
}

const labeledDependencies = new WeakMap<object, LabeledDependencyInfo>();
const outgoingEdgeLabels = new WeakMap<object, Map<object, string>>();
const incomingEdgeLabels = new WeakMap<object, Map<object, string>>();

export class LabeledDependency {
  constructor(label: string, nodes: readonly TaskDependency[]) {
    labeledDependencies.set(this, Object.freeze({
      label,
      nodes: Object.freeze([...nodes]),
    }));
    Object.freeze(this);
  }

  before(): never {
    throw new TypeError('A labeled dependency can only be passed to before(), after(), or dependsOn().');
  }

  after(): never {
    throw new TypeError('A labeled dependency can only be passed to before(), after(), or dependsOn().');
  }
}

export class Label {
  readonly #text: string;

  private constructor(text: string) {
    if (typeof text !== 'string') {
      throw new TypeError('Label.of() takes a string to name the edge with.');
    }
    if (text.trim() === '') {
      throw new TypeError(
        'Label.of() takes the text to put on the edge, not ' +
          (text === '' ? 'an empty string.' : 'a blank string.'),
      );
    }
    this.#text = text;
    Object.freeze(this);
  }

  static of(text: string): Label {
    return new Label(text);
  }

  on(node: TaskDependency, ...more: readonly TaskDependency[]): LabeledDependency {
    const nodes: TaskDependency[] = [];
    const seen = new Set<TaskDependency>();
    for (const candidate of [node, ...more] as readonly unknown[]) {
      if (!isTaskDependencyNode(candidate)) {
        throw new TypeError(`Label.of(${JSON.stringify(this.#text)}).on() takes a task or task group reference.`);
      }
      const dependency = unwrapTaskGroupDependency(candidate);
      if (!seen.has(dependency)) {
        seen.add(dependency);
        nodes.push(dependency);
      }
    }
    return new LabeledDependency(this.#text, nodes);
  }
}

export function getLabeledDependency(value: unknown): LabeledDependencyInfo | undefined {
  return typeof value === 'object' && value !== null ? labeledDependencies.get(value) : undefined;
}

export function recordEdgeLabel(upstream: TaskDependency, downstream: TaskDependency, label: string): void {
  let downstreamByNode = outgoingEdgeLabels.get(upstream);
  if (downstreamByNode === undefined) {
    downstreamByNode = new Map<object, string>();
    outgoingEdgeLabels.set(upstream, downstreamByNode);
  }
  downstreamByNode.set(downstream, label);

  let upstreamByNode = incomingEdgeLabels.get(downstream);
  if (upstreamByNode === undefined) {
    upstreamByNode = new Map<object, string>();
    incomingEdgeLabels.set(downstream, upstreamByNode);
  }
  upstreamByNode.set(upstream, label);
}

export function getEdgeLabelsFrom(upstream: TaskDependency): readonly (readonly [TaskDependency, string])[] {
  return Object.freeze(
    [...(outgoingEdgeLabels.get(upstream) ?? new Map<object, string>())]
      .map(([downstream, label]) => Object.freeze([downstream as TaskDependency, label] as const)),
  );
}

export function replaceLabeledNode(previous: TaskDependency, next: TaskDependency): void {
  for (const [downstream, label] of getEdgeLabelsFrom(previous)) {
    removeEdgeLabel(previous, downstream);
    recordEdgeLabel(next, downstream, label);
  }
  for (const [upstream, label] of getEdgeLabelsTo(previous)) {
    removeEdgeLabel(upstream, previous);
    recordEdgeLabel(upstream, next, label);
  }
}

export function replaceUpstreamEdgeLabel(
  previousUpstream: TaskDependency,
  downstream: TaskDependency,
  nextUpstream: TaskDependency,
): void {
  const label = outgoingEdgeLabels.get(previousUpstream)?.get(downstream);
  if (label === undefined) {
    return;
  }
  removeEdgeLabel(previousUpstream, downstream);
  recordEdgeLabel(nextUpstream, downstream, label);
}

export function getEdgeLabelsTo(downstream: TaskDependency): readonly (readonly [TaskDependency, string])[] {
  return Object.freeze(
    [...(incomingEdgeLabels.get(downstream) ?? new Map<object, string>())]
      .map(([upstream, label]) => Object.freeze([upstream as TaskDependency, label] as const)),
  );
}

function removeEdgeLabel(upstream: TaskDependency, downstream: TaskDependency): void {
  outgoingEdgeLabels.get(upstream)?.delete(downstream);
  incomingEdgeLabels.get(downstream)?.delete(upstream);
}
