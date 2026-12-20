import { TaskOutput } from './task.js';
import type { Task } from './task.js';

export type MappingTransform = (value: any) => unknown;
export type MappingSource = TaskOutput<unknown> | TaskMappingExpression | readonly unknown[];

type ExpressionNode =
  | { readonly kind: 'output'; readonly output: TaskOutput<unknown> }
  | { readonly kind: 'values'; readonly values: readonly unknown[] }
  | { readonly kind: 'map'; readonly source: ExpressionNode; readonly transform: MappingTransform | null }
  | { readonly kind: 'zip'; readonly sources: readonly ExpressionNode[]; readonly fill?: { readonly value: unknown } }
  | { readonly kind: 'concat'; readonly sources: readonly ExpressionNode[] };

export type MappingExpressionDefinition =
  | { readonly kind: 'output'; readonly taskId: string; readonly key: string }
  | { readonly kind: 'values'; readonly values: readonly unknown[] }
  | { readonly kind: 'map'; readonly source: MappingExpressionDefinition }
  | { readonly kind: 'zip'; readonly sources: readonly MappingExpressionDefinition[]; readonly fill?: { readonly value: unknown } }
  | { readonly kind: 'concat'; readonly sources: readonly MappingExpressionDefinition[] };

export type MappingPlan =
  | { readonly kind: 'value'; readonly value: unknown }
  | { readonly kind: 'tuple'; readonly items: readonly MappingPlan[] }
  | { readonly kind: 'map'; readonly path: readonly number[]; readonly input: MappingPlan };

export class TaskMappingExpression {
  /** @internal */
  readonly node: ExpressionNode;

  private constructor(node: ExpressionNode) {
    this.node = Object.freeze(node);
    Object.freeze(this);
  }

  static from(source: MappingSource): TaskMappingExpression {
    if (source instanceof TaskMappingExpression) return source;
    if (source instanceof TaskOutput) return new TaskMappingExpression({ kind: 'output', output: source });
    if (!Array.isArray(source)) throw new TypeError('A mapping source must be a task output or an array.');
    return new TaskMappingExpression({ kind: 'values', values: Object.freeze(structuredClone(source)) });
  }

  map(transform: MappingTransform): TaskMappingExpression {
    if (typeof transform !== 'function') throw new TypeError('A mapping transform must be a function.');
    return new TaskMappingExpression({ kind: 'map', source: this.node, transform });
  }

  zip(...others: readonly MappingSource[]): TaskMappingExpression {
    return new TaskMappingExpression({ kind: 'zip', sources: Object.freeze([this.node, ...others.map((s) => TaskMappingExpression.from(s).node)]) });
  }

  zipLongest(fillValue: unknown, ...others: readonly MappingSource[]): TaskMappingExpression {
    return new TaskMappingExpression({
      kind: 'zip', sources: Object.freeze([this.node, ...others.map((s) => TaskMappingExpression.from(s).node)]),
      fill: Object.freeze({ value: structuredClone(fillValue) }),
    });
  }

  concat(...others: readonly MappingSource[]): TaskMappingExpression {
    return new TaskMappingExpression({ kind: 'concat', sources: Object.freeze([this.node, ...others.map((s) => TaskMappingExpression.from(s).node)]) });
  }

  /** @internal */
  outputs(): readonly TaskOutput<unknown>[] {
    const result: TaskOutput<unknown>[] = [];
    const visit = (node: ExpressionNode): void => {
      if (node.kind === 'output') result.push(node.output);
      else if (node.kind === 'map') visit(node.source);
      else if (node.kind === 'zip' || node.kind === 'concat') node.sources.forEach(visit);
    };
    visit(this.node);
    return result;
  }

  /** @internal */
  definition(): MappingExpressionDefinition {
    const encode = (node: ExpressionNode): MappingExpressionDefinition => {
      switch (node.kind) {
        case 'output': return { kind: 'output', taskId: node.output.task.taskId, key: node.output.key };
        case 'values': return { kind: 'values', values: node.values };
        case 'map': return { kind: 'map', source: encode(node.source) };
        case 'zip': return { kind: 'zip', sources: node.sources.map(encode), ...(node.fill === undefined ? {} : { fill: node.fill }) };
        case 'concat': return { kind: 'concat', sources: node.sources.map(encode) };
      }
    };
    return encode(this.node);
  }

  /** @internal */
  static fromDefinition(definition: MappingExpressionDefinition, tasks: ReadonlyMap<string, Task<unknown>>): TaskMappingExpression {
    const decode = (node: MappingExpressionDefinition): ExpressionNode => {
      switch (node.kind) {
        case 'output': {
          const task = tasks.get(node.taskId);
          if (task === undefined) throw new Error(`Mapping refers to missing task "${node.taskId}".`);
          return { kind: 'output', output: new TaskOutput(task, node.key) };
        }
        case 'values': return { kind: 'values', values: node.values };
        case 'map': return { kind: 'map', source: decode(node.source), transform: null };
        case 'zip': return { kind: 'zip', sources: node.sources.map(decode), ...(node.fill === undefined ? {} : { fill: node.fill }) };
        case 'concat': return { kind: 'concat', sources: node.sources.map(decode) };
      }
    };
    return new TaskMappingExpression(decode(definition));
  }

  /** @internal */
  plans(readOutput: (output: TaskOutput<unknown>) => unknown, limit: number): readonly MappingPlan[] {
    type Source = { readonly length: number; at(index: number): MappingPlan };
    const build = (node: ExpressionNode, path: readonly number[]): Source => {
      if (node.kind === 'output' || node.kind === 'values') {
        const value = node.kind === 'output' ? readOutput(node.output) : node.values;
        const values = Array.isArray(value) ? value : value !== null && typeof value === 'object' &&
          (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null)
          ? Object.entries(value) : null;
        if (values === null) throw new TypeError('A mapping expression expects an array or object.');
        return { length: values.length, at: (index) => ({ kind: 'value', value: values[index] }) };
      }
      if (node.kind === 'map') {
        const source = build(node.source, [...path, 0]);
        return { length: source.length, at: (index) => ({ kind: 'map', path, input: source.at(index) }) };
      }
      const sources = node.sources.map((source, index) => build(source, [...path, index]));
      if (node.kind === 'zip') {
        const lengths = sources.map((source) => source.length);
        const length = node.fill === undefined ? Math.min(...lengths) : Math.max(...lengths);
        return { length, at: (index) => ({
          kind: 'tuple', items: sources.map((source) => index < source.length
            ? source.at(index) : { kind: 'value', value: node.fill?.value }),
        }) };
      }
      return {
        length: sources.reduce((sum, source) => sum + source.length, 0),
        at(index) {
          for (const source of sources) {
            if (index < source.length) return source.at(index);
            index -= source.length;
          }
          throw new RangeError('Mapping index is out of range.');
        },
      };
    };
    const source = build(this.node, []);
    if (source.length > limit) throw new RangeError(`Mapping expression exceeds the maximum length of ${limit}.`);
    return Array.from({ length: source.length }, (_, index) => source.at(index));
  }

  /** @internal */
  async evaluate(plan: MappingPlan): Promise<unknown> {
    if (plan.kind === 'value') return structuredClone(plan.value);
    if (plan.kind === 'tuple') return Promise.all(plan.items.map((item) => this.evaluate(item)));
    let node = this.node;
    for (const index of plan.path) {
      if (node.kind === 'map' && index === 0) node = node.source;
      else if ((node.kind === 'zip' || node.kind === 'concat') && node.sources[index] !== undefined) node = node.sources[index]!;
      else throw new TypeError('Invalid mapping transform path.');
    }
    if (node.kind !== 'map' || node.transform === null) throw new Error('Mapping transform is unavailable in this execution environment.');
    return await node.transform(await this.evaluate(plan.input));
  }
}
