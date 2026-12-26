import type { WeightRule } from './types.js';

interface WeightedTask {
  readonly priorityWeight?: number;
  readonly weightRule?: WeightRule;
}

interface WeightNode {
  readonly id: string;
  readonly weight: number;
  neighbors?: readonly WeightNode[];
  visitedBy?: WeightNode;
  total?: number;
}

function directionalWeight(
  task: (id: string) => WeightedTask | undefined,
  adjacent: (id: string) => readonly string[],
): (id: string) => number {
  const nodes = new Map<string, WeightNode>();
  function nodeFor(id: string): WeightNode {
    let node = nodes.get(id);
    if (node === undefined) {
      node = { id, weight: task(id)?.priorityWeight ?? 1 };
      nodes.set(id, node);
    }
    return node;
  }

  return (id) => {
    const root = nodeFor(id);
    if (root.total !== undefined) return root.total;

    // A single edge can reuse the entire remaining sum, regardless of the
    // neighbor's own weight rule. Keep raw totals until the final clamp.
    const path: WeightNode[] = [];
    let current = root;
    while (current.total === undefined && current.visitedBy !== root) {
      current.visitedBy = root;
      const next = current.neighbors ??= adjacent(current.id).map(nodeFor);
      if (next.length !== 1) break;
      path.push(current);
      current = next[0]!;
    }

    // Branches can rejoin. Visit each node once instead of adding overlapping
    // subtotals. The root is unique to this walk because its result is cached.
    let total = current.total ?? 0;
    if (current.total === undefined) {
      const pending = [current];
      while (pending.length > 0) {
        const node = pending.pop()!;
        total += node.weight;
        for (const neighbor of node.neighbors ??= adjacent(node.id).map(nodeFor)) {
          if (neighbor.visitedBy === root) continue;
          neighbor.visitedBy = root;
          pending.push(neighbor);
        }
      }
      current.total = total;
    }
    while (path.length > 0) {
      const node = path.pop()!;
      total += node.weight;
      node.total = total;
    }
    return total;
  };
}

export function createPriorityWeightLookup(
  task: (id: string) => WeightedTask | undefined,
  upstream: (id: string) => readonly string[],
  downstream: (id: string) => readonly string[],
): (id: string) => number {
  const upstreamWeight = directionalWeight(task, upstream);
  const downstreamWeight = directionalWeight(task, downstream);
  return (id) => {
    const node = task(id);
    if (node === undefined) return 1;
    const total = node.weightRule === 'absolute' ? node.priorityWeight ?? 1
      : node.weightRule === 'upstream' ? upstreamWeight(id) : downstreamWeight(id);
    return Math.min(2_147_483_647, Math.max(-2_147_483_648, total));
  };
}
