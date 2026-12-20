export type WaitPolicyDefinition =
  | { readonly type: 'wait_for_all' }
  | { readonly type: 'minimum_count'; readonly count: number };

export interface PartitionSatisfaction {
  readonly satisfied: boolean;
  readonly unreachable: boolean;
  readonly unreachableReason: string | null;
}

export abstract class WaitPolicy {
  abstract readonly type: WaitPolicyDefinition['type'];

  abstract evaluate(
    matchedKeys: ReadonlySet<string>,
    expectedKeys: ReadonlySet<string>,
  ): PartitionSatisfaction;

  abstract toDefinition(): WaitPolicyDefinition;
}

export class WaitForAll extends WaitPolicy {
  readonly type = 'wait_for_all' as const;

  evaluate(
    matchedKeys: ReadonlySet<string>,
    expectedKeys: ReadonlySet<string>,
  ): PartitionSatisfaction {
    for (const key of expectedKeys) {
      if (!matchedKeys.has(key)) {
        return Object.freeze({ satisfied: false, unreachable: false, unreachableReason: null });
      }
    }
    return Object.freeze({ satisfied: true, unreachable: false, unreachableReason: null });
  }

  toDefinition(): WaitPolicyDefinition {
    return Object.freeze({ type: 'wait_for_all' });
  }
}

export class MinimumCount extends WaitPolicy {
  readonly type = 'minimum_count' as const;
  readonly count: number;

  constructor(count: number) {
    super();
    if (!Number.isSafeInteger(count) || count === 0) {
      throw new RangeError('MinimumCount requires a non-zero safe integer.');
    }
    this.count = count;
    Object.freeze(this);
  }

  evaluate(
    matchedKeys: ReadonlySet<string>,
    expectedKeys: ReadonlySet<string>,
  ): PartitionSatisfaction {
    const expectedCount = expectedKeys.size;
    const matchedCount = [...matchedKeys].filter((key) => expectedKeys.has(key)).length;
    const threshold = this.count > 0
      ? this.count
      : Math.max(0, expectedCount + this.count);
    const unreachable = this.count > expectedCount;
    return Object.freeze({
      satisfied: matchedCount >= threshold,
      unreachable,
      unreachableReason: unreachable
        ? 'MinimumCount(' + this.count + ') exceeds the window cardinality ' + expectedCount + '.'
        : null,
    });
  }

  toDefinition(): WaitPolicyDefinition {
    return Object.freeze({ type: 'minimum_count', count: this.count });
  }
}

export type BuiltInWaitPolicy = WaitForAll | MinimumCount;

export function deserializeWaitPolicy(definition: WaitPolicyDefinition): BuiltInWaitPolicy {
  switch (definition.type) {
    case 'wait_for_all':
      return new WaitForAll();
    case 'minimum_count':
      return new MinimumCount(definition.count);
  }
}
