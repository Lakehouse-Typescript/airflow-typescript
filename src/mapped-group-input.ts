export const MAPPED_GROUP_ARGUMENTS = '__airflowMappedGroupArguments';
const GROUP_INPUT = '__airflowMappedGroupInput';

export class TaskGroupInput {
  constructor(readonly groupId: string, readonly name: string) {
    Object.freeze(this);
  }

  toJSON(): unknown {
    return { [GROUP_INPUT]: [this.groupId, this.name] };
  }
}

/** @internal */
export function validateGroupInputs(value: unknown, groupId: string | null): void {
  if (Array.isArray(value)) {
    for (const item of value) validateGroupInputs(item, groupId);
  } else if (typeof value === 'object' && value !== null) {
    const record = value as Record<string, unknown>;
    const reference = record[GROUP_INPUT];
    if (Object.keys(record).length === 1 && Array.isArray(reference)) {
      if (groupId === null || reference[0] !== groupId || typeof reference[1] !== 'string') {
        throw new Error('Mapped task group input does not belong to this task group.');
      }
    } else {
      for (const item of Object.values(record)) validateGroupInputs(item, groupId);
    }
  }
}

/** @internal */
export function resolveGroupInputs(value: unknown, groupId: string, inputs: Readonly<Record<string, unknown>>): unknown {
  if (Array.isArray(value)) return value.map((item) => resolveGroupInputs(item, groupId, inputs));
  if (typeof value !== 'object' || value === null) return value;
  const record = value as Record<string, unknown>;
  const reference = record[GROUP_INPUT];
  if (Object.keys(record).length === 1 && Array.isArray(reference)) {
    const [owner, name] = reference;
    if (owner !== groupId || typeof name !== 'string' || !Object.hasOwn(inputs, name)) {
      throw new Error('Mapped task group input does not belong to this group.');
    }
    return structuredClone(inputs[name]);
  }
  return Object.fromEntries(Object.entries(record).map(([key, item]) => [key, resolveGroupInputs(item, groupId, inputs)]));
}
