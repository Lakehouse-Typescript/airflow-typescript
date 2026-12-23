import { mappingInputOutputs, Task, TaskOutput, validateIdentifier, validateMappingParameterName } from './task.js';
import { getTaskGroupScope, withTaskGroupScope } from './task-group-context.js';
import type { TaskGroupScope } from './task-group-context.js';
import { isTaskGroupDependency } from './task-group-types.js';
import type { TaskDependency, TaskDependencyInput, TaskGroupDependency } from './task-group-types.js';
import type { TaskMappingInputDefinition, TaskMappingInputValue, TaskOptions } from './task.js';
import { TaskGroupInput } from './mapped-group-input.js';
import { TaskMappingExpression } from './mapping-expression.js';
import { getLabeledDependency, recordEdgeLabel } from './edge-labels.js';
import { LoopDecision, LoopNonConvergenceError } from './loops.js';
import type { LoopUntil } from './loops.js';

export interface TaskGroupOptions {
  readonly prefixGroupId?: boolean;
  readonly defaultArgs?: TaskOptions;
  readonly tooltip?: string;
  readonly uiColor?: string;
  readonly uiFgColor?: string;
  readonly displayName?: string;
}

export interface TaskGroupLoopOptions {
  readonly maxIterations: number;
  readonly until?: LoopUntil;
}

export interface TaskGroupLoopDefinition {
  readonly maxIterations: number;
  readonly gateTaskId: string;
  readonly terminalTaskId: string;
  readonly untilName: string | null;
}

export interface TaskGroupDefinition {
  readonly groupId: string;
  readonly parentGroupId: string | null;
  readonly localGroupId?: string;
  readonly prefixGroupId?: boolean;
  readonly taskIds: readonly string[];
  readonly childGroupIds: readonly string[];
  readonly tooltip: string;
  readonly uiColor: string;
  readonly uiFgColor: string;
  readonly displayName: string;
  readonly defaultArgs: Readonly<TaskOptions>;
  readonly loop: TaskGroupLoopDefinition | null;
  readonly mappingInputs?: readonly TaskMappingInputDefinition[];
  readonly mappingInputNames?: readonly string[];
}

type TaskGroupChild = Task<unknown> | TaskGroup<unknown>;

class MutableTaskGroupScope implements TaskGroupScope {
  readonly groupPath: string;
  readonly taskIdPrefix: string | null;
  readonly prefixGroupId: boolean;
  readonly taskDefaults: TaskOptions;
  readonly #children: TaskGroupChild[] = [];

  constructor(groupPath: string, prefixGroupId: boolean, taskDefaults: TaskOptions) {
    this.groupPath = groupPath;
    this.prefixGroupId = prefixGroupId;
    this.taskIdPrefix = prefixGroupId ? groupPath : null;
    this.taskDefaults = Object.freeze({ ...taskDefaults });
  }

  get children(): readonly TaskGroupChild[] {
    return this.#children;
  }

  registerTask(task: Task<unknown>): void {
    this.#children.push(task);
  }

  replaceTask(previous: Task<unknown>, next: Task<unknown>): void {
    const index = this.#children.indexOf(previous);
    if (index === -1) {
      throw new Error(`Task "${previous.taskId}" is not registered in its TaskGroup.`);
    }
    this.#children[index] = next;
  }

  registerGroup(group: TaskGroup<unknown>): void {
    this.#children.push(group);
  }
}

export class TaskGroup<T = unknown> implements TaskGroupDependency {
  readonly groupId: string;
  readonly localGroupId: string;
  readonly parentGroupId: string | null;
  readonly prefixGroupId: boolean;
  readonly value: T;
  readonly tooltip: string;
  readonly uiColor: string;
  readonly uiFgColor: string;
  readonly displayName: string;
  readonly defaultArgs: Readonly<TaskOptions>;

  readonly #scope: MutableTaskGroupScope;
  #loop: TaskGroupLoopDefinition | null = null;
  #mappingTask: Task<unknown> | null = null;
  #mappingInputNames: readonly string[] = [];
  #gateTask: Task<unknown> | null = null;
  #dagId: string | null = null;

  constructor(groupId: string, build: () => T, options: TaskGroupOptions = {}) {
    validateIdentifier('TaskGroup ID', groupId);
    if (typeof build !== 'function') {
      throw new TypeError(`TaskGroup "${groupId}" requires a builder function.`);
    }

    const parentScope = getTaskGroupScope();
    this.localGroupId = groupId;
    this.parentGroupId = parentScope?.groupPath ?? null;
    if (options.prefixGroupId !== undefined && typeof options.prefixGroupId !== 'boolean') {
      throw new TypeError('TaskGroup prefixGroupId must be a boolean.');
    }
    this.prefixGroupId = options.prefixGroupId ?? true;
    this.groupId = this.parentGroupId === null || parentScope?.prefixGroupId === false
      ? groupId
      : `${this.parentGroupId}.${groupId}`;
    validateIdentifier('Qualified TaskGroup ID', this.groupId);
    this.tooltip = options.tooltip ?? '';
    this.uiColor = options.uiColor ?? 'CornflowerBlue';
    this.uiFgColor = options.uiFgColor ?? '#000';
    this.displayName = options.displayName ?? groupId;
    for (const [name, value] of [
      ['tooltip', this.tooltip],
      ['uiColor', this.uiColor],
      ['uiFgColor', this.uiFgColor],
      ['displayName', this.displayName],
    ] as const) {
      if (typeof value !== 'string') {
        throw new TypeError(`TaskGroup ${name} must be a string.`);
      }
    }

    const defaultArgs = { ...(parentScope?.taskDefaults ?? {}), ...(options.defaultArgs ?? {}) };
    this.#scope = new MutableTaskGroupScope(this.groupId, this.prefixGroupId, defaultArgs);
    this.defaultArgs = this.#scope.taskDefaults;
    this.value = withTaskGroupScope(this.#scope, build);
    parentScope?.registerGroup(this);
    Object.freeze(this);
  }

  get childTasks(): readonly Task<unknown>[] {
    return this.#scope.children.filter((child): child is Task<unknown> => child instanceof Task);
  }

  get childGroups(): readonly TaskGroup<unknown>[] {
    return this.#scope.children.filter((child): child is TaskGroup<unknown> => child instanceof TaskGroup);
  }

  get tasks(): readonly Task<unknown>[] {
    const bodyTasks = this.#scope.children.flatMap((child) =>
      child instanceof Task ? [child] : child.tasks,
    );
    return this.#gateTask === null ? bodyTasks : [...bodyTasks, this.#gateTask];
  }

  get bodyTasks(): readonly Task<unknown>[] {
    return this.#scope.children.flatMap((child) =>
      child instanceof Task ? [child] : child.tasks,
    );
  }

  get loopDefinition(): TaskGroupLoopDefinition | null {
    return this.#loop;
  }

  /** @internal */
  get mappingTask(): Task<unknown> | null {
    return this.#mappingTask;
  }

  /** @internal */
  configureMapping(task: Task<unknown>, inputNames: readonly string[]): void {
    this.assertAvailableForDag();
    if (this.groups.some((group) => group.#mappingTask !== null || group.#loop !== null)) {
      throw new Error(`Mapped TaskGroup "${this.groupId}" cannot contain a mapped group or loop.`);
    }
    if (this.bodyTasks.some((child) => child.mappingInputs.length > 0 || child.groupMapping !== null)) {
      throw new Error(`Mapped TaskGroup "${this.groupId}" cannot contain mapped tasks.`);
    }
    const children = new Set(this.bodyTasks);
    if (task.mappingInputs.some((input) => mappingInputOutputs(input).some((output) => children.has(output.task)))) {
      throw new Error(`Mapped TaskGroup "${this.groupId}" cannot map over its own tasks.`);
    }
    this.#mappingTask = task;
    this.#mappingInputNames = Object.freeze([...inputNames]);
    const taskIds = Object.freeze([...children].map((child) => child.taskId));
    for (const child of children) child.setGroupMapping(this.groupId, task, taskIds, this.#mappingInputNames);
  }

  get loopGateTask(): Task<unknown> | null {
    return this.#gateTask;
  }

  get upstreamJoinId(): string {
    return `${this.groupId}.upstream_join_id`;
  }

  get downstreamJoinId(): string {
    return `${this.groupId}.downstream_join_id`;
  }

  get groups(): readonly TaskGroup<unknown>[] {
    return [this, ...this.childGroups.flatMap((child) => child.groups)];
  }

  /** @internal */
  withScope<T>(build: () => T): T {
    this.assertAvailableForDag();
    return withTaskGroupScope(this.#scope, build);
  }

  get rootTasks(): readonly Task<unknown>[] {
    const tasks = this.bodyTasks.filter((task) => !task.isTeardown);
    const included = new Set(tasks);
    return tasks.filter((task) => !task.upstreamTasks.some((upstream) => included.has(upstream)));
  }

  get leafTasks(): readonly Task<unknown>[] {
    if (this.#gateTask !== null) {
      return [this.#gateTask];
    }
    const tasks = this.tasks.filter((task) => !task.isTeardown);
    const included = new Set(tasks);
    const hasDownstream = new Set<Task<unknown>>();
    for (const task of tasks) {
      for (const upstream of task.upstreamTasks) {
        if (included.has(upstream)) {
          hasDownstream.add(upstream);
        }
      }
    }
    return tasks.filter((task) => !hasDownstream.has(task));
  }

  loop(options: TaskGroupLoopOptions): this {
    this.assertAvailableForDag();
    if (this.groups.some((group) => group.#mappingTask !== null)) {
      throw new Error(`TaskGroup loop "${this.groupId}" cannot contain a mapped group.`);
    }
    if (this.#loop !== null) {
      throw new Error(`TaskGroup "${this.groupId}" already has a loop definition.`);
    }
    if (!Number.isSafeInteger(options.maxIterations) || options.maxIterations < 1) {
      throw new RangeError('TaskGroup loop maxIterations must be a positive safe integer.');
    }
    if (options.until !== undefined && typeof options.until !== 'function') {
      throw new TypeError('TaskGroup loop until must be a function.');
    }
    for (const task of this.bodyTasks) {
      task.assertAvailableForDag();
    }

    const bodyTasks = this.bodyTasks;
    const terminalTasks = bodyTasks.filter((task) => !task.isTeardown &&
      !bodyTasks.some((candidate) => !candidate.isTeardown && candidate.upstreamTasks.includes(task)));
    if (terminalTasks.length !== 1) {
      throw new Error(
        `TaskGroup loop "${this.groupId}" must have exactly one terminal task before its gate; found ${terminalTasks.length}.`,
      );
    }
    if (this.groups.slice(1).some((group) => group.loopDefinition !== null)) {
      throw new Error(`TaskGroup loop "${this.groupId}" cannot contain another loop.`);
    }

    const untilName = options.until?.name.trim() || null;
    const preferredGateId = untilName !== null && /^[A-Za-z0-9_.-]+$/u.test(untilName)
      ? untilName
      : '__loop_gate';
    const occupiedIds = new Set(this.bodyTasks.map((task) => task.taskId));
    let gateLocalId = preferredGateId;
    let suffix = 1;
    const qualifiedGateId = (localId: string): string => this.#scope.taskIdPrefix === null
      ? localId
      : `${this.#scope.taskIdPrefix}.${localId}`;
    while (occupiedIds.has(qualifiedGateId(gateLocalId))) {
      gateLocalId = `${preferredGateId}__${suffix}`;
      suffix += 1;
    }
    validateIdentifier('Loop gate task ID', gateLocalId);

    const gateTask = new Task(
      gateLocalId,
      async (context) => {
        const loop = context.loop;
        if (loop === undefined) {
          throw new Error(`Loop gate "${this.groupId}.${gateLocalId}" ran without loop context.`);
        }
        if (options.until === undefined) {
          return new LoopDecision({ stop: loop.index >= loop.maxIterations });
        }
        const decision = await options.until(loop);
        if (typeof decision === 'boolean') {
          if (!decision && loop.index >= loop.maxIterations) {
            throw new LoopNonConvergenceError(this.groupId, loop.maxIterations, null);
          }
          return new LoopDecision({ stop: decision });
        }
        if (decision instanceof LoopDecision) {
          if (!decision.stop && loop.index >= loop.maxIterations) {
            throw new LoopNonConvergenceError(this.groupId, loop.maxIterations, decision.reason);
          }
          return decision;
        }
        throw new TypeError('TaskGroup loop until must return a boolean or LoopDecision.');
      },
      { doXcomPush: true, multipleOutputs: false },
      {
        taskGroupPath: this.groupId,
      taskIdPrefix: this.#scope.taskIdPrefix,
        taskGroupScope: this.#scope,
        registerInTaskGroup: false,
      },
    );
    gateTask.dependsOn(terminalTasks[0]!);
    this.#gateTask = gateTask;
    this.#loop = Object.freeze({
      maxIterations: options.maxIterations,
      gateTaskId: gateTask.taskId,
      terminalTaskId: terminalTasks[0]!.taskId,
      untilName,
    });
    return this;
  }

  dependsOn(...dependencies: readonly TaskDependencyInput[]): this {
    this.assertAvailableForDag();
    const upstreamTasks = new Set<Task<unknown>>();
    const includedTasks = new Set(this.tasks);
    const labeledEdges: { readonly upstream: TaskDependency; readonly label: string }[] = [];

    for (const dependencyInput of dependencies) {
      const labeled = getLabeledDependency(dependencyInput);
      const dependencyNodes = labeled?.nodes ?? [dependencyInput as TaskDependency];
      for (const dependency of dependencyNodes) {
        if (dependency instanceof Task) {
          dependency.assertAvailableForDag();
          upstreamTasks.add(dependency);
        } else if (isTaskGroupDependency(dependency)) {
          dependency.assertAvailableForDag();
          if (dependency === this) {
            throw new Error(`TaskGroup "${this.groupId}" cannot depend on itself.`);
          }
          for (const task of dependency.leafTasks) {
            upstreamTasks.add(task);
          }
        } else {
          throw new TypeError('TaskGroup dependencies must be tasks or TaskGroups.');
        }
        if (labeled !== undefined) {
          labeledEdges.push({ upstream: dependency, label: labeled.label });
        }
      }
    }

    for (const upstream of upstreamTasks) {
      if (includedTasks.has(upstream)) {
        throw new Error(`TaskGroup "${this.groupId}" cannot depend on one of its own tasks.`);
      }
    }

    for (const root of this.rootTasks) {
      root.dependsOn(...upstreamTasks);
    }
    for (const edge of labeledEdges) {
      recordEdgeLabel(edge.upstream, this, edge.label);
    }
    return this;
  }

  before(...downstream: readonly TaskDependencyInput[]): this {
    this.assertAvailableForDag();
    for (const dependencyInput of downstream) {
      const labeled = getLabeledDependency(dependencyInput);
      const downstreamNodes = labeled?.nodes ?? [dependencyInput as TaskDependency];
      for (const node of downstreamNodes) {
        node.dependsOn(this);
        if (labeled !== undefined) {
          recordEdgeLabel(this, node, labeled.label);
        }
      }
    }
    return this;
  }

  after(...upstream: readonly TaskDependencyInput[]): this {
    this.dependsOn(...upstream);
    return this;
  }

  /** @internal Checks that the group can be attached to a DAG. */
  assertAvailableForDag(): void {
    if (this.#dagId !== null) {
      throw new Error(`TaskGroup "${this.groupId}" is already part of DAG "${this.#dagId}".`);
    }
  }

  /** @internal */
  seal(dagId: string): void {
    this.assertAvailableForDag();
    this.#dagId = dagId;
  }

  toDefinition(): TaskGroupDefinition {
    const defaultArgs = { ...this.defaultArgs };
    delete defaultArgs.retryPolicy;
    delete defaultArgs.onExecuteCallback;
    delete defaultArgs.onSuccessCallback;
    delete defaultArgs.onFailureCallback;
    delete defaultArgs.onRetryCallback;
    delete defaultArgs.onSkippedCallback;
    delete defaultArgs.onRetryCallback;
    delete defaultArgs.onSkippedCallback;
    return Object.freeze({
      groupId: this.groupId,
      parentGroupId: this.parentGroupId,
      localGroupId: this.localGroupId,
      prefixGroupId: this.prefixGroupId,
      taskIds: Object.freeze([
        ...this.childTasks.map((task) => task.taskId),
        ...(this.#gateTask === null ? [] : [this.#gateTask.taskId]),
      ]),
      childGroupIds: Object.freeze(this.childGroups.map((group) => group.groupId)),
      tooltip: this.tooltip,
      uiColor: this.uiColor,
      uiFgColor: this.uiFgColor,
      displayName: this.displayName,
      defaultArgs: Object.freeze(defaultArgs),
      loop: this.#loop,
      ...(this.#mappingTask === null ? {} : {
        mappingInputs: this.#mappingTask.getMappingInputDefinitions(), mappingInputNames: this.#mappingInputNames,
      }),
    });
  }
}

export function taskGroup<T>(
  groupId: string,
  build: () => T,
  options: TaskGroupOptions = {},
): TaskGroup<T> {
  return new TaskGroup(groupId, build, options);
}

export function mappedTaskGroup<I extends Readonly<Record<string, TaskMappingInputValue>>, T>(
  groupId: string,
  inputs: I,
  build: (inputs: Readonly<Record<keyof I & string, TaskGroupInput>>) => T,
  options: TaskGroupOptions = {},
): TaskGroup<T> {
  const mappingTask = createGroupMappingTask(Object.values(inputs));
  const mapped = mappingTask.expand(inputs);
  return buildMappedTaskGroup(groupId, Object.keys(inputs) as (keyof I & string)[], build, options, mapped);
}

export function mappedTaskGroupKwargs<K extends string, T>(
  groupId: string,
  keys: readonly K[],
  inputs: readonly Readonly<Record<string, unknown>>[] | TaskOutput<unknown> | TaskMappingExpression,
  build: (inputs: Readonly<Record<K, TaskGroupInput>>) => T,
  options: TaskGroupOptions = {},
): TaskGroup<T> {
  if (keys.length === 0 || new Set(keys).size !== keys.length) {
    throw new TypeError('Mapped TaskGroup keyword names must be nonempty and unique.');
  }
  keys.forEach(validateMappingParameterName);
  const mappingTask = createGroupMappingTask([inputs]);
  return buildMappedTaskGroup(groupId, keys, build, options, mappingTask.expandKwargs(inputs));
}

function buildMappedTaskGroup<K extends string, T>(
  groupId: string,
  keys: readonly K[],
  build: (inputs: Readonly<Record<K, TaskGroupInput>>) => T,
  options: TaskGroupOptions,
  mappingTask: Task<unknown>,
): TaskGroup<T> {
  const group = new TaskGroup(groupId, () => {
    const scope = getTaskGroupScope()!;
    const references = Object.fromEntries(keys.map((name) =>
      [name, new TaskGroupInput(scope.groupPath, name)])) as Readonly<Record<K, TaskGroupInput>>;
    return build(references);
  }, options);
  group.configureMapping(mappingTask, keys);
  return group;
}

function createGroupMappingTask(inputs: readonly unknown[]): Task<unknown> {
  let id = '__group_mapping';
  const sourceIds = new Set<string>();
  for (const value of inputs) {
    if (value instanceof TaskOutput) sourceIds.add(value.task.taskId);
    if (value instanceof TaskMappingExpression) {
      for (const output of value.outputs()) sourceIds.add(output.task.taskId);
    }
  }
  while (sourceIds.has(id)) id += '_';
  return new Task(id, () => undefined, {}, {
    registerInTaskGroup: false, taskGroupScope: null,
  });
}
