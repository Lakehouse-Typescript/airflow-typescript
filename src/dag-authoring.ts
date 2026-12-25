import { DAG } from './dag.js';
import type { DAGOptions } from './dag.js';
import { getLabeledDependency } from './edge-labels.js';
import { Task, TaskOutput, validateIdentifier } from './task.js';
import type { TaskControlFlow, TaskOptions } from './task.js';
import { getTaskGroupScope, withTaskGroupScope } from './task-group-context.js';
import { TaskGroup } from './task-group.js';
import type { TaskGroupLoopOptions, TaskGroupOptions } from './task-group.js';
import { TASK_GROUP_DEPENDENCY_REFERENCE } from './task-group-types.js';
import type { TaskDependency, TaskDependencyInput, TaskGroupDependency } from './task-group-types.js';
import type { TaskContext } from './types.js';

export type DagSpec = Omit<DAGOptions, 'dagId' | 'tasks'>;

export interface DagTaskOptions extends TaskOptions {
  readonly taskId?: string;
}

export type DagTaskValue<T> =
  | T
  | Task<T>
  | TaskOutput<T>
  | (T extends readonly unknown[]
    ? { readonly [K in keyof T]: DagTaskValue<T[K]> }
    : T extends object
      ? { readonly [K in keyof T]: DagTaskValue<T[K]> }
      : never);

export type DagTaskInputs<TArgs extends object> = {
  readonly [K in keyof TArgs]: DagTaskValue<TArgs[K]>;
};

export type DagTaskFactory<TArgs extends void | object, TReturn> = TArgs extends void
  ? () => Task<TReturn>
  : (inputs: DagTaskInputs<Extract<TArgs, object>>) => Task<TReturn>;

type DagTaskReference = Task<unknown> | TaskOutput<unknown>;
type DagTaskHandler<TArgs extends void | object, TReturn> =
  (args: TArgs) => TReturn | Promise<TReturn>;

export class DagBuilder {
  readonly dagId: string;
  readonly spec: DagSpec;

  readonly #tasks: Task<unknown>[] = [];
  readonly #dagNodes: (Task<unknown> | TaskGroup<unknown>)[] = [];
  readonly #tasksById = new Map<string, Task<unknown>>();
  readonly #factories = new Map<string, { called: boolean }>();
  readonly #conditions: DagCondition[] = [];
  readonly #branches: DagBranch[] = [];
  #builtDag: DAG | null = null;

  constructor(dagId: string, spec: DagSpec = {}) {
    validateIdentifier('DAG ID', dagId);
    this.dagId = dagId;
    this.spec = Object.freeze({ ...spec });
  }

  get taskIds(): readonly string[] {
    return Object.freeze(this.#tasks.map((task) => task.taskId));
  }

  task<TReturn>(
    taskId: string,
    handler: DagTaskHandler<void, TReturn>,
    options?: TaskOptions,
  ): DagTaskFactory<void, TReturn>;
  task<TArgs extends object, TReturn>(
    taskId: string,
    handler: DagTaskHandler<TArgs, TReturn>,
    options?: TaskOptions,
  ): DagTaskFactory<TArgs, TReturn>;
  task<TReturn>(
    handler: DagTaskHandler<void, TReturn>,
    options?: DagTaskOptions,
  ): DagTaskFactory<void, TReturn>;
  task<TArgs extends object, TReturn>(
    handler: DagTaskHandler<TArgs, TReturn>,
    options?: DagTaskOptions,
  ): DagTaskFactory<TArgs, TReturn>;
  task<TArgs extends void | object, TReturn>(
    taskIdOrHandler: string | DagTaskHandler<TArgs, TReturn>,
    handlerOrOptions?: DagTaskHandler<TArgs, TReturn> | DagTaskOptions,
    options?: TaskOptions,
  ): DagTaskFactory<TArgs, TReturn> {
    this.assertBuilding();
    const handler = typeof taskIdOrHandler === 'string'
      ? handlerOrOptions as DagTaskHandler<TArgs, TReturn>
      : taskIdOrHandler;
    if (typeof handler !== 'function') {
      throw new TypeError('DagBuilder.task requires a task handler.');
    }
    const taskOptions = typeof taskIdOrHandler === 'string'
      ? options ?? {}
      : (handlerOrOptions as DagTaskOptions | undefined) ?? {};
    const taskId = resolveTaskId(
      typeof taskIdOrHandler === 'string' ? taskIdOrHandler : null,
      handler,
      taskOptions,
    );
    const taskGroupScope = getTaskGroupScope();
    const factoryTaskId = qualifyTaskId(taskId, taskGroupScope?.taskIdPrefix ?? null);
    this.#assertUnusedTaskId(factoryTaskId);
    this.#factories.set(factoryTaskId, { called: false });

    const factory = (...values: unknown[]): Task<TReturn> => {
      this.assertBuilding();
      if (values.length > 1) {
        throw new TypeError(`Task factory "${taskId}" takes one named input object.`);
      }
      const state = this.#factories.get(factoryTaskId);
      if (state === undefined) {
        throw new Error(`Task factory "${factoryTaskId}" does not belong to DagBuilder "${this.dagId}".`);
      }
      if (state.called) {
        throw new Error(`Task factory "${factoryTaskId}" of DagBuilder "${this.dagId}" can only be called once.`);
      }
      const createTask = () => this.#createTask(
          taskId,
          handler,
          values[0],
          taskOptions as TaskOptions,
          undefined,
          true,
          values.length === 1,
        );
      const task = taskGroupScope === null ? createTask() : withTaskGroupScope(taskGroupScope, createTask);
      state.called = true;
      return task;
    };
    return factory as DagTaskFactory<TArgs, TReturn>;
  }

  taskGroup(groupId: string, options?: TaskGroupOptions): DagTaskGroup {
    this.assertBuilding();
    validateDagAuthoringId('TaskGroup ID', groupId);
    const parentScope = getTaskGroupScope();
    const qualifiedGroupId = parentScope === null || parentScope.prefixGroupId === false
      ? groupId
      : `${parentScope.groupPath}.${groupId}`;
    if (qualifiedGroupId.length > 200) {
      throw new RangeError('Qualified TaskGroup ID must be at most 200 characters.');
    }
    let group!: TaskGroup<DagTaskGroup>;
    const reference = new DagTaskGroup(this, () => group);
    group = new TaskGroup(groupId, () => reference, options);
    if (group.parentGroupId === null) {
      this.#dagNodes.push(group);
    }
    return reference;
  }

  if(
    handler: DagTaskHandler<void, boolean>,
    options?: DagTaskOptions,
  ): DagCondition;
  if<TArgs extends object>(
    handler: DagTaskHandler<TArgs, boolean>,
    inputs: DagTaskInputs<TArgs>,
    options?: DagTaskOptions,
  ): DagCondition;
  if<TArgs extends void | object>(
    handler: DagTaskHandler<TArgs, boolean>,
    inputsOrOptions?: DagTaskInputs<object> | DagTaskOptions,
    maybeOptions?: DagTaskOptions,
  ): DagCondition {
    this.assertBuilding();
    if (typeof handler !== 'function') {
      throw new TypeError('DagBuilder.if requires a condition handler.');
    }
    const hasInputs = maybeOptions !== undefined || handler.length > 0 ||
      (inputsOrOptions !== undefined && !looksLikeDagTaskOptions(inputsOrOptions));
    const inputs = hasInputs ? inputsOrOptions : undefined;
    const options = maybeOptions ?? (hasInputs ? {} : inputsOrOptions as DagTaskOptions | undefined) ?? {};
    const taskId = resolveTaskId(null, handler, options);
    const task = this.#createTask(taskId, handler, inputs, options, {
      kind: 'condition',
      whenTrueTaskId: null,
      whenFalseTaskId: null,
    }, false, hasInputs);
    const condition = new DagCondition(this, task as Task<boolean>);
    this.#conditions.push(condition);
    return condition;
  }

  switch(
    handler: DagTaskHandler<void, Task<unknown>>,
    options?: DagTaskOptions,
  ): DagBranch;
  switch<TArgs extends object>(
    handler: DagTaskHandler<TArgs, Task<unknown>>,
    inputs: DagTaskInputs<TArgs>,
    options?: DagTaskOptions,
  ): DagBranch;
  switch<TArgs extends void | object>(
    handler: DagTaskHandler<TArgs, Task<unknown>>,
    inputsOrOptions?: DagTaskInputs<object> | DagTaskOptions,
    maybeOptions?: DagTaskOptions,
  ): DagBranch {
    this.assertBuilding();
    if (typeof handler !== 'function') {
      throw new TypeError('DagBuilder.switch requires a task-reference handler.');
    }
    const hasInputs = maybeOptions !== undefined || handler.length > 0 ||
      (inputsOrOptions !== undefined && !looksLikeDagTaskOptions(inputsOrOptions));
    const inputs = hasInputs ? inputsOrOptions : undefined;
    const options = maybeOptions ?? (hasInputs ? {} : inputsOrOptions as DagTaskOptions | undefined) ?? {};
    const taskId = resolveTaskId(null, handler, options);
    const branchTask = this.#createTask(
      taskId,
      async (args: TArgs) => {
        const selected = await handler(args);
        if (!(selected instanceof Task)) {
          throw new TypeError(`Switch task "${taskId}" must return a task from one of its cases.`);
        }
        if (this.#tasksById.get(selected.taskId) !== selected) {
          throw new TypeError(`Switch task "${taskId}" returned a task from another DagBuilder.`);
        }
        return selected.taskId;
      },
      inputs,
      options,
      { kind: 'switch', targetTaskIds: [] },
      false,
      hasInputs,
    );
    const branch = new DagBranch(this, branchTask as Task<string>);
    this.#branches.push(branch);
    return branch;
  }

  build(): DAG {
    if (this.#builtDag !== null) {
      return this.#builtDag;
    }
    for (const [taskId, factory] of this.#factories) {
      if (!factory.called) {
        throw new Error(`Task factory "${taskId}" of DagBuilder "${this.dagId}" was never called.`);
      }
    }
    for (const condition of this.#conditions) {
      condition.assertComplete();
    }
    for (const branch of this.#branches) {
      branch.assertComplete();
    }
    this.#builtDag = new DAG({ ...this.spec, dagId: this.dagId, tasks: [...this.#dagNodes] });
    return this.#builtDag;
  }

  /** @internal */
  assertOwnTask(task: Task<unknown>, role: string): Task<unknown> {
    this.assertBuilding();
    if (this.#tasksById.get(task.taskId) !== task) {
      throw new TypeError(`${role} "${task.taskId}" must belong to DagBuilder "${this.dagId}".`);
    }
    return task;
  }

  /** @internal */
  registerConditionTarget(task: Task<unknown>): void {
    this.assertOwnTask(task, 'Conditional branch task');
  }

  /** @internal */
  assertBuilding(): void {
    if (this.#builtDag !== null) {
      throw new Error(`DagBuilder "${this.dagId}" has already been built.`);
    }
  }

  #createTask<TArgs extends void | object, TReturn>(
    taskId: string,
    handler: DagTaskHandler<TArgs, TReturn>,
    inputs: unknown,
    options: DagTaskOptions | TaskOptions,
    controlFlow?: TaskControlFlow,
    allowReservedTaskId = false,
    expectsInputs = handler.length > 0,
  ): Task<TReturn> {
    const qualifiedTaskId = qualifyTaskId(taskId, getTaskGroupScope()?.taskIdPrefix ?? null);
    this.#assertUnusedTaskId(qualifiedTaskId, allowReservedTaskId);
    validateTaskFlowInputs(inputs, expectsInputs, qualifiedTaskId);
    const references = collectTaskReferences(inputs);
    const task = new Task<TReturn>(
      taskId,
      async (context: TaskContext) => {
        const resolvedInputs = await resolveTaskFlowValue(inputs, context);
        return handler(resolvedInputs as TArgs);
      },
      withoutTaskId(options),
      controlFlow === undefined ? {} : { controlFlow },
    );
    if (task.taskId !== qualifiedTaskId) {
      throw new Error(`Task factory ID "${qualifiedTaskId}" resolved to unexpected task ID "${task.taskId}".`);
    }
    const upstream = new Set<Task<unknown>>();
    for (const reference of references) {
      const upstreamTask = reference instanceof TaskOutput ? reference.task : reference;
      this.assertOwnTask(upstreamTask, 'Task input');
      if (upstreamTask === task) {
        throw new TypeError(`Task "${taskId}" cannot use its own output as an input.`);
      }
      upstream.add(upstreamTask);
    }
    if (upstream.size > 0) {
      task.dependsOn(...upstream);
    }
    this.#tasks.push(task);
    this.#tasksById.set(task.taskId, task as Task<unknown>);
    if (task.groupPath === null) {
      this.#dagNodes.push(task as Task<unknown>);
    }
    return task;
  }

  #assertUnusedTaskId(taskId: string, allowReservedTaskId = false): void {
    if (this.#tasksById.has(taskId) || (!allowReservedTaskId && this.#factories.has(taskId))) {
      throw new TypeError(`Task ID "${taskId}" is already declared in DagBuilder "${this.dagId}".`);
    }
  }
}

export class DagTaskGroup implements TaskGroupDependency {
  constructor(
    private readonly dag: DagBuilder,
    private readonly getGroup: () => TaskGroup<unknown>,
  ) {}

  get [TASK_GROUP_DEPENDENCY_REFERENCE](): TaskGroupDependency {
    return this.getGroup();
  }

  get groupId(): string {
    return this.getGroup().groupId;
  }

  get localGroupId(): string {
    return this.getGroup().localGroupId;
  }

  get parentGroupId(): string | null {
    return this.getGroup().parentGroupId;
  }

  get prefixGroupId(): boolean {
    return this.getGroup().prefixGroupId;
  }

  get tasks(): readonly Task<unknown>[] {
    return this.getGroup().tasks;
  }

  get rootTasks(): readonly Task<unknown>[] {
    return this.getGroup().rootTasks;
  }

  get leafTasks(): readonly Task<unknown>[] {
    return this.getGroup().leafTasks;
  }

  get tooltip(): string {
    return this.getGroup().tooltip;
  }

  get uiColor(): string {
    return this.getGroup().uiColor;
  }

  get uiFgColor(): string {
    return this.getGroup().uiFgColor;
  }

  get displayName(): string {
    return this.getGroup().displayName;
  }

  get defaultArgs(): Readonly<TaskOptions> {
    return this.getGroup().defaultArgs;
  }

  task<TReturn>(
    taskId: string,
    handler: DagTaskHandler<void, TReturn>,
    options?: TaskOptions,
  ): DagTaskFactory<void, TReturn>;
  task<TArgs extends object, TReturn>(
    taskId: string,
    handler: DagTaskHandler<TArgs, TReturn>,
    options?: TaskOptions,
  ): DagTaskFactory<TArgs, TReturn>;
  task<TReturn>(
    handler: DagTaskHandler<void, TReturn>,
    options?: DagTaskOptions,
  ): DagTaskFactory<void, TReturn>;
  task<TArgs extends object, TReturn>(
    handler: DagTaskHandler<TArgs, TReturn>,
    options?: DagTaskOptions,
  ): DagTaskFactory<TArgs, TReturn>;
  task<TArgs extends void | object, TReturn>(
    taskIdOrHandler: string | DagTaskHandler<TArgs, TReturn>,
    handlerOrOptions?: DagTaskHandler<TArgs, TReturn> | DagTaskOptions,
    options?: TaskOptions,
  ): DagTaskFactory<TArgs, TReturn> {
    this.dag.assertBuilding();
    const group = this.getGroup();
    const factory = group.withScope(() => {
      const declareTask = this.dag.task as unknown as (
        taskIdOrHandler: string | DagTaskHandler<TArgs, TReturn>,
        handlerOrOptions?: DagTaskHandler<TArgs, TReturn> | DagTaskOptions,
        options?: TaskOptions,
      ) => DagTaskFactory<TArgs, TReturn>;
      return declareTask.call(this.dag, taskIdOrHandler, handlerOrOptions, options);
    });
    return factory;
  }

  taskGroup(groupId: string, options?: TaskGroupOptions): DagTaskGroup {
    this.dag.assertBuilding();
    return this.getGroup().withScope(() => this.dag.taskGroup(groupId, options));
  }

  dependsOn(...dependencies: readonly TaskDependencyInput[]): this {
    this.getGroup().dependsOn(...dependencies);
    return this;
  }

  before(...downstream: readonly TaskDependencyInput[]): this {
    this.getGroup().before(...downstream);
    return this;
  }

  after(...upstream: readonly TaskDependencyInput[]): this {
    this.getGroup().after(...upstream);
    return this;
  }

  loop(options: TaskGroupLoopOptions): this {
    this.getGroup().loop(options);
    return this;
  }

  assertAvailableForDag(): void {
    this.getGroup().assertAvailableForDag();
  }
}

export class DagCondition {
  readonly task: Task<boolean>;
  #whenTrueTaskId: string | null = null;
  #whenFalseTaskId: string | null = null;

  constructor(private readonly dag: DagBuilder, task: Task<boolean>) {
    this.task = task;
  }

  then(reference: TaskDependencyInput): this {
    const task = getBranchTaskReference(reference, `Condition task "${this.task.taskId}"`);
    this.dag.registerConditionTarget(task);
    if (task === this.task) {
      throw new Error(`Condition task "${this.task.taskId}" cannot select itself.`);
    }
    if (this.#whenTrueTaskId !== null) {
      throw new Error(`Condition task "${this.task.taskId}" already has a true branch.`);
    }
    if (this.#whenFalseTaskId === task.taskId) {
      throw new Error(`Condition task "${this.task.taskId}" cannot use the same task for both branches.`);
    }
    this.#whenTrueTaskId = task.taskId;
    this.task.before(reference);
    this.#updateControlFlow();
    return this;
  }

  else(reference: TaskDependencyInput): this {
    const task = getBranchTaskReference(reference, `Condition task "${this.task.taskId}"`);
    this.dag.registerConditionTarget(task);
    if (task === this.task) {
      throw new Error(`Condition task "${this.task.taskId}" cannot select itself.`);
    }
    if (this.#whenTrueTaskId === null) {
      throw new Error(`Condition task "${this.task.taskId}" needs a true branch before its else branch.`);
    }
    if (this.#whenFalseTaskId !== null) {
      throw new Error(`Condition task "${this.task.taskId}" already has a false branch.`);
    }
    if (this.#whenTrueTaskId === task.taskId) {
      throw new Error(`Condition task "${this.task.taskId}" cannot use the same task for both branches.`);
    }
    this.#whenFalseTaskId = task.taskId;
    this.task.before(reference);
    this.#updateControlFlow();
    return this;
  }

  before(...downstream: readonly TaskDependencyInput[]): this {
    this.task.before(...downstream);
    return this;
  }

  after(...upstream: readonly TaskDependencyInput[]): this {
    this.task.after(...upstream);
    return this;
  }

  assertComplete(): void {
    if (this.#whenTrueTaskId === null) {
      throw new Error(`Condition task "${this.task.taskId}" has no true branch; call then(task).`);
    }
  }

  #updateControlFlow(): void {
    this.task.configureControlFlow({
      kind: 'condition',
      whenTrueTaskId: this.#whenTrueTaskId,
      whenFalseTaskId: this.#whenFalseTaskId,
    });
  }
}

export class DagBranch {
  readonly task: Task<string>;
  readonly #targetTaskIds: string[] = [];

  constructor(private readonly dag: DagBuilder, task: Task<string>) {
    this.task = task;
  }

  case(reference: TaskDependencyInput): this {
    const task = getBranchTaskReference(reference, `Switch task "${this.task.taskId}"`);
    this.dag.registerConditionTarget(task);
    if (task === this.task) {
      throw new Error(`Switch task "${this.task.taskId}" cannot select itself.`);
    }
    if (this.#targetTaskIds.includes(task.taskId)) {
      throw new Error(`Switch task "${this.task.taskId}" lists "${task.taskId}" more than once.`);
    }
    this.#targetTaskIds.push(task.taskId);
    this.task.before(reference);
    this.task.configureControlFlow({ kind: 'switch', targetTaskIds: this.#targetTaskIds });
    return this;
  }

  before(...downstream: readonly TaskDependencyInput[]): this {
    this.task.before(...downstream);
    return this;
  }

  after(...upstream: readonly TaskDependencyInput[]): this {
    this.task.after(...upstream);
    return this;
  }

  assertComplete(): void {
    if (this.#targetTaskIds.length === 0) {
      throw new Error(`Switch task "${this.task.taskId}" has no cases; call case(task).`);
    }
  }
}

function resolveTaskId(
  explicitTaskId: string | null,
  handler: Function,
  options: DagTaskOptions | TaskOptions,
): string {
  const optionTaskId = 'taskId' in options ? options.taskId : undefined;
  if (explicitTaskId !== null && optionTaskId !== undefined && explicitTaskId !== optionTaskId) {
    throw new TypeError('A task ID in DagBuilder.task arguments must match options.taskId.');
  }
  const taskId = explicitTaskId ?? optionTaskId ?? handler.name.trim();
  if (typeof taskId !== 'string' || taskId.length === 0) {
    throw new TypeError('An anonymous DagBuilder task handler needs options.taskId.');
  }
  validateIdentifier('Task ID', taskId);
  validateDagAuthoringId('Task ID', taskId);
  return taskId;
}

function validateDagAuthoringId(kind: string, value: string, maxLength?: number): void {
  if (typeof value !== 'string' || value.length === 0) {
    throw new TypeError(`${kind} must use only letters, numbers, dashes, and underscores.`);
  }
  const allowedCharacters = /^[A-Za-z0-9_-]+/u.exec(value);
  if (allowedCharacters?.[0] !== value) {
    throw new TypeError(`${kind} must use only letters, numbers, dashes, and underscores.`);
  }
  if (maxLength !== undefined && value.length > maxLength) {
    throw new RangeError(`${kind} must be at most ${maxLength} characters.`);
  }
}

function qualifyTaskId(taskId: string, taskIdPrefix: string | null): string {
  const qualifiedTaskId = taskIdPrefix === null ? taskId : `${taskIdPrefix}.${taskId}`;
  validateIdentifier('Task ID', qualifiedTaskId);
  return qualifiedTaskId;
}

function withoutTaskId(options: DagTaskOptions | TaskOptions): TaskOptions {
  if (!('taskId' in options)) {
    return options;
  }
  const { taskId: _taskId, ...taskOptions } = options;
  return taskOptions;
}

function collectTaskReferences(value: unknown): readonly DagTaskReference[] {
  const references: DagTaskReference[] = [];
  const active = new WeakSet<object>();
  const visit = (current: unknown): void => {
    if (current instanceof TaskOutput) {
      references.push(current);
      return;
    }
    if (current instanceof Task) {
      references.push(current);
      return;
    }
    if (Array.isArray(current)) {
      if (active.has(current)) {
        throw new TypeError('DagBuilder task inputs cannot contain circular values.');
      }
      active.add(current);
      try {
        current.forEach(visit);
      } finally {
        active.delete(current);
      }
      return;
    }
    if (isPlainRecord(current)) {
      if (active.has(current)) {
        throw new TypeError('DagBuilder task inputs cannot contain circular values.');
      }
      active.add(current);
      try {
        Object.values(current).forEach(visit);
      } finally {
        active.delete(current);
      }
    }
  };
  visit(value);
  return references;
}

async function resolveTaskFlowValue(value: unknown, context: TaskContext): Promise<unknown> {
  if (value instanceof TaskOutput) {
    return context.xcom.pullAsync(value.task.taskId, value.key);
  }
  if (value instanceof Task) {
    return context.xcom.pullAsync(value.taskId);
  }
  if (Array.isArray(value)) {
    return Promise.all(value.map((item) => resolveTaskFlowValue(item, context)));
  }
  if (isPlainRecord(value)) {
    const entries = await Promise.all(Object.entries(value).map(async ([key, item]) => [
      key,
      await resolveTaskFlowValue(item, context),
    ] as const));
    return Object.fromEntries(entries);
  }
  return value;
}

function isPlainRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function getBranchTaskReference(reference: TaskDependencyInput, role: string): Task<unknown> {
  const labeled = getLabeledDependency(reference);
  const nodes: readonly TaskDependency[] = labeled?.nodes ?? [reference as TaskDependency];
  const [target] = nodes;
  if (nodes.length !== 1 || !(target instanceof Task)) {
    throw new TypeError(`${role} must name exactly one task.`);
  }
  return target;
}

function validateTaskFlowInputs(inputs: unknown, expectsInputs: boolean, taskId: string): void {
  if (!expectsInputs) {
    if (inputs !== undefined) {
      throw new TypeError(`Task "${taskId}" has no input parameter.`);
    }
    return;
  }
  if (!isPlainRecord(inputs)) {
    throw new TypeError(`Task "${taskId}" inputs must be an object.`);
  }
}

const taskOptionNames = new Set([
  'taskId', 'taskDisplayName', 'operatorName', 'templateFields', 'mapIndexTemplate',
  'retries', 'retryDelayMs', 'retryExponentialBackoff', 'maxRetryDelayMs',
  'onExecuteCallback', 'onSuccessCallback', 'onFailureCallback', 'onRetryCallback',
  'onSkippedCallback', 'retryPolicy', 'executionTimeoutMs', 'triggerRule', 'setup',
  'dependsOnPast', 'waitForDownstream', 'ignoreFirstDependsOnPast',
  'teardown', 'onFailureFailDagRun', 'returnsDagResult', 'executor', 'queue', 'pool',
  'poolSlots', 'maxActiveTisPerDag', 'maxActiveTisPerDagRun', 'priorityWeight', 'weightRule',
  'inlets', 'outlets', 'extraLinks', 'params',
]);

function looksLikeDagTaskOptions(value: unknown): value is DagTaskOptions {
  if (!isPlainRecord(value)) {
    return false;
  }
  const keys = Object.keys(value);
  return keys.length === 0 || keys.some((key) => taskOptionNames.has(key));
}
