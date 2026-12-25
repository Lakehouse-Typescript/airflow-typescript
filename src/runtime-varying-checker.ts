import { parse } from 'acorn';
import type { Node } from 'acorn';

export type DagVersionInflationCheckLevel = 'off' | 'warning' | 'error';

interface RuntimeNode extends Node {
  readonly [key: string]: unknown;
}

interface RuntimeVaryingDiagnostic {
  readonly line: number;
  readonly code: string;
  readonly value: string;
}

interface ImportedSymbol {
  readonly moduleName: string;
  readonly importedName: string;
}

const dynamicGlobalCalls = new Set([
  'Date',
  'Date.now',
  'Math.random',
  'performance.now',
  'process.hrtime',
  'process.hrtime.bigint',
  'crypto.randomUUID',
  'crypto.randomBytes',
]);

export function getRuntimeVaryingValueMessage(
  source: string,
  checkLevel: DagVersionInflationCheckLevel,
): string | null {
  if (checkLevel === 'off') {
    return null;
  }
  try {
    const program = parse(source, {
      ecmaVersion: 'latest',
      sourceType: 'script',
      locations: true,
      allowAwaitOutsideFunction: true,
      allowImportExportEverywhere: true,
      allowReturnOutsideFunction: true,
    }) as unknown as RuntimeNode;
    const diagnostics = new RuntimeVaryingAnalyzer(source).analyze(program);
    return diagnostics.length === 0 ? null : formatRuntimeVaryingDiagnostics(diagnostics);
  } catch {
    return null;
  }
}

class RuntimeVaryingAnalyzer {
  readonly #source: string;
  readonly #varyingBindings = new Map<string, string>();
  readonly #moduleBindings = new Map<string, string>();
  readonly #namespaceImports = new Map<string, string>();
  readonly #namedImports = new Map<string, ImportedSymbol>();
  readonly #diagnostics = new Map<number, RuntimeVaryingDiagnostic>();

  constructor(source: string) {
    this.#source = source;
  }

  analyze(program: RuntimeNode): readonly RuntimeVaryingDiagnostic[] {
    this.#visit(program);
    return Object.freeze([...this.#diagnostics.values()].sort((left, right) => left.line - right.line));
  }

  #visit(node: RuntimeNode, skipFunctions = false): void {
    if (node.type === 'ImportDeclaration') {
      this.#registerImport(node);
      return;
    }
    if (isFunctionLikeNode(node)) {
      if (!skipFunctions) {
        const body = getNode(node, 'body');
        if (body !== null) {
          this.#visitFunction(body);
        }
      }
      return;
    }
    if (node.type === 'ForOfStatement') {
      this.#visitForOf(node);
      return;
    }
    if (node.type === 'VariableDeclarator') {
      this.#registerRequireBinding(node);
      this.#trackVaryingBinding(node);
      this.#visitChildren(node, skipFunctions);
      return;
    }
    if (node.type === 'CallExpression' || node.type === 'NewExpression') {
      this.#checkConstructor(node);
      const callee = getNode(node, 'callee');
      if (callee !== null) {
        this.#visit(callee, skipFunctions);
      }
      for (const argument of getNodes(node, 'arguments')) {
        this.#visit(argument, true);
      }
      return;
    }
    this.#visitChildren(node, skipFunctions);
  }

  #visitChildren(node: RuntimeNode, skipFunctions: boolean): void {
    for (const [key, value] of Object.entries(node)) {
      if (['type', 'start', 'end', 'loc', 'range'].includes(key)) {
        continue;
      }
      if (Array.isArray(value)) {
        for (const child of value) {
          if (isRuntimeNode(child)) {
            this.#visit(child, skipFunctions);
          }
        }
      } else if (isRuntimeNode(value)) {
        this.#visit(value, skipFunctions);
      }
    }
  }

  #visitFunction(body: RuntimeNode): void {
    const previousBindings = new Map(this.#varyingBindings);
    this.#visit(body);
    this.#varyingBindings.clear();
    for (const [name, value] of previousBindings) {
      this.#varyingBindings.set(name, value);
    }
  }

  #visitForOf(node: RuntimeNode): void {
    const left = getNode(node, 'left');
    const right = getNode(node, 'right');
    const target = left?.type === 'VariableDeclaration' ? getNode(getNodes(left, 'declarations')[0] ?? null, 'id') : left;
    const targetName = getIdentifierName(target);
    const previousValue = targetName === null ? undefined : this.#varyingBindings.get(targetName);
    const varyingSource = right === null ? null : this.#getVaryingSource(right);
    if (targetName !== null && varyingSource !== null) {
      this.#varyingBindings.set(targetName, varyingSource);
    }
    if (right !== null) {
      this.#visit(right);
    }
    const body = getNode(node, 'body');
    if (body !== null) {
      this.#visit(body);
    }
    if (targetName !== null) {
      if (previousValue === undefined) {
        this.#varyingBindings.delete(targetName);
      } else {
        this.#varyingBindings.set(targetName, previousValue);
      }
    }
  }

  #registerImport(node: RuntimeNode): void {
    const source = getNode(node, 'source');
    const moduleName = getString(source, 'value');
    if (moduleName === null) {
      return;
    }
    for (const specifier of getNodes(node, 'specifiers')) {
      const local = getIdentifierName(getNode(specifier, 'local'));
      if (local === null) {
        continue;
      }
      if (specifier.type === 'ImportNamespaceSpecifier') {
        this.#namespaceImports.set(local, moduleName);
      } else {
        const imported = getIdentifierName(getNode(specifier, 'imported')) ?? 'default';
        this.#namedImports.set(local, { moduleName, importedName: imported });
      }
    }
  }

  #registerRequireBinding(node: RuntimeNode): void {
    const value = getNode(node, 'init');
    const initializer = value?.type === 'ChainExpression' ? getNode(value, 'expression') : value;
    const member = initializer?.type === 'MemberExpression' ? initializer : null;
    const moduleCall = member === null ? initializer : getNode(member, 'object');
    const callee = moduleCall?.type === 'CallExpression' ? getNode(moduleCall, 'callee') : null;
    if (getIdentifierName(callee) !== 'require') {
      return;
    }
    const moduleName = getString(getNodes(moduleCall, 'arguments')[0] ?? null, 'value');
    if (moduleName === null) {
      return;
    }
    const binding = getNode(node, 'id');
    const bindingName = getIdentifierName(binding);
    if (member !== null) {
      const property = getNode(member, 'property');
      const imported = member.computed ? getString(property, 'value') : getIdentifierName(property);
      if (bindingName !== null && imported !== null) {
        this.#namedImports.set(bindingName, { moduleName, importedName: imported });
      }
      return;
    }
    if (bindingName !== null) {
      this.#moduleBindings.set(bindingName, moduleName);
      return;
    }
    if (binding?.type === 'ObjectPattern') {
      for (const property of getNodes(binding, 'properties')) {
        const local = getIdentifierName(getNode(property, 'value'));
        const imported = getIdentifierName(getNode(property, 'key'));
        if (local !== null && imported !== null) {
          this.#namedImports.set(local, { moduleName, importedName: imported });
        }
      }
    }
  }

  #trackVaryingBinding(node: RuntimeNode): void {
    const name = getIdentifierName(getNode(node, 'id'));
    if (name === null) {
      return;
    }
    const initializer = getNode(node, 'init');
    const value = initializer === null ? null : this.#getVaryingSource(initializer);
    if (value === null) {
      this.#varyingBindings.delete(name);
    } else {
      this.#varyingBindings.set(name, value);
    }
  }

  #checkConstructor(node: RuntimeNode): void {
    const callee = getNode(node, 'callee');
    if (callee === null || (!isDagConstructor(callee) && !isTaskConstructor(callee))) {
      return;
    }
    const value = this.#getVaryingSource(node);
    if (value === null) {
      return;
    }
    const line = node.loc === undefined || node.loc === null ? 1 : node.loc.start.line;
    const code = this.#source.slice(node.start, node.end).replace(/\s+/gu, ' ').slice(0, 500);
    this.#diagnostics.set(line, Object.freeze({ line, code, value }));
  }

  #getVaryingSource(node: RuntimeNode): string | null {
    if (isFunctionLikeNode(node)) {
      return null;
    }
    if (node.type === 'Identifier') {
      return typeof node.name === 'string' ? this.#varyingBindings.get(node.name) ?? null : null;
    }
    if (node.type === 'CallExpression' || node.type === 'NewExpression') {
      const callee = getNode(node, 'callee');
      if (callee !== null && this.#isVaryingCall(callee, node.type === 'NewExpression', getNodes(node, 'arguments'))) {
        return this.#source.slice(node.start, node.end);
      }
      const calleeSource = callee === null ? null : this.#getVaryingSource(callee);
      if (calleeSource !== null) {
        return calleeSource;
      }
      for (const argument of getNodes(node, 'arguments')) {
        const source = this.#getVaryingSource(argument);
        if (source !== null) {
          return source;
        }
      }
      return null;
    }
    if (node.type === 'MemberExpression') {
      return this.#getVaryingSource(getNode(node, 'object') ?? node) ??
        (node.computed ? this.#getVaryingSource(getNode(node, 'property') ?? node) : null);
    }
    if (node.type === 'ChainExpression') {
      return this.#getVaryingSource(getNode(node, 'expression') ?? node);
    }
    if (node.type === 'TemplateLiteral') {
      return this.#firstVarying(getNodes(node, 'expressions'));
    }
    if (node.type === 'BinaryExpression' || node.type === 'LogicalExpression') {
      return this.#getVaryingSource(getNode(node, 'left') ?? node) ??
        this.#getVaryingSource(getNode(node, 'right') ?? node);
    }
    if (node.type === 'ConditionalExpression') {
      return this.#firstVarying([
        getNode(node, 'test'),
        getNode(node, 'consequent'),
        getNode(node, 'alternate'),
      ]);
    }
    if (node.type === 'ArrayExpression' || node.type === 'SequenceExpression') {
      return this.#firstVarying(getNodes(node, node.type === 'ArrayExpression' ? 'elements' : 'expressions'));
    }
    if (node.type === 'ObjectExpression') {
      for (const property of getNodes(node, 'properties')) {
        if (property.type === 'SpreadElement') {
          const source = this.#getVaryingSource(getNode(property, 'argument') ?? property);
          if (source !== null) {
            return source;
          }
        } else {
          const source = this.#getVaryingSource(getNode(property, 'value') ?? property);
          if (source !== null) {
            return source;
          }
        }
      }
      return null;
    }
    if (node.type === 'UnaryExpression' || node.type === 'UpdateExpression' || node.type === 'AwaitExpression' ||
      node.type === 'SpreadElement' || node.type === 'AssignmentExpression') {
      return this.#getVaryingSource(getNode(node, node.type === 'AssignmentExpression' ? 'right' : 'argument') ?? node);
    }
    if (node.type === 'TaggedTemplateExpression') {
      return this.#getVaryingSource(getNode(node, 'tag') ?? node) ??
        this.#getVaryingSource(getNode(node, 'quasi') ?? node);
    }
    return null;
  }

  #firstVarying(nodes: readonly (RuntimeNode | null)[]): string | null {
    for (const node of nodes) {
      if (node !== null) {
        const source = this.#getVaryingSource(node);
        if (source !== null) {
          return source;
        }
      }
    }
    return null;
  }

  #isVaryingCall(
    callee: RuntimeNode,
    isNewExpression: boolean,
    arguments_: readonly RuntimeNode[],
  ): boolean {
    const name = getExpressionName(callee);
    if (name === null) {
      const direct = this.#isDynamicRequireCall(callee);
      return direct;
    }
    if (isNewExpression && (name === 'Date' || name.endsWith('.Date')) &&
      (arguments_.length === 0 || arguments_.some((argument) => argument.type === 'Identifier' && argument.name === 'undefined'))) {
      return true;
    }
    if (!isNewExpression && (dynamicGlobalCalls.has(name) ||
      [...dynamicGlobalCalls].some((callName) => name.endsWith(`.${callName}`)))) {
      return true;
    }
    if (callee.type === 'Identifier') {
      const imported = this.#namedImports.get(name);
      return imported !== undefined && isDynamicImportedCall(imported.moduleName, imported.importedName);
    }
    if (callee.type === 'MemberExpression') {
      const root = getRootIdentifier(callee);
      const importedSymbol = root === null ? undefined : this.#namedImports.get(root);
      if (importedSymbol !== undefined && isDynamicObjectMethod(importedSymbol, getMemberName(callee))) {
        return true;
      }
      const moduleName = root === null ? undefined : this.#namespaceImports.get(root) ?? this.#moduleBindings.get(root);
      if (moduleName !== undefined && isDynamicModulePath(moduleName, getMemberName(callee))) {
        return true;
      }
      if (name === 'crypto.randomUUID' || name === 'crypto.randomBytes' ||
        name.endsWith('.crypto.randomUUID') || name.endsWith('.crypto.randomBytes')) {
        return true;
      }
    }
    return false;
  }

  #isDynamicRequireCall(callee: RuntimeNode): boolean {
    if (callee.type === 'ChainExpression') {
      const expression = getNode(callee, 'expression');
      return expression !== null && this.#isDynamicRequireCall(expression);
    }
    if (callee.type !== 'MemberExpression') {
      return false;
    }
    const object = getNode(callee, 'object');
    const methodName = getMemberName(callee);
    if (object?.type !== 'CallExpression' || getIdentifierName(getNode(object, 'callee')) !== 'require') {
      return false;
    }
    const moduleName = getString(getNodes(object, 'arguments')[0] ?? null, 'value');
    return moduleName !== null && isDynamicModulePath(moduleName, methodName);
  }
}

function isRuntimeNode(value: unknown): value is RuntimeNode {
  return typeof value === 'object' && value !== null &&
    'type' in value && typeof value.type === 'string' &&
    'start' in value && typeof value.start === 'number' &&
    'end' in value && typeof value.end === 'number';
}

function getNode(node: RuntimeNode | null, key: string): RuntimeNode | null {
  if (node === null) {
    return null;
  }
  const value = node[key];
  return isRuntimeNode(value) ? value : null;
}

function getNodes(node: RuntimeNode | null, key: string): readonly RuntimeNode[] {
  if (node === null) {
    return [];
  }
  const value = node[key];
  return Array.isArray(value) ? value.filter(isRuntimeNode) : [];
}

function getString(node: RuntimeNode | null, key: string): string | null {
  if (node === null) {
    return null;
  }
  const value = node[key];
  return typeof value === 'string' ? value : null;
}

function getIdentifierName(node: RuntimeNode | null): string | null {
  return node?.type === 'Identifier' ? getString(node, 'name') : null;
}

function isFunctionLikeNode(node: RuntimeNode): boolean {
  return ['FunctionDeclaration', 'FunctionExpression', 'ArrowFunctionExpression'].includes(node.type);
}

function isDagConstructor(callee: RuntimeNode): boolean {
  const name = getExpressionName(callee)?.split('.').at(-1);
  return name !== undefined && (name === 'DAG' || name === 'DagBuilder' || name.endsWith('DAG') || name.endsWith('Dag'));
}

function isTaskConstructor(callee: RuntimeNode): boolean {
  const name = getExpressionName(callee)?.split('.').at(-1)?.toLowerCase();
  return name !== undefined && (name.endsWith('task') || name.endsWith('operator') || name.endsWith('sensor'));
}

function getExpressionName(expression: RuntimeNode): string | null {
  if (expression.type === 'Identifier') {
    return getString(expression, 'name');
  }
  if (expression.type === 'MemberExpression') {
    const object = getNode(expression, 'object');
    const property = getNode(expression, 'property');
    const root = object === null ? null : getExpressionName(object);
    const member = expression.computed
      ? getString(property, 'value')
      : getIdentifierName(property);
    return root === null || member === null ? null : `${root}.${member}`;
  }
  if (expression.type === 'ChainExpression') {
    const inner = getNode(expression, 'expression');
    return inner === null ? null : getExpressionName(inner);
  }
  return null;
}

function getRootIdentifier(expression: RuntimeNode): string | null {
  if (expression.type === 'Identifier') {
    return getString(expression, 'name');
  }
  const object = getNode(expression, 'object');
  return object === null ? null : getRootIdentifier(object);
}

function getMemberName(expression: RuntimeNode): string {
  return getString(getNode(expression, 'property'), 'name') ??
    getString(getNode(expression, 'property'), 'value') ?? '';
}

function isDynamicImportedCall(moduleName: string, importedName: string): boolean {
  return isDynamicModulePath(moduleName, importedName) ||
    (moduleName === 'uuid' && ['v1', 'v4', 'v7'].includes(importedName)) ||
    (moduleName === 'nanoid' && importedName === 'nanoid');
}

function isDynamicObjectMethod(imported: ImportedSymbol, methodName: string): boolean {
  const moduleName = imported.moduleName.replace(/^node:/u, '');
  return (moduleName === 'perf_hooks' && imported.importedName === 'performance' && methodName === 'now') ||
    (moduleName === 'crypto' && imported.importedName === 'webcrypto' && methodName === 'randomUUID');
}

function isDynamicModulePath(moduleName: string, methodName: string): boolean {
  const normalized = moduleName.replace(/^node:/u, '');
  return (normalized === 'crypto' && ['randomUUID', 'randomBytes'].includes(methodName)) ||
    (normalized === 'perf_hooks' && methodName === 'now') ||
    (normalized === 'process' && methodName === 'hrtime') ||
    (normalized === 'uuid' && ['v1', 'v4', 'v7'].includes(methodName)) ||
    (normalized === 'nanoid' && methodName === 'nanoid');
}

function formatRuntimeVaryingDiagnostics(diagnostics: readonly RuntimeVaryingDiagnostic[]): string {
  const lines = [
    'This DAG file passes runtime-varying values to DAG or Task constructors.',
    'Use stable values for these arguments to keep DAG versions consistent across parses.',
    '',
  ];
  for (const diagnostic of diagnostics) {
    lines.push(
      `Line ${diagnostic.line}: ${diagnostic.code}`,
      `Runtime-varying value: ${diagnostic.value}`,
      '',
    );
  }
  return lines.join('\n').trimEnd();
}
